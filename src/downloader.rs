//! Chunked multi-link download engine.
//!
//! The bonding trick: every chunk's HTTP client is bound to a link's source
//! IP (reqwest `local_address`), so the kernel picks that link at connect()
//! time. This requires policy-routing rules (`from <ip> lookup <table>`,
//! installed by links::fix_routing) — links::detect_links() checks that.

use crate::links::Link;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncSeekExt, AsyncWriteExt, SeekFrom};

pub const PROBE_BYTES: u64 = 8 * 1024 * 1024;
const STATE_SAVE_INTERVAL_SECS: u64 = 2;
const MAX_LOG: usize = 300;
const CANCELLED: &str = "__cancelled__";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    FetchingInfo,
    Probing,
    Downloading,
    Verifying,
    Done,
    Stopped,
    Failed,
}

impl Phase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Phase::FetchingInfo => "fetching info",
            Phase::Probing => "probing links",
            Phase::Downloading => "downloading",
            Phase::Verifying => "verifying",
            Phase::Done => "done",
            Phase::Stopped => "stopped",
            Phase::Failed => "failed",
        }
    }
    pub fn terminal(&self) -> bool {
        matches!(self, Phase::Done | Phase::Stopped | Phase::Failed)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct Chunk {
    pub start: u64,
    pub end: u64, // inclusive
    pub link: usize,
    pub done: u64,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct ResumeState {
    pub url: String,
    pub size: u64,
    pub etag: String,
    pub chunk_size: u64,
    pub chunks: Vec<Chunk>,
    #[serde(default)]
    pub done_per_link: Vec<u64>,
}

#[derive(Clone)]
pub struct Job {
    pub url: String,
    pub out: PathBuf,
    pub links: Vec<Link>,
    pub chunk_size: u64,
    pub parallel_per_link: usize,
    /// Live knob handle; the GUI slider can add/retire workers mid-download.
    pub ctl: Option<Arc<LiveCtl>>,
}

/// Resources a worker needs, set once when the run starts.
struct CtlRes {
    pool: Arc<Mutex<std::collections::VecDeque<usize>>>,
    attempts: Arc<Mutex<HashMap<usize, u32>>>,
    clients: Arc<HashMap<usize, reqwest::Client>>,
    shared: Arc<Mutex<Shared>>,
    cancel: Arc<AtomicBool>,
    url: String,
    out: PathBuf,
    link_speeds: Vec<f64>,
    labels: Vec<String>,
    allow: bool,
}

/// Everything [`LiveCtl::fill`] needs from the running job.
pub struct CtlFill {
    pub pool: Arc<Mutex<std::collections::VecDeque<usize>>>,
    pub clients: Arc<HashMap<usize, reqwest::Client>>,
    pub shared: Arc<Mutex<Shared>>,
    pub cancel: Arc<AtomicBool>,
    pub url: String,
    pub out: PathBuf,
    pub link_speeds: Vec<f64>,
    pub labels: Vec<String>,
    pub allow: bool,
    pub n_links: usize,
}

struct CtlState {
    n_links: usize,
    filled: bool,
    spawned: Vec<usize>,
    retire: Vec<Vec<Arc<AtomicBool>>>,
    extra: Vec<tokio::task::JoinHandle<()>>,
    error: Option<String>,
}

/// Live knobs for a running download: [`LiveCtl::set_parallel`] adds or
/// retires workers while chunks are being fetched.
pub struct LiveCtl {
    desired: AtomicUsize,
    res: OnceLock<Arc<CtlRes>>,
    st: Mutex<CtlState>,
}

impl LiveCtl {
    pub fn new() -> Self {
        Self {
            desired: AtomicUsize::new(1),
            res: OnceLock::new(),
            st: Mutex::new(CtlState {
                n_links: 0,
                filled: false,
                spawned: Vec::new(),
                retire: Vec::new(),
                extra: Vec::new(),
                error: None,
            }),
        }
    }

    /// Called once by the engine when the pool and clients exist.
    fn fill(&self, f: CtlFill) {
        {
            let mut st = self.st.lock().unwrap();
            if st.filled {
                return;
            }
            st.n_links = f.n_links;
            st.spawned = vec![0; f.n_links];
            st.retire = vec![Vec::new(); f.n_links];
            st.filled = true;
        }
        let _ = self.res.set(Arc::new(CtlRes {
            pool: f.pool,
            attempts: Arc::new(Mutex::new(HashMap::new())),
            clients: f.clients,
            shared: f.shared,
            cancel: f.cancel,
            url: f.url,
            out: f.out,
            link_speeds: f.link_speeds,
            labels: f.labels,
            allow: f.allow,
        }));
    }

    /// Set the desired workers per link, live. Extra workers spawn at once;
    /// surplus ones retire at their next chunk boundary.
    pub fn set_parallel(self: &Arc<Self>, n: usize) {
        let n = n.max(1);
        self.desired.store(n, Ordering::Relaxed);
        let mut pending: Vec<(usize, Arc<AtomicBool>)> = Vec::new();
        {
            let mut st = self.st.lock().unwrap();
            if !st.filled {
                return;
            }
            for li in 0..st.n_links {
                let cur = st.spawned[li];
                if n > cur {
                    for _ in cur..n {
                        let flag = Arc::new(AtomicBool::new(false));
                        st.retire[li].push(flag.clone());
                        pending.push((li, flag));
                    }
                    st.spawned[li] = n;
                } else if n < cur {
                    let mut to_retire = cur - n;
                    for f in st.retire[li].iter() {
                        if to_retire == 0 {
                            break;
                        }
                        if !f.load(Ordering::Relaxed) {
                            f.store(true, Ordering::Relaxed);
                            to_retire -= 1;
                        }
                    }
                }
            }
        }
        if pending.is_empty() {
            return;
        }
        let mut extra = Vec::new();
        for (li, flag) in pending {
            extra.push(spawn_worker(li, self.clone(), flag));
        }
        self.st.lock().unwrap().extra.extend(extra);
    }
}

/// Spawn one worker for link `li`; the caller registers `flag` first.
fn spawn_worker(
    li: usize,
    ctl: Arc<LiveCtl>,
    flag: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<()> {
    let res = match ctl.res.get() {
        Some(r) => r.clone(),
        None => {
            return tokio::spawn(async move {
                let _ = (flag, li);
            })
        }
    };
    tokio::spawn(async move {
        let r = worker_loop(li, flag.clone(), res.clone()).await;
        let mut st = ctl.st.lock().unwrap();
        st.spawned[li] = st.spawned[li].saturating_sub(1);
        st.retire[li].retain(|f| !Arc::ptr_eq(f, &flag));
        if let Err(e) = r {
            if st.error.is_none() {
                st.error = Some(e);
            }
            res.cancel.store(true, Ordering::Relaxed); // stop siblings
        }
    })
}

/// Pull chunks from the shared pool until the pool empties, the run is
/// cancelled, or the worker is retired by the slider.
async fn worker_loop(
    li: usize,
    flag: Arc<AtomicBool>,
    res: Arc<CtlRes>,
) -> Result<(), String> {
    loop {
        if flag.load(Ordering::Relaxed) || res.cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let idx = match res.pool.lock().unwrap().pop_front() {
            Some(i) => i,
            None => return Ok(()),
        };
        let (start, end, done0) = {
            let s = res.shared.lock().unwrap();
            let c = &s.chunks[idx];
            (c.start, c.end, c.done)
        };
        if done0 >= end - start + 1 {
            continue;
        }
        match fetch_chunk(
            idx,
            start,
            end,
            li,
            done0,
            &res.url,
            &res.out,
            &res.clients,
            &res.link_speeds,
            &res.labels,
            &res.shared,
            &res.cancel,
            res.allow,
        )
        .await
        {
            Ok(()) => {}
            Err(e) if e == CANCELLED => return Ok(()),
            Err(e) => {
                // requeue for another link: work stealing must survive a dead
                // link. Give up on the chunk only after MAX_CHUNK_ATTEMPTS
                // passes across all links.
                let mut a = res.attempts.lock().unwrap();
                let n = a.entry(idx).or_insert(0);
                *n += 1;
                if *n < MAX_CHUNK_ATTEMPTS {
                    drop(a);
                    res.pool.lock().unwrap().push_back(idx);
                    continue;
                }
                return Err(e);
            }
        }
    }
}

const MAX_CHUNK_ATTEMPTS: u32 = 3;

pub struct Shared {
    pub phase: Phase,
    pub error: String,
    pub total: u64,
    pub done_per_link: Vec<u64>,
    pub chunks: Vec<Chunk>,
    pub url: String,
    pub etag: String,
    pub chunk_size: u64,
    pub log: Vec<String>,
    pub started: Option<Instant>,
}

impl Shared {
    pub fn new(url: &str, links: usize, chunk_size: u64) -> Self {
        Shared {
            phase: Phase::FetchingInfo,
            error: String::new(),
            total: 0,
            done_per_link: vec![0; links],
            chunks: Vec::new(),
            url: url.to_string(),
            etag: String::new(),
            chunk_size,
            log: Vec::new(),
            started: Some(Instant::now()),
        }
    }
}

/// Best-effort filename from a URL (sanitized to [A-Za-z0-9._-]).
pub fn filename_from_url(url: &str) -> String {
    let path = url.split(['?', '#']).next().unwrap_or("");
    let base = path.rsplit('/').next().unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '_' || *c == '-')
        .take(200)
        .collect();
    if cleaned.is_empty() {
        "download.bin".to_string()
    } else {
        cleaned
    }
}

fn state_path(out: &Path) -> PathBuf {
    let mut p = out.as_os_str().to_os_string();
    p.push(".resume.json");
    PathBuf::from(p)
}

fn log(shared: &Arc<Mutex<Shared>>, msg: String) {
    let mut s = shared.lock().unwrap();
    let prefix = match s.started {
        Some(t) => format!("[{:>5.0}s] ", t.elapsed().as_secs_f64()),
        None => String::new(),
    };
    s.log.push(format!("{}{}", prefix, msg));
    if s.log.len() > MAX_LOG {
        let n = s.log.len() - MAX_LOG;
        s.log.drain(0..n);
    }
}

fn set_phase(shared: &Arc<Mutex<Shared>>, p: Phase) {
    let mut s = shared.lock().unwrap();
    s.phase = p;
}

fn base_client() -> Result<reqwest::Client, String> {
    reqwest::Client::builder()
        .user_agent("ModelRusher/0.1")
        .connect_timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| e.to_string())
}

fn link_client(link: &Link) -> Result<reqwest::Client, String> {
    let ip: std::net::IpAddr = link
        .ip
        .parse()
        .map_err(|e| format!("bad ip {}: {}", link.ip, e))?;
    reqwest::Client::builder()
        .local_address(ip)
        .user_agent("ModelRusher/0.1")
        .connect_timeout(Duration::from_secs(15))
        .build()
        .map_err(|e| e.to_string())
}

fn hdr(resp: &reqwest::Response, name: &str) -> Option<String> {
    resp.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

struct Info {
    size: Option<u64>,
    etag: String,
    ranges_ok: bool,
}

async fn head_info(url: &str) -> Result<Info, String> {
    let client = base_client()?;
    let mut size: Option<u64> = None;
    let mut etag = String::new();
    let mut ranges_ok = false;

    if let Ok(resp) = client.head(url).timeout(Duration::from_secs(20)).send().await {
        // Some servers (e.g. over HTTP/2) report Content-Length: 0 for HEAD —
        // treat that as "unknown" and fall through to the range probe.
        size = resp.content_length().filter(|s| *s > 0);
        etag = hdr(&resp, "etag")
            .or_else(|| hdr(&resp, "last-modified"))
            .unwrap_or_default();
        ranges_ok = hdr(&resp, "accept-ranges")
            .map(|s| s.eq_ignore_ascii_case("bytes"))
            .unwrap_or(false);
    }

    if !ranges_ok || size.is_none() {
        // Probe with a 1-byte range: 206 => ranges work; also recovers size
        // from content-range when HEAD did not report it.
        match client
            .get(url)
            .header("Range", "bytes=0-0")
            .timeout(Duration::from_secs(20))
            .send()
            .await
        {
            Ok(resp) => {
                if resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
                    ranges_ok = true;
                    if size.is_none() {
                        if let Some(cr) = hdr(&resp, "content-range") {
                            if let Some(pos) = cr.rfind('/') {
                                let tail = cr[pos + 1..].trim();
                                if tail != "*" {
                                    size = tail.parse::<u64>().ok();
                                }
                            }
                        }
                    }
                    if etag.is_empty() {
                        etag = hdr(&resp, "etag").unwrap_or_default();
                    }
                }
            }
            Err(_) => {}
        }
    }

    Ok(Info { size, etag, ranges_ok })
}

/// Measure a link's throughput in MB/s using an 8 MB range from `url`.
pub async fn probe_link(url: &str, link: &Link) -> f64 {
    let client = match link_client(link) {
        Ok(c) => c,
        Err(_) => return 0.0,
    };
    let t0 = Instant::now();
    let resp = match client
        .get(url)
        .header("Range", format!("bytes=0-{}", PROBE_BYTES - 1))
        .timeout(Duration::from_secs(30))
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return 0.0,
    };
    let mut total: u64 = 0;
    let mut stream = resp.bytes_stream();
    while let Some(item) = stream.next().await {
        match item {
            Ok(b) => {
                total += b.len() as u64;
                if total >= PROBE_BYTES {
                    break;
                }
            }
            Err(_) => break,
        }
    }
    let dt = t0.elapsed().as_secs_f64();
    if dt > 0.01 {
        total as f64 / dt / 1_048_576.0
    } else {
        0.0
    }
}

fn plan_chunks(size: u64, chunk_size: u64, shares: &[f64]) -> Vec<Chunk> {
    let mut chunks = Vec::new();
    let mut cursor: u64 = 0;
    let n = shares.len();
    for (li, &share) in shares.iter().enumerate() {
        let region_end = if li == n - 1 {
            size
        } else {
            (size as f64 * share) as u64
        };
        if region_end <= cursor {
            continue;
        }
        let mut s = cursor;
        while s < region_end {
            let e = (s + chunk_size - 1).min(region_end - 1);
            chunks.push(Chunk {
                start: s,
                end: e,
                link: li,
                done: 0,
            });
            s = e + 1;
        }
        cursor = region_end;
    }
    chunks
}

fn save_state(shared: &Arc<Mutex<Shared>>, out: &Path) {
    let s = shared.lock().unwrap();
    if s.phase == Phase::Done {
        return;
    }
    if s.chunks.is_empty() {
        // nothing planned yet — never clobber an existing resume file with
        // an empty chunk list (early-failure paths must preserve progress)
        return;
    }
    let st = ResumeState {
        url: s.url.clone(),
        size: s.total,
        etag: s.etag.clone(),
        chunk_size: s.chunk_size,
        chunks: s.chunks.clone(),
        done_per_link: s.done_per_link.clone(),
    };
    let path = state_path(out);
    let tmp = path.with_extension("json.tmp");
    if let Ok(json) = serde_json::to_string(&st) {
        if std::fs::write(&tmp, json).is_ok() {
            let _ = std::fs::rename(&tmp, &path);
        }
    }
}

fn load_state(out: &Path) -> Option<ResumeState> {
    let data = std::fs::read(state_path(out)).ok()?;
    serde_json::from_slice(&data).ok()
}

/// Run the download. Returns Ok(()) on completion or graceful stop.
/// Guarantees the shared phase reaches a terminal state even on early errors,
/// so watchers (CLI/GUI) never hang waiting.
pub async fn run(
    job: Job,
    shared: Arc<Mutex<Shared>>,
    cancel: Arc<AtomicBool>,
) -> Result<(), String> {
    let out = job.out.clone();
    match run_inner(job, shared.clone(), cancel).await {
        Err(e) => {
            {
                let mut s = shared.lock().unwrap();
                if !s.phase.terminal() {
                    s.phase = Phase::Failed;
                    s.error = e.clone();
                }
            }
            save_state(&shared, &out);
            Err(e)
        }
        Ok(()) => Ok(()),
    }
}

async fn run_inner(
    job: Job,
    shared: Arc<Mutex<Shared>>,
    cancel: Arc<AtomicBool>,
) -> Result<(), String> {
    if job.links.is_empty() {
        return Err("no links selected".into());
    }
    let out = job.out.clone();
    let labels: Vec<String> = job.links.iter().map(|l| l.iface.clone()).collect();

    // ---- a. file info
    set_phase(&shared, Phase::FetchingInfo);
    let info = head_info(&job.url).await?;
    let size = info
        .size
        .filter(|s| *s > 0)
        .ok_or("server did not report file size")?;
    {
        let mut s = shared.lock().unwrap();
        s.total = size;
        s.etag = info.etag.clone();
    }
    log(&shared, format!("size: {} MB", size / 1_048_576));

    // preallocate the output file at full size
    std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .open(&out)
        .map_err(|e| format!("cannot create {}: {}", out.display(), e))?
        .set_len(size)
        .map_err(|e| format!("cannot preallocate: {}", e))?;

    // ---- b. resume?
    let mut chunks: Option<Vec<Chunk>> = None;
    let mut resume_dpl: Option<Vec<u64>> = None;
    if let Some(st) = load_state(&out) {
        if st.url == job.url
            && st.size == size
            && st.chunk_size == job.chunk_size
            && (st.etag.is_empty() || info.etag.is_empty() || st.etag == info.etag)
        {
            let nl = job.links.len();
            let mut ch = st.chunks;
            if st.done_per_link.len() == nl && st.done_per_link.iter().sum::<u64>() > 0 {
                resume_dpl = Some(st.done_per_link);
            }
            for c in ch.iter_mut() {
                if c.link >= nl {
                    c.link %= nl;
                }
            }
            let complete = ch.iter().filter(|c| c.done >= c.end - c.start + 1).count();
            log(
                &shared,
                format!("resume: {} chunks ({} complete)", ch.len(), complete),
            );
            chunks = Some(ch);
        } else {
            log(&shared, "stale resume state — starting fresh".to_string());
        }
    }

    // ---- c. probe link speeds — only when the server lacks Range support,
    // where we must pick a single "best" link for the whole file. Normal
    // multi-link runs use work stealing, so no probe is needed.
    let probe_needed = !info.ranges_ok;
    let mut link_speeds = vec![0.0f64; job.links.len()];
    if probe_needed {
        set_phase(&shared, Phase::Probing);
        log(&shared, "probing link speeds...".to_string());
        let url = job.url.clone();
        let mut handles = Vec::new();
        for link in job.links.clone() {
            let url2 = url.clone();
            handles.push(tokio::spawn(async move { probe_link(&url2, &link).await }));
        }
        for (li, h) in handles.into_iter().enumerate() {
            if let Ok(s) = h.await {
                link_speeds[li] = s;
            }
        }
        for (li, l) in job.links.iter().enumerate() {
            log(&shared, format!("probe {}: {:.1} MB/s", l.iface, link_speeds[li]));
        }
    }

    // ---- d. plan chunks (fresh start only)
    if chunks.is_none() {
        // chunk layout is uniform; workers steal from a shared pool at runtime
        let shares: Vec<f64> = vec![1.0 / job.links.len() as f64; job.links.len()];
        chunks = Some(plan_chunks(size, job.chunk_size, &shares));
    }
    let mut chunks = chunks.unwrap();

    // ---- e. range fallback: single chunk on the fastest link
    if !info.ranges_ok {
        log(
            &shared,
            "server has no Range support — single-connection mode".to_string(),
        );
        let best = if probe_needed {
            link_speeds
                .iter()
                .enumerate()
                .max_by(|a, b| a.1.partial_cmp(b.1).unwrap_or(std::cmp::Ordering::Equal))
                .map(|(i, _)| i)
                .unwrap_or(0)
        } else {
            0
        };
        chunks = vec![Chunk {
            start: 0,
            end: size - 1,
            link: best,
            done: 0,
        }];
    }

    {
        let mut s = shared.lock().unwrap();
        s.chunks = chunks.clone();
        s.done_per_link = resume_dpl.take().unwrap_or_else(|| {
            let mut sums = vec![0u64; job.links.len()];
            for c in &s.chunks {
                if c.link < sums.len() {
                    sums[c.link] += c.done;
                }
            }
            sums
        });
    }

    // ---- f. one client per link, bound to its source IP
    let mut clients: HashMap<usize, reqwest::Client> = HashMap::new();
    for (li, link) in job.links.iter().enumerate() {
        clients.insert(li, link_client(link)?);
    }
    let clients = Arc::new(clients);

    // ---- g. state saver task
    let stop_saver = Arc::new(AtomicBool::new(false));
    {
        let sh = shared.clone();
        let o = out.clone();
        let st = stop_saver.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(STATE_SAVE_INTERVAL_SECS)).await;
                save_state(&sh, &o);
                if st.load(Ordering::Relaxed) {
                    break;
                }
            }
            save_state(&sh, &o);
        });
    }

    // ---- h. spawn workers: each link runs `parallel_per_link` workers that
    // pull unfinished chunks from a shared pool (work stealing). The faster
    // link finishes chunks quicker, so it naturally pulls the bigger share.
    // Workers stay live-adjustable via the GUI slider (job.ctl).
    set_phase(&shared, Phase::Downloading);
    let pool: Arc<Mutex<std::collections::VecDeque<usize>>> = Arc::new(Mutex::new({
        let s = shared.lock().unwrap();
        (0..s.chunks.len())
            .filter(|i| s.chunks[*i].done < s.chunks[*i].end - s.chunks[*i].start + 1)
            .collect()
    }));
    let ctl = job.ctl.clone().unwrap_or_else(|| Arc::new(LiveCtl::new()));
    ctl.fill(CtlFill {
        pool: pool.clone(),
        clients: clients.clone(),
        shared: shared.clone(),
        cancel: cancel.clone(),
        url: job.url.clone(),
        out: out.clone(),
        link_speeds: link_speeds.clone(),
        labels: labels.clone(),
        allow: !info.ranges_ok,
        n_links: job.links.len(),
    });
    let mut tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    {
        let mut st = ctl.st.lock().unwrap();
        for li in 0..job.links.len() {
            for _ in 0..job.parallel_per_link.max(1) {
                let flag = Arc::new(AtomicBool::new(false));
                st.retire[li].push(flag.clone());
                st.spawned[li] += 1;
                tasks.push(spawn_worker(li, ctl.clone(), flag));
            }
        }
    }

    // ---- i. collect results
    let mut failure: Option<String> = None;
    for t in tasks {
        if let Err(e) = t.await {
            if failure.is_none() {
                failure = Some(format!("worker error: {}", e));
                cancel.store(true, Ordering::Relaxed); // stop siblings
            }
        }
    }
    // drain workers added live via the settings slider
    loop {
        let hs: Vec<tokio::task::JoinHandle<()>> =
            ctl.st.lock().unwrap().extra.drain(..).collect();
        if hs.is_empty() {
            break;
        }
        for h in hs {
            if let Err(e) = h.await {
                if failure.is_none() {
                    failure = Some(format!("worker error: {}", e));
                    cancel.store(true, Ordering::Relaxed);
                }
            }
        }
        if cancel.load(Ordering::Relaxed) {
            break;
        }
    }
    stop_saver.store(true, Ordering::Relaxed);
    if failure.is_none() {
        failure = ctl.st.lock().unwrap().error.take();
    }
    let cancelled = cancel.load(Ordering::Relaxed);

    if let Some(e) = failure {
        {
            let mut s = shared.lock().unwrap();
            s.phase = Phase::Failed;
            s.error = e.clone();
        }
        save_state(&shared, &out);
        return Err(e);
    }
    if cancelled {
        set_phase(&shared, Phase::Stopped);
        save_state(&shared, &out);
        log(&shared, "stopped — progress saved".to_string());
        return Ok(());
    }

    // ---- j. verify
    set_phase(&shared, Phase::Verifying);
    let fsz = std::fs::metadata(&out).map_err(|e| e.to_string())?.len();
    if fsz != size {
        let e = format!("size mismatch: got {} expected {}", fsz, size);
        {
            let mut s = shared.lock().unwrap();
            s.phase = Phase::Failed;
            s.error = e.clone();
        }
        save_state(&shared, &out);
        return Err(e);
    }
    set_phase(&shared, Phase::Done);
    let _ = std::fs::remove_file(state_path(&out));
    log(
        &shared,
        format!("complete: {} ({} MB)", out.display(), size / 1_048_576),
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn fetch_chunk(
    idx: usize,
    start: u64,
    end: u64,
    link: usize,
    done0: u64,
    url: &str,
    out: &Path,
    clients: &HashMap<usize, reqwest::Client>,
    speeds: &[f64],
    labels: &[String],
    shared: &Arc<Mutex<Shared>>,
    cancel: &AtomicBool,
    allow_full: bool,
) -> Result<(), String> {
    let mut written = done0;
    let label = labels
        .get(link)
        .cloned()
        .unwrap_or_else(|| format!("link{}", link));
    let mut attempt = 0u32;
    loop {
        attempt += 1;
        if cancel.load(Ordering::Relaxed) {
            return Err(CANCELLED.to_string());
        }
        let res = try_chunk(
            idx, start, end, link, &mut written, url, out, clients, speeds, shared, cancel,
            allow_full,
        )
        .await;
        match res {
            Ok(()) => {
                if written != end - start + 1 {
                    let e = format!(
                        "chunk {}: short write ({} of {})",
                        idx,
                        written,
                        end - start + 1
                    );
                    log(shared, e.clone());
                    return Err(e);
                }
                {
                    let mut s = shared.lock().unwrap();
                    s.chunks[idx].done = end - start + 1;
                }
                save_state(shared, out); // checkpoint on every chunk completion
                log(
                    shared,
                    format!(
                        "chunk {} done [{}] {:.1} MB",
                        idx,
                        label,
                        (end - start + 1) as f64 / 1_048_576.0
                    ),
                );
                return Ok(());
            }
            Err(e) if e == CANCELLED => return Err(CANCELLED.to_string()),
            Err(e) => {
                if attempt >= 3 {
                    log(shared, format!("chunk {} FAILED: {}", idx, e));
                    return Err(format!("chunk {}: {}", idx, e));
                }
                log(
                    shared,
                    format!("chunk {} attempt {} failed: {} — retrying", idx, attempt, e),
                );
                let backoff = if attempt == 1 { 1 } else if attempt == 2 { 3 } else { 7 };
                tokio::time::sleep(Duration::from_secs(backoff)).await;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn try_chunk(
    idx: usize,
    start: u64,
    end: u64,
    link: usize,
    written: &mut u64,
    url: &str,
    out: &Path,
    clients: &HashMap<usize, reqwest::Client>,
    speeds: &[f64],
    shared: &Arc<Mutex<Shared>>,
    cancel: &AtomicBool,
    allow_full: bool,
) -> Result<(), String> {
    let client = clients
        .get(&link)
        .ok_or_else(|| format!("link {} unavailable", link))?;
    let range_start = start + *written;
    if range_start > end {
        return Ok(());
    }
    let speed = speeds.get(link).copied().unwrap_or(0.0).max(0.3);
    let est = ((end - range_start + 1) as f64 / (speed * 1_048_576.0) * 3.0 + 30.0) as u64;
    let resp = client
        .get(url)
        .header("Range", format!("bytes={}-{}", range_start, end))
        .timeout(Duration::from_secs(est.max(60)))
        .send()
        .await
        .map_err(|e| format!("request: {}", e))?;

    let st = resp.status();
    if st == reqwest::StatusCode::TOO_MANY_REQUESTS {
        // honor the server's retry-after (capped) instead of guessing
        if let Some(ra) = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
        {
            log(
                shared,
                format!("chunk {}: 429 — waiting {}s (retry-after)", idx, ra),
            );
            tokio::time::sleep(Duration::from_secs(ra.min(30))).await;
        }
    }
    if st != reqwest::StatusCode::PARTIAL_CONTENT {
        // A 200 is only acceptable in single-chunk fallback mode with nothing
        // written yet (whole-file body is valid there).
        if allow_full && st.is_success() && *written == 0 && start == 0 {
            // ok
        } else {
            return Err(format!("unexpected status {}", st));
        }
    }

    let mut file = tokio::fs::File::options()
        .read(true)
        .write(true)
        .open(out)
        .await
        .map_err(|e| format!("open: {}", e))?;
    file.seek(SeekFrom::Start(range_start))
        .await
        .map_err(|e| format!("seek: {}", e))?;

    let mut stream = resp.bytes_stream();
    while let Some(item) = stream.next().await {
        if cancel.load(Ordering::Relaxed) {
            return Err(CANCELLED.to_string());
        }
        let bytes = item.map_err(|e| format!("stream: {}", e))?;
        file.write_all(&bytes).await.map_err(|e| format!("write: {}", e))?;
        *written += bytes.len() as u64;
        {
            let mut s = shared.lock().unwrap();
            if link < s.done_per_link.len() {
                s.done_per_link[link] += bytes.len() as u64;
            }
            s.chunks[idx].done = *written;
        }
    }
    file.flush().await.map_err(|e| format!("flush: {}", e))?;
    Ok(())
}