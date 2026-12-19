mod app;
mod downloader;
mod links;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The window/app icon, embedded at compile time.
const ICON_PNG: &[u8] = include_bytes!("../assets/icon.png");

fn app_icon() -> Option<egui::IconData> {
    let img = image::load_from_memory(ICON_PNG).ok()?;
    let rgba = img.to_rgba8();
    let (width, height) = (rgba.width(), rgba.height());
    Some(egui::IconData {
        rgba: rgba.into_raw(),
        width,
        height,
    })
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print!("{}", USAGE);
        return;
    }
    if args.first().map(|s| s.as_str()) == Some("--cli") {
        std::process::exit(cli_mode(&args));
    }
    gui_mode();
}

const USAGE: &str = "\
Download Rusher — bonded multi-link download manager

  downloadrusher              launch the GUI
  downloadrusher --demo       prefill a demo URL and start (screenshots)
  downloadrusher --cli URL    download URL across all detected links

CLI options:
  --out FILE        output path (default ~/Downloads/<name from URL>)
  --chunk-mb N      chunk size in MB (default 16)
  --parallel N      parallel connections per link (default 4)
  -h, --help        show this help
";

fn gui_mode() {
    let demo = std::env::args().any(|a| a == "--demo");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to create tokio runtime");
    let mut application = app::App::new(runtime);
    if demo {
        application.demo();
    }
    let mut options = eframe::NativeOptions::default();
    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([1180.0, 760.0])
        .with_app_id("downloadrusher");
    if let Some(ic) = app_icon() {
        viewport = viewport.with_icon(Arc::new(ic));
    }
    options.viewport = viewport;
    if let Err(e) = eframe::run_native(
        "Download Rusher",
        options,
        Box::new(|_cc| Ok(Box::new(application))),
    ) {
        eprintln!("eframe error: {e}");
    }
}

fn cli_mode(args: &[String]) -> i32 {
    // --cli <url> [--out PATH] [--chunk-mb N] [--parallel N]
    let mut url: Option<String> = None;
    let mut out: Option<String> = None;
    let mut chunk_mb: u64 = 16;
    let mut parallel: usize = 4;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                if i < args.len() {
                    out = Some(args[i].clone());
                }
            }
            "--chunk-mb" => {
                i += 1;
                if i < args.len() {
                    chunk_mb = args[i].parse().unwrap_or(16);
                }
            }
            "--parallel" => {
                i += 1;
                if i < args.len() {
                    parallel = args[i].parse().unwrap_or(4);
                }
            }
            other => {
                if url.is_none() {
                    url = Some(other.to_string());
                }
            }
        }
        i += 1;
    }
    let url = match url {
        Some(u) => u,
        None => {
            eprintln!("usage: downloadrusher --cli <url> [--out FILE] [--chunk-mb N] [--parallel N]");
            return 2;
        }
    };

    let links = links::detect_links();
    if links.is_empty() {
        eprintln!("no usable links detected");
        return 1;
    }
    for l in &links {
        println!("link: {} {} routing_ok={}", l.iface, l.ip, l.routing_ok);
    }

    let out_path = out.unwrap_or_else(|| {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        format!("{}/Downloads/{}", home, downloader::filename_from_url(&url))
    });

    let job = downloader::Job {
        url: url.clone(),
        out: std::path::PathBuf::from(&out_path),
        links,
        chunk_size: chunk_mb * 1024 * 1024,
        parallel_per_link: parallel.max(1),
        ctl: None,
    };
    let shared = Arc::new(Mutex::new(downloader::Shared::new(
        &url,
        job.links.len(),
        job.chunk_size,
    )));
    let cancel = Arc::new(AtomicBool::new(false));

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to create tokio runtime");

    let sh = shared.clone();
    let ca = cancel.clone();
    let job_handle = runtime.spawn(async move { downloader::run(job, sh, ca).await });

    // progress printer
    let mut last_done = 0u64;
    let mut last_t = Instant::now();
    runtime.block_on(async {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let (phase, total, dpl) = {
                let s = shared.lock().unwrap();
                (s.phase, s.total, s.done_per_link.clone())
            };
            let done: u64 = dpl.iter().sum();
            let now = Instant::now();
            let dt = now.duration_since(last_t).as_secs_f64();
            let speed = if dt > 0.0 {
                (done.saturating_sub(last_done)) as f64 / dt / 1_048_576.0
            } else {
                0.0
            };
            last_done = done;
            last_t = now;
            let pct = if total > 0 {
                done as f64 / total as f64 * 100.0
            } else {
                0.0
            };
            eprint!(
                "\r[{}] {:>5.1}%  {:>6.1} MB/s  {:.1}/{:.1} MB            ",
                phase.as_str(),
                pct,
                speed,
                done as f64 / 1_048_576.0,
                total as f64 / 1_048_576.0
            );
            if phase.terminal() {
                break;
            }
        }
        eprintln!();
    });

    match runtime.block_on(job_handle) {
        Ok(Ok(())) => {
            let s = shared.lock().unwrap();
            let labels: Vec<String> = Vec::new(); // link names not retained here
            for (li, d) in s.done_per_link.iter().enumerate() {
                println!(
                    "  link {}: {:.1} MB{}",
                    li,
                    *d as f64 / 1_048_576.0,
                    labels.get(li).cloned().unwrap_or_default()
                );
            }
            println!("SUCCESS: {}", out_path);
            0
        }
        Ok(Err(e)) => {
            eprintln!("FAILED: {}", e);
            1
        }
        Err(e) => {
            eprintln!("task error: {}", e);
            1
        }
    }
}