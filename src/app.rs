//! egui GUI for Download Rusher — FDM-inspired layout:
//! toolbar on top, download table in the middle, details/log below,
//! status bar at the bottom. Settings live in a toggle window.

use crate::downloader::{self, Chunk, Job, Phase, Shared};
use crate::links::{self, Link};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

struct LinkRow {
    iface: String,
    ip: String,
    routing_ok: bool,
    selected: bool,
    speed: Option<f64>,
}

/// Snapshot of the downloader state, cloned once per frame for rendering.
struct Snap {
    phase: Phase,
    total: u64,
    done_per_link: Vec<u64>,
    chunks: Vec<Chunk>,
    log: Vec<String>,
    error: String,
}

pub struct App {
    url: String,
    out_path: String,
    last_out: String,
    link_rows: Vec<LinkRow>,
    chunk_mb: u32,
    parallel: u32,
    runtime: tokio::runtime::Runtime,
    job_handle: Option<tokio::task::JoinHandle<()>>,
    shared: Option<Arc<Mutex<Shared>>>,
    cancel: Option<Arc<AtomicBool>>,
    live_ctl: Option<Arc<downloader::LiveCtl>>,
    probe_results: Arc<Mutex<Option<Vec<(usize, f64)>>>>,
    probing: bool,
    fix_result: Option<mpsc::Receiver<Result<String, String>>>,
    samples: Vec<(Instant, Vec<u64>)>,
    status: String,
    status_color: egui::Color32,
    styled: bool,
    show_settings: bool,
    links_expanded: bool,
}

fn expand_tilde(s: &str) -> String {
    if let Some(rest) = s.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_else(|_| ".".to_string());
        format!("{}/{}", home, rest)
    } else {
        s.to_string()
    }
}

fn home_dir() -> String {
    std::env::var("HOME").unwrap_or_else(|_| ".".to_string())
}

fn format_eta(secs: f64) -> String {
    if secs < 60.0 {
        format!("{:.0}s", secs)
    } else if secs < 3600.0 {
        format!("{:.0}m", secs / 60.0)
    } else {
        format!("{:.1}h", secs / 3600.0)
    }
}

fn fmt_mb(mb: f64) -> String {
    if mb >= 1024.0 {
        format!("{:.2} GB", mb / 1024.0)
    } else {
        format!("{:.1} MB", mb)
    }
}

/// Small colored section heading with breathing room.
fn section(ui: &mut egui::Ui, title: &str) {
    ui.add_space(10.0);
    ui.label(egui::RichText::new(title).strong().color(ACCENT).size(13.0));
    ui.add_space(3.0);
}

const LINK_COLORS: [egui::Color32; 4] = [
    egui::Color32::from_rgb(64, 166, 255),  // blue — wired
    egui::Color32::from_rgb(255, 159, 28),  // orange — wifi / hotspot
    egui::Color32::from_rgb(171, 108, 235), // purple
    egui::Color32::from_rgb(38, 186, 154),  // teal
];
const ACCENT: egui::Color32 = egui::Color32::from_rgb(88, 196, 255);
const GREEN: egui::Color32 = egui::Color32::from_rgb(63, 185, 80);
const RED: egui::Color32 = egui::Color32::from_rgb(229, 83, 75);
const ORANGE: egui::Color32 = egui::Color32::from_rgb(255, 159, 28);
const PURPLE: egui::Color32 = egui::Color32::from_rgb(171, 108, 235);
const BTN_BLUE: egui::Color32 = egui::Color32::from_rgb(38, 96, 170);
const BTN_GREEN: egui::Color32 = egui::Color32::from_rgb(35, 134, 54);
const MUTED: egui::Color32 = egui::Color32::from_rgb(148, 158, 172);
const CARD_DEEP: egui::Color32 = egui::Color32::from_rgb(16, 18, 23);
const PANEL: egui::Color32 = egui::Color32::from_rgb(28, 31, 39);

/// Try to read an http(s) URL from the system clipboard (Wayland then X11).
fn clipboard_url() -> Option<String> {
    for cmd in [
        vec!["wl-paste"],
        vec!["xclip", "-selection", "clipboard", "-o"],
    ] {
        if let Ok(out) = std::process::Command::new(&cmd[0])
            .args(&cmd[1..])
            .output()
        {
            if out.status.success() {
                let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if s.starts_with("http://") || s.starts_with("https://") {
                    return Some(s);
                }
            }
        }
    }
    None
}

impl App {
    fn apply_theme(ctx: &egui::Context) {
        let mut visuals = egui::Visuals::dark();
        visuals.panel_fill = egui::Color32::from_rgb(22, 24, 30);
        visuals.window_fill = PANEL;
        visuals.faint_bg_color = egui::Color32::from_rgb(35, 38, 48);
        visuals.extreme_bg_color = CARD_DEEP;
        visuals.window_corner_radius = egui::CornerRadius::same(12);
        visuals.selection.bg_fill = egui::Color32::from_rgb(56, 120, 220);
        visuals.widgets.inactive.weak_bg_fill = egui::Color32::from_rgb(42, 46, 56);
        visuals.widgets.inactive.corner_radius = egui::CornerRadius::same(6);
        visuals.widgets.hovered.weak_bg_fill = egui::Color32::from_rgb(56, 62, 76);
        visuals.widgets.hovered.corner_radius = egui::CornerRadius::same(6);
        visuals.widgets.active.weak_bg_fill = egui::Color32::from_rgb(70, 82, 104);
        visuals.widgets.active.corner_radius = egui::CornerRadius::same(6);
        visuals.widgets.noninteractive.corner_radius = egui::CornerRadius::same(6);
        ctx.set_visuals(visuals);
        ctx.style_mut(|style| {
            style.spacing.item_spacing = egui::vec2(9.0, 7.0);
            style.spacing.indent = 18.0;
        });
    }

    pub fn new(runtime: tokio::runtime::Runtime) -> Self {
        let link_rows = links::detect_links()
            .into_iter()
            .map(|l| LinkRow {
                iface: l.iface,
                ip: l.ip,
                routing_ok: l.routing_ok,
                selected: true,
                speed: None,
            })
            .collect();
        App {
            url: String::new(),
            out_path: String::new(),
            last_out: String::new(),
            link_rows,
            chunk_mb: 16,
            parallel: 4,
            runtime,
            job_handle: None,
            shared: None,
            cancel: None,
            live_ctl: None,
            probe_results: Arc::new(Mutex::new(None)),
            probing: false,
            fix_result: None,
            samples: Vec::new(),
            status: String::new(),
            status_color: egui::Color32::GRAY,
            styled: false,
            show_settings: false,
            links_expanded: true,
        }
    }

    /// Demo mode (used for README screenshots): prefill a URL and start.
    pub fn demo(&mut self) {
        self.url = "https://cdimage.debian.org/debian-cd/current/amd64/iso-cd/debian-13.8.0-amd64-netinst.iso"
            .to_string();
        self.start_download();
    }

    fn selected_links(&self) -> Vec<Link> {
        self.link_rows
            .iter()
            .filter(|r| r.selected)
            .map(|r| Link {
                iface: r.iface.clone(),
                ip: r.ip.clone(),
                routing_ok: r.routing_ok,
            })
            .collect()
    }

    fn refresh_links(&mut self) {
        let old: Vec<(String, bool)> = self
            .link_rows
            .iter()
            .map(|r| (r.ip.clone(), r.selected))
            .collect();
        self.link_rows = links::detect_links()
            .into_iter()
            .map(|l| {
                let selected = old
                    .iter()
                    .find(|(ip, _)| *ip == l.ip)
                    .map(|(_, s)| *s)
                    .unwrap_or(true);
                LinkRow {
                    iface: l.iface,
                    ip: l.ip,
                    routing_ok: l.routing_ok,
                    selected,
                    speed: None,
                }
            })
            .collect();
    }

    fn start_probe(&mut self) {
        if self.probing {
            return;
        }
        if !self.url.starts_with("http") {
            self.status = "Enter the URL first (needed for probing).".to_string();
            self.status_color = ORANGE;
            return;
        }
        self.probing = true;
        *self.probe_results.lock().unwrap() = None;
        let url = self.url.clone();
        let indexed: Vec<(usize, Link)> = self
            .link_rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r.selected)
            .map(|(i, r)| {
                (
                    i,
                    Link {
                        iface: r.iface.clone(),
                        ip: r.ip.clone(),
                        routing_ok: r.routing_ok,
                    },
                )
            })
            .collect();
        let res = self.probe_results.clone();
        self.runtime.spawn(async move {
            let mut handles = Vec::new();
            for (i, l) in indexed {
                let url2 = url.clone();
                handles.push((
                    i,
                    tokio::spawn(async move { downloader::probe_link(&url2, &l).await }),
                ));
            }
            let mut out = Vec::new();
            for (i, h) in handles {
                if let Ok(s) = h.await {
                    out.push((i, s));
                }
            }
            *res.lock().unwrap() = Some(out);
        });
    }

    fn fix_routing(&mut self) {
        let links = self.selected_links();
        if links.is_empty() {
            return;
        }
        let (tx, rx) = mpsc::channel();
        self.fix_result = Some(rx);
        std::thread::spawn(move || {
            let _ = tx.send(links::fix_routing(&links));
        });
        self.status = "Waiting for the password dialog…".to_string();
        self.status_color = MUTED;
    }

    fn start_download(&mut self) {
        let out = if self.out_path.trim().is_empty() {
            format!("{}/Downloads/{}", home_dir(), downloader::filename_from_url(&self.url))
        } else {
            expand_tilde(self.out_path.trim())
        };
        let links = self.selected_links();
        if links.is_empty() {
            return;
        }
        self.last_out = out.clone();
        let chunk_size = self.chunk_mb as u64 * 1024 * 1024;
        let shared = Arc::new(Mutex::new(Shared::new(&self.url, links.len(), chunk_size)));
        let cancel = Arc::new(AtomicBool::new(false));
        let ctl = Arc::new(downloader::LiveCtl::new());
        let job = Job {
            url: self.url.clone(),
            out: PathBuf::from(&out),
            links,
            chunk_size,
            parallel_per_link: self.parallel.max(1) as usize,
            ctl: Some(ctl.clone()),
        };
        let sh = shared.clone();
        let ca = cancel.clone();
        self.job_handle = Some(self.runtime.spawn(async move {
            let _ = downloader::run(job, sh, ca).await;
        }));
        self.shared = Some(shared);
        self.cancel = Some(cancel);
        self.live_ctl = Some(ctl);
        self.samples.clear();
        self.links_expanded = true;
        self.status.clear();
        self.status_color = MUTED;
    }

    /// Open the folder containing the download (or ~/Downloads).
    fn open_folder(&self) {
        let dir = if self.last_out.is_empty() {
            format!("{}/Downloads", home_dir())
        } else {
            PathBuf::from(&self.last_out)
                .parent()
                .map(|p| p.to_string_lossy().to_string())
                .unwrap_or_else(|| format!("{}/Downloads", home_dir()))
        };
        let _ = std::process::Command::new("xdg-open").arg(dir).spawn();
    }

    /// Per-link and total MB/s from the sample window.
    fn current_speeds(&self) -> (Vec<f64>, f64) {
        if self.samples.len() < 2 {
            return (Vec::new(), 0.0);
        }
        let (t0, d0) = &self.samples[0];
        let (t1, d1) = &self.samples[self.samples.len() - 1];
        let dt = t1.duration_since(*t0).as_secs_f64();
        if dt < 0.5 {
            return (Vec::new(), 0.0);
        }
        let per: Vec<f64> = d1
            .iter()
            .zip(d0.iter())
            .map(|(a, b)| (*a as f64 - *b as f64) / dt / 1_048_576.0)
            .collect();
        let total: f64 = per.iter().sum();
        (per, total)
    }

    // ── toolbar ─────────────────────────────────────────────────────

    fn toolbar_ui(&mut self, ui: &mut egui::Ui, job_active: bool) {
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new("⚡ Download Rusher").strong().size(16.0).color(ACCENT));
            ui.add_space(10.0);
            ui.separator();
            ui.add_space(4.0);

            // ➕ New — clears the form, prefills URL from clipboard
            if ui
                .add(egui::Button::new("➕  New").fill(BTN_BLUE))
                .clicked()
            {
                self.url.clear();
                self.out_path.clear();
                if let Some(u) = clipboard_url() {
                    self.url = u;
                }
            }

            // ⏸ Pause (resumable) — only while a job is running
            let pause = ui
                .add_enabled(
                    job_active,
                    egui::Button::new("⏸  Pause").fill(egui::Color32::from_rgb(150, 110, 30)),
                )
                .clicked();
            if pause {
                if let Some(c) = &self.cancel {
                    c.store(true, Ordering::Relaxed);
                }
            }

            // ▶ Resume — starts (or resumes) the current URL
            let resume = ui
                .add_enabled(
                    !job_active && self.shared.is_some(),
                    egui::Button::new("▶  Resume").fill(BTN_GREEN),
                )
                .clicked();
            if resume && self.url.starts_with("http") {
                self.start_download();
            }

            ui.separator();

            // 📂 Open folder
            if ui.add(egui::Button::new("📂  Open")).clicked() {
                self.open_folder();
            }

            // ⚙ Settings
            if ui
                .add(egui::Button::new("⚙  Settings").fill(egui::Color32::from_rgb(70, 76, 92)))
                .clicked()
            {
                self.show_settings = !self.show_settings;
            }
        });
    }

    // ── settings window ─────────────────────────────────────────────

    fn settings_ui(&mut self, ctx: &egui::Context) {
        let mut open = self.show_settings;
        egui::Window::new("Settings & Links")
            .open(&mut open)
            .anchor(egui::Align2::RIGHT_TOP, [-14.0, 52.0])
            .resizable(false)
            .collapsible(false)
            .show(ctx, |ui| {
                ui.set_width(430.0);

                section(ui, "NETWORK LINKS");
                let mut any_bad = false;
                for (li, row) in self.link_rows.iter_mut().enumerate() {
                    let color = LINK_COLORS[li % LINK_COLORS.len()];
                    let iface = row.iface.clone();
                    let ip = row.ip.clone();
                    let routing_ok = row.routing_ok;
                    let speed = row.speed;
                    let mut checked = row.selected;
                    ui.horizontal(|ui| {
                        ui.checkbox(&mut checked, "");
                        ui.label(egui::RichText::new("●").color(color));
                        ui.label(egui::RichText::new(&iface).strong());
                        ui.label(egui::RichText::new(format!("· {}", ip)).color(MUTED).monospace());
                        if let Some(s) = speed {
                            ui.label(egui::RichText::new(format!("{:.1} MB/s", s)).color(GREEN));
                        }
                        if !routing_ok && checked {
                            any_bad = true;
                            ui.label(
                                egui::RichText::new("⚠ not isolated — press Fix routing").color(ORANGE),
                            );
                        }
                    });
                    row.selected = checked;
                }
                if self.link_rows.is_empty() {
                    ui.label(
                        egui::RichText::new("No usable links detected (need IPv4 + default route).")
                            .color(ORANGE),
                    );
                }
                ui.add_space(6.0);
                ui.horizontal(|ui| {
                    if ui.add(egui::Button::new("🔄  Refresh links").fill(BTN_BLUE)).clicked() {
                        self.refresh_links();
                    }
                    if ui.add(egui::Button::new("📡  Probe speeds").fill(BTN_BLUE)).clicked() {
                        self.start_probe();
                    }
                    if any_bad
                        && ui
                            .add(egui::Button::new("🔧  Fix routing").fill(ORANGE))
                            .clicked()
                    {
                        self.fix_routing();
                    }
                });

                section(ui, "ADVANCED");
                ui.horizontal(|ui| {
                    ui.label(egui::RichText::new("Chunk size").color(MUTED));
                    ui.add(egui::Slider::new(&mut self.chunk_mb, 4..=64).text("MB"));
                });
                ui.horizontal(|ui| {
                    ui.label(egui::RichText::new("Parallel per link").color(MUTED));
                    let resp = ui.add(egui::Slider::new(&mut self.parallel, 1..=16));
                    if resp.changed() {
                        // live: extra workers join / surplus retire mid-download
                        if let Some(c) = &self.live_ctl {
                            c.set_parallel(self.parallel as usize);
                        }
                    }
                });
                ui.add_space(4.0);
                ui.label(
                    egui::RichText::new("Changes apply to the next download.")
                        .color(MUTED)
                        .small(),
                );
            });
        self.show_settings = open;
    }

    // ── main content: URL bar + table + details ─────────────────────

    fn content_ui(
        &mut self,
        ui: &mut egui::Ui,
        snap: &Option<Snap>,
        per_link_speeds: &[f64],
        total_speed: f64,
        job_active: bool,
    ) {
        // ── URL bar ──
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new("Add download").color(MUTED));
            // leave room for the two buttons on the right (~265px)
            let field_w = (ui.available_width() - 265.0).max(240.0);
            ui.add(
                egui::TextEdit::singleline(&mut self.url)
                    .desired_width(field_w)
                    .hint_text("https://…/model.bin   (paste a link, or press ➕ New)"),
            );
            if ui.add(egui::Button::new("📡  Probe").fill(BTN_BLUE)).clicked() {
                self.start_probe();
            }
            let can_start = self.url.starts_with("http") && !self.selected_links().is_empty();
            if ui
                .add_enabled(
                    can_start && !job_active,
                    egui::Button::new("⬇  Download").fill(BTN_GREEN),
                )
                .clicked()
            {
                self.start_download();
            }
        });
        ui.add_space(8.0);
        ui.separator();
        ui.add_space(6.0);

        // ── download table ──
        let sel_idx: Vec<usize> = self
            .link_rows
            .iter()
            .enumerate()
            .filter(|(_, r)| r.selected)
            .map(|(i, _)| i)
            .collect();

        if let Some(s) = snap {
            egui::Grid::new("dl_table")
                .num_columns(6)
                .striped(true)
                .spacing(egui::vec2(14.0, 8.0))
                .show(ui, |ui| {
                    // header
                    for h in ["Name", "Progress", "Speed", "Size", "ETA", "Status"] {
                        ui.label(egui::RichText::new(h).strong().color(MUTED).size(12.0));
                    }
                    ui.end_row();

                    // main row
                    let name = if self.last_out.is_empty() {
                        downloader::filename_from_url(&self.url)
                    } else {
                        PathBuf::from(&self.last_out)
                            .file_name()
                            .map(|n| n.to_string_lossy().to_string())
                            .unwrap_or_default()
                    };
                    let arrow = if self.links_expanded { "▼" } else { "▶" };
                    let name_resp = ui.add(
                        egui::Label::new(egui::RichText::new(format!("{}  {}", arrow, name)).strong())
                            .truncate()
                            .sense(egui::Sense::click()),
                    );
                    if name_resp.clicked() {
                        self.links_expanded = !self.links_expanded;
                    }

                    let done_mb: f64 = s.done_per_link.iter().sum::<u64>() as f64 / 1_048_576.0;
                    let total_mb = s.total as f64 / 1_048_576.0;
                    let frac = if s.total > 0 {
                        (done_mb / total_mb).min(1.0) as f32
                    } else {
                        0.0
                    };
                    let eta_s = if total_speed > 0.05 && s.total > 0 && total_mb > done_mb {
                        format_eta((total_mb - done_mb) / total_speed)
                    } else {
                        "--".to_string()
                    };
                    let phase_color = match s.phase {
                        Phase::Downloading | Phase::Probing | Phase::FetchingInfo => ACCENT,
                        Phase::Verifying => PURPLE,
                        Phase::Done => GREEN,
                        Phase::Stopped => ORANGE,
                        Phase::Failed => RED,
                    };
                    let prog_text = if s.total > 0 {
                        format!("{:.0}%", frac * 100.0)
                    } else {
                        String::new()
                    };
                    // FDM-style green progress bar; details as plain labels beside it
                    ui.add(
                        egui::ProgressBar::new(frac)
                            .fill(GREEN)
                            .text(prog_text)
                            .desired_width(220.0),
                    );
                    if s.total > 0 {
                        ui.label(
                            egui::RichText::new(format!("{} / {}", fmt_mb(done_mb), fmt_mb(total_mb)))
                                .color(MUTED),
                        );
                    } else {
                        ui.label(egui::RichText::new("fetching size…").color(MUTED));
                    }
                    ui.label(
                        egui::RichText::new(format!("{:.1} MB/s", total_speed))
                            .color(if job_active { GREEN } else { MUTED }),
                    );
                    ui.label(egui::RichText::new(fmt_mb(total_mb)).color(MUTED));
                    ui.label(egui::RichText::new(eta_s).color(MUTED));
                    ui.label(
                        egui::RichText::new(format!("● {}", s.phase.as_str()))
                            .color(phase_color)
                            .strong(),
                    );
                    ui.end_row();

                    // expanded per-link rows — with work stealing each bar is
                    // the link's share of the whole file
                    if self.links_expanded {
                        for (li, &row_i) in sel_idx.iter().enumerate() {
                            if let Some(row) = self.link_rows.get(row_i) {
                                let color = LINK_COLORS[li % LINK_COLORS.len()];
                                let mb =
                                    s.done_per_link.get(li).copied().unwrap_or(0) as f64 / 1_048_576.0;
                                let sp = per_link_speeds.get(li).copied().unwrap_or(0.0);
                                let lfrac = if total_mb > 0.0 {
                                    (mb / total_mb) as f32
                                } else {
                                    0.0
                                };
                                ui.horizontal(|ui| {
                                    ui.add_space(24.0);
                                    ui.label(egui::RichText::new("●").color(color));
                                    ui.label(
                                        egui::RichText::new(&row.iface)
                                            .strong()
                                            .color(color),
                                    );
                                    ui.add(
                                        egui::ProgressBar::new(lfrac.min(1.0))
                                            .fill(color)
                                            .text(format!("{:.0}%", lfrac * 100.0))
                                            .desired_width(160.0),
                                    );
                                    ui.label(
                                        egui::RichText::new(format!(
                                            "{:.1} MB/s  ·  {}",
                                            sp,
                                            fmt_mb(mb)
                                        ))
                                        .color(MUTED),
                                    );
                                });
                                ui.end_row();
                            }
                        }
                    }
                });
        } else {
            ui.add_space(40.0);
            ui.vertical_centered(|ui| {
                ui.label(
                    egui::RichText::new("No downloads yet")
                        .strong()
                        .size(16.0)
                        .color(MUTED),
                );
                ui.add_space(6.0);
                ui.label(
                    egui::RichText::new(
                        "Paste a URL above and press  ⬇ Download  — links are detected automatically.",
                    )
                    .color(MUTED),
                );
            });
        }

        // ── error banner ──
        if let Some(s) = snap {
            if !s.error.is_empty() {
                ui.add_space(8.0);
                egui::Frame::group(ui.style())
                    .fill(egui::Color32::from_rgb(58, 26, 28))
                    .inner_margin(8.0)
                    .stroke(egui::Stroke::new(1.0_f32, RED))
                    .show(ui, |ui| {
                        ui.label(
                            egui::RichText::new(&s.error)
                                .color(egui::Color32::from_rgb(255, 150, 140)),
                        );
                    });
            }
        }

        // ── details & log ──
        if snap.is_some() {
            ui.add_space(10.0);
            egui::CollapsingHeader::new(egui::RichText::new("Details & Log").strong())
                .default_open(true)
                .show(ui, |ui| {
                    let s = snap.as_ref().unwrap();
                    egui::Grid::new("details")
                        .num_columns(2)
                        .spacing(egui::vec2(24.0, 6.0))
                        .show(ui, |ui| {
                            let links_txt: Vec<String> = sel_idx
                                .iter()
                                .filter_map(|i| self.link_rows.get(*i))
                                .map(|r| r.iface.clone())
                                .collect();
                            ui.label(egui::RichText::new("URL").color(MUTED));
                            ui.add(egui::Label::new(egui::RichText::new(&self.url).monospace()).truncate());
                            ui.end_row();
                            ui.label(egui::RichText::new("Saved to").color(MUTED));
                            ui.add(egui::Label::new(egui::RichText::new(&self.last_out).monospace()).truncate());
                            ui.end_row();
                            ui.label(egui::RichText::new("Links").color(MUTED));
                            ui.label(egui::RichText::new(links_txt.join("  +  ")));
                            ui.end_row();
                            ui.label(egui::RichText::new("Chunks").color(MUTED));
                            ui.label(format!(
                                "{}  ·  {} MB each  ·  {} parallel/link",
                                s.chunks.len(),
                                self.chunk_mb,
                                self.parallel
                            ));
                            ui.end_row();
                        });

                    // log below the info, full width
                    ui.add_space(6.0);
                    ui.label(egui::RichText::new("Log").color(MUTED));
                    egui::Frame::group(ui.style())
                        .fill(CARD_DEEP)
                        .inner_margin(8.0)
                        .show(ui, |ui| {
                            egui::ScrollArea::vertical()
                                .max_height(110.0)
                                .show(ui, |ui| {
                                    let start = s.log.len().saturating_sub(10);
                                    for line in s.log.iter().skip(start) {
                                        ui.label(
                                            egui::RichText::new(line.as_str())
                                                .monospace()
                                                .size(12.0)
                                                .color(egui::Color32::from_rgb(168, 178, 192)),
                                        );
                                    }
                                });
                        });
                });
        }
    }
}

impl eframe::App for App {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        ctx.request_repaint_after(Duration::from_millis(250));
        if !self.styled {
            Self::apply_theme(ctx);
            self.styled = true;
        }

        // ── job state ──
        let job_active = self
            .job_handle
            .as_ref()
            .map(|h| !h.is_finished())
            .unwrap_or(false);
        if !job_active && self.job_handle.is_some() {
            self.job_handle = None;
            self.live_ctl = None;
            if let Some(sh) = &self.shared {
                let s = sh.lock().unwrap();
                match s.phase {
                    Phase::Done => {
                        self.status = format!("Complete: {}", self.last_out);
                        self.status_color = GREEN;
                    }
                    Phase::Stopped => {
                        self.status = "Paused — progress saved; press ▶ Resume.".to_string();
                        self.status_color = ORANGE;
                    }
                    Phase::Failed => {
                        self.status = format!("Failed: {}", s.error);
                        self.status_color = RED;
                    }
                    _ => {
                        self.status = "Finished.".to_string();
                        self.status_color = MUTED;
                    }
                }
            }
            self.samples.clear();
        }

        // snapshot for rendering
        let snap: Option<Snap> = self.shared.as_ref().map(|sh| {
            let s = sh.lock().unwrap();
            Snap {
                phase: s.phase,
                total: s.total,
                done_per_link: s.done_per_link.clone(),
                chunks: s.chunks.clone(),
                log: s.log.clone(),
                error: s.error.clone(),
            }
        });

        // sample progress while running
        if job_active {
            if let Some(s) = &snap {
                self.samples.push((Instant::now(), s.done_per_link.clone()));
                if self.samples.len() > 40 {
                    self.samples.remove(0);
                }
            }
        }
        let (per_link_speeds, total_speed) = self.current_speeds();

        // poll probe results
        if self.probing {
            let taken = self.probe_results.lock().unwrap().take();
            if let Some(results) = taken {
                self.probing = false;
                for (row_i, speed) in results {
                    if let Some(row) = self.link_rows.get_mut(row_i) {
                        row.speed = Some(speed);
                    }
                }
            }
        }

        // poll routing-fix result
        let fix_msg = self.fix_result.as_ref().and_then(|rx| match rx.try_recv() {
            Ok(r) => Some(r),
            Err(mpsc::TryRecvError::Disconnected) => Some(Err("fix thread died".to_string())),
            Err(mpsc::TryRecvError::Empty) => None,
        });
        if let Some(r) = fix_msg {
            self.fix_result = None;
            match r {
                Ok(msg) => {
                    self.status = format!("{} Press Refresh links.", msg);
                    self.status_color = GREEN;
                    self.refresh_links();
                }
                Err(e) => {
                    self.status = format!("Routing fix failed: {}", e);
                    self.status_color = RED;
                }
            }
        }

        // ── toolbar (top) ──
        egui::TopBottomPanel::top("toolbar")
            .frame(
                egui::Frame::side_top_panel(&ctx.style())
                    .fill(PANEL)
                    .inner_margin(egui::vec2(12.0, 7.0)),
            )
            .show(ctx, |ui| {
                self.toolbar_ui(ui, job_active);
            });

        // ── status bar (bottom) ──
        egui::TopBottomPanel::bottom("statusbar")
            .frame(
                egui::Frame::new()
                    .fill(PANEL)
                    .inner_margin(egui::vec2(12.0, 4.0)),
            )
            .show(ctx, |ui| {
                ui.horizontal(|ui| {
                    let (txt, col) = if !self.status.is_empty() {
                        (self.status.clone(), self.status_color)
                    } else if let Some(s) = &snap {
                        let pc = match s.phase {
                            Phase::Downloading | Phase::Probing | Phase::FetchingInfo => ACCENT,
                            Phase::Verifying => PURPLE,
                            Phase::Done => GREEN,
                            Phase::Stopped => ORANGE,
                            Phase::Failed => RED,
                        };
                        (
                            format!("● {}   ·   {:.1} MB/s", s.phase.as_str(), total_speed),
                            pc,
                        )
                    } else {
                        ("Ready".to_string(), MUTED)
                    };
                    ui.label(egui::RichText::new(txt).color(col));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        let n = self.link_rows.iter().filter(|r| r.selected).count();
                        ui.label(
                            egui::RichText::new(format!("{} link(s)", n))
                                .color(MUTED)
                                .size(12.0),
                        );
                    });
                });
            });

        // ── settings window ──
        if self.show_settings {
            self.settings_ui(ctx);
        }

        // ── central content ──
        egui::CentralPanel::default()
            .frame(egui::Frame::new().inner_margin(14.0))
            .show(ctx, |ui| {
                self.content_ui(ui, &snap, &per_link_speeds, total_speed, job_active);
            });
    }
}