# ⚡ Download Rusher

<p align="center">
  <img src="assets/icon.png" alt="Download Rusher icon" width="140">
</p>

A bonded multi-link download manager for big files (AI models, ISOs, …) — it
downloads through **every internet link at once** (wired + Wi-Fi/hotspot),
with a colorful FDM-style GUI. Rust + egui.

![Download Rusher — idle](docs/screenshot-idle.png)
![Download Rusher — downloading](docs/screenshot-active.png)

## What is this? (plain words)

Downloading a big file — a 20 GB AI model, a Linux ISO, a game — is like
filling a bucket with a garden hose: the water flows only as fast as the hose
allows, even when the tap could give more. In real life, one download
connection often runs slower than your internet plan allows, because servers
throttle each connection individually and a single connection can't fill the
pipe.

Download Rusher opens **several connections at once, across every internet
link your computer has** (wired cable + Wi-Fi, or a phone hotspot), and cuts
the file into 16 MB pieces so all links work on the *same* file at the same
time. The faster link automatically takes the bigger share of pieces, so
nothing waits for the slower one. The result: big files finish in roughly the
combined time of both links instead of just one.

What else it does for you:

- **Pause & resume** — stop anytime (even after a reboot); it remembers which
  pieces are done and continues from there.
- **No setup** — it finds your links automatically; plug in a hotspot and it
  joins the party.
- **Works with most servers** — anything that supports "range" requests
  (i.e. most download sites and CDNs).

What it is **not**: not a torrent client, not a browser, not a way to bypass
paywalls. It downloads one file from one server — just faster, by using every
pipe you already pay for.

## Features

- **Link bonding** — one file, many links at once. Chunks go into a shared
  pool and every link's workers pull from it (*work stealing*), so whichever
  link is fastest right now automatically pulls the biggest share.
- **Auto-detection** — finds usable links (IPv4 + default route) on any Linux
  box; no config, no hardcoded interface names. Hotspot? Plug in, press
  🔄 Refresh.
- **Resume-safe** — progress is checkpointed to `<file>.resume.json` after
  every chunk; ⏸ Pause / ▶ Resume anytime.
- **Self-contained routing fix** — one password prompt (pkexec) installs the
  minimal policy-routing rules bonding needs. No external scripts.
- **FDM-style UI** — toolbar, striped download table, expandable per-link
  rows, details & log panel, status bar.
- **CLI mode** for scripts and servers.

## How the bonding works

Linux picks a connection's egress interface at `connect()` time and locks it
in — firewall tricks applied afterwards can't move it. But an *application*
can choose its link up front by binding each connection to a source IP
(`reqwest` `local_address`). For that to route correctly on a box where both
links share a subnet, the kernel needs policy rules like

```
ip route replace default via <gw> dev <iface> src <ip> table 10N
ip rule add pref 20N from <ip> lookup 10N
```

The **🔧 Fix routing** button writes exactly these (one pkexec prompt).

The split itself needs no speed probe: chunks (default 16 MB) are planned
uniformly and pushed into a shared pool; each link runs N workers that pop
chunks and download them bound to that link's IP. A faster link finishes its
chunks sooner and therefore pops more — the share follows *measured reality*,
not a one-off probe that a rate-limited server can lie to.

## Usage

### GUI

Launch from the app menu ("Download Rusher") or:

```bash
~/Desktop/downloadrusher/target/release/downloadrusher
```

- Paste the URL (or press **➕ New** to grab the clipboard URL) → **⬇ Download**
- **⚙ Settings** — tick/uncheck links, probe speeds, fix routing, chunk size,
  parallelism per link
- Click the filename in the table to expand/collapse the per-link rows
- **⏸ Pause** stops but keeps progress; **▶ Resume** continues
- If a link shows **⚠ not isolated**, press **🔧 Fix routing** once (asks for
  your password). Rules live until reboot — press it again after a reboot.

### CLI

```bash
./target/release/downloadrusher --cli <url> [--out FILE] [--chunk-mb N] [--parallel N]
```

### Demo

```bash
./target/release/downloadrusher --demo
```

Prefills a Debian ISO and starts downloading — used for the screenshots above.

## Building

```bash
cargo build --release
```

The ~20 MB binary in `target/release/downloadrusher` runs on any Linux box with
a close-enough glibc — copy it over and go.

## Requirements

- Linux with the `ip` command; `pkexec` for the routing fix
- Server must support HTTP Range requests (most CDNs do) — otherwise the app
  falls back to a single-connection download on the fastest link

## Notes

- On this machine: wired ~24–30 MB/s + 2.4 GHz Wi-Fi ~3–4 MB/s; a phone
  hotspot is often the better second link — connect it and tick its box.
- `speedbond` (the old kernel-routing experiment) is retired — Download Rusher
  maintains its own minimal policy rules.

## License

MIT — see [LICENSE](LICENSE).