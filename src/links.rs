//! Network link detection: interfaces with an IPv4 address and a default
//! route, plus a policy-routing sanity check.
//!
//! Why the routing check matters: binding a socket to a source IP only makes
//! the kernel pick the intended link if a policy rule like
//!   `from <ip> lookup <table>`  (speedbond)
//! exists. Without it, both links live on the same subnet and the kernel
//! sends everything out the lower-metric (wired) interface anyway.

use std::process::Command;

#[derive(Debug, Clone)]
pub struct Link {
    pub iface: String,
    pub ip: String,
    /// true if `ip route get <dst> from <ip>` egresses via this interface
    pub routing_ok: bool,
}

fn ip_json(args: &[&str]) -> Option<serde_json::Value> {
    let out = Command::new("ip").args(args).output().ok()?;
    if !out.status.success() {
        return None;
    }
    serde_json::from_slice(&out.stdout).ok()
}

fn check_routing(iface: &str, ip: &str) -> bool {
    match ip_json(&["-j", "route", "get", "8.8.8.8", "from", ip]) {
        Some(v) => {
            // `ip -j route get` returns a one-element ARRAY
            let entry = match v.as_array() {
                Some(arr) => arr.first(),
                None => Some(&v),
            };
            entry
                .and_then(|e| e.get("dev"))
                .and_then(|d| d.as_str())
                == Some(iface)
        }
        None => false,
    }
}

/// Interfaces that have an IPv4 address AND a default route, skipping
/// loopback/virtual/docker devices. Each carries a routing sanity flag.
pub fn detect_links() -> Vec<Link> {
    let mut default_ifaces: Vec<String> = Vec::new();
    if let Some(v) = ip_json(&["-j", "route", "show", "default"]) {
        if let Some(arr) = v.as_array() {
            for r in arr {
                if let Some(dev) = r.get("dev").and_then(|d| d.as_str()) {
                    default_ifaces.push(dev.to_string());
                }
            }
        }
    }

    let mut links = Vec::new();
    if let Some(v) = ip_json(&["-j", "-4", "addr", "show", "scope", "global"]) {
        if let Some(arr) = v.as_array() {
            for e in arr {
                let ifname = e.get("ifname").and_then(|s| s.as_str()).unwrap_or("");
                let skip = ifname.is_empty()
                    || ifname.starts_with("lo")
                    || ifname.starts_with("docker")
                    || ifname.starts_with("virbr")
                    || ifname.starts_with("br-")
                    || ifname.starts_with("veth")
                    || ifname.starts_with("tun")
                    || ifname.starts_with("tap");
                if skip || !default_ifaces.iter().any(|d| d == ifname) {
                    continue;
                }
                if let Some(infos) = e.get("addr_info").and_then(|a| a.as_array()) {
                    for info in infos {
                        if let Some(local) = info.get("local").and_then(|s| s.as_str()) {
                            let routing_ok = check_routing(ifname, local);
                            links.push(Link {
                                iface: ifname.to_string(),
                                ip: local.to_string(),
                                routing_ok,
                            });
                        }
                    }
                }
            }
        }
    }
    links
}

/// Default gateway for an interface (e.g. "192.168.1.1").
fn default_gateway(iface: &str) -> Option<String> {
    let out = Command::new("ip")
        .args(["-4", "route", "show", "default", "dev", iface])
        .output()
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let line = text.lines().next()?;
    let mut it = line.split_whitespace();
    while let Some(w) = it.next() {
        if w == "via" {
            return it.next().map(|s| s.to_string());
        }
    }
    None
}

/// Self-contained policy-routing fix (no speedbond needed on the target
/// system). Runs ONE pkexec prompt that adds, per link:
///   ip route replace default via <gw> dev <iface> src <ip> table <100+i>
///   ip rule add pref <200+i> from <ip> lookup <100+i>
/// so connections bound to that source IP egress via the intended interface.
pub fn fix_routing(links: &[Link]) -> Result<String, String> {
    if links.is_empty() {
        return Err("no links selected".to_string());
    }
    let mut cmds = String::new();
    for (i, l) in links.iter().enumerate() {
        let gw = default_gateway(&l.iface)
            .ok_or_else(|| format!("no default route via {}", l.iface))?;
        let table = 100 + i as u32;
        let pref = 200 + i as u32;
        cmds.push_str(&format!(
            "ip route replace default via {} dev {} src {} table {} ; ",
            gw, l.iface, l.ip, table
        ));
        cmds.push_str(&format!(
            "ip rule del pref {} 2>/dev/null ; ip rule add pref {} from {} lookup {} ; ",
            pref, pref, l.ip, table
        ));
    }
    let status = Command::new("pkexec")
        .args(["bash", "-c", &cmds])
        .status()
        .map_err(|e| format!("could not run pkexec: {}", e))?;
    if status.success() {
        Ok(format!(
            "Routing rules applied for {} link(s).",
            links.len()
        ))
    } else {
        Err("pkexec failed or was cancelled".to_string())
    }
}