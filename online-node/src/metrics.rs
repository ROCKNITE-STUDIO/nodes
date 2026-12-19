use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use online_protocol::{NodeMetricsSnapshot, NodeResources};


#[derive(Debug)]
struct Sample {
    at: Instant,
    cpu: Option<f64>,
    rx: u64,
    tx: u64,
    reading: NodeResources,
}

#[cfg(target_os = "linux")]
fn process_usage() -> (Option<f64>, Option<u64>) {
    // CLOCK_PROCESS_CPUTIME_ID includes all threads of the node process.
    let mut time = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: time is a writable timespec valid for this call.
    let ok = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut time) } == 0;
    let cpu = ok.then(|| time.tv_sec as f64 + time.tv_nsec as f64 / 1e9);
    let rss = std::fs::read_to_string("/proc/self/status").ok().and_then(|status| {
        status.lines().find_map(|line| line.strip_prefix("VmRSS:"))?
            .split_whitespace().next()?.parse::<u64>().ok()?.checked_mul(1024)
    });
    (cpu, rss)
}

#[cfg(not(target_os = "linux"))]
fn process_usage() -> (Option<f64>, Option<u64>) {
    (None, None)
}

/// Compteurs/jauges locaux au node, légers (atomics).
/// Ils sont remontés à MAIN périodiquement via `state_report` (jamais pollés).
/// Ces métriques ne conditionnent JAMAIS le gameplay : leur perte est bénigne.
#[derive(Debug, Default)]
pub struct NodeMetrics {
    enabled: bool,
    received: AtomicU64,
    sent: AtomicU64,
    previous: Mutex<Option<Sample>>,
    pub connections: AtomicU64,
    pub connections_rejected: AtomicU64,
    pub relay_messages: AtomicU64,
    pub relay_bytes: AtomicU64,
    pub auth_cache_hits: AtomicU64,
    pub auth_cache_misses: AtomicU64,
    pub main_connection_status: AtomicU64,
}

impl NodeMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            enabled: std::env::var("NODE_RESOURCE_METRICS").as_deref() == Ok("1"),
            ..Self::default()
        })
    }

    pub fn received(&self, len: usize) {
        if self.enabled { self.received.fetch_add(len as u64, Ordering::Relaxed); }
    }

    pub fn sent(&self, len: usize) {
        if self.enabled { self.sent.fetch_add(len as u64, Ordering::Relaxed); }
    }

    fn resources(&self) -> Option<NodeResources> {
        if !self.enabled {
            return None;
        }
        let mut previous = self.previous.lock().ok()?;
        let at = Instant::now();
        if let Some(old) = previous.as_ref() {
            if at.duration_since(old.at).as_secs() < 1 {
                return Some(old.reading.clone());
            }
        }
        let (cpu, rss_bytes) = process_usage();
        let rx = self.received.load(Ordering::Relaxed);
        let tx = self.sent.load(Ordering::Relaxed);
        let mut out = NodeResources { rss_bytes, ..Default::default() };
        if let Some(old) = previous.as_ref() {
            let dt = at.duration_since(old.at).as_secs_f64();
            out.cpu_percent = cpu.zip(old.cpu).map(|(n, o)| (n - o).max(0.0) * 100.0 / dt);
            out.rx_bytes_per_sec = Some(((rx - old.rx) as f64 / dt).round() as u64);
            out.tx_bytes_per_sec = Some(((tx - old.tx) as f64 / dt).round() as u64);
        }
        *previous = Some(Sample { at, cpu, rx, tx, reading: out.clone() });
        Some(out)
    }

    pub fn snapshot(&self) -> NodeMetricsSnapshot {
        NodeMetricsSnapshot {
            resources: self.resources(),
            connections: self.connections.load(Ordering::Relaxed) as u32,
            connections_rejected: self.connections_rejected.load(Ordering::Relaxed),
            relay_messages_total: self.relay_messages.load(Ordering::Relaxed),
            relay_bytes_total: self.relay_bytes.load(Ordering::Relaxed),
            auth_cache_hits_total: self.auth_cache_hits.load(Ordering::Relaxed),
            auth_cache_misses_total: self.auth_cache_misses.load(Ordering::Relaxed),
            main_connection_status: self.main_connection_status.load(Ordering::Relaxed),
        }
    }
}
