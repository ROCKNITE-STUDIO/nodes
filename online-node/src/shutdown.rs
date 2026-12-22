use crate::client_server::NodeState;
use std::time::Duration;
use tokio::time::{sleep_until, Instant};

fn duration(raw: &str) -> u64 {
    raw.parse::<u64>()
        .ok()
        .filter(|n| *n <= 120 && raw.bytes().all(|b| b.is_ascii_digit()))
        .unwrap_or(10)
}

#[cfg(unix)]
fn restarting(jobs: &str, unit: &str) -> bool {
    jobs.lines().any(|line| {
        let mut fields = line.split_whitespace();
        fields.nth(1) == Some(unit) && fields.next() == Some("restart")
    })
}

#[cfg(unix)]
async fn signal() -> &'static str {
    use tokio::{
        process::Command,
        signal::unix::{signal, SignalKind},
        time::timeout,
    };
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM");
    let mut interrupt = signal(SignalKind::interrupt()).expect("SIGINT");
    tokio::select! {
        _ = interrupt.recv() => return "stopping",
        _ = term.recv() => {}
    }
    if let Ok(unit) = std::env::var("NODE_SYSTEMD_UNIT") {
        if unit.ends_with(".service") {
            let jobs = Command::new("systemctl")
                .args([
                    "--no-legend",
                    "--no-pager",
                    "--plain",
                    "--full",
                    "list-jobs",
                    "--",
                    &unit,
                ])
                .env("LC_ALL", "C")
                .kill_on_drop(true)
                .output();
            if let Ok(Ok(out)) = timeout(Duration::from_secs(1), jobs).await {
                if out.status.success() && restarting(&String::from_utf8_lossy(&out.stdout), &unit)
                {
                    return "restarting";
                }
            }
        }
    }
    "stopping"
}

#[cfg(not(unix))]
async fn signal() -> &'static str {
    tokio::signal::ctrl_c().await.expect("Ctrl+C");
    "stopping"
}

pub async fn wait(state: NodeState) {
    let status = signal().await;
    let seconds = duration(&std::env::var("NODE_SHUTDOWN_SECONDS").unwrap_or_default());
    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut left = seconds;
    tracing::info!("node {status} ({seconds}s)");
    while left > 0 {
        {
            let rooms = state.lobbies.lock().await;
            if rooms.total_players() == 0 {
                return;
            }
            rooms.announce(&state.config.node_id, status, left);
        }
        // Keep serving all sockets while the timer runs. Skip missed ticks.
        sleep_until(deadline - Duration::from_secs(left - 1)).await;
        left = (left - 1).min(
            deadline
                .saturating_duration_since(Instant::now())
                .as_secs_f64()
                .ceil() as u64,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn countdown_bounds() {
        assert_eq!(duration(""), 10);
        assert_eq!(duration("0"), 0);
        assert_eq!(duration("15"), 15);
        assert_eq!(duration("121"), 10);
    }

    #[cfg(unix)]
    #[test]
    fn only_own_restart_job_counts() {
        let jobs = " 12 one.service stop running\n 13 two.service restart running";
        assert!(restarting(jobs, "two.service"));
        assert!(!restarting(jobs, "one.service"));
        assert!(!restarting(jobs, "other.service"));
    }
}
