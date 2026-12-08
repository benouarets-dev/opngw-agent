//! The runner's memory for its report (M18 placement by memory budget, opngw-proto
//! `RunnerReport.memory`): what its workloads may use and what is available. The control plane
//! places workloads by the sum of their memory budgets against the total minus a reserve.
//!
//! The total is the machine's (`MemTotal` of `/proc/meminfo`), or the limit of the cgroup the
//! runner lives in when that is lower (an LXC container, a systemd slice with `MemoryMax`).

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use opngw_proto::runner::MemoryReport;

/// How often the runner measures its memory (with its disk).
const MEASURE_EVERY: Duration = Duration::from_mins(5);

/// The latest measurement, sent with the next report (then taken: the control plane keeps it).
pub type Latest = Arc<Mutex<Option<MemoryReport>>>;

/// `(MemTotal, MemAvailable)` in bytes from the text of `/proc/meminfo`.
fn meminfo(text: &str) -> Option<(u64, u64)> {
    let field = |name: &str| {
        text.lines().find_map(|line| {
            let rest = line.strip_prefix(name)?.strip_prefix(':')?;
            let kib: u64 = rest.trim().trim_end_matches("kB").trim().parse().ok()?;
            kib.checked_mul(1024)
        })
    };
    let total = field("MemTotal")?;
    let available = field("MemAvailable").unwrap_or(0).min(total);
    Some((total, available))
}

/// `(limit, limit minus usage)` in bytes of a cgroup v2 `memory.max` and `memory.current`; none
/// without a limit (`max`).
fn cgroup(max: &str, current: &str) -> Option<(u64, u64)> {
    let limit: u64 = max.trim().parse().ok()?;
    let used: u64 = current.trim().parse().unwrap_or(0);
    Some((limit, limit.saturating_sub(used)))
}

/// The memory of the machine, capped by the runner's cgroup limit.
fn combine(machine: (u64, u64), limit: Option<(u64, u64)>) -> (u64, u64) {
    match limit {
        Some((total, free)) if total < machine.0 => (total, free.min(machine.1)),
        _ => machine,
    }
}

/// The memory now; none where `/proc/meminfo` cannot be read (not Linux).
#[must_use]
pub fn measure() -> Option<MemoryReport> {
    let machine = meminfo(&std::fs::read_to_string("/proc/meminfo").ok()?)?;
    let limit = std::fs::read_to_string("/sys/fs/cgroup/memory.max")
        .ok()
        .and_then(|max| {
            let current =
                std::fs::read_to_string("/sys/fs/cgroup/memory.current").unwrap_or_default();
            cgroup(&max, &current)
        });
    let (total_bytes, available_bytes) = combine(machine, limit);
    let measured_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
    Some(MemoryReport {
        total_bytes,
        available_bytes,
        measured_at,
    })
}

/// Measures the memory every few minutes into `latest`.
pub async fn watch(latest: Latest) {
    loop {
        if let Some(report) = measure() {
            *latest.lock().unwrap_or_else(PoisonError::into_inner) = Some(report);
        }
        tokio::time::sleep(MEASURE_EVERY).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    #[test]
    fn meminfo_gives_total_and_available() {
        let text = "MemTotal:       16384000 kB\nMemFree:         1000000 kB\nMemAvailable:    8192000 kB\nBuffers:          100 kB\n";
        assert_eq!(meminfo(text), Some((16_384_000 * 1024, 8_192_000 * 1024)));
        assert_eq!(meminfo("MemFree: 1 kB\n"), None);
        // Without MemAvailable (old kernels) nothing counts as available.
        assert_eq!(meminfo("MemTotal: 4 kB\n"), Some((4096, 0)));
    }

    #[test]
    fn a_lower_cgroup_limit_caps_the_machine() {
        assert_eq!(cgroup("max\n", "123\n"), None);
        assert_eq!(
            cgroup("4294967296\n", "1073741824\n"),
            Some((4 * GIB, 3 * GIB))
        );
        let machine = (16 * GIB, 10 * GIB);
        assert_eq!(combine(machine, None), machine);
        assert_eq!(
            combine(machine, Some((4 * GIB, 3 * GIB))),
            (4 * GIB, 3 * GIB)
        );
        // Free in the cgroup, but not on the machine.
        assert_eq!(
            combine((16 * GIB, GIB), Some((4 * GIB, 3 * GIB))),
            (4 * GIB, GIB)
        );
        // A limit above the machine changes nothing.
        assert_eq!(combine(machine, Some((32 * GIB, 30 * GIB))), machine);
    }
}
