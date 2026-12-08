//! The free space of the runner's file systems (opngw ADR-0169 addendum, requirement 3): the
//! state directory and the engine's data directories. Little space left is a runner error in its
//! report, before containers, images or volumes fail to write.

use std::path::{Path, PathBuf};

/// Less than this much free is low, however large the file system.
const LOW_BYTES: u64 = 1 << 30;
/// Less than this share free (in percent) is low.
const LOW_PERCENT: u64 = 5;

/// The size and free space of a file system.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    pub total: u64,
    /// Free for unprivileged writers (without the blocks reserved for root).
    pub available: u64,
}

impl Space {
    /// Whether the free space is low: under 5 %, or under 1 GiB (on a file system smaller than
    /// 10 GiB: under a tenth of it).
    #[must_use]
    pub fn low(self) -> bool {
        let share = self.total / 100 * LOW_PERCENT;
        let floor = LOW_BYTES.min(self.total / 10);
        self.available < share.max(floor)
    }
}

/// The space of the file system `path` is on.
///
/// # Errors
///
/// `path` cannot be examined.
pub fn space(path: &Path) -> Result<Space, String> {
    let stat = rustix::fs::statvfs(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(Space {
        total: stat.f_blocks.saturating_mul(stat.f_frsize),
        available: stat.f_bavail.saturating_mul(stat.f_frsize),
    })
}

fn mib(bytes: u64) -> u64 {
    bytes >> 20
}

/// Each file system of `paths` once, named by its first path, with its space; paths that do not
/// exist are skipped.
fn file_systems(paths: &[PathBuf]) -> Vec<(PathBuf, Result<Space, String>)> {
    let mut seen = Vec::new();
    let mut found = Vec::new();
    for path in paths {
        let Ok(stat) = rustix::fs::stat(path) else {
            continue;
        };
        if seen.contains(&stat.st_dev) {
            continue;
        }
        seen.push(stat.st_dev);
        found.push((path.clone(), space(path)));
    }
    found
}

/// A runner error for each file system of `paths` with low free space (each file system once,
/// named by its first path); paths that do not exist are skipped.
#[must_use]
pub fn warnings(paths: &[PathBuf]) -> Vec<String> {
    file_systems(paths)
        .into_iter()
        .filter_map(|(path, space)| match space {
            Ok(space) if space.low() => Some(format!(
                "low disk space: {} has {} MiB of {} MiB free",
                path.display(),
                mib(space.available),
                mib(space.total)
            )),
            Ok(_) => None,
            Err(error) => Some(format!("disk space unknown: {error}")),
        })
        .collect()
}

/// How often the runner measures its disk for its report.
const MEASURE_EVERY: std::time::Duration = std::time::Duration::from_secs(300);

/// The latest measurement, sent with the next report (then taken: the control plane keeps it).
pub type Latest = std::sync::Arc<std::sync::Mutex<Option<opngw_proto::runner::DiskReport>>>;

/// The file systems of `paths` and the engine's volumes, now.
pub async fn measure(
    paths: &[PathBuf],
    engine: &crate::engine::Engine,
) -> opngw_proto::runner::DiskReport {
    let file_systems = file_systems(paths)
        .into_iter()
        .filter_map(|(path, space)| {
            let space = space.ok()?;
            Some(opngw_proto::runner::FileSystemSpace {
                path: path.to_string_lossy().into_owned(),
                total_bytes: space.total,
                available_bytes: space.available,
            })
        })
        .collect();
    let volumes = match engine.volume_usage().await {
        Ok(usage) => usage
            .into_iter()
            .map(|(name, used_bytes)| opngw_proto::runner::VolumeUsage { name, used_bytes })
            .collect(),
        Err(error) => {
            tracing::warn!(%error, "volume usage not measured");
            Vec::new()
        }
    };
    let measured_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));
    opngw_proto::runner::DiskReport {
        file_systems,
        volumes,
        measured_at,
    }
}

/// Measures the disk every few minutes into `latest`.
pub async fn watch(paths: Vec<PathBuf>, engine: crate::engine::Engine, latest: Latest) {
    loop {
        let report = measure(&paths, &engine).await;
        *latest
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(report);
        tokio::time::sleep(MEASURE_EVERY).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1 << 30;

    #[test]
    fn low_is_under_a_gibibyte_or_five_percent() {
        let low = |total, available| Space { total, available }.low();
        assert!(!low(100 * GIB, 10 * GIB));
        assert!(low(100 * GIB, 4 * GIB));
        assert!(!low(10 * GIB, 2 * GIB));
        assert!(low(10 * GIB, GIB - 1));
        assert!(low(4000 * GIB, 150 * GIB));
        assert!(!low(4000 * GIB, 250 * GIB));
        // A small file system: low only once nearly full.
        assert!(!low(GIB / 2, GIB / 4));
        assert!(low(GIB / 2, GIB / 100));
    }

    #[test]
    fn measures_each_file_system_once() {
        let here = std::env::temp_dir();
        let space = space(&here).unwrap();
        assert!(space.total > 0 && space.available <= space.total);
        let paths = [here.clone(), here, PathBuf::from("/does/not/exist")];
        // Twice the same file system, one missing path: at most one warning.
        assert!(warnings(&paths).len() <= 1);
    }
}
