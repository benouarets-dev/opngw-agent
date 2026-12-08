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

/// A runner error for each file system of `paths` with low free space (each file system once,
/// named by its first path); paths that do not exist are skipped.
#[must_use]
pub fn warnings(paths: &[PathBuf]) -> Vec<String> {
    let mut seen = Vec::new();
    let mut warnings = Vec::new();
    for path in paths {
        let Ok(stat) = rustix::fs::stat(path) else {
            continue;
        };
        if seen.contains(&stat.st_dev) {
            continue;
        }
        seen.push(stat.st_dev);
        match space(path) {
            Ok(space) if space.low() => warnings.push(format!(
                "low disk space: {} has {} MiB of {} MiB free",
                path.display(),
                mib(space.available),
                mib(space.total)
            )),
            Ok(_) => {}
            Err(error) => warnings.push(format!("disk space unknown: {error}")),
        }
    }
    warnings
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
