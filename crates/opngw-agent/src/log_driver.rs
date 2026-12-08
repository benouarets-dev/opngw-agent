//! The log driver of the containerd engine (opngw ADR-0169 addendum, requirement 3): containerd's
//! shim starts `opngw-agent log-driver <dir>` for each task (`binary://` stdio) with the
//! container's stdout on fd 3, its stderr on fd 4 and a readiness pipe on fd 5. Each line becomes a
//! JSON line `{"time", "stream", "log"}` in `<dir>/output.log`, rotated at 10 MiB with three
//! files kept, like the Docker engine's `json-file` driver with the runner's settings.
//!
//! The descriptors are opened through `/proc/self/fd` (no unsafe code); the shim takes one byte on
//! the readiness pipe as "ready".
//!
//! The driver holds an exclusive lock on `<dir>/driver.lock` while it runs, so the engine can
//! report a container's exit only once its output is written (as Docker waits for its log
//! copiers); and it ignores the shim's `SIGTERM` after the task ended, so it drains both streams
//! to their end, a last line without a newline included.

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Read as _, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// The current file; older ones are `output.log.1` and `output.log.2`.
pub const FILE: &str = "output.log";
/// Rotation: size of one file, and how many are kept.
pub const MAX_SIZE: u64 = 10 << 20;
pub const MAX_FILES: usize = 3;
/// The lock a running driver holds.
const LOCK: &str = "driver.lock";
/// The longest line kept whole; longer ones are split (as Docker does at 16 KiB).
const MAX_LINE: usize = 16 << 10;

/// A size-rotated log file.
pub struct Rotating {
    dir: PathBuf,
    file: File,
    size: u64,
    max_size: u64,
}

impl Rotating {
    /// # Errors
    ///
    /// The directory or the file cannot be created.
    pub fn open(dir: &Path, max_size: u64) -> Result<Self, String> {
        std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
        let path = dir.join(FILE);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let size = file.metadata().map_or(0, |m| m.len());
        Ok(Self {
            dir: dir.to_owned(),
            file,
            size,
            max_size,
        })
    }

    /// Appends one entry, rotating first when the file is full.
    ///
    /// # Errors
    ///
    /// The file cannot be written or rotated.
    pub fn write(&mut self, stream: &str, text: &str) -> Result<(), String> {
        let time = time::OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap_or_default();
        let mut line =
            serde_json::json!({ "time": time, "stream": stream, "log": text }).to_string();
        line.push('\n');
        if self.size > 0 && self.size + line.len() as u64 > self.max_size {
            self.rotate()?;
        }
        self.file
            .write_all(line.as_bytes())
            .map_err(|e| e.to_string())?;
        self.size += line.len() as u64;
        Ok(())
    }

    fn rotate(&mut self) -> Result<(), String> {
        let name = |n: usize| {
            if n == 0 {
                self.dir.join(FILE)
            } else {
                self.dir.join(format!("{FILE}.{n}"))
            }
        };
        for n in (0..MAX_FILES - 1).rev() {
            let _ = std::fs::rename(name(n), name(n + 1));
        }
        *self = Self::open(&self.dir, self.max_size)?;
        Ok(())
    }
}

/// Copies one stream line by line into the log.
fn copy(input: impl std::io::Read, stream: &str, log: &Mutex<Rotating>) {
    let mut reader = BufReader::with_capacity(MAX_LINE, input);
    let mut buffer = Vec::new();
    loop {
        buffer.clear();
        let read = (&mut reader)
            .take(MAX_LINE as u64)
            .read_until(b'\n', &mut buffer);
        match read {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let text = String::from_utf8_lossy(&buffer);
                let text = text.strip_suffix('\n').unwrap_or(&text);
                if let Ok(mut log) = log.lock()
                    && let Err(error) = log.write(stream, text)
                {
                    eprintln!("opngw log driver: {error}");
                }
            }
        }
    }
}

/// Runs the driver until both streams close.
///
/// # Errors
///
/// The log directory or a descriptor of the shim cannot be opened.
pub fn run(dir: &Path) -> Result<(), String> {
    let log = Arc::new(Mutex::new(Rotating::open(dir, MAX_SIZE)?));
    let lock = lock_file(dir)?;
    // Held until the driver ends: a driver of the container's previous task finishes first.
    rustix::fs::flock(&lock, rustix::fs::FlockOperation::LockExclusive)
        .map_err(|e| format!("{LOCK}: {e}"))?;
    // The shim closes the streams, then sends SIGTERM "to flush and exit" (and SIGKILL 12 s
    // later): the driver ends at the streams' end instead, with everything written.
    let _terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
    let open =
        |fd: u8| File::open(format!("/proc/self/fd/{fd}")).map_err(|e| format!("fd {fd}: {e}"));
    let (stdout, stderr) = (open(3)?, open(4)?);
    let threads: Vec<_> = [(stdout, "stdout"), (stderr, "stderr")]
        .into_iter()
        .map(|(input, stream)| {
            let log = Arc::clone(&log);
            std::thread::spawn(move || copy(input, stream, &log))
        })
        .collect();
    // Ready: the shim waits for one byte (or the end) on this pipe before it starts the task.
    OpenOptions::new()
        .write(true)
        .open("/proc/self/fd/5")
        .and_then(|mut ready| ready.write_all(&[1]))
        .map_err(|e| format!("fd 5: {e}"))?;
    for thread in threads {
        let _ = thread.join();
    }
    Ok(())
}

fn lock_file(dir: &Path) -> Result<File, String> {
    let path = dir.join(LOCK);
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Whether no driver writes into `dir` any more, after waiting at most `limit` for it (a
/// directory without a driver: at once).
pub async fn drained(dir: &Path, limit: std::time::Duration) -> bool {
    let Ok(lock) = File::open(dir.join(LOCK)) else {
        return true;
    };
    let deadline = std::time::Instant::now() + limit;
    loop {
        if rustix::fs::flock(&lock, rustix::fs::FlockOperation::NonBlockingLockShared).is_ok() {
            let _ = rustix::fs::flock(&lock, rustix::fs::FlockOperation::Unlock);
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// The last `tail` entries of a container's log, oldest first: `(stream, time, text)`.
///
/// # Errors
///
/// A log file cannot be read.
pub fn read(dir: &Path, tail: usize) -> Result<Vec<(String, String, String)>, String> {
    let mut entries = Vec::new();
    for n in (0..MAX_FILES).rev() {
        let path = if n == 0 {
            dir.join(FILE)
        } else {
            dir.join(format!("{FILE}.{n}"))
        };
        let text = match std::fs::read_to_string(&path) {
            Ok(text) => text,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(format!("{}: {e}", path.display())),
        };
        for line in text.lines() {
            if let Ok(entry) = serde_json::from_str::<serde_json::Value>(line) {
                entries.push((
                    entry["stream"].as_str().unwrap_or("stdout").to_owned(),
                    entry["time"].as_str().unwrap_or_default().to_owned(),
                    entry["log"].as_str().unwrap_or_default().to_owned(),
                ));
            }
        }
    }
    let skip = entries.len().saturating_sub(tail);
    Ok(entries.split_off(skip))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_rotate_and_read_back_in_order() {
        let dir = std::env::temp_dir().join(format!("opngw-log-driver-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut log = Rotating::open(&dir, 200).unwrap();
        for n in 0..20 {
            log.write(
                if n % 2 == 0 { "stdout" } else { "stderr" },
                &format!("line {n}"),
            )
            .unwrap();
        }
        assert!(dir.join(format!("{FILE}.1")).exists());
        assert!(dir.join(format!("{FILE}.2")).exists());
        assert!(!dir.join(format!("{FILE}.3")).exists(), "three files kept");
        let last = read(&dir, 3).unwrap();
        let texts: Vec<_> = last.iter().map(|(s, _, t)| format!("{s} {t}")).collect();
        assert_eq!(
            texts,
            ["stderr line 17", "stdout line 18", "stderr line 19"]
        );
        assert!(last.iter().all(|(_, time, _)| time.ends_with('Z')));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn long_lines_are_split_and_streams_kept_apart() {
        let dir = std::env::temp_dir().join(format!("opngw-log-split-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let log = Mutex::new(Rotating::open(&dir, MAX_SIZE).unwrap());
        let oversized = "x".repeat(MAX_LINE + 10);
        copy(format!("a\n{oversized}\nb").as_bytes(), "stderr", &log);
        let entries = read(&dir, 10).unwrap();
        let lengths: Vec<_> = entries.iter().map(|(_, _, t)| t.len()).collect();
        assert_eq!(lengths, [1, MAX_LINE, 10, 1]);
        assert!(entries.iter().all(|(s, _, _)| s == "stderr"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
