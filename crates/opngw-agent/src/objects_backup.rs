//! Backups of Durable Objects (opngw ADR-0092). The control plane keeps the schedule: every
//! [`TICK`] the runner calls `Runner/ObjectBackups` with the outcome of the backups it took and
//! gets the environments that are due. For each it copies the databases that changed since its
//! last backup into the runners' backup bucket and writes a manifest:
//!
//! - `objects/<tenant>/<application>/<environment>/files/<sha256>`: one database (an object's
//!   `<id>.sqlite` or a namespace's `metadata.sqlite`), named by the SHA-256 of its bytes, so an
//!   unchanged object is never uploaded twice;
//! - `…/backups/<unix ms>.json`: the files of one backup (`{"version", "taken_at_ms", "runner",
//!   "request", "files": [{"path", "sha256", "size"}]}`).
//!
//! **Consistency** (checked with workerd 1.20261113.1, ADR-0092 §1): workerd uses SQLite's own
//! locks in WAL mode and sets no busy timeout, so a write lock of ours would fail an object's
//! next call. The runner therefore never writes to an object's database: an open object (its
//! `-wal` or `-shm` exists) is copied with SQLite's online backup from a read-only connection, in
//! one step (one read transaction, a committed state); a closed one (workerd deletes both files
//! when it evicts an object) is copied as a file, kept only when the file did not change during
//! the copy and no `-wal` appeared. Every copy passes `PRAGMA quick_check`.
//!
//! A restore ([`restore`]) runs before an object host's next generation starts, once per request
//! (the marker [`MARKER`] in the environment's directory); its outcome goes to the control plane
//! with the next call ([`RestoreReports`]).
//!
//! **Directories** (ADR-0092 addendum): the runner makes each namespace directory itself before
//! the host starts ([`namespace_dir`]): without `CAP_CHOWN` it stays the runner's, with mode
//! [`GUARDED`] (workerd writes as "others", the runner only reads), so the runner can move it
//! while the host is stopped but none of its read-only SQLite connections can create a `-wal` or
//! `-shm` workerd could not write. A restore moves data only inside the environment's directory:
//! a namespace directory workerd made itself (agents before 0.1.6) can be renamed there, not into
//! another directory.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use opngw_core::workload::Assignment;
use opngw_database::backup::ObjectStore;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, RwLock, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::run::authorized;

/// How often the runner asks which backups are due (and reports the last ones).
const TICK: Duration = Duration::from_secs(15);
/// How long the runner waits before asking a control plane without `ObjectBackups` again.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
const OBJECT_BACKUPS: &str = "/opngw.runner.v1.Runner/ObjectBackups";
/// Backups older than this are removed; the two newest are always kept.
const RETENTION: Duration = Duration::from_hours(7 * 24);
/// The variable a deployment puts a requested restore in (`{"id", "backup"}`).
pub const RESTORE_VARIABLE: &str = "OPNGW_OBJECTS_RESTORE";
/// The id of the restore applied to an environment's directory.
pub const MARKER: &str = ".opngw-restored";
/// A restore moves each namespace it replaces to `.opngw-replaced.<namespace>` next to it (one set,
/// the last one); agent 0.1.5 used a directory of this name.
const REPLACED: &str = ".opngw-replaced";
/// A replaced namespace the runner cannot remove (workerd made it, before agent 0.1.6) is moved to
/// `.opngw-stale-<unix ms>-<n>` instead, once.
const STALE: &str = ".opngw-stale";
/// Mode of a namespace directory the runner made and could not give to workerd's user (no
/// `CAP_CHOWN`): workerd ("others") reads and writes, the runner (its owner) only reads and
/// lists. The runner lifts it only while the host is stopped, under [`Lock`].
pub const GUARDED: u32 = 0o577;
/// Where a restore puts the downloaded files before they replace the current ones.
const STAGING: &str = ".opngw-restore";
/// Attempts to copy a database that keeps changing.
const ATTEMPTS: usize = 6;
/// User of workerd in an object host (ADR-0091).
const WORKERD_USER: u32 = 65534;

/// One lock for the `objects` volume: a backup and a restore never run at the same time.
pub type Lock = Arc<Mutex<()>>;

/// `opngw.runner.v1.ObjectBackupsRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ObjectBackupsRequest {
    #[prost(message, repeated, tag = "1")]
    pub reports: Vec<ObjectBackupReport>,
    #[prost(message, repeated, tag = "2")]
    pub restores: Vec<ObjectRestoreReport>,
}

/// `opngw.runner.v1.ObjectRestoreReport`: a restore applied to an environment, or why it failed.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ObjectRestoreReport {
    #[prost(string, tag = "1")]
    pub application: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    /// The restore's id (`OPNGW_OBJECTS_RESTORE`).
    #[prost(string, tag = "3")]
    pub id: String,
    /// Empty when it was applied.
    #[prost(string, tag = "4")]
    pub error: String,
    /// Database files put in place.
    #[prost(uint64, tag = "5")]
    pub files: u64,
}

impl ObjectRestoreReport {
    /// The report of a restore of the environment in `subdir` (`<tenant>/<application>/<environment>`).
    #[must_use]
    pub fn new(subdir: &str, id: &str, outcome: Result<usize, String>) -> Self {
        let mut parts = subdir.split('/').skip(1);
        let (files, error) = match outcome {
            Ok(files) => (files as u64, String::new()),
            Err(error) => (0, error.chars().take(1024).collect()),
        };
        Self {
            application: parts.next().unwrap_or_default().to_owned(),
            environment: parts.next().unwrap_or_default().to_owned(),
            id: id.to_owned(),
            error,
            files,
        }
    }
}

/// Outcomes of restores, from the isolate hosts to the next `ObjectBackups` call, which they wake.
#[derive(Debug, Default)]
pub struct RestoreReports {
    queue: std::sync::Mutex<Vec<ObjectRestoreReport>>,
    wake: tokio::sync::Notify,
}

impl RestoreReports {
    pub fn push(&self, report: ObjectRestoreReport) {
        if let Ok(mut queue) = self.queue.lock() {
            queue.push(report);
        }
        self.wake.notify_one();
    }

    fn take(&self) -> Vec<ObjectRestoreReport> {
        self.queue
            .lock()
            .map_or_else(|_| Vec::new(), |mut queue| std::mem::take(&mut *queue))
    }
}

/// `opngw.runner.v1.ObjectBackupReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ObjectBackupReport {
    #[prost(string, tag = "1")]
    pub application: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    #[prost(string, tag = "3")]
    pub request: String,
    #[prost(string, tag = "4")]
    pub backup: String,
    #[prost(uint64, tag = "5")]
    pub files: u64,
    #[prost(uint64, tag = "6")]
    pub bytes: u64,
    #[prost(uint64, tag = "7")]
    pub uploaded_bytes: u64,
    #[prost(string, tag = "8")]
    pub error: String,
    #[prost(string, repeated, tag = "9")]
    pub removed: Vec<String>,
}

/// `opngw.runner.v1.ObjectBackupsResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ObjectBackupsResponse {
    #[prost(message, repeated, tag = "1")]
    pub due: Vec<ObjectBackupDue>,
}

/// `opngw.runner.v1.ObjectBackupDue`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ObjectBackupDue {
    #[prost(string, tag = "1")]
    pub tenant: String,
    #[prost(string, tag = "2")]
    pub application: String,
    #[prost(string, tag = "3")]
    pub environment: String,
    #[prost(string, tag = "4")]
    pub request: String,
}

/// A backup's manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub taken_at_ms: u64,
    #[serde(default)]
    pub runner: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub request: String,
    pub files: Vec<ManifestFile>,
}

/// One database of a backup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestFile {
    /// `<namespace>/<file>.sqlite`, relative to the environment's directory.
    pub path: String,
    pub sha256: String,
    pub size: u64,
}

/// A requested restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Restore {
    pub id: String,
    /// The backup's id (unix milliseconds).
    pub backup: String,
    /// A Durable Object class moved here from another application (opngw ADR-0134 §2): the
    /// source environment (`<tenant>/<application>/<environment>`, whose backup `backup` is) and
    /// the namespace's unique key, the only namespace taken from it. `None`: a restore of the
    /// environment's own backup.
    pub import: Option<(String, String)>,
}

/// The variable a deployment puts Durable Object classes moved from another application in
/// (opngw ADR-0134 §2): `[{"id", "source", "backup", "key"}]`.
pub const IMPORT_VARIABLE: &str = "OPNGW_OBJECTS_IMPORT";
/// The ids of the imports applied to an environment's directory, one per line.
pub const IMPORTED: &str = ".opngw-imported";
/// Most imports one deployment carries.
const MAX_IMPORTS: usize = 16;

/// The imports a workload's variables request (well-formed ones only).
#[must_use]
pub fn imports(env: &BTreeMap<String, String>) -> Vec<Restore> {
    let Some(list) = env
        .get(IMPORT_VARIABLE)
        .and_then(|v| serde_json::from_str::<Vec<serde_json::Value>>(v).ok())
    else {
        return Vec::new();
    };
    let token = |s: &str, max: usize| {
        !s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    list.iter()
        .take(MAX_IMPORTS)
        .filter_map(|v| {
            let field = |k: &str| v.get(k).and_then(serde_json::Value::as_str);
            let (id, source, backup, key) = (
                field("id")?,
                field("source")?,
                field("backup")?,
                field("key")?,
            );
            let parts: Vec<&str> = source.split('/').collect();
            (token(id, 64)
                && token(backup, 20)
                && backup.bytes().all(|b| b.is_ascii_digit())
                && parts.len() == 3
                && parts.iter().all(|p| token(p, 64))
                && safe_name(key))
            .then(|| Restore {
                id: id.to_owned(),
                backup: backup.to_owned(),
                import: Some((source.to_owned(), key.to_owned())),
            })
        })
        .collect()
}

/// The restore a workload's variables request, if any (and well-formed).
#[must_use]
pub fn requested(env: &BTreeMap<String, String>) -> Option<Restore> {
    let value: serde_json::Value = serde_json::from_str(env.get(RESTORE_VARIABLE)?).ok()?;
    let id = value.get("id")?.as_str()?;
    let backup = value.get("backup")?.as_str()?;
    let token = |s: &str, max: usize| {
        !s.is_empty() && s.len() <= max && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    (token(id, 64) && token(backup, 20) && backup.bytes().all(|b| b.is_ascii_digit())).then(|| {
        Restore {
            id: id.to_owned(),
            backup: backup.to_owned(),
            import: None,
        }
    })
}

/// Whether a restore still has to be applied to the environment's directory.
#[must_use]
pub fn pending(dir: &Path, restore: &Restore) -> bool {
    if restore.import.is_some() {
        return std::fs::read_to_string(dir.join(IMPORTED))
            .map_or(true, |done| !done.lines().any(|l| l.trim() == restore.id));
    }
    std::fs::read_to_string(dir.join(MARKER)).map_or(true, |done| done.trim() != restore.id)
}

/// The bucket prefix of an environment's backups: `objects/<tenant>/<application>/<environment>/`.
#[must_use]
pub fn prefix(subdir: &str) -> String {
    format!("objects/{subdir}/")
}

/// inode, size and modification time (ns) of a file; `None` when it does not exist.
type Sig = Option<(u64, u64, i128)>;

fn sig(path: &Path) -> Sig {
    use std::os::unix::fs::MetadataExt;
    let meta = std::fs::metadata(path).ok()?;
    Some((
        meta.ino(),
        meta.size(),
        i128::from(meta.mtime()) * 1_000_000_000 + i128::from(meta.mtime_nsec()),
    ))
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

/// A database's file and its WAL as the last backup saw them.
fn seen(path: &Path) -> (Sig, Sig) {
    (sig(path), sig(&sibling(path, "-wal")))
}

/// The databases of an environment's directory, relative to it: `<namespace>/<file>.sqlite`,
/// namespaces being the directories not starting with `.`; sorted.
fn databases(dir: &Path) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    let namespaces = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(found),
        Err(e) => return Err(format!("{}: {e}", dir.display())),
    };
    for namespace in namespaces.filter_map(Result::ok) {
        let name = namespace.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') || !namespace.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        let Ok(files) = std::fs::read_dir(namespace.path()) else {
            continue;
        };
        for file in files.filter_map(Result::ok) {
            let file_name = file.file_name().to_string_lossy().into_owned();
            if file_name.ends_with(".sqlite") && file.file_type().is_ok_and(|t| t.is_file()) {
                found.push(format!("{name}/{file_name}"));
            }
        }
    }
    found.sort();
    Ok(found)
}

/// A file name that a manifest may name: letters, digits, `.`, `_` and `-`, not starting with a
/// `.`.
fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 255
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn safe_path(path: &str) -> bool {
    path.split_once('/').is_some_and(|(namespace, file)| {
        safe_name(namespace)
            && safe_name(file)
            && Path::new(file)
                .extension()
                .is_some_and(|extension| extension == "sqlite")
    })
}

/// Copies one database consistently to `dst` (a new file) without writing to it; `None` when it
/// disappeared. Blocking.
///
/// # Errors
///
/// It cannot be read, kept changing, or the copy fails its check.
pub fn snapshot(src: &Path, dst: &Path) -> Result<Option<(String, u64)>, String> {
    let wal = sibling(src, "-wal");
    let shm = sibling(src, "-shm");
    let mut last = String::new();
    for _ in 0..ATTEMPTS {
        let _ = std::fs::remove_file(dst);
        if wal.exists() || shm.exists() {
            // Open: SQLite's online backup in one step, from a read-only connection.
            match online(src, dst) {
                Ok(()) => return checked(dst).map(Some),
                Err(error) => {
                    last = error;
                    continue;
                }
            }
        }
        // Closed: its file changes only after workerd opened it, which creates the WAL first.
        let before = sig(src);
        if before.is_none() {
            return Ok(None);
        }
        if let Err(error) = std::fs::copy(src, dst) {
            if error.kind() == std::io::ErrorKind::NotFound {
                return Ok(None);
            }
            last = format!("{}: {error}", src.display());
            continue;
        }
        if sig(src) == before && !wal.exists() {
            return checked(dst).map(Some);
        }
        last = "it changed while it was copied".into();
    }
    Err(format!("{}: {last}", src.display()))
}

/// A URI of `path` for SQLite with `params`.
pub(crate) fn uri(path: &Path, params: &str) -> String {
    format!(
        "file:{}?{params}",
        path.to_string_lossy()
            .replace('%', "%25")
            .replace('?', "%3f")
            .replace('#', "%23")
    )
}

/// A read-only connection to a database workerd may have open: its `-shm` opened read-only
/// (`readonly_shm`) whatever its mode, as §1 of ADR-0092 measured, so the runner never writes
/// into a file of workerd's.
pub(crate) fn read_only(path: &Path) -> rusqlite::Result<rusqlite::Connection> {
    use rusqlite::OpenFlags;
    rusqlite::Connection::open_with_flags(
        uri(path, "mode=ro&readonly_shm=1"),
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_URI,
    )
}

fn online(src: &Path, dst: &Path) -> Result<(), String> {
    let source = read_only(src).map_err(|e| e.to_string())?;
    let mut target = rusqlite::Connection::open(dst).map_err(|e| e.to_string())?;
    {
        let backup =
            rusqlite::backup::Backup::new(&source, &mut target).map_err(|e| e.to_string())?;
        // Every page in one step: one read transaction, so one committed state.
        match backup.step(-1).map_err(|e| e.to_string())? {
            rusqlite::backup::StepResult::Done => {}
            other => return Err(format!("the online backup did not finish: {other:?}")),
        }
    }
    target.close().map_err(|(_, e)| e.to_string())?;
    Ok(())
}

/// SHA-256 (hex) and size of a copy that passes `PRAGMA quick_check`.
fn checked(path: &Path) -> Result<(String, u64), String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    let copied = sig(path);
    {
        let connection = rusqlite::Connection::open_with_flags(
            path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|e| e.to_string())?;
        let result: String = connection
            .query_row("PRAGMA quick_check", [], |row| row.get(0))
            .map_err(|e| e.to_string())?;
        if result != "ok" {
            return Err(format!("the copy failed its check: {result}"));
        }
    }
    for suffix in ["-wal", "-shm"] {
        let _ = std::fs::remove_file(sibling(path, suffix));
    }
    if sig(path) != copied {
        return Err("the copy changed while it was checked".into());
    }
    Ok((hex(&bytes), bytes.len() as u64))
}

fn hex(bytes: &[u8]) -> String {
    ring::digest::digest(&ring::digest::SHA256, bytes)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut out, byte| {
            use std::fmt::Write;
            let _ = write!(out, "{byte:02x}");
            out
        })
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// What the last backup of an environment saw, per database.
#[derive(Debug, Default, Clone)]
pub struct Known {
    files: BTreeMap<String, ((Sig, Sig), ManifestFile)>,
    last_id: u64,
}

/// The outcome of one backup.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Outcome {
    /// The written backup's id; `None` when nothing changed.
    pub backup: Option<u64>,
    pub files: u64,
    pub bytes: u64,
    pub uploaded_bytes: u64,
    pub removed: Vec<u64>,
}

/// Backs up the databases of `dir` that changed since `known` into `bucket` below `prefix`.
/// Writes nothing when nothing changed, and never a backup without files.
///
/// # Errors
///
/// A database cannot be copied, or the bucket refused.
pub async fn back_up(
    bucket: &dyn ObjectStore,
    (dir, prefix): (&Path, &str),
    known: &mut Known,
    (runner, request): (&str, &str),
    scratch: &Path,
) -> Result<Outcome, String> {
    let found = databases(dir)?;
    let current: BTreeMap<String, (Sig, Sig)> = found
        .iter()
        .map(|rel| (rel.clone(), seen(&dir.join(rel))))
        .collect();
    let unchanged = known.files.len() == current.len()
        && current
            .iter()
            .all(|(rel, s)| known.files.get(rel).is_some_and(|(k, _)| k == s));
    // A scheduled backup without a change writes nothing; one on request always does (sharing
    // every file with the previous one).
    if found.is_empty() || (unchanged && request.is_empty()) {
        return Ok(Outcome::default());
    }
    std::fs::create_dir_all(scratch).map_err(|e| format!("{}: {e}", scratch.display()))?;
    let stored: BTreeSet<String> = bucket
        .list(&format!("{prefix}files/"))
        .await?
        .into_iter()
        .filter_map(|k| k.rsplit('/').next().map(str::to_owned))
        .collect();
    let mut files: BTreeMap<String, ((Sig, Sig), ManifestFile)> = BTreeMap::new();
    let mut uploaded = 0u64;
    for (rel, state) in current {
        if let Some((previous, file)) = known.files.get(&rel)
            && *previous == state
        {
            files.insert(rel, (state, file.clone()));
            continue;
        }
        let src = dir.join(&rel);
        let copy = scratch.join("snapshot.sqlite");
        let (task_src, task_copy) = (src.clone(), copy.clone());
        let taken = tokio::task::spawn_blocking(move || snapshot(&task_src, &task_copy))
            .await
            .map_err(|e| e.to_string())?;
        let Some((sha256, size)) = (match taken {
            Ok(taken) => taken,
            Err(error) => {
                let _ = std::fs::remove_file(&copy);
                return Err(error);
            }
        }) else {
            continue;
        };
        if !stored.contains(&sha256) {
            let put = bucket
                .put_file(&format!("{prefix}files/{sha256}"), &copy)
                .await;
            let _ = std::fs::remove_file(&copy);
            put?;
            uploaded += size;
        }
        let _ = std::fs::remove_file(&copy);
        files.insert(
            rel.clone(),
            (
                state,
                ManifestFile {
                    path: rel,
                    sha256,
                    size,
                },
            ),
        );
    }
    if files.is_empty() {
        return Ok(Outcome::default());
    }
    let id = now_ms().max(known.last_id + 1);
    let manifest = Manifest {
        version: 1,
        taken_at_ms: id,
        runner: runner.to_owned(),
        request: request.to_owned(),
        files: files.values().map(|(_, f)| f.clone()).collect(),
    };
    let body = serde_json::to_vec(&manifest).map_err(|e| e.to_string())?;
    bucket
        .put(&format!("{prefix}backups/{id}.json"), body)
        .await?;
    let outcome = Outcome {
        backup: Some(id),
        files: manifest.files.len() as u64,
        bytes: manifest.files.iter().map(|f| f.size).sum(),
        uploaded_bytes: uploaded,
        removed: prune(bucket, prefix, id).await.unwrap_or_else(|error| {
            tracing::warn!(prefix, error, "cannot remove old object backups");
            Vec::new()
        }),
    };
    known.files = files;
    known.last_id = id;
    Ok(outcome)
}

/// The backup ids of an environment, oldest first.
async fn backup_ids(bucket: &dyn ObjectStore, prefix: &str) -> Result<Vec<u64>, String> {
    let backups = format!("{prefix}backups/");
    let mut ids: Vec<u64> = bucket
        .list(&backups)
        .await?
        .iter()
        .filter_map(|k| {
            k.strip_prefix(&backups)?
                .strip_suffix(".json")?
                .parse()
                .ok()
        })
        .collect();
    ids.sort_unstable();
    Ok(ids)
}

/// Removes backups older than [`RETENTION`] but the two newest, and the files no kept backup
/// names; the removed ids.
async fn prune(bucket: &dyn ObjectStore, prefix: &str, now: u64) -> Result<Vec<u64>, String> {
    let ids = backup_ids(bucket, prefix).await?;
    let limit = now.saturating_sub(u64::try_from(RETENTION.as_millis()).unwrap_or(u64::MAX));
    let keep_from = ids.len().saturating_sub(2);
    let removed: Vec<u64> = ids
        .iter()
        .enumerate()
        .filter(|(i, id)| *i < keep_from && **id < limit)
        .map(|(_, id)| *id)
        .collect();
    if removed.is_empty() {
        return Ok(Vec::new());
    }
    let kept: Vec<u64> = ids.into_iter().filter(|id| !removed.contains(id)).collect();
    bucket
        .delete(
            removed
                .iter()
                .map(|id| format!("{prefix}backups/{id}.json"))
                .collect(),
        )
        .await?;
    let mut named = BTreeSet::new();
    for id in kept {
        let manifest = bucket
            .get(&format!("{prefix}backups/{id}.json"))
            .await?
            .ok_or_else(|| format!("backup {id} disappeared"))?;
        let manifest: Manifest = serde_json::from_slice(&manifest).map_err(|e| e.to_string())?;
        named.extend(manifest.files.into_iter().map(|f| f.sha256));
    }
    let files = format!("{prefix}files/");
    let unnamed: Vec<String> = bucket
        .list(&files)
        .await?
        .into_iter()
        .filter(|k| {
            k.strip_prefix(&files)
                .is_some_and(|sha| !named.contains(sha))
        })
        .collect();
    if !unnamed.is_empty() {
        bucket.delete(unnamed).await?;
    }
    Ok(removed)
}

/// Makes a restored file writable for workerd: owned by its user, or (a runner without
/// `CAP_CHOWN`) writable for everyone, as the environment's directory (ADR-0091).
fn hand_over(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    if std::os::unix::fs::chown(path, Some(WORKERD_USER), Some(WORKERD_USER)).is_err() {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666))
            .map_err(|e| format!("{}: {e}", path.display()))?;
    }
    Ok(())
}

/// Gives a namespace directory to workerd: owned by its user, or (a runner without `CAP_CHOWN`)
/// the runner's with mode [`GUARDED`]. One workerd made itself (agents before 0.1.6) stays as it
/// is.
fn guard(path: &Path) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;
    if std::os::unix::fs::chown(path, Some(WORKERD_USER), Some(WORKERD_USER)).is_ok() {
        return Ok(());
    }
    match std::fs::set_permissions(path, std::fs::Permissions::from_mode(GUARDED)) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
        Err(e) => Err(format!("{}: {e}", path.display())),
    }
}

/// Takes a guarded namespace directory back from workerd (its host is stopped): the runner's, not
/// writable for workerd any more, so it can be moved and removed. Others stay as they are.
fn unguard(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let guarded = std::fs::symlink_metadata(path)
        .is_ok_and(|m| m.is_dir() && m.permissions().mode() & 0o777 == GUARDED);
    if guarded
        && let Err(error) = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
    {
        tracing::warn!(path = %path.display(), %error, "cannot take a namespace directory back");
    }
}

/// Takes back every guarded directory below an environment's directory (and the directory
/// itself), so the runner can remove the environment (opngw ADR-0120 addendum).
pub(crate) fn take_back(dir: &Path) {
    unguard(dir);
    let mut pending = vec![(dir.to_path_buf(), 0)];
    while let Some((path, depth)) = pending.pop() {
        for entry in std::fs::read_dir(&path).into_iter().flatten().flatten() {
            let child = entry.path();
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                unguard(&child);
                if depth < 2 {
                    pending.push((child, depth + 1));
                }
            }
        }
    }
}

/// Makes a namespace directory of an object host before it starts (opngw ADR-0092 addendum), so
/// workerd only creates files in it: created when missing, then [`guard`]ed.
///
/// # Errors
///
/// It cannot be created, or its mode not set.
pub fn namespace_dir(path: &Path) -> Result<(), String> {
    match std::fs::create_dir(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(e) => return Err(format!("{}: {e}", path.display())),
    }
    guard(path)
}

/// Puts a backup in place of an environment's namespaces (the object host is stopped): downloads
/// every file into a staging directory and checks it, moves the current namespaces aside
/// (`.opngw-replaced.<namespace>`, replacing the set of an earlier restore), moves the restored
/// ones in, and records the restore in [`MARKER`]. The current data stays untouched when anything
/// fails before the swap. Returns the number of files.
///
/// # Errors
///
/// The backup or a file is missing or damaged, or the files cannot be moved.
pub async fn restore(
    bucket: &dyn ObjectStore,
    (dir, prefix): (&Path, &str),
    restore: &Restore,
) -> Result<usize, String> {
    if let Some((source, namespace)) = &restore.import {
        return import(bucket, dir, (&self::prefix(source), namespace), restore).await;
    }
    let key = format!("{prefix}backups/{}.json", restore.backup);
    let manifest = bucket
        .get(&key)
        .await?
        .ok_or_else(|| format!("backup {} not found", restore.backup))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest).map_err(|e| format!("backup {}: {e}", restore.backup))?;
    if let Some(bad) = manifest.files.iter().find(|f| !safe_path(&f.path)) {
        return Err(format!(
            "backup {}: invalid path {:?}",
            restore.backup, bad.path
        ));
    }
    let staging = dir.join(format!("{STAGING}-{}", restore.id));
    let _ = std::fs::remove_dir_all(&staging);
    std::fs::create_dir_all(&staging).map_err(|e| format!("{}: {e}", staging.display()))?;
    let fetched = async {
        for file in &manifest.files {
            let target = staging.join(&file.path);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
            }
            if !bucket
                .get_to_file(&format!("{prefix}files/{}", file.sha256), &target)
                .await?
            {
                return Err(format!(
                    "backup {}: {} is missing",
                    restore.backup, file.path
                ));
            }
            let bytes = std::fs::read(&target).map_err(|e| e.to_string())?;
            if bytes.len() as u64 != file.size || hex(&bytes) != file.sha256 {
                return Err(format!(
                    "backup {}: {} is damaged",
                    restore.backup, file.path
                ));
            }
        }
        Ok::<(), String>(())
    }
    .await;
    if let Err(error) = fetched {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    let swapped = swap(dir, &staging);
    let _ = std::fs::remove_dir_all(&staging);
    swapped?;
    std::fs::write(dir.join(MARKER), &restore.id).map_err(|e| e.to_string())?;
    Ok(manifest.files.len())
}

/// Puts the namespace `namespace` of another application's backup (`prefix`, its environment)
/// into `dir` (opngw ADR-0134 §2): a Durable Object class moved here keeps its unique key, so its
/// objects keep their ids. Only that namespace's files are fetched; a namespace that already holds
/// objects here is never overwritten. Records the import in [`IMPORTED`]. Returns the number of
/// files (0: the class had no objects).
async fn import(
    bucket: &dyn ObjectStore,
    dir: &Path,
    (prefix, namespace): (&str, &str),
    restore: &Restore,
) -> Result<usize, String> {
    let manifest = bucket
        .get(&format!("{prefix}backups/{}.json", restore.backup))
        .await?
        .ok_or_else(|| format!("backup {} of the source not found", restore.backup))?;
    let manifest: Manifest =
        serde_json::from_slice(&manifest).map_err(|e| format!("backup {}: {e}", restore.backup))?;
    let files: Vec<&ManifestFile> = manifest
        .files
        .iter()
        .filter(|f| f.path.split_once('/').is_some_and(|(n, _)| n == namespace))
        .collect();
    if let Some(bad) = files.iter().find(|f| !safe_path(&f.path)) {
        return Err(format!(
            "backup {}: invalid path {:?}",
            restore.backup, bad.path
        ));
    }
    let target = dir.join(namespace);
    let occupied = std::fs::read_dir(&target).is_ok_and(|entries| {
        entries
            .filter_map(Result::ok)
            .any(|e| e.file_name().to_string_lossy().ends_with(".sqlite"))
    });
    if occupied {
        return Err(format!(
            "the namespace {namespace} already has objects in this environment"
        ));
    }
    let staging = dir.join(format!("{STAGING}-{}", restore.id));
    let _ = std::fs::remove_dir_all(&staging);
    std::fs::create_dir_all(staging.join(namespace))
        .map_err(|e| format!("{}: {e}", staging.display()))?;
    let fetched = async {
        for file in &files {
            let path = staging.join(&file.path);
            if !bucket
                .get_to_file(&format!("{prefix}files/{}", file.sha256), &path)
                .await?
            {
                return Err(format!(
                    "backup {}: {} is missing",
                    restore.backup, file.path
                ));
            }
            let bytes = std::fs::read(&path).map_err(|e| e.to_string())?;
            if bytes.len() as u64 != file.size || hex(&bytes) != file.sha256 {
                return Err(format!(
                    "backup {}: {} is damaged",
                    restore.backup, file.path
                ));
            }
        }
        Ok::<(), String>(())
    }
    .await;
    if let Err(error) = fetched {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(error);
    }
    let moved = (|| {
        let io = |path: &Path, e: std::io::Error| format!("{}: {e}", path.display());
        if target.exists() {
            unguard(&target);
            std::fs::remove_dir_all(&target).map_err(|e| io(&target, e))?;
        }
        std::fs::rename(staging.join(namespace), &target).map_err(|e| io(&target, e))?;
        for file in std::fs::read_dir(&target)
            .map_err(|e| io(&target, e))?
            .filter_map(Result::ok)
        {
            hand_over(&file.path())?;
        }
        guard(&target)
    })();
    let _ = std::fs::remove_dir_all(&staging);
    moved?;
    let mut done = std::fs::read_to_string(dir.join(IMPORTED)).unwrap_or_default();
    done.push_str(&restore.id);
    done.push('\n');
    std::fs::write(dir.join(IMPORTED), done).map_err(|e| e.to_string())?;
    Ok(files.len())
}

/// Moves the namespaces of `dir` aside and those of `staging` in; the object host is stopped.
/// Namespaces move only inside `dir`: moving a directory into another one needs write access to
/// the directory itself, which a namespace directory workerd made (agents before 0.1.6, user
/// 65534, `0755`) does not give the runner.
fn swap(dir: &Path, staging: &Path) -> Result<(), String> {
    let io = |path: &Path, e: std::io::Error| format!("{}: {e}", path.display());
    discard_replaced(dir)?;
    for entry in std::fs::read_dir(dir)
        .map_err(|e| io(dir, e))?
        .filter_map(Result::ok)
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') || !entry.file_type().is_ok_and(|t| t.is_dir()) {
            continue;
        }
        unguard(&entry.path());
        std::fs::rename(entry.path(), dir.join(format!("{REPLACED}.{name}")))
            .map_err(|e| io(&entry.path(), e))?;
    }
    for entry in std::fs::read_dir(staging)
        .map_err(|e| io(staging, e))?
        .filter_map(Result::ok)
    {
        let target = dir.join(entry.file_name());
        std::fs::rename(entry.path(), &target).map_err(|e| io(&entry.path(), e))?;
        for file in std::fs::read_dir(&target)
            .map_err(|e| io(&target, e))?
            .filter_map(Result::ok)
        {
            hand_over(&file.path())?;
        }
        // Last: from here on the runner only reads in it.
        guard(&target)?;
    }
    Ok(())
}

/// Removes the namespaces an earlier restore replaced. One the runner cannot remove (workerd made
/// it) is moved to [`STALE`] once, inside `dir`, for an operator to remove.
fn discard_replaced(dir: &Path) -> Result<(), String> {
    let mut stale = 0;
    for entry in std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .filter_map(Result::ok)
    {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name != REPLACED && !name.starts_with(&format!("{REPLACED}.")) {
            continue;
        }
        let path = entry.path();
        if name == REPLACED {
            // Agent 0.1.5's layout: a directory of namespaces.
            for namespace in std::fs::read_dir(&path).into_iter().flatten().flatten() {
                unguard(&namespace.path());
            }
        }
        unguard(&path);
        if let Err(error) = std::fs::remove_dir_all(&path) {
            let aside = dir.join(format!("{STALE}-{}-{stale}", now_ms()));
            stale += 1;
            std::fs::rename(&path, &aside).map_err(|e| format!("{}: {e}", path.display()))?;
            tracing::warn!(
                path = %path.display(),
                aside = %aside.display(),
                %error,
                "cannot remove Durable Objects an earlier restore replaced; moved aside"
            );
        }
    }
    Ok(())
}

/// The environments with Durable Objects this runner's assignment has (in workerd or in class
/// hosts, opngw ADR-0121): their `objects` volume subdirectory
/// (`<tenant>/<application>/<environment>`) and a pending restore, if any.
fn object_environments(assignment: &Assignment) -> HashMap<String, Option<Restore>> {
    let mut found = HashMap::new();
    for w in &assignment.workloads {
        if crate::workerd::described_objects(&w.env).is_empty()
            && crate::classhosts::namespaces(w).is_empty()
        {
            continue;
        }
        let subdir = format!("{}/{}/{}", w.tenant, w.application, w.environment);
        let restore = requested(&w.env);
        found
            .entry(subdir)
            .and_modify(|r: &mut Option<Restore>| {
                if r.is_none() {
                    r.clone_from(&restore);
                }
            })
            .or_insert(restore);
    }
    found
}

/// What the task needs.
#[derive(Debug, Clone)]
pub struct Settings {
    /// The `objects` volume in the runner's file system.
    pub local: PathBuf,
    pub state_dir: PathBuf,
    /// This runner's name (in each manifest).
    pub runner: String,
    pub lock: Lock,
    /// Outcomes of restores from the isolate hosts.
    pub restores: Arc<RestoreReports>,
}

/// A label, as the control plane's names are.
fn label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// The backup bucket and when it was asked for.
type Cached = Option<(Instant, Option<Arc<opngw_database::s3::S3Store>>)>;

/// Backs up one due environment; its report, `None` while a restore of it is pending (its data is
/// about to be replaced) or when the control plane named no valid environment.
async fn due_report(
    d: &ObjectBackupDue,
    here: &HashMap<String, Option<Restore>>,
    bucket: Option<&dyn ObjectStore>,
    known: &mut HashMap<String, Known>,
    settings: &Settings,
) -> Option<ObjectBackupReport> {
    let mut report = ObjectBackupReport {
        application: d.application.clone(),
        environment: d.environment.clone(),
        request: d.request.clone(),
        ..ObjectBackupReport::default()
    };
    if !(label(&d.tenant) && label(&d.application) && label(&d.environment)) {
        return None;
    }
    let subdir = format!("{}/{}/{}", d.tenant, d.application, d.environment);
    let dir = settings.local.join(&subdir);
    let bucket = match (here.get(&subdir), bucket) {
        (None, _) => {
            report.error = "the environment has no object host on this runner".into();
            return Some(report);
        }
        (Some(Some(restore)), _) if pending(&dir, restore) => return None,
        (Some(_), None) => {
            report.error = "this runner has no backup bucket".into();
            return Some(report);
        }
        (Some(_), Some(bucket)) => bucket,
    };
    let _guard = settings.lock.lock().await;
    let started = Instant::now();
    let result = back_up(
        bucket,
        (&dir, &prefix(&subdir)),
        known.entry(subdir.clone()).or_default(),
        (&settings.runner, &d.request),
        &settings.state_dir.join(".objects-backup"),
    )
    .await;
    match result {
        Ok(outcome) => {
            if let Some(id) = outcome.backup {
                tracing::info!(
                    environment = subdir,
                    backup = id,
                    files = outcome.files,
                    uploaded_bytes = outcome.uploaded_bytes,
                    ms = started.elapsed().as_millis(),
                    "Durable Objects backed up"
                );
                report.backup = id.to_string();
            }
            report.files = outcome.files;
            report.bytes = outcome.bytes;
            report.uploaded_bytes = outcome.uploaded_bytes;
            report.removed = outcome.removed.iter().map(ToString::to_string).collect();
        }
        Err(error) => {
            tracing::warn!(environment = subdir, error, "object backup failed");
            report.error = error;
        }
    }
    Some(report)
}

/// Restores applied to this runner's environments that the control plane has not been told of in
/// this process (after a restart, or when the report was lost): read from each marker.
fn applied_restores(
    here: &HashMap<String, Option<Restore>>,
    local: &Path,
    told: &BTreeSet<String>,
    queued: &[ObjectRestoreReport],
) -> Vec<ObjectRestoreReport> {
    here.iter()
        .filter_map(|(subdir, restore)| Some((subdir, restore.as_ref()?)))
        .filter(|(subdir, r)| {
            !told.contains(&r.id)
                && !queued.iter().any(|q| q.id == r.id)
                && !pending(&local.join(subdir), r)
        })
        .map(|(subdir, r)| ObjectRestoreReport::new(subdir, &r.id, Ok(0)))
        .collect()
}

/// Runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    assignment: watch::Receiver<Option<Arc<Assignment>>>,
    settings: Settings,
) {
    let mut reports: Vec<ObjectBackupReport> = Vec::new();
    let mut restores: Vec<ObjectRestoreReport> = Vec::new();
    // Restores the control plane was told were applied.
    let mut told: BTreeSet<String> = BTreeSet::new();
    let mut known: HashMap<String, Known> = HashMap::new();
    let mut store: Cached = None;
    let mut unsupported_until: Option<Instant> = None;
    let mut wait = TICK;
    loop {
        // A restore's outcome goes out at once.
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            () = settings.restores.wake.notified() => {}
        }
        wait = TICK;
        if unsupported_until.is_some_and(|until| Instant::now() < until) {
            continue;
        }
        let here = assignment
            .borrow()
            .as_ref()
            .map_or_else(HashMap::new, |a| object_environments(a));
        restores.extend(settings.restores.take());
        let found = applied_restores(&here, &settings.local, &told, &restores);
        restores.extend(found);
        let request = ObjectBackupsRequest {
            reports: reports.clone(),
            restores: restores.clone(),
        };
        let due = match call(channel.clone(), &token, request).await {
            Ok(response) => response.due,
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane schedules no object backups");
                unsupported_until = Some(Instant::now() + UNSUPPORTED_RETRY);
                reports.clear();
                restores.clear();
                continue;
            }
            Err(status) => {
                tracing::debug!(
                    error = status.message(),
                    "cannot ask for due object backups"
                );
                continue;
            }
        };
        reports.clear();
        told.extend(
            restores
                .drain(..)
                .filter(|r| r.error.is_empty())
                .map(|r| r.id),
        );
        if due.is_empty() {
            continue;
        }
        if store
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() > Duration::from_hours(1))
        {
            store = Some((
                Instant::now(),
                crate::pgbackup::target(&channel, &token).await,
            ));
        }
        let bucket = store.as_ref().and_then(|(_, b)| b.clone());
        for d in due {
            let bucket = bucket.as_deref().map(|b| b as &dyn ObjectStore);
            if let Some(report) = due_report(&d, &here, bucket, &mut known, &settings).await {
                reports.push(report);
            }
        }
        // The reports go out at once.
        if !reports.is_empty() {
            wait = Duration::ZERO;
        }
    }
}

async fn call(
    channel: Channel,
    token: &RwLock<String>,
    message: ObjectBackupsRequest,
) -> Result<ObjectBackupsResponse, tonic::Status> {
    let request = authorized(message, &token.read().await).map_err(tonic::Status::internal)?;
    let mut client = tonic::client::Grpc::new(channel);
    client
        .ready()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    client
        .unary(
            request,
            PathAndQuery::from_static(OBJECT_BACKUPS),
            tonic_prost::ProstCodec::<ObjectBackupsRequest, ObjectBackupsResponse>::default(),
        )
        .await
        .map(tonic::Response::into_inner)
}

#[cfg(test)]
mod tests;
