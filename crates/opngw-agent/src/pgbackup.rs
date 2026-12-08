//! Backups of the PostgreSQL instances a runner runs (ADR-0069). Each instance archives finished
//! WAL segments into a directory on its volume; this task moves them to the object storage
//! (compressed) and takes a base backup a day with `pg_basebackup`, both through the Docker API
//! (`exec` in the instance's container), so no extra image is needed.
//!
//! Layout in the PostgreSQL backup bucket: `postgres/<workload>/wal/<segment>.gz` and
//! `postgres/<workload>/base/<unix ms>-<first segment>.tar.gz`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use opngw_core::workload::{Assignment, POSTGRES_ARCHIVE};
use opngw_database::backup::ObjectStore;
use opngw_database::s3::{S3Config, S3Store};
use opngw_proto::runner::BackupTargetRequest;
use opngw_proto::runner::runner_client::RunnerClient;
use tokio::sync::{RwLock, watch};
use tonic::transport::Channel;

use crate::docker::{REPLICA, WORKLOAD};
use crate::engine::Engine;
use crate::run::authorized;

/// How often archived segments are moved.
const TICK: Duration = Duration::from_secs(60);
/// How often a base backup is taken.
const BASE_INTERVAL: Duration = Duration::from_hours(24);
/// Largest file moved from an instance's WAL archive (a segment is 16 MiB).
const MAX_ARCHIVED: u64 = 64 * 1024 * 1024;
/// How long base backups (and the WAL to replay on them) are kept; the two newest always.
const RETENTION: Duration = Duration::from_hours(7 * 24);

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

fn prefix(workload: &str) -> String {
    format!("postgres/{workload}/")
}

/// A new file readable by its owner only (backups hold database contents).
fn private(path: &std::path::Path) -> Result<std::fs::File, String> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .open(path)
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Whether `name` is a file PostgreSQL archives: a WAL segment (24 hex digits), a backup history
/// file or a timeline history file. Anything else (a `.tmp` being written) waits.
fn archived(name: &str) -> bool {
    // Names come from the instance, whose superuser the tenant holds: never slice text there.
    let hex = |s: &[u8]| s.len() == 24 && s.iter().all(u8::is_ascii_hexdigit);
    hex(name.as_bytes())
        || name
            .strip_suffix(".backup")
            .is_some_and(|s| s.len() > 24 && hex(&s.as_bytes()[..24]))
        || name
            .strip_suffix(".history")
            .is_some_and(|s| s.len() == 8 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

/// Keys to delete: base backups older than the retention but the two newest, and WAL segments
/// before the first segment of the oldest base backup kept.
fn expired(keys: &[String], workload: &str, now: u64) -> Vec<String> {
    let base = format!("{}base/", prefix(workload));
    let wal = format!("{}wal/", prefix(workload));
    let limit = now.saturating_sub(u64::try_from(RETENTION.as_millis()).unwrap_or(u64::MAX));
    let mut bases: Vec<(u64, &str, &String)> = keys
        .iter()
        .filter_map(|k| {
            let rest = k.strip_prefix(&base)?.strip_suffix(".tar.gz")?;
            let (time, segment) = rest.split_once('-')?;
            Some((time.parse().ok()?, segment, k))
        })
        .collect();
    bases.sort_by_key(|(time, ..)| *time);
    let newest_two = bases.len().saturating_sub(2);
    let (old, kept): (Vec<_>, Vec<_>) = bases
        .into_iter()
        .enumerate()
        .partition(|(i, (time, ..))| *i < newest_two && *time < limit);
    let Some((_, (_, first, _))) = kept.first() else {
        // No base backup yet: every archived segment is still needed.
        return Vec::new();
    };
    let mut remove: Vec<String> = old.into_iter().map(|(_, (.., k))| k.clone()).collect();
    remove.extend(
        keys.iter()
            .filter(|k| {
                k.strip_prefix(&wal)
                    .and_then(|name| name.get(..24))
                    .is_some_and(|segment| segment < *first)
            })
            .cloned(),
    );
    remove
}

/// Runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    docker: Engine,
    assignment: watch::Receiver<Option<Arc<Assignment>>>,
    state_dir: PathBuf,
) {
    let mut store: Option<(Instant, Option<Arc<S3Store>>)> = None;
    let mut last_base: HashMap<String, u64> = HashMap::new();
    loop {
        tokio::time::sleep(TICK).await;
        let instances: Vec<String> = assignment.borrow().as_ref().map_or_else(Vec::new, |a| {
            a.workloads
                .iter()
                .filter(|w| w.postgres_backup)
                .map(|w| w.id.clone())
                .collect()
        });
        if instances.is_empty() {
            continue;
        }
        // The bucket is asked for again every hour (a key derived anew, a new endpoint).
        if store
            .as_ref()
            .is_none_or(|(at, _)| at.elapsed() > Duration::from_hours(1))
        {
            store = Some((Instant::now(), target(&channel, &token).await));
        }
        let Some((_, Some(bucket))) = &store else {
            continue;
        };
        let Ok(containers) = docker.containers().await else {
            continue;
        };
        for workload in instances {
            let Some(container) = containers.iter().find(|c| {
                c.state == "running"
                    && c.labels.get(WORKLOAD) == Some(&workload)
                    && c.labels.get(REPLICA).map(String::as_str) == Some("0")
            }) else {
                continue;
            };
            if let Err(error) = ship_wal(&docker, &container.id, &workload, bucket.as_ref()).await {
                tracing::warn!(workload, error, "cannot archive the WAL");
            }
            let due = match last_base.get(&workload) {
                Some(at) => {
                    now_ms().saturating_sub(*at)
                        > u64::try_from(BASE_INTERVAL.as_millis()).unwrap_or(u64::MAX)
                }
                None => newest_base(bucket.as_ref(), &workload)
                    .await
                    .is_none_or(|at| {
                        now_ms().saturating_sub(at)
                            > u64::try_from(BASE_INTERVAL.as_millis()).unwrap_or(u64::MAX)
                    }),
            };
            if !due {
                continue;
            }
            match base_backup(
                &docker,
                &container.id,
                &workload,
                bucket.as_ref(),
                &state_dir,
            )
            .await
            {
                Ok(()) => {
                    last_base.insert(workload.clone(), now_ms());
                    tracing::info!(workload, "PostgreSQL base backup stored");
                    if let Err(error) = prune(bucket.as_ref(), &workload).await {
                        tracing::warn!(workload, error, "cannot remove old backups");
                    }
                }
                Err(error) => tracing::warn!(workload, error, "PostgreSQL base backup failed"),
            }
        }
    }
}

/// The PostgreSQL backup bucket from the control plane; `None` when backups are off.
pub(crate) async fn target(channel: &Channel, token: &RwLock<String>) -> Option<Arc<S3Store>> {
    let request = authorized(BackupTargetRequest {}, &token.read().await).ok()?;
    let target = match RunnerClient::new(channel.clone())
        .backup_target(request)
        .await
    {
        Ok(response) => response.into_inner(),
        Err(status) => {
            tracing::warn!(error = status.message(), "cannot get the backup bucket");
            return None;
        }
    };
    if target.endpoint.is_empty() {
        return None;
    }
    S3Store::new(S3Config {
        endpoint: target.endpoint,
        bucket: target.bucket,
        region: target.region,
        access_key_id: target.access_key_id,
        secret_access_key: target.secret_access_key,
    })
    .map_err(|error| tracing::error!(error, "invalid backup bucket"))
    .ok()
    .map(Arc::new)
}

/// Moves every archived file of the instance to the bucket, oldest first.
async fn ship_wal(
    docker: &Engine,
    container: &str,
    workload: &str,
    bucket: &dyn ObjectStore,
) -> Result<(), String> {
    let listing = docker
        .exec_output(container, "postgres", &["ls", "-1", POSTGRES_ARCHIVE])
        .await?;
    let mut names: Vec<String> = String::from_utf8_lossy(&listing)
        .lines()
        .map(str::to_owned)
        .filter(|n| archived(n))
        .collect();
    names.sort();
    for name in names {
        let path = format!("{POSTGRES_ARCHIVE}/{name}");
        // A WAL segment is 16 MiB; anything larger was put there by hand and is left alone.
        let size = docker
            .exec_output(container, "postgres", &["stat", "-c", "%s", &path])
            .await?;
        let size: u64 = String::from_utf8_lossy(&size)
            .trim()
            .parse()
            .unwrap_or(u64::MAX);
        if size > MAX_ARCHIVED {
            tracing::warn!(
                workload,
                name,
                size,
                "skipping an oversized file in the WAL archive"
            );
            continue;
        }
        let compressed = docker
            .exec_output(container, "postgres", &["gzip", "-c", &path])
            .await?;
        bucket
            .put(&format!("{}wal/{name}.gz", prefix(workload)), compressed)
            .await?;
        docker
            .exec_output(container, "postgres", &["rm", "-f", &path])
            .await?;
    }
    Ok(())
}

/// Start time of the newest base backup in the bucket.
async fn newest_base(bucket: &dyn ObjectStore, workload: &str) -> Option<u64> {
    let base = format!("{}base/", prefix(workload));
    bucket
        .list(&base)
        .await
        .ok()?
        .iter()
        .filter_map(|k| k.strip_prefix(&base)?.split_once('-')?.0.parse().ok())
        .max()
}

/// Takes a base backup (with the WAL it needs) into a file and uploads it.
async fn base_backup(
    docker: &Engine,
    container: &str,
    workload: &str,
    bucket: &dyn ObjectStore,
    state_dir: &std::path::Path,
) -> Result<(), String> {
    // Segments before this one are not needed to restore from this backup.
    let segment = docker
        .exec_output(
            container,
            "postgres",
            &[
                "psql",
                "-Atc",
                "SELECT pg_walfile_name(pg_current_wal_lsn())",
            ],
        )
        .await?;
    let segment = String::from_utf8_lossy(&segment).trim().to_owned();
    if segment.len() != 24 || !segment.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("unexpected WAL segment name {segment:?}"));
    }
    let dir = state_dir.join("postgres-backups");
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let file = dir.join(format!("{workload}.tar.gz"));
    let result = async {
        let mut out = private(&file)?;
        docker
            .exec(
                container,
                "postgres",
                &[
                    "pg_basebackup",
                    "-D",
                    "-",
                    "-Ft",
                    "-X",
                    "fetch",
                    "-Z",
                    "gzip",
                ],
                &mut out,
            )
            .await?;
        out.sync_all().map_err(|e| e.to_string())?;
        bucket
            .put_file(
                &format!("{}base/{:013}-{segment}.tar.gz", prefix(workload), now_ms()),
                &file,
            )
            .await
    }
    .await;
    let _ = std::fs::remove_file(&file);
    result
}

async fn prune(bucket: &dyn ObjectStore, workload: &str) -> Result<(), String> {
    let keys = bucket.list(&prefix(workload)).await?;
    let remove = expired(&keys, workload, now_ms());
    if !remove.is_empty() {
        bucket.delete(remove).await?;
    }
    Ok(())
}

/// Script of the helper container that rebuilds the data directory (as root, on the instance's
/// volume, with the backups copied to `/opngw-restore`): WAL from the bucket first, then what the
/// stopped server had not archived yet and its own WAL (never overwriting), the base backup as the
/// new data directory, and the recovery settings for the next start.
fn restore_script(target: Option<&str>) -> String {
    let archive = POSTGRES_ARCHIVE;
    // Without a target, recovery replays all WAL there is and promotes at its end.
    let target = target.map_or(String::new(), |t| format!("recovery_target_time = '{t}'\n"));
    format!(
        "set -e\n\
         P=/var/lib/postgresql\n\
         rm -rf $P/restore\n\
         mkdir -p $P/restore\n\
         for f in /opngw-restore/wal/*.gz; do\n\
           [ -e \"$f\" ] || continue\n\
           gunzip -c \"$f\" > \"$P/restore/$(basename \"$f\" .gz)\"\n\
         done\n\
         for f in {archive}/0* $P/pgdata/pg_wal/0*; do\n\
           [ -f \"$f\" ] || continue\n\
           [ -e \"$P/restore/$(basename \"$f\")\" ] || cp \"$f\" $P/restore/\n\
         done\n\
         rm -rf $P/pgdata {archive}\n\
         mkdir -p $P/pgdata {archive}\n\
         tar -xzf /opngw-restore/base.tar.gz -C $P/pgdata\n\
         touch $P/pgdata/recovery.signal\n\
         cat >> $P/pgdata/postgresql.auto.conf <<'CONF'\n\
         restore_command = 'cp /var/lib/postgresql/restore/%f %p'\n\
         {target}\
         recovery_target_action = 'promote'\n\
         recovery_target_timeline = 'latest'\n\
         CONF\n\
         chown -R postgres:postgres $P\n\
         chmod 700 $P/pgdata\n"
    )
}

/// `2026-12-01 10:15:00.000+00` for `recovery_target_time`.
fn recovery_time(at_ms: u64) -> Result<String, String> {
    let at = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(at_ms) * 1_000_000)
        .map_err(|e| e.to_string())?;
    Ok(format!(
        "{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}+00",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.millisecond()
    ))
}

/// The newest base backup that started before `at`, and the keys of the WAL from its segment on.
fn restore_plan(keys: &[String], workload: &str, at_ms: u64) -> Option<(String, Vec<String>)> {
    let base = format!("{}base/", prefix(workload));
    let wal = format!("{}wal/", prefix(workload));
    let (_, segment, key) = keys
        .iter()
        .filter_map(|k| {
            let rest = k.strip_prefix(&base)?.strip_suffix(".tar.gz")?;
            let (time, segment) = rest.split_once('-')?;
            let time: u64 = time.parse().ok()?;
            (time <= at_ms).then_some((time, segment.to_owned(), k.clone()))
        })
        .max_by_key(|(time, ..)| *time)?;
    let segments = keys
        .iter()
        .filter(|k| {
            k.strip_prefix(&wal).is_some_and(|name| {
                name.ends_with(".history.gz")
                    || name.get(..24).is_some_and(|s| s >= segment.as_str())
            })
        })
        .cloned()
        .collect();
    Some((key, segments))
}

/// Rebuilds the data directory of a PostgreSQL instance from its backups before its container is
/// created (ADR-0070); the instance then recovers to `restore.at_ms` and continues on a new
/// timeline. Applied once per restore id (a marker in the state directory).
pub async fn restore_if_requested(
    docker: &Engine,
    channel: &Channel,
    token: &RwLock<String>,
    workload: &opngw_core::workload::Workload,
    state_dir: &std::path::Path,
) -> Result<(), String> {
    let Some(restore) = workload
        .postgres_restore
        .as_ref()
        .filter(|_| workload.postgres_backup)
    else {
        return Ok(());
    };
    let markers = state_dir.join("postgres-restored");
    let marker = markers.join(&workload.id);
    if std::fs::read_to_string(&marker).is_ok_and(|id| id.trim() == restore.id) {
        return Ok(());
    }
    let bucket = target(channel, token)
        .await
        .ok_or("PostgreSQL backups are not configured")?;
    restore_from(docker, bucket.as_ref(), workload, restore, state_dir).await?;
    std::fs::create_dir_all(&markers).map_err(|e| e.to_string())?;
    crate::write_secret(&marker, restore.id.as_bytes())?;
    tracing::info!(
        workload = workload.id,
        at_ms = restore.at_ms,
        "PostgreSQL data restored"
    );
    Ok(())
}

/// Downloads the base backup and WAL a restore needs and rebuilds the data directory with them.
async fn restore_from(
    docker: &Engine,
    bucket: &dyn ObjectStore,
    workload: &opngw_core::workload::Workload,
    restore: &opngw_core::workload::PostgresRestore,
    state_dir: &std::path::Path,
) -> Result<(), String> {
    let keys = bucket.list(&prefix(&workload.id)).await?;
    let (base, segments) = restore_plan(&keys, &workload.id, restore.at_ms)
        .ok_or("no base backup before the requested time")?;
    let work = state_dir.join("postgres-restore").join(&workload.id);
    let _ = std::fs::remove_dir_all(&work);
    std::fs::create_dir_all(&work).map_err(|e| e.to_string())?;
    let result = async {
        let base_file = work.join("base.tar.gz");
        if !bucket.get_to_file(&base, &base_file).await? {
            return Err("the base backup disappeared".to_owned());
        }
        let archive = work.join("restore.tar");
        {
            let out = std::io::BufWriter::new(private(&archive)?);
            let mut tar = crate::tar::Writer::new(out);
            tar.directory("opngw-restore/")?;
            tar.directory("opngw-restore/wal/")?;
            tar.file("opngw-restore/base.tar.gz", &base_file)?;
            for key in &segments {
                let name = key.rsplit('/').next().unwrap_or_default();
                let body = bucket.get(key).await?.ok_or("a WAL segment disappeared")?;
                tar.bytes(&format!("opngw-restore/wal/{name}"), &body)?;
            }
            let mut out = tar.finish()?;
            std::io::Write::flush(&mut out).map_err(|e| e.to_string())?;
        }
        let target = if restore.at_ms >= opngw_core::workload::RESTORE_LATEST_MS {
            None
        } else {
            Some(recovery_time(restore.at_ms)?)
        };
        run_helper(docker, workload, &archive, target.as_deref()).await
    }
    .await;
    let _ = std::fs::remove_dir_all(&work);
    result
}

/// The restore helper's container: the instance's image on its volumes, no network.
fn helper_config(
    workload: &opngw_core::workload::Workload,
    target: Option<&str>,
) -> serde_json::Value {
    serde_json::json!({
        "Image": workload.image,
        "Entrypoint": ["sh", "-c"],
        "Cmd": [restore_script(target)],
        "HostConfig": {
            "NetworkMode": "none",
            "SecurityOpt": ["no-new-privileges:true"],
            // Only what rebuilding the data directory needs (ownership of the files).
            "CapDrop": ["ALL"],
            "CapAdd": ["CHOWN", "DAC_OVERRIDE", "FOWNER"],
            "PidsLimit": 256,
            "Mounts": workload.volumes.iter().map(|m| serde_json::json!({
                "Type": "volume",
                "Source": crate::reconcile::volume_name(&m.name),
                "Target": m.path,
            })).collect::<Vec<_>>(),
        },
    })
}

/// Runs the restore script in a container of the instance's image on its volume.
async fn run_helper(
    docker: &Engine,
    workload: &opngw_core::workload::Workload,
    archive: &std::path::Path,
    target: Option<&str>,
) -> Result<(), String> {
    let name = format!("opngw-restore-{}", workload.id);
    // Left over from an interrupted restore.
    let _ = docker.remove(&name).await;
    let config = helper_config(workload, target);
    for mount in &workload.volumes {
        docker
            .ensure_volume(&crate::reconcile::volume_name(&mount.name))
            .await?;
    }
    let id = docker.create_config(&name, &config).await?;
    let result = async {
        docker.put_archive(&id, "/", archive).await?;
        docker.start(&id).await?;
        let deadline = Instant::now() + Duration::from_hours(6);
        loop {
            let (running, code) = docker.status(&id).await?;
            if !running {
                return match code {
                    Some(0) => Ok(()),
                    code => {
                        let logs = docker.logs(&id, 20).await.unwrap_or_default();
                        let text: Vec<String> = logs.into_iter().map(|l| l.text).collect();
                        Err(format!(
                            "the restore exited with {code:?}: {}",
                            text.join(" | ")
                        ))
                    }
                };
            }
            if Instant::now() > deadline {
                return Err("the restore did not finish in time".into());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
    .await;
    let _ = docker.remove(&id).await;
    result
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_restore_helper_keeps_its_docker_configuration() {
        let workload = opngw_core::workload::Workload {
            id: "db".into(),
            image: "postgres@sha256:abc".into(),
            volumes: vec![opngw_core::workload::Mount {
                name: "db-data".into(),
                path: "/var/lib/postgresql/data".into(),
            }],
            ..Default::default()
        };
        crate::engine::assert_parity(&super::helper_config(
            &workload,
            Some("2026-12-08T00:00:00Z"),
        ));
        crate::engine::assert_group(
            &super::helper_config(&workload, Some("2026-12-08T00:00:00Z")),
            Some(
                "the restore rebuilds the data directory with its ownership (root, then postgres)",
            ),
        );
    }

    use super::*;

    #[test]
    fn restores_start_from_the_newest_earlier_base_backup() {
        let key = |part: &str| format!("postgres/w/{part}");
        let keys = vec![
            key("base/0000000001000-000000010000000000000002.tar.gz"),
            key("base/0000000005000-000000010000000000000006.tar.gz"),
            key("wal/000000010000000000000003.gz"),
            key("wal/000000010000000000000006.gz"),
            key("wal/000000010000000000000007.gz"),
            key("wal/00000002.history.gz"),
        ];
        let (base, segments) = restore_plan(&keys, "w", 4000).unwrap_or_default();
        assert_eq!(
            base,
            key("base/0000000001000-000000010000000000000002.tar.gz")
        );
        assert_eq!(segments.len(), 4);
        let (base, segments) = restore_plan(&keys, "w", 9000).unwrap_or_default();
        assert_eq!(
            base,
            key("base/0000000005000-000000010000000000000006.tar.gz")
        );
        assert_eq!(segments.len(), 3);
        assert!(restore_plan(&keys, "w", 500).is_none());
        assert_eq!(
            recovery_time(1_796_151_272_227).unwrap_or_default(),
            "2026-12-01 18:54:32.227+00"
        );
    }

    #[test]
    fn archived_files() {
        assert!(archived("000000010000000000000003"));
        assert!(archived("000000010000000000000003.00000028.backup"));
        assert!(archived("00000002.history"));
        assert!(!archived("000000010000000000000003.tmp"));
        assert!(!archived("../etc/passwd"));
        // A multi-byte character at the 24th byte must not panic.
        assert!(!archived("00000001000000000000000é.backup"));
    }

    #[test]
    fn old_backups_and_unneeded_wal_expire() {
        let day = 24 * 3600 * 1000;
        let now = 20 * day;
        let key = |part: &str| format!("postgres/w/{part}");
        let keys = vec![
            key(&format!(
                "base/{:013}-000000010000000000000002.tar.gz",
                2 * day
            )),
            key(&format!(
                "base/{:013}-000000010000000000000005.tar.gz",
                5 * day
            )),
            key(&format!(
                "base/{:013}-000000010000000000000009.tar.gz",
                18 * day
            )),
            key(&format!(
                "base/{:013}-00000001000000000000000C.tar.gz",
                19 * day
            )),
            key("wal/000000010000000000000001.gz"),
            key("wal/000000010000000000000008.gz"),
            key("wal/000000010000000000000009.gz"),
            key("wal/00000001000000000000000D.gz"),
        ];
        let mut removed = expired(&keys, "w", now);
        removed.sort();
        assert_eq!(
            removed,
            [
                key(&format!(
                    "base/{:013}-000000010000000000000002.tar.gz",
                    2 * day
                )),
                key(&format!(
                    "base/{:013}-000000010000000000000005.tar.gz",
                    5 * day
                )),
                key("wal/000000010000000000000001.gz"),
                key("wal/000000010000000000000008.gz"),
            ]
        );
        // Without a base backup nothing expires.
        assert_eq!(expired(&keys[4..], "w", now).len(), 0);
    }
}

/// Against a real Docker Engine (`OPNGW_TEST_DOCKER_SOCKET`, skipped otherwise): an instance
/// started like the generated component archives its WAL and takes a base backup; the objects are
/// written to `OPNGW_TEST_BACKUP_DIR` for a restore check.
#[cfg(test)]
mod docker_tests {
    use super::*;
    use opngw_database::backup::MemoryStore;

    fn sh(args: &[&str]) -> String {
        let out = std::process::Command::new("docker")
            .args(args)
            .output()
            .unwrap_or_else(|e| panic!("{e}"));
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one end-to-end scenario
    async fn instances_are_archived_and_backed_up() {
        let (Ok(socket), Ok(out_dir)) = (
            std::env::var("OPNGW_TEST_DOCKER_SOCKET"),
            std::env::var("OPNGW_TEST_BACKUP_DIR"),
        ) else {
            return;
        };
        let manifest = opngw_core::manifest::parse(
            "version: 1\nname: shop\nresources:\n  db: { kind: postgres, version: \"17\" }\ncomponents:\n  api:\n    kind: worker\n    image: x@sha256:00\n",
        )
        .unwrap_or_else(|e| panic!("{e:?}"));
        let db = manifest
            .components
            .iter()
            .find(|c| c.name == "db")
            .unwrap_or_else(|| panic!("no db"));
        let _ = sh(&["rm", "-f", "opngw-pgb"]);
        let _ = sh(&["volume", "rm", "opngw-pgb"]);
        let id = sh(&[
            "run",
            "-d",
            "--name",
            "opngw-pgb",
            "--init",
            "--security-opt",
            "no-new-privileges:true",
            "-e",
            "POSTGRES_DB=shop",
            "-e",
            "POSTGRES_USER=postgres",
            "-e",
            "PGDATA=/var/lib/postgresql/pgdata",
            "-e",
            "POSTGRES_PASSWORD=x",
            "-e",
            "PG_OWNER_PASSWORD=o",
            "-e",
            "PG_APP_PASSWORD=a",
            "-v",
            "opngw-pgb:/var/lib/postgresql",
            "postgres:17-alpine",
            "sh",
            "-c",
            &db.command[2],
        ]);
        // The image runs a temporary server while it initializes; wait for the real one.
        for _ in 0..120 {
            let out = std::process::Command::new("docker")
                .args(["logs", "opngw-pgb"])
                .output()
                .unwrap_or_else(|e| panic!("{e}"));
            if String::from_utf8_lossy(&out.stderr).contains("init process complete") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
        let docker = crate::engine::docker(std::path::Path::new(&socket));
        let psql = |sql: &'static str| {
            let docker = docker.clone();
            let id = id.clone();
            async move {
                for _ in 0..60 {
                    if let Ok(out) = docker
                        .exec_output(&id, "postgres", &["psql", "-d", "shop", "-Atc", sql])
                        .await
                    {
                        return String::from_utf8_lossy(&out).trim().to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                panic!("psql failed: {sql}");
            }
        };
        psql("CREATE TABLE t AS SELECT generate_series(1, 1000) AS x").await;
        let store = MemoryStore::default();
        let state = std::env::temp_dir().join("opngw-pgb-state");
        base_backup(&docker, &id, "w", &store, &state)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        psql("INSERT INTO t SELECT generate_series(1001, 1500)").await;
        psql("SELECT pg_switch_wal()").await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        ship_wal(&docker, &id, "w", &store)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        // Rows written after this point are not part of a restore to it.
        let at_ms = now_ms();
        tokio::time::sleep(Duration::from_millis(1500)).await;
        psql("INSERT INTO t SELECT generate_series(1501, 2000)").await;
        let keys = store.list("postgres/w/").await.unwrap_or_default();
        assert!(keys.iter().any(|k| k.contains("/base/")), "{keys:?}");
        assert!(keys.iter().any(|k| k.contains("/wal/")), "{keys:?}");
        assert_eq!(
            sh(&[
                "exec",
                "-u",
                "postgres",
                "opngw-pgb",
                "ls",
                POSTGRES_ARCHIVE
            ]),
            "",
            "shipped segments are removed"
        );
        std::fs::create_dir_all(&out_dir).unwrap_or_else(|e| panic!("{e}"));
        for key in keys {
            let body = store
                .get(&key)
                .await
                .unwrap_or_default()
                .unwrap_or_default();
            let name = key.rsplit('/').next().unwrap_or_default().to_owned();
            std::fs::write(std::path::Path::new(&out_dir).join(name), body)
                .unwrap_or_else(|e| panic!("{e}"));
        }
        // The runner stops the instance, rebuilds its data and starts it again.
        let _ = sh(&["stop", "opngw-pgb"]);
        let _ = sh(&["rm", "-f", "opngw-pgb"]);
        let workload = opngw_core::workload::Workload {
            id: "w".into(),
            image: "postgres:17-alpine".into(),
            volumes: vec![opngw_core::workload::Mount {
                name: "pgb".into(),
                path: "/var/lib/postgresql".into(),
            }],
            postgres_backup: true,
            ..opngw_core::workload::Workload::default()
        };
        let restore = opngw_core::workload::PostgresRestore {
            id: "r1".into(),
            at_ms,
        };
        restore_from(&docker, &store, &workload, &restore, &state)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let id = sh(&[
            "run",
            "-d",
            "--name",
            "opngw-pgb",
            "--init",
            "--security-opt",
            "no-new-privileges:true",
            "-e",
            "POSTGRES_DB=shop",
            "-e",
            "POSTGRES_USER=postgres",
            "-e",
            "PGDATA=/var/lib/postgresql/pgdata",
            "-e",
            "POSTGRES_PASSWORD=x",
            "-v",
            "opngw-pgb:/var/lib/postgresql",
            "postgres:17-alpine",
            "sh",
            "-c",
            &db.command[2],
        ]);
        let psql = |sql: &'static str| {
            let docker = docker.clone();
            let id = id.clone();
            async move {
                for _ in 0..60 {
                    if let Ok(out) = docker
                        .exec_output(&id, "postgres", &["psql", "-d", "shop", "-Atc", sql])
                        .await
                    {
                        return String::from_utf8_lossy(&out).trim().to_owned();
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                panic!("psql failed: {sql}; logs: {}", sh(&["logs", "opngw-pgb"]));
            }
        };
        // Reads are possible during recovery (hot standby); count once it is complete.
        for _ in 0..60 {
            if psql("SELECT pg_is_in_recovery()").await == "f" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        assert_eq!(psql("SELECT count(*) FROM t").await, "1500");
        // Writable again, on a new timeline.
        psql("INSERT INTO t VALUES (9999)").await;
        assert_eq!(
            &psql("SELECT pg_walfile_name(pg_current_wal_lsn())").await[..8],
            "00000002"
        );
        let _ = sh(&["rm", "-f", "opngw-pgb"]);
        let _ = sh(&["volume", "rm", "opngw-pgb"]);
    }
}
