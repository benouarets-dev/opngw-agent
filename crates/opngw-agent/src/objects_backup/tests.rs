use super::*;
use opngw_database::backup::MemoryStore;

fn temp(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "opngw-objbk-{name}-{}-{}",
        std::process::id(),
        now_ms()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A namespace directory with one object database in WAL mode, like workerd's.
fn object(dir: &Path, namespace: &str, id: &str, n: i64) -> rusqlite::Connection {
    std::fs::create_dir_all(dir.join(namespace)).unwrap();
    let c = rusqlite::Connection::open(dir.join(namespace).join(format!("{id}.sqlite"))).unwrap();
    c.pragma_update(None, "journal_mode", "WAL").unwrap();
    c.execute_batch("CREATE TABLE IF NOT EXISTS n (k TEXT PRIMARY KEY, v INTEGER)")
        .unwrap();
    c.execute(
        "INSERT INTO n VALUES ('n', ?1) ON CONFLICT (k) DO UPDATE SET v = ?1",
        [n],
    )
    .unwrap();
    c
}

/// An object's counter, read as immutable: a guarded directory lets nobody but workerd create its
/// `-wal` and `-shm`.
fn value(path: &Path) -> i64 {
    rusqlite::Connection::open_with_flags(
        format!("file:{}?immutable=1", path.display()),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
    )
    .unwrap()
    .query_row("SELECT v FROM n WHERE k = 'n'", [], |r| r.get(0))
    .unwrap()
}

#[test]
fn restore_requests_are_read_from_the_variable() {
    let env = |v: &str| BTreeMap::from([(RESTORE_VARIABLE.to_owned(), v.to_owned())]);
    assert_eq!(
        requested(&env(r#"{"id":"0b6c-1","backup":"1796000000000"}"#)),
        Some(Restore {
            id: "0b6c-1".into(),
            backup: "1796000000000".into(),
            import: None,
        })
    );
    assert_eq!(requested(&env(r#"{"id":"../x","backup":"1"}"#)), None);
    assert_eq!(requested(&env(r#"{"id":"a","backup":"x1"}"#)), None);
    assert_eq!(requested(&BTreeMap::new()), None);
    assert!(safe_path("t-a-e-Counter/0f1e.sqlite"));
    assert!(safe_path("t-a-e-Counter/metadata.sqlite"));
    assert!(!safe_path("../x.sqlite"));
    assert!(!safe_path(".opngw-replaced/x.sqlite"));
    assert!(!safe_path("a/b/c.sqlite"));
    assert!(!safe_path("a/b.txt"));
}

#[test]
fn open_and_closed_databases_are_copied_consistently() {
    let dir = temp("snapshot");
    let open = object(&dir, "ns", "open", 7);
    // Open: the WAL holds the committed row; the copy has it.
    assert!(sibling(&dir.join("ns/open.sqlite"), "-wal").exists());
    let copy = dir.join("copy.sqlite");
    let (sha, size) = snapshot(&dir.join("ns/open.sqlite"), &copy)
        .unwrap()
        .unwrap();
    assert_eq!(value(&copy), 7);
    assert_eq!(sha.len(), 64);
    assert!(size > 0);
    // A writer holding a write transaction does not block the read-only copy (WAL).
    open.execute_batch("BEGIN IMMEDIATE; UPDATE n SET v = 8")
        .unwrap();
    let (_, _) = snapshot(&dir.join("ns/open.sqlite"), &copy)
        .unwrap()
        .unwrap();
    assert_eq!(value(&copy), 7, "only committed state");
    open.execute_batch("COMMIT").unwrap();
    drop(open);
    // Closed (the last connection removed -wal and -shm): copied as a file.
    let closed = dir.join("ns/open.sqlite");
    assert!(!sibling(&closed, "-wal").exists());
    let (_, _) = snapshot(&closed, &copy).unwrap().unwrap();
    assert_eq!(value(&copy), 8);
    // Gone: nothing to copy.
    assert_eq!(snapshot(&dir.join("ns/gone.sqlite"), &copy).unwrap(), None);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
#[allow(clippy::too_many_lines)] // one scenario
async fn backups_upload_changes_only_and_restore_into_place() {
    let dir = temp("env");
    let scratch = temp("scratch");
    let bucket = MemoryStore::default();
    let prefix = prefix("t/a/production");
    let a = object(&dir, "t-a-e-Counter", "a", 1);
    let b = object(&dir, "t-a-e-Counter", "b", 10);
    drop(b);
    std::fs::create_dir_all(dir.join(".opngw-replaced/old")).unwrap();
    let mut known = Known::default();
    let first = back_up(
        &bucket,
        (&dir, &prefix),
        &mut known,
        ("runner-1", ""),
        &scratch,
    )
    .await
    .unwrap();
    let first_id = first.backup.unwrap();
    assert_eq!(first.files, 2);
    assert_eq!(first.uploaded_bytes, first.bytes);
    // Nothing changed: nothing written.
    let again = back_up(
        &bucket,
        (&dir, &prefix),
        &mut known,
        ("runner-1", ""),
        &scratch,
    )
    .await
    .unwrap();
    assert_eq!(again, Outcome::default());
    // One object changed: only its file is uploaded.
    a.execute("UPDATE n SET v = 2", []).unwrap();
    let second = back_up(
        &bucket,
        (&dir, &prefix),
        &mut known,
        ("runner-1", ""),
        &scratch,
    )
    .await
    .unwrap();
    assert!(second.backup.unwrap() > first_id);
    assert_eq!(second.files, 2);
    assert!(second.uploaded_bytes < second.bytes, "{second:?}");
    // On request a backup is written even without a change.
    let asked = back_up(
        &bucket,
        (&dir, &prefix),
        &mut known,
        ("runner-1", "req-1"),
        &scratch,
    )
    .await
    .unwrap();
    assert_eq!(asked.uploaded_bytes, 0);
    let manifest: Manifest = serde_json::from_slice(
        &bucket
            .get(&format!("{prefix}backups/{}.json", asked.backup.unwrap()))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(manifest.request, "req-1");
    assert_eq!(manifest.files.len(), 2);
    assert!(manifest.files.iter().all(|f| safe_path(&f.path)));
    a.execute("UPDATE n SET v = 3", []).unwrap();
    drop(a);

    // Restore the first backup: the current namespace moves aside, the backup comes in.
    let restore = Restore {
        id: "r1".into(),
        backup: first_id.to_string(),
        import: None,
    };
    assert!(pending(&dir, &restore));
    let files = super::restore(&bucket, (&dir, &prefix), &restore)
        .await
        .unwrap();
    assert_eq!(files, 2);
    assert_eq!(value(&dir.join("t-a-e-Counter/a.sqlite")), 1);
    assert_eq!(value(&dir.join("t-a-e-Counter/b.sqlite")), 10);
    assert_eq!(
        value(&dir.join(".opngw-replaced.t-a-e-Counter/a.sqlite")),
        3
    );
    // Agent 0.1.5's set of replaced namespaces is gone; the restored namespace is guarded.
    assert!(!dir.join(".opngw-replaced").exists());
    if root() {
        // Root gives them to workerd's user instead of opening their modes.
        use std::os::unix::fs::MetadataExt;
        for path in ["t-a-e-Counter", "t-a-e-Counter/a.sqlite"] {
            let owner = std::fs::metadata(dir.join(path)).unwrap().uid();
            assert_eq!(owner, 65534, "{path}");
        }
    } else {
        assert_eq!(mode(&dir.join("t-a-e-Counter")), GUARDED);
        assert_eq!(mode(&dir.join("t-a-e-Counter/a.sqlite")), 0o666);
    }
    assert!(!pending(&dir, &restore));
    assert!(!dir.join(".opngw-restore-r1").exists());
    // A damaged file leaves the data untouched.
    let first: Manifest = serde_json::from_slice(
        &bucket
            .get(&format!("{prefix}backups/{first_id}.json"))
            .await
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    let key = format!("{prefix}files/{}", first.files[0].sha256);
    bucket.put(&key, b"garbage".to_vec()).await.unwrap();
    let broken = Restore {
        id: "r2".into(),
        backup: first_id.to_string(),
        import: None,
    };
    let error = super::restore(&bucket, (&dir, &prefix), &broken)
        .await
        .unwrap_err();
    assert!(error.contains("damaged"), "{error}");
    assert_eq!(value(&dir.join("t-a-e-Counter/a.sqlite")), 1);
    assert!(pending(&dir, &broken));
    let missing = Restore {
        id: "r3".into(),
        backup: "1".into(),
        import: None,
    };
    assert!(
        super::restore(&bucket, (&dir, &prefix), &missing)
            .await
            .unwrap_err()
            .contains("not found")
    );
    release(&dir);
    let _ = std::fs::remove_dir_all(&scratch);
}

/// Whether the tests run as root (as under devbuild): root ignores the mode bits the guarded
/// directories rely on, and `guard` gives a directory to workerd's user instead.
fn root() -> bool {
    use std::os::unix::fs::MetadataExt;
    let probe = temp("root-probe");
    let root = std::fs::metadata(&probe).is_ok_and(|m| m.uid() == 0);
    let _ = std::fs::remove_dir_all(&probe);
    root
}

/// Skips a test that relies on mode bits when it runs as root.
macro_rules! not_as_root {
    () => {
        if root() {
            eprintln!("skipped: runs as root, which ignores the mode bits this test relies on");
            return;
        }
    };
}

fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn set_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

/// Makes a test directory writable again and removes it.
fn release(dir: &Path) {
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir()) {
            set_mode(&entry.path(), 0o755);
        }
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// A restore on the runner that holds the objects (opngw ADR-0092 addendum): a namespace
/// directory workerd made (here: one the runner cannot write, as user 65534's `0755` is for the
/// runner) is moved aside inside the environment's directory, never into another directory, and
/// one the runner cannot remove later is moved aside once more instead of failing the restore.
#[tokio::test]
async fn restores_on_the_same_runner_move_workerds_directories_inside_the_environment() {
    not_as_root!();
    let dir = temp("same-runner");
    let bucket = MemoryStore::default();
    let prefix = prefix("t/a/production");
    drop(object(&dir, "t-a-e-Counter", "a", 1));
    let mut known = Known::default();
    let backup = back_up(
        &bucket,
        (&dir, &prefix),
        &mut known,
        ("runner-1", ""),
        &temp("same-runner-scratch"),
    )
    .await
    .unwrap()
    .backup
    .unwrap();
    drop(object(&dir, "t-a-e-Counter", "a", 2));
    // As workerd left it: the runner can read and list it, not write it.
    set_mode(&dir.join("t-a-e-Counter"), 0o555);
    // Moving it into another directory fails (the old layout of agent 0.1.5).
    std::fs::create_dir_all(dir.join(".elsewhere")).unwrap();
    assert_eq!(
        std::fs::rename(dir.join("t-a-e-Counter"), dir.join(".elsewhere/x"))
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::PermissionDenied
    );
    let restore = |id: &str| Restore {
        id: id.into(),
        backup: backup.to_string(),
        import: None,
    };
    assert_eq!(
        super::restore(&bucket, (&dir, &prefix), &restore("r1"))
            .await
            .unwrap(),
        1
    );
    assert_eq!(value(&dir.join("t-a-e-Counter/a.sqlite")), 1);
    assert_eq!(
        value(&dir.join(".opngw-replaced.t-a-e-Counter/a.sqlite")),
        2
    );
    assert_eq!(mode(&dir.join("t-a-e-Counter")), GUARDED);
    // The next restore: workerd's old directory cannot be removed, so it is moved aside; the
    // runner's own (guarded) one is taken back and replaced.
    assert_eq!(
        super::restore(&bucket, (&dir, &prefix), &restore("r2"))
            .await
            .unwrap(),
        1
    );
    assert!(!pending(&dir, &restore("r2")));
    let names: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    let stale: Vec<&String> = names
        .iter()
        .filter(|n| n.starts_with(".opngw-stale-"))
        .collect();
    assert_eq!(stale.len(), 1, "{names:?}");
    assert_eq!(value(&dir.join(stale[0]).join("a.sqlite")), 2);
    assert_eq!(mode(&dir.join(".opngw-replaced.t-a-e-Counter")), 0o755);
    assert_eq!(
        value(&dir.join(".opngw-replaced.t-a-e-Counter/a.sqlite")),
        1
    );
    assert_eq!(value(&dir.join("t-a-e-Counter/a.sqlite")), 1);
    // A third one removes the runner's replaced set.
    super::restore(&bucket, (&dir, &prefix), &restore("r3"))
        .await
        .unwrap();
    let replaced = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| {
            e.file_name()
                .to_string_lossy()
                .starts_with(".opngw-replaced")
        })
        .count();
    assert_eq!(replaced, 1);
    release(&dir);
}

/// The runner's read-only SQLite connections never leave a `-wal` or `-shm` in a guarded namespace
/// directory: workerd could not write files of the runner's user (ADR-0092 addendum).
#[test]
fn guarded_namespace_directories_keep_the_runner_from_creating_files() {
    not_as_root!();
    let dir = temp("guarded");
    let namespace = dir.join("t-a-e-Counter");
    namespace_dir(&namespace).unwrap();
    assert_eq!(mode(&namespace), GUARDED);
    // workerd's own file, closed (no -wal, no -shm), as after an eviction.
    set_mode(&namespace, 0o755);
    drop(object(&dir, "t-a-e-Counter", "a", 5));
    namespace_dir(&namespace).unwrap();
    assert_eq!(mode(&namespace), GUARDED);
    let src = namespace.join("a.sqlite");
    assert!(!sibling(&src, "-wal").exists());
    // An online backup racing an eviction fails instead of creating the files.
    assert!(online(&src, &dir.join("copy.sqlite")).is_err());
    assert!(!sibling(&src, "-wal").exists());
    assert!(!sibling(&src, "-shm").exists());
    // A closed object is copied as a file.
    let (_, size) = snapshot(&src, &dir.join("copy.sqlite")).unwrap().unwrap();
    assert!(size > 0);
    assert_eq!(value(&dir.join("copy.sqlite")), 5);
    release(&dir);
}

#[test]
fn restore_outcomes_name_their_environment() {
    let applied = ObjectRestoreReport::new("t/app-1/production", "r1", Ok(3));
    assert_eq!(
        (
            applied.application.as_str(),
            applied.environment.as_str(),
            applied.id.as_str(),
            applied.error.as_str(),
            applied.files
        ),
        ("app-1", "production", "r1", "", 3)
    );
    let failed = ObjectRestoreReport::new("t/app-1/production", "r2", Err("x".repeat(5000)));
    assert_eq!(failed.error.len(), 1024);
    assert_eq!(failed.files, 0);
    // Applied restores are found from their markers until the control plane was told.
    let dir = temp("applied");
    std::fs::create_dir_all(dir.join("t/app-1/production")).unwrap();
    std::fs::write(dir.join("t/app-1/production").join(MARKER), "r1").unwrap();
    let r = |id: &str| {
        Some(Restore {
            id: id.into(),
            backup: "1".into(),
            import: None,
        })
    };
    let here = HashMap::from([
        ("t/app-1/production".to_owned(), r("r1")),
        ("t/app-2/production".to_owned(), r("r9")),
        ("t/app-3/production".to_owned(), None),
    ]);
    let found = applied_restores(&here, &dir, &BTreeSet::new(), &[]);
    assert_eq!(
        found,
        vec![ObjectRestoreReport::new("t/app-1/production", "r1", Ok(0))]
    );
    let none: Vec<ObjectRestoreReport> = Vec::new();
    assert_eq!(
        applied_restores(&here, &dir, &BTreeSet::from(["r1".to_owned()]), &[]),
        none
    );
    assert_eq!(
        applied_restores(&here, &dir, &BTreeSet::new(), &found),
        none
    );
    let reports = RestoreReports::default();
    reports.push(failed.clone());
    assert_eq!(reports.take(), vec![failed]);
    assert_eq!(reports.take(), none);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn retention_keeps_seven_days_and_the_two_newest() {
    let bucket = MemoryStore::default();
    let prefix = prefix("t/a/e");
    let day = 24 * 3600 * 1000;
    let now = 100 * day;
    let manifest = |id: u64, sha: &str| Manifest {
        version: 1,
        taken_at_ms: id,
        runner: String::new(),
        request: String::new(),
        files: vec![ManifestFile {
            path: "ns/x.sqlite".into(),
            sha256: sha.into(),
            size: 1,
        }],
    };
    for (id, sha) in [
        (now - 20 * day, "old"),
        (now - 9 * day, "older"),
        (now - 3 * day, "kept"),
        (now - day, "kept"),
    ] {
        bucket
            .put(
                &format!("{prefix}backups/{id}.json"),
                serde_json::to_vec(&manifest(id, sha)).unwrap(),
            )
            .await
            .unwrap();
        bucket
            .put(&format!("{prefix}files/{sha}"), vec![1])
            .await
            .unwrap();
    }
    let removed = prune(&bucket, &prefix, now).await.unwrap();
    assert_eq!(removed, vec![now - 20 * day, now - 9 * day]);
    assert_eq!(
        bucket.list(&format!("{prefix}files/")).await.unwrap(),
        vec![format!("{prefix}files/kept")]
    );
    // Old but among the two newest: kept.
    let bucket = MemoryStore::default();
    for id in [now - 30 * day, now - 20 * day] {
        bucket
            .put(
                &format!("{prefix}backups/{id}.json"),
                serde_json::to_vec(&manifest(id, "x")).unwrap(),
            )
            .await
            .unwrap();
    }
    assert_eq!(
        prune(&bucket, &prefix, now).await.unwrap(),
        Vec::<u64>::new()
    );
}

#[test]
fn closed_metadata_is_read_for_its_alarm() {
    let dir = temp("alarm");
    let path = dir.join("metadata.sqlite");
    {
        let c = rusqlite::Connection::open(&path).unwrap();
        c.pragma_update(None, "journal_mode", "WAL").unwrap();
        c.execute_batch(
            "CREATE TABLE _cf_ALARM (actor_id TEXT, scheduled_time INTEGER, actor_name TEXT);
             INSERT INTO _cf_ALARM VALUES ('x', 1796000000000000000, NULL);",
        )
        .unwrap();
    }
    assert!(!sibling(&path, "-wal").exists());
    // Read-only and without write access to the directory, as the runner reads workerd's.
    let mut perms = std::fs::metadata(&dir).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o555);
    std::fs::set_permissions(&dir, perms).unwrap();
    let alarm = crate::isolates::earliest_alarm(&path);
    let mut perms = std::fs::metadata(&dir).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut perms, 0o755);
    std::fs::set_permissions(&dir, perms).unwrap();
    assert_eq!(
        alarm,
        std::time::UNIX_EPOCH.checked_add(Duration::from_secs(1_796_000_000))
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// opngw ADR-0134 §2: a class moved from another application takes only its namespace from
/// that application's backup, under the same unique key, once, and never over objects.
#[tokio::test]
async fn imports_take_one_namespace_of_another_applications_backup() {
    let source = temp("import-source");
    let target = temp("import-target");
    let scratch = temp("import-scratch");
    let bucket = MemoryStore::default();
    let from = prefix("t/b/production");
    drop(object(&source, "b-production-Room", "lobby", 7));
    drop(object(&source, "b-production-Other", "x", 1));
    let backup = back_up(
        &bucket,
        (&source, &from),
        &mut Known::default(),
        ("runner-1", ""),
        &scratch,
    )
    .await
    .unwrap()
    .backup
    .unwrap();
    let env = BTreeMap::from([(
        IMPORT_VARIABLE.to_owned(),
        format!(
            r#"[{{"id":"i1","source":"t/b/production","backup":"{backup}","key":"b-production-Room"}},{{"id":"bad","source":"../x","backup":"1","key":"k"}}]"#
        ),
    )]);
    let imports = imports(&env);
    assert_eq!(imports.len(), 1);
    let import = &imports[0];
    // The target environment's own namespace directory exists already (made before the host).
    namespace_dir(&target.join("b-production-Room")).unwrap();
    assert!(pending(&target, import));
    let files = super::restore(&bucket, (&target, &prefix("t/a/production")), import)
        .await
        .unwrap();
    assert_eq!(files, 1);
    assert_eq!(value(&target.join("b-production-Room/lobby.sqlite")), 7);
    assert!(!target.join("b-production-Other").exists());
    assert!(!pending(&target, import));
    // A restore marker of the environment's own is a different record.
    assert!(pending(
        &target,
        &Restore {
            id: "i1".into(),
            backup: backup.to_string(),
            import: None,
        }
    ));
    // Never over objects the environment has.
    let again = Restore {
        id: "i2".into(),
        ..import.clone()
    };
    let error = super::restore(&bucket, (&target, &prefix("t/a/production")), &again)
        .await
        .unwrap_err();
    assert!(error.contains("already has objects"), "{error}");
    assert_eq!(value(&target.join("b-production-Room/lobby.sqlite")), 7);
    release(&target);
    release(&source);
    for dir in [source, target, scratch] {
        let _ = std::fs::remove_dir_all(dir);
    }
}
