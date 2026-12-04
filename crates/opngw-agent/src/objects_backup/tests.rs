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

fn value(path: &Path) -> i64 {
    rusqlite::Connection::open(path)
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
            backup: "1796000000000".into()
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
    };
    assert!(pending(&dir, &restore));
    let files = super::restore(&bucket, (&dir, &prefix), &restore)
        .await
        .unwrap();
    assert_eq!(files, 2);
    assert_eq!(value(&dir.join("t-a-e-Counter/a.sqlite")), 1);
    assert_eq!(value(&dir.join("t-a-e-Counter/b.sqlite")), 10);
    assert_eq!(
        value(&dir.join(".opngw-replaced/t-a-e-Counter/a.sqlite")),
        3
    );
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
    };
    assert!(
        super::restore(&bucket, (&dir, &prefix), &missing)
            .await
            .unwrap_err()
            .contains("not found")
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&scratch);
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
