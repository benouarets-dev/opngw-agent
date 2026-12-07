use super::*;

fn plan(sockets: Option<&str>) -> Plan {
    Plan {
        spec: "0123456789abcdef".into(),
        experimental: false,
        archive: Archive::default(),
        serves: BTreeMap::from([
            ("shop-edge".to_owned(), 8100),
            ("shop-web".to_owned(), 8101),
        ]),
        fingerprints: BTreeMap::new(),
        memory: (64 + 128 + 128) << 20,
        cpu_millis: 200,
        sockets: sockets.map(str::to_owned),
        objects: None,
        restore: None,
        imports: Vec::new(),
        namespaces: Vec::new(),
    }
}

#[test]
fn hosts_are_hardened_containers_on_their_own_network() {
    let sockets = Sockets {
        volume: "opngw_bindings".into(),
        subdir: "sockets".into(),
        local: PathBuf::from("/var/lib/opngw-bindings/sockets"),
    };
    let config = host_config(
        "tenant-a",
        &plan(Some("tenant-a")),
        "opngw-workerd@sha256:x",
        "10.0.0.5",
        (Some(&sockets), None),
    );
    let host = &config["HostConfig"];
    assert_eq!(config["User"], "65534:65534");
    assert_eq!(host["CapDrop"], json!(["ALL"]));
    assert_eq!(host["SecurityOpt"], json!(["no-new-privileges:true"]));
    assert_eq!(host["NetworkMode"], NETWORK);
    assert_eq!(host["Memory"], (320u64 << 20));
    assert_eq!(host["NanoCpus"], 200_000_000u64);
    for port in ["8080/tcp", "8100/tcp", "8101/tcp"] {
        assert_eq!(
            host["PortBindings"][port][0]["HostIp"], "10.0.0.5",
            "{port}"
        );
    }
    let mount = &host["Mounts"][0];
    assert_eq!(mount["Source"], "opngw_bindings");
    assert_eq!(mount["ReadOnly"], true);
    assert_eq!(mount["VolumeOptions"]["Subpath"], "sockets/tenant-a");
    assert_eq!(
        config["Labels"][SERVES],
        r#"{"shop-edge":8100,"shop-web":8101}"#
    );
    // Without bindings, no sockets.
    let plain = host_config(
        "tenant-a",
        &plan(None),
        "img",
        "10.0.0.5",
        (Some(&sockets), None),
    );
    assert_eq!(plain["HostConfig"]["Mounts"], json!([]));
}

#[test]
fn generations_map_their_isolates_to_published_ports() {
    let listed = HostContainer {
        id: "c1".into(),
        labels: BTreeMap::from([
            (HOST.to_owned(), "true".to_owned()),
            (GROUP.to_owned(), "tenant-a".to_owned()),
            (SPEC.to_owned(), "abc".to_owned()),
            (SERVES.to_owned(), r#"{"shop-edge":8100}"#.to_owned()),
        ]),
        state: "running".into(),
        ports: BTreeMap::from([(8080, 49_001), (8100, 49_002)]),
    };
    let g = generation(&listed).unwrap();
    assert_eq!(g.serves, BTreeMap::from([("shop-edge".to_owned(), 49_002)]));
    assert_eq!(g.members, ["shop-edge"]);
    // A stopped generation has no published ports but still knows its isolates.
    let stopped = generation(&HostContainer {
        state: "exited".into(),
        ports: BTreeMap::new(),
        ..listed.clone()
    })
    .unwrap();
    assert!(stopped.serves.is_empty());
    assert_eq!(stopped.members, ["shop-edge"]);
    assert_eq!(g.health, Some(49_001));
    assert_eq!(g.group, "tenant-a");
}

fn workload(tenant: &str, network: &str, bindings: Option<&str>) -> Workload {
    Workload {
        id: format!("{network}-chat"),
        tenant: tenant.into(),
        application: "app-1".into(),
        environment: "production".into(),
        component: "chat".into(),
        network: network.into(),
        env: bindings.map_or_else(BTreeMap::new, |b| {
            BTreeMap::from([("OPNGW_BINDINGS".to_owned(), b.to_owned())])
        }),
        replicas: 1,
        ..Workload::default()
    }
}

const ROOMS: &str = r#"{"rooms":{"kind":"durable_object","class_name":"ChatRoom","component":"chat"},"cache":{"kind":"sqlite"}}"#;

#[test]
fn tenants_get_their_own_process_unless_the_host_is_shared() {
    let w = |tenant: &str| workload(tenant, "net-a", None);
    assert_eq!(group(Sharing::Tenant, &w("t1")), "t1");
    assert_ne!(
        group(Sharing::Tenant, &w("t1")),
        group(Sharing::Tenant, &w("t2"))
    );
    assert_eq!(
        group(Sharing::Host, &w("t1")),
        group(Sharing::Host, &w("t2"))
    );
    // An environment with Durable Objects gets a host of its own, shared or not (ADR-0091).
    let objects = workload("t1", "net-a", Some(ROOMS));
    assert_eq!(group(Sharing::Tenant, &objects), "objects-net-a");
    assert_eq!(group(Sharing::Host, &objects), "objects-net-a");
    assert_ne!(
        group(Sharing::Tenant, &objects),
        group(Sharing::Tenant, &workload("t1", "net-b", Some(ROOMS)))
    );
    assert_eq!(objects_subdir(&objects), "t1/app-1/production");
}

#[test]
fn object_hosts_mount_their_environments_objects() {
    let sockets = Sockets {
        volume: "opngw_bindings".into(),
        subdir: "sockets".into(),
        local: "/var/lib/opngw-bindings/sockets".into(),
    };
    let objects = Objects {
        volume: "opngw_objects".into(),
        local: "/var/lib/opngw-objects".into(),
    };
    let objects_plan = Plan {
        objects: Some("t1/app-1/production".into()),
        ..plan(Some("t1"))
    };
    let config = host_config(
        "objects-net-a",
        &objects_plan,
        "img",
        "10.0.0.5",
        (Some(&sockets), Some(&objects)),
    );
    let mounts = config["HostConfig"]["Mounts"].as_array().unwrap();
    assert_eq!(mounts.len(), 2);
    assert_eq!(config["Cmd"][0], "serve");
    assert_eq!(config["Cmd"].as_array().unwrap().len(), 2);
    let loaders = Plan {
        experimental: true,
        ..plan(None)
    };
    let config = host_config("loaders", &loaders, "img", "10.0.0.5", (None, None));
    assert_eq!(config["Cmd"][1], "--experimental");
    assert_eq!(mounts[0]["VolumeOptions"]["Subpath"], "sockets/t1");
    assert_eq!(mounts[1]["Source"], "opngw_objects");
    assert_eq!(mounts[1]["Target"], workerd::OBJECTS_DIR);
    assert_eq!(mounts[1]["ReadOnly"], false);
    assert_eq!(mounts[1]["VolumeOptions"]["Subpath"], "t1/app-1/production");
    // Without objects nothing of the volume is mounted.
    let plain = host_config("t1", &plan(None), "img", "10.0.0.5", (None, Some(&objects)));
    assert_eq!(plain["HostConfig"]["Mounts"], json!([]));
}

/// The earliest alarm comes from the namespaces' `metadata.sqlite` (workerd's `_cf_ALARM`).
#[test]
fn alarms_are_read_from_workerds_metadata() {
    let dir = std::env::temp_dir().join(format!("opngw-alarms-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("metadata.sqlite");
    assert_eq!(earliest_alarm(&path), None);
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE _cf_ALARM (actor_id TEXT PRIMARY KEY, scheduled_time INTEGER, \
         actor_name TEXT) WITHOUT ROWID;",
    )
    .unwrap();
    assert_eq!(earliest_alarm(&path), None);
    db.execute_batch(
        "INSERT INTO _cf_ALARM VALUES ('a', 1796363302797000000, 'c'), \
         ('b', 1796363292207000000, NULL);",
    )
    .unwrap();
    assert_eq!(
        earliest_alarm(&path),
        std::time::UNIX_EPOCH.checked_add(Duration::from_millis(1_796_363_292_207))
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// An object host whose isolates all sleep stays while an alarm is due within the host idle
/// time, and a stopped one is started shortly before its alarm (ADR-0091).
#[tokio::test]
async fn object_hosts_stay_for_their_alarms() {
    let root = std::env::temp_dir().join(format!("opngw-object-hosts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let mut hosts = hosts(Duration::ZERO);
    hosts.settings.objects = Some(Objects {
        volume: "opngw_objects".into(),
        local: root.clone(),
    });
    let mut asleep = sleeper("t1-a", true);
    asleep.workload = Workload {
        id: "t1-a".into(),
        ..workload("t1", "net-a", Some(ROOMS))
    };
    let members = [&asleep];
    let name = "objects-net-a";
    let running = [Generation {
        group: name.into(),
        ..host("h1", "running")
    }];
    // No alarm: a host idle time of 0 stops it; without a host none is started.
    assert!(hosts.cold(name, &members, &running));
    assert!(hosts.cold(name, &members, &[]));
    let namespace = root.join("t1/app-1/production").join(workerd::unique_key(
        "app-1",
        "production",
        "ChatRoom",
    ));
    std::fs::create_dir_all(&namespace).unwrap();
    let db = rusqlite::Connection::open(namespace.join("metadata.sqlite")).unwrap();
    db.execute_batch(
        "CREATE TABLE _cf_ALARM (actor_id TEXT PRIMARY KEY, scheduled_time INTEGER, \
         actor_name TEXT) WITHOUT ROWID;",
    )
    .unwrap();
    let at = |from_now: Duration| {
        i64::try_from(
            (std::time::SystemTime::now() + from_now)
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap()
    };
    // Due in an hour: still stopped (outside the idle time and the lead).
    db.execute(
        "INSERT INTO _cf_ALARM VALUES ('x', ?1, NULL)",
        [at(Duration::from_secs(3600))],
    )
    .unwrap();
    assert!(hosts.cold(name, &members, &running));
    assert!(hosts.cold(name, &members, &[]));
    // The alarms of namespaces a restore replaced do not count (opngw ADR-0092).
    let replaced = root.join("t1/app-1/production/.opngw-replaced.x");
    std::fs::create_dir_all(&replaced).unwrap();
    db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
    std::fs::copy(
        namespace.join("metadata.sqlite"),
        replaced.join("metadata.sqlite"),
    )
    .unwrap();
    rusqlite::Connection::open(replaced.join("metadata.sqlite"))
        .unwrap()
        .execute(
            "UPDATE _cf_ALARM SET scheduled_time = ?1",
            [at(Duration::from_secs(1))],
        )
        .unwrap();
    assert!(earliest_alarm(&replaced.join("metadata.sqlite")).is_some());
    assert!(hosts.cold(name, &members, &[]));
    // Due now: kept, and started when there is none.
    db.execute(
        "UPDATE _cf_ALARM SET scheduled_time = ?1",
        [at(Duration::from_secs(1))],
    )
    .unwrap();
    assert!(!hosts.cold(name, &members, &running));
    assert!(!hosts.cold(name, &members, &[]));
    std::fs::remove_dir_all(&root).unwrap();
}

/// Real Docker: `OPNGW_TEST_DOCKER_SOCKET`, `OPNGW_TEST_WORKERD_IMAGE` (the Dockerfile's
/// `workerd` target), `OPNGW_TEST_BUNDLE_IMAGE` (an image with `/worker/index.js`) and
/// `OPNGW_TEST_PUBLISH` (the Docker host's address this machine reaches). Two tenants get two
/// processes; a changed variable makes a new generation that takes over; a runaway request makes
/// the watchdog replace the process; an empty assignment removes everything.
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
async fn hosts_run_generations_on_docker() {
    let vars = [
        "OPNGW_TEST_DOCKER_SOCKET",
        "OPNGW_TEST_WORKERD_IMAGE",
        "OPNGW_TEST_BUNDLE_IMAGE",
        "OPNGW_TEST_PUBLISH",
    ]
    .map(std::env::var);
    let [Ok(socket), Ok(workerd_image), Ok(bundle), Ok(publish)] = vars else {
        eprintln!("skipped: set OPNGW_TEST_DOCKER_SOCKET, _WORKERD_IMAGE, _BUNDLE_IMAGE, _PUBLISH");
        return;
    };
    let docker = Docker::new(std::path::Path::new(&socket));
    let state = std::env::temp_dir().join(format!("opngw-isolates-{}", std::process::id()));
    std::fs::create_dir_all(&state).unwrap();
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let mut hosts = Hosts::new(
        Settings {
            image: Some(workerd_image),
            sharing: Sharing::Tenant,
            sockets: None,
            host_idle: Duration::from_secs(3),
            objects: None,
        },
        docker.clone(),
        publish,
        state.clone(),
        BTreeMap::new(),
        RunnerClient::new(channel),
        Arc::new(RwLock::new(String::new())),
    );
    let workload = |tenant: &str, id: &str, greeting: &str| Workload {
        id: id.into(),
        tenant: tenant.into(),
        application: "app".into(),
        environment: "production".into(),
        component: "edge".into(),
        image: bundle.clone(),
        env: BTreeMap::from([("GREETING".to_owned(), greeting.to_owned())]),
        secrets: BTreeMap::from([("API_KEY".to_owned(), "api-key".to_owned())]),
        secret_revision: "r1".into(),
        publish: true,
        replicas: 1,
        memory_bytes: Some(32 << 20),
        network: format!("{id}-net"),
        ..Workload::default()
    };
    for id in ["t1-edge", "t2-edge"] {
        hosts.secrets.insert(
            id.into(),
            (
                "r1".into(),
                BTreeMap::from([("API_KEY".to_owned(), "s3cr3t".to_owned())]),
            ),
        );
    }
    let isolate = Isolate {
        main: "index.js".into(),
        compatibility_date: "2026-11-01".into(),
        compatibility_flags: Vec::new(),
        asleep: false,
    };
    let desired = |greeting: &str| {
        vec![
            Desired {
                workload: workload("t1", "t1-edge", greeting),
                isolate: isolate.clone(),
            },
            Desired {
                workload: workload("t2", "t2-edge", "hallo"),
                isolate: isolate.clone(),
            },
        ]
    };
    async fn get(address: &str, path: &str) -> Option<String> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::time::timeout(
            Duration::from_secs(2),
            tokio::net::TcpStream::connect(address),
        )
        .await
        .ok()?
        .ok()?;
        stream
            .write_all(format!("GET {path} HTTP/1.0\r\nhost: x\r\n\r\n").as_bytes())
            .await
            .ok()?;
        let mut out = String::new();
        tokio::time::timeout(Duration::from_secs(20), stream.read_to_string(&mut out))
            .await
            .ok()?
            .ok()?;
        out.split_once("\r\n\r\n").map(|(_, b)| b.to_owned())
    }
    /// Passes until every isolate reports `healthy` and `check` holds for the report.
    async fn pass(
        hosts: &mut Hosts,
        want: &[Desired],
        limit: Duration,
        check: impl Fn(&[Container]) -> bool,
    ) -> Vec<Container> {
        let started = Instant::now();
        loop {
            let (report, errors) = hosts.reconcile(want).await;
            if report.len() == want.len()
                && report.iter().all(|c| c.state == "healthy")
                && check(&report)
            {
                return report;
            }
            assert!(started.elapsed() < limit, "{report:?} {errors:?}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    let started = Instant::now();
    let first = pass(&mut hosts, &desired("hi"), Duration::from_secs(120), |_| {
        true
    })
    .await;
    eprintln!("first generation ready after {:?}", started.elapsed());
    let edge = first[0].address.clone();
    assert_eq!(
        get(&edge, "/").await.as_deref(),
        Some(r#"{"greeting":"hi from an isolate","secret":"s3cr3t","db":null}"#)
    );
    assert_eq!(
        get(&first[1].address, "/").await.as_deref(),
        Some(r#"{"greeting":"hallo from an isolate","secret":"s3cr3t","db":null}"#)
    );
    // The isolate's console.log, attributed by the tail worker (the bundle logs each request).
    let mut logged = Vec::new();
    for _ in 0..20 {
        logged = logs(&docker, "t1-edge", 10).await.unwrap();
        if !logged.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(logged.first().map(|l| l.text.as_str()), Some("request /"));
    assert_eq!(logs(&docker, "t9-none", 10).await.unwrap(), Vec::new());
    let listed = docker.labeled(HOST).await.unwrap();
    assert_eq!(listed.len(), 2, "one process per tenant");
    for c in &listed {
        let inspect = docker.inspect(&c.id).await.unwrap();
        eprintln!(
            "host {}: memory limit {} MiB",
            c.labels[GROUP],
            inspect["HostConfig"]["Memory"].as_u64().unwrap_or(0) >> 20
        );
    }

    // A changed variable: a new generation takes over, the old one goes after DRAIN.
    let changed = Instant::now();
    let second = pass(&mut hosts, &desired("hey"), Duration::from_secs(60), |r| {
        r[0].address != edge
    })
    .await;
    eprintln!("next generation serving after {:?}", changed.elapsed());
    assert_eq!(
        get(&second[0].address, "/").await.as_deref(),
        Some(r#"{"greeting":"hey from an isolate","secret":"s3cr3t","db":null}"#)
    );
    assert_eq!(
        second[1].address, first[1].address,
        "the other tenant is untouched"
    );
    let drained = Instant::now();
    loop {
        hosts.reconcile(&desired("hey")).await;
        if docker.labeled(HOST).await.unwrap().len() == 2 {
            break;
        }
        assert!(
            drained.elapsed() < Duration::from_secs(60),
            "old generation kept"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(drained.elapsed() + Duration::from_secs(2) >= DRAIN);

    // A runaway request: the watchdog replaces the stalled process.
    let address = second[0].address.clone();
    let spinning = tokio::spawn(async move { get(&address, "/spin").await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    let watched = Instant::now();
    let third = pass(&mut hosts, &desired("hey"), Duration::from_secs(60), |r| {
        r[0].address != second[0].address
    })
    .await;
    eprintln!("replaced after {:?}", watched.elapsed());
    assert!(watched.elapsed() + Duration::from_secs(2) >= WATCHDOG);
    assert_eq!(
        get(&third[0].address, "/").await.as_deref(),
        Some(r#"{"greeting":"hey from an isolate","secret":"s3cr3t","db":null}"#)
    );
    let _ = spinning.await;

    // Warm hosts: t1's isolate sleeps and stays loaded at the same address, no new generation;
    // waking it is one pass. Asleep for the host idle time (3 s here), its host goes and it is
    // left out of the report; the next wake starts a host again. t2 is untouched throughout.
    let mut sleeping = desired("hey");
    sleeping[0].isolate.asleep = true;
    let running = docker.labeled(HOST).await.unwrap().len();
    let (report, _) = hosts.reconcile(&sleeping).await;
    assert_eq!(report[0].state, "healthy");
    assert_eq!(report[0].address, third[0].address);
    assert_eq!(docker.labeled(HOST).await.unwrap().len(), running);
    let woken = Instant::now();
    let (report, _) = hosts.reconcile(&desired("hey")).await;
    eprintln!("woken on a warm host after {:?}", woken.elapsed());
    assert_eq!(report[0].state, "healthy");
    assert_eq!(report[0].address, third[0].address);
    let slept = Instant::now();
    loop {
        let (report, _) = hosts.reconcile(&sleeping).await;
        if report.len() == 1 {
            assert_eq!(report[0].workload, "t2-edge");
            assert_eq!(report[0].address, third[1].address);
            break;
        }
        assert!(slept.elapsed() < Duration::from_secs(30), "{report:?}");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(slept.elapsed() + Duration::from_secs(1) >= Duration::from_secs(3));
    assert_eq!(docker.labeled(HOST).await.unwrap().len(), running - 1);
    assert_eq!(
        hosts.reconcile(&sleeping).await.0.len(),
        1,
        "no host while asleep"
    );
    let cold = Instant::now();
    pass(&mut hosts, &desired("hey"), Duration::from_secs(60), |_| {
        true
    })
    .await;
    eprintln!("woken without a host after {:?}", cold.elapsed());

    // A broken version of one isolate: its generation never starts; it reports the reason, the
    // tenant's other isolate keeps serving from the running generation.
    if let Ok(broken) = std::env::var("OPNGW_TEST_BROKEN_BUNDLE_IMAGE") {
        let mut with_api = desired("hey");
        with_api.push(Desired {
            workload: workload("t1", "t1-api", "api"),
            isolate: isolate.clone(),
        });
        hosts.secrets.insert(
            "t1-api".into(),
            (
                "r1".into(),
                BTreeMap::from([("API_KEY".to_owned(), "s3cr3t".to_owned())]),
            ),
        );
        let good = pass(&mut hosts, &with_api, Duration::from_secs(60), |_| true).await;
        let api = good[2].clone();
        // Wait for the drain, so only the generation with both isolates is left.
        loop {
            hosts.reconcile(&with_api).await;
            if docker.labeled(HOST).await.unwrap().len() == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let mut bad = with_api.clone();
        bad[0].workload.image = broken;
        let started = Instant::now();
        let report = loop {
            let (report, _) = hosts.reconcile(&bad).await;
            if report[0].state == "failed" {
                break report;
            }
            assert!(started.elapsed() < Duration::from_secs(60), "{report:?}");
            tokio::time::sleep(Duration::from_millis(250)).await;
        };
        assert!(report[0].message.contains("SyntaxError"), "{:?}", report[0]);
        assert_eq!(report[2].state, "healthy");
        assert_eq!(report[2].address, api.address);
        assert_eq!(report[2].fingerprint, api.fingerprint);
        assert_eq!(
            get(&api.address, "/").await.as_deref(),
            Some(r#"{"greeting":"api from an isolate","secret":"s3cr3t","db":null}"#)
        );
    }

    // Nothing assigned: no process at all.
    hosts.reconcile(&[]).await;
    assert_eq!(docker.labeled(HOST).await.unwrap(), Vec::new());
    std::fs::remove_dir_all(&state).unwrap();
}

fn hosts(host_idle: Duration) -> Hosts {
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    Hosts::new(
        Settings {
            image: Some("opngw-workerd@sha256:x".into()),
            sharing: Sharing::Tenant,
            sockets: None,
            host_idle,
            objects: None,
        },
        Docker::new(std::path::Path::new("/nonexistent/docker.sock")),
        "10.0.0.5".into(),
        std::env::temp_dir(),
        BTreeMap::new(),
        RunnerClient::new(channel),
        Arc::new(RwLock::new(String::new())),
    )
}

fn sleeper(id: &str, asleep: bool) -> Desired {
    Desired {
        workload: Workload {
            id: id.into(),
            tenant: "t1".into(),
            replicas: 1,
            ..Workload::default()
        },
        isolate: Isolate {
            main: "index.js".into(),
            compatibility_date: "2026-11-01".into(),
            compatibility_flags: Vec::new(),
            asleep,
        },
    }
}

fn host(id: &str, state: &str) -> Generation {
    Generation {
        id: id.into(),
        group: "t1".into(),
        spec: "0123456789abcdef".into(),
        state: state.into(),
        serves: BTreeMap::from([("t1-a".to_owned(), 32768), ("t1-b".to_owned(), 32769)]),
        members: vec!["t1-a".into(), "t1-b".into()],
        fingerprints: BTreeMap::new(),
        health: Some(32770),
    }
}

/// opngw ADR-0086, warm isolate hosts: a host stays while one of its isolates is awake, and
/// while all sleep until the host idle time; a group without a running host gets none.
#[tokio::test]
async fn hosts_stay_warm_until_all_isolates_slept_for_the_host_idle_time() {
    let running = [host("g1", "running")];
    let (a, b) = (sleeper("t1-a", true), sleeper("t1-b", false));
    let mut warm = hosts(Duration::from_secs(3600));
    assert!(!warm.cold("t1", &[&a, &b], &running), "one is awake");
    assert!(!warm.asleep_since.contains_key("t1"));
    let b = sleeper("t1-b", true);
    assert!(!warm.cold("t1", &[&a, &b], &running), "asleep, still warm");
    let since = warm.asleep_since["t1"];
    assert!(!warm.cold("t1", &[&a, &b], &running));
    assert_eq!(
        warm.asleep_since["t1"], since,
        "counted from the first pass"
    );
    assert!(warm.cold("t1", &[&a, &b], &[]), "no host: none is started");
    assert!(warm.cold("t1", &[&a, &b], &[host("g1", "exited")]));
    // Woken: the count starts over.
    let awake = sleeper("t1-b", false);
    assert!(!warm.cold("t1", &[&a, &awake], &[]));
    assert!(!warm.asleep_since.contains_key("t1"));
    // The host idle time passed (0 here): the host goes.
    let mut short = hosts(Duration::ZERO);
    assert!(short.cold("t1", &[&a, &b], &running));
}

/// A sleeping isolate is reported ready while its host serves it (so the wake needs no pass of
/// the runner), and left out once the host is gone.
#[tokio::test]
async fn sleeping_isolates_are_reported_ready_while_their_host_runs() {
    let mut warm = hosts(Duration::from_secs(3600));
    let now = Instant::now();
    warm.health.insert(
        "g1".into(),
        Health {
            checked: now,
            ready_since: Some(now),
            last_ok: Some(now),
            first_ok: Some(now),
            served: true,
            running: true,
        },
    );
    let desired = [sleeper("t1-a", true), sleeper("t1-b", false)];
    let current = BTreeMap::from([("t1".to_owned(), "0123456789abcdef".to_owned())]);
    let none = BTreeMap::new();
    let report = warm.report(&desired, &[host("g1", "running")], &current, &none);
    assert_eq!(report.len(), 2);
    assert_eq!(report[0].state, "healthy");
    assert_eq!(report[0].address, "10.0.0.5:32768");
    let report = warm.report(&desired, &[], &BTreeMap::new(), &none);
    assert_eq!(report.len(), 1, "{report:?}");
    assert_eq!(
        (report[0].workload.as_str(), report[0].state.as_str()),
        ("t1-b", "starting")
    );
    let failed = BTreeMap::from([("t1-a".to_owned(), "secrets: unavailable".to_owned())]);
    let report = warm.report(&desired, &[], &BTreeMap::new(), &failed);
    assert_eq!(
        report[0].state, "failed",
        "a failure is reported also while asleep"
    );
}

#[test]
fn host_idle_times() {
    assert_eq!(parse_host_idle("30m"), Ok(Duration::from_mins(30)));
    assert_eq!(parse_host_idle("90s"), Ok(Duration::from_secs(90)));
    assert_eq!(parse_host_idle("2h"), Ok(Duration::from_hours(2)));
    assert_eq!(parse_host_idle("0"), Ok(Duration::ZERO));
    for bad in ["", "m", "30", "-1m", "1d", "200h", "1.5h"] {
        assert!(parse_host_idle(bad).is_err(), "{bad}");
    }
}

#[test]
fn the_pass_after_starting_a_generation_comes_fast() {
    let mut health = HashMap::new();
    assert!(!starting(false, &health));
    // Started in this pass: not listed yet, but the next pass must not wait a whole tick.
    assert!(starting(true, &health));
    let now = Instant::now();
    let mut waiting = Health {
        checked: now,
        ready_since: None,
        last_ok: None,
        first_ok: None,
        served: false,
        running: true,
    };
    health.insert("g".to_owned(), waiting);
    assert!(starting(false, &health));
    waiting.served = true;
    health.insert("g".to_owned(), waiting);
    assert!(!starting(false, &health));
}

/// The previous generation is retired once its successor answered for `DRAIN`, and at the latest
/// `MAX_DRAIN` after the successor's first answer even when its health flaps (a slow disk made
/// probes time out on TST and the old host ran on for minutes).
#[tokio::test]
async fn previous_generations_drain_for_a_bounded_time() {
    let mut hosts = hosts(Duration::from_secs(3600));
    let old = host("old", "running");
    let new = Generation {
        id: "new".into(),
        spec: "fedcba9876543210".into(),
        ..host("new", "running")
    };
    let generations = [old.clone(), new.clone()];
    let current = BTreeMap::from([("t1".to_owned(), new.spec.clone())]);
    assert!(
        !hosts.retire(&new, &generations, &current),
        "the current one stays"
    );
    assert!(!hosts.retire(&old, &generations, &current), "no answer yet");
    let now = Instant::now();
    let health = |ready: Option<Instant>, first: Option<Instant>| Health {
        checked: now,
        ready_since: ready,
        last_ok: first,
        first_ok: first,
        served: first.is_some(),
        running: true,
    };
    hosts
        .health
        .insert("new".into(), health(Some(now), Some(now)));
    assert!(!hosts.retire(&old, &generations, &current), "draining");
    let earlier = now.checked_sub(DRAIN + Duration::from_secs(1)).unwrap();
    hosts
        .health
        .insert("new".into(), health(Some(earlier), Some(earlier)));
    assert!(hosts.retire(&old, &generations, &current), "drained");
    // Flapping: not ready right now, but first answered MAX_DRAIN ago.
    let long_ago = now.checked_sub(MAX_DRAIN + Duration::from_secs(1)).unwrap();
    hosts
        .health
        .insert("new".into(), health(None, Some(earlier)));
    assert!(!hosts.retire(&old, &generations, &current));
    hosts
        .health
        .insert("new".into(), health(None, Some(long_ago)));
    assert!(hosts.retire(&old, &generations, &current), "bounded");
}

#[test]
fn open_next_populate_values_go_to_the_archive_under_their_worker() {
    let dir = std::env::temp_dir().join(format!("opngw-populate-files-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("populate")).unwrap();
    std::fs::write(dir.join("populate/0"), "a").unwrap();
    std::fs::write(dir.join("populate/1"), "b").unwrap();
    std::fs::write(
        dir.join("populate.json"),
        r#"{"kv":{"binding":"CACHE","entries":[{"key":"k/a","file":"0"}]},"r2":{"binding":"B","entries":[{"key":"k/b","file":"1"}]}}"#,
    )
    .unwrap();
    let mut runtime = workerd::Runtime::default();
    let files = runtime_extras(&dir, &mut runtime, "w1").unwrap();
    assert!(runtime.populate.is_some());
    assert_eq!(
        files,
        vec![
            ("p/w1/0".to_owned(), dir.join("populate/0")),
            ("p/w1/1".to_owned(), dir.join("populate/1")),
        ]
    );
    // Names other than the pack's numbers, and values the bundle lacks, are refused.
    for entries in [
        r#"[{"key":"k","file":"../x"}]"#,
        r#"[{"key":"k","file":"7"}]"#,
    ] {
        std::fs::write(
            dir.join("populate.json"),
            format!(r#"{{"kv":{{"binding":"CACHE","entries":{entries}}}}}"#),
        )
        .unwrap();
        assert!(
            runtime_extras(&dir, &mut runtime, "w1").is_err(),
            "{entries}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
