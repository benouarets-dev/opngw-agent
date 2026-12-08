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
    crate::engine::assert_parity(&config);
    crate::engine::assert_group(&config, None);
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
    crate::engine::assert_parity(&plain);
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

/// Isolates of one tenant go to one host per heap class, each with the heap of its class
/// (opngw ADR-0086 addendum 2026-12-08).
#[test]
fn budgets_of_128_and_512_in_one_tenant_are_two_hosts_with_fitting_heaps() {
    let isolate: Isolate = serde_json::from_value(json!({
        "main": "index.js",
        "compatibility_date": "2026-11-01"
    }))
    .unwrap();
    let desired = |id: &str, memory: Option<u64>| Desired {
        workload: Workload {
            id: id.into(),
            memory_bytes: memory,
            ..workload("t1", "net-a", None)
        },
        isolate: isolate.clone(),
    };
    let want = [
        desired("small", Some(128 << 20)),
        desired("default", None),
        desired("raised", Some(64 << 20)),
        desired("large", Some(512 << 20)),
    ];
    let hosts = groups(Sharing::Tenant, &want);
    let ids = |group: &str| -> Vec<&str> {
        hosts[group]
            .iter()
            .map(|d| d.workload.id.as_str())
            .collect()
    };
    assert_eq!(hosts.len(), 2, "{:?}", hosts.keys());
    assert_eq!(ids("t1"), ["small", "default", "raised"]);
    assert_eq!(ids("t1~512"), ["large"]);
    let heap = |group: &str| heap_mib(hosts[group].iter().map(|d| &d.workload));
    assert_eq!(heap("t1"), 20);
    assert_eq!(heap("t1~512"), 84);
    // The raised budget counts 128 MiB toward the host's limit.
    assert_eq!(budget(&want[2].workload), 128 << 20);
    // Shared hosts split by class too; names keep the class.
    assert_eq!(group(Sharing::Host, &want[3].workload), "shared~512");
    assert_eq!(
        short("01a2528c-68f4-7000-8000-000000000000~512"),
        "01a2528c68f4c512"
    );
    assert_eq!(
        short("01a2528c-68f4-7000-8000-000000000000"),
        "01a2528c68f4"
    );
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
    crate::engine::assert_parity(&config);
    let mounts = config["HostConfig"]["Mounts"].as_array().unwrap();
    assert_eq!(mounts.len(), 2);
    assert_eq!(config["Cmd"][0], "serve");
    assert_eq!(config["Cmd"].as_array().unwrap().len(), 2);
    let loaders = Plan {
        experimental: true,
        ..plan(None)
    };
    let config = host_config("loaders", &loaders, "img", "10.0.0.5", (None, None));
    crate::engine::assert_parity(&config);
    assert_eq!(config["Cmd"][1], "--experimental");
    assert_eq!(mounts[0]["VolumeOptions"]["Subpath"], "sockets/t1");
    assert_eq!(mounts[1]["Source"], "opngw_objects");
    assert_eq!(mounts[1]["Target"], workerd::OBJECTS_DIR);
    assert_eq!(mounts[1]["ReadOnly"], false);
    assert_eq!(mounts[1]["VolumeOptions"]["Subpath"], "t1/app-1/production");
    // Without objects nothing of the volume is mounted.
    let plain = host_config("t1", &plan(None), "img", "10.0.0.5", (None, Some(&objects)));
    crate::engine::assert_parity(&plain);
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
    let docker = crate::engine::docker(std::path::Path::new(&socket));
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
            specs: None,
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
            specs: None,
        },
        crate::engine::docker(std::path::Path::new("/nonexistent/docker.sock")),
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

/// The previous generation is retired once its successor is ready and no gateway has routed to
/// it for `DRAIN` (opngw ADR-0086 addendum 2026-12-07), and at the latest `MAX_DRAIN` after the
/// successor's first answer even when the routes stay unconfirmed or its health flaps (a slow
/// disk made probes time out on TST and the old host ran on for minutes).
#[tokio::test]
async fn previous_generations_drain_once_the_gateways_route_away() {
    let mut hosts = hosts(Duration::from_secs(3600));
    let old = host("old", "running");
    let new = Generation {
        id: "new".into(),
        spec: "fedcba9876543210".into(),
        serves: BTreeMap::from([("t1-a".to_owned(), 32800), ("t1-b".to_owned(), 32801)]),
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
    let earlier = now.checked_sub(DRAIN + Duration::from_secs(1)).unwrap();
    hosts
        .health
        .insert("new".into(), health(Some(earlier), Some(earlier)));
    // Ready long enough, but the routes are unknown or still lead to the old one.
    hosts.track_routes(&generations, &current);
    assert!(hosts.awaits_routes());
    assert!(
        !hosts.retire(&old, &generations, &current),
        "routes unknown"
    );
    hosts.routes_acknowledged(&crate::classhosts::ReportAck {
        routed: vec!["10.0.0.5:32768".into(), "10.0.0.5:32800".into()],
        routes_known: true,
    });
    hosts.track_routes(&generations, &current);
    assert!(!hosts.retire(&old, &generations, &current), "still routed");
    // The gateways moved: it drains for DRAIN from then.
    hosts.routes_acknowledged(&crate::classhosts::ReportAck {
        routed: vec!["10.0.0.5:32800".into(), "10.0.0.5:32801".into()],
        routes_known: true,
    });
    hosts.track_routes(&generations, &current);
    assert!(!hosts.retire(&old, &generations, &current), "draining");
    hosts.unrouted_since.insert("old".into(), earlier);
    assert!(hosts.retire(&old, &generations, &current), "drained");
    // Unconfirmed routes: it stays until MAX_DRAIN after the successor first answered.
    hosts.unrouted_since.clear();
    hosts.routed = None;
    let long_ago = now.checked_sub(MAX_DRAIN + Duration::from_secs(1)).unwrap();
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

/// A Docker Engine API for isolate hosts, enough for [`Hosts::reconcile`]: containers by label,
/// published ports that answer HTTP once their container started, and an archive copy that takes
/// `slow` (a disk that stalls, as on TST on 2026-12-07).
#[derive(Default)]
struct FakeDocker {
    containers: std::sync::Mutex<Vec<FakeContainer>>,
    slow: std::sync::Mutex<Duration>,
    next: std::sync::atomic::AtomicUsize,
    /// The id of the workerd image (`None`: the engine cannot tell).
    image_id: std::sync::Mutex<Option<String>>,
    /// Starting a container that ran before fails.
    fail_restart: std::sync::atomic::AtomicBool,
    creates: std::sync::atomic::AtomicUsize,
    archives: std::sync::atomic::AtomicUsize,
    /// Networks as Docker keeps them, name → id (`None`: every network exists): created, listed
    /// as managed, removed only while no running container is attached; a container is bound to
    /// the id it was created with and does not start once that network is gone, even when one of
    /// the same name was created again.
    networks: std::sync::Mutex<Option<BTreeMap<String, usize>>>,
    /// The filters of the last `GET /events`.
    events: std::sync::Mutex<String>,
}

struct FakeContainer {
    id: String,
    labels: Value,
    /// The image id it was created from.
    image: String,
    mounts: Value,
    /// `HostConfig.NetworkMode`, and the id of that network when the container was created.
    network: String,
    network_id: Option<usize>,
    oom: bool,
    /// Stopped by workerd itself: an isolate reached its V8 heap limit (its last output says so).
    heap: bool,
    started: bool,
    state: String,
    /// Container port → host port.
    ports: Vec<(u16, u16)>,
    listeners: Vec<tokio::task::JoinHandle<()>>,
}

impl FakeDocker {
    /// Stops a container as the kernel would for its memory limit (`oom`) or a kill.
    /// workerd aborts: an isolate reached its V8 heap limit (exit code 1, not killed).
    fn heap_abort(&self, id: &str) {
        self.stop(id, false);
        for c in self
            .containers
            .lock()
            .unwrap()
            .iter_mut()
            .filter(|c| c.id == id)
        {
            c.heap = true;
        }
    }

    fn stop(&self, id: &str, oom: bool) {
        for c in self
            .containers
            .lock()
            .unwrap()
            .iter_mut()
            .filter(|c| c.id == id)
        {
            c.state = "exited".into();
            c.oom = oom;
            c.heap = false;
            for listener in c.listeners.drain(..) {
                listener.abort();
            }
        }
    }

    fn count(counter: &std::sync::atomic::AtomicUsize) -> usize {
        counter.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Serves the API on a Unix socket in `dir`; returns the client.
    fn serve(self: &Arc<Self>, dir: &std::path::Path) -> Engine {
        let socket = dir.join("docker.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let fake = Arc::clone(self);
        let router = axum::Router::new()
            .fallback(
                |axum::extract::State(fake): axum::extract::State<Arc<Self>>,
                 method: axum::http::Method,
                 uri: axum::http::Uri,
                 body: axum::body::Bytes| async move {
                    fake.handle(&method, &uri, &body).await
                },
            )
            .with_state(fake);
        tokio::spawn(async move { axum::serve(listener, router).await });
        crate::engine::docker(&socket)
    }

    #[allow(clippy::too_many_lines)] // one arm per endpoint
    async fn handle(
        &self,
        method: &axum::http::Method,
        uri: &axum::http::Uri,
        body: &[u8],
    ) -> (axum::http::StatusCode, String) {
        use axum::http::{Method, StatusCode};
        let path = uri.path();
        let segments: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let ok = |body: String| (StatusCode::OK, body);
        match (method, segments.as_slice()) {
            (&Method::GET, ["containers", "json"]) => {
                let listed: Vec<Value> = self
                    .containers
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|c| {
                        let ports: Vec<Value> = c
                            .ports
                            .iter()
                            .filter(|_| c.state == "running")
                            .map(|(private, public)| {
                                json!({ "PrivatePort": private, "PublicPort": public })
                            })
                            .collect();
                        json!({ "Id": c.id, "Labels": c.labels, "State": c.state, "Ports": ports })
                    })
                    .collect();
                ok(Value::Array(listed).to_string())
            }
            (&Method::GET, ["events"]) => {
                *self.events.lock().unwrap() = uri.query().unwrap_or_default().to_owned();
                ok(r#"{"status":"die","Type":"container","Action":"die"}"#.to_owned() + "\n")
            }
            (&Method::GET, ["images", .., "json"]) => ok(match &*self.image_id.lock().unwrap() {
                Some(id) => json!({ "Id": id }).to_string(),
                None => "{}".into(),
            }),
            (&Method::GET, ["networks", name]) => match &*self.networks.lock().unwrap() {
                Some(networks) if !networks.contains_key(*name) => (
                    StatusCode::NOT_FOUND,
                    r#"{"message":"network not found"}"#.into(),
                ),
                _ => ok("{}".into()),
            },
            (&Method::GET, ["networks"]) => {
                let names: Vec<Value> = self
                    .networks
                    .lock()
                    .unwrap()
                    .iter()
                    .flat_map(BTreeMap::keys)
                    .map(|n| json!({ "Name": n }))
                    .collect();
                ok(Value::Array(names).to_string())
            }
            (&Method::POST, ["networks", "create"]) => {
                let config: Value = serde_json::from_slice(body).unwrap();
                if let Some(networks) = &mut *self.networks.lock().unwrap() {
                    let id = self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    networks.insert(config["Name"].as_str().unwrap().to_owned(), id);
                }
                (StatusCode::CREATED, "{}".into())
            }
            (&Method::DELETE, ["networks", name]) => {
                let attached = self
                    .containers
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|c| c.network == *name && c.state == "running");
                if attached {
                    return (
                        StatusCode::FORBIDDEN,
                        r#"{"message":"active endpoints"}"#.into(),
                    );
                }
                if let Some(networks) = &mut *self.networks.lock().unwrap() {
                    networks.remove(*name);
                }
                (StatusCode::NO_CONTENT, String::new())
            }
            (&Method::GET, ["containers", id, "json"]) => {
                let containers = self.containers.lock().unwrap();
                let Some(c) = containers.iter().find(|c| c.id == *id) else {
                    return (StatusCode::NOT_FOUND, "{}".into());
                };
                ok(json!({
                    "Image": c.image,
                    "State": { "OOMKilled": c.oom, "ExitCode": if c.oom { 137 } else { 0 } },
                    "HostConfig": { "Memory": 384 << 20 },
                })
                .to_string())
            }
            (&Method::GET, ["containers", id, "logs"]) => {
                let containers = self.containers.lock().unwrap();
                let heap = containers.iter().any(|c| c.id == *id && c.heap);
                // Docker's multiplexed stream: stderr frames (short lines: the body is a String).
                let frame = |line: &str| {
                    let len = u8::try_from(line.len()).unwrap();
                    assert!(len < 0x80);
                    format!("\u{2}\0\0\0\0\0\0{}{line}", char::from(len))
                };
                let mut out = frame("2026-12-08T07:38:17Z [1:0x1] Mark-Compact 30.9 -> 30.9 MB\n");
                if heap {
                    out += &frame(
                        "2026-12-08T07:38:17Z {\"level\":\"fatal\",\"message\":\"V8 fatal error; \
                         location = Reached heap limit\"}\n",
                    );
                }
                ok(out)
            }
            (&Method::POST, ["containers", id, "kill"]) => {
                self.stop(id, false);
                (StatusCode::NO_CONTENT, String::new())
            }
            (&Method::POST, ["containers", "create"]) => {
                let config: Value = serde_json::from_slice(body).unwrap();
                let ports = config["ExposedPorts"]
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(|p| {
                        let private: u16 = p.trim_end_matches("/tcp").parse().unwrap();
                        let public = std::net::TcpListener::bind("127.0.0.1:0")
                            .unwrap()
                            .local_addr()
                            .unwrap()
                            .port();
                        (private, public)
                    })
                    .collect();
                let network = config["HostConfig"]["NetworkMode"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let id = format!(
                    "c{}",
                    self.next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                );
                self.creates
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let image = self.image_id.lock().unwrap().clone().unwrap_or_default();
                self.containers.lock().unwrap().push(FakeContainer {
                    id: id.clone(),
                    labels: config["Labels"].clone(),
                    image,
                    mounts: config["HostConfig"]["Mounts"].clone(),
                    network: network.clone(),
                    network_id: self
                        .networks
                        .lock()
                        .unwrap()
                        .as_ref()
                        .and_then(|n| n.get(&network).copied()),
                    oom: false,
                    heap: false,
                    started: false,
                    state: "created".into(),
                    ports,
                    listeners: Vec::new(),
                });
                (StatusCode::CREATED, json!({ "Id": id }).to_string())
            }
            (&Method::PUT, ["containers", _, "archive"]) => {
                self.archives
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let slow = *self.slow.lock().unwrap();
                tokio::time::sleep(slow).await;
                ok(String::new())
            }
            (&Method::POST, ["containers", id, "start"]) => {
                let mut containers = self.containers.lock().unwrap();
                let Some(c) = containers.iter_mut().find(|c| c.id == *id) else {
                    return (
                        StatusCode::NOT_FOUND,
                        r#"{"message":"no such container"}"#.into(),
                    );
                };
                if let Some(networks) = &*self.networks.lock().unwrap()
                    && networks.get(&c.network).copied() != c.network_id
                {
                    return (
                        StatusCode::NOT_FOUND,
                        r#"{"message":"failed to set up container networking: network not found"}"#
                            .into(),
                    );
                }
                if c.started && self.fail_restart.load(std::sync::atomic::Ordering::Relaxed) {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        r#"{"message":"cannot start"}"#.into(),
                    );
                }
                c.started = true;
                c.oom = false;
                c.state = "running".into();
                for (_, public) in &c.ports {
                    let listener = std::net::TcpListener::bind(("127.0.0.1", *public)).unwrap();
                    listener.set_nonblocking(true).unwrap();
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    c.listeners.push(tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        while let Ok((mut stream, _)) = listener.accept().await {
                            tokio::spawn(async move {
                                let mut buffer = [0u8; 1024];
                                let _ = stream.read(&mut buffer).await;
                                let _ = stream
                                    .write_all(
                                        b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
                                    )
                                    .await;
                            });
                        }
                    }));
                }
                (StatusCode::NO_CONTENT, String::new())
            }
            (&Method::POST, ["containers", id, "stop"]) | (&Method::DELETE, ["containers", id]) => {
                let mut containers = self.containers.lock().unwrap();
                for c in containers.iter_mut().filter(|c| c.id == *id) {
                    c.state = "exited".into();
                    for listener in c.listeners.drain(..) {
                        listener.abort();
                    }
                }
                if *method == Method::DELETE {
                    containers.retain(|c| c.id != *id);
                }
                (StatusCode::NO_CONTENT, String::new())
            }
            _ => (
                StatusCode::NOT_FOUND,
                json!({ "message": format!("{method} {path}") }).to_string(),
            ),
        }
    }
}

/// opngw ADR-0086 addendum 2026-12-07 (504 on TST while a deployment's host was created): a
/// generation whose creation takes 40 s (its archive on a stalling disk) blocks neither the
/// probes nor the reports, the isolate whose version did not change keeps answering at its
/// address with no error the whole time, the changed one keeps serving its previous version, and
/// the new generation takes over all isolates at once when it is ready.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[allow(clippy::too_many_lines)]
async fn a_slow_host_creation_blocks_neither_probes_nor_reports() {
    let dir = std::env::temp_dir().join(format!("opngw-slow-host-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let digest = "ab".repeat(32);
    let bundle = dir.join("bundles").join(&digest);
    std::fs::create_dir_all(&bundle).unwrap();
    std::fs::create_dir_all(dir.join("bundles").join(format!("{digest}.opngw"))).unwrap();
    std::fs::write(
        bundle.join("index.js"),
        "export default { fetch() { return new Response('hi'); } };",
    )
    .unwrap();
    let fake = Arc::new(FakeDocker::default());
    let docker = fake.serve(&dir);
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let mut hosts = Hosts::new(
        Settings {
            image: Some("opngw-workerd@sha256:x".into()),
            sharing: Sharing::Tenant,
            sockets: None,
            host_idle: Duration::from_secs(3600),
            objects: None,
            specs: None,
        },
        docker,
        "127.0.0.1".into(),
        dir.clone(),
        BTreeMap::new(),
        RunnerClient::new(channel),
        Arc::new(RwLock::new(String::new())),
    );
    let desired = |greeting: &str| {
        ["t1-a", "t1-b"]
            .into_iter()
            .map(|id| Desired {
                workload: Workload {
                    id: id.into(),
                    tenant: "t1".into(),
                    application: id.into(),
                    environment: "production".into(),
                    component: "worker".into(),
                    image: format!("localhost/site@sha256:{digest}"),
                    env: BTreeMap::from([(
                        "GREETING".to_owned(),
                        if id == "t1-b" { greeting } else { "a" }.to_owned(),
                    )]),
                    publish: true,
                    replicas: 1,
                    network: format!("{id}-net"),
                    ..Workload::default()
                },
                isolate: Isolate {
                    main: "index.js".into(),
                    compatibility_date: "2026-11-01".into(),
                    compatibility_flags: Vec::new(),
                    asleep: false,
                },
            })
            .collect::<Vec<_>>()
    };
    let healthy =
        |report: &[Container]| report.len() == 2 && report.iter().all(|c| c.state == "healthy");
    // The first generation.
    let started = Instant::now();
    let first = loop {
        let (report, errors) = hosts.reconcile(&desired("v1")).await;
        if healthy(&report) {
            break report;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "{report:?} {errors:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    let (a_before, b_before) = (first[0].clone(), first[1].clone());
    // The second one (t1-b changed) takes 40 s to create.
    *fake.slow.lock().unwrap() = Duration::from_secs(40);
    let v2 = desired("v2");
    let changed = Instant::now();
    let (mut passes, mut longest, mut errors_a) = (0, Duration::ZERO, 0);
    let mut probed_old = Vec::new();
    while changed.elapsed() < Duration::from_secs(38) {
        let pass = Instant::now();
        let (report, errors) = hosts.reconcile(&v2).await;
        longest = longest.max(pass.elapsed());
        passes += 1;
        assert!(
            hosts.is_starting(),
            "the runner passes fast while a host is created"
        );
        assert!(healthy(&report), "{report:?} {errors:?}");
        assert_eq!(
            report[0], a_before,
            "t1-a is served by the previous generation"
        );
        assert_eq!(
            report[1], b_before,
            "t1-b keeps its previous version meanwhile"
        );
        if crate::docker::probe(&a_before.address, "/", Duration::from_secs(1), None)
            .await
            .is_err()
        {
            errors_a += 1;
        }
        probed_old.extend(hosts.health.values().map(|h| h.checked));
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(
        errors_a, 0,
        "requests to t1-a failed while t1-b's host was created"
    );
    assert!(passes >= 60, "{passes} passes in 38 s");
    assert!(longest < Duration::from_secs(2), "a pass took {longest:?}");
    let last_probe = probed_old.iter().max().unwrap();
    assert!(
        last_probe.duration_since(changed) >= Duration::from_secs(35),
        "the previous generation was probed during the creation"
    );
    // The new generation takes over both isolates once it answers.
    let taken = loop {
        let (report, errors) = hosts.reconcile(&v2).await;
        if healthy(&report) && report[1].fingerprint != b_before.fingerprint {
            break report;
        }
        assert!(
            changed.elapsed() < Duration::from_secs(60),
            "{report:?} {errors:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_ne!(
        taken[0].address, a_before.address,
        "t1-a moved with the generation"
    );
    assert_eq!(taken[0].fingerprint, a_before.fingerprint);
    // The control plane publishes the new routes only after 40 s (its database stalls): the
    // gateways still route to the previous generation, which stays and answers meanwhile.
    let old_routes = crate::classhosts::ReportAck {
        routed: vec![a_before.address.clone(), b_before.address.clone()],
        routes_known: true,
    };
    let unconfirmed = Instant::now();
    let mut errors_old = 0;
    while unconfirmed.elapsed() < Duration::from_secs(40) {
        hosts.routes_acknowledged(&old_routes);
        let (report, errors) = hosts.reconcile(&v2).await;
        assert!(healthy(&report), "{report:?} {errors:?}");
        assert!(hosts.awaits_routes());
        assert_eq!(
            fake.containers.lock().unwrap().len(),
            2,
            "the previous one stays"
        );
        if crate::docker::probe(&a_before.address, "/", Duration::from_secs(1), None)
            .await
            .is_err()
        {
            errors_old += 1;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        errors_old, 0,
        "the previous generation answered while still routed"
    );
    // Confirmed: it drains (DRAIN) and is removed then.
    hosts.routes_acknowledged(&crate::classhosts::ReportAck {
        routed: vec![taken[0].address.clone(), taken[1].address.clone()],
        routes_known: true,
    });
    hosts.reconcile(&v2).await;
    let old_id = hosts
        .unrouted_since
        .keys()
        .next()
        .cloned()
        .expect("the previous generation drains");
    *hosts.unrouted_since.get_mut(&old_id).unwrap() = Instant::now().checked_sub(DRAIN).unwrap();
    hosts.reconcile(&v2).await;
    assert_eq!(
        fake.containers.lock().unwrap().len(),
        1,
        "drained and removed"
    );
    hosts.reconcile(&v2).await;
    assert!(!hosts.awaits_routes(), "nothing drains anymore");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A new generation that fails leaves the previous version routed: the failure is reported for
/// the new version, the previous generation's address as a second, healthy entry.
#[tokio::test]
async fn a_failed_generation_leaves_the_previous_version_serving() {
    let mut hosts = hosts(Duration::from_secs(3600));
    let now = Instant::now();
    hosts.health.insert(
        "old".into(),
        Health {
            checked: now,
            ready_since: Some(now),
            last_ok: Some(now),
            first_ok: Some(now),
            served: true,
            running: true,
        },
    );
    let old = Generation {
        fingerprints: BTreeMap::from([
            ("t1-a".to_owned(), "a-v1".to_owned()),
            ("t1-b".to_owned(), "b-v1".to_owned()),
        ]),
        ..host("old", "running")
    };
    let desired = [sleeper("t1-a", false), sleeper("t1-b", false)];
    let current = BTreeMap::from([("t1".to_owned(), "fedcba9876543210".to_owned())]);
    let failed = BTreeMap::from([("t1-b".to_owned(), "workerd exited".to_owned())]);
    let report = hosts.report(&desired, &[old], &current, &failed);
    let b: Vec<_> = report.iter().filter(|c| c.workload == "t1-b").collect();
    assert_eq!(b.len(), 2, "{report:?}");
    assert_eq!((b[0].state.as_str(), b[0].replica), ("failed", 0));
    assert_eq!(b[0].address, "");
    assert_eq!((b[1].state.as_str(), b[1].replica), ("healthy", 1));
    assert_eq!(b[1].address, "10.0.0.5:32769");
    assert_eq!(b[1].fingerprint, "b-v1");
}

#[test]
fn bundle_containers_keep_their_docker_configuration() {
    crate::engine::assert_parity(&bundle_config("registry/app@sha256:abc"));
    crate::engine::assert_group(
        &bundle_config("registry/app@sha256:abc"),
        Some("created to copy its bundle out, never started"),
    );
}

/// One isolate on a [`FakeDocker`] in a fresh state directory, with or without prepared host
/// directories (opngw ADR-0086 addendum 2026-12-08).
fn restart_setup(name: &str, specs: bool) -> (PathBuf, Arc<FakeDocker>, Hosts, Vec<Desired>) {
    let dir = std::env::temp_dir().join(format!("opngw-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let digest = "cd".repeat(32);
    let bundle = dir.join("bundles").join(&digest);
    std::fs::create_dir_all(&bundle).unwrap();
    std::fs::create_dir_all(dir.join("bundles").join(format!("{digest}.opngw"))).unwrap();
    std::fs::write(
        bundle.join("index.js"),
        "export default { fetch() { return new Response('hi'); } };",
    )
    .unwrap();
    let fake = Arc::new(FakeDocker::default());
    *fake.image_id.lock().unwrap() = Some("sha256:workerd-1".into());
    let docker = fake.serve(&dir);
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:9").connect_lazy();
    let hosts = Hosts::new(
        Settings {
            image: Some("opngw-workerd@sha256:x".into()),
            sharing: Sharing::Tenant,
            sockets: None,
            host_idle: Duration::from_secs(3600),
            objects: None,
            specs: specs.then(|| Specs {
                volume: "opngw_runner-data".into(),
                subpath: "isolate-specs".into(),
            }),
        },
        docker,
        "127.0.0.1".into(),
        dir.clone(),
        BTreeMap::new(),
        RunnerClient::new(channel),
        Arc::new(RwLock::new(String::new())),
    );
    let desired = vec![Desired {
        workload: Workload {
            id: "t1-a".into(),
            tenant: "t1".into(),
            application: "t1-a".into(),
            environment: "production".into(),
            component: "worker".into(),
            image: format!("localhost/site@sha256:{digest}"),
            publish: true,
            replicas: 1,
            network: "t1-a-net".into(),
            ..Workload::default()
        },
        isolate: Isolate {
            main: "index.js".into(),
            compatibility_date: "2026-11-01".into(),
            compatibility_flags: Vec::new(),
            asleep: false,
        },
    }];
    (dir, fake, hosts, desired)
}

/// Reconciles until the isolate is healthy; returns its report entry and every error reported.
async fn until_healthy(
    hosts: &mut Hosts,
    desired: &[Desired],
    within: Duration,
) -> (Container, Vec<String>) {
    let started = Instant::now();
    let mut reported = Vec::new();
    loop {
        let (report, errors) = hosts.reconcile(desired).await;
        reported.extend(errors.iter().cloned());
        if report.len() == 1 && report[0].state == "healthy" {
            return (report[0].clone(), reported);
        }
        assert!(started.elapsed() < within, "{report:?} {errors:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The ids of the fake's containers.
fn container_ids(fake: &FakeDocker) -> Vec<String> {
    fake.containers
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.id.clone())
        .collect()
}

/// opngw ADR-0086 addendum 2026-12-08 (TST: a host killed for its memory was rebuilt, 78 s of
/// archive copying): a serving host killed for its memory starts again in place, the same
/// container with nothing copied again, answers within seconds, and the kill is never silent: the
/// runner's report names it (and `isolate_host_oom` is logged as a warning).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_killed_for_its_memory_starts_again_in_place_and_warns() {
    let (dir, fake, mut hosts, desired) = restart_setup("oom-restart", false);
    until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
    let id = container_ids(&fake)[0].clone();
    assert_eq!(FakeDocker::count(&fake.archives), 1);
    fake.stop(&id, true);
    let killed = Instant::now();
    let (_, mut errors) = hosts.reconcile(&desired).await;
    assert!(
        hosts.is_starting(),
        "after a restart the runner passes at the fast pace until the host answers"
    );
    let (report, later) = until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    errors.extend(later);
    let took = killed.elapsed();
    assert!(took < Duration::from_secs(10), "{took:?}");
    assert_eq!(
        container_ids(&fake),
        vec![id.clone()],
        "the same container, started again"
    );
    assert_eq!(FakeDocker::count(&fake.creates), 1, "nothing created");
    assert_eq!(FakeDocker::count(&fake.archives), 1, "nothing copied again");
    assert!(
        crate::docker::probe(&report.address, "/", Duration::from_secs(1), None)
            .await
            .is_ok()
    );
    assert!(
        errors
            .iter()
            .any(|e| e.contains("ran out of memory (384 MiB) and was started again")),
        "{errors:?}"
    );
    // The control plane learns it with the isolate, for the console's warning.
    assert_eq!(
        (report.restart_reason.as_str(), report.restarts),
        ("memory", 1)
    );
    assert!(report.restarted_at.is_some_and(|at| at > 1_700_000_000));
    fake.stop(&id, true);
    let (report, _) = until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    assert_eq!(
        (report.restart_reason.as_str(), report.restarts),
        ("memory", 2)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// workerd aborts the whole host when an isolate reaches its V8 heap limit (exit code 1, not
/// killed; TST 2026-12-08): reported as out of memory, never as a crash.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_aborted_at_the_v8_heap_limit_reports_its_isolates_out_of_heap() {
    let (dir, fake, mut hosts, desired) = restart_setup("heap-abort", false);
    until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
    let id = container_ids(&fake)[0].clone();
    fake.heap_abort(&id);
    let (_, mut errors) = hosts.reconcile(&desired).await;
    let (report, later) = until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    errors.extend(later);
    assert_eq!(
        container_ids(&fake),
        vec![id.clone()],
        "started again in place"
    );
    assert!(
        errors
            .iter()
            .any(|e| e.contains("ran out of memory (an isolate reached its V8 heap limit)")),
        "{errors:?}"
    );
    // workerd's abort names no isolate; the host's only one is the culprit.
    assert_eq!(
        (report.restart_reason.as_str(), report.restarts),
        ("heap", 1)
    );
    // A plain crash stays a crash.
    fake.stop(&id, false);
    let (report, _) = until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    assert_eq!(
        (report.restart_reason.as_str(), report.restarts),
        ("crashed", 2)
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn v8_heap_aborts_are_recognized_in_workerd_output() {
    let line = |text: &str| crate::docker::LogEntry {
        stream: "stderr",
        time: String::new(),
        text: text.into(),
    };
    // The lines of the host that TST's copy aborted with (2026-12-08).
    for text in [
        r#"{"timestamp":"1796715495753","level":"fatal","source":"workerd/jsg/setup.c++:43","message":"V8 fatal error; location = Reached heap limit; message = : allocation failed: JavaScript heap out of memory"}"#,
        r#"{"timestamp":"1796716170720","level":"fatal","source":"workerd/jsg/setup.c++:43","message":"V8 fatal error; location = Ineffective mark-compacts near heap limit; message = : allocation failed: JavaScript heap out of memory"}"#,
    ] {
        assert!(super::v8_heap_exhausted(&[
            line("*** Received signal #6: Aborted"),
            line(text)
        ]));
    }
    assert!(!super::v8_heap_exhausted(&[
        line("[1:0x1] Mark-Compact 63.0 (64.3) -> 62.1 (64.6) MB, allocation failure"),
        line("*** Received signal #6: Aborted"),
    ]));
}

/// Both passes of a runner, one after the other (TST on 2026-12-08): while a host is stopped
/// nothing is attached to the isolate hosts' network, and the container reconcile's cleanup of
/// unused networks must leave it, or the host cannot start again in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_container_reconcile_keeps_the_network_of_a_stopped_host() {
    let (dir, fake, mut hosts, desired) = restart_setup("oom-network", false);
    *fake.networks.lock().unwrap() = Some(BTreeMap::new());
    until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
    let id = container_ids(&fake)[0].clone();
    fake.stop(&id, true);
    // The container pass: no container workloads, so every managed network it lists is unused
    // to it but the isolate hosts'.
    let networks = hosts.docker.networks().await.unwrap();
    assert!(networks.iter().any(|n| n == NETWORK), "{networks:?}");
    for network in crate::run::unused_networks(&networks, &[], &BTreeSet::new()) {
        hosts.docker.remove_network(&network).await.unwrap();
    }
    let killed = Instant::now();
    let (report, _) = until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    assert!(killed.elapsed() < Duration::from_secs(10));
    assert_eq!(container_ids(&fake), vec![id], "started again in place");
    assert_eq!(report.restart_reason, "memory");
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stopped isolate host wakes the runner's loop: Docker's `die` and `oom` events of containers
/// with the host label, streamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stopped_host_wakes_the_runner() {
    let dir = std::env::temp_dir().join(format!("opngw-stop-events-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let fake = Arc::new(FakeDocker::default());
    let _engine = fake.serve(&dir);
    let wake = Arc::new(tokio::sync::Notify::new());
    let watcher = {
        let wake = Arc::clone(&wake);
        let docker = crate::docker::Docker::new(&dir.join("docker.sock"));
        tokio::spawn(async move { docker.watch_stops(HOST, &wake).await })
    };
    tokio::time::timeout(Duration::from_secs(5), wake.notified())
        .await
        .expect("woken by the event");
    watcher.abort();
    let query = fake.events.lock().unwrap().clone();
    let filters: Value =
        serde_json::from_str(&url_decode(query.trim_start_matches("filters="))).unwrap();
    assert_eq!(filters["event"], json!(["die", "oom"]));
    assert_eq!(filters["label"], json!([HOST]));
    let _ = std::fs::remove_dir_all(&dir);
}

fn url_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            out.push(u8::from_str_radix(&text[i + 1..i + 3], 16).unwrap());
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap()
}

/// A host that cannot be started again, or whose image is not the one its reference names any
/// more, is replaced by a new one as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_that_cannot_start_again_is_replaced() {
    for case in ["start fails", "image changed"] {
        let (dir, fake, mut hosts, desired) = restart_setup("restart-fallback", false);
        until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
        let id = container_ids(&fake)[0].clone();
        if case == "start fails" {
            fake.fail_restart
                .store(true, std::sync::atomic::Ordering::Relaxed);
        } else {
            *fake.image_id.lock().unwrap() = Some("sha256:workerd-2".into());
        }
        fake.stop(&id, true);
        until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
        let ids = container_ids(&fake);
        assert_eq!(ids.len(), 1, "{case}: {ids:?}");
        assert_ne!(ids[0], id, "{case}: a new container");
        assert_eq!(FakeDocker::count(&fake.creates), 2, "{case}");
        // Replaced with the same spec: still the generation that ran out of memory.
        let (report, _) = until_healthy(&mut hosts, &desired, Duration::from_secs(5)).await;
        assert_eq!(
            (report.restart_reason.as_str(), report.restarts),
            ("memory", 1),
            "{case}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// With prepared host directories nothing is copied into a container: the spec's directory is
/// built once (hard links to the bundle) and mounted read-only, so a host removed and created
/// again (e.g. after a stall) answers within seconds; a spec nothing uses any more is removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prepared_host_directories_are_mounted_instead_of_copied() {
    use std::os::unix::fs::MetadataExt;
    let (dir, fake, mut hosts, desired) = restart_setup("prepared", true);
    until_healthy(&mut hosts, &desired, Duration::from_secs(20)).await;
    assert_eq!(FakeDocker::count(&fake.archives), 0, "nothing copied");
    let (spec, mounts) = {
        let containers = fake.containers.lock().unwrap();
        let c = &containers[0];
        (
            c.labels[SPEC].as_str().unwrap().to_owned(),
            c.mounts.clone(),
        )
    };
    let mount = mounts
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["Target"] == workerd::CONFIG_DIR)
        .expect("the configuration directory is mounted");
    assert_eq!(mount["Source"], "opngw_runner-data");
    assert_eq!(mount["ReadOnly"], true);
    assert_eq!(
        mount["VolumeOptions"]["Subpath"],
        format!("isolate-specs/{spec}")
    );
    let prepared = dir.join("isolate-specs").join(&spec);
    assert!(prepared.join("config.capnp").is_file());
    assert!(prepared.join(PREPARED).is_file());
    let source =
        std::fs::metadata(dir.join("bundles").join("cd".repeat(32)).join("index.js")).unwrap();
    let linked = std::fs::metadata(prepared.join("w/t1-a/index.js")).unwrap();
    assert_eq!(linked.ino(), source.ino(), "hard-linked, not copied");
    assert_eq!(linked.mode() & 0o777, 0o644);
    // Removed (as after a stall that could not be restarted): created again from the directory.
    let id = container_ids(&fake)[0].clone();
    fake.containers.lock().unwrap().retain(|c| c.id != id);
    let removed = Instant::now();
    until_healthy(&mut hosts, &desired, Duration::from_secs(10)).await;
    assert!(removed.elapsed() < Duration::from_secs(10));
    assert_eq!(FakeDocker::count(&fake.archives), 0);
    // Taken away: the spec's directory goes once no generation uses it.
    let started = Instant::now();
    while prepared.exists() {
        let _ = hosts.reconcile(&[]).await;
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "unused spec kept"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}
