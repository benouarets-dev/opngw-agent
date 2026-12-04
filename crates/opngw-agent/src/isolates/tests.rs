use super::*;

fn plan(sockets: Option<&str>) -> Plan {
    Plan {
        spec: "0123456789abcdef".into(),
        archive: Vec::new(),
        serves: BTreeMap::from([
            ("shop-edge".to_owned(), 8100),
            ("shop-web".to_owned(), 8101),
        ]),
        fingerprints: BTreeMap::new(),
        memory: (64 + 128 + 128) << 20,
        cpu_millis: 200,
        sockets: sockets.map(str::to_owned),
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
        Some(&sockets),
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
    let plain = host_config("tenant-a", &plan(None), "img", "10.0.0.5", Some(&sockets));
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

#[test]
fn tenants_get_their_own_process_unless_the_host_is_shared() {
    assert_eq!(group(Sharing::Tenant, "t1"), "t1");
    assert_ne!(group(Sharing::Tenant, "t1"), group(Sharing::Tenant, "t2"));
    assert_eq!(group(Sharing::Host, "t1"), group(Sharing::Host, "t2"));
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
        served: false,
        running: true,
    };
    health.insert("g".to_owned(), waiting);
    assert!(starting(false, &health));
    waiting.served = true;
    health.insert("g".to_owned(), waiting);
    assert!(!starting(false, &health));
}
