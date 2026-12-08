//! The containerd engine against a real containerd (opngw ADR-0169 addendum, requirement 6).
//! Ignored: `scripts/e2e-containerd.sh` runs them in a privileged container with containerd and a
//! TLS registry with a login, and sets `OPNGW_E2E_*`.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::json;

use super::*;
use crate::docker::SubnetPool;

fn env(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} is not set: run scripts/e2e-containerd.sh"))
}

fn engine() -> Containerd {
    Containerd::new(
        Path::new(&env("OPNGW_E2E_CONTAINERD")),
        Path::new("/var/lib/opngw-e2e"),
    )
    .with_logger(Path::new("/e2e/opngw-agent"))
}

/// The public test image, pulled once.
async fn public(engine: &Containerd) -> String {
    let image = env("OPNGW_E2E_PUBLIC");
    if !engine.has_image(&image).await.unwrap() {
        engine.pull(&image, None).await.unwrap();
    }
    image
}

/// A hardened container without network, as the runner builds them.
fn container(image: &str, script: &str) -> ContainerSpec {
    ContainerSpec::from_docker(&json!({
        "Image": image,
        "Cmd": ["sh", "-c", script],
        "User": "65534:65534",
        "Labels": { "com.opngw.e2e": "true" },
        "HostConfig": {
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "ReadonlyRootfs": true,
            "PidsLimit": 64,
            "Memory": 64 << 20,
            "Init": true,
            "Tmpfs": { "/tmp": "size=1m" },
        },
    }))
    .unwrap()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn runs_a_container_to_its_exit_code_with_its_output() {
    let engine = engine();
    let image = public(&engine).await;
    let spec = container(
        &image,
        "echo out; echo err >&2; id -u; touch /x 2>/dev/null || echo ro; exit 3",
    );
    let id = engine.create("opngw-e2e-exit", &spec).await.unwrap();
    assert_eq!(
        engine.status(&id).await.unwrap(),
        (false, None),
        "created, not started"
    );
    engine.start(&id).await.unwrap();
    let mut exit = None;
    for _ in 0..100 {
        if let (false, Some(code)) = engine.status(&id).await.unwrap() {
            exit = Some(code);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(exit, Some(3));
    let logs = engine.logs(&id, 10).await.unwrap();
    let text = |stream: &str| -> Vec<String> {
        logs.iter()
            .filter(|e| e.stream == stream)
            .map(|e| e.text.clone())
            .collect()
    };
    assert_eq!(
        text("stdout"),
        ["out", "65534", "ro"],
        "user and read-only root apply"
    );
    assert_eq!(text("stderr"), ["err"]);
    let listed = engine.containers().await.unwrap();
    let entry = listed.iter().find(|c| c.id == id).unwrap();
    assert_eq!(entry.state, "exited");
    assert_eq!(entry.labels["com.opngw.e2e"], "true");
    engine.remove(&id).await.unwrap();
    assert!(
        engine
            .containers()
            .await
            .unwrap()
            .iter()
            .all(|c| c.id != id)
    );
    engine.remove(&id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn stops_a_running_container_and_removes_it() {
    let engine = engine();
    let image = public(&engine).await;
    // Ignores SIGTERM: removal kills it after the grace period; kill_remove does at once.
    let spec = container(&image, "trap '' TERM; while true; do sleep 1; done");
    let id = engine.create("opngw-e2e-stop", &spec).await.unwrap();
    engine.start(&id).await.unwrap();
    assert_eq!(engine.status(&id).await.unwrap(), (true, None));
    let started = std::time::Instant::now();
    engine.kill_remove(&id).await.unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "killed at once"
    );
    assert!(engine.status(&id).await.is_err(), "gone");
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn refuses_what_it_cannot_run_yet() {
    let engine = engine();
    let image = public(&engine).await;
    let mut spec = container(&image, "true");
    spec.host_config.as_mut().unwrap().network_mode = Some("shop-net".into());
    assert!(engine.create("opngw-e2e-net", &spec).await.is_err());
    assert!(
        engine
            .containers()
            .await
            .unwrap()
            .iter()
            .all(|c| c.id != "opngw-e2e-net")
    );
}

/// The snapshot of an unpacked image exists under its chain id.
async fn unpacked(engine: &Containerd, chain: &str) -> bool {
    use containerd_client::services::v1::snapshots::StatSnapshotRequest;
    use tonic::Request;
    let request = containerd_client::with_namespace!(
        StatSnapshotRequest {
            snapshotter: images::SNAPSHOTTER.into(),
            key: chain.to_owned(),
        },
        NAMESPACE
    );
    engine
        .client()
        .await
        .unwrap()
        .snapshots()
        .stat(request)
        .await
        .is_ok()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn reports_its_version() {
    let version = engine().version().await.unwrap();
    assert!(
        version.starts_with('v') || version.starts_with('2'),
        "{version}"
    );
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn pulls_and_resolves_a_public_image() {
    let engine = engine();
    let image = env("OPNGW_E2E_PUBLIC");
    // Pulled again if another test pulled it already: the pull is idempotent.
    engine.pull(&image, None).await.unwrap();
    assert!(engine.has_image(&image).await.unwrap());
    let client = engine.client().await.unwrap();
    let (config, chain) = images::resolve(&client, &image).await.unwrap();
    assert_eq!(config.cmd.as_deref(), Some(&["sh".to_owned()][..]));
    assert!(chain.starts_with("sha256:"), "{chain}");
    assert!(unpacked(&engine, &chain).await, "no snapshot {chain}");
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn pulls_from_a_registry_with_a_login() {
    let engine = engine();
    let image = env("OPNGW_E2E_PRIVATE");
    let refused = engine.pull(&image, None).await.unwrap_err();
    assert_ne!(refused, "");
    assert!(!engine.has_image(&image).await.unwrap());
    let login = env("OPNGW_E2E_LOGIN");
    let (username, password) = login.split_once(':').unwrap();
    let wrong = json!({ "username": username, "password": "wrong" });
    assert!(engine.pull(&image, Some(&wrong)).await.is_err());
    let auth = json!({ "username": username, "password": password });
    engine.pull(&image, Some(&auth)).await.unwrap();
    let client = engine.client().await.unwrap();
    let (config, chain) = images::resolve(&client, &image).await.unwrap();
    assert_eq!(config.cmd.as_deref(), Some(&["sh".to_owned()][..]));
    assert!(unpacked(&engine, &chain).await, "no snapshot {chain}");
}

/// A hardened container in an application network.
fn networked(image: &str, network: &str, script: &str, publish: Option<&str>) -> ContainerSpec {
    let mut config = json!({
        "Image": image,
        "Cmd": ["sh", "-c", script],
        "User": "65534:65534",
        "HostConfig": {
            "NetworkMode": network,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "ReadonlyRootfs": true,
            "PidsLimit": 64,
            "Init": true,
            "Tmpfs": { "/tmp": "size=1m" },
        },
    });
    if let Some(host_ip) = publish {
        config["ExposedPorts"] = json!({ "8080/tcp": {} });
        config["HostConfig"]["PortBindings"] =
            json!({ "8080/tcp": [{ "HostIp": host_ip, "HostPort": "" }] });
    }
    ContainerSpec::from_docker(&config).unwrap()
}

/// Runs a container to its end; its exit code and output.
async fn run(engine: &Containerd, id: &str, spec: &ContainerSpec) -> (i64, Vec<String>) {
    engine.create(id, spec).await.unwrap();
    engine.start(id).await.unwrap();
    for _ in 0..200 {
        if let (false, Some(code)) = engine.status(id).await.unwrap() {
            let logs = engine.logs(id, 50).await.unwrap();
            engine.remove(id).await.unwrap();
            return (code, logs.into_iter().map(|e| e.text).collect());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("{id} did not end");
}

fn address(attachments: &BTreeMap<String, (String, Vec<String>)>, network: &str) -> String {
    attachments[network].0.split('/').next().unwrap().to_owned()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn networks_connect_within_an_environment_and_isolate_the_rest() {
    let engine = engine();
    let image = public(&engine).await;
    let pool = SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap();
    engine.ensure_network("e2e-a", &pool).await.unwrap();
    engine.ensure_network("e2e-b", &pool).await.unwrap();
    let networks = engine.networks().await.unwrap();
    assert!(networks.contains(&"e2e-a".to_owned()) && networks.contains(&"e2e-b".to_owned()));

    // A server in network a that prints what one connection sends.
    let server = networked(&image, "e2e-a", "nc -l -p 8080", None);
    engine.create("opngw-e2e-server", &server).await.unwrap();
    engine.start("opngw-e2e-server").await.unwrap();
    let attached = engine.attachments("opngw-e2e-server").await.unwrap();
    let server_ip = address(&attached, "e2e-a");
    assert!(attached["e2e-a"].0.ends_with("/24"), "{attached:?}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Another environment's network: dropped by the host firewall.
    let other = networked(
        &image,
        "e2e-b",
        &format!("echo other | nc -w 3 {server_ip} 8080"),
        None,
    );
    let (code, _) = run(&engine, "opngw-e2e-other", &other).await;
    assert_ne!(code, 0, "network b reached network a");

    // The host itself (the bridge's gateway address): dropped as well.
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let gateway = engine
        .layout
        .networks
        .get("e2e-a")
        .unwrap()
        .unwrap()
        .gateway;
    let host = networked(
        &image,
        "e2e-a",
        &format!("echo host | nc -w 3 {gateway} {port}"),
        None,
    );
    let (code, _) = run(&engine, "opngw-e2e-host", &host).await;
    assert_ne!(code, 0, "a container reached the host");
    let reached =
        tokio::time::timeout(std::time::Duration::from_millis(200), listener.accept()).await;
    assert!(reached.is_err(), "the host got a connection from the pool");

    // The same network: through.
    let same = networked(
        &image,
        "e2e-a",
        &format!("echo same | nc -w 3 {server_ip} 8080"),
        None,
    );
    let (code, _) = run(&engine, "opngw-e2e-same", &same).await;
    assert_eq!(code, 0);
    let mut output = Vec::new();
    for _ in 0..50 {
        output = engine.logs("opngw-e2e-server", 10).await.unwrap();
        if !output.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let texts: Vec<&str> = output.iter().map(|e| e.text.as_str()).collect();
    assert_eq!(texts, ["same"]);

    engine.kill_remove("opngw-e2e-server").await.unwrap();
    assert!(
        engine
            .attachments("opngw-e2e-server")
            .await
            .unwrap()
            .is_empty()
    );
    engine.remove_network("e2e-a").await.unwrap();
    engine.remove_network("e2e-b").await.unwrap();
    assert!(
        engine
            .networks()
            .await
            .unwrap()
            .iter()
            .all(|n| !n.starts_with("e2e-"))
    );
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn publishes_a_port_on_the_runners_address() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let engine = engine();
    let image = public(&engine).await;
    let pool = SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap();
    engine.ensure_network("e2e-web", &pool).await.unwrap();
    let host_ip = env("OPNGW_E2E_HOST_IP");
    let web = networked(
        &image,
        "e2e-web",
        "mkdir -p /tmp/w && echo ok > /tmp/w/index.html && httpd -f -p 8080 -h /tmp/w",
        Some(&host_ip),
    );
    let id = engine.create("opngw-e2e-web", &web).await.unwrap();
    engine.start(&id).await.unwrap();
    let listed = engine.containers().await.unwrap();
    let port = listed
        .iter()
        .find(|c| c.id == id)
        .unwrap()
        .published
        .unwrap();
    let mut answer = String::new();
    for _ in 0..50 {
        if let Ok(mut stream) = tokio::net::TcpStream::connect((host_ip.as_str(), port)).await {
            stream
                .write_all(b"GET / HTTP/1.0\r\nHost: e2e\r\n\r\n")
                .await
                .unwrap();
            answer.clear();
            let _ = stream.read_to_string(&mut answer).await;
            if answer.contains("200") {
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        answer.starts_with("HTTP/1.") && answer.contains(" 200 ") && answer.ends_with("ok\n"),
        "{answer:?}"
    );
    let labeled = engine.labeled("com.opngw.none").await.unwrap();
    assert_eq!(labeled.len(), 0);
    engine.kill_remove(&id).await.unwrap();
    assert!(
        tokio::net::TcpStream::connect((host_ip.as_str(), port))
            .await
            .is_err(),
        "the port is closed again"
    );
    engine.remove_network("e2e-web").await.unwrap();
}
