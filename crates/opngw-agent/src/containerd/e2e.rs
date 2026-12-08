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
    .with_pool(SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap())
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
        "echo out; echo err >&2; id -u; touch /x 2>/dev/null || echo ro; printf tail >&2; printf last; exit 3",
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
    // The last lines end without a newline: the log driver keeps them when the shim ends it.
    let mut logs = Vec::new();
    for _ in 0..50 {
        logs = engine.logs(&id, 10).await.unwrap();
        if logs.len() >= 6 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let text = |stream: &str| -> Vec<String> {
        logs.iter()
            .filter(|e| e.stream == stream)
            .map(|e| e.text.clone())
            .collect()
    };
    assert_eq!(
        text("stdout"),
        ["out", "65534", "ro", "last"],
        "user and read-only root apply"
    );
    assert_eq!(text("stderr"), ["err", "tail"]);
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
    let left = engine.networks().await.unwrap();
    assert!(
        !left.iter().any(|n| n == "e2e-a" || n == "e2e-b"),
        "{left:?}"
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

/// Starts a container and waits until it runs.
async fn started(engine: &Containerd, id: &str, spec: &ContainerSpec) {
    engine.create(id, spec).await.unwrap();
    engine.start(id).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

/// The output of a container once it printed something.
/// The container's output once it has ended (all of it), or what it printed after 5 s.
async fn output(engine: &Containerd, id: &str) -> Vec<String> {
    for _ in 0..50 {
        if !engine.status(id).await.unwrap().0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    engine
        .logs(id, 20)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.text)
        .collect()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn the_resolver_joins_a_network_at_its_address_and_containers_use_it() {
    let engine = engine();
    let image = public(&engine).await;
    let pool = SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap();
    engine.ensure_network("e2e-dns-home", &pool).await.unwrap();
    engine.ensure_network("e2e-dns-env", &pool).await.unwrap();
    // The resolver lives in its own network and joins the environment's at .254 (ADR-0118).
    let resolver = networked(&image, "e2e-dns-home", "nc -l -p 53", None);
    started(&engine, "opngw-e2e-resolver", &resolver).await;
    let described = engine.network("e2e-dns-env").await.unwrap();
    let subnet = described["IPAM"]["Config"][0]["Subnet"]
        .as_str()
        .unwrap()
        .to_owned();
    let base = subnet
        .split('/')
        .next()
        .unwrap()
        .rsplit_once('.')
        .unwrap()
        .0
        .to_owned();
    let address: std::net::Ipv4Addr = format!("{base}.254").parse().unwrap();
    engine
        .connect_at("e2e-dns-env", "opngw-e2e-resolver", address)
        .await
        .unwrap();
    let attached = engine.attachments("opngw-e2e-resolver").await.unwrap();
    assert_eq!(attached["e2e-dns-env"].0, format!("{address}/24"));
    engine
        .connect_at("e2e-dns-env", "opngw-e2e-resolver", address)
        .await
        .unwrap();

    // An application container with that server, and an alias in its network.
    let mut app = networked(
        &image,
        "e2e-dns-env",
        &format!(
            "cat /etc/resolv.conf; grep -c \"$(hostname)\" /etc/hosts; echo query | nc -w 3 {address} 53"
        ),
        None,
    );
    app.host_config.as_mut().unwrap().dns = Some(vec![address.to_string()]);
    app.networking_config = Some(crate::engine::NetworkingSpec {
        endpoints_config: BTreeMap::from([(
            "e2e-dns-env".to_owned(),
            crate::engine::EndpointSpec {
                aliases: Some(vec!["web".into()]),
                ipam_config: None,
            },
        )]),
    });
    engine.create("opngw-e2e-app", &app).await.unwrap();
    assert_eq!(
        engine.attachments("opngw-e2e-app").await.unwrap()["e2e-dns-env"].1,
        ["web"]
    );
    engine.start("opngw-e2e-app").await.unwrap();
    let printed = output(&engine, "opngw-e2e-app").await;
    assert!(
        printed.contains(&format!("nameserver {address}")),
        "{printed:?}"
    );
    assert!(
        printed.contains(&"1".to_owned()),
        "its own name in /etc/hosts: {printed:?}"
    );
    assert_eq!(output(&engine, "opngw-e2e-resolver").await, ["query"]);

    engine
        .disconnect("e2e-dns-env", "opngw-e2e-resolver")
        .await
        .unwrap();
    assert!(
        !engine
            .attachments("opngw-e2e-resolver")
            .await
            .unwrap()
            .contains_key("e2e-dns-env")
    );
    engine
        .disconnect("e2e-dns-env", "opngw-e2e-resolver")
        .await
        .unwrap();
    engine.kill_remove("opngw-e2e-app").await.unwrap();
    engine.kill_remove("opngw-e2e-resolver").await.unwrap();
    engine.remove_network("e2e-dns-env").await.unwrap();
    engine.remove_network("e2e-dns-home").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn an_internal_network_reaches_the_host_only() {
    let engine = engine();
    let image = public(&engine).await;
    let gateway = engine
        .ensure_internal_network("e2e-internal", "com.opngw.e2e")
        .await
        .unwrap();
    assert_eq!(
        engine
            .ensure_internal_network("e2e-internal", "com.opngw.e2e")
            .await
            .unwrap(),
        gateway
    );
    assert_eq!(
        engine.network("e2e-internal").await.unwrap()["Internal"],
        true
    );
    // A service of the host on the gateway address (the browsers' egress proxy).
    let listener = match tokio::net::TcpListener::bind((gateway, 0)).await {
        Ok(listener) => listener,
        Err(error) => {
            let addresses = std::process::Command::new("ip")
                .args(["-4", "-o", "addr"])
                .output()
                .unwrap();
            panic!(
                "{gateway}: {error}\n{}",
                String::from_utf8_lossy(&addresses.stdout)
            );
        }
    };
    let port = listener.local_addr().unwrap().port();
    let accepted = tokio::spawn(async move { listener.accept().await.is_ok() });

    let peer = networked(&image, "e2e-internal", "nc -l -p 8080", None);
    started(&engine, "opngw-e2e-peer", &peer).await;
    let peer_ip = address(
        &engine.attachments("opngw-e2e-peer").await.unwrap(),
        "e2e-internal",
    );
    let probe = networked(
        &image,
        "e2e-internal",
        &format!(
            "echo host | nc -w 3 {gateway} {port} && echo host-ok; \
             echo peer | nc -w 3 {peer_ip} 8080 && echo peer-ok; \
             echo out | nc -w 3 1.1.1.1 443 && echo out-ok; true"
        ),
        None,
    );
    let (_, printed) = run(&engine, "opngw-e2e-probe", &probe).await;
    assert!(
        printed.contains(&"host-ok".to_owned()),
        "the host: {printed:?}"
    );
    assert!(
        !printed.contains(&"peer-ok".to_owned()),
        "another container: {printed:?}"
    );
    assert!(
        !printed.contains(&"out-ok".to_owned()),
        "the outside: {printed:?}"
    );
    assert!(accepted.await.unwrap());
    engine.kill_remove("opngw-e2e-peer").await.unwrap();
    engine.remove_network("e2e-internal").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn an_isolated_network_keeps_its_containers_apart() {
    let engine = engine();
    let image = public(&engine).await;
    engine
        .ensure_isolated_network("e2e-isolated")
        .await
        .unwrap();
    let peer = networked(&image, "e2e-isolated", "nc -l -p 8080", None);
    started(&engine, "opngw-e2e-ipeer", &peer).await;
    let peer_ip = address(
        &engine.attachments("opngw-e2e-ipeer").await.unwrap(),
        "e2e-isolated",
    );
    let probe = networked(
        &image,
        "e2e-isolated",
        &format!("echo x | nc -w 3 {peer_ip} 8080"),
        None,
    );
    let (code, _) = run(&engine, "opngw-e2e-iprobe", &probe).await;
    assert_ne!(
        code, 0,
        "containers of an isolated network reached each other"
    );
    engine.kill_remove("opngw-e2e-ipeer").await.unwrap();
    engine.remove_network("e2e-isolated").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn masquerading_adds_no_accept_rule_ahead_of_the_firewall() {
    let engine = engine();
    let image = public(&engine).await;
    let pool = SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap();
    engine.ensure_network("e2e-masq", &pool).await.unwrap();
    let web = networked(
        &image,
        "e2e-masq",
        "sleep 30",
        Some(&env("OPNGW_E2E_HOST_IP")),
    );
    started(&engine, "opngw-e2e-masq", &web).await;
    let network = engine.layout.networks.get("e2e-masq").unwrap().unwrap();
    let filter = std::process::Command::new("iptables-save")
        .args(["-t", "filter"])
        .output()
        .unwrap();
    let filter = String::from_utf8_lossy(&filter.stdout);
    let prefix = network.subnet.rsplit_once('.').unwrap().0.to_owned();
    let accepts: Vec<&str> = filter
        .lines()
        .filter(|l| l.contains("-j ACCEPT"))
        .filter(|l| l.contains(&prefix) || l.contains(&network.bridge) || l.contains("10.234."))
        .collect();
    assert_eq!(
        accepts,
        Vec::<&str>::new(),
        "filter rules that let the pool's traffic past opngw-firewall"
    );
    let forward: Vec<&str> = filter
        .lines()
        .filter(|l| l.starts_with("-A FORWARD"))
        .collect();
    assert!(
        forward
            .first()
            .is_some_and(|l| l.contains("-j OPNGW-TENANT")),
        "opngw-firewall's chain first in FORWARD: {forward:?}"
    );
    let nat = std::process::Command::new("iptables-save")
        .args(["-t", "nat"])
        .output()
        .unwrap();
    assert!(
        String::from_utf8_lossy(&nat.stdout).contains("MASQUERADE"),
        "masquerading is NAT only"
    );
    engine.kill_remove("opngw-e2e-masq").await.unwrap();
    engine.remove_network("e2e-masq").await.unwrap();
}

/// A container with a restart policy.
fn restarting(image: &str, script: &str, name: &str, max: Option<i64>) -> ContainerSpec {
    let mut spec = container(image, script);
    spec.host_config.as_mut().unwrap().restart_policy = Some(crate::engine::RestartPolicy {
        name: name.to_owned(),
        maximum_retry_count: max,
    });
    spec
}

/// Waits up to ten seconds until the container printed `runs` lines.
async fn runs(engine: &Containerd, id: &str, runs: usize) -> usize {
    let mut seen = 0;
    for _ in 0..100 {
        seen = engine.logs(id, 100).await.unwrap().len();
        if seen >= runs {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    seen
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn on_failure_restarts_up_to_its_count_and_not_after_success() {
    let engine = engine();
    let image = public(&engine).await;
    let failing = restarting(&image, "echo run; exit 3", "on-failure", Some(2));
    engine.create("opngw-e2e-fail", &failing).await.unwrap();
    engine.start("opngw-e2e-fail").await.unwrap();
    // The first run and two restarts (100 ms and 200 ms later), then no more.
    assert_eq!(runs(&engine, "opngw-e2e-fail", 3).await, 3);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert_eq!(engine.logs("opngw-e2e-fail", 100).await.unwrap().len(), 3);
    assert_eq!(
        engine.status("opngw-e2e-fail").await.unwrap(),
        (false, Some(3))
    );
    assert_eq!(
        supervisor::read(&engine, "opngw-e2e-fail").unwrap().count,
        2
    );
    engine.remove("opngw-e2e-fail").await.unwrap();

    let succeeding = restarting(&image, "echo run", "on-failure", None);
    engine.create("opngw-e2e-done", &succeeding).await.unwrap();
    engine.start("opngw-e2e-done").await.unwrap();
    assert_eq!(runs(&engine, "opngw-e2e-done", 1).await, 1);
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(engine.logs("opngw-e2e-done", 100).await.unwrap().len(), 1);
    assert_eq!(
        engine.status("opngw-e2e-done").await.unwrap(),
        (false, Some(0))
    );
    engine.remove("opngw-e2e-done").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn unless_stopped_restarts_until_the_container_is_removed() {
    let engine = engine();
    let image = public(&engine).await;
    let spec = restarting(&image, "echo run; sleep 0.2", "unless-stopped", None);
    engine.create("opngw-e2e-service", &spec).await.unwrap();
    engine.start("opngw-e2e-service").await.unwrap();
    assert!(runs(&engine, "opngw-e2e-service", 3).await >= 3);
    // A signal that ends the process is no manual stop: it starts again.
    let before = engine.logs("opngw-e2e-service", 100).await.unwrap().len();
    let _ = engine.signal("opngw-e2e-service", 9).await;
    assert!(runs(&engine, "opngw-e2e-service", before + 1).await > before);
    engine.remove("opngw-e2e-service").await.unwrap();
    // Removed in any phase (running or waiting out its delay), it never comes back.
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(
        engine
            .containers()
            .await
            .unwrap()
            .iter()
            .all(|c| c.id != "opngw-e2e-service")
    );
    assert!(supervisor::read(&engine, "opngw-e2e-service").is_none());
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_new_agent_starts_what_stopped_while_it_was_away() {
    let engine = engine();
    let image = public(&engine).await;
    let spec = restarting(&image, "echo run", "unless-stopped", None);
    engine.create("opngw-e2e-away", &spec).await.unwrap();
    // Started by an agent that went away before its process exited: the task, its record,
    // no supervisor.
    lifecycle::start(
        &engine.client().await.unwrap(),
        &engine.layout,
        "opngw-e2e-away",
    )
    .await
    .unwrap();
    let record = supervisor::read(&engine, "opngw-e2e-away").unwrap();
    supervisor::write(
        &engine,
        "opngw-e2e-away",
        &supervisor::Record {
            started: true,
            ..record
        },
    )
    .unwrap();
    assert_eq!(runs(&engine, "opngw-e2e-away", 1).await, 1);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!engine.status("opngw-e2e-away").await.unwrap().0);

    // A created container that was never started stays as it is.
    let idle = restarting(&image, "echo run", "unless-stopped", None);
    engine.create("opngw-e2e-idle", &idle).await.unwrap();

    let agent = self::engine();
    agent.supervise().await.unwrap();
    assert!(runs(&agent, "opngw-e2e-away", 2).await >= 2);
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(agent.logs("opngw-e2e-idle", 100).await.unwrap().len(), 0);
    agent.remove("opngw-e2e-away").await.unwrap();
    agent.remove("opngw-e2e-idle").await.unwrap();
}

/// A hardened container with volumes mounted (no tmpfs over their targets).
fn with_volumes(image: &str, script: &str, volumes: &[(&str, &str, bool)]) -> ContainerSpec {
    let mut spec = container(image, script);
    let host = spec.host_config.as_mut().unwrap();
    host.tmpfs = None;
    host.mounts = Some(
        volumes
            .iter()
            .map(|(name, target, read_only)| crate::engine::MountSpec {
                kind: "volume".into(),
                source: (*name).to_owned(),
                target: (*target).to_owned(),
                read_only: read_only.then_some(true),
                volume_options: None,
            })
            .collect(),
    );
    spec
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn volumes_take_the_images_content_owner_and_mode_and_keep_their_data() {
    let engine = engine();
    let image = public(&engine).await;
    for volume in ["e2e-scratch", "e2e-etc"] {
        let _ = engine.remove_volume(volume).await;
    }
    // Created at create; empty, they get the image's /tmp (1777: the user 65534 writes) and /etc.
    let writer = with_volumes(
        &image,
        "echo kept > /tmp/file && head -n 1 /etc/passwd",
        &[("e2e-scratch", "/tmp", false), ("e2e-etc", "/etc", true)],
    );
    let (code, output) = run(&engine, "opngw-e2e-writer", &writer).await;
    assert_eq!(
        (code, output),
        (0, vec!["root:x:0:0:root:/root:/bin/sh".to_owned()])
    );
    let volumes = engine.volumes().await.unwrap();
    assert!(
        volumes.contains("e2e-scratch") && volumes.contains("e2e-etc"),
        "{volumes:?}"
    );

    // A second container sees the data; nothing is copied into a volume that has content.
    let reader = with_volumes(
        &image,
        "cat /tmp/file; ls -ld /tmp | cut -c1-10",
        &[("e2e-scratch", "/tmp", false)],
    );
    engine.create("opngw-e2e-reader", &reader).await.unwrap();
    // In use, also by a container that is not running: not removed.
    assert!(engine.remove_volume("e2e-scratch").await.is_err());
    engine.start("opngw-e2e-reader").await.unwrap();
    let mut output = Vec::new();
    for _ in 0..50 {
        output = engine
            .logs("opngw-e2e-reader", 10)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.text)
            .collect();
        if output.len() >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(output, ["kept", "drwxrwxrwt"]);
    engine.remove("opngw-e2e-reader").await.unwrap();

    for volume in ["e2e-scratch", "e2e-etc"] {
        engine.remove_volume(volume).await.unwrap();
        engine.remove_volume(volume).await.unwrap();
    }
    let volumes = engine.volumes().await.unwrap();
    assert!(!volumes.contains("e2e-scratch") && !volumes.contains("e2e-etc"));
    assert!(engine.ensure_volume("../escape").await.is_err());
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_full_data_directory_becomes_a_runner_error() {
    let engine = engine();
    let dirs = engine.data_dirs();
    assert_eq!(
        dirs,
        [
            Path::new("/var/lib/opngw-e2e"),
            Path::new("/var/lib/containerd")
        ]
    );
    assert!(Path::new("/var/lib/containerd").is_dir());
    // A small file system, nearly full.
    let full = Path::new("/var/lib/opngw-e2e-full");
    std::fs::create_dir_all(full).unwrap();
    network::command(
        "mount",
        &[
            "-t",
            "tmpfs",
            "-o",
            "size=16m",
            "tmpfs",
            "/var/lib/opngw-e2e-full",
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        crate::disk::warnings(&[full.to_owned()]),
        Vec::<String>::new()
    );
    std::fs::write(full.join("fill"), vec![0u8; 15 << 20]).unwrap();
    let warnings = crate::disk::warnings(&[full.to_owned(), full.join("fill")]);
    network::command("umount", &["/var/lib/opngw-e2e-full"])
        .await
        .unwrap();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with("low disk space: /var/lib/opngw-e2e-full has "),
        "{warnings:?}"
    );
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn the_disk_report_measures_file_systems_and_volumes() {
    let engine = engine();
    let image = public(&engine).await;
    let _ = engine.remove_volume("e2e-measured").await;
    let mut writer = with_volumes(
        &image,
        "dd if=/dev/zero of=/data/blob bs=1M count=2 2>/dev/null",
        &[("e2e-measured", "/data", false)],
    );
    writer.user = Some("0:0".into());
    let (code, _) = run(&engine, "opngw-e2e-measure", &writer).await;
    assert_eq!(code, 0);
    let shared: crate::engine::Engine = std::sync::Arc::new(self::engine());
    let report = crate::disk::measure(&engine.data_dirs(), &shared).await;
    assert!(report.measured_at > 0);
    assert!(!report.file_systems.is_empty(), "{report:?}");
    assert!(
        report
            .file_systems
            .iter()
            .all(|f| f.available_bytes <= f.total_bytes && f.total_bytes > 0)
    );
    let used = report
        .volumes
        .iter()
        .find(|v| v.name == "e2e-measured")
        .map(|v| v.used_bytes);
    assert!(
        used.is_some_and(|u| (2 << 20..3 << 20).contains(&u)),
        "{report:?}"
    );
    engine.remove_volume("e2e-measured").await.unwrap();
}

/// A tar archive of `files` (name, content), as the runner builds them.
fn archive(files: &[(&str, &str)]) -> std::path::PathBuf {
    let mut writer = crate::tar::Writer::new(Vec::new());
    for (name, content) in files {
        writer.bytes(name, content.as_bytes()).unwrap();
    }
    let path =
        std::env::temp_dir().join(format!("opngw-e2e-{}.tar", uuid::Uuid::new_v4().simple()));
    std::fs::write(&path, writer.finish().unwrap()).unwrap();
    path
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn exec_runs_as_a_user_of_the_container_with_its_output_and_errors() {
    let engine = engine();
    let image = public(&engine).await;
    let spec = container(&image, "sleep 300");
    started(&engine, "opngw-e2e-exec", &spec).await;
    let id = "opngw-e2e-exec";
    assert_eq!(
        engine.exec_output(id, "root", &["id", "-u"]).await.unwrap(),
        b"0\n"
    );
    assert_eq!(
        engine
            .exec_output(id, "nobody", &["id", "-u"])
            .await
            .unwrap(),
        b"65534\n"
    );
    assert_eq!(
        engine
            .exec_output(id, "1000:1000", &["id", "-g"])
            .await
            .unwrap(),
        b"1000\n"
    );
    // The container's environment and its hardening carry over.
    let status = engine
        .exec_output(id, "root", &["grep", "NoNewPrivs", "/proc/self/status"])
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&status).contains('1'), "{status:?}");
    let failed = engine
        .exec_output(id, "root", &["sh", "-c", "echo broken >&2; exit 3"])
        .await
        .unwrap_err();
    assert_eq!(failed, "sh exited with 3: broken");
    assert!(engine.exec_output(id, "mysql", &["true"]).await.is_err());
    // Large output streams through.
    let big = engine
        .exec_output(id, "root", &["sh", "-c", "head -c 3000000 /dev/zero"])
        .await
        .unwrap();
    assert_eq!(big.len(), 3_000_000);
    engine.kill_remove(id).await.unwrap();
    assert!(engine.exec_output(id, "root", &["true"]).await.is_err());

    // A user by name, from the image's /etc/passwd, as Docker resolves it at create.
    let mut named = container(&image, "id -u; id -g");
    named.user = Some("nobody".into());
    let (code, out) = run(&engine, "opngw-e2e-named", &named).await;
    assert_eq!(
        (code, out),
        (0, vec!["65534".to_owned(), "65534".to_owned()])
    );
    named.user = Some("mysql".into());
    assert!(engine.create("opngw-e2e-named", &named).await.is_err());
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn dockers_seccomp_profile_filters_the_task_and_its_execs() {
    // Without a filter, `unshare -U` succeeds in such a container (Docker with
    // seccomp=unconfined); Docker's default profile refuses it without CAP_SYS_ADMIN.
    let engine = engine();
    let image = public(&engine).await;
    let script = "grep -E '^Seccomp(_filters)?:' /proc/self/status | tr -d '\\t'; \
                  unshare -U true 2>&1 || echo refused; exec sleep 300";
    let spec = container(&image, script);
    let id = "opngw-e2e-seccomp";
    started(&engine, id, &spec).await;
    let lines = output(&engine, id).await;
    assert!(lines.iter().any(|l| l == "Seccomp:2"), "{lines:?}");
    assert!(lines.iter().any(|l| l == "Seccomp_filters:1"), "{lines:?}");
    assert!(
        lines
            .iter()
            .any(|l| l.contains("unshare(0x10000000): Operation not permitted")),
        "{lines:?}"
    );
    assert!(lines.iter().any(|l| l == "refused"), "{lines:?}");
    // A process started into the container is filtered the same way.
    let status = engine
        .exec_output(id, "root", &["grep", "^Seccomp:", "/proc/self/status"])
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&status).ends_with("2\n"),
        "{status:?}"
    );
    assert!(
        engine
            .exec_output(id, "root", &["unshare", "-U", "true"])
            .await
            .is_err()
    );
    engine.kill_remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn archives_go_into_a_created_container_before_it_starts() {
    let engine = engine();
    let image = public(&engine).await;
    // Into a created container, before it starts (the runner's identities and restores).
    let mut reader = container(
        &image,
        "cat /etc/opngw/identity.pem /etc/opngw/deep/a/b && echo",
    );
    reader.host_config.as_mut().unwrap().tmpfs = None;
    engine.create("opngw-e2e-put", &reader).await.unwrap();
    let tar = archive(&[("opngw/identity.pem", "pem"), ("opngw/deep/a/b", "deep")]);
    engine
        .put_archive("opngw-e2e-put", "/etc", &tar)
        .await
        .unwrap();
    engine.start("opngw-e2e-put").await.unwrap();
    let mut status = (true, None);
    for _ in 0..100 {
        status = engine.status("opngw-e2e-put").await.unwrap();
        if !status.0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    // The log driver may write the last line just after the process ended.
    let logs = output(&engine, "opngw-e2e-put").await;
    assert_eq!(
        (status, logs),
        ((false, Some(0)), vec!["pemdeep".to_owned()])
    );
    engine.remove("opngw-e2e-put").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn archives_go_into_a_running_containers_volume_and_out_again() {
    let engine = engine();
    let image = public(&engine).await;
    let _ = engine.remove_volume("e2e-archive").await;
    let mut running = with_volumes(
        &image,
        "ln -s /etc /data/escape; ln -s /tmp /data/out; sleep 300",
        &[("e2e-archive", "/data", false)],
    );
    running.user = Some("0:0".into());
    running.host_config.as_mut().unwrap().tmpfs = Some(std::collections::BTreeMap::from([(
        "/tmp".to_owned(),
        "size=1m".to_owned(),
    )]));
    started(&engine, "opngw-e2e-files", &running).await;
    let tar = archive(&[("jobs/run.sh", "echo job"), ("jobs/input.sql", "select 1")]);
    engine
        .put_archive("opngw-e2e-files", "/data", &tar)
        .await
        .unwrap();
    assert_eq!(
        engine
            .exec_output("opngw-e2e-files", "root", &["cat", "/data/jobs/run.sh"])
            .await
            .unwrap(),
        b"echo job"
    );
    // A link of the container leads into the container, never to the host: its /etc is the
    // container's read-only root, its /tmp the container's tmpfs.
    let tar = archive(&[("opngw-escape", "inside")]);
    let refused = engine
        .put_archive("opngw-e2e-files", "/data/escape", &tar)
        .await
        .unwrap_err();
    assert!(refused.contains("Read-only file system"), "{refused}");
    assert!(!Path::new("/etc/opngw-escape").exists());
    let _ = std::fs::remove_file("/tmp/opngw-escape");
    engine
        .put_archive("opngw-e2e-files", "/data/out", &tar)
        .await
        .unwrap();
    assert!(!Path::new("/tmp/opngw-escape").exists());
    assert_eq!(
        engine
            .exec_output("opngw-e2e-files", "root", &["cat", "/tmp/opngw-escape"])
            .await
            .unwrap(),
        b"inside"
    );
    let out = std::env::temp_dir().join("opngw-e2e-out.tar");
    engine
        .get_archive_to("opngw-e2e-files", "/data/jobs", &out, 1 << 20)
        .await
        .unwrap();
    let files = crate::tar::files(&std::fs::read(&out).unwrap(), 10, 1 << 20).unwrap();
    assert_eq!(
        files,
        [
            ("input.sql".to_owned(), b"select 1".to_vec()),
            ("run.sh".to_owned(), b"echo job".to_vec()),
        ]
    );
    let small = engine
        .get_archive_to("opngw-e2e-files", "/data/jobs", &out, 1024)
        .await
        .unwrap_err();
    assert!(small.starts_with("too_large:"), "{small}");
    engine.remove("opngw-e2e-files").await.unwrap();
    engine.remove_volume("e2e-archive").await.unwrap();

    // Out of a created container whose image has no command (the runner's bundles).
    let bundle = container(&image, "true");
    engine.create("opngw-e2e-bundle", &bundle).await.unwrap();
    engine
        .get_archive_to("opngw-e2e-bundle", "/etc/passwd", &out, 1 << 20)
        .await
        .unwrap();
    let mut names = Vec::new();
    crate::tar::read_whole(
        std::fs::File::open(&out).unwrap(),
        10,
        1 << 20,
        |name, _, _| {
            names.push(name.to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(names, ["passwd"]);
    engine.remove("opngw-e2e-bundle").await.unwrap();
    let _ = std::fs::remove_file(&out);
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn inspect_reports_state_addresses_and_memory_kills() {
    let engine = engine();
    let image = public(&engine).await;
    let pool = SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap();
    engine.ensure_network("e2e-inspect", &pool).await.unwrap();
    let served = networked(&image, "e2e-inspect", "sleep 300", None);
    started(&engine, "opngw-e2e-inspect", &served).await;
    let info = engine.inspect("opngw-e2e-inspect").await.unwrap();
    assert_eq!(info["State"]["Running"], true);
    assert_eq!(info["Config"]["Image"], image.as_str());
    let address = info["NetworkSettings"]["Networks"]["e2e-inspect"]["IPAddress"]
        .as_str()
        .unwrap();
    assert!(address.starts_with("10.234."), "{info}");
    engine.remove("opngw-e2e-inspect").await.unwrap();
    engine.remove_network("e2e-inspect").await.unwrap();

    let mut hungry = container(&image, "head -c 209715200 /dev/zero | tail");
    hungry.host_config.as_mut().unwrap().memory = Some(16 << 20);
    engine.create("opngw-e2e-oom", &hungry).await.unwrap();
    engine.start("opngw-e2e-oom").await.unwrap();
    let mut info = Value::Null;
    for _ in 0..100 {
        info = engine.inspect("opngw-e2e-oom").await.unwrap();
        if info["State"]["Running"] == false && info["State"]["Status"] == "exited" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(info["State"]["OOMKilled"], true, "{info}");
    assert_eq!(info["HostConfig"]["Memory"], 16 << 20);
    // The ended task is reaped as Docker does (by the next look at it, when inspect saw it end
    // first); its end is recorded until the next start, its memory kill included.
    assert_eq!(
        engine.status("opngw-e2e-oom").await.unwrap().1,
        info["State"]["ExitCode"].as_i64()
    );
    let exits = engine.layout.root.join("exits").join("opngw-e2e-oom.json");
    assert!(exits.exists());
    assert_eq!(
        engine.inspect("opngw-e2e-oom").await.unwrap()["State"]["OOMKilled"],
        true
    );
    engine.remove("opngw-e2e-oom").await.unwrap();
    assert!(!exits.exists(), "removed with the container");
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn an_ended_container_starts_again_with_a_new_task() {
    let engine = engine();
    let image = public(&engine).await;
    // `docker start` of an exited container: a new task on the same container.
    let spec = container(&image, "echo run; exit 4");
    let (code, out) = (
        {
            engine.create("opngw-e2e-again", &spec).await.unwrap();
            engine.start("opngw-e2e-again").await.unwrap();
            let mut code = None;
            for _ in 0..100 {
                if let (false, Some(c)) = engine.status("opngw-e2e-again").await.unwrap() {
                    code = Some(c);
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            code
        },
        output(&engine, "opngw-e2e-again").await,
    );
    assert_eq!((code, out), (Some(4), vec!["run".to_owned()]));
    let exits = engine
        .layout
        .root
        .join("exits")
        .join("opngw-e2e-again.json");
    assert!(exits.exists());
    engine.start("opngw-e2e-again").await.unwrap();
    assert!(!exits.exists(), "a new run forgets the last end");
    assert_eq!(output(&engine, "opngw-e2e-again").await, ["run", "run"]);
    assert_eq!(
        engine.status("opngw-e2e-again").await.unwrap(),
        (false, Some(4))
    );
    engine.remove("opngw-e2e-again").await.unwrap();

    // A restart policy keeps restarting while every status call reaps the ended task.
    let failing = restarting(&image, "echo run; exit 3", "on-failure", Some(3));
    engine.create("opngw-e2e-reaped", &failing).await.unwrap();
    engine.start("opngw-e2e-reaped").await.unwrap();
    for _ in 0..100 {
        let _ = engine.status("opngw-e2e-reaped").await.unwrap();
        if supervisor::read(&engine, "opngw-e2e-reaped").is_some_and(|r| r.count == 3)
            && !engine.status("opngw-e2e-reaped").await.unwrap().0
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    let info = engine.inspect("opngw-e2e-reaped").await.unwrap();
    assert_eq!(info["RestartCount"], 3, "{info}");
    assert_eq!(info["State"]["ExitCode"], 3, "{info}");
    assert_eq!(info["State"]["Status"], "exited", "{info}");
    assert_eq!(engine.logs("opngw-e2e-reaped", 100).await.unwrap().len(), 4);
    engine.remove("opngw-e2e-reaped").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn the_gvisor_probe_passes_under_runsc_and_not_under_runc() {
    let shared: crate::engine::Engine = std::sync::Arc::new(engine());
    assert!(
        shared
            .runtimes()
            .await
            .unwrap()
            .contains(&"runsc".to_owned()),
        "opngw-runsc and runc's shim are installed"
    );
    // The runner's probe: the agent itself under gVisor, on a root of its own, nothing pulled.
    crate::sandbox::probe(&shared).await.unwrap();
    // The same container under runc sees the host's kernel.
    let engine = engine();
    let id = engine
        .create_sandbox_probe("opngw-e2e-probe-runc", "runc")
        .await
        .unwrap();
    engine.start(&id).await.unwrap();
    let out = output(&engine, &id).await;
    assert!(!engine.status(&id).await.unwrap().0);
    assert_ne!(engine.status(&id).await.unwrap().1, Some(0), "{out:?}");
    assert!(!out.iter().any(|l| l.contains("gvisor")), "{out:?}");
    engine.kill_remove(&id).await.unwrap();
    let client = engine.client().await.unwrap();
    assert!(!lifecycle::container_exists(&client, &id).await.unwrap());

    // The host's /usr is there read-only, without setuid binaries or devices; the root too.
    let id = probe::create_running(
        &client,
        &engine.layout,
        "opngw-e2e-probe-mounts",
        "runc",
        &["/usr/bin/cat", "/proc/self/mountinfo"],
    )
    .await
    .unwrap();
    engine.start(&id).await.unwrap();
    let _ = output(&engine, &id).await;
    let mounts: Vec<String> = engine
        .logs(&id, 1000)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.text)
        .collect();
    engine.kill_remove(&id).await.unwrap();
    let options = |target: &str| -> String {
        mounts
            .iter()
            .find(|l| l.split(' ').nth(4) == Some(target))
            .map_or_else(
                || panic!("{target} not mounted: {mounts:?}"),
                |l| l.split(' ').nth(5).unwrap_or_default().to_owned(),
            )
    };
    for target in ["/usr", "/opngw-agent"] {
        let options = options(target);
        for flag in ["ro", "nosuid", "nodev"] {
            assert!(options.split(',').any(|o| o == flag), "{target}: {options}");
        }
    }
    assert!(options("/").split(',').any(|o| o == "ro"), "{mounts:?}");
}

/// `spec` under gVisor.
fn gvisor(mut spec: ContainerSpec) -> ContainerSpec {
    spec.host_config.as_mut().unwrap().runtime = Some("runsc".into());
    spec
}

/// The processes in a container's cgroup, with their command lines.
fn cgroup_processes(id: &str) -> Vec<String> {
    std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/cgroup.procs"))
        .unwrap_or_default()
        .lines()
        .filter_map(|pid| std::fs::read(format!("/proc/{pid}/cmdline")).ok())
        .map(|line| String::from_utf8_lossy(&line).replace('\0', " "))
        .collect()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_gvisor_task_keeps_its_output_across_an_agent_restart() {
    let engine = engine();
    let image = public(&engine).await;
    let spec = gvisor(container(
        &image,
        "for i in $(seq 1 30); do echo $i; sleep 0.05; done; printf end",
    ));
    engine.create("opngw-e2e-gvisor-logs", &spec).await.unwrap();
    engine.start("opngw-e2e-gvisor-logs").await.unwrap();
    // The agent starts again while the task writes: the shim's log driver is no child of it.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    drop(engine);
    let engine = self::engine();
    engine.supervise().await.unwrap();
    let mut expected: Vec<String> = (1..=30).map(|i| i.to_string()).collect();
    expected.push("end".into());
    let mut lines = Vec::new();
    for _ in 0..100 {
        if !engine.status("opngw-e2e-gvisor-logs").await.unwrap().0 {
            lines = engine
                .logs("opngw-e2e-gvisor-logs", 100)
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.text)
                .collect();
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(lines, expected);
    engine.remove("opngw-e2e-gvisor-logs").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_gvisor_container_runs_in_its_cgroup_with_stage_as_flags() {
    let engine = engine();
    let image = public(&engine).await;
    let mut spec = gvisor(container(&image, "sleep 300"));
    spec.host_config.as_mut().unwrap().nano_cpus = Some(500_000_000);
    let id = "opngw-e2e-gvisor-limits";
    started(&engine, id, &spec).await;
    let cgroup = format!("/sys/fs/cgroup/opngw/{id}");
    assert_eq!(
        std::fs::read_to_string(format!("{cgroup}/memory.max"))
            .unwrap()
            .trim(),
        (64 << 20).to_string()
    );
    assert_eq!(
        std::fs::read_to_string(format!("{cgroup}/cpu.max"))
            .unwrap()
            .trim(),
        "50000 100000"
    );
    // The limits bind the sandbox: gVisor's kernel and its processes run in that cgroup.
    let processes = cgroup_processes(id);
    let sandbox = processes
        .iter()
        .find(|p| p.starts_with("runsc-sandbox "))
        .unwrap_or_else(|| panic!("no sandbox in {cgroup}: {processes:?}"));
    for flag in [
        "--platform=systrap",
        "--network=sandbox",
        "--overlay2=root:self",
    ] {
        assert!(sandbox.contains(flag), "{flag} in {sandbox}");
    }
    let kernel = engine
        .exec_output(id, "root", &["cat", "/proc/version"])
        .await
        .unwrap();
    let kernel = String::from_utf8_lossy(&kernel).to_ascii_lowercase();
    assert!(kernel.contains("gvisor"), "{kernel}");
    engine.remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn exec_archives_and_inspect_work_under_gvisor() {
    let engine = engine();
    let image = public(&engine).await;
    let _ = engine.remove_volume("e2e-gvisor-files").await;
    let mut spec = gvisor(with_volumes(
        &image,
        "sleep 300",
        &[("e2e-gvisor-files", "/data", false)],
    ));
    spec.user = Some("0:0".into());
    let id = "opngw-e2e-gvisor-files";
    started(&engine, id, &spec).await;
    assert_eq!(
        engine
            .exec_output(id, "nobody", &["id", "-u"])
            .await
            .unwrap(),
        b"65534\n"
    );
    // Into the running sandbox's volume (its source, which gVisor's gofer shares) and out again.
    let tar = archive(&[("jobs/run.sh", "echo job")]);
    engine.put_archive(id, "/data", &tar).await.unwrap();
    assert_eq!(
        engine
            .exec_output(id, "root", &["cat", "/data/jobs/run.sh"])
            .await
            .unwrap(),
        b"echo job"
    );
    engine
        .exec_output(id, "root", &["sh", "-c", "echo made > /data/jobs/out"])
        .await
        .unwrap();
    let out = std::env::temp_dir().join("opngw-e2e-gvisor.tar");
    engine
        .get_archive_to(id, "/data/jobs", &out, 1 << 20)
        .await
        .unwrap();
    let files = crate::tar::files(&std::fs::read(&out).unwrap(), 10, 1 << 20).unwrap();
    assert_eq!(
        files,
        [
            ("out".to_owned(), b"made\n".to_vec()),
            ("run.sh".to_owned(), b"echo job".to_vec()),
        ]
    );
    let _ = std::fs::remove_file(&out);
    // Into the root of the running sandbox (the runner renews component identities so).
    let tar = archive(&[("opngw-identity/tls.crt", "renewed")]);
    engine.put_archive(id, "/etc", &tar).await.unwrap();
    assert_eq!(
        engine
            .exec_output(id, "root", &["cat", "/etc/opngw-identity/tls.crt"])
            .await
            .unwrap(),
        b"renewed"
    );
    // Renewed again: the sandbox reads the new content, not what it read before.
    let tar = archive(&[("opngw-identity/tls.crt", "renewed again")]);
    engine.put_archive(id, "/etc", &tar).await.unwrap();
    assert_eq!(
        engine
            .exec_output(id, "root", &["cat", "/etc/opngw-identity/tls.crt"])
            .await
            .unwrap(),
        b"renewed again"
    );
    let info = engine.inspect(id).await.unwrap();
    assert_eq!(info["State"]["Running"], true, "{info}");
    assert_eq!(info["HostConfig"]["Runtime"], "runsc", "{info}");
    engine.remove(id).await.unwrap();
    engine.remove_volume("e2e-gvisor-files").await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_gvisor_container_over_its_memory_is_reported_as_killed_for_it() {
    let engine = engine();
    let image = public(&engine).await;
    let mut hungry = gvisor(container(&image, "head -c 209715200 /dev/zero | tail"));
    // Without swap, as the runner builds its containers (MemorySwap = Memory): with swap the
    // sandbox pages out at its limit instead of being killed.
    hungry.host_config.as_mut().unwrap().memory_swap = Some(64 << 20);
    let id = "opngw-e2e-gvisor-oom";
    engine.create(id, &hungry).await.unwrap();
    engine.start(id).await.unwrap();
    let mut info = Value::Null;
    for _ in 0..600 {
        info = engine.inspect(id).await.unwrap();
        if info["State"]["Running"] == false && info["State"]["Status"] == "exited" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let cgroup = |f: &str| std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/{f}"));
    assert_eq!(
        info["State"]["OOMKilled"],
        true,
        "{info} {:?} {:?} {:?} {:?} {:?}",
        cgroup("memory.events"),
        cgroup("memory.current"),
        cgroup("memory.swap.current"),
        cgroup("memory.swap.max"),
        engine.logs(id, 5).await
    );
    assert_ne!(info["State"]["ExitCode"], 0, "{info}");
    engine.remove(id).await.unwrap();
}

/// A hardened container limited to `pids` processes under gVisor, as the runner builds it
/// (`sandbox::apply` raises the cgroup's limit by gVisor's share).
fn gvisor_limited(image: &str, script: &str, pids: i64) -> (ContainerSpec, i64) {
    gvisor_limited_as(image, script, pids, "65534:65534")
}

/// [`gvisor_limited`] as `user`; as root with an application's capabilities (Docker's default
/// set less the runner's drops, as `reconcile` builds them).
fn gvisor_limited_as(image: &str, script: &str, pids: i64, user: &str) -> (ContainerSpec, i64) {
    let mut config = json!({
        "Image": image,
        "Cmd": ["sh", "-c", script],
        "User": user,
        "Labels": { "com.opngw.e2e": "true" },
        "HostConfig": {
            "NetworkMode": "none",
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "ReadonlyRootfs": true,
            "PidsLimit": pids,
            "Memory": 256 << 20,
            "MemorySwap": 256 << 20,
            "Init": true,
        },
    });
    if user.starts_with("0:") {
        config["HostConfig"]["CapDrop"] =
            json!(["NET_RAW", "MKNOD", "AUDIT_WRITE", "SETFCAP", "SYS_CHROOT"]);
    }
    let verified = crate::sandbox::Status {
        verified: true,
        ..crate::sandbox::Status::default()
    };
    crate::sandbox::apply(&mut config, Some(crate::sandbox::RUNSC), &verified).unwrap();
    let host = config["HostConfig"]["PidsLimit"].as_i64().unwrap();
    (ContainerSpec::from_docker(&config).unwrap(), host)
}

/// Waits until the container's output has a line starting with `prefix`.
async fn line(engine: &Containerd, id: &str, prefix: &str) -> Option<String> {
    for _ in 0..300 {
        let lines = engine.logs(id, 1000).await.unwrap();
        if let Some(found) = lines.iter().find(|l| l.text.starts_with(prefix)) {
            return Some(found.text.clone());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    None
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_gvisor_workload_runs_its_processes_up_to_its_limit_and_not_far_beyond() {
    let engine = engine();
    let image = public(&engine).await;
    // Counts the `sleep`s that started (each a process of its own) with shell builtins only:
    // at the limit nothing else forks.
    let script = |n: u32| {
        format!(
            "read -r max < /sys/fs/cgroup/pids/pids.max; echo \"inside: $max $(ulimit -u)\"; \
             sh -c 'ok=0; i=0; while [ $i -lt {n} ]; do i=$((i+1)); last=$!; \
             sleep 300 2>/dev/null & [ \"$!\" != \"$last\" ] && ok=$((ok+1)) && \
             echo \"running: $ok\"; done; echo \"started: $ok\"; wait'; echo ended; exec sleep 300"
        )
    };
    // At its own limit: tini, two shells and 60 `sleep`s start, all of them.
    let (at_limit, host) = gvisor_limited(&image, &script(60), 64);
    let id = "opngw-e2e-gvisor-pids";
    started(&engine, id, &at_limit).await;
    let inside = line(&engine, id, "inside: ").await;
    let count = line(&engine, id, "started: ")
        .await
        .expect("the workload ran");
    let alive = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.events"))
        .unwrap_or_default();
    assert_eq!(
        std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.max"))
            .unwrap()
            .trim(),
        host.to_string()
    );
    assert_eq!(count, "started: 60", "inside the sandbox: {inside:?}");
    // No fork failed against the host's limit.
    assert!(alive.trim().ends_with(" 0") || alive.is_empty(), "{alive}");
    println!("gVisor pids: limit 64, host pids.max {host}, inside {inside:?}, {count}");
    engine.remove(id).await.unwrap();

    // Three times its limit: refused inside the sandbox at the limit (the inner shell ends at its
    // failed fork, as under runc; the outer one runs on); the cgroup's limit, which would end
    // the whole sandbox, is not reached.
    let (beyond, _) = gvisor_limited(&image, &script(192), 64);
    let id = "opngw-e2e-gvisor-pids-beyond";
    started(&engine, id, &beyond).await;
    line(&engine, id, "ended")
        .await
        .expect("the inner shell ended");
    let ran = engine
        .logs(id, 1000)
        .await
        .unwrap()
        .iter()
        .filter_map(|l| l.text.strip_prefix("running: ")?.trim().parse::<u32>().ok())
        .max()
        .unwrap_or_default();
    let events = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.events"))
        .unwrap_or_default();
    assert!((56..64).contains(&ran), "{ran} of 192 started");
    assert_eq!(events.trim(), "max 0");
    assert!(engine.status(id).await.unwrap().0, "the sandbox runs on");
    let count = format!("{ran} started");
    println!(
        "gVisor pids: 192 asked of 64, {count}, host {}",
        events.trim()
    );
    engine.remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_fork_bomb_under_gvisor_ends_at_the_limit() {
    let engine = engine();
    let image = public(&engine).await;
    let (bomb, host) = gvisor_limited(&image, "b() { b | b & }; b; sleep 300", 64);
    let id = "opngw-e2e-gvisor-bomb";
    started(&engine, id, &bomb).await;
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    let peak: i64 = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.peak"))
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let events = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/pids.events"))
        .unwrap_or_default();
    let cpus = std::thread::available_parallelism().unwrap().get();
    assert_eq!(host, crate::sandbox::gvisor_pids_limit(64, cpus));
    // It ends inside the sandbox at the workload's limit: the host's tasks stay below twice the
    // limit and gVisor's share, the cgroup refused nothing, the sandbox runs on.
    assert!(peak <= host, "peak {peak} > {host}");
    assert_eq!(events.trim(), "max 0", "pids.peak {peak}");
    assert!(engine.status(id).await.unwrap().0, "the sandbox runs on");
    println!(
        "gVisor fork bomb: pids.peak {peak} of {host}; {}",
        events.trim()
    );
    // The engine stays in control of it.
    engine.remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_fork_bomb_as_root_under_gvisor_ends_inside_too() {
    // Linux exempts uid 0 from RLIMIT_NPROC; gVisor's kernel does not, without CAP_SYS_RESOURCE
    // and CAP_SYS_ADMIN (which no container of the runner gets: engine::assert_parity).
    let engine = engine();
    let image = public(&engine).await;
    let (bomb, host) = gvisor_limited_as(&image, "b() { b | b & }; b; sleep 300", 64, "0:0");
    let id = "opngw-e2e-gvisor-root-bomb";
    started(&engine, id, &bomb).await;
    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    let read = |f: &str| {
        std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{id}/{f}")).unwrap_or_default()
    };
    let peak: i64 = read("pids.peak").trim().parse().unwrap();
    assert!(peak <= host, "peak {peak} > {host}");
    assert_eq!(read("pids.events").trim(), "max 0", "pids.peak {peak}");
    assert!(engine.status(id).await.unwrap().0, "the sandbox runs on");
    println!("gVisor root fork bomb: pids.peak {peak} of {host}");
    engine.remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn a_sandbox_ended_by_its_pids_limit_restarts_with_back_off_and_says_why() {
    // Without the limit inside (as for a workload that forks as several users), a fork bomb
    // reaches the cgroup's limit, which ends the whole sandbox: only it, restarted by its
    // policy with Docker's back-off, the reason recorded.
    let engine = engine();
    let image = public(&engine).await;
    let (mut bomb, _) = gvisor_limited(&image, "b() { b | b & }; b; sleep 300", 64);
    let host = bomb.host_config.as_mut().unwrap();
    host.ulimits = None;
    host.restart_policy = Some(crate::engine::RestartPolicy {
        name: "unless-stopped".into(),
        maximum_retry_count: None,
    });
    let id = "opngw-e2e-gvisor-pids-restart";
    started(&engine, id, &bomb).await;
    tokio::time::sleep(std::time::Duration::from_secs(20)).await;
    let record = supervisor::read(&engine, id).unwrap();
    println!(
        "gVisor pids restart: {} restarts in 20 s, reason {:?}",
        record.count, record.reason
    );
    assert_eq!(record.reason.as_deref(), Some("pids_limit"));
    assert!(
        (1..=8).contains(&record.count),
        "{} restarts in 20 s",
        record.count
    );
    engine.remove(id).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn jobs_and_browser_sessions_run_as_nobody() {
    // The configurations the runner builds for container jobs and browser sessions (opngw
    // ADR-0169 notes, B2b), with the test image and a command that only waits: their main
    // process runs as 65534:65534, never as root, whatever user the image names.
    let engine = engine();
    let image = public(&engine).await;
    let job = crate::container_jobs::config(&crate::container_jobs::ContainerJob {
        id: "job-1".into(),
        image: image.clone(),
        ..Default::default()
    });
    let proxy: std::net::SocketAddr = "127.0.0.1:3128".parse().unwrap();
    let browser = crate::browser::container_config(&image, "t1", "s1", proxy);
    for (id, config) in [
        ("opngw-e2e-job-user", job),
        ("opngw-e2e-browser-user", browser),
    ] {
        let mut spec = ContainerSpec::from_docker(&config).unwrap();
        spec.entrypoint = None;
        spec.cmd = Some(vec!["sleep".into(), "300".into()]);
        let host = spec.host_config.get_or_insert_with(Default::default);
        host.network_mode = Some("none".into());
        started(&engine, id, &spec).await;
        let status = engine
            .exec_output(id, "root", &["cat", "/proc/1/status"])
            .await
            .unwrap();
        let status = String::from_utf8_lossy(&status);
        let ids = |key: &str| {
            status
                .lines()
                .find(|l| l.starts_with(key))
                .map_or_default(|l| l.split_whitespace().skip(1).collect::<Vec<_>>())
        };
        assert!(ids("Uid:").iter().all(|u| *u == "65534"), "{id}: {status}");
        assert!(ids("Gid:").iter().all(|g| *g == "65534"), "{id}: {status}");
        assert_ne!(
            engine
                .exec_output(id, "65534:65534", &["id", "-u"])
                .await
                .unwrap(),
            b"0\n"
        );
        engine.kill_remove(id).await.unwrap();
    }
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn under_runc_containers_of_one_uid_do_not_share_a_process_limit() {
    // RLIMIT_NPROC counts per real user over the whole host: were it set under runc, two
    // tenants' containers that both run as 65534 would share one count. Under runc only each
    // container's cgroup (pids.max) limits it, so one at its limit leaves the other's forks be.
    let engine = engine();
    let image = public(&engine).await;
    let script = |n: u32| {
        format!(
            "echo \"nproc: $(ulimit -u)\"; \
             sh -c 'ok=0; i=0; while [ $i -lt {n} ]; do i=$((i+1)); last=$!; \
             sleep 300 2>/dev/null & [ \"$!\" != \"$last\" ] && ok=$((ok+1)) && \
             echo \"running: $ok\"; done; echo \"started: $ok\"; wait'; echo ended; exec sleep 300"
        )
    };
    let limited = |n: u32, pids: i64| {
        let mut config = json!({
            "Image": image,
            "Cmd": ["sh", "-c", script(n)],
            "User": "65534:65534",
            "Labels": { "com.opngw.e2e": "true" },
            "HostConfig": {
                "NetworkMode": "none",
                "CapDrop": ["ALL"],
                "SecurityOpt": ["no-new-privileges:true"],
                "ReadonlyRootfs": true,
                "PidsLimit": pids,
                "Memory": 128 << 20,
                "MemorySwap": 128 << 20,
                "Init": true,
            },
        });
        // What every runc workload goes through: no runtime, no ulimit.
        crate::sandbox::apply(&mut config, None, &crate::sandbox::Status::default()).unwrap();
        assert!(config["HostConfig"].get("Ulimits").is_none());
        ContainerSpec::from_docker(&config).unwrap()
    };
    // The first one forks far beyond its limit and stays there.
    let full = "opngw-e2e-runc-uid-full";
    started(&engine, full, &limited(200, 32)).await;
    line(&engine, full, "ended")
        .await
        .expect("the inner shell ended at the limit");
    let events = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{full}/pids.events"))
        .unwrap_or_default();
    assert_ne!(
        events.trim(),
        "max 0",
        "the first container reached its limit"
    );
    let current = std::fs::read_to_string(format!("/sys/fs/cgroup/opngw/{full}/pids.current"))
        .unwrap_or_default();
    // The second one, same uid, starts all of its processes meanwhile.
    let other = "opngw-e2e-runc-uid-other";
    started(&engine, other, &limited(40, 64)).await;
    let count = line(&engine, other, "started: ")
        .await
        .expect("the second container ran");
    let nproc = line(&engine, other, "nproc: ").await;
    assert_eq!(
        count,
        "started: 40",
        "{nproc:?}, first: {} pids, {}",
        current.trim(),
        events.trim()
    );
    assert!(
        engine.status(full).await.unwrap().0,
        "the first one runs on"
    );
    println!(
        "runc, uid 65534: first at {} pids ({}), second {count}, {nproc:?}",
        current.trim(),
        events.trim()
    );
    engine.remove(full).await.unwrap();
    engine.remove(other).await.unwrap();
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn engine_containerd_selects_this_engine_and_nothing_else() {
    // What `opngw-agent run --engine containerd` opens: containerd at its socket, with its state
    // below the runner's state directory; no Docker Engine is involved.
    let state = Path::new("/var/lib/opngw-e2e/select");
    let engine = crate::engine::open(
        crate::engine::Kind::Containerd,
        &crate::engine::Endpoints {
            docker: Path::new("/nonexistent/docker.sock"),
            containerd: Path::new(&env("OPNGW_E2E_CONTAINERD")),
            state_dir: state,
            pool: SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap(),
        },
    );
    assert_eq!(engine.name(), "containerd");
    assert!(engine.version().await.is_ok());
    assert!(
        engine
            .runtimes()
            .await
            .unwrap()
            .contains(&"runc".to_owned())
    );
    engine.supervise().await.unwrap();
    assert_eq!(
        engine.data_dirs().first().map(PathBuf::as_path),
        Some(state.join("containerd").as_path())
    );
    // A socket without containerd: an error, never another engine.
    let gone = crate::engine::open(
        crate::engine::Kind::Containerd,
        &crate::engine::Endpoints {
            docker: Path::new("/var/run/docker.sock"),
            containerd: Path::new("/nonexistent/containerd.sock"),
            state_dir: state,
            pool: SubnetPool::parse(&env("OPNGW_E2E_POOL")).unwrap(),
        },
    );
    assert!(gone.version().await.is_err());
}
