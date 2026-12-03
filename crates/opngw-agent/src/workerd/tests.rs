use super::*;

fn isolate() -> Isolate {
    Isolate {
        main: "index.js".into(),
        compatibility_date: "2026-11-01".into(),
        compatibility_flags: vec!["nodejs_compat".into()],
    }
}

#[test]
fn settings_are_checked_against_the_pinned_workerd() {
    assert_eq!(isolate().check(), Ok(()));
    let with = |f: fn(&mut Isolate)| {
        let mut i = isolate();
        f(&mut i);
        i.check()
    };
    assert!(with(|i| i.main = "../x.js".into()).is_err());
    assert!(with(|i| i.main = "/x.js".into()).is_err());
    assert!(with(|i| i.main = "x.ts".into()).is_err());
    assert!(with(|i| i.compatibility_date = "2026-1-01".into()).is_err());
    assert!(with(|i| i.compatibility_date = "2020-01-01".into()).is_err());
    let newer = with(|i| i.compatibility_date = "2099-01-01".into());
    assert!(newer.is_err_and(|e| e.contains(WORKERD_DATE)));
    assert!(with(|i| i.compatibility_flags = vec!["Bad-Flag".into()]).is_err());
}

#[test]
fn assignments_lose_their_isolate_settings_before_parsing() {
    let json = serde_json::json!({
        "version": 3,
        "workloads": [
            { "id": "a", "image": "x" },
            { "id": "b", "image": "y", "isolate": {
                "main": "index.js", "compatibility_date": "2026-11-01" } }
        ]
    });
    let bytes = serde_json::to_vec(&json).unwrap();
    let (rest, isolates) = split_assignment(&bytes).unwrap();
    assert_eq!(isolates.len(), 1);
    assert_eq!(isolates["b"].main, "index.js");
    let rest: Value = serde_json::from_slice(&rest).unwrap();
    assert!(rest["workloads"][1].get("isolate").is_none());
    // Without isolates the bytes stay as they are.
    let plain = br#"{"version":1,"workloads":[]}"#;
    assert_eq!(split_assignment(plain).unwrap().0, plain);
    let broken = br#"{"version":1,"workloads":[{"id":"b","isolate":{"main":1}}]}"#;
    assert!(split_assignment(broken).is_err());
}

#[test]
fn routed_isolates_without_a_port_are_accepted() {
    let digest = format!("@sha256:{}", "a".repeat(64));
    let container = serde_json::json!({
        "id": "c-production-web", "tenant": "t", "application": "a",
        "environment": "production", "component": "web",
        "image": format!("ghcr.io/acme/web{digest}"), "port": 8080, "publish": true,
        "replicas": 1, "network": "a-production"
    });
    let mut isolate = container.clone();
    isolate["id"] = "i-production-edge".into();
    isolate["component"] = "edge".into();
    isolate["port"] = Value::Null;
    isolate["isolate"] = serde_json::json!({
        "main": "index.js", "compatibility_date": "2026-11-01" });
    let assignment = |workloads: Vec<Value>| {
        let bytes =
            serde_json::to_vec(&serde_json::json!({ "version": 4, "workloads": workloads }))
                .unwrap();
        let (rest, isolates) = split_assignment(&bytes).unwrap();
        parse_assignment(&rest, &isolates)
    };
    let parsed = assignment(vec![isolate.clone(), container.clone()]).unwrap();
    assert_eq!(parsed.version, 4);
    let ids: Vec<&str> = parsed.workloads.iter().map(|w| w.id.as_str()).collect();
    assert_eq!(ids, ["i-production-edge", "c-production-web"]);
    // Still published: the runner publishes the isolate's socket for the gateway.
    assert!(parsed.workloads[0].publish && parsed.workloads[0].port.is_none());
    // A container still needs its port, and an isolate the rest of the checks.
    let mut portless = container.clone();
    portless["port"] = Value::Null;
    assert!(assignment(vec![portless]).is_err());
    let mut bad = isolate.clone();
    bad["environment"] = "".into();
    assert!(assignment(vec![bad]).is_err());
    let mut twice = container.clone();
    twice["id"] = isolate["id"].clone();
    assert!(assignment(vec![isolate, twice]).is_err());
}

#[test]
fn bundles_list_the_main_module_first() {
    let dir = std::env::temp_dir().join(format!("opngw-bundle-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("lib")).unwrap();
    for (name, body) in [
        ("a.js", "export const a = 1"),
        ("index.js", "export default {}"),
        ("lib/b.wasm", "\0asm"),
        ("lib/c.json", "{}"),
        ("page.html", "<p>"),
        ("blob.bin", "x"),
    ] {
        std::fs::write(dir.join(name), body).unwrap();
    }
    let found = modules(&dir, "index.js").unwrap();
    let names: Vec<(&str, ModuleKind)> = found.iter().map(|m| (m.name.as_str(), m.kind)).collect();
    assert_eq!(
        names,
        [
            ("index.js", ModuleKind::Es),
            ("a.js", ModuleKind::Es),
            ("blob.bin", ModuleKind::Data),
            ("lib/b.wasm", ModuleKind::Wasm),
            ("lib/c.json", ModuleKind::Json),
            ("page.html", ModuleKind::Text),
        ]
    );
    assert!(modules(&dir, "main.js").is_err_and(|e| e.contains("no main module")));
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn variables_become_text_and_the_description_becomes_bindings() {
    let env = BTreeMap::from([
        ("GREETING".to_owned(), "hello".to_owned()),
        ("OPNGW_APPLICATION".to_owned(), "x".to_owned()),
        (
            "OPNGW_BINDINGS".to_owned(),
            r#"{"cache":{"kind":"sqlite"},"files":{"kind":"bucket"},"bad name":{"kind":"sqlite"}}"#
                .to_owned(),
        ),
        ("cache".to_owned(), "shadowed".to_owned()),
    ]);
    let secrets = BTreeMap::from([("API_KEY".to_owned(), "s3cr3t".to_owned())]);
    let (text, bindings) = Worker::environment(&env, secrets);
    assert_eq!(
        text.keys().map(String::as_str).collect::<Vec<_>>(),
        ["API_KEY", "GREETING", "OPNGW_BINDINGS"]
    );
    assert_eq!(
        bindings,
        BTreeMap::from([
            ("cache".to_owned(), "sqlite".to_owned()),
            ("files".to_owned(), "bucket".to_owned())
        ])
    );
}

#[test]
fn log_lines_are_attributed_by_the_tail_worker() {
    let line = r#"{"timestamp":1,"level":"log","message":"{\"opngw_worker\":\"shop-edge\",\"level\":\"log\",\"message\":[\"hello\",42,{\"a\":1}]}"}"#;
    assert_eq!(
        log_line(line, "shop-edge"),
        Some((false, r#"hello 42 {"a":1}"#.to_owned()))
    );
    assert_eq!(log_line(line, "other"), None);
    let error = r#"{"level":"log","message":"{\"opngw_worker\":\"shop-edge\",\"level\":\"error\",\"message\":\"Error: boom\"}"}"#;
    assert_eq!(
        log_line(error, "shop-edge"),
        Some((true, "Error: boom".to_owned()))
    );
    // The isolate's own unattributed line is skipped.
    assert_eq!(
        log_line(r#"{"level":"log","message":"hello 42"}"#, "shop-edge"),
        None
    );
}

#[test]
fn text_is_quoted_for_capnp() {
    assert_eq!(quote("a\"b\\c\nd\u{1}é"), "\"a\\\"b\\\\c\\nd\\x01é\"");
}

fn worker(name: &str, port: u16, network: &str, bindings: &[(&str, &str)]) -> Worker {
    Worker {
        name: name.into(),
        port,
        dir: format!("w/{name}"),
        modules: vec![Module {
            name: "index.js".into(),
            kind: ModuleKind::Es,
        }],
        isolate: isolate(),
        text: BTreeMap::from([("NAME".to_owned(), name.to_owned())]),
        bindings: bindings
            .iter()
            .map(|(n, k)| ((*n).to_owned(), (*k).to_owned()))
            .collect(),
        network: network.into(),
        socket: format!("{network}.sock"),
    }
}

#[test]
fn configs_name_one_service_and_socket_per_isolate() {
    let config = render(&Host {
        workers: vec![
            worker("shop-api", 8100, "app-prod", &[("cache", "sqlite")]),
            worker("shop-web", 8101, "app-prod", &[]),
        ],
        heap_mib: Some(128),
    });
    assert!(config.contains("v8Flags = [\"--max-old-space-size=128\"]"));
    assert!(config.contains(
        "(name = \"opngw-bindings-app-prod\", external = (address = \"unix:/run/opngw-bindings/app-prod.sock\", http = ()))"
    ));
    assert!(config.contains("(name = \"shop-api\", address = \"*:8100\""));
    assert!(config.contains("(name = \"shop-web\", address = \"*:8101\""));
    assert!(config.contains("entrypoint = \"sqlite\""));
    assert!(config.contains("esModule = embed \"w/shop-api/index.js\""));
    assert!(config.contains("globalOutbound = \"internet\""));
    assert!(config.contains("allow = [\"public\"]"));
    assert_eq!(
        config
            .matches("esModule = embed \"opngw-bindings.js\"")
            .count(),
        1
    );
    // A host without bindings needs no extension module.
    let plain = render(&Host {
        workers: vec![worker("shop-web", 8101, "app-prod", &[])],
        heap_mib: None,
    });
    assert!(!plain.contains("extensions"));
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): two tenants' worth of isolates in
/// one process, a binding over a Unix socket, the health socket, and outbound calls to private
/// addresses refused.
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
async fn workerd_serves_the_generated_config() {
    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = std::env::temp_dir().join(format!("opngw-workerd-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for name in ["edge", "other"] {
        std::fs::create_dir_all(dir.join(format!("w/{name}"))).unwrap();
        std::fs::write(
            dir.join(format!("w/{name}/index.js")),
            r#"export default { async fetch(request, env) {
                const url = new URL(request.url);
                if (url.pathname === "/private") {
                    try { await fetch("http://127.0.0.1:9/"); return new Response("reached") }
                    catch (e) { return new Response("refused") }
                }
                const db = env.cache ? await env.cache.ping() : null;
                return Response.json({ name: env.NAME, db });
            } }"#,
        )
        .unwrap();
    }
    std::fs::write(
        dir.join(BINDINGS_FILE),
        r#"export function sqlite(env) { return { async ping() {
            const r = await env.rpc.fetch("http://opngw-bindings/v1/bindings");
            return env.name + ":" + (await r.text());
        } } }"#,
    )
    .unwrap();
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buffer = vec![0u8; 4096];
            let n = stream.read(&mut buffer).await.unwrap_or(0);
            let head = String::from_utf8_lossy(&buffer[..n]).into_owned();
            let body = if head.starts_with("GET /v1/bindings ") {
                "ok"
            } else {
                "?"
            };
            let _ = stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-length: {}\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await;
        }
    });
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, edge, other) = (free(), free(), free());
    let config = render(&Host {
        workers: vec![
            worker("edge", edge, "app-prod", &[("cache", "sqlite")]),
            worker("other", other, "app-test", &[]),
        ],
        heap_mib: Some(64),
    })
    .replace("*:", "127.0.0.1:");
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .arg(format!(
            "--external-addr=opngw-bindings-app-prod=unix:{}",
            socket.display()
        ))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let get = |port: u16, path: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        stream
            .write_all(format!("GET {path} HTTP/1.0\r\nhost: x\r\n\r\n").as_bytes())
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, body)| body.to_owned())
    };
    let mut ready = None;
    for _ in 0..100 {
        ready = get(health, "/").await;
        if ready.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(ready.as_deref(), Some("ok"));
    assert_eq!(
        get(edge, "/").await.as_deref(),
        Some(r#"{"name":"edge","db":"cache:ok"}"#)
    );
    assert_eq!(
        get(other, "/").await.as_deref(),
        Some(r#"{"name":"other","db":null}"#)
    );
    assert_eq!(get(edge, "/private").await.as_deref(), Some("refused"));
    child.kill().await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
