use super::*;

fn isolate() -> Isolate {
    Isolate {
        main: "index.js".into(),
        compatibility_date: "2026-11-01".into(),
        compatibility_flags: vec!["nodejs_compat".into()],
        asleep: false,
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
    // A newer date runs at workerd's own date (opngw ADR-0122 §6).
    assert_eq!(with(|i| i.compatibility_date = "2099-01-01".into()), Ok(()));
    let mut newer = isolate();
    newer.compatibility_date = "2099-01-01".into();
    assert_eq!(newer.date(), WORKERD_DATE);
    assert_eq!(isolate().date(), "2026-11-01");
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
    assert!(!isolates["b"].asleep);
}

/// opngw ADR-0086, warm isolate hosts: a sleeping isolate's `asleep` is taken out with its
/// settings and changes neither its settings' JSON nor its fingerprint; on a container it stays
/// (and the workload check refuses it).
#[test]
fn sleeping_isolates_keep_their_fingerprint() {
    let json = serde_json::json!({
        "version": 3,
        "workloads": [
            { "id": "a", "image": "x", "asleep": true },
            { "id": "b", "image": "y", "asleep": true, "isolate": {
                "main": "index.js", "compatibility_date": "2026-11-01" } }
        ]
    });
    let (rest, isolates) = split_assignment(&serde_json::to_vec(&json).unwrap()).unwrap();
    assert!(isolates["b"].asleep);
    let rest: Value = serde_json::from_slice(&rest).unwrap();
    assert!(rest["workloads"][1].get("asleep").is_none());
    assert_eq!(rest["workloads"][0]["asleep"], true);
    let mut asleep = isolate();
    asleep.asleep = true;
    assert_eq!(
        serde_json::to_string(&asleep).unwrap(),
        serde_json::to_string(&isolate()).unwrap()
    );
    let workload = opngw_core::workload::Workload {
        id: "b".into(),
        ..Default::default()
    };
    assert_eq!(
        fingerprint(&workload, &asleep),
        fingerprint(&workload, &isolate())
    );
    let wrong = br#"{"version":1,"workloads":[{"id":"b","asleep":"yes","isolate":{"main":"index.js","compatibility_date":"2026-11-01"}}]}"#;
    assert!(split_assignment(wrong).is_err());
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
    std::fs::write(dir.join(ENTRY_MODULE), "export default {}").unwrap();
    assert!(modules(&dir, "index.js").is_err_and(|e| e.contains("reserved")));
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
    let secrets = BTreeMap::from([
        ("API_KEY".to_owned(), "s3cr3t".to_owned()),
        // A secret reference of the control plane (opngw ADR-0087).
        ("OPNGW_INVOCATION_TOKEN".to_owned(), "t0ken".to_owned()),
        ("OPNGW_OTHER".to_owned(), "x".to_owned()),
    ]);
    let (text, bindings) = Worker::environment(&env, secrets);
    assert_eq!(
        text.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "API_KEY",
            "GREETING",
            "OPNGW_BINDINGS",
            "OPNGW_INVOCATION_TOKEN"
        ]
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
        namespaces: Vec::new(),
        objects: Vec::new(),
        runtime: Runtime::default(),
    }
}

#[test]
fn configs_name_one_service_and_socket_per_isolate() {
    let config = render(&Host {
        workers: vec![
            worker("shop-api", 8100, "app-prod", &[("cache", "sqlite")]),
            worker("shop-web", 8101, "app-prod", &[]),
        ],
        objects: false,
        heap_mib: Some(128),
    });
    assert!(
        config.contains("v8Flags = [\"--max-old-space-size=128\", \"--max-semi-space-size=1\"]")
    );
    assert!(config.contains(
        "(name = \"opngw-bindings-app-prod\", external = (address = \"unix:/run/opngw-bindings/app-prod.sock\", http = ()))"
    ));
    assert!(config.contains("(name = \"shop-api\", address = \"*:8100\""));
    assert!(config.contains("(name = \"shop-web\", address = \"*:8101\""));
    assert!(config.contains("entrypoint = \"sqlite\""));
    assert!(config.contains("esModule = embed \"w/shop-api/index.js\""));
    // The generated entry module comes first and imports the main module (opngw ADR-0087).
    assert!(config.contains(
        "worker = (modules = [(name = \"opngw-entry.js\", esModule = \"// Generated entry module"
    ));
    assert!(config.contains("import * as main from \\\"./index.js\\\";"));
    assert_eq!(config.matches("(name = \"opngw-entry.js\"").count(), 2);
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
        objects: false,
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
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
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
        objects: false,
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

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): the entry module passes the
/// runner's invocations to `scheduled`, `workflow`, `queue` and `email` with the token, and
/// everything else to `fetch` (opngw ADR-0087, ADR-0090, ADR-0111).
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
async fn workerd_passes_invocations_through_the_entry_module() {
    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = std::env::temp_dir().join(format!("opngw-workerd-entry-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let sources = [
        (
            "jobs",
            "src/main.js",
            r#"import { tag } from "./tag.js";
            export class Counter {}
            export default {
                async fetch(request, env) {
                    const url = new URL(request.url);
                    if (url.pathname === "/last") return new Response(globalThis.last ?? "none");
                    return new Response(`${tag} fetch ${request.method} ${url.pathname}`);
                },
                async scheduled(controller, env, ctx) {
                    if (controller.cron === "boom") throw new Error("boom");
                    globalThis.last = `${controller.cron}@${controller.scheduledTime}:${env.NAME}`;
                },
                async workflow(body, env) {
                    return { steps: [{ name: "a", output: body.instance.params }],
                             next: { kind: "complete", output: env.NAME } };
                },
                async queue(batch, env) {
                    for (const m of batch.messages) {
                        if (m.body === "later") m.retry({ delaySeconds: 30 });
                        else if (m.body instanceof ArrayBuffer) m.ack();
                    }
                    if (batch.messages.some((m) => m.body?.fail)) throw new Error("bad batch");
                },
                async email(message, env) {
                    const subject = message.headers.get("subject");
                    if (subject === "spam") return message.setReject("no spam");
                    if (subject === "boom") throw new Error("mail boom");
                    if (subject === "raw") {
                        return message.reply({ from: message.to, to: message.from,
                                               raw: new Response("Subject: x\r\n\r\nhi").body });
                    }
                    const raw = await new Response(message.raw).text();
                    await message.forward("me@example.net", { "X-Ticket": `${raw.length}` });
                    await message.reply({
                        subject: `Re: ${message.parsed.subject}`,
                        text: `${message.from}>${message.to}:${message.rawSize}:${message.parsed.auth.dmarc}:${env.NAME}`,
                        headers: { "X-Ref": message.parsed.messageId },
                    });
                    await message.reply({ text: "twice" }).catch((e) => message.forward("err@example.net", { "X-Error": e.message }));
                },
            };"#,
        ),
        (
            "plain",
            "index.js",
            r#"export default { fetch(request) { return new Response("plain " + new URL(request.url).pathname) } };"#,
        ),
        (
            "classy",
            "index.js",
            r#"import { WorkerEntrypoint } from "cloudflare:workers";
            export default class extends WorkerEntrypoint {
                fetch() { return new Response("class " + this.env.NAME) }
                async scheduled(controller) { globalThis.fired = controller.cron }
            };"#,
        ),
    ];
    for (name, main, code) in sources {
        let path = dir.join(format!("w/{name}/{main}"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, code).unwrap();
    }
    std::fs::write(dir.join("w/jobs/src/tag.js"), r#"export const tag = "v1";"#).unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, jobs, plain, classy) = (free(), free(), free(), free());
    let make = |name: &str, port: u16, main: &str, token: Option<&str>| {
        let mut text = BTreeMap::from([("NAME".to_owned(), name.to_owned())]);
        if let Some(token) = token {
            text.insert("OPNGW_INVOCATION_TOKEN".to_owned(), token.to_owned());
        }
        let dir_path = dir.join(format!("w/{name}"));
        Worker {
            name: name.into(),
            port,
            dir: format!("w/{name}"),
            modules: modules(&dir_path, main).unwrap(),
            isolate: Isolate {
                main: main.into(),
                compatibility_date: "2025-06-01".into(),
                compatibility_flags: Vec::new(),
                asleep: false,
            },
            text,
            bindings: BTreeMap::new(),
            network: "app-prod".into(),
            socket: "app-prod.sock".into(),
            namespaces: Vec::new(),
            objects: Vec::new(),
            runtime: Runtime::default(),
        }
    };
    let config = render(&Host {
        workers: vec![
            make("jobs", jobs, "src/main.js", Some("s3cret")),
            make("plain", plain, "index.js", Some("s3cret")),
            make("classy", classy, "index.js", None),
        ],
        objects: false,
        heap_mib: Some(64),
    })
    .replace("*:", "127.0.0.1:")
    // The tail worker runs on older workerd binaries too (e.g. one from npm).
    .replace(&quote(WORKERD_DATE), &quote("2025-06-01"));
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let send = |port: u16,
                method: &'static str,
                path: &'static str,
                auth: &'static str,
                body: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        let auth = if auth.is_empty() {
            String::new()
        } else {
            format!("authorization: {auth}\r\n")
        };
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.0\r\nhost: x\r\n{auth}content-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .ok()?;
        // Read by the answer's length: workerd may keep the connection open.
        let mut out = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            let n = stream.read(&mut buffer).await.ok()?;
            out.extend_from_slice(&buffer[..n]);
            let text = String::from_utf8_lossy(&out).into_owned();
            if let Some((head, body)) = text.split_once("\r\n\r\n") {
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                if body.len() >= length || n == 0 {
                    let status: u16 = head.split(' ').nth(1)?.parse().ok()?;
                    return Some((status, body.to_owned()));
                }
            }
            if n == 0 {
                return None;
            }
        }
    };
    let mut ready = None;
    for _ in 0..100 {
        ready = send(health, "GET", "/", "", "").await;
        if ready.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(ready, Some((200, "ok".to_owned())));
    let bearer = "Bearer s3cret";
    let fire = r#"{"cron":"*/5 * * * *","scheduled_time":1700000000000}"#;
    let outcome = async {
        assert_eq!(
            send(jobs, "GET", "/x", "", "").await,
            Some((200, "v1 fetch GET /x".to_owned()))
        );
        assert_eq!(
            send(jobs, "POST", "/.opngw/v1/scheduled", bearer, fire).await,
            Some((200, r#"{"ok":true}"#.to_owned()))
        );
        assert_eq!(
            send(jobs, "GET", "/last", "", "").await,
            Some((200, "*/5 * * * *@1700000000000:jobs".to_owned()))
        );
        let (status, body) = send(jobs, "POST", "/.opngw/v1/scheduled", "Bearer nope", fire)
            .await
            .unwrap();
        assert_eq!(status, 401);
        assert!(body.contains(r#""code":"unauthorized""#), "{body}");
        let (status, _) = send(jobs, "POST", "/.opngw/v1/scheduled", "", fire)
            .await
            .unwrap();
        assert_eq!(status, 401);
        let (status, body) = send(
            jobs,
            "POST",
            "/.opngw/v1/scheduled",
            bearer,
            r#"{"cron":"boom","scheduled_time":1}"#,
        )
        .await
        .unwrap();
        assert_eq!(status, 500);
        assert!(
            body.contains(r#""code":"failed""#) && body.contains("boom"),
            "{body}"
        );
        let (status, body) = send(
            jobs,
            "POST",
            "/.opngw/v1/workflow",
            bearer,
            r#"{"version":1,"workflow":"jobs","instance":{"id":"i","params":{"n":1}},"steps":{}}"#,
        )
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        let command: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(command["steps"][0]["output"]["n"], 1);
        assert_eq!(command["next"]["output"], "jobs");
        // A queue batch (ADR-0090): the decisions, undecided acknowledged after a return and
        // retried after a throw, except what was acknowledged before.
        // The helper takes static text.
        let batch = |messages: &str| -> &'static str {
            Box::leak(
                format!(r#"{{"version":1,"queue":"jobs","messages":[{messages}]}}"#)
                    .into_boxed_str(),
            )
        };
        let (status, body) = send(
            jobs,
            "POST",
            "/.opngw/v1/queue",
            bearer,
            batch(
                r#"{"id":"a","timestamp":1,"attempts":1,"content_type":"json","body":{"n":1}},{"id":"b","timestamp":1,"attempts":2,"content_type":"text","body":"later"}"#,
            ),
        )
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            serde_json::json!({ "ack": ["a"], "retry": [{ "id": "b", "delay_seconds": 30 }] })
        );
        let (status, body) = send(
            jobs,
            "POST",
            "/.opngw/v1/queue",
            bearer,
            batch(
                r#"{"id":"c","timestamp":1,"attempts":1,"content_type":"bytes","body":"AAE="},{"id":"d","timestamp":1,"attempts":1,"content_type":"json","body":{"fail":true}}"#,
            ),
        )
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        let answer: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(answer["ack"], serde_json::json!(["c"]));
        assert_eq!(answer["retry"], serde_json::json!([{ "id": "d" }]));
        assert_eq!(answer["error"], "bad batch");
        // A received message (ADR-0111 §6): the calls of the handler become the answer.
        let mail = |subject: &str| -> &'static str {
            Box::leak(
                format!(
                    r#"{{"version":1,"id":"m1","from":"alice@example.org","to":"orders+42@example.com","domain":"example.com","received_at":"2026-12-04T10:00:00Z","headers":[["Subject","{subject}"],["Bad Name","x"]],"subject":"Order 42","message_id":"<abc@example.org>","text":"hello","attachments":[],"raw":"U3ViamVjdDogT3JkZXIgNDINCg0KaGVsbG8=","raw_size":26,"truncated":false,"auth":{{"spf":"pass","dkim":"pass","dmarc":"pass","dmarc_policy":"none"}}}}"#
                )
                .into_boxed_str(),
            )
        };
        let (status, body) = send(jobs, "POST", "/.opngw/v1/email", bearer, mail("Order 42"))
            .await
            .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap(),
            serde_json::json!({
                "forward": [
                    { "to": "me@example.net", "headers": { "X-Ticket": "26" } },
                    { "to": "err@example.net", "headers": { "X-Error": "reply() can be called once" } },
                ],
                "reply": [{
                    "subject": "Re: Order 42",
                    "text": "alice@example.org>orders+42@example.com:26:pass:jobs",
                    "headers": { "X-Ref": "<abc@example.org>" },
                }],
            })
        );
        let (status, body) = send(jobs, "POST", "/.opngw/v1/email", bearer, mail("raw"))
            .await
            .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(body, r#"{"reply":[{"raw":"U3ViamVjdDogeA0KDQpoaQ=="}]}"#);
        let (status, body) = send(jobs, "POST", "/.opngw/v1/email", bearer, mail("spam"))
            .await
            .unwrap();
        assert_eq!((status, body.as_str()), (200, r#"{"reject":"no spam"}"#));
        let (status, body) = send(jobs, "POST", "/.opngw/v1/email", bearer, mail("boom"))
            .await
            .unwrap();
        assert_eq!(status, 500);
        assert!(body.contains("mail boom"), "{body}");
        let (status, body) = send(jobs, "POST", "/.opngw/v1/email", "Bearer nope", mail("x"))
            .await
            .unwrap();
        assert_eq!(status, 401, "{body}");
        let (status, body) = send(plain, "POST", "/.opngw/v1/email", bearer, mail("x"))
            .await
            .unwrap();
        assert_eq!(status, 501);
        assert!(body.contains("no email handler"), "{body}");
        // No scheduled or workflow handler: 501.
        let (status, body) = send(plain, "POST", "/.opngw/v1/workflow", bearer, "{}")
            .await
            .unwrap();
        assert_eq!(status, 501);
        assert!(body.contains(r#""code":"no_handler""#), "{body}");
        assert_eq!(
            send(plain, "POST", "/other", bearer, "{}").await,
            Some((200, "plain /other".to_owned()))
        );
        // Without the token variable the paths are the application's own.
        assert_eq!(
            send(classy, "POST", "/.opngw/v1/scheduled", bearer, fire).await,
            Some((200, "class classy".to_owned()))
        );
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(30), outcome).await;
    child.kill().await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    result.expect("workerd did not answer in time");
}

#[test]
fn object_hosts_define_namespaces_on_their_disk() {
    let mut chat = worker("shop-chat", 8100, "app-prod", &[]);
    chat.namespaces = vec![Namespace {
        class_name: "ChatRoom".into(),
        unique_key: unique_key("app-1", "production", "ChatRoom"),
    }];
    let rooms = ObjectBinding {
        name: "rooms".into(),
        class_name: "ChatRoom".into(),
        service: "shop-chat".into(),
    };
    chat.objects = vec![rooms.clone()];
    let mut web = worker("shop-web", 8101, "app-prod", &[]);
    web.objects = vec![rooms];
    let config = render(&Host {
        workers: vec![chat, web],
        objects: true,
        heap_mib: None,
    });
    assert!(config.contains(
        "(name = \"opngw-objects\", disk = (path = \"/var/lib/opngw-objects\", writable = true))"
    ));
    assert!(config.contains(
        "durableObjectNamespaces = [(className = \"ChatRoom\", uniqueKey = \"app-1-production-ChatRoom\", enableSql = true)], durableObjectStorage = (localDisk = \"opngw-objects\")"
    ));
    assert_eq!(
        config
            .matches("(name = \"rooms\", durableObjectNamespace = (className = \"ChatRoom\", serviceName = \"shop-chat\"))")
            .count(),
        2
    );
    assert_eq!(config.matches("durableObjectNamespaces").count(), 1);
}

#[test]
fn durable_objects_are_described_apart_from_the_proxys_bindings() {
    let env = BTreeMap::from([(
        "OPNGW_BINDINGS".to_owned(),
        r#"{"rooms":{"kind":"durable_object","class_name":"ChatRoom","component":"chat"},"bad":{"kind":"durable_object","class_name":"1x","component":"chat"},"cache":{"kind":"sqlite"}}"#
            .to_owned(),
    )]);
    assert_eq!(
        described_objects(&env),
        [DescribedObject {
            name: "rooms".into(),
            class_name: "ChatRoom".into(),
            component: "chat".into(),
            unique_key: None,
        }]
    );
    // A renamed class keeps its storage: the control plane's key names the old class.
    let renamed = BTreeMap::from([(
        "OPNGW_BINDINGS".to_owned(),
        r#"{"rooms":{"kind":"durable_object","class_name":"Room","component":"chat","unique_key":"app-1-production-ChatRoom"},"bad":{"kind":"durable_object","class_name":"Room","component":"chat","unique_key":"../x"}}"#
            .to_owned(),
    )]);
    let keys: Vec<Option<String>> = described_objects(&renamed)
        .into_iter()
        .map(|o| o.unique_key)
        .collect();
    assert_eq!(keys, [None, Some("app-1-production-ChatRoom".to_owned())]);
    let (_, bindings) = Worker::environment(&env, BTreeMap::new());
    assert_eq!(
        bindings,
        BTreeMap::from([("cache".to_owned(), "sqlite".to_owned())])
    );
}

/// opngw ADR-0121: a namespace of a class host is a wrapped binding of the proxy with its class and
/// unique key, not one of workerd's; a PostgreSQL binding with its password gets a hyperdrive
/// binding through the environment's socket as TCP.
#[test]
fn class_host_namespaces_and_postgres_go_through_the_proxy() {
    let env = BTreeMap::from([(
        "OPNGW_BINDINGS".to_owned(),
        r#"{"rooms":{"kind":"durable_object","class_name":"ChatRoom","component":"chat","runtime":"isolate","unique_key":"a-p-ChatRoom"},"counters":{"kind":"durable_object","class_name":"Counter","component":"api","runtime":"container","unique_key":"a-p-Counter"},"db":{"kind":"postgres","host":"db","port":5432,"database":"shop","user":"shop_app"},"old":{"kind":"postgres","host":"old","port":5432}}"#
            .to_owned(),
    )]);
    let described = described_objects(&env);
    assert_eq!(described.len(), 1);
    assert_eq!(described[0].name, "rooms");
    let secrets = BTreeMap::from([("OPNGW_BINDING_DB_PASSWORD".to_owned(), "s\"cret".to_owned())]);
    let (text, bindings) = Worker::environment(&env, secrets);
    // The password is no text binding.
    assert_eq!(text.keys().collect::<Vec<_>>(), ["OPNGW_BINDINGS"]);
    assert_eq!(
        bindings,
        BTreeMap::from([
            (
                "counters".to_owned(),
                "durable_object\tCounter\ta-p-Counter".to_owned()
            ),
            (
                "db".to_owned(),
                "postgres\tshop\tshop_app\ts\"cret".to_owned()
            ),
            ("old".to_owned(), "postgres".to_owned()),
        ])
    );
    let mut w = worker("web", 8100, "app-prod", &[]);
    w.bindings = bindings;
    let config = render(&Host {
        workers: vec![w],
        objects: false,
        heap_mib: None,
    });
    assert!(
        config.contains(r#"(name = "counters", wrapped = (moduleName = "opngw:cloudflare", entrypoint = "durable_object", innerBindings = [(name = "rpc", service = "opngw-bindings-app-prod"), (name = "name", text = "counters"), (name = "class_name", text = "Counter"), (name = "unique_key", text = "a-p-Counter")]))"#),
        "{config}"
    );
    assert!(
        config.contains(r#"(name = "hyperdrive", hyperdrive = (designator = "opngw-postgres-app-prod", database = "shop", user = "shop_app", password = "s\"cret", scheme = "postgresql"))"#),
        "{config}"
    );
    assert!(
        config.contains(r#"(name = "opngw-postgres-app-prod", external = (address = "unix:/run/opngw-bindings/app-prod.sock", tcp = ()))"#),
        "{config}"
    );
    assert!(!config.contains("durableObjectNamespace"), "{config}");
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`) with the generated config of an
/// object host (opngw ADR-0091): a Durable Object counter in SQLite storage reached from its own
/// worker and another one, an alarm, and the storage and a pending alarm across a restart.
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
async fn workerd_runs_durable_objects_of_the_generated_config() {
    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = std::env::temp_dir().join(format!("opngw-objects-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let objects = dir.join("objects");
    std::fs::create_dir_all(&objects).unwrap();
    std::fs::create_dir_all(dir.join("w/chat")).unwrap();
    std::fs::create_dir_all(dir.join("w/web")).unwrap();
    std::fs::write(
        dir.join("w/chat/index.js"),
        r#"import { DurableObject } from "cloudflare:workers";
        export class ChatRoom extends DurableObject {
          constructor(ctx, env) {
            super(ctx, env);
            ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS n (k TEXT PRIMARY KEY, v INTEGER)");
          }
          async increment() {
            this.ctx.storage.sql.exec("INSERT INTO n VALUES ('n', 1) ON CONFLICT(k) DO UPDATE SET v = v + 1");
            return this.ctx.storage.sql.exec("SELECT v FROM n").one().v;
          }
          async arm(ms) { await this.ctx.storage.setAlarm(Date.now() + ms); return "armed"; }
          async alarm() { await this.ctx.storage.put("alarms", ((await this.ctx.storage.get("alarms")) ?? 0) + 1); }
          async alarms() { return (await this.ctx.storage.get("alarms")) ?? 0; }
        }
        export default { async fetch(request, env) {
          const url = new URL(request.url);
          const room = env.rooms.getByName(url.searchParams.get("room") ?? "lobby");
          if (url.pathname === "/arm") return new Response(await room.arm(Number(url.searchParams.get("ms"))));
          if (url.pathname === "/alarms") return new Response(String(await room.alarms()));
          return new Response(String(await room.increment()));
        } }"#,
    )
    .unwrap();
    std::fs::write(
        dir.join("w/web/index.js"),
        r#"export default { async fetch(request, env) {
          return new Response("web " + await env.rooms.getByName("lobby").increment());
        } }"#,
    )
    .unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, chat_port, web_port) = (free(), free(), free());
    let rooms = ObjectBinding {
        name: "rooms".into(),
        class_name: "ChatRoom".into(),
        service: "chat".into(),
    };
    let mut chat = worker("chat", chat_port, "app-prod", &[]);
    chat.namespaces = vec![Namespace {
        class_name: "ChatRoom".into(),
        unique_key: unique_key("app-1", "production", "ChatRoom"),
    }];
    chat.objects = vec![rooms.clone()];
    let mut web = worker("web", web_port, "app-prod", &[]);
    web.objects = vec![rooms];
    let config = render(&Host {
        workers: vec![chat, web],
        objects: true,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:");
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let start = || {
        tokio::process::Command::new(&binary)
            .arg("serve")
            .arg(dir.join("config.capnp"))
            .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
            .arg(format!(
                "--directory-path={OBJECTS_SERVICE}={}",
                objects.display()
            ))
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    let get = |port: u16, path: String| async move {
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
    let ready = async || {
        for _ in 0..100 {
            if get(health, "/".into()).await.is_some() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("workerd did not start");
    };
    let mut child = start();
    ready().await;
    assert_eq!(get(chat_port, "/".into()).await.as_deref(), Some("1"));
    assert_eq!(get(chat_port, "/".into()).await.as_deref(), Some("2"));
    // Another isolate of the environment reaches the same object through its binding.
    assert_eq!(get(web_port, "/".into()).await.as_deref(), Some("web 3"));
    assert_eq!(
        get(chat_port, "/?room=other".into()).await.as_deref(),
        Some("1")
    );
    assert_eq!(
        get(chat_port, "/arm?ms=300".into()).await.as_deref(),
        Some("armed")
    );
    let mut fired = None;
    for _ in 0..50 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        fired = get(chat_port, "/alarms".into()).await;
        if fired.as_deref() == Some("1") {
            break;
        }
    }
    assert_eq!(fired.as_deref(), Some("1"));
    // A pending alarm is in the namespace's metadata, where the runner reads it; it fires after
    // a restart, and the storage is still there.
    assert_eq!(
        get(chat_port, "/arm?ms=1500".into()).await.as_deref(),
        Some("armed")
    );
    let namespace = objects.join(unique_key("app-1", "production", "ChatRoom"));
    let pending = crate::isolates::earliest_alarm(&namespace.join("metadata.sqlite"));
    assert!(
        pending.is_some_and(|at| at > std::time::SystemTime::now()),
        "{pending:?}"
    );
    child.kill().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2000)).await;
    let mut child = start();
    ready().await;
    assert_eq!(get(chat_port, "/".into()).await.as_deref(), Some("4"));
    let mut fired = None;
    for _ in 0..50 {
        fired = get(chat_port, "/alarms".into()).await;
        if fired.as_deref() == Some("2") {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(fired.as_deref(), Some("2"));
    child.kill().await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn workers_projects_keep_their_binding_names_json_vars_and_assets() {
    let env: BTreeMap<String, String> = [
        (
            "OPNGW_BINDINGS".to_owned(),
            r#"{"my-db": {"kind": "sqlite", "binding": "DB"}, "cache": {"kind": "kv"}}"#.to_owned(),
        ),
        ("OPNGW_JSON_VARS".to_owned(), "LIMITS".to_owned()),
        ("OPNGW_WORKFLOW_CLASS".to_owned(), "Checkout".to_owned()),
        ("LIMITS".to_owned(), r#"{"max":3}"#.to_owned()),
    ]
    .into();
    let (text, bindings) = Worker::environment(&env, BTreeMap::new());
    assert_eq!(bindings["DB"], "sqlite\nmy-db");
    assert_eq!(bindings["cache"], "kv");
    assert!(!text.contains_key("OPNGW_JSON_VARS"));
    let mut runtime = Runtime::from_env(&env);
    assert_eq!(runtime.workflow.as_deref(), Some("Checkout"));
    runtime.assets = Some(
        serde_json::json!({ "binding": "ASSETS", "worker": true, "files": { "/index.html": { "etag": "e", "type": "text/html", "size": 1 } } }),
    );
    let mut w = worker("w1", 8100, "net", &[]);
    w.text = text;
    w.bindings = bindings;
    w.isolate.compatibility_date = "2099-01-01".into();
    w.runtime = runtime;
    let config = render(&Host {
        workers: vec![w],
        objects: false,
        heap_mib: None,
    });
    assert!(config.contains(r#"(name = "DB", wrapped = (moduleName = "opngw:cloudflare", entrypoint = "sqlite", innerBindings = [(name = "rpc", service = "opngw-bindings-net"), (name = "name", text = "my-db")]))"#), "{config}");
    assert!(
        config.contains(r#"(name = "LIMITS", json = "{\"max\":3}")"#),
        "{config}"
    );
    assert!(
        config.contains(r#"(name = "ASSETS", service = "opngw-assets-w1")"#),
        "{config}"
    );
    assert!(config.contains(r#"(name = "opngw-assets-files-w1", disk = (path = "/etc/opngw-workerd/a/w1", writable = false))"#), "{config}");
    assert!(config.contains(&format!("compatibilityDate = {}", quote(WORKERD_DATE))));
    assert!(
        config.contains("Checkout"),
        "the entry module names the workflow class"
    );
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): a Workers project's assets with
/// Cloudflare's html and not-found handling, a JSON variable, its binding names and a
/// `WorkflowEntrypoint` class run with the replay protocol (opngw ADR-0122 §5).
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
async fn workerd_serves_a_workers_projects_assets_and_workflow_class() {
    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = std::env::temp_dir().join(format!("opngw-workerd-wrangler-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("w/site")).unwrap();
    std::fs::write(
        dir.join("w/site/index.js"),
        r#"import { WorkflowEntrypoint } from "cloudflare:workers";
        export class Checkout extends WorkflowEntrypoint {
            async run(event, step) {
                const a = await step.do("reserve", async () => ({ item: event.payload.item, limit: this.env.LIMITS.max }));
                await step.sleep("cool-off", "1 minute");
                return a;
            }
        }
        export default {
            async fetch(request, env) {
                const url = new URL(request.url);
                if (url.pathname === "/via-binding") return env.ASSETS.fetch(new Request(new URL("/about", url)));
                if (url.pathname === "/img") {
                    const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 13, 10, 26, 10, 0, 0, 0, 13, 0x49, 0x48, 0x44, 0x52, 0, 0, 0, 2, 0, 0, 0, 3]);
                    const out = await (await env.IMAGES.input(new Response(png).body).transform({ width: 1 }).output({ format: "image/avif" })).response().arrayBuffer();
                    return Response.json({ ...(await env.IMAGES.info(new Response(png).body)), same: out.byteLength === png.length });
                }
                return new Response(`worker ${url.pathname} ${env.LIMITS.max}`);
            },
        };"#,
    )
    .unwrap();
    let files = [
        ("/index.html", "home"),
        ("/about.html", "about"),
        ("/docs/index.html", "docs"),
        ("/404.html", "missing"),
        ("/app.js", "js"),
    ];
    let mut listed = serde_json::Map::new();
    for (path, body) in files {
        let target = dir.join(format!("a/site{path}"));
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(&target, body).unwrap();
        listed.insert(
            path.to_owned(),
            serde_json::json!({ "etag": format!("e{}", body.len()), "type": "text/html", "size": body.len() }),
        );
    }
    let assets = serde_json::json!({
        "binding": "ASSETS", "html_handling": "auto-trailing-slash",
        "not_found_handling": "404-page", "run_worker_first": ["/api/*"], "worker": true,
        "headers": "/app.js\n  X-Test: yes\n", "redirects": "/old /about 301\n",
        "files": listed,
    });
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, site) = (free(), free());
    let mut runtime = Runtime::from_env(&BTreeMap::from([
        ("OPNGW_JSON_VARS".to_owned(), "LIMITS".to_owned()),
        ("OPNGW_WORKFLOW_CLASS".to_owned(), "Checkout".to_owned()),
        ("OPNGW_IMAGES_BINDING".to_owned(), "IMAGES".to_owned()),
    ]));
    runtime.assets = Some(assets);
    let worker = Worker {
        name: "site".into(),
        port: site,
        dir: "w/site".into(),
        modules: modules(&dir.join("w/site"), "index.js").unwrap(),
        isolate: Isolate {
            main: "index.js".into(),
            compatibility_date: "2025-06-01".into(),
            compatibility_flags: Vec::new(),
            asleep: false,
        },
        text: BTreeMap::from([
            ("LIMITS".to_owned(), r#"{"max": 3}"#.to_owned()),
            ("OPNGW_INVOCATION_TOKEN".to_owned(), "s3cret".to_owned()),
        ]),
        bindings: BTreeMap::new(),
        network: "app-prod".into(),
        socket: "app-prod.sock".into(),
        namespaces: Vec::new(),
        objects: Vec::new(),
        runtime,
    };
    let config = render(&Host {
        workers: vec![worker],
        objects: false,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy())
    .replace(&quote(WORKERD_DATE), &quote("2025-06-01"));
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let send = |method: &'static str,
                path: &'static str,
                extra: &'static str,
                body: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", site))
            .await
            .ok()?;
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.0\r\nhost: x\r\n{extra}content-length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .ok()?;
        let mut out = Vec::new();
        let mut buffer = [0u8; 4096];
        loop {
            let n = stream.read(&mut buffer).await.ok()?;
            out.extend_from_slice(&buffer[..n]);
            let text = String::from_utf8_lossy(&out).into_owned();
            if let Some((head, body)) = text.split_once("\r\n\r\n") {
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                if body.len() >= length || n == 0 {
                    let status: u16 = head.split(' ').nth(1)?.parse().ok()?;
                    return Some((status, head.to_ascii_lowercase(), body.to_owned()));
                }
            }
            if n == 0 {
                return None;
            }
        }
    };
    let mut ready = false;
    for _ in 0..100 {
        if send("GET", "/", "", "").await.is_some() {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(ready, "workerd did not start");
    let get = |path: &'static str| send("GET", path, "", "");
    assert_eq!(get("/").await.unwrap().2, "home");
    assert_eq!(get("/about").await.unwrap().2, "about");
    let (status, head, _) = get("/about.html").await.unwrap();
    assert_eq!(status, 308);
    assert!(head.contains("location: /about"), "{head}");
    let (status, head, _) = get("/docs").await.unwrap();
    assert_eq!(
        (status, head.contains("location: /docs/")),
        (308, true),
        "{head}"
    );
    assert_eq!(get("/docs/").await.unwrap().2, "docs");
    let (status, head, _) = get("/old").await.unwrap();
    assert_eq!((status, head.contains("location: /about")), (301, true));
    let (_, head, body) = get("/app.js").await.unwrap();
    assert_eq!(body, "js");
    assert!(
        head.contains("x-test: yes") && head.contains("etag: \"e2\""),
        "{head}"
    );
    let (status, _, _) = send("GET", "/app.js", "if-none-match: \"e2\"\r\n", "")
        .await
        .unwrap();
    assert_eq!(status, 304);
    // Misses go to the Worker; run_worker_first sends /api/* there; the binding serves with
    // the not-found handling.
    assert_eq!(get("/nothing").await.unwrap().2, "worker /nothing 3");
    assert_eq!(
        get("/api/index.html").await.unwrap().2,
        "worker /api/index.html 3"
    );
    assert_eq!(get("/via-binding").await.unwrap().2, "about");
    assert_eq!(
        send("POST", "/about", "", "x").await.unwrap().2,
        "worker /about 3"
    );
    // No asset matches /img: the Worker answers with the Images pass-through binding.
    let (_, _, body) = get("/img").await.unwrap();
    let info: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        info,
        serde_json::json!({ "format": "image/png", "fileSize": 24, "width": 2, "height": 3, "same": true })
    );
    // The workflow class: the first call runs the step and sleeps, the replay completes.
    let (status, _, body) = send(
        "POST",
        "/.opngw/v1/workflow",
        "authorization: Bearer s3cret\r\ncontent-type: application/json\r\n",
        r#"{"version":1,"workflow":"checkout","instance":{"id":"i1","params":{"item":"book"},"created_at":"2026-12-05T00:00:00Z"}}"#,
    )
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        answer["steps"][0]["output"],
        serde_json::json!({ "item": "book", "limit": 3 })
    );
    assert_eq!(answer["next"]["kind"], "sleep");
    let (_, _, body) = send(
        "POST",
        "/.opngw/v1/workflow",
        "authorization: Bearer s3cret\r\ncontent-type: application/json\r\n",
        r#"{"version":1,"workflow":"checkout","instance":{"id":"i1","params":{"item":"book"},"created_at":"2026-12-05T00:00:00Z"},"steps":{"reserve":{"output":{"item":"book","limit":3}},"cool-off":{"output":null}}}"#,
    )
    .await
    .unwrap();
    let answer: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(answer["next"]["kind"], "complete", "{answer}");
    assert_eq!(answer["next"]["output"]["item"], "book");
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// opngw ADR-0122 addendum: what the runner provides itself — service binding RPC and named
/// entrypoints of the target, the Cache API, version metadata, rate limiting and Secrets Store
/// secrets — in a real workerd.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_runs_the_runtime_bindings_of_workers_projects() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };

    let dir = std::env::temp_dir().join(format!("opngw-workerd-runtime-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("w/api")).unwrap();
    std::fs::write(
        dir.join("w/api/index.js"),
        r#"import { WorkerEntrypoint } from "cloudflare:workers";
        export class Admin extends WorkerEntrypoint {
            add(a, b) { return a + b; }
            fail() { throw new RangeError("too far"); }
            fetch() { return new Response("admin fetch"); }
        }
        export default class extends WorkerEntrypoint {
            hello(name) { return { greeting: `hi ${name}`, at: new Date(0), bytes: new Uint8Array([1, 2]) }; }
            async fetch(request) {
                const url = new URL(request.url);
                const env = this.env;
                if (url.pathname === "/version") return Response.json(env.CF_VERSION_METADATA);
                if (url.pathname === "/limit") return Response.json(await env.LIMITER.limit({ key: "k" }));
                if (url.pathname === "/secret") return new Response(await env.API.get());
                const key = new Request("https://api.example.com/item");
                if (url.pathname === "/cache-put") {
                    await caches.default.put(key, new Response("cached", { headers: { "cache-control": "max-age=60", etag: '"v1"' } }));
                    await caches.default.put("https://api.example.com/private", new Response("p", { headers: { "cache-control": "private, max-age=60" } }));
                    await (await caches.open("other")).put(key, new Response("other", { headers: { "cache-control": "max-age=60" } }));
                    return new Response("ok");
                }
                if (url.pathname === "/cache-match") {
                    const hit = await caches.default.match(key);
                    const ranged = await caches.default.match(new Request(key, { headers: { range: "bytes=0-2" } }));
                    const named = await (await caches.open("other")).match(key);
                    const missing = await caches.default.match("https://api.example.com/private");
                    return Response.json({
                        hit: hit ? [await hit.text(), hit.headers.get("cf-cache-status")] : null,
                        range: ranged ? [ranged.status, await ranged.text()] : null,
                        named: named ? await named.text() : null,
                        private: missing === undefined,
                    });
                }
                if (url.pathname === "/cache-delete") {
                    return Response.json([await caches.default.delete(key), await caches.default.delete(key)]);
                }
                return new Response("default fetch");
            }
        }"#,
    )
    .unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, api) = (free(), free());
    let runtime = Runtime::from_env(&BTreeMap::from([
        (
            "OPNGW_VERSION_METADATA".to_owned(),
            "CF_VERSION_METADATA".to_owned(),
        ),
        (
            "OPNGW_VERSION_ID".to_owned(),
            "0193a5b8-0000-7000-8000-000000000001".to_owned(),
        ),
        (
            "OPNGW_VERSION_TIMESTAMP".to_owned(),
            "2026-12-05T10:00:00Z".to_owned(),
        ),
        (
            "OPNGW_RATELIMITS".to_owned(),
            r#"{"LIMITER":{"limit":2,"period":60,"namespace":"1001"}}"#.to_owned(),
        ),
        ("OPNGW_SECRETS_STORE".to_owned(), "API".to_owned()),
    ]));
    let worker = Worker {
        name: "api".into(),
        port: api,
        dir: "w/api".into(),
        modules: modules(&dir.join("w/api"), "index.js").unwrap(),
        isolate: Isolate {
            main: "index.js".into(),
            compatibility_date: "2025-06-01".into(),
            compatibility_flags: Vec::new(),
            asleep: false,
        },
        text: BTreeMap::from([("API".to_owned(), "s3cr3t".to_owned())]),
        bindings: BTreeMap::new(),
        network: "app-prod".into(),
        socket: "app-prod.sock".into(),
        namespaces: Vec::new(),
        objects: Vec::new(),
        runtime,
    };
    let config = render(&Host {
        workers: vec![worker],
        objects: false,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy())
    .replace(&quote(WORKERD_DATE), &quote("2025-06-01"));
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let send = |method: &'static str,
                path: &'static str,
                extra: &'static str,
                body: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", api))
            .await
            .ok()?;
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.0\r\nhost: x\r\n{extra}content-length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .ok()?;
        let mut out = Vec::new();
        stream.read_to_end(&mut out).await.ok()?;
        let text = String::from_utf8_lossy(&out).into_owned();
        let (head, body) = text.split_once("\r\n\r\n")?;
        let status: u16 = head.split(' ').nth(1)?.parse().ok()?;
        Some((status, body.to_owned()))
    };
    let mut ready = false;
    for _ in 0..100 {
        if send("GET", "/", "", "").await.is_some() {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(ready, "workerd did not start");
    let json = |body: &str| serde_json::from_str::<serde_json::Value>(body).unwrap();
    let get = |path: &'static str| send("GET", path, "", "");
    assert_eq!(
        json(&get("/version").await.unwrap().1),
        serde_json::json!({ "id": "0193a5b8-0000-7000-8000-000000000001", "tag": "", "timestamp": "2026-12-05T10:00:00Z" })
    );
    let limits: Vec<bool> = [
        get("/limit").await.unwrap().1,
        get("/limit").await.unwrap().1,
        get("/limit").await.unwrap().1,
    ]
    .iter()
    .map(|b| json(b)["success"].as_bool().unwrap())
    .collect();
    assert_eq!(limits, [true, true, false]);
    assert_eq!(get("/secret").await.unwrap().1, "s3cr3t");
    // The Cache API: stored, ranged, named caches apart, private never stored, delete once.
    assert_eq!(
        get("/cache-match").await.unwrap().1,
        r#"{"hit":null,"range":null,"named":null,"private":true}"#
    );
    assert_eq!(get("/cache-put").await.unwrap().1, "ok");
    assert_eq!(
        json(&get("/cache-match").await.unwrap().1),
        serde_json::json!({ "hit": ["cached", "HIT"], "range": [206, "cac"], "named": "other", "private": true })
    );
    assert_eq!(get("/cache-delete").await.unwrap().1, "[true,false]");
    // Service binding calls (the proxy sets x-opngw-caller and, for a named entrypoint,
    // x-opngw-entrypoint): RPC to the default export and to Admin, Admin's fetch.
    let rpc =
        "x-opngw-caller: app-1/production\r\nx-opngw-rpc: 1\r\ncontent-type: application/json\r\n";
    let (status, body) = send(
        "POST",
        "/.opngw/v1/rpc",
        rpc,
        r#"{"method":"hello","args":["ann"]}"#,
    )
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        json(&body),
        serde_json::json!({ "result": { "greeting": "hi ann", "at": { "$opngw": "date", "v": 0 }, "bytes": { "$opngw": "bytes", "v": "AQI=" } } })
    );
    let admin =
        "x-opngw-caller: app-1/production\r\nx-opngw-rpc: 1\r\nx-opngw-entrypoint: Admin\r\n";
    let (_, body) = send(
        "POST",
        "/.opngw/v1/rpc",
        admin,
        r#"{"method":"add","args":[2,3]}"#,
    )
    .await
    .unwrap();
    assert_eq!(json(&body), serde_json::json!({ "result": 5 }));
    let (_, body) = send(
        "POST",
        "/.opngw/v1/rpc",
        admin,
        r#"{"method":"fail","args":[]}"#,
    )
    .await
    .unwrap();
    assert_eq!(
        json(&body)["exception"],
        serde_json::json!({ "name": "RangeError", "message": "too far" })
    );
    let (_, body) = send(
        "POST",
        "/.opngw/v1/rpc",
        admin,
        r#"{"method":"fetch","args":[]}"#,
    )
    .await
    .unwrap();
    assert!(
        json(&body)["exception"]["message"]
            .as_str()
            .unwrap()
            .contains("does not implement")
    );
    let (_, body) = send(
        "GET",
        "/",
        "x-opngw-caller: app-1/production\r\nx-opngw-entrypoint: Admin\r\n",
        "",
    )
    .await
    .unwrap();
    assert_eq!(body, "admin fetch");
    // Without the proxy's caller header the path is the Worker's own.
    let (_, body) = send(
        "POST",
        "/.opngw/v1/rpc",
        "x-opngw-rpc: 1\r\n",
        r#"{"method":"hello"}"#,
    )
    .await
    .unwrap();
    assert_eq!(body, "default fetch");
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tail_consumers_get_their_own_tail_service_and_stay_out_of_env() {
    let mut shop = worker(
        "shop",
        8100,
        "app-prod",
        &[("tail-sink", "service"), ("cache", "sqlite")],
    );
    shop.runtime = Runtime::from_env(&BTreeMap::from([
        (
            "OPNGW_TAIL_CONSUMERS".to_owned(),
            "tail-sink,missing".to_owned(),
        ),
        ("OPNGW_SCRIPT_NAME".to_owned(), "shop".to_owned()),
    ]));
    let config = render(&Host {
        workers: vec![shop, worker("plain", 8101, "app-prod", &[])],
        objects: false,
        heap_mib: None,
    });
    let service = |name: &str| {
        config
            .lines()
            .find(|l| {
                l.trim_start()
                    .starts_with(&format!("(name = \"{name}\", worker"))
            })
            .unwrap()
            .to_owned()
    };
    assert!(!service("shop").contains("(name = \"tail-sink\", wrapped"));
    assert!(service("shop").contains("(name = \"cache\", wrapped"));
    assert!(service("opngw-tails-shop").contains("(name = \"tail-sink\", wrapped"));
    assert!(config.contains("(name = \"opngw-tails-shop\", worker = "));
    assert!(config.contains(
        "(name = \"opngw-tails-shop\", props = (json = \"{\\\"consumers\\\":[\\\"tail-sink\\\"],\\\"script\\\":\\\"shop\\\"}\"))"
    ), "{config}");
    assert!(!config.contains("opngw-tails-plain"));
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): a Worker's trace events reach its
/// tail consumer's `tail()` through the consumer's service binding (opngw ADR-0134); the test's
/// bindings proxy relays `/v1/service/tail-sink/…` to the consumer as the gateways would.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_feeds_tail_consumers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-tails-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for (name, code) in [
        (
            "shop",
            r#"export default {
                async fetch(request, env) {
                    console.log("hello", 1);
                    if (new URL(request.url).pathname === "/throw") throw new TypeError("boom");
                    return Response.json({ tail: "tail-sink" in env });
                },
                async scheduled(controller) { console.log("tick", controller.cron); },
            }"#,
        ),
        (
            "sink",
            r"const seen = [];
            export default {
                async tail(events) { seen.push(...events); },
                fetch() { return Response.json(seen); },
            }",
        ),
    ] {
        std::fs::create_dir_all(dir.join(format!("w/{name}"))).unwrap();
        std::fs::write(dir.join(format!("w/{name}/index.js")), code).unwrap();
    }
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
    std::fs::write(dir.join(BINDINGS_FILE), BINDINGS_JS).unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, shop_port, sink_port) = (free(), free(), free());
    // The bindings proxy: `/v1/service/tail-sink/<path>` goes to the sink with x-opngw-caller.
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let relayed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let seen_paths = relayed.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let seen_paths = seen_paths.clone();
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buffer = [0u8; 8192];
                let (head, mut body) = loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buffer[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break (
                            String::from_utf8_lossy(&data[..at]).into_owned(),
                            data[at + 4..].to_vec(),
                        );
                    }
                };
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while body.len() < length {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&buffer[..n]);
                }
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                seen_paths.lock().unwrap().push(path.clone());
                let target = path.strip_prefix("/v1/service/tail-sink").unwrap_or("/");
                let mut sink = tokio::net::TcpStream::connect(("127.0.0.1", sink_port))
                    .await
                    .unwrap();
                sink.write_all(
                    format!(
                        "POST {target} HTTP/1.0\r\nhost: sink\r\nx-opngw-caller: app-1/production\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
                sink.write_all(&body).await.unwrap();
                let mut answer = Vec::new();
                sink.read_to_end(&mut answer).await.unwrap();
                let status = String::from_utf8_lossy(&answer)
                    .split(' ')
                    .nth(1)
                    .unwrap_or("502")
                    .to_owned();
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let mut shop = worker("shop", shop_port, "app-prod", &[("tail-sink", "service")]);
    shop.runtime = Runtime::from_env(&BTreeMap::from([
        ("OPNGW_TAIL_CONSUMERS".to_owned(), "tail-sink".to_owned()),
        ("OPNGW_SCRIPT_NAME".to_owned(), "shop".to_owned()),
    ]));
    shop.text
        .insert("OPNGW_INVOCATION_TOKEN".into(), "t0ken".into());
    shop.isolate.compatibility_flags.clear();
    let mut sink = worker("sink", sink_port, "app-sink", &[]);
    sink.isolate.compatibility_flags.clear();
    let config = render(&Host {
        workers: vec![shop, sink],
        objects: false,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy());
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
    let send = |port: u16, method: &'static str, path: &'static str, extra: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        let body = if method == "POST" {
            r#"{"cron":"* * * * *","scheduled_time":1}"#
        } else {
            ""
        };
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.0\r\nhost: shop.example.com\r\n{extra}content-length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, b)| b.to_owned())
    };
    let mut ready = false;
    for _ in 0..100 {
        if send(sink_port, "GET", "/", "").await.is_some() {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(ready, "workerd did not start");
    assert_eq!(
        send(
            shop_port,
            "GET",
            "/",
            "authorization: Bearer user-secret\r\n"
        )
        .await
        .as_deref(),
        Some(r#"{"tail":false}"#)
    );
    let _ = send(shop_port, "GET", "/throw", "").await;
    let _ = send(
        shop_port,
        "POST",
        "/.opngw/v1/scheduled",
        "authorization: Bearer t0ken\r\ncontent-type: application/json\r\nx-opngw-event: {\"cron\":\"* * * * *\",\"scheduledTime\":1}\r\n",
    )
    .await;
    let mut events = serde_json::Value::Null;
    for _ in 0..100 {
        events = serde_json::from_str(&send(sink_port, "GET", "/", "").await.unwrap()).unwrap();
        if events.as_array().is_some_and(|e| e.len() >= 3) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let events = events.as_array().unwrap().clone();
    assert_eq!(events.len(), 3, "{events:?}");
    let fetched = events
        .iter()
        .find(|e| e["outcome"] == "ok" && e["event"].get("request").is_some())
        .unwrap();
    assert_eq!(fetched["scriptName"], "shop");
    assert_eq!(
        fetched["logs"][0]["message"],
        serde_json::json!(["hello", 1])
    );
    assert_eq!(fetched["event"]["request"]["method"], "GET");
    assert_eq!(
        fetched["event"]["request"]["headers"]["authorization"],
        "REDACTED"
    );
    assert_eq!(fetched["event"]["response"]["status"], 200);
    let failed = events.iter().find(|e| e["outcome"] == "exception").unwrap();
    assert_eq!(failed["exceptions"][0]["name"], "TypeError");
    assert_eq!(failed["exceptions"][0]["message"], "boom");
    let scheduled = events
        .iter()
        .find(|e| e["event"].get("cron").is_some())
        .unwrap();
    assert_eq!(
        scheduled["event"],
        serde_json::json!({ "cron": "* * * * *", "scheduledTime": 1 })
    );
    assert_eq!(
        scheduled["logs"][0]["message"],
        serde_json::json!(["tick", "* * * * *"])
    );
    assert!(!serde_json::to_string(&events).unwrap().contains("t0ken"));
    assert!(
        relayed
            .lock()
            .unwrap()
            .iter()
            .all(|p| p == "/v1/service/tail-sink/.opngw/v1/tail")
    );
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): Worker Loaders (opngw ADR-0135
/// §1) load Workers from code at run time; a loaded Worker gets only the `env` it is given, and
/// without its own `globalOutbound` it reaches what its parent reaches (public addresses only).
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_runs_worker_loaders() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-loaders-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("w/edge")).unwrap();
    std::fs::write(
        dir.join("w/edge/index.js"),
        r#"const code = (version) => ({
            compatibilityDate: "2025-06-01",
            mainModule: "main.js",
            modules: {
                "main.js": `import { add } from "./lib.js";
                export default { async fetch(request, env) {
                    const url = new URL(request.url);
                    if (url.pathname === "/private") {
                        try { await fetch("http://127.0.0.1:9/"); return new Response("reached"); }
                        catch { return new Response("refused"); }
                    }
                    return Response.json({ version: ${version}, sum: add(2, 3), env: Object.keys(env), greeting: env.GREETING ?? null });
                } }`,
                "lib.js": "export function add(a, b) { return a + b }",
            },
            env: { GREETING: "hi" },
        });
        export default {
            async fetch(request, env) {
                const url = new URL(request.url);
                const version = Number(url.searchParams.get("v") ?? 1);
                const worker = env.LOADER.get(`app-${version}`, () => code(version));
                const path = url.pathname === "/private" ? "/private" : "/";
                return worker.getEntrypoint().fetch(new Request(`http://loaded${path}`));
            },
        }"#,
    )
    .unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, edge) = (free(), free());
    let mut worker = worker("edge", edge, "app-prod", &[]);
    worker.isolate.compatibility_flags.clear();
    worker.runtime = Runtime::from_env(&BTreeMap::from([(
        "OPNGW_WORKER_LOADERS".to_owned(),
        "LOADER".to_owned(),
    )]));
    let host = Host {
        workers: vec![worker],
        objects: false,
        heap_mib: None,
    };
    assert!(host.experimental());
    let config = render(&host)
        .replace("*:", "127.0.0.1:")
        .replace(CONFIG_DIR, &dir.to_string_lossy());
    assert!(config.contains("(name = \"LOADER\", workerLoader = ())"));
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg("--experimental")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let get = |path: &'static str| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", edge))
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
    let mut body = None;
    for _ in 0..100 {
        body = get("/?v=1").await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(
        body.as_deref(),
        Some(r#"{"version":1,"sum":5,"env":["GREETING"],"greeting":"hi"}"#)
    );
    assert_eq!(
        get("/?v=2").await.as_deref(),
        Some(r#"{"version":2,"sum":5,"env":["GREETING"],"greeting":"hi"}"#)
    );
    assert_eq!(get("/private").await.as_deref(), Some("refused"));
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): a Durable Object class moved to
/// another application under another name keeps its objects when its namespace keeps the source's
/// unique key and the namespace's directory is copied over (opngw ADR-0134 §2): ids come from the
/// key, not from the class or the application.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_keeps_moved_objects_under_their_unique_key() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-objects-moved-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let key = unique_key("old-app", "production", "ChatRoom");
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    // One host per application, each with its own objects directory.
    let run = async |app: &str, class: &str, copy_from: Option<&std::path::Path>| -> String {
        let host_dir = dir.join(app);
        let objects = host_dir.join("objects");
        std::fs::create_dir_all(&objects).unwrap();
        if let Some(from) = copy_from {
            std::fs::create_dir_all(objects.join(&key)).unwrap();
            for file in std::fs::read_dir(from.join(&key)).unwrap().flatten() {
                std::fs::copy(file.path(), objects.join(&key).join(file.file_name())).unwrap();
            }
        }
        std::fs::create_dir_all(host_dir.join("w/chat")).unwrap();
        std::fs::write(
            host_dir.join("w/chat/index.js"),
            format!(
                r#"import {{ DurableObject }} from "cloudflare:workers";
                export class {class} extends DurableObject {{
                  async increment() {{
                    const n = ((await this.ctx.storage.get("n")) ?? 0) + 1;
                    await this.ctx.storage.put("n", n);
                    return n;
                  }}
                }}
                export default {{ async fetch(request, env) {{
                  return new Response(String(await env.rooms.getByName("lobby").increment()));
                }} }}"#
            ),
        )
        .unwrap();
        let (health, port) = (free(), free());
        let mut chat = worker("chat", port, "app-prod", &[]);
        chat.isolate.compatibility_flags.clear();
        chat.namespaces = vec![Namespace {
            class_name: class.into(),
            unique_key: key.clone(),
        }];
        chat.objects = vec![ObjectBinding {
            name: "rooms".into(),
            class_name: class.into(),
            service: "chat".into(),
        }];
        let config = render(&Host {
            workers: vec![chat],
            objects: true,
            heap_mib: None,
        })
        .replace("*:", "127.0.0.1:")
        .replace(CONFIG_DIR, &host_dir.to_string_lossy());
        std::fs::write(host_dir.join("config.capnp"), config).unwrap();
        let mut child = tokio::process::Command::new(&binary)
            .arg("serve")
            .arg(host_dir.join("config.capnp"))
            .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
            .arg(format!(
                "--directory-path={OBJECTS_SERVICE}={}",
                objects.display()
            ))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let get = || async move {
            let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
                .await
                .ok()?;
            stream
                .write_all(b"GET / HTTP/1.0\r\nhost: x\r\n\r\n")
                .await
                .ok()?;
            let mut out = String::new();
            stream.read_to_string(&mut out).await.ok()?;
            out.split_once("\r\n\r\n").map(|(_, body)| body.to_owned())
        };
        let mut last = None;
        for _ in 0..100 {
            last = get().await;
            if last.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        let second = get().await;
        child.kill().await.unwrap();
        let _ = child.wait().await;
        format!(
            "{} {}",
            last.unwrap_or_default(),
            second.unwrap_or_default()
        )
    };
    assert_eq!(run("old-app", "ChatRoom", None).await, "1 2");
    let old_objects = dir.join("old-app/objects");
    assert_eq!(run("new-app", "Room", Some(&old_objects)).await, "3 4");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn dispatch_namespaces_get_their_loader_and_outbound_entrypoint() {
    let mut w = worker(
        "edge",
        8080,
        "app-prod",
        &[("__dispatch_D", "kv\ndispatch-c")],
    );
    w.runtime = Runtime::from_env(&BTreeMap::from([(
        "OPNGW_DISPATCH".to_owned(),
        r#"{"D":{"kv":"__dispatch_D","namespace":"customers","parameters":["customer"]}}"#
            .to_owned(),
    )]));
    assert!(w.runtime.dispatch.is_some());
    let host = Host {
        workers: vec![w.clone()],
        objects: false,
        heap_mib: None,
    };
    assert!(host.experimental());
    let config = render(&host);
    assert!(config.contains("(name = \"OPNGW_DISPATCH_LOADER\", workerLoader = ())"));
    assert!(config.contains(
        "(name = \"OPNGW_DISPATCH_OUTBOUND\", service = (name = \"edge\", entrypoint = \"OpngwDispatchOutbound\"))"
    ));
    // A malformed description gives no dispatch namespace (and no loader).
    for bad in [
        r#"{"D":{"namespace":"customers"}}"#,
        r#"{"D":{"kv":"x y","namespace":"customers"}}"#,
        r#"{"D":{"kv":"k","namespace":"c","parameters":[1]}}"#,
        "{}",
    ] {
        let runtime = Runtime::from_env(&BTreeMap::from([(
            "OPNGW_DISPATCH".to_owned(),
            bad.to_owned(),
        )]));
        assert!(runtime.dispatch.is_none(), "{bad}");
    }
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): dispatch namespaces (opngw
/// ADR-0135 §2). User Workers uploaded into the namespace's KV namespace run through
/// `env.DISPATCHER.get(name)` (fetch and RPC), a new upload is picked up at once, an unknown name
/// fails with Cloudflare's message, `limits.subRequests` is enforced, and every subrequest reaches
/// the outbound Worker with its URL and the call's declared parameters in its env; the bindings
/// behind the namespace stay out of the dispatch Worker's env.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_runs_dispatch_namespaces() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-dispatch-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for (name, code) in [
        (
            "edge",
            r#"export default {
                async fetch(request, env) {
                    const url = new URL(request.url);
                    const name = url.pathname.slice(1);
                    if (name === "env") return Response.json(Object.keys(env).sort());
                    try {
                        const worker = env.DISPATCHER.get(name, {}, {
                            limits: { subRequests: Number(url.searchParams.get("limit") ?? 5) },
                            outbound: { customer: name, undeclared: "x" },
                        });
                        if (url.searchParams.has("rpc")) return Response.json(await worker.add(2, 3));
                        return await worker.fetch("https://user.example/" + name);
                    } catch (error) {
                        return new Response(error.message, { status: 500 });
                    }
                },
            }"#,
        ),
        (
            "egress",
            r#"export default {
                async fetch(request, env) {
                    return Response.json({
                        url: request.url,
                        customer: env.customer ?? null,
                        undeclared: env.undeclared ?? null,
                        caller: request.headers.get("x-opngw-caller"),
                    });
                },
            }"#,
        ),
    ] {
        std::fs::create_dir_all(dir.join(format!("w/{name}"))).unwrap();
        std::fs::write(dir.join(format!("w/{name}/index.js")), code).unwrap();
    }
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
    std::fs::write(dir.join(BINDINGS_FILE), BINDINGS_JS).unwrap();
    // The namespace's KV values as the control plane's upload writes them.
    let alpha = |version: u32| {
        serde_json::json!({
            "modules": [
                { "name": "main.js", "type": "esm", "content": format!(
                    "import {{ greeting }} from \"./lib/greet.js\";
                    import data from \"./data.json\";
                    export default {{ async fetch(request, env) {{
                        const upstream = await (await fetch(\"https://api.example.com/x?y=1\")).json();
                        return Response.json({{ version: {version}, greeting: greeting(env.WHO), data, url: request.url, upstream, env: Object.keys(env) }});
                    }} }}") },
                { "name": "lib/greet.js", "type": "esm", "content": "export const greeting = (who) => `hi ${who}`;" },
                { "name": "data.json", "type": "json", "content": "{\"n\":1}" },
            ],
            "vars": { "WHO": "alice" },
        })
        .to_string()
    };
    let beta = serde_json::json!({
        "modules": [{ "name": "beta.js", "type": "esm", "content":
            "import { WorkerEntrypoint } from \"cloudflare:workers\";
            export default class extends WorkerEntrypoint {
                async add(a, b) { await fetch(\"https://api.example.com/add\"); return a + b + Number(this.env.BASE); }
                fetch() { return new Response(\"beta\"); }
            }" }],
        "vars": { "BASE": 10 },
    })
    .to_string();
    let head = |etag: &str, main: &str, parts: usize| {
        serde_json::json!({ "etag": etag, "main_module": main, "compatibility_date": "2025-06-01", "compatibility_flags": [], "parts": parts })
            .to_string()
    };
    let values = std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::<String, String>::new()));
    {
        let code = alpha(1);
        let (first, second) = code.split_at(code.len() / 2);
        let mut v = values.lock().unwrap();
        v.insert("scripts/alpha".into(), head("e1", "main.js", 2));
        v.insert("code/alpha/e1/0".into(), first.to_owned());
        v.insert("code/alpha/e1/1".into(), second.to_owned());
        v.insert("scripts/beta".into(), head("b1", "beta.js", 1));
        v.insert("code/beta/b1/0".into(), beta);
    }
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, edge_port, egress_port) = (free(), free(), free());
    // The bindings proxy: KV reads from `values`, `/v1/service/egress/<path>` relayed to the
    // egress Worker with x-opngw-caller, as the gateways do.
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let store = values.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let store = store.clone();
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buffer = [0u8; 8192];
                let head = loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buffer[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break String::from_utf8_lossy(&data[..at]).into_owned();
                    }
                };
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                if let Some(key) = path.strip_prefix("/v1/kv/dispatch-customers/values/") {
                    let key = key
                        .split('?')
                        .next()
                        .unwrap_or_default()
                        .replace("%2F", "/");
                    let value = store.lock().unwrap().get(&key).cloned();
                    let answer = if let Some(v) = value {
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{v}",
                            v.len()
                        )
                    } else {
                        let body = r#"{"error":{"code":"key_not_found","message":"no such key"}}"#;
                        format!(
                            "HTTP/1.1 404 Not Found\r\nx-opngw-error: key_not_found\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                            body.len()
                        )
                    };
                    let _ = stream.write_all(answer.as_bytes()).await;
                    return;
                }
                let Some(target) = path.strip_prefix("/v1/service/egress") else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                        .await;
                    return;
                };
                let headers: Vec<&str> = head
                    .lines()
                    .skip(1)
                    .filter(|l| {
                        let name = l.split(':').next().unwrap_or_default().to_ascii_lowercase();
                        ![
                            "host",
                            "connection",
                            "x-opngw-caller",
                            "content-length",
                            "transfer-encoding",
                        ]
                        .contains(&name.as_str())
                    })
                    .collect();
                let mut egress = tokio::net::TcpStream::connect(("127.0.0.1", egress_port))
                    .await
                    .unwrap();
                egress
                    .write_all(
                        format!(
                            "GET {} HTTP/1.0\r\nhost: egress\r\nx-opngw-caller: app-1/production\r\n{}\r\ncontent-length: 0\r\n\r\n",
                            if target.is_empty() { "/" } else { target },
                            headers.join("\r\n")
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                let mut answer = Vec::new();
                egress.read_to_end(&mut answer).await.unwrap();
                let _ = stream.write_all(&answer).await;
            });
        }
    });
    let mut edge = worker(
        "edge",
        edge_port,
        "app-prod",
        &[
            ("__dispatch_DISPATCHER", "kv\ndispatch-customers"),
            ("dispatch-outbound-egress", "service\negress"),
        ],
    );
    edge.isolate.compatibility_flags.clear();
    edge.runtime = Runtime::from_env(&BTreeMap::from([(
        "OPNGW_DISPATCH".to_owned(),
        r#"{"DISPATCHER":{"kv":"__dispatch_DISPATCHER","namespace":"customers","outbound":"dispatch-outbound-egress","parameters":["customer"]}}"#.to_owned(),
    )]));
    let mut egress = worker("egress", egress_port, "app-egress", &[]);
    egress.isolate.compatibility_flags.clear();
    let host = Host {
        workers: vec![edge, egress],
        objects: false,
        heap_mib: None,
    };
    assert!(host.experimental());
    let config = render(&host)
        .replace("*:", "127.0.0.1:")
        .replace(CONFIG_DIR, &dir.to_string_lossy());
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg("--experimental")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .arg(format!(
            "--external-addr=opngw-bindings-app-prod=unix:{}",
            socket.display()
        ))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let get = |path: String| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", edge_port))
            .await
            .ok()?;
        stream
            .write_all(format!("GET {path} HTTP/1.0\r\nhost: edge\r\n\r\n").as_bytes())
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, body)| body.to_owned())
    };
    let mut body = None;
    for _ in 0..100 {
        body = get("/env".into()).await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(body.as_deref(), Some(r#"["DISPATCHER","NAME"]"#));
    let answer: serde_json::Value =
        serde_json::from_str(&get("/alpha".into()).await.unwrap()).unwrap();
    assert_eq!(answer["version"], 1, "{answer}");
    assert_eq!(answer["greeting"], "hi alice");
    assert_eq!(answer["data"], serde_json::json!({ "n": 1 }));
    assert_eq!(answer["url"], "https://user.example/alpha");
    assert_eq!(answer["env"], serde_json::json!(["WHO"]));
    assert_eq!(
        answer["upstream"],
        serde_json::json!({
            "url": "https://api.example.com/x?y=1",
            "customer": "alpha",
            "undeclared": null,
            "caller": null,
        })
    );
    // A new upload (a new etag) is picked up at once.
    {
        let mut v = values.lock().unwrap();
        v.insert("scripts/alpha".into(), head("e2", "main.js", 1));
        v.insert("code/alpha/e2/0".into(), alpha(2));
    }
    let answer: serde_json::Value =
        serde_json::from_str(&get("/alpha".into()).await.unwrap()).unwrap();
    assert_eq!(answer["version"], 2, "{answer}");
    assert_eq!(
        get("/alpha?limit=0".into()).await.as_deref(),
        Some("Too many subrequests.")
    );
    assert_eq!(get("/beta?rpc".into()).await.as_deref(), Some("15"));
    assert_eq!(
        get("/beta?rpc&limit=0".into()).await.as_deref(),
        Some("Too many subrequests.")
    );
    assert_eq!(
        get("/nobody".into()).await.as_deref(),
        Some("Worker not found.")
    );
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): pipelines (opngw ADR-0136 §1).
/// `env.CLICKS.send(records)` sends them to the pipeline's hidden queue; a batch of that queue
/// becomes one gzip NDJSON file in the hidden bucket, partitioned by the first message's time,
/// without reaching the Worker's own `queue()`; a failed write retries the batch; the queue and
/// bucket bindings stay out of `env`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_writes_pipeline_batches_into_the_bucket() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-pipelines-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("w/shop")).unwrap();
    std::fs::write(
        dir.join("w/shop/index.js"),
        r#"let queued = 0;
        export default {
            async fetch(request, env) {
                const url = new URL(request.url);
                if (url.pathname === "/send") {
                    await env.CLICKS.send([{ page: "/", n: 1 }, { page: "/é", n: 2 }]);
                    return new Response("sent");
                }
                if (url.pathname === "/bad") {
                    try { await env.CLICKS.send([1]); return new Response("sent"); }
                    catch (error) { return new Response(error.message); }
                }
                return Response.json({ env: Object.keys(env).sort(), queued });
            },
            async queue(batch) { queued += batch.messages.length; },
        }"#,
    )
    .unwrap();
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
    std::fs::write(dir.join(BINDINGS_FILE), BINDINGS_JS).unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, port) = (free(), free());
    // The bindings proxy: the queue's sends and the bucket's writes are recorded.
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let written = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, Vec<u8>)>::new()));
    let fail = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (sent_by, written_by, failing) = (sent.clone(), written.clone(), fail.clone());
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (sent, written, fail) = (sent_by.clone(), written_by.clone(), failing.clone());
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buffer = [0u8; 8192];
                let (head, mut body) = loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buffer[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break (
                            String::from_utf8_lossy(&data[..at]).into_owned(),
                            data[at + 4..].to_vec(),
                        );
                    }
                };
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while body.len() < length {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&buffer[..n]);
                }
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let answer = if path == "/v1/queue/pipeline-clicks/messages" {
                    let messages: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let n = messages["messages"].as_array().map_or(0, Vec::len);
                    sent.lock()
                        .unwrap()
                        .extend(messages["messages"].as_array().cloned().unwrap_or_default());
                    serde_json::json!({ "ids": (0..n).map(|i| format!("m{i}")).collect::<Vec<_>>() }).to_string()
                } else if let Some(key) = path.strip_prefix("/v1/buckets/pipelines/objects/") {
                    if fail.load(std::sync::atomic::Ordering::SeqCst) {
                        let _ = stream
                            .write_all(b"HTTP/1.1 503 Unavailable\r\nx-opngw-error: unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                            .await;
                        return;
                    }
                    let key = key.replace("%3D", "=");
                    written.lock().unwrap().push((key.clone(), body.clone()));
                    serde_json::json!({ "key": key, "size": body.len(), "etag": "\"e\"" })
                        .to_string()
                } else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                        .await;
                    return;
                };
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                            answer.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let mut shop = worker(
        "shop",
        port,
        "app-prod",
        &[
            ("__pipeline_CLICKS", "queue\npipeline-clicks"),
            ("__pipelines", "bucket\npipelines"),
        ],
    );
    shop.isolate.compatibility_flags.clear();
    shop.text
        .insert("OPNGW_INVOCATION_TOKEN".into(), "t0ken".into());
    shop.runtime = Runtime::from_env(&BTreeMap::from([(
        "OPNGW_PIPELINES".to_owned(),
        r#"{"CLICKS":{"queue":"__pipeline_CLICKS","resource":"pipeline-clicks","pipeline":"clicks","bucket":"__pipelines"}}"#.to_owned(),
    )]));
    assert!(shop.runtime.pipelines.is_some());
    let config = render(&Host {
        workers: vec![shop],
        objects: false,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy());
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
    let call = |method: &'static str, path: &'static str, body: String| async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        stream
            .write_all(
                format!(
                    "{method} {path} HTTP/1.0\r\nhost: shop\r\nauthorization: Bearer t0ken\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, b)| b.to_owned())
    };
    let mut body = None;
    for _ in 0..100 {
        body = call("GET", "/", String::new()).await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert_eq!(
        body.as_deref(),
        Some(r#"{"env":["CLICKS","NAME","OPNGW_INVOCATION_TOKEN"],"queued":0}"#)
    );
    assert_eq!(
        call("GET", "/send", String::new()).await.as_deref(),
        Some("sent")
    );
    assert_eq!(
        call("GET", "/bad", String::new()).await.as_deref(),
        Some("a record is a JSON object")
    );
    let messages = sent.lock().unwrap().clone();
    assert_eq!(
        messages,
        vec![
            serde_json::json!({ "body": { "page": "/", "n": 1 }, "content_type": "json" }),
            serde_json::json!({ "body": { "page": "/é", "n": 2 }, "content_type": "json" }),
        ]
    );
    // The runner delivers the batch as it delivers any queue's.
    let batch = serde_json::json!({
        "version": 1,
        "queue": "pipeline-clicks",
        "messages": messages.iter().enumerate().map(|(i, m)| serde_json::json!({
            "id": format!("m{i}"), "timestamp": 1_765_000_000_000_u64 + i as u64, "attempts": 1,
            "body": m["body"], "content_type": "json",
        })).collect::<Vec<_>>(),
    })
    .to_string();
    fail.store(true, std::sync::atomic::Ordering::SeqCst);
    let answer: serde_json::Value = serde_json::from_str(
        &call("POST", "/.opngw/v1/queue", batch.clone())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(answer["ack"], serde_json::json!([]));
    assert_eq!(
        answer["retry"],
        serde_json::json!([{ "id": "m0" }, { "id": "m1" }])
    );
    fail.store(false, std::sync::atomic::Ordering::SeqCst);
    let answer: serde_json::Value =
        serde_json::from_str(&call("POST", "/.opngw/v1/queue", batch).await.unwrap()).unwrap();
    assert_eq!(
        answer,
        serde_json::json!({ "ack": ["m0", "m1"], "retry": [] })
    );
    let files = written.lock().unwrap().clone();
    assert_eq!(files.len(), 1);
    assert_eq!(
        files[0].0,
        "clicks/dt=2025-12-06/hr=05/1765000000000-m0.json.gz"
    );
    let mut gunzip = std::process::Command::new("gzip")
        .arg("-dc")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write as _;
        gunzip.stdin.take().unwrap().write_all(&files[0].1).unwrap();
    }
    let text = String::from_utf8(gunzip.wait_with_output().unwrap().stdout).unwrap();
    assert_eq!(
        text,
        "{\"n\":1,\"page\":\"/\"}\n{\"n\":2,\"page\":\"/é\"}\n"
    );
    // The Worker's own queue() saw nothing of it.
    assert_eq!(
        call("GET", "/", String::new()).await.as_deref(),
        Some(r#"{"env":["CLICKS","NAME","OPNGW_INVOCATION_TOKEN"],"queued":0}"#)
    );
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A real workerd (`OPNGW_TEST_WORKERD=<path to the binary>`): a Durable Object class with a
/// container (opngw ADR-0136 §2) gets `ctx.container`, whose calls reach the bindings proxy as
/// `/v1/containers/{class}/{id}/…` with the class's settings; `getTcpPort(port).fetch()` goes to
/// the container's port, a port that does not answer throws; the proxy's binding stays out of
/// the object's `env`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_gives_container_classes_ctx_container() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-containers-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let objects = dir.join("objects");
    std::fs::create_dir_all(&objects).unwrap();
    std::fs::create_dir_all(dir.join("w/box")).unwrap();
    std::fs::write(
        dir.join("w/box/index.js"),
        r#"import { DurableObject } from "cloudflare:workers";
        export class Box extends DurableObject {
          async fetch(request) {
            const c = this.ctx.container;
            const steps = [c.running];
            c.start({ env: { A: "1" }, entrypoint: ["serve", "--port", "8080"] });
            steps.push(c.running);
            const answer = await (await c.getTcpPort(8080).fetch("http://container/x?y=1")).text();
            let refused;
            try { await c.getTcpPort(9).fetch("http://container/"); } catch (e) { refused = e.message; }
            const monitored = c.monitor();
            await c.destroy();
            let exit;
            try { await monitored; exit = "ok"; } catch (e) { exit = e.message; }
            let connect;
            try { c.getTcpPort(8080).connect(); } catch (e) { connect = e.message; }
            this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS t (v)");
            return Response.json({ steps, answer, refused, exit, connect, running: c.running, env: Object.keys(this.env).sort(), id: this.ctx.id.toString().length });
          }
        }
        export default { fetch(request, env) { return env.BOX.getByName("one").fetch(request); } };"#,
    )
    .unwrap();
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
    std::fs::write(dir.join(BINDINGS_FILE), BINDINGS_JS).unwrap();
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, port) = (free(), free());
    // The bindings proxy, as the runner's containers would answer.
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(String, String, String)>::new()));
    let seen = calls.clone();
    tokio::spawn(async move {
        let destroyed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        while let Ok((mut stream, _)) = listener.accept().await {
            let (seen, destroyed) = (seen.clone(), destroyed.clone());
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buffer = [0u8; 8192];
                let (head, mut body) = loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buffer[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break (
                            String::from_utf8_lossy(&data[..at]).into_owned(),
                            data[at + 4..].to_vec(),
                        );
                    }
                };
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while body.len() < length {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&buffer[..n]);
                }
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let settings = head
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("x-opngw-container-settings")
                            .then(|| v.trim().to_owned())
                    })
                    .unwrap_or_default();
                let rest = path.strip_prefix("/v1/containers/Box/").unwrap_or_default();
                let op = rest.split_once('/').map_or("", |(_, op)| op).to_owned();
                seen.lock().unwrap().push((
                    op.clone(),
                    String::from_utf8_lossy(&body).into_owned(),
                    settings.clone(),
                ));
                let (status, extra, answer) = match op.as_str() {
                    "start" => (200, "", r#"{"running":true}"#.to_owned()),
                    "monitor" => {
                        if destroyed.load(std::sync::atomic::Ordering::SeqCst) {
                            (200, "", r#"{"running":false,"exit_code":0}"#.to_owned())
                        } else {
                            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            (200, "", r#"{"running":true,"exit_code":null}"#.to_owned())
                        }
                    }
                    "destroy" => {
                        destroyed.store(true, std::sync::atomic::Ordering::SeqCst);
                        (200, "", "{}".to_owned())
                    }
                    "ports/8080/x?y=1" => (
                        200,
                        "",
                        format!("port 8080 {}", settings.contains("example/app:1")),
                    ),
                    _ => (
                        502,
                        "x-opngw-container-error: not_listening\r\n",
                        "refused".to_owned(),
                    ),
                };
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} X\r\n{extra}content-length: {}\r\nconnection: close\r\n\r\n{answer}",
                            answer.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let boxes = ObjectBinding {
        name: "BOX".into(),
        class_name: "Box".into(),
        service: "box".into(),
    };
    let mut w = worker("box", port, "app-prod", &[]);
    w.isolate.compatibility_flags.clear();
    w.namespaces = vec![Namespace {
        class_name: "Box".into(),
        unique_key: unique_key("app-1", "production", "Box"),
    }];
    w.objects = vec![boxes];
    w.runtime = Runtime::from_env(&BTreeMap::from([(
        "OPNGW_CONTAINERS".to_owned(),
        r#"{"Box":{"image":"example/app:1","instance_type":"lite","memory_mib":256,"cpu_millis":62,"max_instances":2}}"#.to_owned(),
    )]));
    assert!(w.runtime.containers.is_some());
    let entry = entry_module("index.js", &w.runtime);
    assert!(entry.contains("export const Box = containerClass(main[\"Box\"], \"Box\");"));
    let config = render(&Host {
        workers: vec![w],
        objects: true,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy());
    assert!(config.contains("(name = \"OPNGW_CONTAINERS_RPC\", service = "));
    std::fs::write(dir.join("config.capnp"), config).unwrap();
    let mut child = tokio::process::Command::new(binary)
        .arg("serve")
        .arg(dir.join("config.capnp"))
        .arg(format!("--socket-addr=opngw-health=127.0.0.1:{health}"))
        .arg(format!(
            "--directory-path={OBJECTS_SERVICE}={}",
            objects.display()
        ))
        .arg(format!(
            "--external-addr=opngw-bindings-app-prod=unix:{}",
            socket.display()
        ))
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let get = || async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        stream
            .write_all(b"GET / HTTP/1.0\r\nhost: box\r\n\r\n")
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, b)| b.to_owned())
    };
    let mut body = None;
    for _ in 0..100 {
        body = get().await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let answer: serde_json::Value = serde_json::from_str(body.as_deref().unwrap_or("null"))
        .unwrap_or_else(|_| panic!("{body:?}"));
    assert_eq!(
        answer,
        serde_json::json!({
            "steps": [false, true],
            "answer": "port 8080 true",
            "refused": "the container is not listening on port 9: refused",
            "exit": "ok",
            "connect": "connect() to a container port is not supported on opngw (ADR-0136 §2)",
            "running": false,
            "env": ["BOX", "NAME"],
            "id": 64,
        })
    );
    let calls = calls.lock().unwrap().clone();
    let start = calls.iter().find(|(op, _, _)| op == "start").unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&start.1).unwrap(),
        serde_json::json!({ "env": { "A": "1" }, "entrypoint": ["serve", "--port", "8080"], "enableInternet": true })
    );
    assert!(start.2.contains("\"max_instances\":2"));
    assert!(calls.iter().any(|(op, _, _)| op == "destroy"));
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

/// A Next.js cache to populate (opngw ADR-0122 addendum 2026-12-07): before the first request
/// the entry module writes the missing keys from the populate disk, keeps a key the app already
/// wrote, and keeps the disk's binding out of the Worker's `env`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn workerd_populates_an_open_next_cache_before_the_first_request() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Some(binary) = std::env::var_os("OPNGW_TEST_WORKERD") else {
        eprintln!("skipped: set OPNGW_TEST_WORKERD to a workerd binary");
        return;
    };
    let dir = std::env::temp_dir().join(format!("opngw-workerd-populate-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("w/site")).unwrap();
    std::fs::create_dir_all(dir.join("p/site")).unwrap();
    std::fs::write(
        dir.join("w/site/index.js"),
        "export default { fetch(request, env) { return Response.json(Object.keys(env).sort()); } };",
    )
    .unwrap();
    std::fs::write(dir.join(CLOUDFLARE_FILE), CLOUDFLARE_JS).unwrap();
    std::fs::write(dir.join(BINDINGS_FILE), BINDINGS_JS).unwrap();
    std::fs::write(dir.join("p/site/0"), "build copy of a").unwrap();
    std::fs::write(dir.join("p/site/1"), "build copy of b").unwrap();
    let (a, b) = (
        "incremental-cache/B1/aaa.cache",
        "incremental-cache/B1/bbb.cache",
    );
    let values = std::sync::Arc::new(std::sync::Mutex::new(BTreeMap::from([(
        a.to_owned(),
        "revalidated".to_owned(),
    )])));
    // The bindings proxy: KV keys and values of the namespace `site-cache`.
    let socket = dir.join("app-prod.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let store = values.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let store = store.clone();
            tokio::spawn(async move {
                let mut data = Vec::new();
                let mut buffer = [0u8; 8192];
                let (head, at) = loop {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    data.extend_from_slice(&buffer[..n]);
                    if let Some(at) = data.windows(4).position(|w| w == b"\r\n\r\n") {
                        break (String::from_utf8_lossy(&data[..at]).into_owned(), at + 4);
                    }
                };
                let length: usize = head
                    .lines()
                    .find_map(|l| {
                        let (name, value) = l.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().ok())?
                    })
                    .unwrap_or(0);
                while data.len() < at + length {
                    let n = stream.read(&mut buffer).await.unwrap_or(0);
                    if n == 0 {
                        break;
                    }
                    data.extend_from_slice(&buffer[..n]);
                }
                let body = String::from_utf8_lossy(&data[at..]).into_owned();
                let mut parts = head.split(' ');
                let (method, path) = (
                    parts.next().unwrap_or_default().to_owned(),
                    parts.next().unwrap_or_default().to_owned(),
                );
                let answer = if let Some(query) = path.strip_prefix("/v1/kv/site-cache/keys") {
                    let prefix = query
                        .trim_start_matches('?')
                        .split('&')
                        .find_map(|p| p.strip_prefix("prefix="))
                        .unwrap_or_default()
                        .replace("%2F", "/");
                    let keys: Vec<serde_json::Value> = store
                        .lock()
                        .unwrap()
                        .keys()
                        .filter(|k| k.starts_with(&prefix))
                        .map(|k| serde_json::json!({ "name": k }))
                        .collect();
                    serde_json::json!({ "keys": keys, "list_complete": true }).to_string()
                } else if let Some(key) = path.strip_prefix("/v1/kv/site-cache/values/")
                    && method == "PUT"
                {
                    let key = key
                        .split('?')
                        .next()
                        .unwrap_or_default()
                        .replace("%2F", "/");
                    store.lock().unwrap().insert(key, body);
                    String::new()
                } else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                        .await;
                    return;
                };
                let _ = stream
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
                            answer.len()
                        )
                        .as_bytes(),
                    )
                    .await;
            });
        }
    });
    let free = || {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    };
    let (health, port) = (free(), free());
    let mut site = worker("site", port, "app-prod", &[("CACHE", "kv\nsite-cache")]);
    site.runtime.populate = Some(serde_json::json!({
        "kv": { "binding": "CACHE", "entries": [{ "key": a, "file": "0" }, { "key": b, "file": "1" }] },
    }));
    let config = render(&Host {
        workers: vec![site],
        objects: false,
        heap_mib: None,
    })
    .replace("*:", "127.0.0.1:")
    .replace(CONFIG_DIR, &dir.to_string_lossy());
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
    let get = || async move {
        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .ok()?;
        stream
            .write_all(b"GET / HTTP/1.0\r\nhost: site\r\n\r\n")
            .await
            .ok()?;
        let mut out = String::new();
        stream.read_to_string(&mut out).await.ok()?;
        out.split_once("\r\n\r\n").map(|(_, body)| body.to_owned())
    };
    let mut body = None;
    for _ in 0..100 {
        body = get().await;
        if body.is_some() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    let env: Vec<String> = serde_json::from_str(&body.expect("workerd did not start")).unwrap();
    assert!(env.contains(&"CACHE".to_owned()), "{env:?}");
    assert!(
        !env.iter().any(|k| k.starts_with("OPNGW_POPULATE")),
        "{env:?}"
    );
    let stored = values.lock().unwrap().clone();
    assert_eq!(stored[a], "revalidated");
    assert_eq!(stored[b], "build copy of b");
    child.kill().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}
