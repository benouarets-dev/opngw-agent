use super::*;

fn worker(socket: &str) -> Worker {
    Worker {
        name: "shop-edge".into(),
        port: 8100,
        dir: "w/shop-edge".into(),
        modules: vec![Module {
            name: "index.js".into(),
            kind: ModuleKind::Es,
        }],
        isolate: Isolate {
            main: "index.js".into(),
            compatibility_date: "2026-11-01".into(),
            compatibility_flags: Vec::new(),
            asleep: false,
        },
        text: BTreeMap::new(),
        bindings: BTreeMap::from([("db".to_owned(), "sqlite".to_owned())]),
        network: "dev".into(),
        socket: socket.into(),
        namespaces: vec![Namespace {
            class_name: "Room".into(),
            unique_key: unique_key("dev", "dev", "Room"),
        }],
        objects: Vec::new(),
        runtime: Runtime {
            assets: Some(serde_json::json!({ "files": {} })),
            ..Runtime::default()
        },
    }
}

#[test]
fn the_container_layout_is_the_default() {
    let host = Host {
        workers: vec![worker("app-prod.sock")],
        objects: true,
        heap_mib: None,
    };
    assert_eq!(render(&host), render_with(&host, &Layout::default()));
    let config = render(&host);
    assert!(config.contains("address = \"unix:/run/opngw-bindings/app-prod.sock\""));
    assert!(config.contains("(name = \"shop-edge\", address = \"*:8100\""));
    assert!(config.contains("(name = \"opngw-health\", address = \"*:8080\""));
    assert!(config.contains("allow = [\"public\"]"));
    assert!(config.contains("path = \"/var/lib/opngw-objects\""));
    assert!(config.contains("path = \"/etc/opngw-workerd/a/shop-edge\""));
}

#[test]
fn a_local_layout_uses_loopback_and_its_directory() {
    let host = Host {
        workers: vec![worker("127.0.0.1:41234")],
        objects: true,
        heap_mib: None,
    };
    let config = render_with(
        &host,
        &Layout::local(Path::new("/home/dev/shop/.opngw/dev")),
    );
    assert!(
        config.contains(
            "(name = \"opngw-bindings-dev\", external = (address = \"127.0.0.1:41234\", http = ()))"
        ),
        "{config}"
    );
    assert!(config.contains("(name = \"shop-edge\", address = \"127.0.0.1:8100\""));
    assert!(!config.contains("opngw-health"));
    assert!(config.contains("allow = [\"public\", \"private\", \"local\", \"network\", \"unix\"]"));
    assert!(config.contains("path = \"/home/dev/shop/.opngw/dev/objects\""));
    assert!(config.contains("path = \"/home/dev/shop/.opngw/dev/assets/shop-edge\""));
    assert!(config.contains("esModule = embed \"opngw-bindings.js\""));
}

#[test]
fn the_vendored_modules_are_embedded() {
    assert!(BINDINGS_JS.contains("export"));
    assert!(CLOUDFLARE_JS.contains("export"));
    assert!(entry_module("index.js", &Runtime::default()).contains("\"./index.js\""));
}

/// The Cloudflare module's entrypoints call into the vendored SDK module, so each one it exports
/// must exist there (a stale vendored module fails at isolate start instead).
#[test]
fn the_vendored_bindings_module_has_every_entrypoint() {
    for kind in [
        "images",
        "browser",
        "stream",
        "media",
        "realtime",
        "analytics_engine",
    ] {
        assert!(BINDINGS_JS.contains(&format!("function {kind}(")), "{kind}");
    }
}

/// Every binding kind of `OPNGW_BINDINGS` is a wrapped binding whose entrypoint the Cloudflare
/// module exports; a missing one stops the whole host ("Entrypoint is not a function").
#[test]
fn every_binding_kind_has_an_entrypoint() {
    for kind in [
        "sqlite",
        "bucket",
        "service",
        "kv",
        "queue",
        "workflow",
        "durable_object",
        "postgres",
        "email",
        "vectorize",
        "browser",
        "images",
        "stream",
        "media",
        "realtime",
        "analytics_engine",
    ] {
        assert!(
            CLOUDFLARE_JS.contains(&format!("export function {kind}(")),
            "{kind}"
        );
    }
}

/// workerd warns at every start about a `nodejs_compat` its compatibility date implies.
#[test]
fn implied_nodejs_compat_is_left_out() {
    let isolate = |date: &str| Isolate {
        main: "index.js".into(),
        compatibility_date: date.into(),
        compatibility_flags: vec![
            "nodejs_compat".into(),
            "global_fetch_strictly_public".into(),
        ],
        asleep: false,
    };
    assert_eq!(
        isolate("2026-11-01").flags().collect::<Vec<_>>(),
        ["global_fetch_strictly_public"]
    );
    assert_eq!(
        isolate("2026-08-03").flags().collect::<Vec<_>>(),
        ["nodejs_compat", "global_fetch_strictly_public"]
    );
    let mut w = worker("app-prod.sock");
    w.isolate = isolate("2026-11-01");
    let config = render(&Host {
        workers: vec![w],
        objects: false,
        heap_mib: None,
    });
    assert!(!config.contains("\"nodejs_compat\""), "{config}");
}
