use std::path::Path;

use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::Request;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use super::*;

fn settings(concurrent: u32, per_minute: u32) -> String {
    json!({
        "tenant": format!("t-{}", uuid::Uuid::new_v4()),
        "max_concurrent_sessions": concurrent,
        "new_sessions_per_minute": per_minute,
        "max_keep_alive_ms": 600_000,
        "quick_actions_per_minute": 600,
    })
    .to_string()
}

/// Starts the runner's side on a socket of its own.
fn serve(docker_socket: &Path) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("opngw-browser-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
    let image = std::env::var("OPNGW_TEST_BROWSER_IMAGE").unwrap_or_else(|_| DEFAULT_IMAGE.into());
    tokio::spawn(run(
        dir.clone(),
        crate::engine::docker(docker_socket),
        image,
        Vec::new(),
        None,
    ));
    dir.join(SOCKET)
}

async fn call(
    socket: &Path,
    settings: &str,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> (u16, Vec<(String, String)>, Bytes) {
    let mut stream = None;
    for _ in 0..500 {
        if let Ok(s) = tokio::net::UnixStream::connect(socket).await {
            stream = Some(s);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stream = stream.unwrap_or_else(|| panic!("no socket"));
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    tokio::spawn(connection);
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(HOST, "browser")
        .header(SETTINGS_HEADER, settings)
        .header(ENVIRONMENT_HEADER, "app/production")
        .body(Full::new(Bytes::from(
            body.map_or_else(String::new, |b| b.to_string()),
        )))
        .unwrap_or_else(|e| panic!("{e}"));
    let response = sender
        .send_request(request)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let status = response.status().as_u16();
    let headers = response
        .headers()
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or_default().to_owned()))
        .collect();
    let bytes = response
        .into_body()
        .collect()
        .await
        .unwrap_or_else(|e| panic!("{e}"))
        .to_bytes();
    (status, headers, bytes)
}

fn json_of(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or(Value::Null)
}

/// Limits and validation come before Docker: this Docker does not exist.
#[tokio::test]
async fn limits_before_containers() {
    let socket = serve(Path::new("/nonexistent/docker.sock"));
    let limits = settings(2, 1);
    let (status, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/v1/devtools/browser?keep_alive=5000",
        None,
    )
    .await;
    assert_eq!(status, 400, "{body:?}");
    let (status, _, body) = call(&socket, &limits, "POST", "/v1/devtools/browser", None).await;
    assert_eq!(status, 503, "{body:?}");
    let (status, headers, body) =
        call(&socket, &limits, "POST", "/v1/devtools/browser", None).await;
    assert_eq!(status, 429, "{body:?}");
    assert_eq!(json_of(&body)["error"]["message"], "Rate limit exceeded");
    assert!(headers.iter().any(|(k, _)| k == "retry-after"));
    let (status, _, body) = call(&socket, &limits, "GET", "/v1/limits", None).await;
    assert_eq!(status, 200);
    let value = json_of(&body);
    assert_eq!(value["maxConcurrentSessions"], 2);
    assert_eq!(value["allowedBrowserAcquisitions"], 0);
    assert!(
        value["timeUntilNextAllowedBrowserAcquisition"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
    let (status, _, body) = call(&socket, &limits, "GET", "/v1/sessions", None).await;
    assert_eq!((status, json_of(&body)), (200, json!({ "sessions": [] })));
    let (status, _, _) = call(&socket, &limits, "GET", "/v1/devtools/browser/nope", None).await;
    assert_eq!(status, 404);
    let (status, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/json",
        Some(json!({ "url": "https://example.com" })),
    )
    .await;
    assert_eq!(status, 501);
    assert_eq!(json_of(&body)["errors"][0]["code"], 2003);
    let (status, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/content",
        Some(json!({ "url": "https://example.com", "html": "<p>x</p>" })),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(json_of(&body)["success"], false);
    let (status, _, _) = call(
        &socket,
        &limits,
        "POST",
        "/quick/content",
        Some(json!({ "html": "x", "nope": 1 })),
    )
    .await;
    assert_eq!(status, 400);
    let (status, _, _) = call(&socket, &limits, "GET", "/v1/acquire?keep_alive=1", None).await;
    assert_eq!(status, 400, "the path of @cloudflare/puppeteer before 1.0");
    let (status, _, _) = call(&socket, "{}", "GET", "/v1/sessions", None).await;
    assert_eq!(status, 400);
}

/// A real Chromium from the image (`OPNGW_TEST_BROWSER=1`, Docker at /var/run/docker.sock).
#[allow(clippy::too_many_lines)] // one session's whole life
#[tokio::test]
async fn sessions_cdp_and_quick_actions_in_chromium() {
    if std::env::var("OPNGW_TEST_BROWSER").is_err() {
        eprintln!("skipped: OPNGW_TEST_BROWSER is not set");
        return;
    }
    let socket = serve(Path::new("/var/run/docker.sock"));
    let limits = settings(3, 60);
    let (status, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/v1/devtools/browser?keep_alive=120000",
        None,
    )
    .await;
    assert_eq!(status, 200, "{body:?}");
    let id = json_of(&body)["sessionId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let (_, _, body) = call(&socket, &limits, "GET", "/v1/sessions", None).await;
    assert_eq!(json_of(&body)["sessions"][0]["sessionId"], id.as_str());

    // CDP over the upgrade, as @cloudflare/puppeteer's transport does.
    let stream = tokio::net::UnixStream::connect(&socket)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let request = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        format!("ws://browser/v1/devtools/browser/{id}"),
    )
    .map_or_else(
        |e| panic!("{e}"),
        |mut r| {
            r.headers_mut()
                .insert(SETTINGS_HEADER, limits.parse().unwrap_or_else(|_| panic!()));
            r
        },
    );
    let (mut ws, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(
        response
            .headers()
            .get("cf-browser-session-id")
            .and_then(|v| v.to_str().ok()),
        Some(id.as_str())
    );
    ws.send(Message::Text(
        json!({ "id": 1, "method": "Browser.getVersion" })
            .to_string()
            .into(),
    ))
    .await
    .unwrap_or_else(|e| panic!("{e}"));
    let answer = loop {
        let Some(Ok(Message::Text(text))) = ws.next().await else {
            panic!("no answer");
        };
        let value: Value = serde_json::from_str(text.as_str()).unwrap_or_default();
        if value["id"] == 1 {
            break value;
        }
    };
    assert!(
        answer["result"]["product"]
            .as_str()
            .unwrap_or_default()
            .contains("Chrome"),
        "{answer}"
    );
    let (_, _, body) = call(
        &socket,
        &limits,
        "GET",
        &format!("/v1/devtools/browser/{id}"),
        None,
    )
    .await;
    assert!(json_of(&body)["connectionId"].is_string(), "{body:?}");
    drop(ws);

    // Quick actions.
    let html = "<!doctype html><html><head><title>Hi</title></head><body><h1>Hello</h1><p>A <a href=\"https://example.com/x\">link</a>.</p><ul><li>one</li></ul></body></html>";
    let (status, headers, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/content",
        Some(json!({ "html": html })),
    )
    .await;
    assert_eq!(status, 200, "{body:?}");
    let value = json_of(&body);
    assert_eq!(value["success"], true);
    assert!(
        value["result"]
            .as_str()
            .unwrap_or_default()
            .starts_with("<!DOCTYPE html>"),
        "{value}"
    );
    assert_eq!(value["meta"]["title"], "Hi");
    assert!(headers.iter().any(|(k, _)| k == "x-browser-ms-used"));

    // Egress (addendum E1): the metadata service and private networks are out of reach, the
    // public internet is not.
    for url in [
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.1/",
        "https://192.168.1.1/",
        "http://127.0.0.1:9222/json/version",
    ] {
        let (status, _, body) = call(
            &socket,
            &limits,
            "POST",
            "/quick/content",
            Some(json!({ "url": url, "gotoOptions": { "timeout": 15_000 } })),
        )
        .await;
        let value = json_of(&body);
        let text = value["result"].as_str().unwrap_or_default();
        // Plain HTTP shows the filter's refusal (so the proxy answered), TLS fails to tunnel.
        if url.starts_with("http://") {
            assert!(
                status == 200 && text.contains("public addresses only"),
                "{url}: {status} {value}"
            );
        } else {
            assert_eq!(status, 422, "{url}: {value}");
        }
        assert!(!text.contains("webSocketDebuggerUrl"), "{url}: {value}");
    }
    // Hosts without a resolver for the internet (lab hosts) skip the public check.
    if tokio::net::lookup_host("example.com:443").await.is_ok() {
        let (status, _, body) = call(
            &socket,
            &limits,
            "POST",
            "/quick/content",
            Some(json!({ "url": "https://example.com/" })),
        )
        .await;
        assert_eq!(status, 200, "{body:?}");
        assert!(
            json_of(&body)["result"]
                .as_str()
                .unwrap_or_default()
                .contains("Example Domain")
        );
    }
    let (_, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/markdown",
        Some(json!({ "html": html })),
    )
    .await;
    let markdown = json_of(&body)["result"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(
        markdown.contains("# Hello")
            && markdown.contains("[link](https://example.com/x)")
            && markdown.contains("- one"),
        "{markdown} {body:?}"
    );
    let (_, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/links",
        Some(json!({ "html": html })),
    )
    .await;
    assert_eq!(json_of(&body)["result"], json!(["https://example.com/x"]));
    let (_, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/scrape",
        Some(json!({ "html": html, "elements": [{ "selector": "h1" }] })),
    )
    .await;
    assert_eq!(json_of(&body)["result"][0]["results"][0]["text"], "Hello");
    let (status, headers, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/screenshot",
        Some(json!({ "html": html, "viewport": { "width": 400, "height": 300 } })),
    )
    .await;
    assert_eq!(status, 200);
    assert!(body.starts_with(b"\x89PNG"));
    assert!(
        headers
            .iter()
            .any(|(k, v)| k == "content-type" && v == "image/png")
    );
    let (status, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/pdf",
        Some(json!({ "html": html, "pdfOptions": { "format": "a4" } })),
    )
    .await;
    assert_eq!(status, 200);
    assert!(body.starts_with(b"%PDF"));
    let (_, _, body) = call(
        &socket,
        &limits,
        "POST",
        "/quick/snapshot",
        Some(json!({ "html": html, "formats": ["markdown", "screenshot"] })),
    )
    .await;
    let value = json_of(&body);
    assert!(
        value["result"]["markdown"].is_string() && value["result"]["screenshot"].is_string(),
        "{value}"
    );

    // Close; the history keeps it.
    let (_, _, body) = call(
        &socket,
        &limits,
        "DELETE",
        &format!("/v1/devtools/browser/{id}"),
        None,
    )
    .await;
    assert_eq!(json_of(&body)["status"], "closing");
    let mut history = Value::Null;
    for _ in 0..100 {
        let (_, _, body) = call(&socket, &limits, "GET", "/v1/history", None).await;
        history = json_of(&body)["history"].clone();
        if history
            .as_array()
            .is_some_and(|h| h.iter().any(|e| e["sessionId"] == id.as_str()))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let closed = history
        .as_array()
        .and_then(|h| h.iter().find(|e| e["sessionId"] == id.as_str()).cloned())
        .unwrap_or_default();
    assert_eq!(closed["closeReason"], 1, "{history}");
    assert_eq!(closed["closeReasonText"], "NormalClosure");
}

#[test]
fn browser_sessions_keep_their_docker_configuration() {
    let proxy: std::net::SocketAddr = "10.233.0.1:3128".parse().unwrap();
    crate::engine::assert_parity(&container_config("chromium@sha256:abc", "t1", "s1", proxy));
    // The image runs as root; the session runs as nobody (checked on containerd by the e2e
    // `jobs_and_browser_sessions_run_as_nobody`).
    let config = container_config("chromium@sha256:abc", "t1", "s1", proxy);
    crate::engine::assert_group(&config, None);
    assert_eq!(config["User"], "65534:65534");
}
