use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::atomic::AtomicI64;

use hyper::header::HeaderValue;
use tokio::net::{TcpListener, TcpStream};

use super::*;
use crate::bindings::{Config, Environment, ObjectHost};
use crate::testing::fail;

const KEY: &str = "app1-production-Counter";

/// workerd 1.20261006.1 made these for the unique key `app1-production-C` (opngw ADR-0121 §18).
#[test]
fn ids_are_workerds() {
    let lobby = "4dd2a4f679bb2f3737da497b001bd923f5daf66bd8e387fcb2f1fcd4344644db";
    assert_eq!(id_from_name("app1-production-C", "lobby"), lobby);
    assert_eq!(
        id_from_name("app1-production-C", ""),
        "aed86df77dd95849edc8b86303119dcb3f9114ab4c2114945a7ad55c25e1184f"
    );
    assert!(valid_id("app1-production-C", lobby));
    // Another namespace, a changed digit, upper case and other lengths are refused.
    assert!(!valid_id("app1-production-D", lobby));
    assert!(!valid_id(
        "app1-production-C",
        &lobby.replace("4dd2", "4dd3")
    ));
    assert!(!valid_id("app1-production-C", &lobby.to_uppercase()));
    assert!(!valid_id("app1-production-C", &lobby[..62]));
}

/// What the fake class host saw.
#[derive(Debug, Default)]
struct Seen {
    events: Mutex<Vec<(String, HeaderMap, Bytes)>>,
    running: AtomicUsize,
    most: AtomicUsize,
    /// The alarm the next answer reports (unix ms, 0 = none).
    alarm: AtomicI64,
}

/// A class host: records each event, takes 150 ms for `rpc/slow`, accepts `WebSocket`s and echoes
/// each message back through the proxy's `send` call.
async fn class_host(seen: Arc<Seen>, proxy: Arc<std::sync::OnceLock<SocketAddr>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let (seen, proxy) = (Arc::clone(&seen), Arc::clone(&proxy));
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let (seen, proxy) = (Arc::clone(&seen), Arc::clone(&proxy));
                async move {
                    let path = request.uri().path().to_owned();
                    if path == "/.opngw/v1/objects/alarms" {
                        return Ok(Response::new(full(r#"{"alarms":[]}"#)));
                    }
                    let headers = request.headers().clone();
                    let body = request
                        .into_body()
                        .collect()
                        .await
                        .map_or_else(|_| Bytes::new(), http_body_util::Collected::to_bytes);
                    let now = seen.running.fetch_add(1, Ordering::SeqCst) + 1;
                    seen.most.fetch_max(now, Ordering::SeqCst);
                    lock(&seen.events).push((path.clone(), headers.clone(), body.clone()));
                    if path.ends_with("/rpc/slow") {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                    }
                    if path.ends_with("/websocket/message") {
                        // The object answers through the proxy, as the SDK's ws.send() does.
                        let event: Value = serde_json::from_slice(&body).unwrap_or_default();
                        let id = path.split('/').nth(5).unwrap_or_default().to_owned();
                        let socket = event["websocket"]["id"].as_str().unwrap_or_default();
                        let text =
                            format!("echo:{}", event["message"].as_str().unwrap_or_default());
                        if let Some(proxy) = proxy.get() {
                            let request = Request::post(format!(
                                "/v1/objects/counters/{id}/websockets/{socket}/send"
                            ))
                            .header("host", "opngw-bindings")
                            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                            .body(full(text))
                            .unwrap_or_else(|e| fail(e));
                            let _ = send(*proxy, request).await;
                        }
                    }
                    seen.running.fetch_sub(1, Ordering::SeqCst);
                    let alarm = seen.alarm.load(Ordering::SeqCst);
                    let mut response = if path.contains("/rpc/") {
                        Response::new(full(r#"{"result":2}"#))
                    } else if path.ends_with("/fetch") && headers.contains_key(WEBSOCKET_ID) {
                        // A send of the accepting event waits for the upgrade.
                        let socket = header(&headers, WEBSOCKET_ID).unwrap_or_default();
                        let id = path.split('/').nth(5).unwrap_or_default().to_owned();
                        if let Some(proxy) = proxy.get() {
                            let request = Request::post(format!(
                                "/v1/objects/counters/{id}/websockets/{socket}/send"
                            ))
                            .header("host", "opngw-bindings")
                            .header(CONTENT_TYPE, "text/plain; charset=utf-8")
                            .body(full("welcome"))
                            .unwrap_or_else(|e| fail(e));
                            let _ = send(*proxy, request).await;
                        }
                        let mut r = Response::new(empty());
                        r.headers_mut().insert(
                            WEBSOCKET_ACCEPT,
                            HeaderValue::from_static(r#"{"tags":["room"],"attachment":{"n":1}}"#),
                        );
                        r
                    } else if path.ends_with("/fetch") {
                        Response::new(full("fetched"))
                    } else {
                        let mut r = Response::new(empty());
                        *r.status_mut() = StatusCode::NO_CONTENT;
                        r
                    };
                    response.headers_mut().insert(
                        ALARM,
                        if alarm == 0 {
                            HeaderValue::from_static("none")
                        } else {
                            HeaderValue::from_str(&alarm.to_string()).unwrap_or_else(|e| fail(e))
                        },
                    );
                    Ok::<_, Infallible>(response)
                }
            });
            tokio::spawn(
                hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service),
            );
        }
    });
    address
}

/// The proxy's RPC endpoint for environment `app1/production`, whose namespace `counters` lives in
/// the class host at `host`.
async fn proxy(host: SocketAddr, environment: &str) -> SocketAddr {
    proxy_with(
        ObjectHost {
            component: "api".into(),
            address: host.to_string(),
            asleep: false,
        },
        environment,
    )
    .await
}

/// The configuration of environment `app1/<environment>` whose namespace `counters` lives in
/// `host`.
fn config(host: ObjectHost, environment: &str) -> Config {
    let pki = crate::testing::pki();
    Config {
        gateway: "127.0.0.1:9".into(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "app1".into(),
            environment: environment.into(),
            address: "127.0.0.1/8".into(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            socket: String::new(),
            object_hosts: vec![host],
            postgres_instances: Vec::new(),
            bindings: vec![Binding {
                name: "counters".into(),
                kind: "durable_object".into(),
                component: "api".into(),
                caller: "app1/production".into(),
                class_name: "Counter".into(),
                runtime: "container".into(),
                unique_key: KEY.into(),
                token: "t0k".into(),
                ..Binding::default()
            }],
        }],
    }
}

/// The served environment of a configuration, as the proxy's reload passes it on.
fn served(config: &Config) -> (String, Arc<Served>) {
    let state = crate::bindings::build(config).unwrap_or_else(|e| fail(e));
    let env = state
        .by_address
        .values()
        .next()
        .cloned()
        .unwrap_or_else(|| fail("no environment"));
    (state.gateway.clone(), env)
}

/// The proxy's RPC endpoint for environment `app1/<environment>` with `host`.
async fn proxy_with(host: ObjectHost, environment: &str) -> SocketAddr {
    let (gateway, env) = served(&config(host, environment));
    hosts_changed(std::slice::from_ref(&env));
    let caller = Arc::new(Caller { gateway, env });
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(super::super::serve(stream, Vec::new(), Arc::clone(&caller)));
        }
    });
    address
}

async fn send(address: SocketAddr, request: Request<Body>) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(address)
        .await
        .unwrap_or_else(|e| fail(e));
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .unwrap_or_else(|e| fail(e));
    tokio::spawn(connection);
    let response = sender
        .send_request(request)
        .await
        .unwrap_or_else(|e| fail(e));
    let (parts, body) = response.into_parts();
    let bytes = body
        .collect()
        .await
        .map_or_else(|_| Bytes::new(), http_body_util::Collected::to_bytes);
    (parts.status, parts.headers, bytes)
}

fn rpc_request(id: &str, method: &str, chain: Option<&str>) -> Request<Body> {
    let mut request = Request::post(format!("/v1/objects/counters/{id}/rpc/{method}"))
        .header("host", "opngw-bindings")
        .header(CONTENT_TYPE, "application/json")
        .header(NAME, "lobby")
        .body(full(r#"{"args":[1]}"#))
        .unwrap_or_else(|e| fail(e));
    if let Some(chain) = chain {
        request.headers_mut().insert(
            CHAIN,
            HeaderValue::from_str(chain).unwrap_or_else(|e| fail(e)),
        );
    }
    request
}

/// The proxy's objects and class hosts are per process: one test at a time sets them.
static SERIAL: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(Default::default);

async fn setup(environment: &str) -> (Arc<Seen>, SocketAddr) {
    let seen = Arc::new(Seen::default());
    let proxy_address = Arc::new(std::sync::OnceLock::new());
    let host = class_host(Arc::clone(&seen), Arc::clone(&proxy_address)).await;
    let address = proxy(host, environment).await;
    let _ = proxy_address.set(address);
    (seen, address)
}

/// RPC calls reach the class host with the token, the namespace, the name and the chain; calls to
/// one object wait for each other, re-entrant ones and other objects do not.
#[tokio::test]
async fn one_event_at_a_time_per_object() {
    let _serial = SERIAL.lock().await;
    let (seen, address) = setup("events").await;
    let lobby = id_from_name(KEY, "lobby");
    let (status, _, body) = send(address, rpc_request(&lobby, "increment", None)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], br#"{"result":2}"#);
    {
        let events = lock(&seen.events);
        let (path, headers, body) = &events[0];
        assert_eq!(
            path,
            &format!("/.opngw/v1/objects/Counter/{lobby}/rpc/increment")
        );
        assert_eq!(headers["authorization"], "Bearer t0k");
        assert_eq!(headers[NAMESPACE], KEY);
        assert_eq!(headers[NAME], "lobby");
        assert_eq!(headers[CHAIN], format!("{KEY}/{lobby}"));
        assert_eq!(&body[..], br#"{"args":[1]}"#);
    }
    // Three calls to one object: one after the other.
    seen.most.store(0, Ordering::SeqCst);
    let calls = (0..3).map(|_| send(address, rpc_request(&lobby, "slow", None)));
    futures_util::future::join_all(calls).await;
    assert_eq!(seen.most.load(Ordering::SeqCst), 1);
    // A call back into the object along its chain is delivered at once.
    seen.most.store(0, Ordering::SeqCst);
    let chain = format!("{KEY}/{lobby}");
    let (first, second) = tokio::join!(send(address, rpc_request(&lobby, "slow", None)), async {
        tokio::time::sleep(Duration::from_millis(30)).await;
        send(address, rpc_request(&lobby, "slow", Some(&chain))).await
    });
    assert_eq!((first.0, second.0), (StatusCode::OK, StatusCode::OK));
    assert_eq!(seen.most.load(Ordering::SeqCst), 2);
    // Two objects run side by side.
    seen.most.store(0, Ordering::SeqCst);
    let other = id_from_name(KEY, "other");
    tokio::join!(
        send(address, rpc_request(&lobby, "slow", None)),
        send(address, rpc_request(&other, "slow", None))
    );
    assert_eq!(seen.most.load(Ordering::SeqCst), 2);
    // An id of another namespace is refused.
    let (status, _, _) = send(
        address,
        rpc_request(
            &id_from_name("x-production-Counter", "lobby"),
            "increment",
            None,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// `fetch` passes the request with its own authorization moved aside and the URL the object sees;
/// an alarm an answer reports is fired as an event of the object.
#[tokio::test]
async fn fetch_and_alarms() {
    let _serial = SERIAL.lock().await;
    let (seen, address) = setup("alarms").await;
    let lobby = id_from_name(KEY, "lobby");
    seen.alarm.store(now_ms() + 300, Ordering::SeqCst);
    let request = Request::put(format!("/v1/objects/counters/{lobby}/fetch/count?x=1"))
        .header("host", "opngw-bindings")
        .header("authorization", "Bearer users-own")
        .header(URL, "https://shop.example/count?x=1")
        .body(full("body"))
        .unwrap_or_else(|e| fail(e));
    let (status, headers, body) = send(address, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"fetched");
    assert!(!headers.contains_key(ALARM));
    seen.alarm.store(0, Ordering::SeqCst);
    {
        let events = lock(&seen.events);
        let (path, headers, body) = &events[0];
        assert_eq!(path, &format!("/.opngw/v1/objects/Counter/{lobby}/fetch"));
        assert_eq!(headers["authorization"], "Bearer t0k");
        assert_eq!(headers[AUTHORIZATION_MOVED], "Bearer users-own");
        // The caller's URL, as the object would see it in Workers.
        assert_eq!(headers[URL], "https://shop.example/count?x=1");
        assert_eq!(&body[..], b"body");
    }
    for _ in 0..40 {
        if lock(&seen.events)
            .iter()
            .any(|(p, ..)| p.ends_with("/alarm"))
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let events = lock(&seen.events);
    let (path, _, body) = events
        .iter()
        .find(|(p, ..)| p.ends_with("/alarm"))
        .unwrap_or_else(|| fail("no alarm"));
    assert_eq!(path, &format!("/.opngw/v1/objects/Counter/{lobby}/alarm"));
    assert_eq!(
        serde_json::from_slice::<Value>(body).unwrap_or_default(),
        json!({ "retry_count": 0, "is_retry": false })
    );
}

/// An accepted WebSocket is held by the proxy: its messages are events of the object, and the
/// object's sends reach the client; the sockets can be listed with their tags.
#[tokio::test]
async fn hibernating_websockets() {
    let _serial = SERIAL.lock().await;
    let (seen, address) = setup("sockets").await;
    let lobby = id_from_name(KEY, "lobby");
    let url = format!("ws://{address}/v1/objects/counters/{lobby}/fetch/chat");
    let request = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        url.as_str(),
    )
    .unwrap_or_else(|e| fail(e));
    let stream = TcpStream::connect(address)
        .await
        .unwrap_or_else(|e| fail(e));
    let (mut socket, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    let welcome = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(welcome.and_then(Result::ok), Some(Message::text("welcome")));
    socket
        .send(Message::text("hi"))
        .await
        .unwrap_or_else(|e| fail(e));
    let echoed = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(echoed.and_then(Result::ok), Some(Message::text("echo:hi")));
    let list = Request::get(format!("/v1/objects/counters/{lobby}/websockets?tag=room"))
        .header("host", "opngw-bindings")
        .body(empty())
        .unwrap_or_else(|e| fail(e));
    let (status, _, body) = send(address, list).await;
    assert_eq!(status, StatusCode::OK);
    let listed: Value = serde_json::from_slice(&body).unwrap_or_default();
    assert_eq!(listed["websockets"][0]["tags"], json!(["room"]));
    assert_eq!(listed["websockets"][0]["attachment"], json!({ "n": 1 }));
    let message = {
        let events = lock(&seen.events);
        events
            .iter()
            .find(|(p, ..)| p.ends_with("/websocket/message"))
            .map_or_else(
                || fail("no message event"),
                |(_, _, b)| serde_json::from_slice::<Value>(b).unwrap_or_default(),
            )
    };
    assert_eq!(message["message"], "hi");
    assert_eq!(message["websocket"]["tags"], json!(["room"]));
    socket.close(None).await.unwrap_or_else(|e| fail(e));
    for _ in 0..40 {
        if lock(&seen.events)
            .iter()
            .any(|(p, ..)| p.ends_with("/websocket/close"))
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    fail("no close event");
}

/// A WebSocket to a class in workerd goes through the gateways (as the binding's SNI) to the
/// isolate's entry module, upgraded on both sides and joined.
#[tokio::test]
#[allow(clippy::too_many_lines, clippy::result_large_err)] // one scenario; tungstenite's callback type
async fn websockets_to_isolate_classes_pass_the_gateways() {
    let _serial = SERIAL.lock().await;
    // The isolate: checks the call's path and token, accepts, echoes.
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let isolate = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(async move {
                let check =
                    |request: &tokio_tungstenite::tungstenite::handshake::server::Request,
                     response| {
                        let ok = request.uri().path().starts_with("/.opngw/v1/objects/Room/")
                            && request.uri().path().ends_with("/fetch")
                            && request
                                .headers()
                                .get("authorization")
                                .is_some_and(|v| v == "Bearer t0k");
                        if ok {
                            Ok(response)
                        } else {
                            Err(tokio_tungstenite::tungstenite::http::Response::builder()
                                .status(403)
                                .body(None)
                                .unwrap_or_else(|e| fail(e)))
                        }
                    };
                let Ok(mut socket) = tokio_tungstenite::accept_hdr_async(stream, check).await
                else {
                    return;
                };
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let _ = socket.send(Message::text(format!("js:{text}"))).await;
                }
            });
        }
    });
    let pki = crate::testing::pki();
    let gateway = crate::testing::gateway(&pki, vec![("rooms.binding.opngw", isolate)]).await;
    let config = Config {
        gateway: gateway.to_string(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "app1".into(),
            environment: "isolates".into(),
            address: "127.0.0.1/8".into(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            socket: String::new(),
            object_hosts: Vec::new(),
            postgres_instances: Vec::new(),
            bindings: vec![Binding {
                name: "rooms".into(),
                kind: "durable_object".into(),
                component: "chat".into(),
                caller: "app1/isolates".into(),
                class_name: "Room".into(),
                runtime: "isolate".into(),
                unique_key: "app1-isolates-Room".into(),
                token: "t0k".into(),
                ..Binding::default()
            }],
        }],
    };
    let state = crate::bindings::build(&config).unwrap_or_else(|e| fail(e));
    let env = state
        .by_address
        .values()
        .next()
        .cloned()
        .unwrap_or_else(|| fail("no environment"));
    let caller = Arc::new(Caller {
        gateway: state.gateway.clone(),
        env,
    });
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(super::super::serve(stream, Vec::new(), Arc::clone(&caller)));
        }
    });
    let id = id_from_name("app1-isolates-Room", "lobby");
    let url = format!("ws://{address}/v1/objects/rooms/{id}/fetch/chat");
    let request = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        url.as_str(),
    )
    .unwrap_or_else(|e| fail(e));
    let stream = TcpStream::connect(address)
        .await
        .unwrap_or_else(|e| fail(e));
    let (mut socket, response) = tokio_tungstenite::client_async(request, stream)
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(response.status(), StatusCode::SWITCHING_PROTOCOLS);
    socket
        .send(Message::text("hi"))
        .await
        .unwrap_or_else(|e| fail(e));
    let echoed = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(echoed.and_then(Result::ok), Some(Message::text("js:hi")));
}

/// A class host of a sleeping environment (opngw ADR-0121 §2): an event for a stopped one asks the
/// runner for it over the wake socket and waits until it runs; events for a running one are its
/// activity.
#[tokio::test]
async fn sleeping_class_hosts_are_asked_for_and_awaited() {
    let _serial = SERIAL.lock().await;
    let dir = std::env::temp_dir().join(format!("opngw-wake-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| fail(e));
    crate::classhosts::set_dir(&dir);
    let socket = tokio::net::UnixDatagram::bind(dir.join(crate::classhosts::WAKE_SOCKET))
        .unwrap_or_else(|e| fail(e));
    let seen = Arc::new(Seen::default());
    let proxy_address = Arc::new(std::sync::OnceLock::new());
    let host = class_host(Arc::clone(&seen), Arc::clone(&proxy_address)).await;
    let asleep = |address: String| ObjectHost {
        component: "api".into(),
        address,
        asleep: true,
    };
    let address = proxy_with(asleep(String::new()), "sleeping").await;
    let _ = proxy_address.set(address);
    let lobby = id_from_name(KEY, "lobby");
    let call = tokio::spawn(send(address, rpc_request(&lobby, "increment", None)));
    let mut buffer = [0u8; 1024];
    let n = tokio::time::timeout(Duration::from_secs(5), socket.recv(&mut buffer))
        .await
        .unwrap_or_else(|e| fail(e))
        .unwrap_or_else(|e| fail(e));
    let asked: Value = serde_json::from_slice(&buffer[..n]).unwrap_or_else(|e| fail(e));
    assert_eq!(
        asked,
        json!({ "environment": "app1/sleeping", "component": "api" })
    );
    assert!(!call.is_finished(), "the event waits for the class host");
    // The runner started it: the event is delivered.
    let (_, env) = served(&config(asleep(host.to_string()), "sleeping"));
    hosts_changed(std::slice::from_ref(&env));
    let (status, _, body) = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap_or_else(|e| fail(e))
        .unwrap_or_else(|e| fail(e));
    assert_eq!(
        (status, &body[..]),
        (StatusCode::OK, &br#"{"result":2}"#[..])
    );
    // An event for the running host of the sleeping environment is its activity.
    let (status, _, _) = send(address, rpc_request(&lobby, "increment", None)).await;
    assert_eq!(status, StatusCode::OK);
    let n = tokio::time::timeout(Duration::from_secs(5), socket.recv(&mut buffer))
        .await
        .unwrap_or_else(|e| fail(e))
        .unwrap_or_else(|e| fail(e));
    assert!(std::str::from_utf8(&buffer[..n]).is_ok_and(|t| t.contains("app1/sleeping")));
    // The configuration lags behind: nothing answers at the address it names (the host stopped
    // and started elsewhere); the event follows the next configuration.
    let gone = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let stale = gone.local_addr().unwrap_or_else(|e| fail(e));
    drop(gone);
    let (_, env) = served(&config(asleep(stale.to_string()), "sleeping"));
    hosts_changed(std::slice::from_ref(&env));
    let call = tokio::spawn(send(address, rpc_request(&lobby, "increment", None)));
    tokio::time::sleep(Duration::from_millis(400)).await;
    let (_, env) = served(&config(asleep(host.to_string()), "sleeping"));
    hosts_changed(std::slice::from_ref(&env));
    let (status, _, _) = tokio::time::timeout(Duration::from_secs(5), call)
        .await
        .unwrap_or_else(|e| fail(e))
        .unwrap_or_else(|e| fail(e));
    assert_eq!(status, StatusCode::OK);
    let _ = std::fs::remove_dir_all(&dir);
}
