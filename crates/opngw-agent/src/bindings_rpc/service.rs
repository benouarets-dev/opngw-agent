//! Service bindings (opngw ADR-0087): a request to another application's component, passed over
//! the binding's mutual-TLS connection to the gateways' bindings listener, which splices it to a
//! ready instance of the target (and holds it while the target wakes, up to 30 s).
//!
//! Two ways in: the native one (`http://<name>/…` in the environment's network, every request of
//! the connection) and the bindings RPC (`ANY /v1/service/{name}/{rest}`, also from isolates). The
//! request goes on as it came (method, path, query, headers, the body streamed both ways) with
//! `host: <component>` and `x-opngw-caller: <application id>/<environment>` set and hop-by-hop
//! headers dropped. A binding with a named entrypoint (opngw ADR-0122) sets
//! `x-opngw-entrypoint: <class>`; the caller's own is dropped. Each request gets its own
//! connection through the gateways.
//!
//! HTTP/2 with prior knowledge to the binding's name (a gRPC channel to `payments:80`) goes on
//! as HTTP/2 (opngw ADR-0162 §4): the connection to the gateways offers ALPN `h2`, which they
//! pass on to a target with TLS, `te: trailers` is kept and trailers flow both ways. HTTP/2
//! connections are reused per binding ([`super::h2pool`]).

use std::convert::Infallible;
use std::sync::Arc;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::{CONNECTION, HOST, HeaderName, HeaderValue, TE};
use hyper::{HeaderMap, Method, Request, Response, Uri, Version};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::io::{AsyncRead, AsyncWrite};

use super::{Body, BoxError, Caller, Failure, Prefixed};
use crate::bindings::Binding;

/// Header that names the calling environment to the target.
const CALLER: &str = "x-opngw-caller";
/// Header that names the target's entrypoint (opngw ADR-0122: a service binding's `entrypoint`,
/// a `WorkerEntrypoint` class of an isolate); set from the binding, never from the caller.
const ENTRYPOINT: &str = "x-opngw-entrypoint";
/// Headers of one connection, never passed on (RFC 9110 section 7.6.1).
const HOP_BY_HOP: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

fn unavailable(message: impl Into<String>) -> Failure {
    Failure::new(503, "unavailable", message)
}

/// Serves a native connection to the service binding `name`: each request is forwarded.
///
/// # Errors
///
/// The connection failed.
pub async fn serve<S>(
    stream: S,
    head: Vec<u8>,
    caller: Arc<Caller>,
    name: String,
) -> Result<(), String>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let io = Prefixed {
        head,
        read: 0,
        inner: stream,
    };
    let service = hyper::service::service_fn(move |request: Request<Incoming>| {
        let (caller, name) = (Arc::clone(&caller), name.clone());
        async move {
            let head = request.method() == Method::HEAD;
            let target = request
                .uri()
                .path_and_query()
                .map_or_else(|| "/".to_owned(), |p| p.as_str().to_owned());
            let result = match caller.env.bindings.iter().find(|b| b.name == name) {
                Some(binding) => forward(request, &caller, binding, &target, false).await,
                None => Err(Failure::new(
                    404,
                    "binding_not_found",
                    format!("no binding {name}"),
                )),
            };
            Ok::<_, Infallible>(result.unwrap_or_else(|failure| failure.response(head)))
        }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(io), service)
        .await
        .map_err(|e| e.to_string())
}

/// Removes the hop-by-hop headers and those the `connection` header names.
fn strip(headers: &mut HeaderMap) {
    let named: Vec<HeaderName> = headers
        .get_all(CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|n| HeaderName::from_bytes(n.trim().as_bytes()).ok())
        .collect();
    for name in named {
        headers.remove(name);
    }
    for name in HOP_BY_HOP {
        headers.remove(name);
    }
}

/// The service binding an HTTP/2 request names by its authority (`payments` or `payments:80`),
/// if it is one.
pub(super) fn native_http2<'a>(
    request: &Request<Incoming>,
    bindings: &'a [Binding],
) -> Option<&'a Binding> {
    if request.version() != Version::HTTP_2 {
        return None;
    }
    let host = request.uri().host()?;
    bindings
        .iter()
        .find(|b| b.kind == "service" && b.name.eq_ignore_ascii_case(host))
}

/// Sends `request` with the path and query `target` to the binding's component, as HTTP/2 with
/// `http2`, otherwise as HTTP/1.1.
pub(super) async fn forward(
    request: Request<Incoming>,
    caller: &Caller,
    binding: &Binding,
    target: &str,
    http2: bool,
) -> Result<Response<Body>, Failure> {
    if binding.component.is_empty() || binding.caller.is_empty() {
        return Err(unavailable(
            "the service binding has no target; redeploy the environment",
        ));
    }
    let uri: Uri = if http2 {
        // HTTP/2 names the target by `:authority`, so the URI carries it.
        format!("http://{}{target}", binding.component).parse()
    } else {
        target.parse()
    }
    .map_err(|_| Failure::invalid("invalid path"))?;
    let host = HeaderValue::from_str(&binding.component)
        .map_err(|_| unavailable("the service binding's component is not a host name"))?;
    let from = HeaderValue::from_str(&binding.caller)
        .map_err(|_| unavailable("the service binding's caller is invalid"))?;
    let (mut parts, body) = request.into_parts();
    parts.uri = uri;
    let trailers = parts
        .headers
        .get_all(TE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim().eq_ignore_ascii_case("trailers"));
    strip(&mut parts.headers);
    if http2 {
        parts.version = Version::HTTP_2;
        // gRPC needs `te: trailers`, the one value HTTP/2 allows (RFC 9113 section 8.2.2).
        if trailers {
            parts
                .headers
                .insert(TE, HeaderValue::from_static("trailers"));
        }
    } else {
        // HTTP/2 from the SDK endpoint goes on as HTTP/1.1.
        parts.version = Version::HTTP_11;
        parts.headers.insert(HOST, host);
    }
    parts.headers.insert(CALLER, from);
    parts.headers.remove(ENTRYPOINT);
    if !binding.entrypoint.is_empty() {
        let entrypoint = HeaderValue::from_str(&binding.entrypoint)
            .map_err(|_| unavailable("the service binding's entrypoint is invalid"))?;
        parts.headers.insert(ENTRYPOINT, entrypoint);
    }
    let request = Request::from_parts(parts, body.map_err(BoxError::from).boxed());
    if http2 {
        return forward_http2(request, caller, binding).await;
    }
    let tls = gateway(caller, binding, None).await?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
        .await
        .map_err(|e| unavailable(e.to_string()))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    // The gateways close the connection when no instance of the target became ready in time.
    let response = sender
        .send_request(request)
        .await
        .map_err(|_| unavailable("the service did not become available"))?;
    let (mut parts, body) = response.into_parts();
    strip(&mut parts.headers);
    Ok(Response::from_parts(
        parts,
        body.map_err(BoxError::from).boxed(),
    ))
}

/// The connection to the gateways' bindings listener for `binding`, offering `alpn`.
async fn gateway(
    caller: &Caller,
    binding: &Binding,
    alpn: Option<&[u8]>,
) -> Result<tokio_rustls::client::TlsStream<tokio::net::TcpStream>, Failure> {
    crate::bindings::connect_with(&caller.gateway, &caller.env, &binding.name, alpn)
        .await
        .map_err(|error| {
            tracing::warn!(
                environment = caller.env.id,
                binding = binding.name,
                error,
                "gateway not reached"
            );
            unavailable("the service is not reachable")
        })
}

/// Sends an HTTP/2 request on a reused connection of the binding, or a new one; a request a
/// reused connection did not take (it was closing) goes on a new one.
async fn forward_http2(
    request: Request<Body>,
    caller: &Caller,
    binding: &Binding,
) -> Result<Response<Body>, Failure> {
    let pool = &caller.env.h2;
    let mut request = request;
    let mut lease = pool.take(&binding.name);
    let response = loop {
        let fresh = lease.is_none();
        let mut current = if let Some(lease) = lease.take() {
            lease
        } else {
            let tls = gateway(caller, binding, Some(b"h2")).await?;
            let (sender, connection) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls))
                    .await
                    .map_err(|e| unavailable(e.to_string()))?;
            tokio::spawn(async move {
                let _ = connection.await;
            });
            pool.add(&binding.name, sender)
        };
        match current.sender.try_send_request(request).await {
            Ok(response) => break (response, current),
            Err(mut error) => match error.take_message() {
                Some(unsent) if !fresh => request = unsent,
                // The gateways close the connection when no instance became ready in time.
                _ => return Err(unavailable("the service did not become available")),
            },
        }
    };
    let (response, lease) = response;
    let (mut parts, body) = response.into_parts();
    strip(&mut parts.headers);
    // The call counts on its connection until its body is done.
    let body = body.map_err(BoxError::from).map_frame(move |frame| {
        let _ = &lease;
        frame
    });
    Ok(Response::from_parts(parts, body.boxed()))
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::StatusCode;
    use hyper_util::rt::TokioExecutor;
    use tokio::net::{TcpListener, TcpStream};

    use super::*;
    use crate::bindings::{Config, Environment};
    use crate::testing::fail;

    /// The target component (HTTP/1.1 and HTTP/2 with prior knowledge): answers 201 with what
    /// it saw in headers and the body echoed back, with a `grpc-status` trailer when asked by
    /// `x-trailers`.
    async fn target() -> SocketAddr {
        target_counted().await.0
    }

    /// [`target`] counting the connections it accepted.
    async fn target_counted() -> (SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| fail(e));
        let address = listener.local_addr().unwrap_or_else(|e| fail(e));
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let count = Arc::clone(&accepted);
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let service = hyper::service::service_fn(|request: Request<Incoming>| async move {
                    let trailers = request.headers().contains_key("x-trailers");
                    let version = format!("{:?}", request.version());
                    let seen = |name: &str| {
                        request
                            .headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("-")
                            .to_owned()
                    };
                    let response = Response::builder()
                        .status(201)
                        .header("x-seen-method", request.method().as_str())
                        .header(
                            "x-seen-target",
                            request.uri().path_and_query().map_or("", |p| p.as_str()),
                        )
                        .header("x-seen-host", seen("host"))
                        .header("x-seen-caller", seen("x-opngw-caller"))
                        .header("x-seen-entrypoint", seen("x-opngw-entrypoint"))
                        .header("x-seen-custom", seen("x-custom"))
                        .header("x-seen-drop", seen("x-drop"))
                        .header("x-seen-keep-alive", seen("keep-alive"))
                        .header("x-seen-te", seen("te"))
                        .header(
                            "x-seen-authority",
                            request.uri().authority().map_or("-", |a| a.as_str()),
                        )
                        .header("x-seen-version", version)
                        .header("keep-alive", "timeout=5")
                        .body(
                            request
                                .into_body()
                                .with_trailers(async move {
                                    trailers.then(|| {
                                        let mut map = HeaderMap::new();
                                        map.insert("grpc-status", HeaderValue::from_static("0"));
                                        Ok(map)
                                    })
                                })
                                .boxed(),
                        )
                        .unwrap_or_else(|e| fail(e));
                    Ok::<_, Infallible>(response)
                });
                tokio::spawn(async move {
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        (address, accepted)
    }

    /// The caller of environment `app1/production` with a service binding `payments` to
    /// component `api` (through a stand-in gateway), one to a target the gateway has none for
    /// (`down`), one without a target, and a SQLite binding.
    async fn caller() -> Arc<Caller> {
        caller_to(target().await).await
    }

    /// [`caller`] with its bindings reaching `target`.
    async fn caller_to(target: SocketAddr) -> Arc<Caller> {
        let pki = crate::testing::pki();
        let gateway = crate::testing::gateway(
            &pki,
            vec![
                ("payments.binding.opngw", target),
                ("admin.binding.opngw", target),
            ],
        )
        .await;
        let service = |name: &str, component: &str| Binding {
            name: name.into(),
            kind: "service".into(),
            component: component.into(),
            caller: if component.is_empty() {
                String::new()
            } else {
                "app1/production".into()
            },
            ..Binding::default()
        };
        let config = Config {
            gateway: gateway.to_string(),
            ca_pem: pki.ca_pem.clone(),
            environments: vec![Environment {
                application: "app1".into(),
                environment: "production".into(),
                address: "127.0.0.1/8".into(),
                cert_pem: pki.environment.0.clone(),
                key_pem: pki.environment.1.clone(),
                object_hosts: Vec::new(),
                postgres_instances: Vec::new(),
                socket: String::new(),
                bindings: vec![
                    service("payments", "api"),
                    Binding {
                        entrypoint: "Admin".into(),
                        ..service("admin", "api")
                    },
                    service("down", "api"),
                    service("broken", ""),
                    Binding {
                        name: "cache".into(),
                        kind: "sqlite".into(),
                        database_id: "d".into(),
                        token: "t".into(),
                        ..Binding::default()
                    },
                ],
            }],
        };
        let state = crate::bindings::build(&config).unwrap_or_else(|e| fail(e));
        let env = state
            .by_address
            .values()
            .next()
            .cloned()
            .unwrap_or_else(|| fail("no environment"));
        Arc::new(Caller {
            gateway: state.gateway.clone(),
            env,
        })
    }

    /// A listener serving every connection with `serve`.
    async fn listen<F, Fut>(serve: F) -> SocketAddr
    where
        F: Fn(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|e| fail(e));
        let address = listener.local_addr().unwrap_or_else(|e| fail(e));
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                tokio::spawn(serve(stream));
            }
        });
        address
    }

    struct Answer {
        status: StatusCode,
        headers: HeaderMap,
        body: Bytes,
    }

    impl Answer {
        fn header(&self, name: &str) -> &str {
            self.headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
        }
    }

    async fn call(address: SocketAddr, request: Request<Body>, http2: bool) -> Answer {
        let stream = TcpStream::connect(address)
            .await
            .unwrap_or_else(|e| fail(e));
        let response = if http2 {
            let (mut sender, connection) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .unwrap_or_else(|e| fail(e));
            tokio::spawn(connection);
            sender.send_request(request).await
        } else {
            let (mut sender, connection) =
                hyper::client::conn::http1::handshake(TokioIo::new(stream))
                    .await
                    .unwrap_or_else(|e| fail(e));
            tokio::spawn(connection);
            sender.send_request(request).await
        }
        .unwrap_or_else(|e| fail(e));
        let (parts, body) = response.into_parts();
        Answer {
            status: parts.status,
            headers: parts.headers,
            body: body.collect().await.unwrap_or_else(|e| fail(e)).to_bytes(),
        }
    }

    fn body(bytes: impl Into<Bytes>) -> Body {
        Full::new(bytes.into())
            .map_err(|never| match never {})
            .boxed()
    }

    #[test]
    fn hop_by_hop_headers_are_dropped() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("connection", "keep-alive, X-Drop"),
            ("keep-alive", "timeout=5"),
            ("x-drop", "1"),
            ("transfer-encoding", "chunked"),
            ("upgrade", "websocket"),
            ("te", "trailers"),
            ("x-keep", "1"),
            ("content-length", "3"),
        ] {
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        strip(&mut headers);
        let left: Vec<&str> = headers.keys().map(HeaderName::as_str).collect();
        assert_eq!(left, ["x-keep", "content-length"]);
    }

    #[tokio::test]
    async fn rpc_calls_reach_the_component_with_the_caller() {
        let caller = caller().await;
        let rpc =
            listen(move |stream| super::super::serve(stream, Vec::new(), Arc::clone(&caller)))
                .await;
        for http2 in [false, true] {
            let request = Request::builder()
                .method("PUT")
                .uri("/v1/service/payments/charges/7?currency=eur&x=%20")
                .header("host", "opngw-bindings")
                .header("x-custom", "kept")
                .header("x-opngw-caller", "forged/production")
                .header("x-opngw-entrypoint", "Forged")
                .body(body("{\"amount\":5}"))
                .unwrap_or_else(|e| fail(e));
            let answer = call(rpc, request, http2).await;
            assert_eq!(answer.status, 201, "{:?}", answer.body);
            assert_eq!(answer.header("x-seen-method"), "PUT");
            assert_eq!(
                answer.header("x-seen-target"),
                "/charges/7?currency=eur&x=%20"
            );
            assert_eq!(answer.header("x-seen-host"), "api");
            assert_eq!(answer.header("x-seen-caller"), "app1/production");
            assert_eq!(answer.header("x-seen-entrypoint"), "-");
            assert_eq!(answer.header("x-seen-custom"), "kept");
            // The target's hop-by-hop headers stay on its connection.
            assert_eq!(answer.header("keep-alive"), "");
            assert_eq!(answer.body, "{\"amount\":5}");
        }
        // A named entrypoint comes from the binding.
        let request = Request::builder()
            .method("POST")
            .uri("/v1/service/admin/.opngw/v1/rpc")
            .header("host", "opngw-bindings")
            .header("x-opngw-entrypoint", "Forged")
            .body(body("{}"))
            .unwrap_or_else(|e| fail(e));
        let answer = call(rpc, request, false).await;
        assert_eq!(answer.header("x-seen-entrypoint"), "Admin");
        assert_eq!(answer.header("x-seen-target"), "/.opngw/v1/rpc");
        // Without a rest: the component's root.
        let request = Request::builder()
            .uri("/v1/service/payments")
            .header("host", "opngw-bindings")
            .body(body(""))
            .unwrap_or_else(|e| fail(e));
        assert_eq!(call(rpc, request, false).await.header("x-seen-target"), "/");
        // A body of 5 MiB streamed both ways.
        let large = vec![7u8; 5 << 20];
        let request = Request::builder()
            .method("POST")
            .uri("/v1/service/payments/upload")
            .header("host", "opngw-bindings")
            .body(body(large.clone()))
            .unwrap_or_else(|e| fail(e));
        let answer = call(rpc, request, true).await;
        assert_eq!(answer.body.len(), large.len());
        // Discovery lists the binding by its kind only.
        let request = Request::builder()
            .uri("/v1/bindings")
            .header("host", "opngw-bindings")
            .body(body(""))
            .unwrap_or_else(|e| fail(e));
        let listing: serde_json::Value =
            serde_json::from_slice(&call(rpc, request, false).await.body)
                .unwrap_or_else(|e| fail(e));
        assert_eq!(
            listing["bindings"]["payments"],
            serde_json::json!({ "kind": "service" })
        );
    }

    #[tokio::test]
    async fn rpc_failures_have_codes() {
        let caller = caller().await;
        let rpc =
            listen(move |stream| super::super::serve(stream, Vec::new(), Arc::clone(&caller)))
                .await;
        let get = |path: &'static str| {
            Request::builder()
                .uri(path)
                .header("host", "opngw-bindings")
                .body(body(""))
                .unwrap_or_else(|e| fail(e))
        };
        for (path, status, code) in [
            ("/v1/service/missing/x", 404, "binding_not_found"),
            ("/v1/service/cache/x", 409, "wrong_kind"),
            // The gateway has no ready instance and closes the connection.
            ("/v1/service/down/x", 503, "unavailable"),
            ("/v1/service/broken/x", 503, "unavailable"),
        ] {
            let answer = call(rpc, get(path), false).await;
            assert_eq!(answer.status, status, "{path}");
            assert_eq!(answer.header("x-opngw-error"), code, "{path}");
            let value: serde_json::Value =
                serde_json::from_slice(&answer.body).unwrap_or_else(|e| fail(e));
            assert_eq!(value["error"]["code"], code, "{path}");
        }
        let request = Request::builder()
            .method("POST")
            .uri("/v1/sqlite/payments/query")
            .header("host", "opngw-bindings")
            .body(body("{}"))
            .unwrap_or_else(|e| fail(e));
        assert_eq!(call(rpc, request, false).await.status, 409);
    }

    /// HTTP/2 with prior knowledge to a binding's name (a gRPC channel) goes on as HTTP/2:
    /// `te: trailers` kept, the component as authority, trailers back to the caller.
    #[tokio::test]
    async fn http2_to_a_binding_name_goes_on_as_http2_with_trailers() {
        let caller = caller().await;
        let proxy = listen(move |stream| {
            let caller = Arc::clone(&caller);
            async move { crate::bindings_rpc::serve(stream, Vec::new(), caller).await }
        })
        .await;
        let stream = TcpStream::connect(proxy).await.unwrap_or_else(|e| fail(e));
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap_or_else(|e| fail(e));
        tokio::spawn(connection);
        let request = Request::builder()
            .method("POST")
            .uri("http://payments:80/shop.Payments/Charge")
            .header("te", "trailers")
            .header("x-trailers", "1")
            .header("content-type", "application/grpc")
            .body(body("\0\0\0\0\x02hi"))
            .unwrap_or_else(|e| fail(e));
        let response = sender
            .send_request(request)
            .await
            .unwrap_or_else(|e| fail(e));
        let (parts, incoming) = response.into_parts();
        let answer = Answer {
            status: parts.status,
            headers: parts.headers,
            body: Bytes::new(),
        };
        assert_eq!(answer.status, StatusCode::CREATED);
        assert_eq!(answer.header("x-seen-version"), "HTTP/2.0");
        assert_eq!(answer.header("x-seen-te"), "trailers");
        assert_eq!(answer.header("x-seen-authority"), "api");
        assert_eq!(answer.header("x-seen-target"), "/shop.Payments/Charge");
        assert_eq!(answer.header("x-seen-caller"), "app1/production");
        let collected = incoming.collect().await.unwrap_or_else(|e| fail(e));
        let trailers = collected.trailers().cloned().unwrap_or_default();
        assert_eq!(collected.to_bytes().as_ref(), b"\0\0\0\0\x02hi");
        assert_eq!(
            trailers.get("grpc-status").and_then(|v| v.to_str().ok()),
            Some("0")
        );

        // HTTP/2 to the SDK endpoint's name stays a bindings RPC call.
        let stream = TcpStream::connect(proxy).await.unwrap_or_else(|e| fail(e));
        let (mut sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap_or_else(|e| fail(e));
        tokio::spawn(connection);
        let request = Request::builder()
            .uri("http://opngw-bindings/v1/bindings")
            .body(body(""))
            .unwrap_or_else(|e| fail(e));
        let response = sender
            .send_request(request)
            .await
            .unwrap_or_else(|e| fail(e));
        assert_eq!(response.status(), StatusCode::OK);
    }

    /// HTTP/2 calls reuse the binding's connections: one after another one connection, many at
    /// once only a few (ADR-0162 §4).
    #[tokio::test]
    async fn http2_calls_reuse_few_connections() {
        use crate::bindings_rpc::h2pool::MAX_CONNECTIONS;
        use std::sync::atomic::Ordering;

        let (target, accepted) = target_counted().await;
        let caller = caller_to(target).await;
        let pool_of = Arc::clone(&caller);
        let proxy = listen(move |stream| {
            let caller = Arc::clone(&caller);
            async move { crate::bindings_rpc::serve(stream, Vec::new(), caller).await }
        })
        .await;
        let stream = TcpStream::connect(proxy).await.unwrap_or_else(|e| fail(e));
        let (sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap_or_else(|e| fail(e));
        tokio::spawn(connection);
        let call = |sender: hyper::client::conn::http2::SendRequest<Body>, i: usize| async move {
            let mut sender = sender;
            let request = Request::builder()
                .method("POST")
                .uri(format!("http://payments/call/{i}"))
                .body(body(format!("{i}")))
                .unwrap_or_else(|e| fail(e));
            let response = sender
                .send_request(request)
                .await
                .unwrap_or_else(|e| fail(e));
            assert_eq!(response.status(), StatusCode::CREATED);
            let echoed = response
                .into_body()
                .collect()
                .await
                .unwrap_or_else(|e| fail(e))
                .to_bytes();
            assert_eq!(echoed, format!("{i}").into_bytes());
        };
        for i in 0..20 {
            call(sender.clone(), i).await;
        }
        assert_eq!(
            accepted.load(Ordering::Relaxed),
            1,
            "one after another: one connection"
        );
        for batch in 0..20 {
            let mut calls = tokio::task::JoinSet::new();
            for i in 0..49 {
                calls.spawn(call(sender.clone(), 20 + batch * 49 + i));
            }
            while let Some(done) = calls.join_next().await {
                done.unwrap_or_else(|e| fail(e));
            }
        }
        let opened = accepted.load(Ordering::Relaxed);
        assert!(
            (1..=MAX_CONNECTIONS).contains(&opened),
            "1000 calls, {opened} connections"
        );
        assert!(pool_of.env.h2.len("payments") <= MAX_CONNECTIONS);
    }

    #[tokio::test]
    async fn native_requests_are_forwarded_one_by_one() {
        let caller = caller().await;
        let native = {
            let caller = Arc::clone(&caller);
            listen(move |stream| serve(stream, Vec::new(), Arc::clone(&caller), "payments".into()))
                .await
        };
        // Two requests on one connection.
        let stream = TcpStream::connect(native).await.unwrap_or_else(|e| fail(e));
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .unwrap_or_else(|e| fail(e));
        tokio::spawn(connection);
        for (method, path) in [("POST", "/a?b=1"), ("DELETE", "/c")] {
            let request = Request::builder()
                .method(method)
                .uri(path)
                .header("host", "payments")
                .header("connection", "keep-alive, x-drop")
                .header("keep-alive", "timeout=9")
                .header("x-drop", "1")
                .header("x-opngw-caller", "forged/production")
                .body(body("hi"))
                .unwrap_or_else(|e| fail(e));
            sender.ready().await.unwrap_or_else(|e| fail(e));
            let response = sender
                .send_request(request)
                .await
                .unwrap_or_else(|e| fail(e));
            let (parts, incoming) = response.into_parts();
            let answer = Answer {
                status: parts.status,
                headers: parts.headers,
                body: incoming
                    .collect()
                    .await
                    .unwrap_or_else(|e| fail(e))
                    .to_bytes(),
            };
            assert_eq!(answer.status, 201);
            assert_eq!(answer.header("x-seen-method"), method);
            assert_eq!(answer.header("x-seen-target"), path);
            assert_eq!(answer.header("x-seen-host"), "api");
            assert_eq!(answer.header("x-seen-caller"), "app1/production");
            assert_eq!(answer.header("x-seen-drop"), "-");
            assert_eq!(answer.header("x-seen-keep-alive"), "-");
            assert_eq!(answer.body, "hi");
        }
        let down =
            listen(move |stream| serve(stream, Vec::new(), Arc::clone(&caller), "down".into()))
                .await;
        let request = Request::builder()
            .uri("/")
            .header("host", "down")
            .body(body(""))
            .unwrap_or_else(|e| fail(e));
        let answer = call(down, request, false).await;
        assert_eq!(answer.status, 503);
        assert_eq!(answer.header("x-opngw-error"), "unavailable");
    }
}
