//! Browser Run on the runner (opngw ADR-0130): headless Chromium, a container per session and
//! none while no session is open. The bindings proxy forwards the `browser` bindings' requests
//! over the Unix socket [`SOCKET`] in the directory both share; the runner starts the containers,
//! relays the sessions' CDP `WebSockets`, enforces the tenants' limits and runs quick actions.
//!
//! Paths (Cloudflare's behind its binding): `POST /v1/devtools/browser?keep_alive=<ms>`,
//! `GET|DELETE /v1/devtools/browser/<id>` (an upgrade connects), `GET /v1/sessions`,
//! `GET /v1/history`, `GET /v1/limits` and `POST /quick/<action>`.

mod cdp;
mod egress;
mod live;
mod quick;

pub(crate) use live::Control as LiveControl;

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::header::{CONNECTION, CONTENT_TYPE, HOST, UPGRADE};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::bindings_rpc::browser::{ENVIRONMENT_HEADER, SETTINGS_HEADER, is_upgrade};
use crate::engine::Engine;

/// The socket's name in the shared directory.
pub(crate) const SOCKET: &str = "browser.sock";
/// The browsers' network: an isolated bridge, the runner reaches them from the host.
pub(crate) const NETWORK: &str = "opngw-browsers";
/// Label of every browser container (not `com.opngw.managed`: the reconcile loop keeps away).
pub(crate) const LABEL: &str = "com.opngw.browser";
/// Label with `<tenant>/<session>`.
const SESSION_LABEL: &str = "com.opngw.browser.session";
/// The default image (Chromium's headless shell, pinned).
pub const DEFAULT_IMAGE: &str = "chromedp/headless-shell:159.0.8154.59";
/// Chromium's `DevTools` port in the container (socat in front of Chromium's own).
const CDP_PORT: u16 = 9222;
/// Default `keep_alive` and its lower bound (Cloudflare's).
const KEEP_ALIVE: u64 = 60_000;
const MIN_KEEP_ALIVE: u64 = 10_000;
/// Closed sessions kept per tenant.
const HISTORY: usize = 100;
/// Longest a browser may take to start.
const START: Duration = Duration::from_secs(30);
/// Largest request body (Cloudflare's quick actions take 32 MiB).
const MAX_BODY: usize = 32 << 20;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type Body = BoxBody<Bytes, BoxError>;

/// Cloudflare's close reasons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CloseReason {
    Normal = 1,
    Idle = 2,
    Crashed = 3,
    Evicted = 4,
}

impl CloseReason {
    const fn text(self) -> &'static str {
        match self {
            Self::Normal => "NormalClosure",
            Self::Idle => "BrowserIdle",
            Self::Crashed => "BrowserCrashed",
            Self::Evicted => "SessionEvicted",
        }
    }
}

/// A tenant's limits as the binding carries them (opngw ADR-0130 §4).
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Limits {
    pub tenant: String,
    pub max_concurrent_sessions: u32,
    pub new_sessions_per_minute: u32,
    pub max_keep_alive_ms: u64,
    pub quick_actions_per_minute: u32,
    /// Private networks the environment's browsers may reach (CIDR, ADR-0130 addendum E1).
    #[serde(default)]
    pub allow_networks: Vec<String>,
}

/// One open session.
#[derive(Debug)]
pub(crate) struct Session {
    pub id: String,
    tenant: String,
    /// `<application>/<environment>` of the binding that opened it (none for quick actions).
    environment: String,
    container: String,
    /// Chromium's `DevTools` address and its browser target's path.
    pub address: SocketAddr,
    pub ws_path: String,
    start_time: u64,
    keep_alive: Duration,
    state: Mutex<Activity>,
    /// When each page target was opened, in Unix milliseconds (ADR-0130 L1: targets are listed
    /// in the order they were opened; Chromium keeps no creation time).
    opened: Mutex<HashMap<String, u64>>,
}

#[derive(Debug)]
struct Activity {
    connections: u32,
    connection_id: Option<String>,
    connection_start: Option<u64>,
    last: Instant,
    closing: bool,
    /// Live View viewers connected now (ADR-0130 L1).
    viewers: u32,
    /// Why it ended, once it did.
    reason: Option<CloseReason>,
}

#[derive(Debug, Default)]
struct Tenant {
    sessions: HashMap<String, Arc<Session>>,
    /// Sessions being started (they count against the concurrent sessions).
    starting: u32,
    acquisitions: VecDeque<Instant>,
    quick: VecDeque<Instant>,
    history: VecDeque<Value>,
}

/// The runner's browsers.
#[derive(Debug)]
pub(crate) struct Pool {
    docker: Engine,
    image: String,
    tenants: Mutex<HashMap<String, Tenant>>,
    /// The browsers' only way out; none when it could not start (no session starts then).
    egress: Option<Arc<egress::Egress>>,
    /// Sessions opened or closed: the Live View report goes out at once.
    changed: tokio::sync::Notify,
    /// The control plane (Live View URLs); none in tests.
    control: std::sync::OnceLock<live::Control>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// An answer of the runner: `{"error": {"code", "message"}}` like the bindings RPC's.
#[derive(Debug)]
pub(crate) struct Failure {
    status: u16,
    code: &'static str,
    message: String,
    retry_after: Option<u64>,
}

impl Failure {
    pub(crate) fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            retry_after: None,
        }
    }

    pub(crate) fn response(self) -> Response<Body> {
        let mut builder = Response::builder()
            .status(self.status)
            .header(CONTENT_TYPE, "application/json")
            .header(crate::bindings_rpc::ERROR_HEADER, self.code);
        if let Some(seconds) = self.retry_after {
            builder = builder.header("retry-after", seconds.to_string());
        }
        builder
            .body(full(
                json!({ "error": { "code": self.code, "message": self.message } }).to_string(),
            ))
            .unwrap_or_else(|_| Response::new(empty()))
    }
}

pub(crate) fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed()
}

fn empty() -> Body {
    Empty::new().map_err(|never| match never {}).boxed()
}

pub(crate) fn json_answer(status: u16, value: &Value) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, "application/json")
        .body(full(value.to_string()))
        .unwrap_or_else(|_| Response::new(empty()))
}

/// Serves the proxy on `<dir>/browser.sock` until the process ends; removes browsers a previous
/// run left behind first. `denied_hosts` (the control plane) are never reachable from a browser.
/// With `control`, the sessions are reported and Live View tunnels opened (ADR-0130 L1).
pub async fn run(
    dir: PathBuf,
    docker: Engine,
    image: String,
    denied_hosts: Vec<String>,
    control: Option<live::Control>,
) {
    let path = dir.join(SOCKET);
    let _ = std::fs::remove_file(&path);
    let listener = match tokio::net::UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error, path = %path.display(), "browsers: cannot listen");
            return;
        }
    };
    allow_proxy(&path);
    // Callers wait in the backlog until the browsers of a previous run are gone.
    if let Ok(left) = docker.labeled(LABEL).await {
        for container in left {
            let _ = docker.kill_remove(&container.id).await;
        }
    }
    // The browsers' network is internal; they leave it only through the egress proxy.
    let egress = match docker.ensure_internal_network(NETWORK, LABEL).await {
        Ok(gateway) => egress::Egress::start(gateway, denied_hosts).await,
        Err(error) => Err(error),
    };
    let egress = match egress {
        Ok(egress) => Some(egress),
        Err(error) => {
            tracing::error!(%error, "browsers: no egress proxy, sessions cannot start");
            None
        }
    };
    let pool = Arc::new(Pool {
        docker,
        image,
        tenants: Mutex::new(HashMap::new()),
        egress,
        changed: tokio::sync::Notify::new(),
        control: std::sync::OnceLock::new(),
    });
    if let Some(control) = control {
        live::start(&pool, control);
    }
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let pool = Arc::clone(&pool);
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |request| {
                let pool = Arc::clone(&pool);
                async move { Ok::<_, Infallible>(pool.handle(request).await) }
            });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(stream), service)
                .await;
        });
    }
}

/// The proxy runs as another user: the socket is in the directory only it shares.
fn allow_proxy(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o666));
}

impl Pool {
    async fn handle(self: &Arc<Self>, request: Request<Incoming>) -> Response<Body> {
        match self.route(request).await {
            Ok(response) => response,
            Err(failure) => failure.response(),
        }
    }

    #[allow(clippy::too_many_lines)] // one arm per path of the binding
    async fn route(
        self: &Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Failure> {
        let limits: Limits = request
            .headers()
            .get(SETTINGS_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| serde_json::from_str(v).ok())
            .ok_or_else(|| Failure::new(400, "invalid", "the binding has no browser settings"))?;
        let environment = request
            .headers()
            .get(ENVIRONMENT_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let path = request.uri().path().to_owned();
        let query = request.uri().query().unwrap_or("").to_owned();
        let method = request.method().clone();
        let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
        match (method, segments.as_slice()) {
            // `/v1/acquire`: @cloudflare/puppeteer before its 1.0.
            (Method::POST, ["v1", "devtools", "browser"])
            | (Method::GET | Method::POST, ["v1", "acquire"]) => {
                let session = self.acquire(&limits, &environment, &query).await?;
                Ok(json_answer(200, &json!({ "sessionId": session.id })))
            }
            (Method::GET, ["v1", "devtools", "browser"]) if is_upgrade(request.headers()) => {
                let session = self.acquire(&limits, &environment, &query).await?;
                self.connect(request, &session).await
            }
            // @cloudflare/puppeteer before its 1.0 connects by query.
            (Method::GET, ["v1", "connectDevtools"]) if is_upgrade(request.headers()) => {
                let id = url::form_urlencoded::parse(query.as_bytes())
                    .find(|(k, _)| k == "browser_session")
                    .map(|(_, v)| v.into_owned())
                    .ok_or_else(|| Failure::new(400, "invalid", "browser_session is missing"))?;
                let session = self.session(&limits.tenant, &id)?;
                self.connect(request, &session).await
            }
            (Method::GET, ["v1", "devtools", "browser", id]) => {
                let session = self.session(&limits.tenant, id)?;
                if is_upgrade(request.headers()) {
                    self.connect(request, &session).await
                } else {
                    Ok(json_answer(200, &describe(&session)))
                }
            }
            // Live View (ADR-0130 L2): a signed URL from the control plane.
            (Method::GET, ["v1", "devtools", "browser", id, "live_view"]) => {
                let session = self.session(&limits.tenant, id)?;
                live::url(self, &session, &query).await
            }
            (Method::DELETE, ["v1", "devtools", "browser", id]) => {
                let Ok(session) = self.session(&limits.tenant, id) else {
                    return Ok(json_answer(200, &json!({ "status": "closed" })));
                };
                let pool = Arc::clone(self);
                tokio::spawn(async move { pool.close(&session, CloseReason::Normal).await });
                Ok(json_answer(200, &json!({ "status": "closing" })))
            }
            (Method::GET, ["v1", "sessions"]) => {
                let sessions: Vec<Value> = self
                    .sessions(&limits.tenant)
                    .iter()
                    .map(|s| describe(s))
                    .collect();
                Ok(json_answer(200, &json!({ "sessions": sessions })))
            }
            (Method::GET, ["v1", "history"]) => {
                let history: Vec<Value> = self.with_tenant(&limits.tenant, |t| {
                    t.history
                        .iter()
                        .rev()
                        .map(|h| {
                            let mut h = h.clone();
                            if let Some(h) = h.as_object_mut() {
                                h.remove("environment");
                            }
                            h
                        })
                        .collect()
                });
                Ok(json_answer(200, &json!({ "history": history })))
            }
            (Method::GET, ["v1", "limits"]) => Ok(json_answer(200, &self.limits(&limits))),
            (Method::POST, ["quick", action]) => {
                let action = (*action).to_owned();
                let body = http_body_util::Limited::new(request.into_body(), MAX_BODY)
                    .collect()
                    .await
                    .map(http_body_util::Collected::to_bytes);
                let Ok(body) = body else {
                    return Ok(quick::failure(
                        413,
                        2000,
                        &format!("Request body exceeds the {MAX_BODY}-byte limit."),
                    ));
                };
                tracing::debug!(environment, action, "browser quick action");
                Ok(quick::run(self, &limits, &action, &body).await)
            }
            (_, ["v1", "devtools", "browser", ..] | ["v1", "sessions" | "history" | "limits"]) => {
                Err(Failure::new(
                    405,
                    "method_not_allowed",
                    "method not allowed",
                ))
            }
            _ => Err(Failure::new(404, "unknown", "no such browser call")),
        }
    }

    fn with_tenant<T>(&self, tenant: &str, f: impl FnOnce(&mut Tenant) -> T) -> T {
        let mut tenants = self.tenants.lock().unwrap_or_else(PoisonError::into_inner);
        f(tenants.entry(tenant.to_owned()).or_default())
    }

    fn sessions(&self, tenant: &str) -> Vec<Arc<Session>> {
        self.with_tenant(tenant, |t| {
            let mut list: Vec<Arc<Session>> = t.sessions.values().cloned().collect();
            list.sort_by_key(|s| s.start_time);
            list
        })
    }

    fn session(&self, tenant: &str, id: &str) -> Result<Arc<Session>, Failure> {
        self.with_tenant(tenant, |t| t.sessions.get(id).cloned())
            .ok_or_else(|| Failure::new(404, "session_not_found", format!("no session {id}")))
    }

    /// `GET /v1/limits` in Cloudflare's shape.
    fn limits(&self, limits: &Limits) -> Value {
        let now = Instant::now();
        self.with_tenant(&limits.tenant, |t| {
            prune(&mut t.acquisitions, now);
            let open = u32::try_from(t.sessions.len()).unwrap_or(u32::MAX) + t.starting;
            let by_rate = limits
                .new_sessions_per_minute
                .saturating_sub(u32::try_from(t.acquisitions.len()).unwrap_or(u32::MAX));
            let wait = if by_rate == 0 {
                t.acquisitions.front().map_or(0, |first| {
                    u64::try_from(
                        Duration::from_mins(1)
                            .saturating_sub(now - *first)
                            .as_millis(),
                    )
                    .unwrap_or(0)
                })
            } else {
                0
            };
            let active: Vec<Value> = t.sessions.keys().map(|id| json!({ "id": id })).collect();
            json!({
                "activeSessions": active,
                "maxConcurrentSessions": limits.max_concurrent_sessions,
                "allowedBrowserAcquisitions": by_rate.min(limits.max_concurrent_sessions.saturating_sub(open)),
                "timeUntilNextAllowedBrowserAcquisition": wait,
            })
        })
    }

    /// Opens a session for `POST /v1/devtools/browser`: limits first, then a container.
    async fn acquire(
        self: &Arc<Self>,
        limits: &Limits,
        environment: &str,
        query: &str,
    ) -> Result<Arc<Session>, Failure> {
        let mut keep_alive = KEEP_ALIVE;
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            if key == "keep_alive" {
                keep_alive = value
                    .parse()
                    .map_err(|_| Failure::new(400, "invalid", "keep_alive is not a number"))?;
            }
        }
        if !(MIN_KEEP_ALIVE..=limits.max_keep_alive_ms).contains(&keep_alive) {
            return Err(Failure::new(
                400,
                "invalid",
                format!(
                    "keep_alive must be between {MIN_KEEP_ALIVE} and {} ms",
                    limits.max_keep_alive_ms
                ),
            ));
        }
        let now = Instant::now();
        self.with_tenant(&limits.tenant, |t| {
            prune(&mut t.acquisitions, now);
            if t.acquisitions.len() >= limits.new_sessions_per_minute as usize {
                let wait = t.acquisitions.front().map_or(60, |f| {
                    Duration::from_mins(1).saturating_sub(now - *f).as_secs() + 1
                });
                let mut failure = Failure::new(429, "rate_limited", "Rate limit exceeded");
                failure.retry_after = Some(wait);
                return Err(failure);
            }
            if t.sessions.len() + t.starting as usize >= limits.max_concurrent_sessions as usize {
                return Err(Failure::new(
                    429,
                    "too_many_sessions",
                    format!(
                        "Too many concurrent browser sessions (maxConcurrentSessions {})",
                        limits.max_concurrent_sessions
                    ),
                ));
            }
            t.acquisitions.push_back(now);
            t.starting += 1;
            Ok(())
        })?;
        self.open(limits, environment, Duration::from_millis(keep_alive))
            .await
    }

    /// Starts a container for a session counted in `starting`; watches it until it ends.
    pub(crate) async fn open(
        self: &Arc<Self>,
        limits: &Limits,
        environment: &str,
        keep_alive: Duration,
    ) -> Result<Arc<Session>, Failure> {
        let tenant = limits.tenant.as_str();
        let started = self.start(limits, environment, keep_alive).await;
        self.with_tenant(tenant, |t| {
            t.starting = t.starting.saturating_sub(1);
            if let Ok(session) = &started {
                t.sessions.insert(session.id.clone(), Arc::clone(session));
            }
        });
        let session = started?;
        let pool = Arc::clone(self);
        let watched = Arc::clone(&session);
        tokio::spawn(async move { pool.watch(watched).await });
        self.changed.notify_one();
        Ok(session)
    }

    /// Reserves a slot for a session not counted against new sessions per minute (quick
    /// actions); `Err` when the tenant's concurrent sessions are used up.
    pub(crate) fn reserve(&self, limits: &Limits) -> Result<(), Failure> {
        self.with_tenant(&limits.tenant, |t| {
            if t.sessions.len() + t.starting as usize >= limits.max_concurrent_sessions as usize {
                return Err(Failure::new(
                    429,
                    "too_many_sessions",
                    "Rate limit exceeded",
                ));
            }
            t.starting += 1;
            Ok(())
        })
    }

    /// Counts a quick action; `Err` with the seconds to wait when the minute's are used up.
    pub(crate) fn count_quick(&self, limits: &Limits) -> Result<(), u64> {
        let now = Instant::now();
        self.with_tenant(&limits.tenant, |t| {
            prune(&mut t.quick, now);
            if t.quick.len() >= limits.quick_actions_per_minute as usize {
                return Err(t.quick.front().map_or(60, |f| {
                    Duration::from_mins(1).saturating_sub(now - *f).as_secs() + 1
                }));
            }
            t.quick.push_back(now);
            Ok(())
        })
    }

    async fn start(
        &self,
        limits: &Limits,
        environment: &str,
        keep_alive: Duration,
    ) -> Result<Arc<Session>, Failure> {
        let tenant = limits.tenant.as_str();
        let id = uuid::Uuid::new_v4().to_string();
        let unavailable = |e: String| {
            Failure::new(
                503,
                "unavailable",
                format!("the browser did not start: {e}"),
            )
        };
        if !self
            .docker
            .has_image(&self.image)
            .await
            .map_err(unavailable)?
        {
            self.docker
                .pull(&self.image, None)
                .await
                .map_err(unavailable)?;
        }
        let egress = self
            .egress
            .as_ref()
            .ok_or_else(|| unavailable("the egress filter is not running".into()))?;
        let allowed: Vec<egress::Cidr> = limits
            .allow_networks
            .iter()
            .filter_map(|n| egress::Cidr::parse(n))
            .collect();
        let config = container_config(&self.image, tenant, &id, egress.address);
        let name = format!("opngw-browser-{id}");
        let container = self
            .docker
            .create_config(&name, &config)
            .await
            .map_err(unavailable)?;
        let started = async {
            self.docker.start(&container).await?;
            let attached = self.docker.attachments(&container).await?;
            let ip = attached
                .get(NETWORK)
                .and_then(|(address, _)| address.split('/').next())
                .and_then(|ip| ip.parse().ok())
                .ok_or("the browser has no address")?;
            let address = SocketAddr::new(ip, CDP_PORT);
            let ws_path = tokio::time::timeout(START, devtools_path(address))
                .await
                .map_err(|_| "Chromium did not answer within 30 s".to_owned())?;
            Ok::<_, String>((address, ws_path))
        }
        .await;
        let (address, ws_path) = match started {
            Ok(found) => found,
            Err(error) => {
                let _ = self.docker.kill_remove(&container).await;
                return Err(unavailable(error));
            }
        };
        egress.allow(address.ip(), allowed);
        tracing::info!(tenant, session = id, "browser session started");
        Ok(Arc::new(Session {
            id,
            tenant: tenant.to_owned(),
            environment: environment.to_owned(),
            container,
            address,
            ws_path,
            start_time: now_ms(),
            keep_alive,
            state: Mutex::new(Activity {
                connections: 0,
                connection_id: None,
                connection_start: None,
                last: Instant::now(),
                closing: false,
                viewers: 0,
                reason: None,
            }),
            opened: Mutex::new(HashMap::new()),
        }))
    }

    /// Ends a session after `keep_alive` without a connection, or when Chromium exits.
    async fn watch(self: Arc<Self>, session: Arc<Session>) {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        let mut checks = 0u32;
        loop {
            tick.tick().await;
            let (idle, closing) = {
                let state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    state.connections == 0 && state.last.elapsed() >= session.keep_alive,
                    state.closing,
                )
            };
            if closing {
                return;
            }
            if idle {
                self.close(&session, CloseReason::Idle).await;
                return;
            }
            checks += 1;
            if checks.is_multiple_of(5) {
                match self.docker.status(&session.container).await {
                    Ok((true, _)) => {}
                    Ok((false, code)) => {
                        let reason = if code == Some(0) {
                            CloseReason::Normal
                        } else {
                            CloseReason::Crashed
                        };
                        self.close(&session, reason).await;
                        return;
                    }
                    Err(_) => {
                        self.close(&session, CloseReason::Evicted).await;
                        return;
                    }
                }
            }
        }
    }

    /// Removes a session's container and records it in the history (once).
    pub(crate) async fn close(&self, session: &Session, reason: CloseReason) {
        {
            let mut state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.closing {
                return;
            }
            state.closing = true;
            state.reason = Some(reason);
        }
        let _ = self.docker.kill_remove(&session.container).await;
        if let Some(egress) = &self.egress {
            egress.forget(session.address.ip());
        }
        let record = json!({
            "environment": session.environment,
            "sessionId": session.id,
            "startTime": session.start_time,
            "endTime": now_ms(),
            "closeReason": reason as u8,
            "closeReasonText": reason.text(),
        });
        self.with_tenant(&session.tenant, |t| {
            t.sessions.remove(&session.id);
            t.history.push_back(record);
            while t.history.len() > HISTORY {
                t.history.pop_front();
            }
        });
        self.changed.notify_one();
        tracing::info!(
            tenant = session.tenant,
            session = session.id,
            reason = reason.text(),
            "browser session ended"
        );
    }

    /// Joins the caller's WebSocket with the session's CDP endpoint.
    async fn connect(
        self: &Arc<Self>,
        mut request: Request<Incoming>,
        session: &Arc<Session>,
    ) -> Result<Response<Body>, Failure> {
        let upgrade = hyper::upgrade::on(&mut request);
        let (mut parts, _) = request.into_parts();
        parts.uri = session
            .ws_path
            .parse()
            .map_err(|_| Failure::new(502, "unavailable", "invalid DevTools path"))?;
        parts.version = hyper::Version::HTTP_11;
        for name in [ENVIRONMENT_HEADER, SETTINGS_HEADER] {
            parts.headers.remove(name);
        }
        let host = session.address.to_string();
        parts.headers.insert(
            HOST,
            host.parse()
                .map_err(|_| Failure::new(502, "unavailable", "invalid address"))?,
        );
        parts.headers.insert(
            CONNECTION,
            hyper::header::HeaderValue::from_static("upgrade"),
        );
        parts.headers.insert(
            UPGRADE,
            hyper::header::HeaderValue::from_static("websocket"),
        );
        let unavailable = || Failure::new(502, "unavailable", "the browser is not reachable");
        let stream = tokio::net::TcpStream::connect(session.address)
            .await
            .map_err(|_| unavailable())?;
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|_| unavailable())?;
        tokio::spawn(async move {
            let _ = connection.with_upgrades().await;
        });
        let mut response = sender
            .send_request(Request::from_parts(parts, empty()))
            .await
            .map_err(|_| unavailable())?;
        if response.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Err(Failure::new(
                502,
                "unavailable",
                "the browser refused the connection",
            ));
        }
        let upstream = hyper::upgrade::on(&mut response);
        let connection_id = uuid::Uuid::new_v4().to_string();
        {
            let mut state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.connections += 1;
            state.connection_id = Some(connection_id);
            state.connection_start = Some(now_ms());
        }
        let held = Arc::clone(session);
        tokio::spawn(async move {
            if let (Ok(client), Ok(server)) = (upgrade.await, upstream.await) {
                let (mut client, mut server) = (TokioIo::new(client), TokioIo::new(server));
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            }
            let mut state = held.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.connections = state.connections.saturating_sub(1);
            state.last = Instant::now();
            if state.connections == 0 {
                state.connection_id = None;
                state.connection_start = None;
            }
        });
        let mut out = Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header("cf-browser-session-id", &session.id);
        for name in [
            "upgrade",
            "connection",
            "sec-websocket-accept",
            "sec-websocket-protocol",
            "sec-websocket-extensions",
        ] {
            if let Some(v) = response.headers().get(name) {
                out = out.header(name, v);
            }
        }
        out.body(empty())
            .map_err(|e| Failure::new(502, "unavailable", e.to_string()))
    }
}

/// Drops entries older than a minute.
fn prune(window: &mut VecDeque<Instant>, now: Instant) {
    while window
        .front()
        .is_some_and(|t| now.duration_since(*t) >= Duration::from_mins(1))
    {
        window.pop_front();
    }
}

/// `{sessionId, startTime, connectionId?, connectionStartTime?}`.
fn describe(session: &Session) -> Value {
    let state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
    let mut value = json!({ "sessionId": session.id, "startTime": session.start_time });
    if let (Some(id), Some(start)) = (&state.connection_id, state.connection_start) {
        value["connectionId"] = json!(id);
        value["connectionStartTime"] = json!(start);
    }
    value
}

/// The user a browser session runs as (opngw ADR-0169 notes, B2b): nobody, as isolates and class
/// hosts. The image itself runs as root; Chromium needs only `/tmp` (profile, `HOME`) and
/// `/dev/shm`, both writable for any user.
pub(crate) const BROWSER_USER: &str = "65534:65534";

/// A browser container (opngw ADR-0130 §2): the container is the sandbox.
pub(crate) fn container_config(image: &str, tenant: &str, id: &str, proxy: SocketAddr) -> Value {
    json!({
        "Image": image,
        "User": BROWSER_USER,
        // The image's run.sh starts Chromium (`--no-sandbox`, DevTools on 127.0.0.1:9223: newer
        // Chromium ignores `--remote-debugging-address`) and socat from 0.0.0.0:9222 to it.
        "Cmd": [
            "--user-data-dir=/tmp/profile",
            "--no-first-run",
            "--no-default-browser-check",
            "--hide-scrollbars",
            "--mute-audio",
            "--disable-gpu",
            // Everything, loopback included, goes through the egress filter (addendum E1).
            format!("--proxy-server=http://{proxy}"),
            "--proxy-bypass-list=<-loopback>",
            "about:blank",
        ],
        "Env": ["HOME=/tmp"],
        "Labels": { LABEL: "true", SESSION_LABEL: format!("{tenant}/{id}") },
        "HostConfig": {
            "NetworkMode": NETWORK,
            "Memory": 1_i64 << 30,
            "NanoCpus": 1_000_000_000_i64,
            "PidsLimit": 512,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges"],
            "ReadonlyRootfs": true,
            "Tmpfs": { "/tmp": "rw,nosuid,nodev,size=1g" },
            "ShmSize": 2_i64 << 30,
        },
    })
}

/// The path of Chromium's browser target (`/devtools/browser/<uuid>`) from `/json/version`,
/// asked until Chromium answers.
async fn devtools_path(address: SocketAddr) -> String {
    loop {
        if let Ok(path) = version(address).await {
            return path;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn version(address: SocketAddr) -> Result<String, String> {
    let stream = tokio::net::TcpStream::connect(address)
        .await
        .map_err(|e| e.to_string())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(connection);
    let request = Request::get("/json/version")
        .header(HOST, address.to_string())
        .body(empty())
        .map_err(|e| e.to_string())?;
    let response = sender
        .send_request(request)
        .await
        .map_err(|e| e.to_string())?;
    let body = response
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    let value: Value = serde_json::from_slice(&body).map_err(|e| e.to_string())?;
    let url = value["webSocketDebuggerUrl"]
        .as_str()
        .ok_or("no webSocketDebuggerUrl")?;
    let path = url
        .split_once("/devtools/")
        .map(|(_, rest)| format!("/devtools/{rest}"))
        .ok_or("unexpected webSocketDebuggerUrl")?;
    Ok(path)
}

#[cfg(test)]
mod tests;
