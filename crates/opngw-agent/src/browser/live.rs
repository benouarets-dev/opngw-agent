//! Live View (opngw ADR-0130 addendum L1–L3): the runner reports its sessions to the control
//! plane, takes its commands (open a tunnel, close a session) and, per viewer, speaks CDP to the
//! session's Chromium on a connection of its own, translating screencast frames, page and target
//! changes into the JSON frames of L3 and the viewer's input into `Input.dispatch*`.
//!
//! The runner's opngw-proto predates these calls, so their messages are declared here
//! (`opngw.runner.v1`, field numbers as in runner.proto) and called by path.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};

use http_body_util::BodyExt;
use hyper::Request;
use hyper::header::HOST;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tokio::sync::{RwLock, broadcast, mpsc};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use super::cdp::Cdp;
use super::{Body, CloseReason, Failure, Pool, Session, empty, json_answer};
use crate::run::authorized;

const BROWSER_SESSIONS: &str = "/opngw.runner.v1.Runner/BrowserSessions";
const BROWSER_COMMANDS: &str = "/opngw.runner.v1.Runner/BrowserCommands";
const LIVE_VIEW: &str = "/opngw.runner.v1.Runner/LiveView";
const LIVE_VIEW_URL: &str = "/opngw.runner.v1.Runner/LiveViewUrl";

/// The report goes out on every change, at most this often while nothing changes.
const REPORT: Duration = Duration::from_secs(10);
/// How often targets are looked at for changes.
const LOOK: Duration = Duration::from_secs(2);
/// A control plane without these calls is asked again after this.
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(5);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Viewers per session.
const MAX_VIEWERS: u32 = 4;
/// Input messages per second of a viewer.
const MAX_INPUT: usize = 120;
/// Frames sent and not yet acknowledged by the viewer.
const IN_FLIGHT: u64 = 2;
/// A frame larger than this lowers the quality.
const MAX_FRAME: usize = 1 << 20;
const CALL: Duration = Duration::from_secs(10);

/// `opngw.runner.v1.BrowserSessionsReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserSessionsReport {
    #[prost(message, repeated, tag = "1")]
    pub sessions: Vec<BrowserSessionInfo>,
    #[prost(message, repeated, tag = "2")]
    pub history: Vec<BrowserHistoryEntry>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserSessionInfo {
    #[prost(string, tag = "1")]
    pub tenant: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    #[prost(string, tag = "3")]
    pub session_id: String,
    #[prost(uint64, tag = "4")]
    pub start_time: u64,
    #[prost(string, tag = "5")]
    pub connection_id: String,
    #[prost(uint64, tag = "6")]
    pub connection_start_time: u64,
    #[prost(uint32, tag = "7")]
    pub viewers: u32,
    #[prost(message, repeated, tag = "8")]
    pub targets: Vec<BrowserTarget>,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserTarget {
    #[prost(string, tag = "1")]
    pub target_id: String,
    #[prost(string, tag = "2")]
    pub r#type: String,
    #[prost(string, tag = "3")]
    pub url: String,
    #[prost(string, tag = "4")]
    pub title: String,
    /// Unix milliseconds the runner first saw it; targets are listed by it.
    #[prost(uint64, tag = "5")]
    pub open_time: u64,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserHistoryEntry {
    #[prost(string, tag = "1")]
    pub tenant: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    #[prost(string, tag = "3")]
    pub session_id: String,
    #[prost(uint64, tag = "4")]
    pub start_time: u64,
    #[prost(uint64, tag = "5")]
    pub end_time: u64,
    #[prost(uint32, tag = "6")]
    pub close_reason: u32,
    #[prost(string, tag = "7")]
    pub close_reason_text: String,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserSessionsResponse {}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserCommandsRequest {}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct BrowserCommand {
    #[prost(string, tag = "1")]
    pub tunnel: String,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(string, tag = "3")]
    pub session_id: String,
    #[prost(string, tag = "4")]
    pub target_id: String,
    #[prost(string, tag = "5")]
    pub mode: String,
    #[prost(bool, tag = "6")]
    pub close_session: bool,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct LiveViewMessage {
    #[prost(string, tag = "1")]
    pub tunnel: String,
    #[prost(string, tag = "2")]
    pub text: String,
    #[prost(uint32, tag = "3")]
    pub close_code: u32,
    #[prost(string, tag = "4")]
    pub close_reason: String,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct LiveViewUrlRequest {
    #[prost(string, tag = "1")]
    pub tenant: String,
    #[prost(string, tag = "2")]
    pub environment: String,
    #[prost(string, tag = "3")]
    pub session_id: String,
    #[prost(string, tag = "4")]
    pub target_id: String,
    #[prost(string, tag = "5")]
    pub mode: String,
    #[prost(uint64, tag = "6")]
    pub expires_in_ms: u64,
}

#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct LiveViewUrlResponse {
    #[prost(string, tag = "1")]
    pub live_view_url: String,
    #[prost(uint64, tag = "2")]
    pub expires_at: u64,
}

/// The runner's connection to the control plane.
#[derive(Debug, Clone)]
pub(crate) struct Control {
    pub channel: Channel,
    pub token: Arc<RwLock<String>>,
}

impl Control {
    async fn grpc(&self) -> Result<tonic::client::Grpc<Channel>, tonic::Status> {
        let mut client = tonic::client::Grpc::new(self.channel.clone());
        client
            .ready()
            .await
            .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
        Ok(client)
    }

    async fn request<T>(&self, message: T) -> Result<tonic::Request<T>, tonic::Status> {
        authorized(message, &self.token.read().await).map_err(tonic::Status::internal)
    }
}

/// Reports the sessions and takes commands until the process ends.
pub(super) fn start(pool: &Arc<Pool>, control: Control) {
    let _ = pool.control.set(control.clone());
    tokio::spawn(report(Arc::clone(pool), control.clone()));
    tokio::spawn(commands(Arc::clone(pool), control));
}

/// `GET …/v1/devtools/browser/<id>/live_view?target_id&mode&expires_in_ms`: Cloudflare's
/// `getLiveView` answer, signed by the control plane.
pub(super) async fn url(
    pool: &Pool,
    session: &Session,
    query: &str,
) -> Result<hyper::Response<Body>, Failure> {
    let control = pool
        .control
        .get()
        .ok_or_else(|| Failure::new(503, "unavailable", "Live View needs the control plane"))?;
    let mut request = LiveViewUrlRequest {
        tenant: session.tenant.clone(),
        environment: session.environment.clone(),
        session_id: session.id.clone(),
        mode: "view".into(),
        ..Default::default()
    };
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "target_id" | "targetId" => request.target_id = value.into_owned(),
            "mode" if value == "view" || value == "interactive" => {
                request.mode = value.into_owned();
            }
            "mode" => return Err(Failure::new(400, "invalid", "mode is view or interactive")),
            "expires_in_ms" | "liveViewUrlExpiresInMs" => {
                request.expires_in_ms = value
                    .parse::<u64>()
                    .ok()
                    .filter(|ms| (1..=3_600_000).contains(ms))
                    .ok_or_else(|| {
                        Failure::new(400, "invalid", "expires_in_ms is 1 to 3 600 000")
                    })?;
            }
            _ => {}
        }
    }
    if !request.target_id.is_empty()
        && !targets(session)
            .await
            .iter()
            .any(|t| t.target_id == request.target_id)
    {
        return Err(Failure::new(404, "target_not_found", "no such target"));
    }
    let failed = |status: tonic::Status| Failure::new(502, "unavailable", status.message());
    let mut client = control.grpc().await.map_err(failed)?;
    let answer = client
        .unary(
            control.request(request).await.map_err(failed)?,
            PathAndQuery::from_static(LIVE_VIEW_URL),
            tonic_prost::ProstCodec::<LiveViewUrlRequest, LiveViewUrlResponse>::default(),
        )
        .await
        .map_err(failed)?
        .into_inner();
    Ok(json_answer(
        200,
        &json!({
            "liveViewUrl": answer.live_view_url,
            "devtoolsFrontendUrl": answer.live_view_url,
            "expiresAt": answer.expires_at,
        }),
    ))
}

/// A session's page targets from Chromium's `/json/list`, in the order they were opened.
async fn targets(session: &Session) -> Vec<BrowserTarget> {
    let Ok(Ok(list)) = tokio::time::timeout(
        Duration::from_secs(2),
        get_json(session.address, "/json/list"),
    )
    .await
    else {
        return Vec::new();
    };
    let mut targets: Vec<BrowserTarget> = list
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| t["type"] == "page")
        .map(|t| BrowserTarget {
            target_id: t["id"].as_str().unwrap_or_default().to_owned(),
            r#type: "page".into(),
            url: t["url"].as_str().unwrap_or_default().to_owned(),
            title: t["title"].as_str().unwrap_or_default().to_owned(),
            open_time: 0,
        })
        .collect();
    let ids: Vec<&str> = targets.iter().map(|t| t.target_id.as_str()).collect();
    let times = session.opened_at(&ids);
    for (target, time) in targets.iter_mut().zip(times) {
        target.open_time = time;
    }
    targets.sort_by_key(|t| t.open_time);
    targets
}

impl Session {
    /// When each of `ids` (as Chromium lists them) was opened, in Unix milliseconds.
    fn opened_at(&self, ids: &[&str]) -> Vec<u64> {
        let mut opened = self.opened.lock().unwrap_or_else(PoisonError::into_inner);
        stamp(&mut opened, ids, super::now_ms())
    }
}

/// Stamps the targets `ids` not seen before and answers every one's stamp. Chromium keeps no
/// creation time and lists the most recently active target first, so a target is stamped when
/// the runner first sees it; the ones new in one look are stamped from the end of the list
/// (oldest first), each later than every stamp before. Targets no longer listed are forgotten.
fn stamp(opened: &mut HashMap<String, u64>, ids: &[&str], now: u64) -> Vec<u64> {
    opened.retain(|id, _| ids.contains(&id.as_str()));
    let mut next = opened.values().max().map_or(now, |last| now.max(last + 1));
    for id in ids.iter().rev() {
        if !opened.contains_key(*id) {
            opened.insert((*id).to_owned(), next);
            next += 1;
        }
    }
    ids.iter().map(|id| opened[*id]).collect()
}

async fn get_json(address: SocketAddr, path: &str) -> Result<Value, String> {
    let stream = tokio::net::TcpStream::connect(address)
        .await
        .map_err(|e| e.to_string())?;
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(connection);
    let request = Request::get(path)
        .header(HOST, address.to_string())
        .body(empty())
        .map_err(|e| e.to_string())?;
    let body = sender
        .send_request(request)
        .await
        .map_err(|e| e.to_string())?
        .into_body()
        .collect()
        .await
        .map_err(|e| e.to_string())?
        .to_bytes();
    serde_json::from_slice(&body).map_err(|e| e.to_string())
}

impl Pool {
    /// Every open session with its targets and the history of every tenant.
    async fn snapshot(&self) -> BrowserSessionsReport {
        let (sessions, history): (Vec<Arc<Session>>, Vec<Value>) = {
            let tenants = self.tenants.lock().unwrap_or_else(PoisonError::into_inner);
            (
                tenants
                    .values()
                    .flat_map(|t| t.sessions.values().cloned())
                    .collect(),
                tenants
                    .values()
                    .flat_map(|t| t.history.iter().rev().cloned())
                    .collect(),
            )
        };
        let mut report = BrowserSessionsReport::default();
        for session in sessions {
            if session.environment.is_empty() {
                continue; // quick actions
            }
            let (connection_id, connection_start_time, viewers) = {
                let state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
                (
                    state.connection_id.clone().unwrap_or_default(),
                    state.connection_start.unwrap_or_default(),
                    state.viewers,
                )
            };
            report.sessions.push(BrowserSessionInfo {
                tenant: session.tenant.clone(),
                environment: session.environment.clone(),
                session_id: session.id.clone(),
                start_time: session.start_time,
                connection_id,
                connection_start_time,
                viewers,
                targets: targets(&session).await,
            });
        }
        report.sessions.sort_by_key(|s| s.start_time);
        let text = |v: &Value, k: &str| v[k].as_str().unwrap_or_default().to_owned();
        for h in history {
            if h["environment"].as_str().unwrap_or_default().is_empty() {
                continue;
            }
            report.history.push(BrowserHistoryEntry {
                tenant: String::new(),
                environment: text(&h, "environment"),
                session_id: text(&h, "sessionId"),
                start_time: h["startTime"].as_u64().unwrap_or_default(),
                end_time: h["endTime"].as_u64().unwrap_or_default(),
                close_reason: u32::try_from(h["closeReason"].as_u64().unwrap_or_default())
                    .unwrap_or_default(),
                close_reason_text: text(&h, "closeReasonText"),
            });
        }
        report
    }
}

/// Sends the report on every change and every [`REPORT`].
async fn report(pool: Arc<Pool>, control: Control) {
    let mut last: Option<BrowserSessionsReport> = None;
    let mut sent = Instant::now();
    let mut unsupported_until: Option<Instant> = None;
    let mut look = tokio::time::interval(LOOK);
    loop {
        tokio::select! {
            _ = look.tick() => {}
            () = pool.changed.notified() => {}
        }
        if unsupported_until.is_some_and(|u| Instant::now() < u) {
            continue;
        }
        let report = pool.snapshot().await;
        if last.as_ref() == Some(&report) && sent.elapsed() < REPORT {
            continue;
        }
        let call = async {
            let mut client = control.grpc().await?;
            client
                .unary(
                    control.request(report.clone()).await?,
                    PathAndQuery::from_static(BROWSER_SESSIONS),
                    tonic_prost::ProstCodec::<BrowserSessionsReport, BrowserSessionsResponse>::default(),
                )
                .await
        };
        match call.await {
            Ok(_) => {
                last = Some(report);
                sent = Instant::now();
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane takes no browser sessions");
                unsupported_until = Some(Instant::now() + UNSUPPORTED_RETRY);
            }
            Err(status) => tracing::debug!(error = status.message(), "cannot report browsers"),
        }
    }
}

/// Takes the control plane's commands: Live View tunnels and closing sessions.
async fn commands(pool: Arc<Pool>, control: Control) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let stream = async {
            let mut client = control.grpc().await?;
            client
                .server_streaming(
                    control.request(BrowserCommandsRequest {}).await?,
                    PathAndQuery::from_static(BROWSER_COMMANDS),
                    tonic_prost::ProstCodec::<BrowserCommandsRequest, BrowserCommand>::default(),
                )
                .await
        };
        match stream.await {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut commands = response.into_inner();
                while let Ok(Some(command)) = commands.message().await {
                    let pool = Arc::clone(&pool);
                    if command.close_session {
                        let session = pool.session(&command.tenant, &command.session_id);
                        if let Ok(session) = session {
                            tokio::spawn(async move {
                                pool.close(&session, CloseReason::Normal).await;
                            });
                        }
                    } else {
                        tokio::spawn(tunnel(pool, control.clone(), command));
                    }
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::debug!(error = status.message(), "no browser commands"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// One viewer's tunnel.
async fn tunnel(pool: Arc<Pool>, control: Control, command: BrowserCommand) {
    let (tx, rx) = mpsc::channel::<LiveViewMessage>(16);
    let id = command.tunnel.clone();
    let _ = tx
        .send(LiveViewMessage {
            tunnel: id.clone(),
            ..Default::default()
        })
        .await;
    let opened = async {
        let mut client = control.grpc().await?;
        client
            .streaming(
                control
                    .request(tokio_stream::wrappers::ReceiverStream::new(rx))
                    .await?,
                PathAndQuery::from_static(LIVE_VIEW),
                tonic_prost::ProstCodec::<LiveViewMessage, LiveViewMessage>::default(),
            )
            .await
    };
    let mut incoming = match opened.await {
        Ok(response) => response.into_inner(),
        Err(status) => {
            tracing::debug!(error = status.message(), "cannot open a Live View tunnel");
            return;
        }
    };
    let out = Out { tx, tunnel: id };
    let Ok(session) = pool.session(&command.tenant, &command.session_id) else {
        out.close(4404, "the session is gone").await;
        finish(out, incoming).await;
        return;
    };
    let interactive = command.mode == "interactive";
    let admitted = {
        let mut state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
        let admitted = state.viewers < MAX_VIEWERS;
        if admitted {
            state.viewers += 1;
            // An interactive viewer keeps the session alive like a connection (L1).
            if interactive {
                state.connections += 1;
            }
        }
        admitted
    };
    if !admitted {
        out.error("rate_limited", "at most 4 viewers per session")
            .await;
        out.close(1008, "viewer limit reached").await;
        finish(out, incoming).await;
        return;
    }
    pool.changed.notify_one();
    let (code, reason) = match View::open(&session, &command, &out).await {
        Ok(mut view) => view.run(&session, &mut incoming).await,
        Err((code, reason)) => (code, reason),
    };
    {
        let mut state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.viewers = state.viewers.saturating_sub(1);
        if interactive {
            state.connections = state.connections.saturating_sub(1);
            state.last = Instant::now();
        }
    }
    pool.changed.notify_one();
    out.close(code, &reason).await;
    finish(out, incoming).await;
}

/// Ends the request stream and waits until the control plane ends its answer, so the last
/// messages (`closed`, the close code) are sent before the call is dropped: dropping the answer
/// first resets the HTTP/2 stream and loses them.
async fn finish(out: Out, mut incoming: tonic::Streaming<LiveViewMessage>) {
    drop(out);
    let _ = tokio::time::timeout(Duration::from_secs(5), async {
        while let Ok(Some(_)) = incoming.message().await {}
    })
    .await;
}

/// The tunnel's way to the control plane.
struct Out {
    tx: mpsc::Sender<LiveViewMessage>,
    tunnel: String,
}

impl Out {
    async fn send(&self, value: &Value) -> bool {
        self.tx
            .send(LiveViewMessage {
                tunnel: self.tunnel.clone(),
                text: value.to_string(),
                ..Default::default()
            })
            .await
            .is_ok()
    }

    async fn error(&self, code: &str, message: &str) {
        self.send(&json!({ "type": "error", "code": code, "message": message }))
            .await;
    }

    async fn close(&self, code: u32, reason: &str) {
        let _ = self
            .tx
            .send(LiveViewMessage {
                tunnel: self.tunnel.clone(),
                close_code: code,
                close_reason: reason.to_owned(),
                ..Default::default()
            })
            .await;
    }
}

/// Screencast settings of a viewer (`configure`).
#[derive(Debug, Clone, Copy)]
struct Screencast {
    max_width: u64,
    max_height: u64,
    quality: u64,
    every_nth_frame: u64,
}

type Ended = (u32, String);

/// A viewer's CDP state.
struct View<'a> {
    cdp: Cdp,
    events: broadcast::Receiver<Value>,
    session: &'a Session,
    out: &'a Out,
    mode_interactive: bool,
    target: String,
    /// The flat CDP session of the shown target.
    page: String,
    screencast: Screencast,
    seq: u64,
    acked: u64,
    /// Chromium's frames not acknowledged to it yet (its screencast session ids).
    held: VecDeque<u64>,
    loading: bool,
    input: VecDeque<Instant>,
    targets: Vec<Value>,
}

impl<'a> View<'a> {
    async fn open(
        session: &'a Session,
        command: &BrowserCommand,
        out: &'a Out,
    ) -> Result<Self, Ended> {
        let gone = |e: String| (1011, format!("the browser is not reachable: {e}"));
        let cdp = Cdp::connect(session.address, &session.ws_path)
            .await
            .map_err(gone)?;
        let events = cdp.events();
        cdp.call(
            None,
            "Target.setDiscoverTargets",
            json!({ "discover": true }),
            CALL,
        )
        .await
        .map_err(gone)?;
        let mut view = Self {
            cdp,
            events,
            session,
            out,
            mode_interactive: command.mode == "interactive",
            target: String::new(),
            page: String::new(),
            screencast: Screencast {
                max_width: 1280,
                max_height: 800,
                quality: 60,
                every_nth_frame: 1,
            },
            seq: 0,
            acked: 0,
            held: VecDeque::new(),
            loading: false,
            input: VecDeque::new(),
            targets: Vec::new(),
        };
        view.refresh_targets().await;
        let target = if command.target_id.is_empty() {
            view.targets
                .first()
                .and_then(|t| t["targetId"].as_str())
                .map(str::to_owned)
                .ok_or((4404, "the session has no page".to_owned()))?
        } else if view.has_target(&command.target_id) {
            command.target_id.clone()
        } else {
            out.error("target_not_found", "no such target").await;
            return Err((4404, "no such target".into()));
        };
        view.attach(&target).await.map_err(gone)?;
        let mode = if view.mode_interactive {
            "interactive"
        } else {
            "view"
        };
        out.send(&json!({
            "type": "hello",
            "protocol": 1,
            "sessionId": session.id,
            "mode": mode,
            "targetId": view.target,
            "targets": view.targets,
        }))
        .await;
        view.send_page().await;
        Ok(view)
    }

    fn has_target(&self, id: &str) -> bool {
        self.targets.iter().any(|t| t["targetId"] == id)
    }

    /// Page targets as L3 lists them, in the order they were opened.
    async fn refresh_targets(&mut self) {
        let Ok(list) = self
            .cdp
            .call(None, "Target.getTargets", json!({}), CALL)
            .await
        else {
            return;
        };
        let pages: Vec<&Value> = list["targetInfos"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| t["type"] == "page")
            .collect();
        let ids: Vec<&str> = pages
            .iter()
            .map(|t| t["targetId"].as_str().unwrap_or_default())
            .collect();
        let mut pages: Vec<(u64, &Value)> = self
            .session
            .opened_at(&ids)
            .into_iter()
            .zip(pages)
            .collect();
        pages.sort_by_key(|(time, _)| *time);
        self.targets = pages
            .into_iter()
            .map(|(_, t)| {
                json!({
                    "targetId": t["targetId"],
                    "type": "page",
                    "url": t["url"],
                    "title": t["title"],
                    "attached": t["targetId"] == self.target.as_str(),
                })
            })
            .collect();
    }

    async fn attach(&mut self, target: &str) -> Result<(), String> {
        if !self.page.is_empty() {
            let page = std::mem::take(&mut self.page);
            let _ = self
                .cdp
                .call(Some(&page), "Page.stopScreencast", json!({}), CALL)
                .await;
            let _ = self
                .cdp
                .call(
                    None,
                    "Target.detachFromTarget",
                    json!({ "sessionId": page }),
                    CALL,
                )
                .await;
        }
        let attached = self
            .cdp
            .call(
                None,
                "Target.attachToTarget",
                json!({ "targetId": target, "flatten": true }),
                CALL,
            )
            .await?;
        attached["sessionId"]
            .as_str()
            .ok_or("no CDP session")?
            .clone_into(&mut self.page);
        target.clone_into(&mut self.target);
        self.held.clear();
        self.acked = self.seq;
        let page = self.page.clone();
        self.cdp
            .call(Some(&page), "Page.enable", json!({}), CALL)
            .await?;
        self.start_screencast().await?;
        self.refresh_targets().await;
        Ok(())
    }

    async fn start_screencast(&self) -> Result<(), String> {
        let s = self.screencast;
        self.cdp
            .call(
                Some(&self.page),
                "Page.startScreencast",
                json!({
                    "format": "jpeg",
                    "quality": s.quality,
                    "maxWidth": s.max_width,
                    "maxHeight": s.max_height,
                    "everyNthFrame": s.every_nth_frame,
                }),
                CALL,
            )
            .await
            .map(drop)
    }

    async fn restart_screencast(&self) {
        let _ = self
            .cdp
            .call(Some(&self.page), "Page.stopScreencast", json!({}), CALL)
            .await;
        let _ = self.start_screencast().await;
    }

    async fn send_page(&mut self) {
        let info = self
            .cdp
            .call(
                None,
                "Target.getTargetInfo",
                json!({ "targetId": self.target }),
                CALL,
            )
            .await
            .unwrap_or_default();
        let history = self
            .cdp
            .call(
                Some(&self.page),
                "Page.getNavigationHistory",
                json!({}),
                CALL,
            )
            .await
            .unwrap_or_default();
        let index = history["currentIndex"].as_u64().unwrap_or_default();
        let count = history["entries"].as_array().map_or(0, Vec::len) as u64;
        self.out
            .send(&json!({
                "type": "page",
                "targetId": self.target,
                "url": info["targetInfo"]["url"],
                "title": info["targetInfo"]["title"],
                "loading": self.loading,
                "canGoBack": index > 0,
                "canGoForward": index + 1 < count,
            }))
            .await;
    }

    async fn send_targets(&mut self) {
        self.refresh_targets().await;
        let targets = self.targets.clone();
        self.out
            .send(&json!({ "type": "targets", "targets": targets }))
            .await;
    }

    /// Relays until the viewer, the tunnel or the session ends; answers the close code.
    async fn run(
        &mut self,
        session: &Session,
        incoming: &mut tonic::Streaming<LiveViewMessage>,
    ) -> Ended {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                message = incoming.message() => match message {
                    Ok(Some(message)) => {
                        if message.close_code != 0 {
                            return (1000, "the viewer left".into());
                        }
                        if let Some(ended) = self.viewer(&message.text).await {
                            return ended;
                        }
                    }
                    _ => return (1000, "the viewer left".into()),
                },
                event = self.events.recv() => match event {
                    Ok(event) => {
                        if let Some(ended) = self.chromium(event).await {
                            return ended;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {}
                    Err(broadcast::error::RecvError::Closed) => {
                        return (1011, "the browser connection closed".into());
                    }
                },
                _ = tick.tick() => {
                    let reason = {
                        let state = session.state.lock().unwrap_or_else(PoisonError::into_inner);
                        state.closing.then(|| state.reason.unwrap_or(CloseReason::Evicted))
                    };
                    if let Some(reason) = reason {
                        self.out
                            .send(&json!({ "type": "closed", "reason": reason.text() }))
                            .await;
                        return (1000, "the session ended".into());
                    }
                }
            }
        }
    }

    /// A CDP event; `Some` ends the view.
    async fn chromium(&mut self, event: Value) -> Option<Ended> {
        let method = event["method"].as_str().unwrap_or_default();
        let params = &event["params"];
        let ours = event["sessionId"].as_str() == Some(self.page.as_str());
        match method {
            "Page.screencastFrame" if ours => {
                let data = params["data"].as_str().unwrap_or_default();
                self.seq += 1;
                let m = &params["metadata"];
                self.out
                    .send(&json!({
                        "type": "frame",
                        "seq": self.seq,
                        "data": data,
                        "metadata": {
                            "deviceWidth": m["deviceWidth"],
                            "deviceHeight": m["deviceHeight"],
                            "pageScaleFactor": m["pageScaleFactor"],
                            "offsetTop": m["offsetTop"],
                            "scrollOffsetX": m["scrollOffsetX"],
                            "scrollOffsetY": m["scrollOffsetY"],
                            "timestamp": m["timestamp"],
                        },
                    }))
                    .await;
                self.held
                    .push_back(params["sessionId"].as_u64().unwrap_or_default());
                self.release().await;
                // base64 of more than 1 MiB of JPEG: lower the quality for the next frames.
                if data.len() / 4 * 3 > MAX_FRAME && self.screencast.quality > 20 {
                    self.screencast.quality = self.screencast.quality.saturating_sub(20).max(20);
                    self.restart_screencast().await;
                }
            }
            "Page.frameStartedLoading" if ours => {
                self.loading = true;
                self.send_page().await;
            }
            "Page.frameStoppedLoading"
            | "Page.loadEventFired"
            | "Page.frameNavigated"
            | "Page.navigatedWithinDocument"
                if ours =>
            {
                if method != "Page.frameNavigated" && method != "Page.navigatedWithinDocument" {
                    self.loading = false;
                }
                self.send_page().await;
            }
            "Target.targetCreated" | "Target.targetInfoChanged" => {
                if params["targetInfo"]["type"] == "page" {
                    let current = params["targetInfo"]["targetId"] == self.target.as_str();
                    self.send_targets().await;
                    if current {
                        self.send_page().await;
                    }
                }
            }
            "Target.targetDestroyed" | "Target.detachedFromTarget" => {
                let gone = params["targetId"] == self.target.as_str()
                    || (method == "Target.detachedFromTarget"
                        && params["sessionId"] == self.page.as_str());
                if gone {
                    self.page.clear();
                    self.refresh_targets().await;
                    let next = self
                        .targets
                        .iter()
                        .find_map(|t| t["targetId"].as_str())
                        .map(str::to_owned);
                    match next {
                        Some(next) if self.attach(&next).await.is_ok() => {
                            self.send_targets().await;
                            self.send_page().await;
                        }
                        _ => {
                            self.out
                                .send(&json!({ "type": "closed", "reason": "TargetClosed" }))
                                .await;
                            return Some((4404, "the target closed".into()));
                        }
                    }
                } else if method == "Target.targetDestroyed" {
                    self.send_targets().await;
                }
            }
            _ => {}
        }
        None
    }

    /// Acknowledges held frames to Chromium while fewer than [`IN_FLIGHT`] wait for the viewer.
    async fn release(&mut self) {
        while self.seq.saturating_sub(self.acked) < IN_FLIGHT {
            let Some(frame) = self.held.pop_front() else {
                break;
            };
            let _ = self
                .cdp
                .call(
                    Some(&self.page),
                    "Page.screencastFrameAck",
                    json!({ "sessionId": frame }),
                    CALL,
                )
                .await;
        }
    }

    /// A viewer's frame; `Some` ends the view.
    async fn viewer(&mut self, text: &str) -> Option<Ended> {
        let Ok(message) = serde_json::from_str::<Value>(text) else {
            self.out.error("invalid", "frames are JSON objects").await;
            return Some((1008, "protocol violation".into()));
        };
        let kind = message["type"].as_str().unwrap_or_default();
        match kind {
            "ack" => {
                let seq = message["seq"].as_u64().unwrap_or_default().min(self.seq);
                self.acked = self.acked.max(seq);
                self.release().await;
                return None;
            }
            "configure" => {
                let s = &mut self.screencast;
                let clamp =
                    |v: &Value, d: u64, lo: u64, hi: u64| v.as_u64().unwrap_or(d).clamp(lo, hi);
                s.max_width = clamp(&message["maxWidth"], s.max_width, 64, 4096);
                s.max_height = clamp(&message["maxHeight"], s.max_height, 64, 4096);
                s.quality = clamp(&message["quality"], 60, 1, 100);
                s.every_nth_frame = clamp(&message["everyNthFrame"], 1, 1, 60);
                self.restart_screencast().await;
                return None;
            }
            "selectTarget" => {
                let target = message["targetId"].as_str().unwrap_or_default().to_owned();
                if target != self.target {
                    self.refresh_targets().await;
                    if !self.has_target(&target) {
                        self.out.error("target_not_found", "no such target").await;
                    } else if self.attach(&target).await.is_ok() {
                        self.send_targets().await;
                        self.send_page().await;
                    }
                }
                return None;
            }
            "mouse" | "touch" | "key" | "insertText" | "resize" | "navigate" | "back"
            | "forward" | "reload" | "stop" | "newTarget" | "closeTarget" => {}
            _ => {
                self.out
                    .error("invalid", &format!("unknown type {kind:?}"))
                    .await;
                return None;
            }
        }
        if !self.mode_interactive {
            self.out
                .error("read_only", "this Live View is read-only")
                .await;
            return None;
        }
        let now = Instant::now();
        while self
            .input
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_secs(1))
        {
            self.input.pop_front();
        }
        if self.input.len() >= MAX_INPUT {
            self.out
                .error("rate_limited", "at most 120 input messages per second")
                .await;
            return Some((1008, "input over the rate".into()));
        }
        self.input.push_back(now);
        if let Err(message) = self.input(kind, &message).await {
            self.out.error("invalid", &message).await;
        }
        None
    }

    /// Interactive input as CDP.
    #[allow(clippy::too_many_lines)] // one arm per input message of L3
    async fn input(&mut self, kind: &str, m: &Value) -> Result<(), String> {
        let page = self.page.clone();
        let call = |method: &'static str, params: Value| {
            let cdp = self.cdp.clone();
            let page = page.clone();
            async move { cdp.call(Some(&page), method, params, CALL).await }
        };
        let modifiers = m["modifiers"].as_u64().unwrap_or_default();
        match kind {
            "mouse" => {
                let event = m["event"].as_str().unwrap_or_default();
                if !["mousePressed", "mouseReleased", "mouseMoved", "mouseWheel"].contains(&event) {
                    return Err(
                        "mouse event is mousePressed, mouseReleased, mouseMoved or mouseWheel"
                            .into(),
                    );
                }
                let mut params = json!({
                    "type": event,
                    "x": m["x"].as_f64().unwrap_or_default(),
                    "y": m["y"].as_f64().unwrap_or_default(),
                    "modifiers": modifiers,
                    "button": m["button"].as_str().unwrap_or("none"),
                    "buttons": m["buttons"].as_u64().unwrap_or_default(),
                    "clickCount": m["clickCount"].as_u64().unwrap_or_default(),
                });
                if event == "mouseWheel" {
                    params["deltaX"] = json!(m["deltaX"].as_f64().unwrap_or_default());
                    params["deltaY"] = json!(m["deltaY"].as_f64().unwrap_or_default());
                }
                call("Input.dispatchMouseEvent", params).await?;
            }
            "touch" => {
                let event = m["event"].as_str().unwrap_or_default();
                if !["touchStart", "touchMove", "touchEnd", "touchCancel"].contains(&event) {
                    return Err(
                        "touch event is touchStart, touchMove, touchEnd or touchCancel".into(),
                    );
                }
                let points: Vec<Value> = m["points"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .take(10)
                    .map(|p| {
                        json!({
                            "x": p["x"].as_f64().unwrap_or_default(),
                            "y": p["y"].as_f64().unwrap_or_default(),
                            "id": p["id"].as_f64().unwrap_or_default(),
                            "radiusX": p["radiusX"].as_f64().unwrap_or(1.0),
                            "radiusY": p["radiusY"].as_f64().unwrap_or(1.0),
                            "force": p["force"].as_f64().unwrap_or(1.0),
                        })
                    })
                    .collect();
                call(
                    "Input.dispatchTouchEvent",
                    json!({ "type": event, "touchPoints": points, "modifiers": modifiers }),
                )
                .await?;
            }
            "key" => {
                let event = m["event"].as_str().unwrap_or_default();
                let mut params = json!({
                    "modifiers": modifiers,
                    "key": m["key"].as_str().unwrap_or_default(),
                    "code": m["code"].as_str().unwrap_or_default(),
                    "windowsVirtualKeyCode": m["keyCode"].as_u64().unwrap_or_default(),
                });
                match event {
                    // Text is inserted once, by `char` (L3 details).
                    "keyDown" => params["type"] = json!("rawKeyDown"),
                    "keyUp" => params["type"] = json!("keyUp"),
                    "char" => {
                        params["type"] = json!("char");
                        let text = m["text"].as_str().unwrap_or_default();
                        params["text"] = json!(text);
                        params["unmodifiedText"] = json!(text);
                    }
                    _ => return Err("key event is keyDown, keyUp or char".into()),
                }
                call("Input.dispatchKeyEvent", params).await?;
            }
            "insertText" => {
                let text = m["text"].as_str().unwrap_or_default();
                call("Input.insertText", json!({ "text": text })).await?;
            }
            "resize" => {
                let width = m["width"].as_u64().unwrap_or(1280).clamp(100, 4096);
                let height = m["height"].as_u64().unwrap_or(800).clamp(100, 4096);
                let scale = m["deviceScaleFactor"]
                    .as_f64()
                    .unwrap_or(1.0)
                    .clamp(0.5, 4.0);
                let mobile = m["mobile"].as_bool().unwrap_or(false);
                call(
                    "Emulation.setDeviceMetricsOverride",
                    json!({ "width": width, "height": height, "deviceScaleFactor": scale, "mobile": mobile }),
                )
                .await?;
                let _ = call(
                    "Emulation.setTouchEmulationEnabled",
                    json!({ "enabled": mobile, "maxTouchPoints": 5 }),
                )
                .await;
            }
            "navigate" => {
                let url = web_url(m["url"].as_str().unwrap_or_default())?;
                call("Page.navigate", json!({ "url": url })).await?;
            }
            "back" | "forward" => {
                let history = call("Page.getNavigationHistory", json!({})).await?;
                let index = history["currentIndex"].as_i64().unwrap_or_default();
                let wanted = if kind == "back" { index - 1 } else { index + 1 };
                let entry = usize::try_from(wanted)
                    .ok()
                    .and_then(|i| history["entries"].get(i))
                    .ok_or("no history entry")?;
                call(
                    "Page.navigateToHistoryEntry",
                    json!({ "entryId": entry["id"] }),
                )
                .await?;
            }
            "reload" => {
                call("Page.reload", json!({})).await?;
            }
            "stop" => {
                call("Page.stopLoading", json!({})).await?;
            }
            "newTarget" => {
                let url = match m["url"].as_str() {
                    None | Some("" | "about:blank") => "about:blank".to_owned(),
                    Some(url) => web_url(url)?,
                };
                let created = self
                    .cdp
                    .call(None, "Target.createTarget", json!({ "url": url }), CALL)
                    .await?;
                let target = created["targetId"].as_str().unwrap_or_default().to_owned();
                // newTarget switches the view: targets, then page (L3 details).
                self.attach(&target).await?;
                self.send_targets().await;
                self.send_page().await;
            }
            "closeTarget" => {
                let target = m["targetId"].as_str().unwrap_or_default();
                if !self.has_target(target) {
                    self.out.error("target_not_found", "no such target").await;
                    return Ok(());
                }
                self.cdp
                    .call(
                        None,
                        "Target.closeTarget",
                        json!({ "targetId": target }),
                        CALL,
                    )
                    .await?;
            }
            _ => {}
        }
        Ok(())
    }
}

/// Only http and https pages are navigated to.
fn web_url(text: &str) -> Result<String, String> {
    let url = url::Url::parse(text).map_err(|_| "url is not a URL".to_owned())?;
    if matches!(url.scheme(), "http" | "https") {
        Ok(url.into())
    } else {
        Err("url must be http or https".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets_are_stamped_in_the_order_they_were_opened() {
        let mut opened = HashMap::new();
        // Chromium lists the most recently active first: b was opened after a.
        assert_eq!(stamp(&mut opened, &["b", "a"], 1000), vec![1001, 1000]);
        // c is new; a became active and moved to the front: stamps stay.
        assert_eq!(
            stamp(&mut opened, &["a", "c", "b"], 1000),
            vec![1000, 1002, 1001]
        );
        // b closed and is forgotten; d is opened later.
        assert_eq!(
            stamp(&mut opened, &["d", "a", "c"], 5000),
            vec![5000, 1000, 1002]
        );
        assert!(!opened.contains_key("b"));
    }

    #[test]
    fn only_web_urls_are_navigated_to() {
        assert!(web_url("https://example.com/x").is_ok());
        assert!(web_url("http://example.com").is_ok());
        assert!(web_url("file:///etc/passwd").is_err());
        assert!(web_url("javascript:alert(1)").is_err());
        assert!(web_url("chrome://settings").is_err());
    }

    #[test]
    fn messages_keep_runner_proto_numbers() {
        use prost::Message as _;
        let message = LiveViewMessage {
            tunnel: "t".into(),
            text: "x".into(),
            close_code: 4404,
            close_reason: "gone".into(),
        };
        // tunnel = 1 (0x0a), text = 2 (0x12), close_code = 3 (0x18), close_reason = 4 (0x22)
        let bytes = message.encode_to_vec();
        assert_eq!(bytes[0], 0x0a);
        assert!(bytes.contains(&0x12) && bytes.contains(&0x18) && bytes.contains(&0x22));
    }
}
