//! A media node (opngw ADR-0155): the SFU on one UDP socket, driven by the control plane over
//! `opngw.media.v1.Media/Attach`. The node opens the stream, says hello with its public media
//! address, answers every call by its id and reports its sessions and use every 10 s. The
//! messages are declared here; the pinned opngw-proto predates them.

pub mod record;
pub mod sfu;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::sync::{RwLock, mpsc};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint};

use crate::run::{authorized, read_trimmed};

const CONNECT: &str = "/opngw.media.v1.Media/Attach";
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const REPORT_EVERY: Duration = Duration::from_secs(10);

/// `opngw.media.v1.MediaUp`: what the node sends.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct MediaUp {
    #[prost(message, optional, tag = "1")]
    pub hello: Option<Hello>,
    #[prost(message, optional, tag = "2")]
    pub answer: Option<CallAnswer>,
    #[prost(message, optional, tag = "3")]
    pub report: Option<MediaReport>,
    #[prost(message, optional, tag = "4")]
    pub chunk: Option<RecordingChunk>,
}

/// `opngw.media.v1.RecordingChunk`: recorded bytes of one track (ADR-0155 §4).
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct RecordingChunk {
    #[prost(string, tag = "1")]
    pub recording: String,
    #[prost(string, tag = "2")]
    pub track: String,
    /// `ogg`, `ivf` or `h264`.
    #[prost(string, tag = "3")]
    pub extension: String,
    #[prost(bytes = "vec", tag = "4")]
    pub data: Vec<u8>,
    #[prost(bool, tag = "5")]
    pub last: bool,
}

/// `opngw.media.v1.Hello`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct Hello {
    /// `ip:port` clients reach the SFU at.
    #[prost(string, tag = "1")]
    pub public_address: String,
    #[prost(string, tag = "2")]
    pub software_version: String,
}

/// `opngw.media.v1.CallAnswer`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct CallAnswer {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(uint32, tag = "2")]
    pub status: u32,
    /// JSON.
    #[prost(string, tag = "3")]
    pub body: String,
}

/// `opngw.media.v1.MediaReport`.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct MediaReport {
    #[prost(message, repeated, tag = "1")]
    pub sessions: Vec<SessionReport>,
    #[prost(message, repeated, tag = "2")]
    pub usage: Vec<MediaUsage>,
}

/// `opngw.media.v1.SessionReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct SessionReport {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub app: String,
    #[prost(string, tag = "3")]
    pub tenant: String,
    #[prost(int64, tag = "4")]
    pub created_ms: i64,
    #[prost(message, repeated, tag = "5")]
    pub tracks: Vec<TrackReport>,
}

/// `opngw.media.v1.TrackReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct TrackReport {
    #[prost(string, tag = "1")]
    pub location: String,
    #[prost(string, tag = "2")]
    pub mid: String,
    #[prost(string, tag = "3")]
    pub track_name: String,
}

/// `opngw.media.v1.MediaUsage`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct MediaUsage {
    #[prost(string, tag = "1")]
    pub app: String,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(string, tag = "3")]
    pub day: String,
    #[prost(uint64, tag = "4")]
    pub sessions: u64,
    #[prost(uint64, tag = "5")]
    pub bytes_in: u64,
    #[prost(uint64, tag = "6")]
    pub bytes_out: u64,
    #[prost(uint64, tag = "7")]
    pub track_seconds: u64,
}

/// `opngw.media.v1.MediaDown`: what the control plane sends.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct MediaDown {
    #[prost(message, optional, tag = "1")]
    pub call: Option<Call>,
}

/// `opngw.media.v1.Call`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct Call {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub app: String,
    #[prost(string, tag = "3")]
    pub tenant: String,
    /// `sessions/new`, `tracks/new`, `renegotiate`, `tracks/close`, `tracks/update`, `get`,
    /// `close`, `datachannels/new`.
    #[prost(string, tag = "4")]
    pub op: String,
    #[prost(string, tag = "5")]
    pub session: String,
    /// JSON.
    #[prost(string, tag = "6")]
    pub body: String,
}

#[derive(Debug)]
pub struct Options {
    pub endpoint: String,
    pub ca: PathBuf,
    pub state_dir: PathBuf,
    /// Where the media socket binds.
    pub udp: SocketAddr,
    /// The address announced to clients (the host's public address).
    pub public: SocketAddr,
}

fn today() -> String {
    let d = time::OffsetDateTime::now_utc().date();
    format!("{:04}-{:02}-{:02}", d.year(), u8::from(d.month()), d.day())
}

/// Runs the media node until the process ends.
pub async fn run(options: Options) -> Result<(), String> {
    let token = Arc::new(RwLock::new(read_trimmed(
        &options.state_dir.join("node.token"),
    )?));
    let ca = std::fs::read(&options.ca).map_err(|e| format!("{}: {e}", options.ca.display()))?;
    let channel = Endpoint::from_shared(options.endpoint.clone())
        .map_err(|e| format!("invalid endpoint: {e}"))?
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(ca)))
        .map_err(|e| format!("invalid TLS configuration: {e}"))?
        .connect_timeout(Duration::from_secs(10))
        .connect_lazy();
    let socket = Arc::new(
        UdpSocket::bind(options.udp)
            .await
            .map_err(|e| format!("{}: {e}", options.udp))?,
    );
    tracing::info!(udp = %options.udp, public = %options.public, "media node: SFU listening");
    tokio::spawn(crate::run::rotate(
        channel.clone(),
        Arc::clone(&token),
        options.state_dir.clone(),
    ));
    // The SFU runs in one task; calls come in over `calls`, answers go out over `up`.
    let (calls_tx, calls_rx) = mpsc::channel::<Call>(256);
    let (up_tx, up_rx) = mpsc::channel::<MediaUp>(256);
    let up_rx = Arc::new(tokio::sync::Mutex::new(up_rx));
    tokio::spawn(engine(
        Arc::clone(&socket),
        options.public,
        calls_rx,
        up_tx.clone(),
    ));
    let mut backoff = Duration::from_secs(1);
    loop {
        match connect(&channel, &token, &options, &calls_tx, &up_rx).await {
            Ok(()) => backoff = Duration::from_secs(1),
            Err(error) => tracing::warn!(error, "media stream ended"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

async fn connect(
    channel: &Channel,
    token: &Arc<RwLock<String>>,
    options: &Options,
    calls: &mpsc::Sender<Call>,
    up: &Arc<tokio::sync::Mutex<mpsc::Receiver<MediaUp>>>,
) -> Result<(), String> {
    let (tx, rx) = mpsc::channel::<MediaUp>(256);
    tx.send(MediaUp {
        hello: Some(Hello {
            public_address: options.public.to_string(),
            software_version: env!("CARGO_PKG_VERSION").to_owned(),
        }),
        ..MediaUp::default()
    })
    .await
    .map_err(|e| e.to_string())?;
    let outgoing = tokio_stream::wrappers::ReceiverStream::new(rx);
    let request = authorized(outgoing, &token.read().await)?;
    let mut client = tonic::client::Grpc::new(channel.clone());
    client.ready().await.map_err(|e| e.to_string())?;
    let response = client
        .streaming(
            request,
            PathAndQuery::from_static(CONNECT),
            tonic_prost::ProstCodec::<MediaUp, MediaDown>::default(),
        )
        .await
        .map_err(|s| s.to_string())?;
    tracing::info!("media stream open");
    let mut incoming = response.into_inner();
    // Forward the engine's answers and reports into this stream while it is open.
    let mut up = up.lock().await;
    loop {
        tokio::select! {
            message = incoming.message() => match message.map_err(|s| s.to_string())? {
                Some(MediaDown { call: Some(call) }) => {
                    calls.send(call).await.map_err(|e| e.to_string())?;
                }
                Some(_) => {}
                None => return Ok(()),
            },
            out = up.recv() => match out {
                Some(out) => {
                    if tx.send(out).await.is_err() {
                        return Ok(());
                    }
                }
                None => return Err("engine stopped".into()),
            },
        }
    }
}

/// Owns the SFU: datagrams, timers, calls and reports.
async fn engine(
    socket: Arc<UdpSocket>,
    public: SocketAddr,
    mut calls: mpsc::Receiver<Call>,
    up: mpsc::Sender<MediaUp>,
) {
    let mut sfu = sfu::Sfu::new(public, Instant::now());
    let mut buf = vec![0u8; 2000];
    let mut report = tokio::time::interval(REPORT_EVERY);
    let mut wake = Instant::now();
    loop {
        let sleep = tokio::time::sleep_until(wake.into());
        tokio::select! {
            received = socket.recv_from(&mut buf) => {
                if let Ok((n, from)) = received {
                    // The SFU sees its public address as the destination (behind NAT too).
                    sfu.receive(Instant::now(), from, public, &buf[..n]);
                }
            }
            call = calls.recv() => {
                let Some(call) = call else { return };
                let body = serde_json::from_str(&call.body).unwrap_or(serde_json::Value::Null);
                let answer = sfu.call(
                    Instant::now(),
                    (&call.app, &call.tenant),
                    &call.op,
                    &call.session,
                    &body,
                );
                let _ = up
                    .send(MediaUp {
                        answer: Some(CallAnswer {
                            id: call.id,
                            status: u32::from(answer.status),
                            body: answer.body.to_string(),
                        }),
                        ..MediaUp::default()
                    })
                    .await;
            }
            _ = report.tick() => {
                let (sessions, usage) = sfu.report(Instant::now());
                let day = today();
                let message = MediaReport {
                    sessions: sessions
                        .into_iter()
                        .map(|s| SessionReport {
                            id: s.id,
                            app: s.app,
                            tenant: s.tenant,
                            created_ms: s.created_ms,
                            tracks: s
                                .tracks
                                .into_iter()
                                .map(|(location, mid, track_name)| TrackReport { location, mid, track_name })
                                .collect(),
                        })
                        .collect(),
                    usage: usage
                        .into_iter()
                        .map(|(app, u)| MediaUsage {
                            app,
                            tenant: u.tenant,
                            day: day.clone(),
                            sessions: u.sessions,
                            bytes_in: u.bytes_in,
                            bytes_out: u.bytes_out,
                            track_seconds: u.track_seconds,
                        })
                        .collect(),
                };
                let _ = up.try_send(MediaUp { report: Some(message), ..MediaUp::default() });
            }
            () = sleep => {}
        }
        let (out, next) = sfu.poll(Instant::now());
        for (to, data) in out {
            let _ = socket.send_to(&data, to).await;
        }
        for c in sfu.take_chunks() {
            let chunk = RecordingChunk {
                recording: c.recording,
                track: c.track,
                extension: c.extension,
                data: c.data,
                last: c.last,
            };
            // Recorded media waits for room rather than being dropped.
            let _ = up
                .send(MediaUp {
                    chunk: Some(chunk),
                    ..MediaUp::default()
                })
                .await;
        }
        wake = next;
    }
}
