//! The selective forwarding unit of a media node (opngw ADR-0155): one str0m `Rtc` per session on
//! one UDP socket, the calls of Cloudflare's Realtime SFU API, forwarding of pushed tracks to the
//! sessions that pull them, keyframe requests back to the pusher, simulcast layer choice and data
//! channels: every message of a published channel goes to the channels that subscribe to it.
//! Sans-I/O: the caller feeds datagrams and time and sends what `poll` returns.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use str0m::change::{SdpAnswer, SdpOffer, SdpPendingOffer};
use str0m::channel::{ChannelConfig, ChannelData, ChannelId, Reliability};
use str0m::media::{Direction, KeyframeRequest, MediaData, Mid, Rid};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, IceConnectionState, Input, Output, Rtc};

/// Sessions per node.
const MAX_SESSIONS: usize = 2000;
/// Tracks per call.
const MAX_TRACKS: usize = 64;
/// Keyframe requests per pushed track.
const KEYFRAME_INTERVAL: Duration = Duration::from_secs(1);
/// Data channels per session (published and subscribed).
const MAX_CHANNELS: usize = 256;
/// Largest data channel message forwarded (the SCTP default of browsers' peers); larger ones
/// are dropped and counted.
pub const MAX_MESSAGE_BYTES: usize = 64 * 1024;
/// First SCTP stream id the SFU hands out for negotiated channels, above the ids browsers give
/// their own in-band channels.
const FIRST_CHANNEL_ID: u16 = 512;
/// Longest channel name.
const MAX_CHANNEL_NAME: usize = 128;

/// An answer to a call: HTTP status and body.
#[derive(Debug, Clone, PartialEq)]
pub struct Answer {
    pub status: u16,
    pub body: Value,
}

fn error(status: u16, code: &str, description: impl Into<String>) -> Answer {
    Answer {
        status,
        body: json!({ "errorCode": code, "errorDescription": description.into() }),
    }
}

fn ok(body: Value) -> Answer {
    Answer { status: 200, body }
}

/// How a channel delivers: ordered or not, reliable or with a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Delivery {
    ordered: bool,
    reliability: Reliability,
}

/// A channel the session publishes: its messages go to every subscriber.
#[derive(Debug, Clone)]
struct Published {
    channel: ChannelId,
    delivery: Delivery,
}

/// A channel the session subscribes to: it receives what `source`'s channel `name` publishes.
#[derive(Debug, Clone)]
struct Subscribed {
    channel: ChannelId,
    source: String,
    name: String,
}

/// A pulled track: the session's own `mid` sends what `source`'s track `name` pushes.
#[derive(Debug, Clone)]
struct Pull {
    mid: Mid,
    source: String,
    name: String,
    /// Wanted simulcast layer; `None` takes the first layer seen.
    preferred: Option<Rid>,
    /// The layer being forwarded.
    current: Option<Rid>,
}

#[derive(Debug)]
struct Session {
    app: String,
    tenant: String,
    rtc: Rtc,
    created_ms: i64,
    /// Pushed tracks by name.
    pushed: HashMap<String, Mid>,
    pulls: Vec<Pull>,
    pending: Option<SdpPendingOffer>,
    last_keyframe: HashMap<Mid, Instant>,
    bytes_in: u64,
    bytes_out: u64,
    connected: bool,
    /// Published data channels by name.
    published: HashMap<String, Published>,
    subscribed: Vec<Subscribed>,
    next_channel_id: u16,
}

impl Session {
    fn track_name(&self, mid: Mid) -> Option<&str> {
        self.pushed
            .iter()
            .find(|(_, m)| **m == mid)
            .map(|(n, _)| n.as_str())
    }
}

/// Recorded bytes of one track for the control plane (ADR-0155 §4).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub recording: String,
    pub track: String,
    /// `ogg`, `ivf` or `h264`.
    pub extension: String,
    pub data: Vec<u8>,
    /// The track's last chunk.
    pub last: bool,
}

#[derive(Debug)]
struct RecordedTrack {
    name: String,
    writer: Option<(super::record::Writer, &'static str)>,
}

#[derive(Debug)]
struct Recording {
    session: String,
    tracks: HashMap<Mid, RecordedTrack>,
}

/// Use of one app since the last report.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Usage {
    pub tenant: String,
    pub sessions: u64,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub track_seconds: u64,
    /// Data channel messages forwarded to subscribers.
    pub channel_messages: u64,
    /// Messages dropped: too large, or a subscriber's buffer was full.
    pub channel_dropped: u64,
}

/// A session as reported to the control plane.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInfo {
    pub id: String,
    pub app: String,
    pub tenant: String,
    pub created_ms: i64,
    /// `(location, mid, trackName)`.
    pub tracks: Vec<(String, String, String)>,
}

/// What to forward after polling a session.
enum Forward {
    Media(String, Box<MediaData>),
    Keyframe(String, KeyframeRequest),
    Data(String, ChannelData),
    ChannelClosed(String, ChannelId),
}

/// The SFU of one node.
#[derive(Debug)]
pub struct Sfu {
    /// The address clients reach (host candidate).
    public: SocketAddr,
    sessions: HashMap<String, Session>,
    usage: HashMap<String, Usage>,
    last_usage: Instant,
    recordings: HashMap<String, Recording>,
    chunks: Vec<Chunk>,
    serial: u32,
}

fn offer_of(body: &Value) -> Result<Option<SdpOffer>, Answer> {
    match body.get("sessionDescription") {
        None | Some(Value::Null) => Ok(None),
        Some(d) if d.get("type").and_then(Value::as_str) == Some("offer") => {
            let sdp = d.get("sdp").and_then(Value::as_str).unwrap_or_default();
            SdpOffer::from_sdp_string(sdp)
                .map(Some)
                .map_err(|e| error(400, "invalid_sdp", e.to_string()))
        }
        Some(_) => Err(error(
            400,
            "invalid_request",
            "sessionDescription must be an offer",
        )),
    }
}

fn description(kind: &str, sdp: &str) -> Value {
    json!({ "type": kind, "sdp": sdp })
}

impl Sfu {
    #[must_use]
    pub fn new(public: SocketAddr, now: Instant) -> Self {
        Self {
            public,
            sessions: HashMap::new(),
            usage: HashMap::new(),
            last_usage: now,
            recordings: HashMap::new(),
            chunks: Vec::new(),
            serial: 0,
        }
    }

    /// Number of open sessions.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.sessions.len()
    }

    fn new_rtc(&self, now: Instant) -> Rtc {
        let mut rtc = Rtc::builder()
            .set_ice_lite(true)
            .set_rtp_mode(false)
            .build(now);
        if let Ok(candidate) = Candidate::host(self.public, "udp") {
            rtc.add_local_candidate(candidate);
        }
        rtc
    }

    /// One call of the API for `app` (owned by `tenant`) on `session`.
    pub fn call(
        &mut self,
        now: Instant,
        (app, tenant): (&str, &str),
        op: &str,
        session: &str,
        body: &Value,
    ) -> Answer {
        if op == "sessions/new" {
            return self.new_session(now, (app, tenant), session, body);
        }
        if self.sessions.get(session).is_none_or(|s| s.app != app) {
            return error(404, "session_not_found", "no such session");
        }
        match op {
            "tracks/new" => self.new_tracks(session, body),
            "renegotiate" => self.renegotiate(session, body),
            "tracks/close" => self.close_tracks(session, body),
            "tracks/update" => self.update_tracks(session, body),
            "get" => self.get(session),
            "close" => {
                self.close(session);
                ok(json!({}))
            }
            "recordings/start" => self.start_recording(session, body),
            "recordings/stop" => {
                let id = body["recording"].as_str().unwrap_or_default().to_owned();
                if self
                    .recordings
                    .get(&id)
                    .is_some_and(|r| r.session == session)
                {
                    self.stop_recording(&id);
                    ok(json!({ "recording": id }))
                } else {
                    error(404, "recording_not_found", "no such recording")
                }
            }
            "datachannels/new" => self.new_data_channels(session, body),
            _ => error(404, "not_found", format!("unknown call {op}")),
        }
    }

    fn new_session(
        &mut self,
        now: Instant,
        (app, tenant): (&str, &str),
        id: &str,
        body: &Value,
    ) -> Answer {
        if self.sessions.len() >= MAX_SESSIONS {
            return error(
                503,
                "capacity",
                "the media node has no room for another session",
            );
        }
        if id.is_empty() || self.sessions.contains_key(id) {
            return error(409, "session_exists", "session id taken");
        }
        let offer = match offer_of(body) {
            Ok(offer) => offer,
            Err(e) => return e,
        };
        let mut rtc = self.new_rtc(now);
        let answer = match offer {
            Some(offer) => match rtc.sdp_api().accept_offer(offer) {
                Ok(answer) => Some(answer),
                Err(e) => return error(400, "invalid_sdp", e.to_string()),
            },
            None => None,
        };
        let created_ms = time::OffsetDateTime::now_utc().unix_timestamp() * 1000;
        self.sessions.insert(
            id.to_owned(),
            Session {
                app: app.to_owned(),
                tenant: tenant.to_owned(),
                rtc,
                created_ms,
                pushed: HashMap::new(),
                pulls: Vec::new(),
                pending: None,
                last_keyframe: HashMap::new(),
                bytes_in: 0,
                bytes_out: 0,
                connected: false,
                published: HashMap::new(),
                subscribed: Vec::new(),
                next_channel_id: FIRST_CHANNEL_ID,
            },
        );
        let usage = self.usage.entry(app.to_owned()).or_default();
        tenant.clone_into(&mut usage.tenant);
        usage.sessions += 1;
        let mut out = json!({ "sessionId": id });
        if let Some(answer) = answer {
            out["sessionDescription"] = description("answer", &answer.to_sdp_string());
        }
        Answer {
            status: 201,
            body: out,
        }
    }

    #[allow(clippy::too_many_lines)] // local and remote tracks of one call
    fn new_tracks(&mut self, id: &str, body: &Value) -> Answer {
        let Some(tracks) = body.get("tracks").and_then(Value::as_array) else {
            return error(400, "invalid_request", "tracks is required");
        };
        if tracks.is_empty() || tracks.len() > MAX_TRACKS {
            return error(400, "invalid_request", format!("1–{MAX_TRACKS} tracks"));
        }
        let offer = match offer_of(body) {
            Ok(offer) => offer,
            Err(e) => return e,
        };
        let mut results = Vec::new();
        let mut answer = None;
        // Local tracks come with the client's offer.
        if let Some(offer) = offer {
            let Some(session) = self.sessions.get_mut(id) else {
                return error(404, "session_not_found", "no such session");
            };
            match session.rtc.sdp_api().accept_offer(offer) {
                Ok(a) => answer = Some(a),
                Err(e) => return error(400, "invalid_sdp", e.to_string()),
            }
        }
        // Remote tracks: what the pulled sessions push, as new send-only media.
        let mut wanted = Vec::new();
        for track in tracks {
            let name = track
                .get("trackName")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            match track.get("location").and_then(Value::as_str) {
                Some("local") => {
                    let Some(mid) = track.get("mid").and_then(Value::as_str) else {
                        results.push(json!({ "trackName": name, "errorCode": "invalid_request",
                            "errorDescription": "a local track needs its mid" }));
                        continue;
                    };
                    let mid = Mid::from(mid);
                    if let Some(session) = self.sessions.get_mut(id) {
                        session.pushed.insert(name.clone(), mid);
                    }
                    results.push(
                        json!({ "trackName": name, "mid": mid.to_string(), "sessionId": id }),
                    );
                }
                Some("remote") => {
                    let source = track
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    let preferred = track
                        .pointer("/simulcast/preferredRid")
                        .and_then(Value::as_str)
                        .map(Rid::from);
                    wanted.push((source, name, preferred));
                }
                _ => results.push(json!({ "trackName": name, "errorCode": "invalid_request",
                    "errorDescription": "location is local or remote" })),
            }
        }
        if !wanted.is_empty() {
            let mut kinds = Vec::new();
            for (source, name, preferred) in wanted {
                let app = self.sessions.get(id).map(|s| s.app.clone());
                let kind = self
                    .sessions
                    .get(&source)
                    .filter(|s| Some(&s.app) == app.as_ref())
                    .and_then(|s| {
                        let mid = *s.pushed.get(&name)?;
                        s.rtc.media(mid).map(str0m::media::Media::kind)
                    });
                match kind {
                    Some(kind) => kinds.push((source, name, preferred, kind)),
                    None => results.push(json!({ "trackName": name, "sessionId": source,
                        "errorCode": "not_found", "errorDescription": "no such track" })),
                }
            }
            let Some(session) = self.sessions.get_mut(id) else {
                return error(404, "session_not_found", "no such session");
            };
            if !kinds.is_empty() {
                if session.pending.is_some() {
                    return error(409, "renegotiation_pending", "answer the last offer first");
                }
                let mut change = session.rtc.sdp_api();
                let mut added = Vec::new();
                for (source, name, preferred, kind) in kinds {
                    let mid = change.add_media(
                        kind,
                        Direction::SendOnly,
                        Some(source.clone()),
                        Some(name.clone()),
                        None,
                    );
                    added.push(Pull {
                        mid,
                        source,
                        name,
                        preferred,
                        current: None,
                    });
                }
                if let Some((offer, pending)) = change.apply() {
                    session.pending = Some(pending);
                    for pull in &added {
                        results.push(json!({ "trackName": pull.name, "mid": pull.mid.to_string(),
                            "sessionId": pull.source }));
                    }
                    session.pulls.extend(added);
                    let mut out =
                        json!({ "requiresImmediateRenegotiation": true, "tracks": results });
                    out["sessionDescription"] = description("offer", &offer.to_sdp_string());
                    return ok(out);
                }
            }
        }
        let mut out = json!({ "requiresImmediateRenegotiation": false, "tracks": results });
        if let Some(answer) = answer {
            out["sessionDescription"] = description("answer", &answer.to_sdp_string());
        }
        ok(out)
    }

    /// `datachannels/new` (Cloudflare's shape): `{dataChannels: [{location: "local",
    /// dataChannelName}]}` publishes a channel, `{location: "remote", sessionId, dataChannelName}`
    /// subscribes to another session's; each answer carries the `id` the client opens its channel
    /// with (`negotiated: true`). Optional `ordered`, `maxPacketLifeTime` and `maxRetransmits` of a
    /// published channel also apply to its subscribers.
    fn new_data_channels(&mut self, id: &str, body: &Value) -> Answer {
        let Some(requested) = body.get("dataChannels").and_then(Value::as_array) else {
            return error(400, "invalid_request", "dataChannels is required");
        };
        let open = self
            .sessions
            .get(id)
            .map_or(0, |s| s.published.len() + s.subscribed.len());
        if requested.is_empty() || open + requested.len() > MAX_CHANNELS {
            return error(
                400,
                "invalid_request",
                format!("1–{MAX_CHANNELS} data channels per session"),
            );
        }
        let mut results = Vec::new();
        for request in requested {
            let name = request["dataChannelName"].as_str().unwrap_or_default();
            let result = if name.is_empty() || name.len() > MAX_CHANNEL_NAME {
                Err((
                    "invalid_request",
                    "dataChannelName must have 1–128 characters".to_owned(),
                ))
            } else {
                match request["location"].as_str() {
                    Some("local") => self.publish_channel(id, name, request),
                    Some("remote") => {
                        let source = request["sessionId"].as_str().unwrap_or_default();
                        self.subscribe_channel(id, source, name)
                    }
                    _ => Err((
                        "invalid_request",
                        "location must be local or remote".to_owned(),
                    )),
                }
            };
            results.push(result.unwrap_or_else(|(code, description)| {
                json!({
                    "location": request["location"], "dataChannelName": name,
                    "errorCode": code, "errorDescription": description,
                })
            }));
        }
        ok(json!({ "dataChannels": results }))
    }

    fn delivery(request: &Value) -> Delivery {
        let reliability = if let Some(lifetime) = request["maxPacketLifeTime"].as_u64() {
            Reliability::MaxPacketLifetime {
                lifetime: u16::try_from(lifetime).unwrap_or(u16::MAX),
            }
        } else if let Some(retransmits) = request["maxRetransmits"].as_u64() {
            Reliability::MaxRetransmits {
                retransmits: u16::try_from(retransmits).unwrap_or(u16::MAX),
            }
        } else {
            Reliability::Reliable
        };
        Delivery {
            ordered: request["ordered"].as_bool().unwrap_or(true),
            reliability,
        }
    }

    /// Opens a negotiated channel on `session`; returns it and its SCTP stream id.
    fn open_channel(session: &mut Session, name: &str, delivery: Delivery) -> (ChannelId, u16) {
        let id = session.next_channel_id;
        session.next_channel_id = session.next_channel_id.saturating_add(1);
        let channel = session.rtc.direct_api().create_data_channel(ChannelConfig {
            label: name.to_owned(),
            ordered: delivery.ordered,
            reliability: delivery.reliability,
            negotiated: Some(id),
            protocol: String::new(),
        });
        (channel, id)
    }

    fn publish_channel(
        &mut self,
        id: &str,
        name: &str,
        request: &Value,
    ) -> Result<Value, (&'static str, String)> {
        let Some(session) = self.sessions.get_mut(id) else {
            return Err(("session_not_found", "no such session".to_owned()));
        };
        if session.published.contains_key(name) {
            return Err(("channel_exists", format!("{name} is already published")));
        }
        let delivery = Self::delivery(request);
        let (channel, channel_id) = Self::open_channel(session, name, delivery);
        session
            .published
            .insert(name.to_owned(), Published { channel, delivery });
        Ok(json!({ "location": "local", "dataChannelName": name, "id": channel_id }))
    }

    fn subscribe_channel(
        &mut self,
        id: &str,
        source: &str,
        name: &str,
    ) -> Result<Value, (&'static str, String)> {
        let app = self.sessions.get(id).map(|s| s.app.clone());
        let Some(delivery) = self
            .sessions
            .get(source)
            .filter(|s| Some(&s.app) == app.as_ref())
            .and_then(|s| s.published.get(name))
            .map(|p| p.delivery)
        else {
            return Err((
                "not_found",
                format!("session {source} publishes no data channel {name}"),
            ));
        };
        let Some(session) = self.sessions.get_mut(id) else {
            return Err(("session_not_found", "no such session".to_owned()));
        };
        let (channel, channel_id) = Self::open_channel(session, name, delivery);
        session.subscribed.push(Subscribed {
            channel,
            source: source.to_owned(),
            name: name.to_owned(),
        });
        Ok(
            json!({ "location": "remote", "sessionId": source, "dataChannelName": name,
            "id": channel_id }),
        )
    }

    /// One message of a published channel to every subscriber. A subscriber whose SCTP buffer is
    /// full loses the message (never waits: the media path shares the loop).
    fn forward_data(&mut self, source: &str, data: &ChannelData) {
        let Some((name, app)) = self.sessions.get(source).and_then(|s| {
            s.published
                .iter()
                .find(|(_, p)| p.channel == data.id)
                .map(|(n, _)| (n.clone(), s.app.clone()))
        }) else {
            return;
        };
        let (mut sent, mut dropped) = (0, 0);
        if data.data.len() > MAX_MESSAGE_BYTES {
            dropped = 1;
        } else {
            for session in self.sessions.values_mut() {
                let Session {
                    rtc, subscribed, ..
                } = session;
                for sub in subscribed
                    .iter()
                    .filter(|s| s.source == source && s.name == name)
                {
                    let accepted = rtc
                        .channel(sub.channel)
                        .is_some_and(|mut c| c.write(data.binary, &data.data).unwrap_or(false));
                    if accepted {
                        sent += 1;
                    } else {
                        dropped += 1;
                    }
                }
            }
        }
        let usage = self.usage.entry(app).or_default();
        usage.channel_messages += sent;
        usage.channel_dropped += dropped;
    }

    /// A channel of `source` closed: a published one ends its subscribers' channels; a subscribed
    /// one is forgotten.
    fn channel_closed(&mut self, source: &str, channel: ChannelId) {
        let Some(session) = self.sessions.get_mut(source) else {
            return;
        };
        session.subscribed.retain(|s| s.channel != channel);
        let Some(name) = session
            .published
            .iter()
            .find(|(_, p)| p.channel == channel)
            .map(|(n, _)| n.clone())
        else {
            return;
        };
        session.published.remove(&name);
        self.close_subscribers(source, &name);
    }

    fn close_subscribers(&mut self, source: &str, name: &str) {
        for session in self.sessions.values_mut() {
            let ended: Vec<ChannelId> = session
                .subscribed
                .iter()
                .filter(|s| s.source == source && s.name == name)
                .map(|s| s.channel)
                .collect();
            session
                .subscribed
                .retain(|s| !(s.source == source && s.name == name));
            for channel in ended {
                session.rtc.direct_api().close_data_channel(channel);
            }
        }
    }

    fn start_recording(&mut self, id: &str, body: &Value) -> Answer {
        let Some(recording) = body["recording"].as_str().filter(|r| !r.is_empty()) else {
            return error(400, "invalid_request", "recording is required");
        };
        if self.recordings.contains_key(recording) {
            return error(409, "recording_exists", "recording id taken");
        }
        let Some(session) = self.sessions.get(id) else {
            return error(404, "session_not_found", "no such session");
        };
        let names: Vec<&str> = body["tracks"]
            .as_array()
            .map_or_else(Vec::new, |t| t.iter().filter_map(Value::as_str).collect());
        let mut tracks = HashMap::new();
        for (name, mid) in &session.pushed {
            if names.is_empty() || names.contains(&name.as_str()) {
                tracks.insert(
                    *mid,
                    RecordedTrack {
                        name: name.clone(),
                        writer: None,
                    },
                );
            }
        }
        if tracks.is_empty() {
            return error(
                404,
                "track_not_found",
                "the session pushes none of these tracks",
            );
        }
        let names: Vec<Value> = tracks.values().map(|t| json!(t.name)).collect();
        self.recordings.insert(
            recording.to_owned(),
            Recording {
                session: id.to_owned(),
                tracks,
            },
        );
        ok(json!({ "recording": recording, "tracks": names }))
    }

    fn stop_recording(&mut self, id: &str) {
        let Some(recording) = self.recordings.remove(id) else {
            return;
        };
        for track in recording.tracks.into_values() {
            if let Some((mut writer, extension)) = track.writer {
                self.chunks.push(Chunk {
                    recording: id.to_owned(),
                    track: track.name,
                    extension: extension.to_owned(),
                    data: writer.finish(),
                    last: true,
                });
            }
        }
    }

    fn record(&mut self, source: &str, data: &MediaData) {
        let codec = format!("{:?}", data.params.spec().codec).to_ascii_lowercase();
        for (id, recording) in &mut self.recordings {
            if recording.session != source {
                continue;
            }
            let Some(track) = recording.tracks.get_mut(&data.mid) else {
                continue;
            };
            if track.writer.is_none() {
                self.serial += 1;
                track.writer = super::record::Writer::for_codec(&codec, self.serial);
            }
            let Some((writer, extension)) = track.writer.as_mut() else {
                continue;
            };
            let rate = u64::from(data.time.denom());
            let bytes = writer.frame(&data.data, data.time.numer(), rate);
            self.chunks.push(Chunk {
                recording: id.clone(),
                track: track.name.clone(),
                extension: (*extension).to_owned(),
                data: bytes,
                last: false,
            });
        }
    }

    /// Recorded bytes since the last call.
    pub fn take_chunks(&mut self) -> Vec<Chunk> {
        std::mem::take(&mut self.chunks)
    }

    fn renegotiate(&mut self, id: &str, body: &Value) -> Answer {
        let Some(session) = self.sessions.get_mut(id) else {
            return error(404, "session_not_found", "no such session");
        };
        let Some(d) = body.get("sessionDescription") else {
            return error(400, "invalid_request", "sessionDescription is required");
        };
        let sdp = d.get("sdp").and_then(Value::as_str).unwrap_or_default();
        match d.get("type").and_then(Value::as_str) {
            Some("answer") => {
                let Some(pending) = session.pending.take() else {
                    return error(409, "no_offer", "no offer waits for an answer");
                };
                let answer = match SdpAnswer::from_sdp_string(sdp) {
                    Ok(a) => a,
                    Err(e) => return error(400, "invalid_sdp", e.to_string()),
                };
                match session.rtc.sdp_api().accept_answer(pending, answer) {
                    Ok(()) => ok(json!({})),
                    Err(e) => error(400, "invalid_sdp", e.to_string()),
                }
            }
            Some("offer") => {
                let offer = match SdpOffer::from_sdp_string(sdp) {
                    Ok(o) => o,
                    Err(e) => return error(400, "invalid_sdp", e.to_string()),
                };
                match session.rtc.sdp_api().accept_offer(offer) {
                    Ok(answer) => ok(json!({
                        "sessionDescription": description("answer", &answer.to_sdp_string())
                    })),
                    Err(e) => error(400, "invalid_sdp", e.to_string()),
                }
            }
            _ => error(400, "invalid_request", "type is offer or answer"),
        }
    }

    fn close_tracks(&mut self, id: &str, body: &Value) -> Answer {
        let Some(session) = self.sessions.get_mut(id) else {
            return error(404, "session_not_found", "no such session");
        };
        let mids: Vec<Mid> =
            body.get("tracks")
                .and_then(Value::as_array)
                .map_or_else(Vec::new, |t| {
                    t.iter()
                        .filter_map(|t| t.get("mid").and_then(Value::as_str))
                        .map(Mid::from)
                        .collect()
                });
        if mids.is_empty() {
            return error(400, "invalid_request", "tracks with their mid are required");
        }
        session.pushed.retain(|_, m| !mids.contains(m));
        let pulled: Vec<Mid> = session
            .pulls
            .iter()
            .map(|p| p.mid)
            .filter(|m| mids.contains(m))
            .collect();
        session.pulls.retain(|p| !mids.contains(&p.mid));
        let tracks: Vec<Value> = mids
            .iter()
            .map(|m| json!({ "mid": m.to_string() }))
            .collect();
        if pulled.is_empty() || session.pending.is_some() {
            return ok(json!({ "requiresImmediateRenegotiation": false, "tracks": tracks }));
        }
        let mut change = session.rtc.sdp_api();
        for mid in pulled {
            change.set_direction(mid, Direction::Inactive);
        }
        match change.apply() {
            Some((offer, pending)) => {
                session.pending = Some(pending);
                ok(
                    json!({ "requiresImmediateRenegotiation": true, "tracks": tracks,
                    "sessionDescription": description("offer", &offer.to_sdp_string()) }),
                )
            }
            None => ok(json!({ "requiresImmediateRenegotiation": false, "tracks": tracks })),
        }
    }

    fn update_tracks(&mut self, id: &str, body: &Value) -> Answer {
        let Some(session) = self.sessions.get_mut(id) else {
            return error(404, "session_not_found", "no such session");
        };
        for track in body
            .get("tracks")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let Some(mid) = track.get("mid").and_then(Value::as_str).map(Mid::from) else {
                continue;
            };
            if let Some(pull) = session.pulls.iter_mut().find(|p| p.mid == mid) {
                pull.preferred = track
                    .pointer("/simulcast/preferredRid")
                    .and_then(Value::as_str)
                    .map(Rid::from);
            }
        }
        ok(json!({ "requiresImmediateRenegotiation": false }))
    }

    fn get(&self, id: &str) -> Answer {
        let Some(info) = self.info(id) else {
            return error(404, "session_not_found", "no such session");
        };
        let tracks: Vec<Value> = info
            .tracks
            .iter()
            .map(|(location, mid, name)| {
                json!({ "location": location, "mid": mid, "trackName": name, "status": "active" })
            })
            .collect();
        ok(json!({ "tracks": tracks }))
    }

    fn info(&self, id: &str) -> Option<SessionInfo> {
        let s = self.sessions.get(id)?;
        let mut tracks: Vec<(String, String, String)> = s
            .pushed
            .iter()
            .map(|(n, m)| ("local".to_owned(), m.to_string(), n.clone()))
            .chain(
                s.pulls
                    .iter()
                    .map(|p| ("remote".to_owned(), p.mid.to_string(), p.name.clone())),
            )
            .collect();
        tracks.sort();
        Some(SessionInfo {
            id: id.to_owned(),
            app: s.app.clone(),
            tenant: s.tenant.clone(),
            created_ms: s.created_ms,
            tracks,
        })
    }

    fn close(&mut self, id: &str) {
        let recordings: Vec<String> = self
            .recordings
            .iter()
            .filter(|(_, r)| r.session == id)
            .map(|(rid, _)| rid.clone())
            .collect();
        for rid in recordings {
            self.stop_recording(&rid);
        }
        if let Some(mut session) = self.sessions.remove(id) {
            session.rtc.disconnect();
            self.flush(&session);
            for name in session.published.keys() {
                self.close_subscribers(id, name);
            }
        }
    }

    fn flush(&mut self, session: &Session) {
        let usage = self.usage.entry(session.app.clone()).or_default();
        usage.tenant.clone_from(&session.tenant);
        usage.bytes_in += session.bytes_in;
        usage.bytes_out += session.bytes_out;
    }

    /// Feeds a datagram to the session it belongs to; `false` if none does.
    pub fn receive(
        &mut self,
        now: Instant,
        source: SocketAddr,
        destination: SocketAddr,
        data: &[u8],
    ) -> bool {
        let Ok(contents) = data.try_into() else {
            return false;
        };
        let input = Input::Receive(
            now,
            Receive {
                proto: Protocol::Udp,
                source,
                destination,
                contents,
            },
        );
        for session in self.sessions.values_mut() {
            if session.rtc.accepts(&input) {
                session.bytes_in += data.len() as u64;
                if session.rtc.handle_input(input).is_err() {
                    session.rtc.disconnect();
                }
                return true;
            }
        }
        false
    }

    /// Drives every session to `now`: answers the datagrams to send and when to come back.
    pub fn poll(&mut self, now: Instant) -> (Vec<(SocketAddr, Vec<u8>)>, Instant) {
        let mut out = Vec::new();
        let mut next = now + Duration::from_millis(100);
        for session in self.sessions.values_mut() {
            if session.rtc.is_alive() && session.rtc.handle_input(Input::Timeout(now)).is_err() {
                session.rtc.disconnect();
            }
        }
        // Forwarding writes to other sessions, which then have output: repeat until quiet.
        for _ in 0..64 {
            let mut forwards = Vec::new();
            for (id, session) in &mut self.sessions {
                loop {
                    if !session.rtc.is_alive() {
                        break;
                    }
                    match session.rtc.poll_output() {
                        Ok(Output::Transmit(t)) => {
                            session.bytes_out += t.contents.len() as u64;
                            out.push((t.destination, t.contents.to_vec()));
                        }
                        Ok(Output::Timeout(t)) => {
                            next = next.min(t);
                            break;
                        }
                        Ok(Output::Event(event)) => match event {
                            Event::IceConnectionStateChange(IceConnectionState::Disconnected) => {
                                session.rtc.disconnect();
                            }
                            Event::Connected => session.connected = true,
                            Event::MediaData(data) => {
                                forwards.push(Forward::Media(id.clone(), Box::new(data)));
                            }
                            Event::KeyframeRequest(req) => {
                                forwards.push(Forward::Keyframe(id.clone(), req));
                            }
                            Event::ChannelData(data) => {
                                forwards.push(Forward::Data(id.clone(), data));
                            }
                            Event::ChannelClose(channel) => {
                                forwards.push(Forward::ChannelClosed(id.clone(), channel));
                            }
                            _ => {}
                        },
                        Err(_) => {
                            session.rtc.disconnect();
                            break;
                        }
                    }
                }
            }
            if forwards.is_empty() {
                break;
            }
            for forward in forwards {
                match forward {
                    Forward::Media(source, data) => {
                        if !self.recordings.is_empty() {
                            self.record(&source, &data);
                        }
                        self.forward_media(now, &source, &data);
                    }
                    Forward::Keyframe(puller, req) => self.forward_keyframe(now, &puller, req),
                    Forward::Data(source, data) => self.forward_data(&source, &data),
                    Forward::ChannelClosed(source, channel) => {
                        self.channel_closed(&source, channel);
                    }
                }
            }
        }
        let dead: Vec<String> = self
            .sessions
            .iter()
            .filter(|(_, s)| !s.rtc.is_alive())
            .map(|(id, _)| id.clone())
            .collect();
        for id in dead {
            self.close(&id);
        }
        (out, next.max(now + Duration::from_millis(1)))
    }

    fn forward_media(&mut self, now: Instant, source: &str, data: &MediaData) {
        let Some(name) = self
            .sessions
            .get(source)
            .and_then(|s| s.track_name(data.mid))
            .map(str::to_owned)
        else {
            return;
        };
        let mut wants_keyframe = false;
        for session in self.sessions.values_mut() {
            let mut target = None;
            for pull in &mut session.pulls {
                if pull.source != source || pull.name != name {
                    continue;
                }
                // Simulcast: only the chosen layer; a switch waits for the layer's keyframe.
                if data.rid.is_some() {
                    let wanted = pull.preferred.or(pull.current).or(data.rid);
                    if data.rid != wanted {
                        continue;
                    }
                    if pull.current != data.rid {
                        pull.current = data.rid;
                        wants_keyframe = true;
                    }
                }
                target = Some(pull.mid);
            }
            let Some(mid) = target else {
                continue;
            };
            let Some(writer) = session.rtc.writer(mid) else {
                continue;
            };
            let Some(pt) = writer.match_params(data.params) else {
                continue;
            };
            if writer
                .write(pt, data.network_time, data.time, data.data.clone())
                .is_err()
            {
                session.rtc.disconnect();
            }
        }
        if wants_keyframe || !data.contiguous {
            self.keyframe(now, source, data.mid, data.rid);
        }
    }

    fn forward_keyframe(&mut self, now: Instant, puller: &str, req: KeyframeRequest) {
        let Some(pull) = self
            .sessions
            .get(puller)
            .and_then(|s| s.pulls.iter().find(|p| p.mid == req.mid))
            .cloned()
        else {
            return;
        };
        let Some(mid) = self
            .sessions
            .get(&pull.source)
            .and_then(|s| s.pushed.get(&pull.name))
            .copied()
        else {
            return;
        };
        self.keyframe(now, &pull.source, mid, pull.current);
    }

    fn keyframe(&mut self, now: Instant, source: &str, mid: Mid, rid: Option<Rid>) {
        let Some(session) = self.sessions.get_mut(source) else {
            return;
        };
        if session
            .last_keyframe
            .get(&mid)
            .is_some_and(|t| now.duration_since(*t) < KEYFRAME_INTERVAL)
        {
            return;
        }
        session.last_keyframe.insert(mid, now);
        if let Some(mut writer) = session.rtc.writer(mid) {
            let _ = writer.request_keyframe(rid, str0m::media::KeyframeRequestKind::Pli);
        }
    }

    /// Open sessions and the use per app since the last report.
    pub fn report(&mut self, now: Instant) -> (Vec<SessionInfo>, HashMap<String, Usage>) {
        let elapsed = now.duration_since(self.last_usage).as_secs();
        self.last_usage = now;
        let mut ids: Vec<String> = self.sessions.keys().cloned().collect();
        ids.sort();
        let infos: Vec<SessionInfo> = ids.iter().filter_map(|id| self.info(id)).collect();
        for session in self.sessions.values_mut() {
            let usage = self.usage.entry(session.app.clone()).or_default();
            usage.tenant.clone_from(&session.tenant);
            usage.bytes_in += std::mem::take(&mut session.bytes_in);
            usage.bytes_out += std::mem::take(&mut session.bytes_out);
            usage.track_seconds += elapsed * (session.pushed.len() + session.pulls.len()) as u64;
        }
        (infos, std::mem::take(&mut self.usage))
    }

    /// Kinds of a session's pushed tracks (tests).
    #[cfg(test)]
    fn pushed_kind(&self, id: &str, name: &str) -> Option<str0m::media::MediaKind> {
        let s = self.sessions.get(id)?;
        s.rtc
            .media(*s.pushed.get(name)?)
            .map(str0m::media::Media::kind)
    }
}

#[cfg(test)]
mod tests;
