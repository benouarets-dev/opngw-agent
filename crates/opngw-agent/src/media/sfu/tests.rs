//! Two str0m peers (no browser) push and pull through the SFU over a simulated network.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use str0m::change::{SdpAnswer, SdpOffer};
use str0m::channel::ChannelConfig;
use str0m::format::Codec;
use str0m::media::{Direction, Frequency, MediaKind, MediaTime, Mid};
use str0m::net::{Protocol, Receive};
use str0m::{Candidate, Event, Input, Output, Rtc};

use super::Sfu;

const SFU: &str = "10.9.0.1:3480";

struct Peer {
    addr: SocketAddr,
    rtc: Rtc,
    received: usize,
    connected: bool,
    /// Data channel messages and closed channels.
    messages: Vec<Vec<u8>>,
    closed: usize,
}

impl Peer {
    fn new(addr: &str, now: Instant) -> Self {
        let addr: SocketAddr = addr.parse().unwrap();
        let mut rtc = Rtc::builder().build(now);
        rtc.add_local_candidate(Candidate::host(addr, "udp").unwrap());
        Self {
            addr,
            rtc,
            received: 0,
            connected: false,
            messages: Vec::new(),
            closed: 0,
        }
    }

    /// Output toward the SFU; counts received media.
    fn poll(&mut self, now: Instant) -> Vec<(SocketAddr, SocketAddr, Vec<u8>)> {
        self.rtc.handle_input(Input::Timeout(now)).unwrap();
        let mut out = Vec::new();
        loop {
            match self.rtc.poll_output().unwrap() {
                Output::Transmit(t) => out.push((self.addr, t.destination, t.contents.to_vec())),
                Output::Timeout(_) => break,
                Output::Event(Event::Connected) => self.connected = true,
                Output::Event(Event::MediaData(_)) => self.received += 1,
                Output::Event(Event::ChannelData(d)) => self.messages.push(d.data),
                Output::Event(Event::ChannelClose(_)) => self.closed += 1,
                Output::Event(_) => {}
            }
        }
        out
    }

    fn receive(&mut self, now: Instant, from: SocketAddr, data: &[u8]) {
        let input = Input::Receive(
            now,
            Receive {
                proto: Protocol::Udp,
                source: from,
                destination: self.addr,
                contents: data.try_into().unwrap(),
            },
        );
        self.rtc.handle_input(input).unwrap();
    }
}

fn offer(sdp: &SdpOffer) -> Value {
    json!({ "type": "offer", "sdp": sdp.to_sdp_string() })
}

/// Moves datagrams between the peers and the SFU for `steps` ms of simulated time.
fn run(
    sfu: &mut Sfu,
    peers: &mut [&mut Peer],
    now: &mut Instant,
    steps: u32,
    mut each: impl FnMut(&mut [&mut Peer], Instant),
) {
    let sfu_addr: SocketAddr = SFU.parse().unwrap();
    for _ in 0..steps {
        *now += Duration::from_millis(1);
        each(peers, *now);
        for peer in peers.iter_mut() {
            for (from, to, data) in peer.poll(*now) {
                assert_eq!(to, sfu_addr);
                sfu.receive(*now, from, to, &data);
            }
        }
        let (out, _) = sfu.poll(*now);
        for (to, data) in out {
            if let Some(peer) = peers.iter_mut().find(|p| p.addr == to) {
                peer.receive(*now, sfu_addr, &data);
            }
        }
    }
}

#[test]
#[allow(clippy::too_many_lines, clippy::similar_names)] // one call from offer to recording
fn two_peers_exchange_media_through_the_sfu() {
    let mut now = Instant::now();
    let mut sfu = Sfu::new(SFU.parse().unwrap(), now);
    let app = ("app1", "tenant1");
    let mut pusher = Peer::new("10.9.0.2:5000", now);
    let mut puller = Peer::new("10.9.0.3:5000", now);

    // The pusher: sessions/new, then tracks/new with its offer and a local audio track.
    let created = sfu.call(now, app, "sessions/new", "s-push", &json!({}));
    assert_eq!(created.status, 201);
    assert_eq!(created.body["sessionId"], "s-push");
    let mut change = pusher.rtc.sdp_api();
    let mid = change.add_media(MediaKind::Audio, Direction::SendOnly, None, None, None);
    let (local_offer, pending) = change.apply().unwrap();
    let pushed = sfu.call(
        now,
        app,
        "tracks/new",
        "s-push",
        &json!({ "sessionDescription": offer(&local_offer),
                 "tracks": [{ "location": "local", "mid": mid.to_string(), "trackName": "mic" }] }),
    );
    assert_eq!(pushed.status, 200, "{}", pushed.body);
    assert_eq!(pushed.body["requiresImmediateRenegotiation"], false);
    let answer =
        SdpAnswer::from_sdp_string(pushed.body["sessionDescription"]["sdp"].as_str().unwrap())
            .unwrap();
    pusher.rtc.sdp_api().accept_answer(pending, answer).unwrap();
    assert_eq!(sfu.pushed_kind("s-push", "mic"), Some(MediaKind::Audio));

    // The puller: sessions/new, tracks/new remote → the SFU's offer → answer via renegotiate.
    assert_eq!(
        sfu.call(now, app, "sessions/new", "s-pull", &json!({}))
            .status,
        201
    );
    // Another app's session is not reachable.
    let foreign = sfu.call(now, ("app2", "tenant1"), "get", "s-push", &json!({}));
    assert_eq!(foreign.status, 404);
    let pulled = sfu.call(
        now,
        app,
        "tracks/new",
        "s-pull",
        &json!({ "tracks": [{ "location": "remote", "sessionId": "s-push", "trackName": "mic" }] }),
    );
    assert_eq!(pulled.status, 200, "{}", pulled.body);
    assert_eq!(pulled.body["requiresImmediateRenegotiation"], true);
    let sfu_offer =
        SdpOffer::from_sdp_string(pulled.body["sessionDescription"]["sdp"].as_str().unwrap())
            .unwrap();
    let answer = puller.rtc.sdp_api().accept_offer(sfu_offer).unwrap();
    let done = sfu.call(
        now,
        app,
        "renegotiate",
        "s-pull",
        &json!({ "sessionDescription": { "type": "answer", "sdp": answer.to_sdp_string() } }),
    );
    assert_eq!(done.status, 200, "{}", done.body);

    // Connect, then push 20 ms Opus frames for a second.
    run(
        &mut sfu,
        &mut [&mut pusher, &mut puller],
        &mut now,
        2000,
        |_, _| {},
    );
    assert!(pusher.connected && puller.connected);
    // Record the pushed track while it plays.
    let started = sfu.call(
        now,
        app,
        "recordings/start",
        "s-push",
        &json!({ "recording": "r1", "tracks": ["mic"] }),
    );
    assert_eq!(started.status, 200, "{}", started.body);
    let mut t = 0u64;
    run(
        &mut sfu,
        &mut [&mut pusher, &mut puller],
        &mut now,
        1000,
        |peers, now| {
            t += 1;
            if !t.is_multiple_of(20) {
                return;
            }
            let rtc = &mut peers[0].rtc;
            let writer = rtc.writer(Mid::from(mid.to_string().as_str())).unwrap();
            let pt = writer
                .payload_params()
                .find(|p| p.spec().codec == Codec::Opus)
                .unwrap()
                .pt();
            let time = MediaTime::new(t * 48, Frequency::FORTY_EIGHT_KHZ);
            writer.write(pt, now, time, vec![0xf8, 0xff, 0xfe]).unwrap();
        },
    );
    assert!(
        puller.received > 10,
        "puller got {} frames",
        puller.received
    );
    let chunks = sfu.take_chunks();
    assert!(chunks.len() > 10);
    assert!(
        chunks
            .iter()
            .all(|c| c.recording == "r1" && c.track == "mic" && c.extension == "ogg")
    );
    assert_eq!(&chunks[0].data[..4], b"OggS");
    assert_eq!(
        sfu.call(
            now,
            app,
            "recordings/stop",
            "s-push",
            &json!({ "recording": "r1" })
        )
        .status,
        200
    );
    let last = sfu.take_chunks();
    assert!(last.len() == 1 && last[0].last);

    let got = sfu.call(now, app, "get", "s-pull", &json!({}));
    assert_eq!(got.body["tracks"][0]["location"], "remote");
    let (sessions, usage) = sfu.report(now);
    assert_eq!(sessions.len(), 2);
    let u = &usage["app1"];
    assert_eq!((u.tenant.as_str(), u.sessions), ("tenant1", 2));
    assert!(u.bytes_in > 0 && u.bytes_out > 0);

    // Closing the pulled track asks the puller to renegotiate.
    let pull_mid = pulled.body["tracks"][0]["mid"].as_str().unwrap().to_owned();
    let closed = sfu.call(
        now,
        app,
        "tracks/close",
        "s-pull",
        &json!({ "tracks": [{ "mid": pull_mid }] }),
    );
    assert_eq!(closed.body["requiresImmediateRenegotiation"], true);
    assert_eq!(
        sfu.call(now, app, "close", "s-push", &json!({})).status,
        200
    );
    assert_eq!(sfu.len(), 1);
}

#[test]
fn refuses_bad_calls() {
    let now = Instant::now();
    let mut sfu = Sfu::new(SFU.parse().unwrap(), now);
    let app = ("a", "t");
    assert_eq!(sfu.call(now, app, "get", "nope", &json!({})).status, 404);
    assert_eq!(
        sfu.call(now, app, "sessions/new", "s", &json!({})).status,
        201
    );
    assert_eq!(
        sfu.call(now, app, "sessions/new", "s", &json!({})).status,
        409
    );
    let bad = sfu.call(
        now,
        app,
        "sessions/new",
        "x",
        &json!({ "sessionDescription": { "type": "offer", "sdp": "nonsense" } }),
    );
    assert_eq!(bad.status, 400);
    assert_eq!(bad.body["errorCode"], "invalid_sdp");
    assert_eq!(
        sfu.call(now, app, "tracks/new", "s", &json!({ "tracks": [] }))
            .status,
        400
    );
    let missing = sfu.call(
        now,
        app,
        "tracks/new",
        "s",
        &json!({ "tracks": [{ "location": "remote", "sessionId": "s", "trackName": "none" }] }),
    );
    assert_eq!(missing.body["tracks"][0]["errorCode"], "not_found");
    assert_eq!(
        sfu.call(
            now,
            app,
            "renegotiate",
            "s",
            &json!({ "sessionDescription": { "type": "answer", "sdp": "" } })
        )
        .status,
        409
    );
}

/// A session with an SCTP association: the peer offers an in-band channel (as browsers do before
/// they call `datachannels/new`) with `sessions/new`.
fn connect_with_channels(sfu: &mut Sfu, peer: &mut Peer, now: Instant, session: &str) {
    let mut change = peer.rtc.sdp_api();
    change.add_channel("bootstrap".into());
    let (local_offer, pending) = change.apply().unwrap();
    let created = sfu.call(
        now,
        ("app1", "tenant1"),
        "sessions/new",
        session,
        &json!({ "sessionDescription": offer(&local_offer) }),
    );
    assert_eq!(created.status, 201, "{}", created.body);
    let answer =
        SdpAnswer::from_sdp_string(created.body["sessionDescription"]["sdp"].as_str().unwrap())
            .unwrap();
    peer.rtc.sdp_api().accept_answer(pending, answer).unwrap();
}

/// The SCTP stream id of the `index`th channel in a `datachannels/new` answer.
fn channel_id(answer: &Value, index: usize) -> u16 {
    u16::try_from(answer["dataChannels"][index]["id"].as_u64().unwrap()).unwrap()
}

#[test]
fn data_channels_fan_out_and_close_with_the_publisher() {
    let mut now = Instant::now();
    let mut sfu = Sfu::new(SFU.parse().unwrap(), now);
    let app = ("app1", "tenant1");
    let mut publisher = Peer::new("10.9.0.2:5000", now);
    let mut subscriber = Peer::new("10.9.0.3:5000", now);
    connect_with_channels(&mut sfu, &mut publisher, now, "s-pub");
    connect_with_channels(&mut sfu, &mut subscriber, now, "s-sub");
    run(
        &mut sfu,
        &mut [&mut publisher, &mut subscriber],
        &mut now,
        300,
        |_, _| {},
    );
    assert!(publisher.connected && subscriber.connected);

    // Publish "chat", subscribe to it: both sides open the channel with the SFU's id.
    let publish_answer = sfu.call(
        now,
        app,
        "datachannels/new",
        "s-pub",
        &json!({ "dataChannels": [{ "location": "local", "dataChannelName": "chat" }] }),
    );
    assert_eq!(publish_answer.status, 200, "{}", publish_answer.body);
    let pub_id = channel_id(&publish_answer.body, 0);
    let subscribe_answer = sfu.call(
        now,
        app,
        "datachannels/new",
        "s-sub",
        &json!({ "dataChannels": [
            { "location": "remote", "sessionId": "s-pub", "dataChannelName": "chat" },
            { "location": "remote", "sessionId": "s-pub", "dataChannelName": "nope" },
        ] }),
    );
    let channels = &subscribe_answer.body["dataChannels"];
    assert_eq!(channels[1]["errorCode"], "not_found");
    let sub_id = channel_id(&subscribe_answer.body, 0);
    let negotiated = |id| ChannelConfig {
        label: "chat".into(),
        negotiated: Some(id),
        ..ChannelConfig::default()
    };
    let out = publisher
        .rtc
        .direct_api()
        .create_data_channel(negotiated(pub_id));
    subscriber
        .rtc
        .direct_api()
        .create_data_channel(negotiated(sub_id));
    let mut sent = 0;
    run(
        &mut sfu,
        &mut [&mut publisher, &mut subscriber],
        &mut now,
        500,
        |peers, _| {
            if sent < 3
                && peers[0].rtc.channel(out).is_some_and(|mut c| {
                    c.write(false, format!("hello {sent}").as_bytes())
                        .unwrap_or(false)
                })
            {
                sent += 1;
            }
        },
    );
    assert_eq!(
        subscriber.messages,
        [
            b"hello 0".to_vec(),
            b"hello 1".to_vec(),
            b"hello 2".to_vec()
        ],
        "ordered by default"
    );
    let (_, usage) = sfu.report(now);
    assert_eq!(usage["app1"].channel_messages, 3);

    // The publisher's session ends: the subscriber's channel closes.
    let closed_before = subscriber.closed;
    assert_eq!(sfu.call(now, app, "close", "s-pub", &json!({})).status, 200);
    run(
        &mut sfu,
        &mut [&mut publisher, &mut subscriber],
        &mut now,
        300,
        |_, _| {},
    );
    assert!(
        subscriber.closed > closed_before,
        "the subscriber's channel closed"
    );
    let again = sfu.call(
        now,
        app,
        "datachannels/new",
        "s-sub",
        &json!({ "dataChannels": [{ "location": "remote", "sessionId": "s-pub", "dataChannelName": "chat" }] }),
    );
    assert_eq!(again.body["dataChannels"][0]["errorCode"], "not_found");
}
