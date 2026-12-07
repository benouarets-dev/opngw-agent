use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use hickory_proto::op::{Edns, Message, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, Record, RecordType};

use super::*;
use crate::internal_dns::{NetworkView, ResolverFile, SharedNetwork, ZoneRecord};

fn network(name: &str, tenant: &str, app: &str, env: &str, third: u8) -> NetworkView {
    let mut names = BTreeMap::new();
    names.insert(
        "web".to_owned(),
        vec![
            IpAddr::from([10, 234, third, 2]),
            IpAddr::from([10, 234, third, 3]),
        ],
    );
    names.insert("db".to_owned(), vec![IpAddr::from([10, 234, third, 4])]);
    NetworkView {
        network: name.into(),
        tenant: tenant.into(),
        application: app.into(),
        environment: env.into(),
        subnet: format!("10.234.{third}.0/24"),
        address: Ipv4Addr::new(10, 234, third, 254),
        names,
    }
}

fn file() -> ResolverFile {
    ResolverFile {
        ttl: 60,
        component_ttl: 5,
        upstreams: Vec::new(),
        services: vec![ZoneRecord {
            name: "smtp.opngw".into(),
            addresses: vec!["10.0.0.2".parse().unwrap()],
        }],
        nodes: vec![ZoneRecord {
            name: "runner-1.node.opngw".into(),
            addresses: vec!["10.0.0.5".parse().unwrap()],
        }],
        networks: vec![
            network("opngw-a1-production", "t1", "shop", "production", 1),
            network("opngw-a1-staging", "t1", "shop", "staging", 2),
            network("opngw-b1-production", "t2", "blog", "production", 3),
        ],
        shared: vec![
            SharedNetwork {
                network: "opngw-isolates".into(),
                subnet: "172.20.0.0/16".into(),
                address: None,
            },
            SharedNetwork {
                network: "opngw-build".into(),
                subnet: "10.234.255.0/24".into(),
                address: Some(Ipv4Addr::new(10, 234, 255, 254)),
            },
        ],
    }
}

fn query(name: &str, kind: RecordType, dnssec: bool) -> Vec<u8> {
    let mut message = Message::query();
    message.metadata.recursion_desired = true;
    message.add_query(Query::query(Name::from_ascii(name).unwrap(), kind));
    if dnssec {
        let mut edns = Edns::new();
        edns.set_dnssec_ok(true);
        message.set_edns(edns);
    }
    message.to_vec().unwrap()
}

fn ask(view: &View, name: &str, kind: RecordType) -> Message {
    match answer(&file(), view, &query(name, kind, false), false).unwrap() {
        Outcome::Reply(bytes) => Message::from_vec(&bytes).unwrap(),
        Outcome::Forward => panic!("{name} forwarded"),
    }
}

fn addresses(message: &Message) -> Vec<String> {
    message
        .answers
        .iter()
        .map(|r| match &r.data {
            RData::A(a) => a.0.to_string(),
            RData::AAAA(a) => a.0.to_string(),
            other => format!("{other:?}"),
        })
        .collect()
}

fn shop() -> View {
    View::Network("opngw-a1-production".into())
}

#[test]
fn a_tenant_resolves_its_own_names() {
    let full = ask(&shop(), "web.production.shop.internal.", RecordType::A);
    assert_eq!(full.metadata.response_code, ResponseCode::NoError);
    assert!(full.metadata.authoritative);
    assert_eq!(addresses(&full), ["10.234.1.2", "10.234.1.3"]);
    assert_eq!(full.answers[0].ttl, 5);
    // `<component>.<application>.internal` is the caller's own environment.
    let short = ask(&shop(), "db.shop.internal.", RecordType::A);
    assert_eq!(addresses(&short), ["10.234.1.4"]);
    // Another environment of the same tenant by its full name.
    let staging = ask(&shop(), "DB.Staging.shop.internal.", RecordType::A);
    assert_eq!(addresses(&staging), ["10.234.2.4"]);
    // Existing names without that type, and names in between: no data, with the SOA.
    for (name, kind) in [
        ("web.production.shop.internal.", RecordType::AAAA),
        ("web.production.shop.internal.", RecordType::TXT),
        ("staging.shop.internal.", RecordType::A),
        ("shop.internal.", RecordType::A),
    ] {
        let reply = ask(&shop(), name, kind);
        assert_eq!(
            reply.metadata.response_code,
            ResponseCode::NoError,
            "{name}"
        );
        assert_eq!(reply.answers, Vec::<Record>::new(), "{name}");
        assert_eq!(reply.authorities.len(), 1, "{name}");
    }
    let soa = ask(&shop(), "internal.", RecordType::SOA);
    assert_eq!(soa.answers.len(), 1);
}

#[test]
fn other_tenants_names_do_not_exist() {
    for name in [
        "web.production.blog.internal.",
        "web.blog.internal.",
        "blog.internal.",
        "nothing.production.shop.internal.",
        "a.b.c.d.internal.",
    ] {
        let reply = ask(&shop(), name, RecordType::A);
        assert_eq!(
            reply.metadata.response_code,
            ResponseCode::NXDomain,
            "{name}"
        );
        assert_eq!(reply.answers, Vec::<Record>::new());
        assert_eq!(reply.authorities.len(), 1);
    }
    // The other tenant sees its own names and not the first one's.
    let blog = View::Network("opngw-b1-production".into());
    assert_eq!(
        addresses(&ask(&blog, "web.blog.internal.", RecordType::A)),
        ["10.234.3.2", "10.234.3.3"]
    );
    let reply = ask(&blog, "web.shop.internal.", RecordType::A);
    assert_eq!(reply.metadata.response_code, ResponseCode::NXDomain);
}

#[test]
fn services_for_everyone_nodes_for_the_platform() {
    assert_eq!(
        addresses(&ask(&shop(), "smtp.opngw.", RecordType::A)),
        ["10.0.0.2"]
    );
    let hidden = ask(&shop(), "runner-1.node.opngw.", RecordType::A);
    assert_eq!(hidden.metadata.response_code, ResponseCode::NXDomain);
    assert_eq!(
        addresses(&ask(&View::Platform, "runner-1.node.opngw.", RecordType::A)),
        ["10.0.0.5"]
    );
    assert_eq!(
        ask(&View::Platform, "smtp.opngw.", RecordType::A).answers[0].ttl,
        60
    );
    // The platform view has no tenant names.
    let none = ask(
        &View::Platform,
        "web.production.shop.internal.",
        RecordType::A,
    );
    assert_eq!(none.metadata.response_code, ResponseCode::NXDomain);
}

#[test]
fn only_public_names_are_forwarded() {
    let forwarded = answer(
        &file(),
        &shop(),
        &query("example.com.", RecordType::A, true),
        false,
    );
    assert_eq!(forwarded, Some(Outcome::Forward));
    for name in ["control.", "runner.opngw-a1-production.", "localhost."] {
        let reply = ask(&shop(), name, RecordType::A);
        assert_eq!(
            reply.metadata.response_code,
            ResponseCode::NXDomain,
            "{name}"
        );
        assert_eq!(reply.authorities, Vec::<Record>::new());
    }
    // Responses and garbage are not answered.
    assert_eq!(answer(&file(), &shop(), b"\x00\x01", false), None);
}

/// A UDP socket and a TCP listener on the same loopback port. The port the system hands out for
/// UDP can be taken over TCP by another process, so this tries again.
async fn udp_and_tcp() -> (UdpSocket, SocketAddr, TcpListener) {
    for _ in 0..20 {
        let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = udp.local_addr().unwrap();
        match TcpListener::bind(address).await {
            Ok(tcp) => return (udp, address, tcp),
            Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::AddrInUse, "{e}"),
        }
    }
    panic!("no loopback port free over both UDP and TCP");
}

/// A fake upstream that answers every query with its own bytes, flagged as a response with `AD`
/// (as a validating resolver would), over UDP and TCP.
async fn upstream() -> SocketAddr {
    let (udp, address, tcp) = udp_and_tcp().await;
    let flag = |mut bytes: Vec<u8>| {
        bytes[2] |= 0x80;
        bytes[3] |= 0x20;
        bytes
    };
    tokio::spawn(async move {
        let mut buf = vec![0u8; 4096];
        loop {
            let (len, peer) = udp.recv_from(&mut buf).await.unwrap();
            udp.send_to(&flag(buf[..len].to_vec()), peer).await.unwrap();
        }
    });
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = tcp.accept().await.unwrap();
            let mut len = [0u8; 2];
            stream.read_exact(&mut len).await.unwrap();
            let mut query = vec![0u8; usize::from(u16::from_be_bytes(len))];
            stream.read_exact(&mut query).await.unwrap();
            let reply = flag(query);
            stream.write_all(&len).await.unwrap();
            stream.write_all(&reply).await.unwrap();
        }
    });
    address
}

#[tokio::test]
async fn forwarding_passes_the_query_and_answer_through() {
    let up = upstream().await;
    let unreachable: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let query = query("example.com.", RecordType::A, true);
    for tcp in [false, true] {
        let reply = forward(&[unreachable, up], &query, tcp).await.unwrap();
        // Same id as the client's, every other byte as the upstream sent it: the DO bit stays
        // in the OPT record, AD is passed on.
        assert_eq!(reply[..2], query[..2]);
        assert_eq!(reply[4..], query[4..]);
        let message = Message::from_vec(&reply).unwrap();
        assert!(message.metadata.authentic_data);
        assert!(message.edns.unwrap().flags().dnssec_ok);
    }
    assert_eq!(forward(&[unreachable], &query, false).await, None);
}

#[tokio::test]
async fn queries_from_outside_the_network_are_dropped() {
    let up = upstream().await;
    let state: Shared = Arc::new(RwLock::new(Arc::new(State {
        file: file(),
        upstreams: vec![up],
    })));
    let inside: SocketAddr = "10.234.1.7:5353".parse().unwrap();
    let outside: SocketAddr = "10.234.3.7:5353".parse().unwrap();
    let name = query("web.shop.internal.", RecordType::A, false);
    assert!(
        handle(&state, &shop(), inside, &name, false)
            .await
            .is_some()
    );
    assert!(
        handle(&state, &shop(), outside, &name, false)
            .await
            .is_none()
    );
    let public = query("example.com.", RecordType::A, false);
    assert!(
        handle(&state, &shop(), inside, &public, true)
            .await
            .is_some()
    );
    // Without a reachable upstream: SERVFAIL.
    let state: Shared = Arc::new(RwLock::new(Arc::new(State {
        file: file(),
        upstreams: vec!["127.0.0.1:9".parse().unwrap()],
    })));
    let reply = handle(&state, &shop(), inside, &public, false)
        .await
        .unwrap();
    assert_eq!(
        Message::from_vec(&reply).unwrap().metadata.response_code,
        ResponseCode::ServFail
    );
}

#[test]
fn the_shared_view_has_the_services_only() {
    let shared = View::Shared;
    assert_eq!(
        addresses(&ask(&shared, "smtp.opngw.", RecordType::A)),
        ["10.0.0.2"]
    );
    for name in [
        "runner-1.node.opngw.",
        "web.production.shop.internal.",
        "web.shop.internal.",
    ] {
        assert_eq!(
            ask(&shared, name, RecordType::A).metadata.response_code,
            ResponseCode::NXDomain,
            "{name}"
        );
    }
    let public = query("example.com.", RecordType::A, false);
    assert_eq!(
        answer(&file(), &shared, &public, false),
        Some(Outcome::Forward)
    );
}

#[test]
fn the_shared_view_admits_the_shared_subnets_only() {
    let file = file();
    let shared = View::Shared;
    assert!(admitted(&file, &shared, "172.20.3.4".parse().unwrap()));
    assert!(admitted(&file, &shared, "10.234.255.7".parse().unwrap()));
    // An environment network and anything else are not shared.
    assert!(!admitted(&file, &shared, "10.234.1.7".parse().unwrap()));
    assert!(!admitted(&file, &shared, "192.168.1.9".parse().unwrap()));
    // Environment listeners keep their own subnet.
    assert!(admitted(&file, &shop(), "10.234.1.7".parse().unwrap()));
    assert!(!admitted(&file, &shop(), "172.20.3.4".parse().unwrap()));
}

/// A fake upstream that answers over TCP only (its UDP port drops every query).
async fn tcp_only_upstream() -> (SocketAddr, UdpSocket) {
    let (udp, address, tcp) = udp_and_tcp().await;
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = tcp.accept().await.unwrap();
            let mut len = [0u8; 2];
            stream.read_exact(&mut len).await.unwrap();
            let mut reply = vec![0u8; usize::from(u16::from_be_bytes(len))];
            stream.read_exact(&mut reply).await.unwrap();
            reply[2] |= 0x80;
            stream.write_all(&len).await.unwrap();
            stream.write_all(&reply).await.unwrap();
        }
    });
    // Kept open and never read: UDP queries time out instead of being refused.
    (address, udp)
}

#[tokio::test]
async fn udp_falls_back_to_tcp() {
    let (up, _silent) = tcp_only_upstream().await;
    let query = query("example.com.", RecordType::A, false);
    let reply = forward(&[up], &query, false).await.unwrap();
    assert_eq!(reply[..2], query[..2]);
    let message = Message::from_vec(&reply).unwrap();
    assert_eq!(
        message.metadata.message_type,
        hickory_proto::op::MessageType::Response
    );
}
