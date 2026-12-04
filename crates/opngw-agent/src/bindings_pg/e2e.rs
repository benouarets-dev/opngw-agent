//! Pooling end to end, without Docker: clients (psql when installed, and a small client here) →
//! the proxy → mutual TLS to a stand-in for the gateways' bindings listener → a stand-in for
//! PostgreSQL that speaks the protocol's start, simple and extended queries and cancel requests.

// One scenario reads better as a whole than split into helpers.
#![allow(clippy::too_many_lines)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use super::{
    ClientExchange, ServerExchange, Verifier, error_body, error_fields, read_small, write_message,
};
use crate::bindings::{Binding, Config, Environment};
use crate::testing::fail;

/// The stand-in for PostgreSQL: counts its connections and lets cancel requests through.
#[derive(Default)]
struct Fake {
    connections: AtomicUsize,
    open: Mutex<HashMap<String, usize>>,
    most: Mutex<HashMap<String, usize>>,
    cancels: Mutex<HashMap<u32, Arc<Notify>>>,
    verifiers: HashMap<String, Verifier>,
}

fn cstr(body: &[u8]) -> String {
    let end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
    String::from_utf8_lossy(&body[..end]).into_owned()
}

async fn fake_connection(mut stream: TcpStream, fake: Arc<Fake>) {
    let length = stream.read_u32().await.unwrap_or(0) as usize;
    let mut body = vec![0u8; length.saturating_sub(4)];
    if stream.read_exact(&mut body).await.is_err() || body.len() < 8 {
        return;
    }
    let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    if code == 80_877_102 {
        let pid = u32::from_be_bytes([body[4], body[5], body[6], body[7]]);
        if let Some(notify) = fake.cancels.lock().unwrap_or_else(|e| fail(e)).get(&pid) {
            notify.notify_one();
        }
        return;
    }
    let mut params = body[4..].split(|b| *b == 0);
    let mut user = String::new();
    while let (Some(key), Some(value)) = (params.next(), params.next()) {
        if key == b"user" {
            user = String::from_utf8_lossy(value).into_owned();
        }
    }
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let Some(verifier) = fake.verifiers.get(&user) else {
        return;
    };
    let mut mechanisms = 10u32.to_be_bytes().to_vec();
    mechanisms.extend_from_slice(b"SCRAM-SHA-256\0\0");
    let _ = write_message(&mut writer, b'R', &mechanisms).await;
    let Ok((_, first)) = read_small(&mut reader).await else {
        return;
    };
    let Some(exchange) =
        super::initial_response(&first).and_then(|first| ServerExchange::start(&first, verifier))
    else {
        return;
    };
    let mut continued = 11u32.to_be_bytes().to_vec();
    continued.extend_from_slice(exchange.server_first.as_bytes());
    let _ = write_message(&mut writer, b'R', &continued).await;
    let Ok((_, last)) = read_small(&mut reader).await else {
        return;
    };
    let Some(signature) = exchange.finish(&String::from_utf8_lossy(&last), verifier) else {
        let _ = write_message(&mut writer, b'E', &error_body("FATAL", "28P01", "wrong")).await;
        return;
    };
    let id = u32::try_from(fake.connections.fetch_add(1, Ordering::SeqCst) + 1).unwrap_or(0);
    {
        let mut open = fake.open.lock().unwrap_or_else(|e| fail(e));
        let count = open.entry(user.clone()).or_default();
        *count += 1;
        let mut most = fake.most.lock().unwrap_or_else(|e| fail(e));
        let top = most.entry(user.clone()).or_default();
        *top = (*top).max(*count);
    }
    let notify = Arc::new(Notify::new());
    fake.cancels
        .lock()
        .unwrap_or_else(|e| fail(e))
        .insert(id, Arc::clone(&notify));
    let mut done = 12u32.to_be_bytes().to_vec();
    done.extend_from_slice(format!("v={signature}").as_bytes());
    let _ = write_message(&mut writer, b'R', &done).await;
    let _ = write_message(&mut writer, b'R', &0u32.to_be_bytes()).await;
    let _ = write_message(&mut writer, b'S', b"server_version\x0018.1\x00").await;
    let _ = write_message(&mut writer, b'S', b"client_encoding\x00UTF8\x00").await;
    let mut key = id.to_be_bytes().to_vec();
    key.extend_from_slice(&42u32.to_be_bytes());
    let _ = write_message(&mut writer, b'K', &key).await;
    let _ = write_message(&mut writer, b'Z', b"I").await;
    let mut status = b'I';
    let row = |writer: &mut tokio::net::tcp::OwnedWriteHalf| {
        let mut description = 1u16.to_be_bytes().to_vec();
        description.extend_from_slice(b"pid\0");
        description.extend_from_slice(&0u32.to_be_bytes());
        description.extend_from_slice(&0u16.to_be_bytes());
        description.extend_from_slice(&23u32.to_be_bytes());
        description.extend_from_slice(&4u16.to_be_bytes());
        description.extend_from_slice(&(-1i32).to_be_bytes());
        description.extend_from_slice(&0u16.to_be_bytes());
        let text = id.to_string();
        let mut data = 1u16.to_be_bytes().to_vec();
        data.extend_from_slice(&u32::try_from(text.len()).unwrap_or(0).to_be_bytes());
        data.extend_from_slice(text.as_bytes());
        let mut out = Vec::new();
        for (tag, body) in [(b'T', description), (b'D', data)] {
            out.push(tag);
            out.extend_from_slice(&u32::try_from(body.len() + 4).unwrap_or(0).to_be_bytes());
            out.extend_from_slice(&body);
        }
        let _ = writer;
        out
    };
    while let Ok((tag, body)) = read_small(&mut reader).await {
        match tag {
            b'Q' => {
                let sql = cstr(&body);
                if sql == "BEGIN" {
                    status = b'T';
                    let _ = write_message(&mut writer, b'C', b"BEGIN\0").await;
                } else if sql == "COMMIT" {
                    status = b'I';
                    let _ = write_message(&mut writer, b'C', b"COMMIT\0").await;
                } else if sql.starts_with("SELECT pg_sleep") {
                    let cancelled =
                        tokio::time::timeout(Duration::from_secs(5), notify.notified()).await;
                    let message = if cancelled.is_ok() {
                        error_body("ERROR", "57014", "canceling statement due to user request")
                    } else {
                        error_body("ERROR", "XX000", "not cancelled")
                    };
                    let _ = write_message(&mut writer, b'E', &message).await;
                } else {
                    let out = row(&mut writer);
                    let _ = writer.write_all(&out).await;
                    let _ = write_message(&mut writer, b'C', b"SELECT 1\0").await;
                }
                let _ = write_message(&mut writer, b'Z', &[status]).await;
            }
            b'P' => {
                let _ = write_message(&mut writer, b'1', b"").await;
            }
            b'B' => {
                let _ = write_message(&mut writer, b'2', b"").await;
            }
            b'E' => {
                let out = row(&mut writer);
                // Execute sends rows without a description (the client asked for none).
                let _ = writer
                    .write_all(&out[out.iter().position(|b| *b == b'D').unwrap_or(0)..])
                    .await;
                let _ = write_message(&mut writer, b'C', b"SELECT 1\0").await;
            }
            b'S' => {
                let _ = write_message(&mut writer, b'Z', &[status]).await;
            }
            b'X' => break,
            _ => {}
        }
    }
    *fake
        .open
        .lock()
        .unwrap_or_else(|e| fail(e))
        .entry(user)
        .or_default() -= 1;
}

/// A client of the proxy.
struct Pg {
    reader: BufReader<tokio::net::tcp::OwnedReadHalf>,
    writer: tokio::net::tcp::OwnedWriteHalf,
    key: (u32, u32),
}

impl Pg {
    async fn connect(
        proxy: SocketAddr,
        user: &str,
        password: &str,
        database: &str,
    ) -> Result<Self, String> {
        let stream = TcpStream::connect(proxy).await.unwrap_or_else(|e| fail(e));
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::new(reader);
        let mut startup = super::PROTOCOL.to_be_bytes().to_vec();
        for (k, v) in [("user", user), ("database", database)] {
            startup.extend_from_slice(k.as_bytes());
            startup.push(0);
            startup.extend_from_slice(v.as_bytes());
            startup.push(0);
        }
        startup.push(0);
        let mut message = u32::try_from(startup.len() + 4)
            .unwrap_or(0)
            .to_be_bytes()
            .to_vec();
        message.extend_from_slice(&startup);
        writer
            .write_all(&message)
            .await
            .map_err(|e| e.to_string())?;
        let mut exchange = ClientExchange::new("clientnonce");
        let mut key = (0, 0);
        loop {
            let (tag, body) = read_small(&mut reader).await?;
            match tag {
                b'R' => match u32::from_be_bytes([body[0], body[1], body[2], body[3]]) {
                    10 => {
                        let first = exchange.client_first();
                        let mut response = b"SCRAM-SHA-256\0".to_vec();
                        response.extend_from_slice(
                            &u32::try_from(first.len()).unwrap_or(0).to_be_bytes(),
                        );
                        response.extend_from_slice(first.as_bytes());
                        write_message(&mut writer, b'p', &response).await?;
                    }
                    11 => {
                        let last = exchange
                            .client_final(&String::from_utf8_lossy(&body[4..]), password)
                            .ok_or("bad challenge")?;
                        write_message(&mut writer, b'p', last.as_bytes()).await?;
                    }
                    12 if !exchange.verify(&String::from_utf8_lossy(&body[4..])) => {
                        return Err("bad server signature".into());
                    }
                    _ => {}
                },
                b'K' => {
                    key = (
                        u32::from_be_bytes([body[0], body[1], body[2], body[3]]),
                        u32::from_be_bytes([body[4], body[5], body[6], body[7]]),
                    );
                }
                b'E' => return Err(error_fields(&body).0),
                b'Z' => break,
                _ => {}
            }
        }
        Ok(Self {
            reader,
            writer,
            key,
        })
    }

    /// Reads to `ReadyForQuery`: the first column of every row, or the error's code.
    async fn results(&mut self) -> Result<Vec<String>, String> {
        let mut rows = Vec::new();
        let mut error = None;
        loop {
            let Ok((tag, body)) = read_small(&mut self.reader).await else {
                return Err(error.unwrap_or_else(|| "closed".into()));
            };
            match tag {
                b'D' => {
                    let length = u32::from_be_bytes([body[2], body[3], body[4], body[5]]) as usize;
                    rows.push(String::from_utf8_lossy(&body[6..6 + length]).into_owned());
                }
                b'E' => error = Some(error_fields(&body).0),
                b'Z' => return error.map_or(Ok(rows), Err),
                _ => {}
            }
        }
    }

    async fn query(&mut self, sql: &str) -> Result<Vec<String>, String> {
        let mut body = sql.as_bytes().to_vec();
        body.push(0);
        write_message(&mut self.writer, b'Q', &body).await?;
        self.results().await
    }

    /// A named prepared statement, bound and executed (extended protocol).
    async fn prepared(&mut self, name: &str) -> Result<Vec<String>, String> {
        let mut parse = format!("{name}\0SELECT pid\0").into_bytes();
        parse.extend_from_slice(&0u16.to_be_bytes());
        write_message(&mut self.writer, b'P', &parse).await?;
        let mut bind = format!("\0{name}\0").into_bytes();
        bind.extend_from_slice(&[0, 0, 0, 0, 0, 0]);
        write_message(&mut self.writer, b'B', &bind).await?;
        let mut execute = b"\0".to_vec();
        execute.extend_from_slice(&0u32.to_be_bytes());
        write_message(&mut self.writer, b'E', &execute).await?;
        write_message(&mut self.writer, b'S', b"").await?;
        self.results().await
    }

    async fn close(mut self) {
        let _ = write_message(&mut self.writer, b'X', b"").await;
    }
}

async fn cancel(proxy: SocketAddr, key: (u32, u32)) {
    let mut stream = TcpStream::connect(proxy).await.unwrap_or_else(|e| fail(e));
    let mut message = 16u32.to_be_bytes().to_vec();
    message.extend_from_slice(&80_877_102u32.to_be_bytes());
    message.extend_from_slice(&key.0.to_be_bytes());
    message.extend_from_slice(&key.1.to_be_bytes());
    let _ = stream.write_all(&message).await;
}

async fn setup() -> (SocketAddr, Arc<Fake>) {
    let fake = Arc::new(Fake {
        verifiers: HashMap::from([
            ("shop_app".to_owned(), Verifier::new("app-pw")),
            ("shop_owner".to_owned(), Verifier::new("owner-pw")),
        ]),
        ..Fake::default()
    });
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    let serving = Arc::clone(&fake);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(fake_connection(stream, Arc::clone(&serving)));
        }
    });
    let pki = crate::testing::pki();
    let gateway = crate::testing::gateway(&pki, vec![("db.binding.opngw", address)]).await;
    let config = Config {
        gateway: gateway.to_string(),
        ca_pem: pki.ca_pem.clone(),
        environments: vec![Environment {
            application: "a".into(),
            environment: format!("pool-{}", uuid::Uuid::new_v4()),
            address: "127.0.0.1/8".into(),
            cert_pem: pki.environment.0.clone(),
            key_pem: pki.environment.1.clone(),
            object_hosts: Vec::new(),
            postgres_instances: Vec::new(),
            socket: String::new(),
            bindings: vec![Binding {
                name: "db".into(),
                kind: "postgres".into(),
                database: "shop".into(),
                user: "shop_app".into(),
                password: "app-pw".into(),
                owner_user: "shop_owner".into(),
                owner_password: "owner-pw".into(),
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
    let gateway = state.gateway.clone();
    let proxy = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let proxy_address = proxy.local_addr().unwrap_or_else(|e| fail(e));
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = proxy.accept().await {
            let (env, gateway) = (Arc::clone(&env), gateway.clone());
            tokio::spawn(async move {
                let Ok(start) = crate::bindings::startup(&mut stream).await else {
                    return;
                };
                if let Some(key) = start.cancel {
                    super::cancel(key).await;
                    return;
                }
                let binding = env.bindings[0].clone();
                let _ = super::serve(stream, &gateway, &env, &binding, &start).await;
            });
        }
    });
    (proxy_address, fake)
}

fn connections(fake: &Fake) -> usize {
    fake.connections.load(Ordering::SeqCst)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transactions_share_a_few_server_connections() {
    let (proxy, fake) = setup().await;

    // libpq authenticates against the proxy (SCRAM-SHA-256), when installed.
    let psql = [
        "/opt/homebrew/opt/libpq/bin/psql",
        "/usr/bin/psql",
        "/usr/local/bin/psql",
    ]
    .into_iter()
    .find(|p| std::path::Path::new(p).exists());
    if let Some(psql) = psql {
        let run = |password: &str| {
            tokio::process::Command::new(psql)
                .arg(format!(
                    "host=127.0.0.1 port={} user=shop_app password={password} dbname=shop sslmode=disable",
                    proxy.port()
                ))
                .args(["-Atc", "SELECT pid"])
                .output()
        };
        let out = run("app-pw").await.unwrap_or_else(|e| fail(e));
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "1");
        let wrong = run("nope").await.unwrap_or_else(|e| fail(e));
        assert!(!wrong.status.success());
        assert!(
            String::from_utf8_lossy(&wrong.stderr).contains("password authentication failed"),
            "{}",
            String::from_utf8_lossy(&wrong.stderr)
        );
    }

    // Statements outside transactions reuse one server connection.
    let mut one = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    let first = one.query("SELECT pid").await.unwrap_or_else(|e| fail(e));
    let mut two = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(
        two.query("SELECT pid").await.unwrap_or_else(|e| fail(e)),
        first
    );
    assert_eq!(
        one.query("SELECT pid").await.unwrap_or_else(|e| fail(e)),
        first
    );
    assert_eq!(connections(&fake), 1);
    one.close().await;
    two.close().await;

    // Who may connect.
    assert_eq!(
        Pg::connect(proxy, "shop_app", "wrong", "shop")
            .await
            .err()
            .as_deref(),
        Some("28P01")
    );
    assert_eq!(
        Pg::connect(proxy, "postgres", "x", "shop")
            .await
            .err()
            .as_deref(),
        Some("28000")
    );
    assert_eq!(
        Pg::connect(proxy, "shop_app", "app-pw", "other")
            .await
            .err()
            .as_deref(),
        Some("3D000")
    );

    // Ten open transactions take all ten connections; the eleventh client waits, then 53300.
    let mut holders = Vec::new();
    for _ in 0..super::POOL_SIZE {
        let mut client = Pg::connect(proxy, "shop_app", "app-pw", "shop")
            .await
            .unwrap_or_else(|e| fail(e));
        client.query("BEGIN").await.unwrap_or_else(|e| fail(e));
        holders.push(client);
    }
    assert_eq!(connections(&fake), super::POOL_SIZE);
    let mut late = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    assert_eq!(
        late.query("SELECT pid").await.err().as_deref(),
        Some("53300")
    );
    // A commit frees one for the next client.
    holders[0].query("COMMIT").await.unwrap_or_else(|e| fail(e));
    let mut next = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    next.query("SELECT pid").await.unwrap_or_else(|e| fail(e));
    for holder in &mut holders[1..] {
        holder.query("COMMIT").await.unwrap_or_else(|e| fail(e));
    }
    assert_eq!(connections(&fake), super::POOL_SIZE);
    assert_eq!(
        fake.most.lock().unwrap_or_else(|e| fail(e))["shop_app"],
        super::POOL_SIZE
    );

    // A named prepared statement keeps the session's connection; others don't get it.
    let mut pinned = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    let own = pinned.prepared("s1").await.unwrap_or_else(|e| fail(e));
    let mut other = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    for _ in 0..5 {
        assert_ne!(
            other.query("SELECT pid").await.unwrap_or_else(|e| fail(e)),
            own
        );
    }
    assert_eq!(
        pinned.query("SELECT pid").await.unwrap_or_else(|e| fail(e)),
        own
    );
    // An unnamed statement does not pin.
    let unnamed = other.prepared("").await.unwrap_or_else(|e| fail(e));
    assert_ne!(unnamed, own);
    // The pinned connection is closed with its session, not reused.
    let open_before = fake.open.lock().unwrap_or_else(|e| fail(e))["shop_app"];
    pinned.close().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        fake.open.lock().unwrap_or_else(|e| fail(e))["shop_app"],
        open_before - 1
    );

    // Cancel requests reach the server connection the client holds.
    let mut sleeper = Pg::connect(proxy, "shop_app", "app-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    let key = sleeper.key;
    let sleeping = tokio::spawn(async move { sleeper.query("SELECT pg_sleep(10)").await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel(proxy, key).await;
    let result = tokio::time::timeout(Duration::from_secs(3), sleeping)
        .await
        .unwrap_or_else(|e| fail(e))
        .unwrap_or_else(|e| fail(e));
    assert_eq!(result.err().as_deref(), Some("57014"));

    // The owner role has its own pool.
    let before = connections(&fake);
    let mut owner = Pg::connect(proxy, "shop_owner", "owner-pw", "shop")
        .await
        .unwrap_or_else(|e| fail(e));
    owner.query("SELECT pid").await.unwrap_or_else(|e| fail(e));
    assert_eq!(connections(&fake), before + 1);
}
