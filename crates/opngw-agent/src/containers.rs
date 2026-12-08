//! Containers of Durable Objects (opngw ADR-0136 §2): one container per object of a class with
//! a container (Wrangler's `containers`), started and stopped by the object's `ctx.container`.
//! The bindings proxy forwards the isolates' calls over the Unix socket [`SOCKET`] in the
//! directory both share, with the environment; the runner runs the containers in the
//! environment's network, with the class's limits, and tells the proxy their addresses (the
//! proxy, which is in that network, carries the requests to their ports).
//!
//! Paths: `POST /{class}/{id}/start` (`{env, entrypoint, enableInternet}`),
//! `POST /{class}/{id}/monitor` (`{running, exit_code}` once it stopped, or after 50 s),
//! `POST /{class}/{id}/destroy`, `POST /{class}/{id}/signal` (`{signal}`) and
//! `POST /{class}/{id}/address` (`{address}`).

use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, RwLock};
use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::{Method, Request, Response};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::browser::{Failure, json_answer};
use crate::engine::Engine;

type Body =
    http_body_util::combinators::BoxBody<bytes::Bytes, Box<dyn std::error::Error + Send + Sync>>;

/// The socket's name in the shared directory.
pub(crate) const SOCKET: &str = "containers.sock";
/// Header with the calling environment (`<application>/<environment>`), set by the proxy.
pub(crate) const ENVIRONMENT_HEADER: &str = "x-opngw-environment";
/// Header with the class's settings (the isolate's `OPNGW_CONTAINERS` entry).
pub(crate) const SETTINGS_HEADER: &str = "x-opngw-container-settings";
/// Label of every container instance (not `com.opngw.managed`: the reconcile loop keeps away).
const LABEL: &str = "com.opngw.container-instance";
/// Label with `<environment>/<class>/<id>`.
const KEY_LABEL: &str = "com.opngw.container-instance.key";
/// The most a class gets, whatever its settings say (Cloudflare's largest instance type).
const MAX_MEMORY_MIB: u64 = 12_288;
const MAX_CPU_MILLIS: u64 = 4_000;
const MAX_INSTANCES: usize = 20;
/// How long a monitor call waits for the container to stop.
const MONITOR: Duration = Duration::from_secs(50);
/// Largest request body (start options).
const MAX_BODY: usize = 64 << 10;

/// The networks of the runner's environments: `<application>/<environment>` → Docker network,
/// kept by the bindings sync.
pub(crate) static NETWORKS: LazyLock<RwLock<BTreeMap<String, String>>> =
    LazyLock::new(|| RwLock::new(BTreeMap::new()));

/// A class's settings (the translation's, capped).
#[derive(Debug, Clone, Deserialize)]
struct Settings {
    image: String,
    #[serde(default = "default_memory")]
    memory_mib: u64,
    #[serde(default = "default_cpu")]
    cpu_millis: u64,
    #[serde(default = "default_instances")]
    max_instances: usize,
}

fn default_memory() -> u64 {
    256
}
fn default_cpu() -> u64 {
    62
}
fn default_instances() -> usize {
    10
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Start {
    #[serde(default)]
    env: BTreeMap<String, String>,
    #[serde(default)]
    entrypoint: Option<Vec<String>>,
    #[serde(default = "yes")]
    enable_internet: bool,
}

fn yes() -> bool {
    true
}

#[derive(Debug, Clone)]
struct Instance {
    container: String,
    address: String,
}

struct Pool {
    docker: Engine,
    /// The runner's registry logins: an image built by opngw is in its private registry.
    auth: BTreeMap<String, Value>,
    instances: Mutex<HashMap<String, Instance>>,
    /// Starts in flight, so one object never gets two containers.
    starting: tokio::sync::Mutex<()>,
}

/// The container name of an instance.
fn name(key: &str) -> String {
    let digest = ring::digest::digest(&ring::digest::SHA256, key.as_bytes());
    format!("opngw-ct-{}", opngw_workerd::hex(&digest.as_ref()[..12]))
}

/// Whether `name` is a variable name a container can get.
fn env_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.contains(['=', '\0'])
        && !name.starts_with(|c: char| c.is_ascii_digit())
}

/// The Docker configuration of an instance.
fn container_config(settings: &Settings, start: &Start, key: &str, network: &str) -> Value {
    let env: Vec<String> = start.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let mut config = json!({
        "Image": settings.image,
        "Env": env,
        "Labels": { LABEL: "true", KEY_LABEL: key },
        "HostConfig": {
            "NetworkMode": network,
            "Memory": settings.memory_mib.min(MAX_MEMORY_MIB) << 20,
            "NanoCpus": settings.cpu_millis.clamp(1, MAX_CPU_MILLIS) * 1_000_000,
            "PidsLimit": 1024,
            "SecurityOpt": ["no-new-privileges"],
            "RestartPolicy": { "Name": "no" },
            "LogConfig": { "Type": "json-file", "Config": { "max-size": "10m", "max-file": "2" } },
        },
    });
    if let Some(entrypoint) = start.entrypoint.as_ref().filter(|e| !e.is_empty()) {
        config["Entrypoint"] = json!(entrypoint);
        config["Cmd"] = json!([]);
    }
    config
}

/// Serves the proxy on `<dir>/containers.sock` until the process ends; removes the instances a
/// previous run left behind first, and every minute those of environments no longer here.
pub async fn run(dir: PathBuf, docker: Engine, auth: BTreeMap<String, Value>) {
    let path = dir.join(SOCKET);
    let _ = std::fs::remove_file(&path);
    let listener = match tokio::net::UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error, path = %path.display(), "containers: cannot listen");
            return;
        }
    };
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666));
    }
    if let Ok(left) = docker.labeled(LABEL).await {
        for container in left {
            let _ = docker.kill_remove(&container.id).await;
        }
    }
    let pool = Arc::new(Pool {
        docker,
        auth,
        instances: Mutex::new(HashMap::new()),
        starting: tokio::sync::Mutex::new(()),
    });
    let sweeper = Arc::clone(&pool);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_mins(1)).await;
            sweeper.sweep().await;
        }
    });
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
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

impl Pool {
    async fn handle(self: &Arc<Self>, request: Request<Incoming>) -> Response<Body> {
        match self.route(request).await {
            Ok(response) => response,
            Err(failure) => failure.response(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Instance>> {
        self.instances
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    async fn route(
        self: &Arc<Self>,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Failure> {
        if request.method() != Method::POST {
            return Err(Failure::new(405, "method_not_allowed", "POST only"));
        }
        let header = |name: &str| {
            request
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let environment = header(ENVIRONMENT_HEADER)
            .filter(|e| !e.is_empty())
            .ok_or_else(|| Failure::new(400, "invalid", "no environment"))?;
        let path = request.uri().path().to_owned();
        let mut parts = path.trim_start_matches('/').splitn(3, '/');
        let (Some(class), Some(id), Some(op)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(Failure::new(404, "not_found", "no such path"));
        };
        if class.is_empty() || class.len() > 128 || id.is_empty() || id.len() > 128 {
            return Err(Failure::new(400, "invalid", "a class and an object id"));
        }
        let key = format!("{environment}/{class}/{id}");
        let settings = header(SETTINGS_HEADER);
        let body = http_body_util::Limited::new(request.into_body(), MAX_BODY)
            .collect()
            .await
            .map_err(|_| Failure::new(413, "too_large", "the request is too large"))?
            .to_bytes();
        let answer = |value: Value| Ok(json_answer(200, &value));
        match op {
            "start" => {
                let settings: Settings = settings
                    .and_then(|s| serde_json::from_str(&s).ok())
                    .filter(|s: &Settings| !s.image.is_empty())
                    .ok_or_else(|| {
                        Failure::new(400, "invalid", "the class has no container settings")
                    })?;
                let raw: &[u8] = if body.is_empty() { b"{}" } else { &body };
                let start: Start = serde_json::from_slice(raw)
                    .map_err(|e| Failure::new(400, "invalid", format!("start options: {e}")))?;
                self.start(&environment, class, &key, &settings, &start)
                    .await?;
                answer(json!({ "running": true }))
            }
            "monitor" => {
                let (running, exit_code) = self.monitor(&key).await;
                answer(json!({ "running": running, "exit_code": exit_code }))
            }
            "destroy" => {
                let instance = self.lock().remove(&key);
                if let Some(instance) = instance {
                    let _ = self.docker.kill_remove(&instance.container).await;
                }
                answer(json!({}))
            }
            "signal" => {
                let signal = serde_json::from_slice::<Value>(&body)
                    .ok()
                    .and_then(|v| v["signal"].as_u64())
                    .and_then(|s| u8::try_from(s).ok())
                    .filter(|s| (1..=64).contains(s))
                    .ok_or_else(|| {
                        Failure::new(400, "invalid", "signal is a number from 1 to 64")
                    })?;
                let instance = self.lock().get(&key).cloned();
                if let Some(instance) = instance {
                    let _ = self.docker.signal(&instance.container, signal).await;
                }
                answer(json!({}))
            }
            "address" => {
                let instance = self.lock().get(&key).cloned();
                match instance {
                    Some(instance) => answer(json!({ "address": instance.address })),
                    None => Err(Failure::new(
                        404,
                        "not_running",
                        "the container is not running",
                    )),
                }
            }
            _ => Err(Failure::new(404, "not_found", "no such path")),
        }
    }

    async fn start(
        &self,
        environment: &str,
        class: &str,
        key: &str,
        settings: &Settings,
        start: &Start,
    ) -> Result<(), Failure> {
        if !start.enable_internet {
            return Err(Failure::new(
                400,
                "unsupported",
                "enableInternet: false is not supported on opngw (ADR-0136 §2)",
            ));
        }
        if let Some(bad) = start.env.keys().find(|k| !env_name(k)) {
            return Err(Failure::new(
                400,
                "invalid",
                format!("{bad} is not a variable name"),
            ));
        }
        let _one = self.starting.lock().await;
        let existing = self.lock().get(key).cloned();
        if let Some(instance) = existing {
            if matches!(self.docker.status(&instance.container).await, Ok((true, _))) {
                return Ok(());
            }
            let _ = self.docker.kill_remove(&instance.container).await;
            self.lock().remove(key);
        }
        let prefix = format!("{environment}/{class}/");
        let running = self
            .lock()
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .count();
        if running >= settings.max_instances.min(MAX_INSTANCES) {
            return Err(Failure::new(
                503,
                "no_instance",
                "there is no container instance that can be provided to this durable object",
            ));
        }
        let network = NETWORKS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(environment)
            .cloned()
            .ok_or_else(|| {
                Failure::new(503, "unavailable", "the environment's network is not here")
            })?;
        let failed = |e: String| Failure::new(502, "start_failed", e);
        if !self
            .docker
            .has_image(&settings.image)
            .await
            .map_err(failed)?
        {
            self.docker
                .pull(
                    &settings.image,
                    crate::run::registry_login(&self.auth, &settings.image).as_ref(),
                )
                .await
                .map_err(failed)?;
        }
        let name = name(key);
        let _ = self.docker.kill_remove(&name).await;
        let mut config = container_config(settings, start, key, &network);
        crate::internal_dns::configure(&self.docker, &network, &mut config).await;
        let id = self
            .docker
            .create_config(&name, &config)
            .await
            .map_err(failed)?;
        if let Err(error) = self.docker.start(&id).await {
            let _ = self.docker.kill_remove(&id).await;
            return Err(failed(error));
        }
        let inspected = self.docker.inspect(&id).await.map_err(failed)?;
        let address = inspected["NetworkSettings"]["Networks"][&network]["IPAddress"]
            .as_str()
            .filter(|a| !a.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| failed("the container has no address".into()))?;
        self.lock().insert(
            key.to_owned(),
            Instance {
                container: id,
                address,
            },
        );
        Ok(())
    }

    /// Waits up to [`MONITOR`] for the container to stop: `(running, exit code)`; one that is
    /// gone is stopped without a code.
    async fn monitor(&self, key: &str) -> (bool, Option<i64>) {
        let deadline = tokio::time::Instant::now() + MONITOR;
        loop {
            let instance = self.lock().get(key).cloned();
            let Some(instance) = instance else {
                return (false, None);
            };
            match self.docker.status(&instance.container).await {
                Ok((true, _)) => {}
                Ok((false, code)) => {
                    self.lock().remove(key);
                    let _ = self.docker.kill_remove(&instance.container).await;
                    return (false, code);
                }
                Err(_) => {
                    self.lock().remove(key);
                    return (false, None);
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return (true, None);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Removes the instances of environments that are no longer on this runner.
    async fn sweep(&self) {
        let here: Vec<String> = NETWORKS
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        let gone: Vec<(String, Instance)> = self
            .lock()
            .iter()
            .filter(|(k, _)| !here.iter().any(|e| k.starts_with(&format!("{e}/"))))
            .map(|(k, i)| (k.clone(), i.clone()))
            .collect();
        for (key, instance) in gone {
            self.lock().remove(&key);
            let _ = self.docker.kill_remove(&instance.container).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn instances_get_the_class_limits_capped() {
        let settings = Settings {
            image: "busybox:1.36".into(),
            memory_mib: 99_999,
            cpu_millis: 62,
            max_instances: 3,
        };
        let start = Start {
            env: BTreeMap::from([("A".into(), "1".into())]),
            entrypoint: Some(vec!["httpd".into(), "-f".into()]),
            enable_internet: true,
        };
        let config = container_config(&settings, &start, "app/production/C/abc", "opngw-n1");
        crate::engine::assert_parity(&config);
        crate::engine::assert_group(
            &config,
            Some("the tenant's container image decides its user (Wrangler's containers)"),
        );
        assert_eq!(config["HostConfig"]["Memory"], json!(MAX_MEMORY_MIB << 20));
        assert_eq!(config["HostConfig"]["NanoCpus"], json!(62_000_000));
        assert_eq!(config["HostConfig"]["NetworkMode"], "opngw-n1");
        assert_eq!(config["Env"], json!(["A=1"]));
        assert_eq!(config["Entrypoint"], json!(["httpd", "-f"]));
        assert_eq!(config["Labels"][KEY_LABEL], "app/production/C/abc");
        assert_eq!(name("a/b/C/1"), name("a/b/C/1"));
        assert_ne!(name("a/b/C/1"), name("a/b/C/2"));
        assert!(name("x").starts_with("opngw-ct-"));
        assert!(!env_name("A=B"));
        assert!(env_name("PORT"));
    }

    /// A real Docker (`OPNGW_TEST_DOCKER_SOCKET`, image `OPNGW_TEST_CONTAINER_IMAGE`, default
    /// nginx:1.27-alpine): an instance starts in its environment's network with its variables, answers on
    /// its port at its address, is refused beyond `max_instances`, reports its exit code and is
    /// removed by destroy.
    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn instances_run_in_the_environment_network() {
        let Some(socket) = std::env::var_os("OPNGW_TEST_DOCKER_SOCKET") else {
            eprintln!("skipped: set OPNGW_TEST_DOCKER_SOCKET");
            return;
        };
        let image = std::env::var("OPNGW_TEST_CONTAINER_IMAGE")
            .unwrap_or_else(|_| "nginx:1.27-alpine".to_owned());
        let docker = crate::engine::docker(std::path::Path::new(&socket));
        let network = format!("opngw-ct-test-{}", std::process::id());
        docker.ensure_isolated_network(&network).await.unwrap();
        let environment = format!("app-{}/production", std::process::id());
        NETWORKS
            .write()
            .unwrap()
            .insert(environment.clone(), network.clone());
        let dir = std::env::temp_dir().join(format!("opngw-containers-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        tokio::spawn(run(
            dir.clone(),
            crate::engine::docker(std::path::Path::new(&socket)),
            BTreeMap::new(),
        ));
        let sock = dir.join(SOCKET);
        for _ in 0..50 {
            if sock.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let call = |path: String, body: Value| {
            let (sock, environment, image) = (sock.clone(), environment.clone(), image.clone());
            async move {
                let stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
                let (mut sender, connection) =
                    hyper::client::conn::http1::handshake(TokioIo::new(stream))
                        .await
                        .unwrap();
                tokio::spawn(connection);
                let request = Request::post(path)
                    .header("host", "containers")
                    .header(ENVIRONMENT_HEADER, environment)
                    .header(
                        SETTINGS_HEADER,
                        json!({ "image": image, "memory_mib": 64, "cpu_millis": 250, "max_instances": 1 }).to_string(),
                    )
                    .body(http_body_util::Full::new(bytes::Bytes::from(body.to_string())))
                    .unwrap();
                let response = sender.send_request(request).await.unwrap();
                let status = response.status().as_u16();
                let bytes = response.into_body().collect().await.unwrap().to_bytes();
                (
                    status,
                    serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
                )
            }
        };
        let serve = json!({
            "env": { "GREETING": "hello" },
            "entrypoint": ["sh", "-c", "echo $GREETING > /usr/share/nginx/html/index.html && exec nginx -g 'daemon off;'"],
        });
        let (status, started) = call("/C/one/start".into(), serve.clone()).await;
        assert_eq!(status, 200, "{started}");
        // A second start of the same object is the same container.
        let (status, again) = call("/C/one/start".into(), serve.clone()).await;
        assert_eq!(status, 200, "{again}");
        // max_instances 1: another object gets none.
        let (status, refused) = call("/C/two/start".into(), serve.clone()).await;
        assert_eq!(status, 503, "{refused}");
        assert_eq!(refused["error"]["code"], "no_instance");
        let (_, address) = call("/C/one/address".into(), json!({})).await;
        let address = address["address"].as_str().unwrap().to_owned();
        let mut answer = String::new();
        for _ in 0..50 {
            if let Ok(mut stream) = tokio::net::TcpStream::connect((address.as_str(), 80)).await {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                stream
                    .write_all(b"GET / HTTP/1.0\r\nhost: c\r\n\r\n")
                    .await
                    .unwrap();
                stream.read_to_string(&mut answer).await.unwrap();
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(answer.ends_with("hello\n"), "{answer}");
        // An instance that exits reports its code.
        let exiting = json!({ "entrypoint": ["sh", "-c", "exit 3"] });
        assert_eq!(call("/C/one/destroy".into(), json!({})).await.0, 200);
        let (status, started) = call("/C/three/start".into(), exiting).await;
        assert_eq!(status, 200, "{started}");
        let (_, monitored) = call("/C/three/monitor".into(), json!({})).await;
        assert_eq!(monitored, json!({ "running": false, "exit_code": 3 }));
        let (_, gone) = call("/C/one/monitor".into(), json!({})).await;
        assert_eq!(gone, json!({ "running": false, "exit_code": null }));
        assert_eq!(docker.labeled(LABEL).await.unwrap().len(), 0);
        let _ = docker.remove_network(&network).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}
