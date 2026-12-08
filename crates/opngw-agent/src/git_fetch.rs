//! Fetching a build's Git context on the runner (opngw ADR-0054 addendum 2026-12-08): for a
//! repository on an installation's own Git server, whose certificate comes from its own CA
//! (`[hosting] repository_ca_file`). `BuildKit` has no per-build CA for Git contexts, and trusting
//! the CA in the daemon would trust it for every build; so the runner fetches the commit itself,
//! trusting the CA for this fetch only, and hands `BuildKit` the files without `.git`.
//!
//! The token and the CA reach `git` through its environment only (`GIT_CONFIG_*`), never through
//! arguments, the URL or a config file in the context. Size and time are limited, and the caller
//! removes the working directory afterwards whatever happened.

use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use base64::Engine;

/// Longest a fetch may take.
pub const FETCH_TIMEOUT: Duration = Duration::from_mins(10);
/// Most a fetched repository may take on disk.
pub const MAX_FETCH_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// How often the size is checked while `git` runs.
const SIZE_CHECK: Duration = Duration::from_millis(500);
/// The system's CA bundle, kept next to the extra CAs (a public host stays reachable).
const SYSTEM_CAS: &str = "/etc/ssl/certs/ca-certificates.crt";

/// What to fetch.
#[derive(Debug, Clone)]
pub struct Fetch<'a> {
    /// `git` binary.
    pub git: &'a Path,
    /// HTTPS URL of the repository.
    pub repository: &'a str,
    /// The full commit id the deployment is pinned to.
    pub commit: &'a str,
    /// Context directory inside the repository; empty or `.` for the root.
    pub context: &'a str,
    /// Sent as HTTP basic authentication (`x-access-token`).
    pub token: Option<&'a str>,
    /// Extra CA certificates (PEM) to trust for this fetch.
    pub ca_pem: &'a str,
    pub timeout: Duration,
    pub max_bytes: u64,
}

/// Whether `text` is a full commit id (SHA-1 or SHA-256).
fn is_commit(text: &str) -> bool {
    matches!(text.len(), 40 | 64) && text.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The context below the checkout, refusing paths that leave it.
fn context_dir(root: &Path, context: &str) -> Result<PathBuf, String> {
    let relative = Path::new(context.trim_matches('/'));
    if relative
        .components()
        .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(format!("the build context {context} leaves the repository"));
    }
    Ok(root.join(relative))
}

/// Bytes below `path` (files only; links are not followed).
fn size(path: &Path) -> u64 {
    let mut total = 0;
    let mut pending = vec![path.to_path_buf()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                pending.push(entry.path());
            } else {
                total += meta.len();
            }
        }
    }
    total
}

/// Fetches `fetch.commit` into `work/repo` and returns the context directory, without `.git`.
///
/// # Errors
///
/// The commit cannot be fetched (with `git`'s message, which never holds the token), the limits
/// were exceeded, or the context leaves the repository.
pub async fn fetch(fetch: &Fetch<'_>, work: &Path) -> Result<PathBuf, String> {
    if !is_commit(fetch.commit) {
        return Err(format!("{} is not a commit id", fetch.commit));
    }
    let repo = work.join("repo");
    let context = context_dir(&repo, fetch.context)?;
    let home = work.join("home");
    std::fs::create_dir_all(&home).map_err(|e| format!("{}: {e}", home.display()))?;
    let mut cas = fetch.ca_pem.trim_end().to_owned();
    cas.push('\n');
    if let Ok(system) = std::fs::read_to_string(SYSTEM_CAS) {
        cas.push_str(&system);
    }
    let ca_file = work.join("ca.pem");
    std::fs::write(&ca_file, cas).map_err(|e| format!("cannot write the CA file: {e}"))?;
    let git = Git {
        fetch,
        repo: &repo,
        home: &home,
        ca_file: &ca_file,
        deadline: tokio::time::Instant::now() + fetch.timeout,
    };
    git.run(&["init", "-q"], false).await?;
    // The commit itself; servers that refuse unadvertised commits (without
    // uploadpack.allowReachableSHA1InWant) get the branches instead, then all of their history.
    if git
        .run(
            &[
                "fetch",
                "-q",
                "--no-tags",
                "--depth=1",
                "origin",
                fetch.commit,
            ],
            true,
        )
        .await
        .is_err()
        || !git.has_commit().await
    {
        git.run(
            &[
                "fetch",
                "-q",
                "--no-tags",
                "--depth=1",
                "origin",
                "+refs/heads/*:refs/remotes/origin/*",
            ],
            true,
        )
        .await?;
        if !git.has_commit().await {
            git.run(&["fetch", "-q", "--no-tags", "--unshallow", "origin"], true)
                .await?;
        }
        if !git.has_commit().await {
            return Err(format!(
                "the commit {} is not on any branch of the repository",
                fetch.commit
            ));
        }
    }
    git.run(&["checkout", "-q", "--detach", fetch.commit], false)
        .await?;
    std::fs::remove_dir_all(repo.join(".git")).map_err(|e| format!("cannot remove .git: {e}"))?;
    if !context.is_dir() {
        return Err(format!(
            "the build context {} is not a directory",
            fetch.context
        ));
    }
    Ok(context)
}

struct Git<'a> {
    fetch: &'a Fetch<'a>,
    repo: &'a Path,
    home: &'a Path,
    ca_file: &'a Path,
    deadline: tokio::time::Instant,
}

impl Git<'_> {
    async fn has_commit(&self) -> bool {
        let object = format!("{}^{{commit}}", self.fetch.commit);
        self.run(&["cat-file", "-e", &object], false).await.is_ok()
    }

    /// Runs `git` in the repository with a clean environment; `remote`: it talks to the server
    /// (the CA, the token and the remote URL are set for this call only).
    async fn run(&self, args: &[&str], remote: bool) -> Result<(), String> {
        std::fs::create_dir_all(self.repo).map_err(|e| format!("{}: {e}", self.repo.display()))?;
        let mut command = tokio::process::Command::new(self.fetch.git);
        command
            .arg("-C")
            .arg(self.repo)
            .args(args)
            .env_clear()
            .env("HOME", self.home)
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .env("LC_ALL", "C")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        let mut config = vec![
            ("advice.detachedHead", "false".to_owned()),
            ("protocol.allow", "never".to_owned()),
            ("protocol.https.allow", "always".to_owned()),
        ];
        if remote {
            config.push(("remote.origin.url", self.fetch.repository.to_owned()));
            config.push(("http.sslCAInfo", self.ca_file.display().to_string()));
            if let Some(token) = self.fetch.token {
                let basic = base64::engine::general_purpose::STANDARD
                    .encode(format!("x-access-token:{token}"));
                config.push(("http.extraHeader", format!("Authorization: Basic {basic}")));
            }
        }
        command.env("GIT_CONFIG_COUNT", config.len().to_string());
        for (i, (key, value)) in config.iter().enumerate() {
            command.env(format!("GIT_CONFIG_KEY_{i}"), key);
            command.env(format!("GIT_CONFIG_VALUE_{i}"), value);
        }
        let mut child = command
            .spawn()
            .map_err(|e| format!("cannot start git: {e}"))?;
        let stderr = child.stderr.take();
        let errors = tokio::spawn(async move {
            let mut text = String::new();
            if let Some(mut stderr) = stderr {
                use tokio::io::AsyncReadExt as _;
                let _ = (&mut stderr)
                    .take(16 * 1024)
                    .read_to_string(&mut text)
                    .await;
            }
            text
        });
        let mut tick = tokio::time::interval(SIZE_CHECK);
        let status = loop {
            tokio::select! {
                status = child.wait() => break status.map_err(|e| format!("git: {e}"))?,
                () = tokio::time::sleep_until(self.deadline) => {
                    let _ = child.kill().await;
                    return Err(format!(
                        "fetching the repository took longer than {} minutes",
                        self.fetch.timeout.as_secs().div_ceil(60)
                    ));
                }
                _ = tick.tick() => {
                    if size(self.repo) > self.fetch.max_bytes {
                        let _ = child.kill().await;
                        return Err(format!(
                            "the repository is larger than {} MiB",
                            self.fetch.max_bytes / (1024 * 1024)
                        ));
                    }
                }
            }
        };
        let errors = errors.await.unwrap_or_default();
        if status.success() {
            Ok(())
        } else {
            let message = errors.trim();
            Err(if message.is_empty() {
                format!("git {} failed ({status})", args[0])
            } else {
                format!("git {}: {message}", args[0])
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contexts_stay_inside_the_repository() {
        let root = Path::new("/w/repo");
        assert_eq!(context_dir(root, "").unwrap(), root);
        assert_eq!(context_dir(root, ".").unwrap(), root.join("."));
        assert_eq!(
            context_dir(root, "/services/api/").unwrap(),
            root.join("services/api")
        );
        assert!(context_dir(root, "../etc").is_err());
        assert!(context_dir(root, "a/../../b").is_err());
    }

    #[test]
    fn only_full_commit_ids_are_fetched() {
        assert!(is_commit(&"a".repeat(40)));
        assert!(is_commit(&"0".repeat(64)));
        assert!(!is_commit("main"));
        assert!(!is_commit(&"g".repeat(40)));
    }

    /// A Git server over HTTPS with a certificate of its own CA: `git http-backend` speaking
    /// protocol v0 only, without uploadpack.allowReachableSHA1InWant, so it refuses commits it
    /// does not advertise. Records the `authorization` headers it got.
    struct Server {
        url: String,
        ca: String,
        auth: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    }

    fn git(dir: &Path, args: &[&str]) -> String {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(dir)
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    }

    async fn server(root: PathBuf) -> Server {
        use axum::body::Body;
        use axum::http::{Request, Response};
        use std::sync::Arc;

        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "own git CA");
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);
        let key = rcgen::KeyPair::generate().unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der().clone()],
            rustls_pki_types::PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let auth = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&auth);
        let app = axum::Router::new().fallback(move |request: Request<Body>| {
            let (root, seen) = (root.clone(), Arc::clone(&seen));
            async move {
                if let Some(value) = request.headers().get("authorization") {
                    seen.lock()
                        .unwrap()
                        .push(value.to_str().unwrap_or_default().to_owned());
                }
                let method = request.method().to_string();
                let path = request.uri().path().to_owned();
                let query = request.uri().query().unwrap_or_default().to_owned();
                let content_type = request
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                let body = axum::body::to_bytes(request.into_body(), usize::MAX)
                    .await
                    .unwrap();
                let mut child = tokio::process::Command::new("git")
                    .arg("http-backend")
                    .env_clear()
                    .env("PATH", "/usr/local/bin:/usr/bin:/bin")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("GIT_CONFIG_GLOBAL", "/dev/null")
                    .env("GIT_PROJECT_ROOT", &root)
                    .env("GIT_HTTP_EXPORT_ALL", "1")
                    .env("REQUEST_METHOD", method)
                    .env("PATH_INFO", path)
                    .env("QUERY_STRING", query)
                    .env("CONTENT_TYPE", content_type)
                    .env("CONTENT_LENGTH", body.len().to_string())
                    .stdin(Stdio::piped())
                    .stdout(Stdio::piped())
                    .spawn()
                    .unwrap();
                {
                    use tokio::io::AsyncWriteExt as _;
                    let mut stdin = child.stdin.take().unwrap();
                    stdin.write_all(&body).await.unwrap();
                }
                let out = child.wait_with_output().await.unwrap();
                let split = out
                    .stdout
                    .windows(4)
                    .position(|w| w == b"\r\n\r\n")
                    .map(|i| (i, 4))
                    .or_else(|| {
                        out.stdout
                            .windows(2)
                            .position(|w| w == b"\n\n")
                            .map(|i| (i, 2))
                    })
                    .unwrap();
                let head = String::from_utf8_lossy(&out.stdout[..split.0]).to_string();
                let mut response = Response::builder().status(200);
                for line in head.lines() {
                    let Some((name, value)) = line.split_once(':') else {
                        continue;
                    };
                    if name.eq_ignore_ascii_case("status") {
                        let code: u16 = value.trim()[..3].parse().unwrap();
                        response = response.status(code);
                    } else {
                        response = response.header(name.trim(), value.trim());
                    }
                }
                response
                    .body(Body::from(out.stdout[split.0 + split.1..].to_vec()))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let (acceptor, app) = (acceptor.clone(), app.clone());
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(tls),
                        hyper_util::service::TowerToHyperService::new(app),
                    )
                    .await;
                });
            }
        });
        Server {
            url: format!("https://localhost:{port}/shop.git"),
            ca: ca.pem(),
            auth,
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)] // one scenario
    async fn contexts_come_from_an_own_git_server_without_git_metadata() {
        let base = std::env::temp_dir().join(format!("opngw-git-fetch-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        // The repository: v1 of the api, then v2 on top (the branch's tip).
        let source = base.join("source");
        std::fs::create_dir_all(source.join("services/api")).unwrap();
        git(&source, &["init", "-q", "-b", "main"]);
        std::fs::write(source.join("services/api/Dockerfile"), "FROM scratch\n").unwrap();
        std::fs::write(source.join("services/api/version"), "v1\n").unwrap();
        git(&source, &["add", "-A"]);
        git(&source, &["commit", "-q", "-m", "v1"]);
        let first = git(&source, &["rev-parse", "HEAD"]);
        std::fs::write(source.join("services/api/version"), "v2\n").unwrap();
        git(&source, &["commit", "-q", "-am", "v2"]);
        let tip = git(&source, &["rev-parse", "HEAD"]);
        let root = base.join("served");
        std::fs::create_dir_all(&root).unwrap();
        let out = std::process::Command::new("git")
            .args(["clone", "-q", "--bare"])
            .arg(&source)
            .arg(root.join("shop.git"))
            .output()
            .unwrap();
        assert!(out.status.success());
        let server = server(root).await;
        let fetch = |commit, ca| Fetch {
            git: Path::new("git"),
            repository: &server.url,
            commit,
            context: "services/api",
            token: Some("s3cret"),
            ca_pem: ca,
            timeout: Duration::from_secs(60),
            max_bytes: MAX_FETCH_BYTES,
        };
        let ca = server.ca.as_str();
        let (tip, first) = (tip.as_str(), first.as_str());

        // Without the CA the server is not trusted.
        let error = fetch_into(&fetch(tip, ""), &base.join("w0"))
            .await
            .unwrap_err();
        assert!(error.to_lowercase().contains("certificate"), "{error}");

        // The branch's tip: the commit is advertised.
        let context = fetch_into(&fetch(tip, ca), &base.join("w1")).await.unwrap();
        assert_eq!(
            std::fs::read_to_string(context.join("version")).unwrap(),
            "v2\n"
        );
        assert!(!base.join("w1/repo/.git").exists());

        // An earlier commit (a rollback): refused by SHA, found through the branches' history.
        let context = fetch_into(&fetch(first, ca), &base.join("w2"))
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(context.join("version")).unwrap(),
            "v1\n"
        );
        assert!(!base.join("w2/repo/.git").exists());

        // A commit the server does not have.
        let missing = fetch("0123456789abcdef0123456789abcdef01234567", ca);
        let error = fetch_into(&missing, &base.join("w3")).await.unwrap_err();
        assert!(error.contains("not on any branch"), "{error}");

        // The token went as basic authentication; it is in no file of the context.
        let expected = format!(
            "Basic {}",
            base64::engine::general_purpose::STANDARD.encode("x-access-token:s3cret")
        );
        assert!(server.auth.lock().unwrap().iter().all(|a| *a == expected));
        assert!(!server.auth.lock().unwrap().is_empty());

        // Too large: stopped.
        let small = Fetch {
            max_bytes: 1,
            ..fetch(first, ca)
        };
        let error = fetch_into(&small, &base.join("w4")).await.unwrap_err();
        assert!(error.contains("larger than"), "{error}");
        std::fs::remove_dir_all(&base).unwrap();
    }

    async fn fetch_into(f: &Fetch<'_>, work: &Path) -> Result<PathBuf, String> {
        fetch(f, work).await
    }
}
