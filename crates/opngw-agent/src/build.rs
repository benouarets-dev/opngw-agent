//! Image builds for hosted applications (ADR-0058): the runner drives the `BuildKit` daemon of the
//! installation with `buildctl`. `BuildKit` clones the repository itself (Git context); a token for
//! private repositories is passed as a build secret, so it never lands in a file or an image.
//! The image is pushed to the internal registry and the digest reported back.
//!
//! A build for a tenant's external registry (opngw ADR-0167) carries that registry's login: it is
//! written to a Docker `config.json` in a fresh directory below the secrets directory (tmpfs),
//! handed to `buildctl` as `DOCKER_CONFIG` only, and removed when the build ends, fails or times
//! out. Directories a killed agent left behind are removed at start ([`clean_secrets`]).

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

/// Longest a single build may take when the job sets no timeout.
const BUILD_TIMEOUT: Duration = Duration::from_mins(45);
/// Longest timeout a job may set.
const MAX_TIMEOUT: Duration = Duration::from_hours(2);
/// Kept from the end of the build output for the report.
const LOG_TAIL: usize = 64 * 1024;

/// How the runner reaches `BuildKit` and the registry.
#[derive(Debug, Clone)]
pub struct Builder {
    /// `buildctl` binary.
    pub buildctl: PathBuf,
    /// `BuildKit` address, e.g. `tcp://buildkit:1234`.
    pub address: String,
    /// Directory with `ca.crt`, `runner.crt` and `runner.key` for mTLS.
    pub certs: PathBuf,
    /// Directory with a Docker `config.json` that logs in to the push registry.
    pub docker_config: PathBuf,
    /// Directory on tmpfs for the registry logins of single builds (opngw ADR-0167).
    pub secrets_dir: PathBuf,
}

/// The login of a tenant's external registry for one build (opngw ADR-0167).
#[derive(Clone, PartialEq, Eq)]
pub struct RegistryLogin {
    pub host: String,
    pub username: String,
    pub password: String,
}

impl std::fmt::Debug for RegistryLogin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegistryLogin")
            .field("host", &self.host)
            .finish_non_exhaustive()
    }
}

/// One build job as received from the control plane.
#[derive(Clone, PartialEq, Eq)]
pub struct Job {
    /// Git repository (HTTPS URL).
    pub repository: String,
    /// Branch, tag or commit.
    pub reference: String,
    /// Build context inside the repository; empty for the root.
    pub context: String,
    /// Dockerfile path relative to the context; empty when `dockerfile_text` is used.
    pub dockerfile: String,
    /// A generated Dockerfile (presets) instead of one in the repository.
    pub dockerfile_text: String,
    /// Build arguments.
    pub args: Vec<(String, String)>,
    /// Image name to push, e.g. `registry:5000/t/app/web:build-1`.
    pub image: String,
    /// Token for private repositories (passed as the `GIT_AUTH_TOKEN` build secret).
    pub git_token: Option<String>,
    /// Login of the external registry `image` goes to; `None`: the node's own registry login.
    pub registry: Option<RegistryLogin>,
    /// Longest the build may take; `None`: 45 minutes.
    pub timeout: Option<Duration>,
}

/// Secrets stay out of debug output (and so out of every log line).
impl std::fmt::Debug for Job {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job")
            .field("repository", &self.repository)
            .field("reference", &self.reference)
            .field("image", &self.image)
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}

/// Removes the registry logins of builds a killed agent left in `dir` (opngw ADR-0167).
pub fn clean_secrets(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let _ = std::fs::remove_dir_all(&path);
        } else {
            let _ = std::fs::remove_file(&path);
        }
    }
}

/// A build's own `DOCKER_CONFIG` directory with the registry login; removed when dropped, also
/// when the build fails, times out or is cancelled.
struct Login(PathBuf);

impl Drop for Login {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Login {
    /// Writes `config.json` with the node's logins (`base`, the push registry) and the job's.
    fn write(dir: PathBuf, base: &Path, login: &RegistryLogin) -> Result<Self, String> {
        use base64::Engine;
        #[cfg(unix)]
        use std::os::unix::fs::DirBuilderExt;
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder
            .create(&dir)
            .map_err(|e| format!("cannot create the build's login directory: {e}"))?;
        let guard = Self(dir);
        let mut config: serde_json::Value = std::fs::read(base.join("config.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_else(|| serde_json::json!({ "auths": {} }));
        if !config["auths"].is_object() {
            config["auths"] = serde_json::json!({});
        }
        let pair = format!("{}:{}", login.username, login.password);
        config["auths"][&login.host] = serde_json::json!({
            "auth": base64::engine::general_purpose::STANDARD.encode(pair),
        });
        crate::write_secret(&guard.0.join("config.json"), config.to_string().as_bytes())
            .map_err(|e| format!("cannot write the build's registry login: {e}"))?;
        Ok(guard)
    }
}

/// Outcome of a build.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    /// `sha256:…` of the pushed image, if the build succeeded.
    pub digest: Option<String>,
    /// Last part of the build output.
    pub log: String,
    pub error: Option<String>,
}

/// Host of an HTTPS repository URL (for the host-specific Git token secret).
fn host(repository: &str) -> Option<&str> {
    repository
        .strip_prefix("https://")?
        .split('/')
        .next()
        .filter(|h| !h.is_empty())
}

/// The last [`LOG_TAIL`] bytes of the output, cut at a character boundary.
fn tail(mut log: String) -> String {
    if log.len() > LOG_TAIL {
        let cut = log.len() - LOG_TAIL;
        let cut = (cut..log.len())
            .find(|i| log.is_char_boundary(*i))
            .unwrap_or(cut);
        log.drain(..cut);
    }
    log
}

/// The outcome from the exit status and the metadata file.
fn outcome(
    status: std::io::Result<std::process::ExitStatus>,
    log: String,
    metadata: &Path,
) -> Outcome {
    let error = match status {
        Ok(status) if status.success() => {
            if let Some(digest) = std::fs::read(metadata).ok().as_deref().and_then(digest) {
                return Outcome {
                    digest: Some(digest),
                    log,
                    error: None,
                };
            }
            "BuildKit reported no image digest".to_owned()
        }
        Ok(status) => format!("the build failed ({status})"),
        Err(e) => format!("buildctl: {e}"),
    };
    Outcome {
        digest: None,
        log,
        error: Some(error),
    }
}

/// The Git context in `BuildKit`'s syntax: `<url>#<ref>:<subdir>`.
#[must_use]
pub fn git_context(job: &Job) -> String {
    let mut context = format!("{}#{}", job.repository, job.reference);
    let dir = job.context.trim_matches('/');
    if !dir.is_empty() && dir != "." {
        context.push(':');
        context.push_str(dir);
    }
    context
}

/// The `buildctl build` arguments (without the global connection flags).
#[must_use]
pub fn arguments(job: &Job, dockerfile_dir: Option<&Path>, metadata: &Path) -> Vec<String> {
    let mut args = vec![
        "build".to_owned(),
        "--frontend=dockerfile.v0".to_owned(),
        format!("--opt=context={}", git_context(job)),
        "--progress=plain".to_owned(),
        format!("--output=type=image,name={},push=true", job.image),
        format!("--metadata-file={}", metadata.display()),
    ];
    match dockerfile_dir {
        Some(dir) => {
            args.push(format!("--local=dockerfile={}", dir.display()));
        }
        None if !job.dockerfile.is_empty() => {
            args.push(format!("--opt=filename={}", job.dockerfile));
        }
        None => {}
    }
    for (key, value) in &job.args {
        args.push(format!("--opt=build-arg:{key}={value}"));
    }
    if job.git_token.is_some()
        && let Some(host) = host(&job.repository)
    {
        args.push(format!(
            "--secret=id=GIT_AUTH_TOKEN.{host},env=OPNGW_GIT_TOKEN"
        ));
    }
    args
}

/// `containerimage.digest` from `BuildKit`'s metadata file.
fn digest(metadata: &[u8]) -> Option<String> {
    let value: serde_json::Value = serde_json::from_slice(metadata).ok()?;
    value["containerimage.digest"]
        .as_str()
        .filter(|d| d.starts_with("sha256:"))
        .map(str::to_owned)
}

impl Builder {
    /// Runs one build in a fresh working directory below `work`; its output also goes to
    /// `output` line by line while it runs (opngw ADR-0102).
    pub async fn build(
        &self,
        job: &Job,
        work: &Path,
        output: Option<crate::build_output::Sink>,
    ) -> Outcome {
        let dir = work.join(format!("build-{}", std::process::id()));
        let result = self.run(job, &dir, output).await;
        let _ = std::fs::remove_dir_all(&dir);
        result
    }

    async fn run(
        &self,
        job: &Job,
        dir: &Path,
        output: Option<crate::build_output::Sink>,
    ) -> Outcome {
        let fail = |error: String| Outcome {
            digest: None,
            log: String::new(),
            error: Some(error),
        };
        if let Err(e) = std::fs::create_dir_all(dir) {
            return fail(format!("{}: {e}", dir.display()));
        }
        let dockerfile_dir = if job.dockerfile_text.is_empty() {
            None
        } else {
            let path = dir.join("dockerfile");
            if let Err(e) = std::fs::create_dir_all(&path)
                .and_then(|()| std::fs::write(path.join("Dockerfile"), &job.dockerfile_text))
            {
                return fail(format!("cannot write the Dockerfile: {e}"));
            }
            Some(path)
        };
        let metadata = dir.join("metadata.json");
        // The external registry's login lives only as long as this build (opngw ADR-0167).
        let login = match &job.registry {
            Some(registry) => {
                let name = dir
                    .file_name()
                    .map_or_else(|| "build".into(), |n| n.to_string_lossy().into_owned());
                match Login::write(self.secrets_dir.join(name), &self.docker_config, registry) {
                    Ok(login) => Some(login),
                    Err(error) => return fail(error),
                }
            }
            None => None,
        };
        let docker_config = login.as_ref().map_or(&self.docker_config, |l| &l.0);
        let mut command = tokio::process::Command::new(&self.buildctl);
        command
            .arg(format!("--addr={}", self.address))
            .arg(format!(
                "--tlscacert={}",
                self.certs.join("ca.crt").display()
            ))
            .arg(format!(
                "--tlscert={}",
                self.certs.join("runner.crt").display()
            ))
            .arg(format!(
                "--tlskey={}",
                self.certs.join("runner.key").display()
            ))
            .arg("--tlsservername=buildkit")
            .args(arguments(job, dockerfile_dir.as_deref(), &metadata))
            .env_clear()
            .env("DOCKER_CONFIG", docker_config)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(token) = &job.git_token {
            command.env("OPNGW_GIT_TOKEN", token);
        }
        let mut child = match command.spawn() {
            Ok(child) => child,
            Err(e) => return fail(format!("cannot start buildctl: {e}")),
        };
        // BuildKit writes its progress to stderr; keep only the tail, pass every line on.
        let stderr = child.stderr.take();
        let mut stdout = child.stdout.take();
        let collect = async move {
            let mut log = String::new();
            if let Some(stderr) = stderr {
                let mut lines = BufReader::new(stderr).lines();
                while let Ok(Some(line)) = lines.next_line().await {
                    if let Some(output) = &output {
                        output.line(format!("{line}\n"));
                    }
                    log.push_str(&line);
                    log.push('\n');
                    if log.len() > 2 * LOG_TAIL {
                        // At a character boundary: draining inside one panics.
                        log = tail(log);
                    }
                }
            }
            if let Some(stdout) = stdout.as_mut() {
                let mut rest = String::new();
                let _ = stdout.read_to_string(&mut rest).await;
                if let Some(output) = &output
                    && !rest.is_empty()
                {
                    output.line(rest.clone());
                }
                log.push_str(&rest);
            }
            log
        };
        let timeout = job.timeout.unwrap_or(BUILD_TIMEOUT).min(MAX_TIMEOUT);
        let result = tokio::time::timeout(timeout, async {
            let log = collect.await;
            (child.wait().await, log)
        })
        .await;
        if result.is_err() {
            // A timed-out build stops before its login goes away.
            let _ = child.kill().await;
        }
        drop(login);
        let Ok((status, log)) = result else {
            return fail(format!(
                "the build timed out after {} minutes",
                timeout.as_secs().div_ceil(60)
            ));
        };
        outcome(status, tail(log), &metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job() -> Job {
        Job {
            repository: "https://github.com/acme/shop.git".into(),
            reference: "main".into(),
            context: "services/api".into(),
            dockerfile: "Dockerfile".into(),
            dockerfile_text: String::new(),
            args: vec![("VERSION".into(), "1.2".into())],
            image: "registry:5000/t/shop/api:b1".into(),
            git_token: None,
            registry: None,
            timeout: None,
        }
    }

    #[test]
    fn builds_from_git_contexts() {
        assert_eq!(
            git_context(&job()),
            "https://github.com/acme/shop.git#main:services/api"
        );
        let root = Job {
            context: ".".into(),
            ..job()
        };
        assert_eq!(git_context(&root), "https://github.com/acme/shop.git#main");
        let args = arguments(&job(), None, Path::new("/w/meta.json"));
        assert!(args.contains(&"--opt=filename=Dockerfile".to_owned()));
        assert!(args.contains(&"--opt=build-arg:VERSION=1.2".to_owned()));
        assert!(args.contains(
            &"--output=type=image,name=registry:5000/t/shop/api:b1,push=true".to_owned()
        ));
        assert!(!args.iter().any(|a| a.starts_with("--secret")));
    }

    #[test]
    fn private_repositories_get_the_token_as_a_secret_only() {
        let private = Job {
            git_token: Some("ghs_secret".into()),
            dockerfile_text: "FROM scratch\n".into(),
            ..job()
        };
        let args = arguments(&private, Some(Path::new("/w/df")), Path::new("/w/m.json"));
        assert!(
            args.contains(&"--secret=id=GIT_AUTH_TOKEN.github.com,env=OPNGW_GIT_TOKEN".to_owned())
        );
        assert!(args.contains(&"--local=dockerfile=/w/df".to_owned()));
        assert!(!args.iter().any(|a| a.contains("ghs_secret")), "{args:?}");
        assert!(!args.iter().any(|a| a.starts_with("--opt=filename")));
    }

    #[test]
    fn reads_the_digest_from_metadata() {
        let meta = br#"{"containerimage.digest":"sha256:abc","image.name":"x"}"#;
        assert_eq!(digest(meta).as_deref(), Some("sha256:abc"));
        assert_eq!(digest(b"{}"), None);
    }

    /// A fresh directory for one test.
    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "opngw-build-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// A `buildctl` stand-in: a shell script with this body.
    #[cfg(unix)]
    fn fake_buildctl(dir: &Path, body: &str) -> Builder {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("buildctl");
        std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        let docker_config = dir.join("docker");
        std::fs::create_dir_all(&docker_config).unwrap();
        std::fs::write(
            docker_config.join("config.json"),
            r#"{"auths":{"registry:5000":{"auth":"bm9kZTpub2Rl"}}}"#,
        )
        .unwrap();
        Builder {
            buildctl: path,
            address: "tcp://buildkit:1234".into(),
            certs: dir.join("certs"),
            docker_config,
            secrets_dir: dir.join("secrets"),
        }
    }

    const PASSWORD: &str = "ghp_external_push_secret";

    fn external() -> Job {
        Job {
            image: "ghcr.io/acme/shop-api:b1".into(),
            registry: Some(RegistryLogin {
                host: "ghcr.io".into(),
                username: "acme-bot".into(),
                password: PASSWORD.into(),
            }),
            ..job()
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn registry_logins_stay_out_of_arguments_logs_and_disk() {
        use base64::Engine;
        let dir = scratch("login");
        // Prints its arguments and environment into the build log, keeps a copy of the login it
        // was given, and fails.
        let builder = fake_buildctl(
            &dir,
            &format!(
                "echo \"args: $*\" >&2\nenv >&2\ncp \"$DOCKER_CONFIG/config.json\" {}\nexit 1",
                dir.join("seen.json").display()
            ),
        );
        let outcome = builder.build(&external(), &dir.join("work"), None).await;
        assert!(outcome.error.is_some());
        let encoded =
            base64::engine::general_purpose::STANDARD.encode(format!("acme-bot:{PASSWORD}"));
        let log = &outcome.log;
        assert!(log.contains("args: --addr=tcp://buildkit:1234"), "{log}");
        assert!(log.contains("DOCKER_CONFIG="), "{log}");
        assert!(!log.contains(PASSWORD) && !log.contains(&encoded), "{log}");
        assert!(!format!("{outcome:?}{:?}", external()).contains(PASSWORD));
        // buildctl had both logins, the node's and the external one, in its own directory.
        let seen: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("seen.json")).unwrap()).unwrap();
        assert_eq!(seen["auths"]["ghcr.io"]["auth"], encoded.as_str());
        assert_eq!(seen["auths"]["registry:5000"]["auth"], "bm9kZTpub2Rl");
        // Nothing is left on disk after the build, and the node's own login is untouched.
        assert_eq!(std::fs::read_dir(&builder.secrets_dir).unwrap().count(), 0);
        let node = std::fs::read_to_string(builder.docker_config.join("config.json")).unwrap();
        assert!(!node.contains("ghcr.io"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn timeouts_stop_the_build_and_remove_the_login() {
        let dir = scratch("timeout");
        let builder = fake_buildctl(&dir, "sleep 30");
        let job = Job {
            timeout: Some(Duration::from_secs(1)),
            ..external()
        };
        let started = std::time::Instant::now();
        let outcome = builder.build(&job, &dir.join("work"), None).await;
        assert!(started.elapsed() < Duration::from_secs(20));
        let error = outcome.error.unwrap();
        assert!(error.contains("timed out"), "{error}");
        assert_eq!(std::fs::read_dir(&builder.secrets_dir).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn logins_left_by_a_killed_agent_are_removed() {
        let dir = scratch("clean");
        std::fs::create_dir_all(dir.join("build-1")).unwrap();
        std::fs::write(dir.join("build-1/config.json"), PASSWORD).unwrap();
        std::fs::write(dir.join("stray"), PASSWORD).unwrap();
        clean_secrets(&dir);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        clean_secrets(&dir.join("missing"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
