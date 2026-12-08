//! Image builds for hosted applications (ADR-0058): the runner drives the `BuildKit` daemon of the
//! installation with `buildctl`. `BuildKit` clones the repository itself (Git context); a token for
//! private repositories is passed as a build secret, so it never lands in a file or an image.
//! The image is pushed to the internal registry and the digest reported back. A repository on
//! an installation's own Git server with its own CA is fetched by the runner instead
//! ([`crate::git_fetch`]) and handed to `BuildKit` as a local context.

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

/// Longest a single build may take.
const BUILD_TIMEOUT: Duration = Duration::from_mins(45);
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
    /// `git` binary, for contexts the runner fetches itself.
    pub git: PathBuf,
}

/// One build job as received from the control plane.
#[derive(Debug, Clone, PartialEq, Eq)]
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
    /// CA certificates (PEM) of the repository's own Git server; empty: `BuildKit` fetches the
    /// Git context itself.
    pub git_ca: String,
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

/// The `buildctl build` arguments (without the global connection flags); `local_context`: the
/// context the runner fetched itself instead of the Git context.
#[must_use]
pub fn arguments(
    job: &Job,
    dockerfile_dir: Option<&Path>,
    local_context: Option<&Path>,
    metadata: &Path,
) -> Vec<String> {
    let mut args = vec!["build".to_owned(), "--frontend=dockerfile.v0".to_owned()];
    match local_context {
        Some(dir) => args.push(format!("--local=context={}", dir.display())),
        None => args.push(format!("--opt=context={}", git_context(job))),
    }
    args.extend([
        "--progress=plain".to_owned(),
        format!("--output=type=image,name={},push=true", job.image),
        format!("--metadata-file={}", metadata.display()),
    ]);
    match (dockerfile_dir, local_context) {
        (Some(dir), _) => {
            args.push(format!("--local=dockerfile={}", dir.display()));
        }
        (None, Some(dir)) => {
            args.push(format!("--local=dockerfile={}", dir.display()));
            if !job.dockerfile.is_empty() {
                args.push(format!("--opt=filename={}", job.dockerfile));
            }
        }
        (None, None) if !job.dockerfile.is_empty() => {
            args.push(format!("--opt=filename={}", job.dockerfile));
        }
        (None, None) => {}
    }
    for (key, value) in &job.args {
        args.push(format!("--opt=build-arg:{key}={value}"));
    }
    if local_context.is_none()
        && job.git_token.is_some()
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
        let local_context = if job.git_ca.is_empty() {
            None
        } else {
            let fetch = crate::git_fetch::Fetch {
                git: &self.git,
                repository: &job.repository,
                commit: &job.reference,
                context: &job.context,
                token: job.git_token.as_deref(),
                ca_pem: &job.git_ca,
                timeout: crate::git_fetch::FETCH_TIMEOUT,
                max_bytes: crate::git_fetch::MAX_FETCH_BYTES,
            };
            match crate::git_fetch::fetch(&fetch, &dir.join("source")).await {
                Ok(context) => Some(context),
                Err(e) => return fail(format!("cannot fetch the repository: {e}")),
            }
        };
        let metadata = dir.join("metadata.json");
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
            .args(arguments(
                job,
                dockerfile_dir.as_deref(),
                local_context.as_deref(),
                &metadata,
            ))
            .env_clear()
            .env("DOCKER_CONFIG", &self.docker_config)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(token) = job.git_token.as_ref().filter(|_| local_context.is_none()) {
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
        let Ok((status, log)) = tokio::time::timeout(BUILD_TIMEOUT, async {
            let log = collect.await;
            (child.wait().await, log)
        })
        .await
        else {
            return fail("the build took longer than 45 minutes".into());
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
            git_ca: String::new(),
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
        let args = arguments(&job(), None, None, Path::new("/w/meta.json"));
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
        let args = arguments(
            &private,
            Some(Path::new("/w/df")),
            None,
            Path::new("/w/m.json"),
        );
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

    #[test]
    fn a_fetched_context_is_local_without_the_git_secret() {
        let private = Job {
            git_token: Some("ghs_secret".into()),
            dockerfile: "docker/Dockerfile".into(),
            ..job()
        };
        let args = arguments(
            &private,
            None,
            Some(Path::new("/w/source/repo/services/api")),
            Path::new("/w/m.json"),
        );
        assert!(args.contains(&"--local=context=/w/source/repo/services/api".to_owned()));
        assert!(args.contains(&"--local=dockerfile=/w/source/repo/services/api".to_owned()));
        assert!(args.contains(&"--opt=filename=docker/Dockerfile".to_owned()));
        assert!(!args.iter().any(|a| a.starts_with("--opt=context")));
        assert!(!args.iter().any(|a| a.contains("GIT_AUTH_TOKEN")));
        assert!(!args.iter().any(|a| a.contains("ghs_secret")));
    }
}
