//! Container jobs (opngw ADR-0131 §5): one-off containers the control plane asks a runner to run,
//! such as the Stream transcoder. The control plane streams jobs (an image, its environment,
//! limits and a timeout); the runner runs each in a container of its own on Docker's default
//! bridge network (it must reach the control plane's public API), removes it afterwards and
//! reports the exit code, an error and the last 4 KiB of its output.
//!
//! The containers carry `com.opngw.container-job=<id>` and `com.opngw.container-jobs=true` but
//! not `com.opngw.managed`, so reconciliation never touches them; the ones a previous run left
//! behind are removed at start. At most [`PARALLEL`] jobs run at once; the control plane limits
//! them across runners.
//!
//! The runner's opngw-proto predates these calls, so their messages are declared here
//! (`opngw.runner.v1`, field numbers as in runner.proto) and called by path. A control plane
//! without them answers `Unimplemented` and is asked again later.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{RwLock, Semaphore};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::docker::Docker;
use crate::run::authorized;

const JOBS: &str = "/opngw.runner.v1.Runner/ContainerJobs";
const RESULT: &str = "/opngw.runner.v1.Runner/ContainerJobResult";

/// The job's id on its container.
const JOB_LABEL: &str = "com.opngw.container-job";
/// Marks every job container, to find the ones a previous run left behind.
const JOBS_LABEL: &str = "com.opngw.container-jobs";
/// Jobs that run at once on this runner.
const PARALLEL: usize = 2;
/// Limits when the job gives none.
const DEFAULT_MEMORY: u64 = 2 << 30;
const DEFAULT_CPUS_MILLI: u32 = 2000;
/// Timeout when the job gives none, and the longest one taken.
const DEFAULT_TIMEOUT: Duration = Duration::from_hours(1);
const MAX_TIMEOUT: Duration = Duration::from_hours(6);
/// Output kept for the report.
const LOG_TAIL: usize = 4 << 10;
/// How often a running job is looked at.
const POLL: Duration = Duration::from_secs(1);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Asked again this often while the control plane does not offer jobs (an older version).
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(10);
/// Attempts to deliver a report.
const REPORT_ATTEMPTS: u32 = 5;

/// `opngw.runner.v1.ContainerJobsRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ContainerJobsRequest {}

/// `opngw.runner.v1.ContainerJob`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ContainerJob {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub image: String,
    #[prost(map = "string, string", tag = "3")]
    pub env: HashMap<String, String>,
    #[prost(uint32, tag = "4")]
    pub timeout_seconds: u32,
    #[prost(uint64, tag = "5")]
    pub memory_bytes: u64,
    #[prost(uint32, tag = "6")]
    pub cpus_milli: u32,
}

/// `opngw.runner.v1.ContainerJobReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ContainerJobReport {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(int32, tag = "2")]
    pub exit_code: i32,
    #[prost(string, tag = "3")]
    pub error: String,
    #[prost(string, tag = "4")]
    pub log_tail: String,
}

/// `opngw.runner.v1.ContainerJobReportResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct ContainerJobReportResponse {}

/// Takes jobs from the control plane for as long as the runner runs.
pub async fn run(channel: Channel, token: Arc<RwLock<String>>, docker: Docker) {
    // Containers of jobs a previous run started: nobody waits for them any more.
    if let Ok(left) = docker.labeled(JOBS_LABEL).await {
        for container in left {
            tracing::info!(
                container = container.id,
                "removing a left-over container job"
            );
            let _ = docker.kill_remove(&container.id).await;
        }
    }
    let docker = Arc::new(docker);
    let slots = Arc::new(Semaphore::new(PARALLEL));
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(ContainerJobsRequest {}, &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let opened = match client.ready().await {
            Ok(()) => {
                client
                    .server_streaming(
                        request,
                        PathAndQuery::from_static(JOBS),
                        tonic_prost::ProstCodec::<ContainerJobsRequest, ContainerJob>::default(),
                    )
                    .await
            }
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match opened {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                loop {
                    // A job is taken only when a slot is free.
                    let Ok(slot) = Arc::clone(&slots).acquire_owned().await else {
                        return;
                    };
                    let Ok(Some(job)) = stream.message().await else {
                        break;
                    };
                    let (channel, token, docker) =
                        (channel.clone(), Arc::clone(&token), Arc::clone(&docker));
                    tokio::spawn(async move {
                        let report = one(&docker, job).await;
                        drop(slot);
                        deliver(&channel, &token, report).await;
                    });
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane offers no container jobs");
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take container jobs"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Sends a job's report, retrying for a while.
async fn deliver(channel: &Channel, token: &RwLock<String>, report: ContainerJobReport) {
    let mut wait = Duration::from_secs(1);
    for attempt in 1..=REPORT_ATTEMPTS {
        let Ok(request) = authorized(report.clone(), &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let sent = match client.ready().await {
            Ok(()) => client
                .unary(
                    request,
                    PathAndQuery::from_static(RESULT),
                    tonic_prost::ProstCodec::<ContainerJobReport, ContainerJobReportResponse>::default(),
                )
                .await
                .map(|_| ()),
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match sent {
            Ok(()) => return,
            Err(status) if attempt == REPORT_ATTEMPTS => {
                tracing::warn!(
                    job = report.id,
                    error = status.message(),
                    "cannot report a container job"
                );
            }
            Err(_) => {
                tokio::time::sleep(wait).await;
                wait *= 2;
            }
        }
    }
}

/// Whether a job id is usable in a container name and a label.
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn timeout(job: &ContainerJob) -> Duration {
    match job.timeout_seconds {
        0 => DEFAULT_TIMEOUT,
        s => Duration::from_secs(u64::from(s)).min(MAX_TIMEOUT),
    }
}

/// The container's configuration (`POST /containers/create`).
fn config(job: &ContainerJob) -> Value {
    let mut env: Vec<String> = job.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    env.sort();
    let memory = if job.memory_bytes == 0 {
        DEFAULT_MEMORY
    } else {
        job.memory_bytes
    };
    let cpus = if job.cpus_milli == 0 {
        DEFAULT_CPUS_MILLI
    } else {
        job.cpus_milli
    };
    json!({
        "Image": job.image,
        "Env": env,
        "Labels": { JOB_LABEL: job.id, JOBS_LABEL: "true" },
        "HostConfig": {
            "NetworkMode": "bridge",
            "Memory": memory,
            "MemorySwap": memory,
            "NanoCpus": u64::from(cpus) * 1_000_000,
            "SecurityOpt": ["no-new-privileges"],
            "AutoRemove": false,
        },
    })
}

/// The last `max` bytes of the output, cut at a character boundary.
fn tail(lines: &[String], max: usize) -> String {
    let text = lines.join("\n");
    if text.len() <= max {
        return text;
    }
    let mut start = text.len() - max;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_owned()
}

/// Runs one job and gives its report.
async fn one(docker: &Docker, job: ContainerJob) -> ContainerJobReport {
    let mut report = ContainerJobReport {
        id: job.id.clone(),
        exit_code: -1,
        ..Default::default()
    };
    if !valid_id(&job.id) {
        report.error = "invalid job id".into();
        return report;
    }
    if job.image.is_empty() {
        report.error = "the job names no image".into();
        return report;
    }
    tracing::info!(job = job.id, image = job.image, "running a container job");
    match docker.has_image(&job.image).await {
        Ok(true) => {}
        Ok(false) => {
            if let Err(error) = docker.pull(&job.image, None).await {
                report.error = error;
                return report;
            }
        }
        Err(error) => {
            report.error = error;
            return report;
        }
    }
    let name = format!("opngw-job-{}", job.id);
    // A container of the same job from an earlier attempt.
    let _ = docker.kill_remove(&name).await;
    let mut config = config(&job);
    // The shared view of the internal resolver (opngw ADR-0118 addendum 2026-12-06).
    crate::internal_dns::configure_shared(&mut config);
    let container = match docker.create(&name, &config).await {
        Ok(id) => id,
        Err(error) => {
            report.error = error;
            return report;
        }
    };
    if let Err(error) = docker.start(&container).await {
        report.error = error;
        let _ = docker.kill_remove(&container).await;
        return report;
    }
    let limit = timeout(&job);
    let waited = tokio::time::timeout(limit, async {
        loop {
            match docker.status(&container).await {
                Ok((false, code)) => return Ok(code),
                Ok((true, _)) => {}
                Err(error) => return Err(error),
            }
            tokio::time::sleep(POLL).await;
        }
    })
    .await;
    match waited {
        Ok(Ok(code)) => {
            report.exit_code = code.and_then(|c| i32::try_from(c).ok()).unwrap_or(-1);
        }
        Ok(Err(error)) => report.error = error,
        Err(_) => report.error = format!("the job timed out after {} s", limit.as_secs()),
    }
    if let Ok(lines) = docker.logs(&container, 400).await {
        let lines: Vec<String> = lines.into_iter().map(|l| l.text).collect();
        report.log_tail = tail(&lines, LOG_TAIL);
    }
    if let Err(error) = docker.kill_remove(&container).await {
        tracing::warn!(job = job.id, error, "cannot remove a container job");
    }
    tracing::info!(
        job = job.id,
        exit_code = report.exit_code,
        error = report.error,
        "container job done"
    );
    report
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job() -> ContainerJob {
        ContainerJob {
            id: "job-1".into(),
            image: "ghcr.io/opngw/transcoder:1".into(),
            env: HashMap::from([("B".into(), "2".into()), ("A".into(), "1=x".into())]),
            ..Default::default()
        }
    }

    #[test]
    fn the_container_has_the_defaults_labels_and_the_bridge() {
        let config = config(&job());
        assert_eq!(config["Env"], json!(["A=1=x", "B=2"]));
        assert_eq!(config["Labels"][JOB_LABEL], "job-1");
        assert_eq!(config["Labels"][JOBS_LABEL], "true");
        assert!(config["Labels"].get("com.opngw.managed").is_none());
        assert_eq!(config["HostConfig"]["NetworkMode"], "bridge");
        assert_eq!(config["HostConfig"]["Memory"], 2u64 << 30);
        assert_eq!(config["HostConfig"]["NanoCpus"], 2_000_000_000u64);
        let mut limited = job();
        limited.memory_bytes = 512 << 20;
        limited.cpus_milli = 500;
        let config = super::config(&limited);
        assert_eq!(config["HostConfig"]["Memory"], 512u64 << 20);
        assert_eq!(config["HostConfig"]["NanoCpus"], 500_000_000u64);
    }

    #[test]
    fn timeouts_default_and_are_capped() {
        let mut job = job();
        assert_eq!(timeout(&job), DEFAULT_TIMEOUT);
        job.timeout_seconds = 60;
        assert_eq!(timeout(&job), Duration::from_secs(60));
        job.timeout_seconds = u32::MAX;
        assert_eq!(timeout(&job), MAX_TIMEOUT);
    }

    #[test]
    fn job_ids() {
        assert!(valid_id("0194f2c1-7b6e-7a1d-9f00-1c2d3e4f5a6b"));
        assert!(valid_id("media_abc"));
        for bad in ["", "a/b", "a b", "../x", &"x".repeat(65)] {
            assert!(!valid_id(bad), "{bad}");
        }
    }

    #[test]
    fn the_tail_keeps_the_last_bytes() {
        let lines = vec!["first".to_owned(), "second".to_owned()];
        assert_eq!(tail(&lines, 100), "first\nsecond");
        assert_eq!(tail(&lines, 6), "second");
        // Never cut inside a character.
        let lines = vec!["ééé".to_owned()];
        assert_eq!(tail(&lines, 3), "é");
        let long = vec!["x".repeat(10_000)];
        assert_eq!(tail(&long, LOG_TAIL).len(), LOG_TAIL);
    }

    #[test]
    fn the_messages_keep_their_field_numbers() {
        use prost::Message as _;
        let report = ContainerJobReport {
            id: "j".into(),
            exit_code: 3,
            error: "e".into(),
            log_tail: "l".into(),
        };
        // id = 1 (string), exit_code = 2 (varint), error = 3, log_tail = 4.
        assert_eq!(
            report.encode_to_vec(),
            [0x0a, 1, b'j', 0x10, 3, 0x1a, 1, b'e', 0x22, 1, b'l']
        );
        let decoded = ContainerJob::decode(job().encode_to_vec().as_slice()).unwrap();
        assert_eq!(decoded, job());
    }
}
