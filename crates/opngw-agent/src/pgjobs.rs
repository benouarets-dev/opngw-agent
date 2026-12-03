//! Exports and imports of the PostgreSQL instances a runner runs (opngw ADR-0080). The control
//! plane streams jobs: a script to run in the instance's container as `postgres`, an object of the
//! PostgreSQL backup bucket to copy in first, and an object to store the script's output as. The
//! scripts come from the control plane, so the runner stays generic.
//!
//! The messages are defined here until the opngw dependency is moved to a tag that has them in
//! `opngw.runner.v1` (`PostgresJobs`, `PostgresJobResult`); the wire format is the same. A control
//! plane without them answers `Unimplemented` and is asked again later.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use opngw_core::workload::Assignment;
use opngw_database::backup::ObjectStore;
use tokio::sync::{RwLock, watch};
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;

use crate::docker::{Docker, REPLICA, WORKLOAD};
use crate::run::authorized;

/// Where the input goes: a directory on the instance's volume.
const JOB_DIR: &str = "/var/lib/postgresql/opngw-job";
/// The volume's mount point, below which the job directory is unpacked.
const VOLUME: &str = "/var/lib/postgresql";
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Asked again this often while the control plane does not offer jobs (an older version).
const UNSUPPORTED_RETRY: Duration = Duration::from_mins(10);

/// `opngw.runner.v1.PostgresJobsRequest`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct PostgresJobsRequest {}

/// `opngw.runner.v1.PostgresJob`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct PostgresJob {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub workload: String,
    #[prost(string, tag = "3")]
    pub input: String,
    #[prost(string, tag = "4")]
    pub output: String,
    #[prost(string, tag = "5")]
    pub script: String,
}

/// `opngw.runner.v1.PostgresJobReport`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct PostgresJobReport {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    pub error: String,
    #[prost(uint64, tag = "3")]
    pub output_bytes: u64,
}

/// `opngw.runner.v1.PostgresJobReportResponse`.
#[derive(Clone, PartialEq, Eq, ::prost::Message)]
pub struct PostgresJobReportResponse {}

const JOBS: &str = "/opngw.runner.v1.Runner/PostgresJobs";
const RESULT: &str = "/opngw.runner.v1.Runner/PostgresJobResult";

/// Takes jobs one at a time and reports each result; runs until the process ends.
pub async fn run(
    channel: Channel,
    token: Arc<RwLock<String>>,
    docker: Docker,
    assignment: watch::Receiver<Option<Arc<Assignment>>>,
    state_dir: PathBuf,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let Ok(request) = authorized(PostgresJobsRequest {}, &token.read().await) else {
            return;
        };
        let mut client = tonic::client::Grpc::new(channel.clone());
        let opened = match client.ready().await {
            Ok(()) => {
                client
                    .server_streaming(
                        request,
                        PathAndQuery::from_static(JOBS),
                        tonic_prost::ProstCodec::<PostgresJobsRequest, PostgresJob>::default(),
                    )
                    .await
            }
            Err(error) => Err(tonic::Status::unavailable(error.to_string())),
        };
        match opened {
            Ok(response) => {
                backoff = Duration::from_secs(1);
                let mut stream = response.into_inner();
                while let Ok(Some(job)) = stream.message().await {
                    let current = assignment.borrow().clone();
                    let report = one(
                        &channel,
                        &token,
                        &docker,
                        current.as_deref(),
                        &state_dir,
                        job,
                    )
                    .await;
                    let Ok(request) = authorized(report, &token.read().await) else {
                        return;
                    };
                    let mut client = tonic::client::Grpc::new(channel.clone());
                    let sent = match client.ready().await {
                        Ok(()) => client
                            .unary(
                                request,
                                PathAndQuery::from_static(RESULT),
                                tonic_prost::ProstCodec::<
                                    PostgresJobReport,
                                    PostgresJobReportResponse,
                                >::default(),
                            )
                            .await
                            .map(|_| ()),
                        Err(error) => Err(tonic::Status::unavailable(error.to_string())),
                    };
                    if let Err(status) = sent {
                        tracing::warn!(error = status.message(), "cannot report a PostgreSQL job");
                    }
                }
            }
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::debug!("the control plane offers no PostgreSQL jobs");
                tokio::time::sleep(UNSUPPORTED_RETRY).await;
                continue;
            }
            Err(status) => tracing::warn!(error = status.message(), "cannot take PostgreSQL jobs"),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// Whether the job may run on this runner: a PostgreSQL workload it runs, files of that instance.
fn allowed(assignment: Option<&Assignment>, job: &PostgresJob) -> Result<(), String> {
    let own = assignment.is_some_and(|a| {
        a.workloads
            .iter()
            .any(|w| w.id == job.workload && w.postgres_backup)
    });
    if !own {
        return Err("the workload is not a PostgreSQL instance of this runner".into());
    }
    let prefix = format!("postgres/{}/", job.workload);
    for key in [&job.input, &job.output] {
        if !key.is_empty() && (!key.starts_with(&prefix) || key.contains("..")) {
            return Err(format!("the object {key} is not one of the instance"));
        }
    }
    if job.id.is_empty()
        || !job
            .id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("invalid job id".into());
    }
    Ok(())
}

async fn one(
    channel: &Channel,
    token: &RwLock<String>,
    docker: &Docker,
    assignment: Option<&Assignment>,
    state_dir: &Path,
    job: PostgresJob,
) -> PostgresJobReport {
    tracing::info!(
        job = job.id,
        workload = job.workload,
        "running a PostgreSQL job"
    );
    let result = async {
        allowed(assignment, &job)?;
        let bucket = crate::pgbackup::target(channel, token)
            .await
            .ok_or("PostgreSQL backups are not configured")?;
        let containers = docker.containers().await?;
        let container = containers
            .iter()
            .find(|c| {
                c.state == "running"
                    && c.labels.get(WORKLOAD) == Some(&job.workload)
                    && c.labels.get(REPLICA).map(String::as_str) == Some("0")
            })
            .ok_or("the instance is not running")?;
        let work = state_dir.join("postgres-jobs").join(&job.id);
        let _ = std::fs::remove_dir_all(&work);
        std::fs::create_dir_all(&work).map_err(|e| e.to_string())?;
        let result = execute(docker, &container.id, bucket.as_ref(), &work, &job).await;
        let _ = std::fs::remove_dir_all(&work);
        result
    }
    .await;
    match result {
        Ok(bytes) => {
            tracing::info!(job = job.id, bytes, "PostgreSQL job done");
            PostgresJobReport {
                id: job.id,
                error: String::new(),
                output_bytes: bytes,
            }
        }
        Err(error) => {
            tracing::warn!(job = job.id, error, "PostgreSQL job failed");
            PostgresJobReport {
                id: job.id,
                error,
                output_bytes: 0,
            }
        }
    }
}

/// Copies the input in, runs the script and stores its output; returns the output's size.
async fn execute(
    docker: &Docker,
    container: &str,
    bucket: &dyn ObjectStore,
    work: &Path,
    job: &PostgresJob,
) -> Result<u64, String> {
    // Left over from an interrupted job.
    docker
        .exec_output(container, "root", &["rm", "-rf", JOB_DIR])
        .await?;
    if !job.input.is_empty() {
        let input = work.join("input");
        if !bucket.get_to_file(&job.input, &input).await? {
            return Err("the uploaded file is gone".into());
        }
        let archive = work.join("input.tar");
        {
            let out = std::io::BufWriter::new(
                std::fs::File::create(&archive).map_err(|e| e.to_string())?,
            );
            let mut tar = crate::tar::Writer::new(out);
            tar.directory("opngw-job/")?;
            tar.file("opngw-job/input", &input)?;
            let mut out = tar.finish()?;
            std::io::Write::flush(&mut out).map_err(|e| e.to_string())?;
        }
        let _ = std::fs::remove_file(&input);
        docker.put_archive(container, VOLUME, &archive).await?;
        let _ = std::fs::remove_file(&archive);
    }
    let result = async {
        if job.output.is_empty() {
            docker
                .exec(
                    container,
                    "postgres",
                    &["sh", "-c", &job.script],
                    &mut std::io::sink(),
                )
                .await?;
            return Ok(0);
        }
        let output = work.join("output");
        {
            let mut out = std::fs::File::create(&output).map_err(|e| e.to_string())?;
            docker
                .exec(container, "postgres", &["sh", "-c", &job.script], &mut out)
                .await?;
            out.sync_all().map_err(|e| e.to_string())?;
        }
        let bytes = std::fs::metadata(&output).map_err(|e| e.to_string())?.len();
        bucket.put_file(&job.output, &output).await?;
        Ok(bytes)
    }
    .await;
    let _ = docker
        .exec_output(container, "root", &["rm", "-rf", JOB_DIR])
        .await;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use opngw_core::workload::Workload;

    #[test]
    fn jobs_are_limited_to_own_instances_and_their_files() {
        let assignment = Assignment {
            version: 1,
            workloads: vec![
                Workload {
                    id: "w".into(),
                    postgres_backup: true,
                    ..Workload::default()
                },
                Workload {
                    id: "web".into(),
                    ..Workload::default()
                },
            ],
        };
        let job = |workload: &str, input: &str, output: &str| PostgresJob {
            id: "3f1c2b9e-0000-4000-8000-000000000001".into(),
            workload: workload.into(),
            input: input.into(),
            output: output.into(),
            script: "true".into(),
        };
        assert!(
            allowed(
                Some(&assignment),
                &job("w", "", "postgres/w/exports/x.dump")
            )
            .is_ok()
        );
        assert!(allowed(Some(&assignment), &job("w", "postgres/w/imports/x", "")).is_ok());
        assert!(allowed(Some(&assignment), &job("web", "", "")).is_err());
        assert!(allowed(Some(&assignment), &job("other", "", "")).is_err());
        assert!(allowed(None, &job("w", "", "")).is_err());
        assert!(allowed(Some(&assignment), &job("w", "postgres/v/imports/x", "")).is_err());
        assert!(allowed(Some(&assignment), &job("w", "", "postgres/w/../v/x")).is_err());
    }
}

/// Against a real Docker Engine (`OPNGW_TEST_DOCKER_SOCKET`, skipped otherwise): a job's input
/// reaches the container, its script runs as `postgres` and the output is stored; the input
/// directory is gone afterwards.
#[cfg(test)]
mod docker_tests {
    use super::*;
    use opngw_database::backup::MemoryStore;

    fn sh(args: &[&str]) -> String {
        let out = std::process::Command::new("docker")
            .args(args)
            .output()
            .unwrap_or_else(|e| panic!("{e}"));
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[tokio::test]
    async fn jobs_run_in_the_instance() {
        let Ok(socket) = std::env::var("OPNGW_TEST_DOCKER_SOCKET") else {
            return;
        };
        let _ = sh(&["rm", "-f", "opngw-pgjob"]);
        let _ = sh(&["volume", "rm", "opngw-pgjob"]);
        let id = sh(&[
            "run",
            "-d",
            "--name",
            "opngw-pgjob",
            "-v",
            "opngw-pgjob:/var/lib/postgresql",
            "--entrypoint",
            "sh",
            "postgres:18-alpine",
            "-c",
            "chown postgres /var/lib/postgresql && sleep 300",
        ]);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let docker = Docker::new(Path::new(&socket));
        let store = MemoryStore::default();
        store
            .put("postgres/w/imports/j", b"hello from the dump".to_vec())
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        let work = std::env::temp_dir().join(format!("opngw-pgjob-{}", std::process::id()));
        std::fs::create_dir_all(&work).unwrap_or_else(|e| panic!("{e}"));
        let job = PostgresJob {
            id: "j".into(),
            workload: "w".into(),
            input: "postgres/w/imports/j".into(),
            output: "postgres/w/exports/j.dump".into(),
            script: format!("set -eu; test \"$(id -un)\" = postgres; tr a-z A-Z < {JOB_DIR}/input"),
        };
        let bytes = execute(&docker, &id, &store, &work, &job)
            .await
            .unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(bytes, 19);
        assert_eq!(
            store
                .get("postgres/w/exports/j.dump")
                .await
                .unwrap_or_default()
                .as_deref(),
            Some(&b"HELLO FROM THE DUMP"[..])
        );
        assert_eq!(
            sh(&["exec", "opngw-pgjob", "ls", "/var/lib/postgresql"]),
            ""
        );
        // A failing script reports its standard error.
        let failing = PostgresJob {
            script: "echo broken >&2; exit 3".into(),
            output: String::new(),
            ..job
        };
        let error = execute(&docker, &id, &store, &work, &failing)
            .await
            .err()
            .unwrap_or_default();
        assert!(error.contains("broken"), "{error}");
        let _ = std::fs::remove_dir_all(work);
        let _ = sh(&["rm", "-f", "opngw-pgjob"]);
        let _ = sh(&["volume", "rm", "opngw-pgjob"]);
    }
}
