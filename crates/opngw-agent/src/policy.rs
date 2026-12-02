//! Default-deny validation for workloads requested from the control plane.

use std::path::Path;

use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkloadRequest {
    pub operation: Operation,
    pub image: String,
    pub runtime: Runtime,
    pub namespace: String,
    #[serde(default)]
    pub privileged: bool,
    #[serde(default)]
    pub host_network: bool,
    #[serde(default)]
    pub host_mounts: Vec<String>,
    #[serde(default)]
    pub added_capabilities: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Create,
    Start,
    Stop,
    Delete,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    Linux,
    Wasm,
}

pub fn validate_files(spec_path: &Path, allowlist_path: &Path) -> Result<String, String> {
    let spec =
        std::fs::read(spec_path).map_err(|error| format!("{}: {error}", spec_path.display()))?;
    let request: WorkloadRequest = serde_json::from_slice(&spec)
        .map_err(|error| format!("{}: {error}", spec_path.display()))?;
    let allowlist = std::fs::read_to_string(allowlist_path)
        .map_err(|error| format!("{}: {error}", allowlist_path.display()))?;
    validate(&request, &allowlist)?;
    Ok(request.image)
}

fn validate(request: &WorkloadRequest, allowlist: &str) -> Result<(), String> {
    if !image_allowed(&request.image, allowlist) {
        return Err("image is not in the exact image allowlist".into());
    }
    if request.namespace.trim().is_empty()
        || request.namespace.len() > 63
        || !request
            .namespace
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
        return Err("namespace must contain 1–63 lowercase letters, digits or hyphens".into());
    }
    if request.privileged {
        return Err("privileged workloads are not allowed".into());
    }
    if request.host_network {
        return Err("host networking is not allowed".into());
    }
    if !request.host_mounts.is_empty() {
        return Err("host mounts are not allowed".into());
    }
    if !request.added_capabilities.is_empty() {
        return Err("adding Linux capabilities is not allowed".into());
    }
    // Touch the enums here so adding an operation or runtime requires an explicit policy review.
    match (&request.operation, &request.runtime) {
        (
            Operation::Create | Operation::Start | Operation::Stop | Operation::Delete,
            Runtime::Linux | Runtime::Wasm,
        ) => {}
    }
    Ok(())
}

pub fn image_allowed(image: &str, allowlist: &str) -> bool {
    allowlist
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .any(|line| line == image)
}
