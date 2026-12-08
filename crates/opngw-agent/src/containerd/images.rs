//! Images in containerd: pulls through the transfer service, with registry logins answered on a
//! stream (never in a request, a spec, an argument or a log), and the image's process settings and
//! root filesystem read from the content store.

use containerd_client::services::v1::{
    GetImageRequest, ReadContentRequest, TransferOptions, TransferRequest,
};
use containerd_client::types::Platform;
use containerd_client::types::transfer::{
    AuthResponse, AuthType, ImageStore, OciRegistry, RegistryResolver, UnpackConfiguration,
};
use containerd_client::{Client, to_any, with_namespace};
use futures_util::StreamExt;
use serde_json::Value;
use tonic::Request;

use super::{ImageConfig, NAMESPACE};

/// The snapshotter of the runner's root filesystems.
pub const SNAPSHOTTER: &str = "overlayfs";

const INDEX_TYPES: [&str; 2] = [
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
];

/// The OCI architecture of this host.
#[must_use]
pub fn architecture() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        other => other,
    }
}

/// Registry login of a pull: Docker's `{"username": …, "password": …}` (or an identity token).
fn credentials(auth: &Value) -> Option<(String, String)> {
    if let Some(token) = auth["identitytoken"].as_str().filter(|t| !t.is_empty()) {
        return Some((String::new(), token.to_owned()));
    }
    let username = auth["username"].as_str()?.to_owned();
    let password = auth["password"].as_str()?.to_owned();
    Some((username, password))
}

/// Pulls and unpacks `image` into the runner's namespace.
///
/// # Errors
///
/// containerd's message (the registry's refusal, a missing image, …).
pub async fn pull(client: &Client, image: &str, auth: Option<&Value>) -> Result<(), String> {
    let mut resolver = RegistryResolver::default();
    // Answers containerd's login requests on a stream of its own while the transfer runs.
    let answering = match auth.and_then(credentials) {
        Some((username, secret)) => {
            let id = format!("opngw-auth-{}", uuid::Uuid::new_v4());
            resolver.auth_stream.clone_from(&id);
            Some(answer_logins(client, id, username, secret).await?)
        }
        None => None,
    };
    let platform = Platform {
        os: "linux".into(),
        architecture: architecture().into(),
        ..Platform::default()
    };
    let request = TransferRequest {
        source: Some(to_any(&OciRegistry {
            reference: image.to_owned(),
            resolver: Some(resolver),
        })),
        destination: Some(to_any(&ImageStore {
            name: image.to_owned(),
            platforms: vec![platform.clone()],
            unpacks: vec![UnpackConfiguration {
                platform: Some(platform),
                snapshotter: SNAPSHOTTER.into(),
            }],
            ..ImageStore::default()
        })),
        options: Some(TransferOptions::default()),
    };
    let result = client
        .transfer()
        .transfer(with_namespace!(request, NAMESPACE))
        .await
        .map(|_| ())
        .map_err(|status| format!("pull {image}: {}", status.message()));
    if let Some(task) = answering {
        task.abort();
    }
    result
}

/// Opens the login stream `id` and answers every request on it with the credentials.
async fn answer_logins(
    client: &Client,
    id: String,
    username: String,
    secret: String,
) -> Result<tokio::task::JoinHandle<()>, String> {
    use containerd_client::services::v1::StreamInit;
    let (sender, receiver) = tokio::sync::mpsc::channel(4);
    sender
        .send(to_any(&StreamInit { id }))
        .await
        .map_err(|_| "login stream closed")?;
    let mut incoming = client
        .streaming()
        .stream(with_namespace!(
            tokio_stream::wrappers::ReceiverStream::new(receiver),
            NAMESPACE
        ))
        .await
        .map_err(|status| format!("login stream: {}", status.message()))?
        .into_inner();
    Ok(tokio::spawn(async move {
        // Each message is an AuthRequest (host, reference); the answer is the same login.
        while let Some(Ok(_request)) = incoming.next().await {
            let answer = AuthResponse {
                auth_type: AuthType::Credentials.into(),
                username: username.clone(),
                secret: secret.clone(),
                expire_at: None,
            };
            if sender.send(to_any(&answer)).await.is_err() {
                break;
            }
        }
    }))
}

/// Reads a blob of the content store.
async fn read(client: &Client, digest: &str) -> Result<Vec<u8>, String> {
    let request = ReadContentRequest {
        digest: digest.to_owned(),
        offset: 0,
        size: 0,
    };
    let mut stream = client
        .content()
        .read(with_namespace!(request, NAMESPACE))
        .await
        .map_err(|status| format!("content {digest}: {}", status.message()))?
        .into_inner();
    let mut data = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|status| format!("content {digest}: {}", status.message()))?;
        data.extend_from_slice(&chunk.data);
    }
    Ok(data)
}

/// An image's process settings and the chain id of its unpacked root filesystem.
///
/// # Errors
///
/// The image is missing, has no manifest for this host, or its config is unreadable.
pub async fn resolve(client: &Client, image: &str) -> Result<(ImageConfig, String), String> {
    let request = GetImageRequest {
        name: image.to_owned(),
    };
    let target = client
        .images()
        .get(with_namespace!(request, NAMESPACE))
        .await
        .map_err(|status| format!("image {image}: {}", status.message()))?
        .into_inner()
        .image
        .and_then(|i| i.target)
        .ok_or_else(|| format!("image {image} has no target"))?;
    let mut manifest_digest = target.digest;
    if INDEX_TYPES.contains(&target.media_type.as_str()) {
        let index: Value = serde_json::from_slice(&read(client, &manifest_digest).await?)
            .map_err(|e| format!("image {image}: index: {e}"))?;
        manifest_digest = platform_manifest(&index, architecture())
            .ok_or_else(|| format!("image {image} has no linux/{} manifest", architecture()))?;
    }
    let manifest: Value = serde_json::from_slice(&read(client, &manifest_digest).await?)
        .map_err(|e| format!("image {image}: manifest: {e}"))?;
    let config_digest = manifest["config"]["digest"]
        .as_str()
        .ok_or_else(|| format!("image {image}: the manifest has no config"))?;
    let config: Value = serde_json::from_slice(&read(client, config_digest).await?)
        .map_err(|e| format!("image {image}: config: {e}"))?;
    let chain = chain_id(&config).ok_or_else(|| format!("image {image}: no layers"))?;
    Ok((image_config(&config), chain))
}

/// The manifest of `linux/<architecture>` in an index.
#[must_use]
pub fn platform_manifest(index: &Value, architecture: &str) -> Option<String> {
    index["manifests"]
        .as_array()?
        .iter()
        .find(|m| m["platform"]["os"] == "linux" && m["platform"]["architecture"] == architecture)
        .and_then(|m| m["digest"].as_str())
        .map(str::to_owned)
}

/// The process settings of an image config.
#[must_use]
pub fn image_config(config: &Value) -> ImageConfig {
    let process = &config["config"];
    let list = |key: &str| {
        process[key].as_array().map(|items| {
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
    };
    let text = |key: &str| {
        process[key]
            .as_str()
            .filter(|t| !t.is_empty())
            .map(str::to_owned)
    };
    ImageConfig {
        entrypoint: list("Entrypoint"),
        cmd: list("Cmd"),
        env: list("Env").unwrap_or_default(),
        user: text("User"),
        working_dir: text("WorkingDir"),
    }
}

/// The OCI chain id of an image's layers: the snapshot its root filesystem is unpacked into.
#[must_use]
pub fn chain_id(config: &Value) -> Option<String> {
    let mut diff_ids = config["rootfs"]["diff_ids"].as_array()?.iter();
    let mut chain = diff_ids.next()?.as_str()?.to_owned();
    for diff in diff_ids {
        let input = format!("{chain} {}", diff.as_str()?);
        let digest = ring::digest::digest(&ring::digest::SHA256, input.as_bytes());
        chain = format!("sha256:{}", hex(digest.as_ref()));
    }
    Some(chain)
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn the_chain_id_follows_the_oci_rule() {
        let one = json!({ "rootfs": { "diff_ids": ["sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"] } });
        assert_eq!(
            chain_id(&one).unwrap(),
            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        let three = json!({ "rootfs": { "diff_ids": ["sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"] } });
        assert_eq!(
            chain_id(&three).unwrap(),
            "sha256:c1377126441fb2f5ec2c21ae2a60255331d639e830f0ee1b40a36e52d4c40588"
        );
        assert!(chain_id(&json!({ "rootfs": { "diff_ids": [] } })).is_none());
    }

    #[test]
    fn an_index_yields_the_hosts_manifest() {
        let index = json!({ "manifests": [
            { "digest": "sha256:arm", "platform": { "os": "linux", "architecture": "arm64" } },
            { "digest": "sha256:amd", "platform": { "os": "linux", "architecture": "amd64" } },
            { "digest": "sha256:att", "platform": { "os": "unknown", "architecture": "unknown" } },
        ] });
        assert_eq!(platform_manifest(&index, "amd64").unwrap(), "sha256:amd");
        assert_eq!(platform_manifest(&index, "arm64").unwrap(), "sha256:arm");
        assert!(platform_manifest(&index, "riscv64").is_none());
    }

    #[test]
    fn the_image_config_gives_the_process_settings() {
        let config = json!({ "config": {
            "Entrypoint": ["docker-entrypoint.sh"], "Cmd": ["postgres"],
            "Env": ["PATH=/usr/bin", "PGDATA=/data"], "User": "", "WorkingDir": "/srv",
        } });
        let image = image_config(&config);
        assert_eq!(image.entrypoint.unwrap(), ["docker-entrypoint.sh"]);
        assert_eq!(image.cmd.unwrap(), ["postgres"]);
        assert_eq!(image.env, ["PATH=/usr/bin", "PGDATA=/data"]);
        assert_eq!(image.user, None, "an empty user is root");
        assert_eq!(image.working_dir.as_deref(), Some("/srv"));
    }

    #[test]
    fn logins_come_from_dockers_auth_object() {
        let login = json!({ "username": "u", "password": "p", "serveraddress": "r" });
        assert_eq!(credentials(&login).unwrap(), ("u".into(), "p".into()));
        let token = json!({ "identitytoken": "t" });
        assert_eq!(credentials(&token).unwrap(), (String::new(), "t".into()));
        assert!(credentials(&json!({})).is_none());
    }
}
