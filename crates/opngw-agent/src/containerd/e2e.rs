//! The containerd engine against a real containerd (opngw ADR-0169 addendum, requirement 6).
//! Ignored: `scripts/e2e-containerd.sh` runs them in a privileged container with containerd and a
//! TLS registry with a login, and sets `OPNGW_E2E_*`.

use std::path::Path;

use serde_json::json;

use super::*;

fn env(name: &str) -> String {
    std::env::var(name)
        .unwrap_or_else(|_| panic!("{name} is not set: run scripts/e2e-containerd.sh"))
}

fn engine() -> Containerd {
    Containerd::new(Path::new(&env("OPNGW_E2E_CONTAINERD")))
}

/// The snapshot of an unpacked image exists under its chain id.
async fn unpacked(engine: &Containerd, chain: &str) -> bool {
    use containerd_client::services::v1::snapshots::StatSnapshotRequest;
    use tonic::Request;
    let request = containerd_client::with_namespace!(
        StatSnapshotRequest {
            snapshotter: images::SNAPSHOTTER.into(),
            key: chain.to_owned(),
        },
        NAMESPACE
    );
    engine
        .client()
        .await
        .unwrap()
        .snapshots()
        .stat(request)
        .await
        .is_ok()
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn reports_its_version() {
    let version = engine().version().await.unwrap();
    assert!(
        version.starts_with('v') || version.starts_with('2'),
        "{version}"
    );
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn pulls_and_resolves_a_public_image() {
    let engine = engine();
    let image = env("OPNGW_E2E_PUBLIC");
    assert!(!engine.has_image(&image).await.unwrap());
    engine.pull(&image, None).await.unwrap();
    assert!(engine.has_image(&image).await.unwrap());
    let client = engine.client().await.unwrap();
    let (config, chain) = images::resolve(&client, &image).await.unwrap();
    assert_eq!(config.cmd.as_deref(), Some(&["sh".to_owned()][..]));
    assert!(chain.starts_with("sha256:"), "{chain}");
    assert!(unpacked(&engine, &chain).await, "no snapshot {chain}");
}

#[tokio::test]
#[ignore = "needs containerd: scripts/e2e-containerd.sh"]
async fn pulls_from_a_registry_with_a_login() {
    let engine = engine();
    let image = env("OPNGW_E2E_PRIVATE");
    let refused = engine.pull(&image, None).await.unwrap_err();
    assert_ne!(refused, "");
    assert!(!engine.has_image(&image).await.unwrap());
    let login = env("OPNGW_E2E_LOGIN");
    let (username, password) = login.split_once(':').unwrap();
    let wrong = json!({ "username": username, "password": "wrong" });
    assert!(engine.pull(&image, Some(&wrong)).await.is_err());
    let auth = json!({ "username": username, "password": password });
    engine.pull(&image, Some(&auth)).await.unwrap();
    let client = engine.client().await.unwrap();
    let (config, chain) = images::resolve(&client, &image).await.unwrap();
    assert_eq!(config.cmd.as_deref(), Some(&["sh".to_owned()][..]));
    assert!(unpacked(&engine, &chain).await, "no snapshot {chain}");
}
