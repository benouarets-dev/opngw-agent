//! Volumes and Durable Object directories of workloads removed for good (opngw ADR-0120
//! addendum).
//!
//! The runner cannot tell on its own whether a workload that left its assignment is gone for
//! good: a sleeping environment's containers leave it too (opngw ADR-0085). The control plane
//! decides and lists what is retired in the signed assignment (`retired_volumes`,
//! `retired_objects`); the runner removes a listed volume only if it is one it created (managed
//! label), no workload of the assignment mounts it and no container uses it (Docker refuses that
//! anyway), and a listed objects directory only if no workload of the assignment belongs to that
//! environment. The opngw tag the agent depends on refuses unknown fields in an assignment, so
//! both lists are taken out of the JSON before it is parsed (after its signature was checked).

use std::collections::BTreeSet;
use std::path::Path;

use opngw_core::workload::Workload;
use serde_json::Value;

/// Most entries one assignment may retire (as opngw's `MAX_RETIRED`).
const MAX_RETIRED: usize = 512;

/// What the control plane retired: Docker volume names without the runner's `opngw-` prefix,
/// and `<tenant>/<application>/<environment>` directories of the objects volume.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Retired {
    pub volumes: Vec<String>,
    pub objects: Vec<String>,
}

/// A DNS label of at most 63 characters, as opngw checks volume names.
fn label(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

/// `<tenant>/<application>/<environment>`: three labels, so it never leaves the objects volume.
fn objects_directory(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    parts.len() == 3 && parts.iter().all(|p| label(p))
}

fn strings(value: Value, field: &str) -> Result<Vec<String>, String> {
    let Value::Array(items) = value else {
        return Err(format!("{field} is not a list"));
    };
    items
        .into_iter()
        .map(|item| match item {
            Value::String(s) => Ok(s),
            _ => Err(format!("{field} holds a value that is not a string")),
        })
        .collect()
}

/// Takes the retired lists out of a verified assignment's JSON; returns the rest (unchanged bytes
/// when there are none) and the checked lists.
///
/// # Errors
///
/// Invalid JSON, or a list that is not a list of valid names (the whole assignment is refused,
/// like one with an invalid workload).
pub fn split_retired(bytes: &[u8]) -> Result<(Vec<u8>, Retired), String> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let Some(object) = value.as_object_mut() else {
        return Ok((bytes.to_vec(), Retired::default()));
    };
    let volumes = object.remove("retired_volumes");
    let objects = object.remove("retired_objects");
    if volumes.is_none() && objects.is_none() {
        return Ok((bytes.to_vec(), Retired::default()));
    }
    let retired = Retired {
        volumes: volumes
            .map(|v| strings(v, "retired_volumes"))
            .transpose()?
            .unwrap_or_default(),
        objects: objects
            .map(|v| strings(v, "retired_objects"))
            .transpose()?
            .unwrap_or_default(),
    };
    if retired.volumes.len() + retired.objects.len() > MAX_RETIRED {
        return Err(format!("more than {MAX_RETIRED} retired volumes"));
    }
    if let Some(bad) = retired.volumes.iter().find(|v| !label(v)) {
        return Err(format!("retired volume {bad:?} is not a DNS label"));
    }
    if let Some(bad) = retired.objects.iter().find(|d| !objects_directory(d)) {
        return Err(format!(
            "retired objects directory {bad:?} is not tenant/application/environment"
        ));
    }
    let rest = serde_json::to_vec(&value).map_err(|e| e.to_string())?;
    Ok((rest, retired))
}

/// The Docker volumes to remove: retired ones that exist with the runner's label and that no
/// workload of the assignment mounts.
#[must_use]
pub fn removable_volumes(
    retired: &[String],
    desired: &[Workload],
    managed: &BTreeSet<String>,
) -> Vec<String> {
    let mounted: BTreeSet<String> = desired
        .iter()
        .flat_map(|w| w.volumes.iter())
        .map(|m| crate::reconcile::volume_name(&m.name))
        .collect();
    retired
        .iter()
        .map(|name| crate::reconcile::volume_name(name))
        .filter(|name| managed.contains(name) && !mounted.contains(name))
        .collect()
}

/// The objects directories to remove: retired ones of environments no workload of the
/// assignment belongs to.
#[must_use]
pub fn removable_objects<'a>(retired: &'a [String], desired: &[Workload]) -> Vec<&'a str> {
    let live: BTreeSet<String> = desired
        .iter()
        .map(|w| format!("{}/{}/{}", w.tenant, w.application, w.environment))
        .collect();
    retired
        .iter()
        .filter(|d| objects_directory(d) && !live.contains(*d))
        .map(String::as_str)
        .collect()
}

/// Removes an environment's directory in the objects volume: the namespace directories the
/// runner guarded are taken back first. Gone already is fine.
///
/// # Errors
///
/// What could not be removed (a directory workerd made itself under agents before 0.1.6 stays,
/// for an operator).
pub fn remove_objects(root: &Path, directory: &str) -> Result<bool, String> {
    let path = root.join(directory);
    if !path.exists() {
        return Ok(false);
    }
    crate::objects_backup::take_back(&path);
    std::fs::remove_dir_all(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use opngw_core::workload::Mount;

    fn workload(environment: &str, volume: Option<&str>) -> Workload {
        Workload {
            id: format!("w-{environment}"),
            tenant: "t".into(),
            application: "a".into(),
            environment: environment.into(),
            volumes: volume
                .map(|name| Mount {
                    name: name.into(),
                    path: "/data".into(),
                })
                .into_iter()
                .collect(),
            ..Workload::default()
        }
    }

    #[test]
    fn assignments_without_retired_lists_pass_unchanged() {
        let bytes = br#"{"version":3,"workloads":[]}"#;
        let (rest, retired) = split_retired(bytes).unwrap();
        assert_eq!(rest, bytes);
        assert_eq!(retired, Retired::default());
    }

    #[test]
    fn retired_lists_are_taken_out_and_checked() {
        let bytes = br#"{"version":3,"workloads":[],"retired_volumes":["a-preview-pr-7-data"],"retired_objects":["t/a/preview-pr-7"]}"#;
        let (rest, retired) = split_retired(bytes).unwrap();
        let rest: Value = serde_json::from_slice(&rest).unwrap();
        assert_eq!(rest, serde_json::json!({ "version": 3, "workloads": [] }));
        assert_eq!(retired.volumes, ["a-preview-pr-7-data"]);
        assert_eq!(retired.objects, ["t/a/preview-pr-7"]);
        // The rest parses with the opngw tag the agent depends on.
        assert!(
            opngw_core::workload::Assignment::from_json(&serde_json::to_vec(&rest).unwrap())
                .is_ok()
        );
        for bad in [
            r#"{"version":1,"workloads":[],"retired_volumes":["../etc"]}"#,
            r#"{"version":1,"workloads":[],"retired_volumes":["Data"]}"#,
            r#"{"version":1,"workloads":[],"retired_volumes":"x"}"#,
            r#"{"version":1,"workloads":[],"retired_volumes":[1]}"#,
            r#"{"version":1,"workloads":[],"retired_objects":["t/a"]}"#,
            r#"{"version":1,"workloads":[],"retired_objects":["t/a/../b"]}"#,
            r#"{"version":1,"workloads":[],"retired_objects":["/t/a/b"]}"#,
        ] {
            assert!(split_retired(bad.as_bytes()).is_err(), "{bad}");
        }
    }

    /// Never a volume of an assigned workload (a reopened preview, a woken environment), never
    /// one the runner did not create.
    #[test]
    fn only_unmounted_managed_volumes_go() {
        let retired = vec![
            "a-preview-pr-7-data".to_owned(),
            "a-preview-pr-8-data".to_owned(),
            "foreign".to_owned(),
            "gone".to_owned(),
        ];
        let managed: BTreeSet<String> = [
            "opngw-a-preview-pr-7-data",
            "opngw-a-preview-pr-8-data",
            "opngw-a-production-data",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect();
        let desired = [
            workload("production", Some("a-production-data")),
            workload("preview-pr-8", Some("a-preview-pr-8-data")),
        ];
        assert_eq!(
            removable_volumes(&retired, &desired, &managed),
            ["opngw-a-preview-pr-7-data"]
        );
        assert_eq!(removable_volumes(&[], &desired, &managed).len(), 0);
    }

    #[test]
    fn objects_directories_of_assigned_environments_stay() {
        let retired = vec!["t/a/preview-pr-7".to_owned(), "t/a/production".to_owned()];
        let desired = [workload("production", None)];
        assert_eq!(removable_objects(&retired, &desired), ["t/a/preview-pr-7"]);
    }

    #[test]
    fn objects_directories_are_removed_with_guarded_namespaces() {
        use std::os::unix::fs::PermissionsExt;
        let root = std::env::temp_dir().join(format!("opngw-volumes-{}", std::process::id()));
        let env = root.join("t/a/preview-pr-7");
        let namespace = env.join("app1-preview-pr-7-Room");
        std::fs::create_dir_all(&namespace).unwrap();
        std::fs::write(namespace.join("0123.sqlite"), b"x").unwrap();
        std::fs::set_permissions(
            &namespace,
            std::fs::Permissions::from_mode(crate::objects_backup::GUARDED),
        )
        .unwrap();
        assert!(remove_objects(&root, "t/a/preview-pr-7").unwrap());
        assert!(!env.exists());
        assert!(root.join("t/a").exists());
        assert!(!remove_objects(&root, "t/a/preview-pr-7").unwrap());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
