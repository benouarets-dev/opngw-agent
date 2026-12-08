//! What the runner has to do to turn the containers it finds into the assigned ones (ADR-0053).
//! Pure functions; `run` executes the plan against Docker.

use std::collections::BTreeSet;

use opngw_core::workload::{Workload, WorkloadKind};
use serde_json::{Value, json};

use crate::docker::{FINGERPRINT, MANAGED, REPLICA, WORKLOAD};

/// Capabilities removed from Docker's default set: none of them is needed by a web service or a
/// database, and they are the usual first steps of an escape (raw sockets, device nodes,
/// file capabilities, chroot).
const DROPPED_CAPABILITIES: [&str; 5] =
    ["NET_RAW", "MKNOD", "AUDIT_WRITE", "SETFCAP", "SYS_CHROOT"];
const PIDS_LIMIT: i64 = 4096;
/// What the PostgreSQL image's entrypoint needs as root before it drops to `postgres` (ownership
/// of the data directory and socket directory, switching user); every other capability is
/// dropped (opngw ADR-0083).
const POSTGRES_CAPABILITIES: [&str; 5] = ["CHOWN", "DAC_OVERRIDE", "FOWNER", "SETGID", "SETUID"];
/// `OPNGW_` variables of a workload that reach its containers (opngw ADR-0083); also the
/// PostgreSQL bindings' passwords, `OPNGW_BINDING_<NAME>_PASSWORD`, and the invocation token the
/// SDKs check cron fires, queue batches, workflow calls, mail and object events against (opngw
/// ADR-0087, ADR-0121), the other components of the environment (opngw ADR-0162 §1) and who may
/// call the component (opngw ADR-0162 addendum 2026-12-08), whether it serves mutual TLS and the
/// internal ACME server with its environment's key id (opngw ADR-0162 §3; the key itself is a
/// secret).
const PASSED: [&str; 8] = [
    "OPNGW_BINDINGS_URL",
    "OPNGW_BINDINGS",
    "OPNGW_INVOCATION_TOKEN",
    "OPNGW_COMPONENTS",
    "OPNGW_CALLERS",
    "OPNGW_MTLS",
    "OPNGW_ACME_DIRECTORY",
    "OPNGW_ACME_EAB_KID",
];

fn passed(key: &str) -> bool {
    !key.starts_with("OPNGW_")
        || PASSED.contains(&key)
        || (key.starts_with("OPNGW_BINDING_") && key.ends_with("_PASSWORD"))
}
/// Limits of a component that declares none, so one container cannot take the whole host from
/// its neighbours: 1 GiB of memory (no swap on top) and one core.
const DEFAULT_MEMORY: u64 = 1 << 30;
const DEFAULT_CPU_MILLIS: u32 = 1000;

/// A managed container found on the host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observed {
    pub id: String,
    pub workload: String,
    pub replica: u32,
    pub fingerprint: String,
    /// Docker state: `created`, `running`, `exited`, `restarting`, …
    pub state: String,
    /// Running, and healthy if the workload has a readiness check.
    pub ready: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Create and start replica `replica` of the workload at this index of the assignment.
    Create {
        workload: usize,
        replica: u32,
    },
    Start {
        id: String,
    },
    Remove {
        id: String,
    },
}

/// Plans the changes. Workloads in `frozen` (refused by local policy, for example an image from
/// a registry that is not allowed) are neither created nor removed.
///
/// A changed workload normally gets its new container first; the old one keeps serving until the
/// new one is ready. A workload with volumes (a database) is replaced the other way round: the old
/// container is stopped and removed, and the new one is created in a later pass, so two processes
/// never use the same data.
#[must_use]
pub fn plan(desired: &[Workload], frozen: &BTreeSet<String>, observed: &[Observed]) -> Vec<Action> {
    let fingerprints: Vec<String> = desired.iter().map(Workload::fingerprint).collect();
    let find = |id: &str| desired.iter().position(|w| w.id == id);
    let current = |index: usize, replica: u32| {
        observed.iter().find(|o| {
            o.workload == desired[index].id
                && o.replica == replica
                && o.fingerprint == fingerprints[index]
        })
    };
    let mut creates = Vec::new();
    let mut starts = Vec::new();
    let mut removes = Vec::new();
    for (index, workload) in desired.iter().enumerate() {
        if frozen.contains(&workload.id) {
            continue;
        }
        for replica in 0..workload.replicas {
            let previous = || {
                observed.iter().any(|o| {
                    o.workload == workload.id
                        && o.replica == replica
                        && o.fingerprint != fingerprints[index]
                })
            };
            match current(index, replica) {
                None if !workload.volumes.is_empty() && previous() => {}
                None => creates.push(Action::Create {
                    workload: index,
                    replica,
                }),
                Some(o)
                    if workload.kind == WorkloadKind::Service
                        && matches!(o.state.as_str(), "created" | "exited") =>
                {
                    starts.push(Action::Start { id: o.id.clone() });
                }
                Some(_) => {}
            }
        }
    }
    for o in observed {
        if frozen.contains(&o.workload) {
            continue;
        }
        let Some(index) = find(&o.workload) else {
            removes.push(Action::Remove { id: o.id.clone() });
            continue;
        };
        let workload = &desired[index];
        let remove = if o.replica >= workload.replicas {
            true
        } else if o.fingerprint == fingerprints[index] {
            false
        } else {
            // An old container keeps serving until its replacement is ready, unless they would
            // share volumes.
            workload.kind == WorkloadKind::Release
                || !workload.volumes.is_empty()
                || o.state != "running"
                || current(index, o.replica).is_some_and(|new| new.ready)
        };
        if remove {
            removes.push(Action::Remove { id: o.id.clone() });
        }
    }
    creates.into_iter().chain(starts).chain(removes).collect()
}

/// Docker name of a container: workload, replica and the start of the fingerprint, so a
/// replacement can run next to the container it replaces.
#[must_use]
pub fn container_name(workload: &Workload, replica: u32) -> String {
    let fingerprint = workload.fingerprint();
    format!("opngw-{}-{replica}-{}", workload.id, &fingerprint[..12])
}

/// Docker name of the network of an application environment.
#[must_use]
pub fn network_name(workload: &Workload) -> String {
    format!("opngw-{}", workload.network)
}

/// Docker name of a managed volume.
#[must_use]
pub fn volume_name(name: &str) -> String {
    format!("opngw-{name}")
}

/// The container configuration for the Docker Engine (`POST /containers/create`): no privileges,
/// no host network or host paths, reduced capabilities, no privilege escalation, resource limits
/// and bounded logs. A published port is bound to `publish_address` only. `secrets` are the
/// values of the workload's secret variables, fetched for this container only.
#[must_use]
pub fn container_config<S: std::hash::BuildHasher>(
    workload: &Workload,
    replica: u32,
    publish_address: &str,
    secrets: &std::collections::HashMap<String, String, S>,
) -> Value {
    let mut env: Vec<String> = workload
        .env
        .iter()
        .chain(
            secrets
                .iter()
                .filter(|(key, _)| workload.secrets.contains_key(*key)),
        )
        // The control plane's own variables are set below; only the bindings' SDK endpoint,
        // description and PostgreSQL passwords pass (opngw ADR-0083).
        .filter(|(key, _)| passed(key))
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    env.extend([
        format!("OPNGW_APPLICATION={}", workload.application),
        format!("OPNGW_ENVIRONMENT={}", workload.environment),
        format!("OPNGW_COMPONENT={}", workload.component),
        format!("OPNGW_REPLICA={replica}"),
    ]);
    let network = network_name(workload);
    let mut host = json!({
        "NetworkMode": network,
        "Privileged": false,
        "CapDrop": DROPPED_CAPABILITIES,
        "SecurityOpt": ["no-new-privileges:true"],
        "PidsLimit": PIDS_LIMIT,
        "Init": true,
        "RestartPolicy": match workload.kind {
            WorkloadKind::Service => json!({ "Name": "unless-stopped" }),
            WorkloadKind::Release => json!({ "Name": "no" }),
        },
        "LogConfig": { "Type": "json-file", "Config": { "max-size": "10m", "max-file": "3" } },
        "Mounts": workload.volumes.iter().map(|m| json!({
            "Type": "volume",
            "Source": volume_name(&m.name),
            "Target": m.path,
        })).collect::<Vec<_>>(),
    });
    if workload.postgres_backup {
        // Read-only image: only the data volume and these scratch directories are writable (the
        // start script writes the init script, the server its socket and lock file).
        host["CapDrop"] = json!(["ALL"]);
        host["CapAdd"] = json!(POSTGRES_CAPABILITIES);
        host["ReadonlyRootfs"] = json!(true);
        host["Tmpfs"] = json!({
            "/var/run/postgresql": "rw,nosuid,nodev,size=16m,mode=3775",
            "/tmp": "rw,nosuid,nodev,size=256m",
            "/docker-entrypoint-initdb.d": "rw,nosuid,nodev,noexec,size=1m",
        });
    }
    let memory = workload.memory_bytes.unwrap_or(DEFAULT_MEMORY);
    host["Memory"] = json!(memory);
    host["MemorySwap"] = json!(memory);
    host["NanoCpus"] =
        json!(u64::from(workload.cpu_millis.unwrap_or(DEFAULT_CPU_MILLIS)) * 1_000_000);
    let mut config = json!({
        "Image": workload.image,
        "Env": env,
        "Labels": {
            MANAGED: "true",
            WORKLOAD: workload.id,
            REPLICA: replica.to_string(),
            FINGERPRINT: workload.fingerprint(),
            "com.opngw.tenant": workload.tenant,
            "com.opngw.application": workload.application,
            "com.opngw.environment": workload.environment,
            "com.opngw.component": workload.component,
        },
        "NetworkingConfig": {
            "EndpointsConfig": { network: { "Aliases": [workload.component] } }
        },
    });
    if !workload.command.is_empty() {
        config["Cmd"] = json!(workload.command);
    }
    if let Some(port) = workload.port {
        let key = format!("{port}/tcp");
        config["ExposedPorts"] = json!({ key.clone(): {} });
        if workload.publish {
            host["PortBindings"] = json!({ key: [{ "HostIp": publish_address, "HostPort": "" }] });
        }
    }
    config["HostConfig"] = host;
    config
}

/// Directory of the installation's root CA in application containers (opngw ADR-0137).
pub const TRUST_DIR: &str = "/etc/opngw-trust";
/// The root CA's file in [`TRUST_DIR`].
pub const TRUST_FILE: &str = "/etc/opngw-trust/opngw-root-ca.pem";

/// Makes a container trust the installation's root CA `pem` besides its own (opngw ADR-0137), so
/// it can call the application's own hosts when their certificates come from the installation's
/// PKI: Node.js adds `NODE_EXTRA_CA_CERTS`, Go reads every file of the `SSL_CERT_DIR`
/// directories next to its bundle. Variables the workload sets itself win. Returns the archive
/// to copy to `/` before the container starts, or `None` for a read-only root file system (the
/// generated PostgreSQL) or without a CA.
#[must_use]
pub fn trust(config: &mut Value, pem: &[u8]) -> Option<Vec<u8>> {
    if pem.is_empty() || config["HostConfig"]["ReadonlyRootfs"] == json!(true) {
        return None;
    }
    let env = config["Env"].as_array_mut()?;
    let set = |name: &str, env: &[Value]| {
        env.iter().any(|v| {
            v.as_str()
                .is_some_and(|v| v.starts_with(&format!("{name}=")))
        })
    };
    for (name, value) in [
        ("NODE_EXTRA_CA_CERTS", TRUST_FILE.to_owned()),
        ("SSL_CERT_DIR", format!("{TRUST_DIR}:/etc/ssl/certs")),
    ] {
        if !set(name, env.as_slice()) {
            env.push(json!(format!("{name}={value}")));
        }
    }
    let mut writer = crate::tar::Writer::new(Vec::new());
    let dir = TRUST_DIR.trim_start_matches('/');
    writer.directory(&format!("{dir}/")).ok()?;
    writer.bytes(TRUST_FILE.trim_start_matches('/'), pem).ok()?;
    writer.finish().ok()
}

#[cfg(test)]
mod tests {
    use opngw_core::workload::Mount;

    use super::*;

    fn workload(id: &str, replicas: u32) -> Workload {
        Workload {
            id: id.into(),
            tenant: "t".into(),
            application: "a".into(),
            environment: "production".into(),
            component: "web".into(),
            image: format!("ghcr.io/acme/web@sha256:{}", "a".repeat(64)),
            port: Some(3000),
            publish: true,
            replicas,
            network: "a-production".into(),
            ..Workload::default()
        }
    }

    fn seen(w: &Workload, replica: u32, state: &str, ready: bool) -> Observed {
        Observed {
            id: format!("{}-{replica}-{}", w.id, &w.fingerprint()[..4]),
            workload: w.id.clone(),
            replica,
            fingerprint: w.fingerprint(),
            state: state.into(),
            ready,
        }
    }

    #[test]
    fn creates_missing_and_removes_unknown_and_surplus() {
        let web = workload("web", 2);
        let mut gone = workload("gone", 1);
        gone.component = "gone".into();
        let observed = [
            seen(&web, 0, "running", true),
            seen(&web, 2, "running", true),
            seen(&gone, 0, "running", true),
        ];
        let actions = plan(std::slice::from_ref(&web), &BTreeSet::new(), &observed);
        assert_eq!(
            actions,
            [
                Action::Create {
                    workload: 0,
                    replica: 1
                },
                Action::Remove {
                    id: observed[1].id.clone()
                },
                Action::Remove {
                    id: observed[2].id.clone()
                },
            ]
        );
    }

    #[test]
    fn replaces_changed_workloads_after_the_new_container_is_ready() {
        let old = workload("web", 1);
        let mut new = old.clone();
        new.command = vec!["web".into(), "--fast".into()];
        let running_old = seen(&old, 0, "running", true);
        // Nothing new yet: create it, keep the old one.
        assert_eq!(
            plan(
                std::slice::from_ref(&new),
                &BTreeSet::new(),
                std::slice::from_ref(&running_old)
            ),
            [Action::Create {
                workload: 0,
                replica: 0
            }]
        );
        // New one starting but not ready: keep both.
        let starting = seen(&new, 0, "running", false);
        assert_eq!(
            plan(
                std::slice::from_ref(&new),
                &BTreeSet::new(),
                &[running_old.clone(), starting]
            ),
            []
        );
        // Ready: remove the old one.
        let ready = seen(&new, 0, "running", true);
        assert_eq!(
            plan(
                std::slice::from_ref(&new),
                &BTreeSet::new(),
                &[running_old.clone(), ready]
            ),
            [Action::Remove { id: running_old.id }]
        );
    }

    #[test]
    fn restarts_stopped_services_but_not_finished_releases() {
        let web = workload("web", 1);
        let mut migrate = workload("migrate", 1);
        migrate.kind = WorkloadKind::Release;
        migrate.publish = false;
        let stopped = seen(&web, 0, "exited", false);
        let done = seen(&migrate, 0, "exited", false);
        assert_eq!(
            plan(&[web, migrate], &BTreeSet::new(), &[stopped.clone(), done]),
            [Action::Start { id: stopped.id }]
        );
    }

    #[test]
    fn frozen_workloads_are_left_alone() {
        let web = workload("web", 1);
        let frozen = BTreeSet::from(["web".to_owned()]);
        let old = Observed {
            fingerprint: "old".into(),
            ..seen(&web, 0, "running", true)
        };
        assert_eq!(plan(std::slice::from_ref(&web), &frozen, &[old]), []);
    }

    #[test]
    fn containers_trust_the_installation_ca() {
        let mut web = workload("web", 1);
        web.env.insert("SSL_CERT_DIR".into(), "/own".into());
        let mut config = container_config(&web, 0, "10.0.0.5", &std::collections::HashMap::new());
        crate::engine::assert_parity(&config);
        crate::engine::assert_group(
            &config,
            Some("the application's image decides its user, as under Docker"),
        );
        let archive = trust(&mut config, b"PEM").unwrap();
        let env: Vec<&str> = config["Env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(env.contains(&"NODE_EXTRA_CA_CERTS=/etc/opngw-trust/opngw-root-ca.pem"));
        // The workload's own setting wins.
        assert!(env.contains(&"SSL_CERT_DIR=/own"));
        assert_eq!(
            env.iter()
                .filter(|v| v.starts_with("SSL_CERT_DIR="))
                .count(),
            1
        );
        assert_eq!(&archive[..21], b"etc/opngw-trust/\0\0\0\0\0");
        assert_eq!(&archive[512..547], b"etc/opngw-trust/opngw-root-ca.pem\0\0");
        assert_eq!(&archive[1024..1027], b"PEM");
        assert!(trust(&mut config, b"").is_none());
        let mut db = workload("db", 1);
        db.postgres_backup = true;
        let mut db = container_config(&db, 0, "10.0.0.5", &std::collections::HashMap::new());
        crate::engine::assert_parity(&db);
        crate::engine::assert_group(
            &db,
            Some(
                "PostgreSQL's entrypoint starts as root to own its data directory, then runs the server as postgres",
            ),
        );
        assert!(trust(&mut db, b"PEM").is_none());
    }

    #[test]
    fn containers_are_confined() {
        let mut web = workload("web", 1);
        web.memory_bytes = Some(512 << 20);
        web.cpu_millis = Some(500);
        web.env.insert("OPNGW_REPLICA".into(), "9".into());
        web.env
            .insert("DATABASE_URL".into(), "postgres://db".into());
        web.volumes.push(Mount {
            name: "a-production-data".into(),
            path: "/data".into(),
        });
        let config = container_config(&web, 1, "10.0.0.5", &std::collections::HashMap::new());
        crate::engine::assert_parity(&config);
        let host = &config["HostConfig"];
        assert_eq!(host["Privileged"], false);
        assert_eq!(host["NetworkMode"], "opngw-a-production");
        assert_eq!(host["NanoCpus"], 500_000_000);
        assert_eq!(host["Memory"], 512 << 20);
        assert_eq!(host["MemorySwap"], 512 << 20);
        // Without limits in the manifest, the defaults apply.
        let plain = container_config(
            &workload("plain", 1),
            1,
            "10.0.0.5",
            &std::collections::HashMap::new(),
        );
        crate::engine::assert_parity(&plain);
        assert_eq!(plain["HostConfig"]["Memory"], 1u64 << 30);
        assert_eq!(plain["HostConfig"]["NanoCpus"], 1_000_000_000);
        assert_eq!(host["PortBindings"]["3000/tcp"][0]["HostIp"], "10.0.0.5");
        assert_eq!(host["Mounts"][0]["Source"], "opngw-a-production-data");
        assert_eq!(host["Mounts"][0]["Type"], "volume");
        assert!(host.get("Binds").is_none());
        let env: Vec<&str> = config["Env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(env.contains(&"OPNGW_REPLICA=1"));
        assert!(!env.contains(&"OPNGW_REPLICA=9"));
        assert!(env.contains(&"DATABASE_URL=postgres://db"));
        assert!(passed("OPNGW_BINDINGS") && passed("OPNGW_BINDINGS_URL"));
        assert!(passed("OPNGW_COMPONENTS"));
        assert!(passed("OPNGW_CALLERS"));
        assert!(
            passed("OPNGW_MTLS") && passed("OPNGW_ACME_DIRECTORY") && passed("OPNGW_ACME_EAB_KID")
        );
        assert!(host.get("ReadonlyRootfs").is_none());
        let mut db = workload("db", 1);
        db.postgres_backup = true;
        let db = container_config(&db, 0, "10.0.0.5", &std::collections::HashMap::new());
        crate::engine::assert_parity(&db);
        let db = &db["HostConfig"];
        assert_eq!(db["ReadonlyRootfs"], true);
        assert_eq!(db["CapDrop"], json!(["ALL"]));
        assert_eq!(db["CapAdd"].as_array().map(Vec::len), Some(5));
        assert!(db["Tmpfs"]["/docker-entrypoint-initdb.d"].is_string());
        assert_eq!(db["SecurityOpt"][0], "no-new-privileges:true");
        assert!(passed("OPNGW_BINDING_MAIN_DB_PASSWORD") && passed("PORT"));
        assert!(!passed("OPNGW_REPLICA") && !passed("OPNGW_BINDING_X"));
        assert_eq!(
            config["NetworkingConfig"]["EndpointsConfig"]["opngw-a-production"]["Aliases"][0],
            "web"
        );
        web.publish = false;
        assert!(
            container_config(&web, 0, "10.0.0.5", &std::collections::HashMap::new())["HostConfig"]
                .get("PortBindings")
                .is_none()
        );
    }

    #[test]
    fn workloads_with_volumes_are_stopped_before_they_are_replaced() {
        let mut db = Workload {
            id: "shop-production-db".into(),
            image: format!("postgres@sha256:{}", "a".repeat(64)),
            replicas: 1,
            network: "n".into(),
            volumes: vec![Mount {
                name: "data".into(),
                path: "/var/lib/postgresql".into(),
            }],
            ..Workload::default()
        };
        let old = Observed {
            id: "old".into(),
            workload: db.id.clone(),
            replica: 0,
            fingerprint: db.fingerprint(),
            state: "running".into(),
            ready: true,
        };
        db.secret_revision = "changed".into();
        // First the old container goes, nothing is created next to it.
        assert_eq!(
            plan(
                std::slice::from_ref(&db),
                &BTreeSet::new(),
                std::slice::from_ref(&old)
            ),
            [Action::Remove { id: "old".into() }]
        );
        // Then the new one is created.
        assert_eq!(
            plan(std::slice::from_ref(&db), &BTreeSet::new(), &[]),
            [Action::Create {
                workload: 0,
                replica: 0
            }]
        );
    }
}
