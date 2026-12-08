use std::collections::HashMap;

use opngw_core::workload::{Mount, Workload};

use super::*;

fn prepared() -> Prepared {
    Prepared {
        id: "opngw-web-0".into(),
        hostname: "web-0".into(),
        netns: Some("/run/netns/opngw-web-0".into()),
        resolv_conf: None,
        hosts: None,
        init: Some("/usr/libexec/opngw/tini".into()),
        volumes: "/var/lib/opngw/volumes".into(),
        user: None,
    }
}

fn app() -> Workload {
    Workload {
        id: "web".into(),
        application: "shop".into(),
        environment: "production".into(),
        component: "web".into(),
        image: "registry/shop@sha256:abc".into(),
        port: Some(8080),
        publish: true,
        replicas: 1,
        network: "shop-net".into(),
        volumes: vec![Mount {
            name: "data".into(),
            path: "/data".into(),
        }],
        ..Workload::default()
    }
}

fn spec_of(config: &Value) -> ContainerSpec {
    ContainerSpec::from_docker(config).unwrap()
}

fn strings(value: &Value) -> Vec<&str> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect()
}

#[test]
fn an_application_container_keeps_dockers_hardening() {
    let config = crate::reconcile::container_config(&app(), 0, "10.0.0.5", &HashMap::new());
    let image = ImageConfig {
        cmd: Some(vec!["node".into(), "server.js".into()]),
        env: vec!["NODE_ENV=production".into()],
        user: Some("1000".into()),
        ..ImageConfig::default()
    };
    let oci = oci_spec(&spec_of(&config), &image, &prepared()).unwrap();
    let process = &oci["process"];
    assert_eq!(
        strings(&process["args"]),
        ["/sbin/docker-init", "--", "node", "server.js"]
    );
    assert_eq!(process["user"], json!({ "uid": 1000, "gid": 1000 }));
    assert_eq!(process["noNewPrivileges"], true);
    let env = strings(&process["env"]);
    assert!(env.contains(&"NODE_ENV=production"));
    assert!(env.contains(&"OPNGW_COMPONENT=web"));
    assert!(env.iter().any(|e| e.starts_with("PATH=")));
    // The capabilities the builder drops are gone from every set.
    let dropped = config["HostConfig"]["CapDrop"].as_array().unwrap();
    for set in ["bounding", "effective", "permitted"] {
        let caps = strings(&process["capabilities"][set]);
        for cap in dropped {
            let cap = format!("CAP_{}", cap.as_str().unwrap());
            assert!(!caps.contains(&cap.as_str()), "{set} keeps {cap}");
        }
    }
    let linux = &oci["linux"];
    assert_eq!(
        linux["resources"]["pids"]["limit"],
        config["HostConfig"]["PidsLimit"]
    );
    assert_eq!(
        linux["resources"]["memory"]["limit"],
        config["HostConfig"]["Memory"]
    );
    assert_eq!(
        linux["resources"]["memory"]["swap"],
        config["HostConfig"]["MemorySwap"]
    );
    let nano = config["HostConfig"]["NanoCpus"].as_i64().unwrap();
    assert_eq!(
        linux["resources"]["cpu"]["quota"],
        json!(nano * 100_000 / 1_000_000_000)
    );
    assert!(strings(&linux["maskedPaths"]).contains(&"/proc/kcore"));
    assert_eq!(linux["cgroupsPath"], "/opngw/opngw-web-0");
    assert_eq!(linux["sysctl"]["net.ipv4.ip_unprivileged_port_start"], "0");
    assert!(strings(&linux["readonlyPaths"]).contains(&"/proc/sys"));
    // Docker's default seccomp profile, chosen for the container's own capabilities.
    let bounding: Vec<String> = strings(&process["capabilities"]["bounding"])
        .into_iter()
        .map(String::from)
        .collect();
    assert_eq!(
        linux["seccomp"],
        super::seccomp::linux_seccomp(
            &bounding,
            super::seccomp::native_arch(),
            super::seccomp::running_kernel().unwrap()
        )
        .unwrap()
    );
    assert_eq!(linux["seccomp"]["defaultAction"], "SCMP_ACT_ERRNO");
    let network = linux["namespaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["type"] == "network")
        .unwrap();
    assert_eq!(network["path"], "/run/netns/opngw-web-0");
    let mounts = oci["mounts"].as_array().unwrap();
    let data = mounts.iter().find(|m| m["destination"] == "/data").unwrap();
    assert_eq!(
        data["source"],
        format!(
            "/var/lib/opngw/volumes/{}",
            crate::reconcile::volume_name("data")
        )
    );
    assert!(strings(&data["options"]).contains(&"rw"));
    let sys = mounts.iter().find(|m| m["destination"] == "/sys").unwrap();
    assert!(strings(&sys["options"]).contains(&"ro"));
}

#[test]
fn both_engines_give_a_gvisor_workload_the_same_pids_limit() {
    // The Docker Engine gets the configuration's PidsLimit; containerd its OCI pids limit; both
    // from sandbox::apply, under gVisor raised by sandbox::gvisor_pids_limit.
    let mut config = json!({
        "Image": "i", "Cmd": ["x"], "User": "1000:1000", "Labels": {},
        "HostConfig": { "NetworkMode": "none", "PidsLimit": 64 }
    });
    let verified = crate::sandbox::Status {
        verified: true,
        ..crate::sandbox::Status::default()
    };
    crate::sandbox::apply(&mut config, Some(crate::sandbox::RUNSC), &verified).unwrap();
    crate::engine::assert_parity(&config);
    let cpus = std::thread::available_parallelism().unwrap().get();
    let expected = crate::sandbox::gvisor_pids_limit(64, cpus);
    assert_eq!(config["HostConfig"]["PidsLimit"], expected);
    let image = ImageConfig::default();
    let oci = oci_spec(&spec_of(&config), &image, &prepared()).unwrap();
    assert_eq!(oci["linux"]["resources"]["pids"]["limit"], expected);
    // The workload's own limit inside the sandbox, for both engines.
    assert_eq!(
        config["HostConfig"]["Ulimits"],
        json!([{ "Name": "nproc", "Soft": 64, "Hard": 64 }])
    );
    assert_eq!(
        oci["process"]["rlimits"],
        json!([{ "type": "RLIMIT_NPROC", "soft": 64, "hard": 64 }])
    );
}

#[test]
fn a_runc_workload_gets_its_cgroup_limit_and_no_process_rlimit() {
    // RLIMIT_NPROC counts per real user over the whole host: under runc, containers of one uid
    // would share it. Only gVisor gets it; runc gets the cgroup's limit alone, on both engines.
    for class in [None, Some("runc")] {
        let mut config = json!({
            "Image": "i", "Cmd": ["x"], "User": "65534:65534", "Labels": {},
            "HostConfig": { "NetworkMode": "none", "PidsLimit": 64 }
        });
        crate::sandbox::apply(&mut config, class, &crate::sandbox::Status::default()).unwrap();
        assert_eq!(config["HostConfig"]["PidsLimit"], 64, "{class:?}");
        assert!(config["HostConfig"].get("Ulimits").is_none(), "{class:?}");
        assert!(config["HostConfig"].get("Runtime").is_none(), "{class:?}");
        crate::engine::assert_parity(&config);
        let oci = oci_spec(&spec_of(&config), &ImageConfig::default(), &prepared()).unwrap();
        assert_eq!(oci["linux"]["resources"]["pids"]["limit"], 64);
        assert_eq!(oci["process"]["rlimits"], json!([]), "{class:?}");
    }
}

#[test]
fn a_postgres_instance_gets_its_read_only_root_and_scratch_directories() {
    let mut workload = app();
    workload.postgres_backup = true;
    let config = crate::reconcile::container_config(&workload, 0, "10.0.0.5", &HashMap::new());
    let image = ImageConfig {
        entrypoint: Some(vec!["docker-entrypoint.sh".into()]),
        cmd: Some(vec!["postgres".into()]),
        user: Some("999:999".into()),
        ..ImageConfig::default()
    };
    let oci = oci_spec(&spec_of(&config), &image, &prepared()).unwrap();
    assert_eq!(oci["root"]["readonly"], true);
    let caps = strings(&oci["process"]["capabilities"]["bounding"]);
    let wanted: Vec<String> = config["HostConfig"]["CapAdd"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| format!("CAP_{}", c.as_str().unwrap()))
        .collect();
    assert_eq!(caps, wanted, "CapDrop ALL keeps exactly what CapAdd grants");
    let mounts = oci["mounts"].as_array().unwrap();
    let run = mounts
        .iter()
        .find(|m| m["destination"] == "/var/run/postgresql")
        .unwrap();
    assert_eq!(run["type"], "tmpfs");
    let options = strings(&run["options"]);
    assert!(options.contains(&"size=16m") && options.contains(&"mode=3775"));
}

#[test]
fn entrypoint_and_command_follow_dockers_rules() {
    let image = ImageConfig {
        entrypoint: Some(vec!["/entry".into()]),
        cmd: Some(vec!["serve".into()]),
        ..ImageConfig::default()
    };
    let host = |config: Value| {
        let mut spec = spec_of(&json!({ "Image": "i", "HostConfig": { "NetworkMode": "none" } }));
        let extra = spec_of(&config);
        spec.entrypoint = extra.entrypoint;
        spec.cmd = extra.cmd;
        let mut prepared = prepared();
        prepared.netns = None;
        strings(&oci_spec(&spec, &image, &prepared).unwrap()["process"]["args"])
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(host(json!({ "Image": "i" })), ["/entry", "serve"]);
    assert_eq!(
        host(json!({ "Image": "i", "Cmd": ["other"] })),
        ["/entry", "other"]
    );
    assert_eq!(
        host(json!({ "Image": "i", "Entrypoint": ["/x"] })),
        ["/x"],
        "a new entrypoint drops the image's command"
    );
}

#[test]
fn settings_the_engine_cannot_honour_are_errors() {
    let refused = |config: Value, prepared: &Prepared| {
        oci_spec(&spec_of(&config), &ImageConfig::default(), prepared).unwrap_err()
    };
    let mut no_net = prepared();
    no_net.netns = None;
    let base = |host: Value| json!({ "Image": "i", "Cmd": ["x"], "HostConfig": host });
    assert!(
        refused(
            base(json!({ "NetworkMode": "none", "Privileged": true })),
            &no_net
        )
        .contains("privileged")
    );
    assert!(
        refused(base(json!({ "NetworkMode": "shop-net" })), &no_net).contains("network namespace")
    );
    assert!(
        refused(
            base(json!({ "NetworkMode": "none", "SecurityOpt": ["seccomp=unconfined"] })),
            &no_net
        )
        .contains("security option")
    );
    assert!(
        refused(
            base(json!({ "NetworkMode": "none", "CapAdd": ["ALL"] })),
            &no_net
        )
        .contains("ALL")
    );
    assert!(
        refused(
            base(json!({ "NetworkMode": "none", "Dns": ["10.0.0.1"] })),
            &no_net
        )
        .contains("resolv.conf")
    );
    let mut no_init = no_net.clone();
    no_init.init = None;
    assert!(
        refused(
            base(json!({ "NetworkMode": "none", "Init": true })),
            &no_init
        )
        .contains("init")
    );
    let escape = base(json!({ "NetworkMode": "none", "Mounts": [{
        "Type": "volume", "Source": "data", "Target": "/d",
        "VolumeOptions": { "Subpath": "../other" }
    }] }));
    assert!(refused(escape, &no_net).contains("subpath"));
    // A name the image's /etc/passwd did not resolve (create resolves it first).
    let user = json!({ "Image": "i", "Cmd": ["x"], "User": "postgres", "HostConfig": { "NetworkMode": "none" } });
    assert!(refused(user, &no_net).contains("numeric"));
    assert!(runtime_type(Some("kata")).is_err());
    // gVisor runs behind runc's shim, with opngw's runsc as its binary (as Docker runs it).
    assert_eq!(
        runtime_type(Some("runsc")).unwrap(),
        "io.containerd.runc.v2"
    );
    let gvisor = super::runtime(Some("runsc"), Path::new(super::RUNSC)).unwrap();
    let options = gvisor.options.unwrap();
    assert_eq!(options.type_url, "containerd.runc.v1.Options");
    // Field 6 (binary_name), length-delimited.
    assert_eq!(options.value[0], 6 << 3 | 2);
    assert!(options.value.ends_with(super::RUNSC.as_bytes()));
    assert!(
        super::runtime(None, Path::new(super::RUNSC))
            .unwrap()
            .options
            .is_none()
    );
}

#[test]
fn every_container_the_runner_builds_translates() {
    // The builders' configurations, as the parity tests of the Docker engine check them.
    let mut no_net = prepared();
    no_net.netns = None;
    let image = ImageConfig {
        cmd: Some(vec!["run".into()]),
        ..ImageConfig::default()
    };
    let bundle = crate::isolates::bundle_config("registry/app@sha256:abc");
    oci_spec(&spec_of(&bundle), &image, &no_net).unwrap();
    let probe = crate::sandbox::probe_config("agent@sha256:abc", "runsc");
    oci_spec(&spec_of(&probe), &image, &no_net).unwrap();
}

#[test]
fn a_resolved_user_keeps_its_supplementary_groups() {
    let spec = ContainerSpec::from_docker(&json!({
        "Image": "i", "Cmd": ["x"], "User": "postgres", "HostConfig": { "NetworkMode": "none" }
    }))
    .unwrap();
    let prepared = Prepared {
        netns: None,
        user: Some((70, 70, vec![101])),
        ..prepared()
    };
    let oci = oci_spec(&spec, &ImageConfig::default(), &prepared).unwrap();
    assert_eq!(
        oci["process"]["user"],
        json!({ "uid": 70, "gid": 70, "additionalGids": [101] })
    );
}
