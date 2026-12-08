//! Docker's default seccomp profile for the containerd engine (ADR-0169 addendum, B2).
//!
//! `seccomp-default.json` is `seccomp/default.json` of github.com/moby/profiles at
//! seccomp/v0.2.3 (836ae4d37ef2ec995c77c99fc55f5b5f3af3a897), the release Docker Engine 29.7
//! builds in, unchanged. [`linux_seccomp`] turns it into the OCI `linux.seccomp` of one
//! container the way Docker's `setupSeccomp` does: the architectures of the host's entry in
//! `archMap`, and every rule whose `includes` hold and whose `excludes` do not, judged by the
//! host's architecture, the container's bounding capabilities and the running kernel. Under
//! gVisor the filter is in the spec as well, as under Docker; runsc does not install it in the
//! sandbox (it filters the Sentry's own host calls instead).

use serde_json::{Map, Value};

/// The pinned profile (see the module documentation).
pub(crate) const PROFILE: &str = include_str!("seccomp-default.json");

/// Its SHA-256, checked by a test so that a bump changes this module too.
pub(crate) const PROFILE_SHA256: &str =
    "536529b665dd0972c37bfb569f5d4ac8a53592e7b00752bc39ff063ca9864c74";

/// Docker's name for the architecture the agent runs on (Go's `runtime.GOARCH` through
/// `goToNative`), the name the profile's `arches` use.
pub(crate) fn native_arch() -> &'static str {
    match std::env::consts::ARCH {
        "x86_64" => "amd64",
        "aarch64" => "arm64",
        "x86" => "x86",
        "arm" => "arm",
        "riscv64" => "riscv64",
        "s390x" => "s390x",
        "powerpc64" if cfg!(target_endian = "little") => "ppc64le",
        "powerpc64" => "ppc64",
        "loongarch64" => "loongarch64",
        other => other,
    }
}

/// The seccomp name of a native architecture (`nativeToSeccomp`).
fn seccomp_arch(native: &str) -> Option<&'static str> {
    Some(match native {
        "x86" => "SCMP_ARCH_X86",
        "amd64" => "SCMP_ARCH_X86_64",
        "arm" => "SCMP_ARCH_ARM",
        "arm64" => "SCMP_ARCH_AARCH64",
        "riscv64" => "SCMP_ARCH_RISCV64",
        "s390" => "SCMP_ARCH_S390",
        "s390x" => "SCMP_ARCH_S390X",
        "ppc64" => "SCMP_ARCH_PPC64",
        "ppc64le" => "SCMP_ARCH_PPC64LE",
        _ => return None,
    })
}

/// `major.minor` of the running kernel (`/proc/sys/kernel/osrelease`).
pub(crate) fn running_kernel() -> Result<(u32, u32), String> {
    let release = std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map_err(|e| format!("kernel release: {e}"))?;
    parse_kernel(release.trim()).ok_or_else(|| format!("kernel release {release:?}"))
}

/// `major.minor` from a kernel release or a profile's `minKernel` (`6.17.0-41-generic`, `4.8`).
fn parse_kernel(release: &str) -> Option<(u32, u32)> {
    let mut parts = release.split(['.', '-', '+']);
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    Some((major, minor))
}

/// The OCI `linux.seccomp` of a container with the bounding capabilities `bounding` on this
/// host, as the Docker Engine applies it to every container that is not privileged.
///
/// # Errors
///
/// The kernel release cannot be read, or the profile is malformed.
pub(crate) fn for_this_host(bounding: &[String]) -> Result<Value, String> {
    linux_seccomp(bounding, native_arch(), running_kernel()?)
}

/// The OCI `linux.seccomp` of a container with the bounding capabilities `bounding` (`CAP_…`)
/// on a host of architecture `arch` (Docker's native name) running kernel `kernel`.
pub(crate) fn linux_seccomp(
    bounding: &[String],
    arch: &str,
    kernel: (u32, u32),
) -> Result<Value, String> {
    let profile: Map<String, Value> =
        serde_json::from_str(PROFILE).map_err(|e| format!("seccomp profile: {e}"))?;
    let mut seccomp = Map::new();
    for key in ["defaultAction", "defaultErrnoRet", "flags", "listenerPath"] {
        if let Some(value) = profile.get(key) {
            seccomp.insert(key.into(), value.clone());
        }
    }

    let mut architectures = Vec::new();
    if let Some(native) = seccomp_arch(arch) {
        let entries = profile.get("archMap").and_then(Value::as_array);
        if let Some(entry) = entries
            .into_iter()
            .flatten()
            .find(|e| e["architecture"] == native)
        {
            architectures.push(entry["architecture"].clone());
            architectures.extend(
                entry["subArchitectures"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .cloned(),
            );
        }
    }
    seccomp.insert("architectures".into(), Value::Array(architectures));

    let holds = |condition: &Value, all: bool| -> Result<Option<bool>, String> {
        // `includes` hold when every listed thing is there; `excludes` apply when any is.
        let arches = condition["arches"].as_array().filter(|a| !a.is_empty());
        let caps = condition["caps"].as_array().filter(|c| !c.is_empty());
        let min_kernel = condition["minKernel"].as_str();
        if arches.is_none() && caps.is_none() && min_kernel.is_none() {
            return Ok(None);
        }
        let mut verdicts = Vec::new();
        if let Some(arches) = arches {
            verdicts.push(arches.iter().any(|a| a == arch));
        }
        if let Some(caps) = caps {
            let has = |c: &Value| bounding.iter().any(|b| c == b.as_str());
            verdicts.push(if all {
                caps.iter().all(has)
            } else {
                caps.iter().any(has)
            });
        }
        if let Some(min) = min_kernel {
            let min = parse_kernel(min).ok_or_else(|| format!("seccomp minKernel {min:?}"))?;
            verdicts.push(kernel >= min);
        }
        Ok(Some(if all {
            verdicts.iter().all(|v| *v)
        } else {
            verdicts.iter().any(|v| *v)
        }))
    };

    let mut syscalls = Vec::new();
    for rule in profile
        .get("syscalls")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if holds(&rule["excludes"], false)? == Some(true) {
            continue;
        }
        if holds(&rule["includes"], true)? == Some(false) {
            continue;
        }
        let mut out = Map::new();
        let names = match (&rule["name"], &rule["names"]) {
            (Value::String(name), Value::Null) => Value::Array(vec![Value::String(name.clone())]),
            (Value::Null, names @ Value::Array(_)) => names.clone(),
            _ => return Err("seccomp rule with both or neither of name and names".into()),
        };
        out.insert("names".into(), names);
        for key in ["action", "errnoRet", "args"] {
            if let Some(value) = rule.get(key).filter(|v| !v.is_null()) {
                out.insert(key.into(), value.clone());
            }
        }
        syscalls.push(Value::Object(out));
    }
    seccomp.insert("syscalls".into(), Value::Array(syscalls));
    Ok(Value::Object(seccomp))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn allowed(seccomp: &Value, name: &str) -> bool {
        seccomp["syscalls"].as_array().unwrap().iter().any(|r| {
            r["action"] == "SCMP_ACT_ALLOW"
                && r.get("args").is_none()
                && r["names"].as_array().unwrap().iter().any(|n| n == name)
        })
    }

    fn app_caps() -> Vec<String> {
        crate::containerd::capabilities(Some(&["ALL".into()]), Some(&["NET_BIND_SERVICE".into()]))
            .unwrap()
    }

    #[test]
    fn the_vendored_profile_is_the_pinned_one() {
        let sum = ring::digest::digest(&ring::digest::SHA256, PROFILE.as_bytes());
        let hex = sum.as_ref().iter().fold(String::new(), |mut hex, b| {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
            hex
        });
        assert_eq!(hex, PROFILE_SHA256);
    }

    #[test]
    fn kernel_releases_parse_like_dockers() {
        assert_eq!(parse_kernel("6.17.0-41-generic"), Some((6, 17)));
        assert_eq!(parse_kernel("4.8"), Some((4, 8)));
        assert_eq!(
            parse_kernel("5.15.167.4-microsoft-standard-WSL2"),
            Some((5, 15))
        );
        assert_eq!(parse_kernel("6"), None);
    }

    #[test]
    fn an_application_gets_dockers_default_filter_for_its_host() {
        let seccomp = linux_seccomp(&app_caps(), "amd64", (6, 17)).unwrap();
        assert_eq!(seccomp["defaultAction"], "SCMP_ACT_ERRNO");
        assert_eq!(seccomp["defaultErrnoRet"], 1);
        assert_eq!(
            seccomp["architectures"],
            serde_json::json!(["SCMP_ARCH_X86_64", "SCMP_ARCH_X86", "SCMP_ARCH_X32"])
        );
        for name in ["read", "ptrace", "arch_prctl"] {
            assert!(allowed(&seccomp, name), "{name}");
        }
        // Rules for capabilities the container does not hold, or other architectures, are left
        // out: these stay refused.
        for name in [
            "mount",
            "unshare",
            "setns",
            "bpf",
            "reboot",
            "kexec_load",
            "init_module",
            "add_key",
            "keyctl",
            "acct",
            "settimeofday",
            "s390_pci_mmio_read",
        ] {
            assert!(!allowed(&seccomp, name), "{name}");
        }
        // clone without namespace flags only, as under Docker.
        let clone = seccomp["syscalls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["names"] == serde_json::json!(["clone"]))
            .unwrap();
        assert_eq!(clone["args"][0]["op"], "SCMP_CMP_MASKED_EQ");
        // clone3 fails with ENOSYS, so that a C library falls back to clone.
        let clone3 = seccomp["syscalls"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["names"] == serde_json::json!(["clone3"]))
            .unwrap();
        assert_eq!(
            (clone3["action"].as_str(), clone3["errnoRet"].as_i64()),
            (Some("SCMP_ACT_ERRNO"), Some(38))
        );
        assert!(!seccomp.to_string().contains("includes"));
        assert!(!seccomp.to_string().contains("comment"));
    }

    #[test]
    fn capabilities_architecture_and_kernel_choose_the_rules() {
        let mut caps = app_caps();
        caps.push("CAP_SYS_ADMIN".into());
        let admin = linux_seccomp(&caps, "amd64", (6, 17)).unwrap();
        assert!(
            allowed(&admin, "mount") && allowed(&admin, "unshare") && allowed(&admin, "clone3")
        );
        assert!(allowed(&admin, "clone"), "clone without the flag mask");

        let arm = linux_seccomp(&app_caps(), "arm64", (6, 17)).unwrap();
        assert_eq!(
            arm["architectures"],
            serde_json::json!(["SCMP_ARCH_AARCH64", "SCMP_ARCH_ARM"])
        );
        assert!(!allowed(&arm, "arch_prctl"));

        let old = linux_seccomp(&app_caps(), "amd64", (4, 4)).unwrap();
        assert!(!allowed(&old, "ptrace"));
        let mut ptrace = caps.clone();
        ptrace.push("CAP_SYS_PTRACE".into());
        assert!(allowed(
            &linux_seccomp(&ptrace, "amd64", (4, 4)).unwrap(),
            "ptrace"
        ));
    }

    #[test]
    fn the_running_host_is_known() {
        assert!(seccomp_arch(native_arch()).is_some(), "{}", native_arch());
        assert!(running_kernel().unwrap() >= (4, 8));
    }
}
