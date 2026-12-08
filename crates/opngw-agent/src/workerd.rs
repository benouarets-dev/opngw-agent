//! Isolates in workerd (opngw ADR-0086): the configuration of an isolate host comes from the
//! shared crate `opngw-workerd` (also used by `opngw dev`, opngw ADR-0124); what is left here
//! depends on the opngw core this agent is built against: the isolate settings taken out of an
//! assignment and the workload fingerprint.
//!
//! The settings are defined in the shared crate until the opngw dependency is moved to a tag
//! whose workloads carry them; [`split_assignment`] takes them out of the assignment so the
//! older core parses the rest.

use std::collections::BTreeMap;

use serde_json::Value;

pub use opngw_workerd::*;

/// Takes `isolate` (and an isolate's `asleep`) out of every workload of an assignment's JSON: the
/// assignment without them, and the settings by workload id.
///
/// # Errors
///
/// The JSON is not an assignment, or a workload's settings are malformed.
pub fn split_assignment(bytes: &[u8]) -> Result<(Vec<u8>, BTreeMap<String, Isolate>), String> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
    let mut isolates = BTreeMap::new();
    if let Some(workloads) = value.get_mut("workloads").and_then(Value::as_array_mut) {
        for workload in workloads {
            let Some(object) = workload.as_object_mut() else {
                continue;
            };
            let Some(settings) = object.remove("isolate") else {
                continue;
            };
            let id = object
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let mut settings: Isolate = serde_json::from_value(settings)
                .map_err(|e| format!("workload {id}: isolate: {e}"))?;
            settings.asleep = match object.remove("asleep") {
                None => false,
                Some(Value::Bool(asleep)) => asleep,
                Some(_) => return Err(format!("workload {id}: asleep is not a boolean")),
            };
            isolates.insert(id, settings);
        }
    }
    if isolates.is_empty() {
        return Ok((bytes.to_vec(), isolates));
    }
    let bytes = serde_json::to_vec(&value).map_err(|e| e.to_string())?;
    Ok((bytes, isolates))
}

/// Parses an assignment [`split_assignment`] took the isolate settings out of. The opngw tag
/// the agent depends on checks every workload as a container, and a routed isolate is published
/// without a port, which that check refuses (together with the whole assignment). Isolate
/// workloads are therefore checked as if unpublished, everything else as before; their own
/// settings are checked when they are hosted.
///
/// # Errors
///
/// Invalid JSON, a workload that fails its check, or a duplicate id.
pub fn parse_assignment(
    rest: &[u8],
    isolates: &BTreeMap<String, Isolate>,
) -> Result<opngw_core::workload::Assignment, String> {
    use opngw_core::workload::{Assignment, Workload};

    if isolates.is_empty() {
        return Assignment::from_json(rest);
    }
    let mut value: Value = serde_json::from_slice(rest).map_err(|e| e.to_string())?;
    let all = value
        .get_mut("workloads")
        .and_then(Value::as_array_mut)
        .map_or_else(Vec::new, std::mem::take);
    let is_isolate = |w: &Value| {
        w.get("id")
            .and_then(Value::as_str)
            .is_some_and(|id| isolates.contains_key(id))
    };
    let (held, containers): (Vec<Value>, Vec<Value>) =
        all.iter().cloned().partition(|w| is_isolate(w));
    value["workloads"] = Value::Array(containers);
    let parsed = Assignment::from_json(&serde_json::to_vec(&value).map_err(|e| e.to_string())?)?;
    let mut held = held.into_iter().map(|w| {
        let workload: Workload = serde_json::from_value(w).map_err(|e| e.to_string())?;
        let mut checked = workload.clone();
        checked.publish = false;
        checked
            .check()
            .map_err(|e| format!("{}: {e}", workload.id))?;
        Ok::<_, String>(workload)
    });
    // The original order, so a workload's index means the same as in the signed bytes.
    let mut containers = parsed.workloads.into_iter();
    let mut workloads = Vec::with_capacity(all.len());
    for w in &all {
        let next = if is_isolate(w) {
            held.next().transpose()?
        } else {
            containers.next()
        };
        workloads.extend(next);
    }
    let mut ids = std::collections::BTreeSet::new();
    for w in &workloads {
        if !ids.insert(w.id.as_str()) {
            return Err(format!("duplicate workload {}", w.id));
        }
    }
    Ok(Assignment {
        version: parsed.version,
        workloads,
        ..Default::default()
    })
}

/// The fingerprint the control plane computes for an isolate workload: the core's fingerprint
/// with the isolate settings as the workload's last field (the shape of the opngw core that
/// knows them).
#[must_use]
pub fn fingerprint(workload: &opngw_core::workload::Workload, isolate: &Isolate) -> String {
    let shape = opngw_core::workload::Workload {
        replicas: 0,
        ..workload.clone()
    };
    let mut bytes = serde_json::to_vec(&shape).unwrap_or_default();
    let settings = serde_json::to_vec(isolate).unwrap_or_default();
    if bytes.last() == Some(&b'}') {
        bytes.pop();
        bytes.extend_from_slice(b",\"isolate\":");
        bytes.extend_from_slice(&settings);
        bytes.push(b'}');
    }
    hex(ring::digest::digest(&ring::digest::SHA256, &bytes).as_ref())
}

#[cfg(test)]
mod tests;
