//! Isolates in workerd (opngw ADR-0086), shared by opngw-agent's isolate hosts and `opngw dev`
//! (opngw ADR-0124): the isolate settings of a workload, the modules of a bundle, the Cap'n Proto
//! config of a host (one workerd process serving several isolates) and the modules it embeds.
//!
//! [`render`] writes a runner's container layout; [`render_with`] takes a [`Layout`] for other
//! places, such as a developer's machine.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Newest compatibility date the pinned workerd release supports (its release date).
pub const WORKERD_DATE: &str = "2026-11-13";
/// Oldest compatibility date workerd knows.
const OLDEST_DATE: &str = "2021-11-03";
/// Most files and bytes of one bundle.
pub const MAX_FILES: usize = 1000;
pub const MAX_BYTES: u64 = 64 << 20;
const MAX_FLAGS: usize = 32;
/// Where a host's config and modules live in its container.
pub const CONFIG_DIR: &str = "/etc/opngw-workerd";
/// Where the bindings proxy's per-environment sockets are mounted in a host container.
pub const SOCKETS_DIR: &str = "/run/opngw-bindings";
/// Where an object host keeps its environment's Durable Objects (opngw ADR-0091): one directory
/// per namespace (its unique key), one SQLite file per object and `metadata.sqlite` (alarms).
pub const OBJECTS_DIR: &str = "/var/lib/opngw-objects";
/// The disk service of an object host's Durable Object storage.
pub const OBJECTS_SERVICE: &str = "opngw-objects";
/// Container port of a host's health socket; isolates listen from [`FIRST_PORT`] upwards.
pub const HEALTH_PORT: u16 = 8080;
pub const FIRST_PORT: u16 = 8100;
/// Internal module that turns a binding's socket into the SDK's object (wrapped bindings).
pub const BINDINGS_MODULE: &str = "opngw:bindings";
/// File name of that module next to the config.
pub const BINDINGS_FILE: &str = "opngw-bindings.js";
/// Internal module with Cloudflare's binding APIs on top of the SDK's (opngw ADR-0122 §9): the
/// module of every wrapped binding.
pub const CLOUDFLARE_MODULE: &str = "opngw:cloudflare";
/// File name of that module next to the config.
pub const CLOUDFLARE_FILE: &str = "opngw-cloudflare.js";
/// Its source.
pub const CLOUDFLARE_JS: &str = include_str!("js/opngw-cloudflare.js");
/// The SDK's workerd bindings module (`@opngw/sdk`'s `dist/workerd-bindings.js`, vendored),
/// written next to the config as [`BINDINGS_FILE`].
pub const BINDINGS_JS: &str = include_str!("js/opngw-bindings.js");
/// `OPNGW_` variables an isolate gets as text; the SDK reads them with `createEnv({ vars: env })`,
/// and the entry module checks invocations against `OPNGW_INVOCATION_TOKEN` (opngw ADR-0087).
const PASSED: [&str; 3] = [
    "OPNGW_BINDINGS",
    "OPNGW_BINDINGS_URL",
    "OPNGW_INVOCATION_TOKEN",
];
/// Name of the generated module every isolate starts with (opngw ADR-0087); a bundle may not
/// have a file of that name.
pub const ENTRY_MODULE: &str = "opngw-entry.js";
/// The entry module: invocations of the runner (cron fires, workflow calls, queue batches and
/// received mail, with the environment's invocation token) go to the main module's `scheduled`,
/// `workflow`, `queue` and `email`, every other request to its `fetch`. `__MAIN__` is the main module's specifier as a JSON string.
const ENTRY_JS: &str = include_str!("js/opngw-entry.js");
/// The assets worker of a Workers project (opngw ADR-0122 §5); `__ASSETS__` is the build's
/// manifest (`/opngw/assets.json`).
const ASSETS_JS: &str = include_str!("js/opngw-assets.js");
/// The binding of an isolate's assets worker when `assets.binding` names none.
pub const ASSETS_BINDING: &str = "OPNGW_ASSETS";

/// What a Workers project's build and translation add to an isolate (opngw ADR-0122 §5).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Runtime {
    /// `/opngw/assets.json` of the bundle image; its files are in the host's `a/<worker>`.
    pub assets: Option<Value>,
    /// `/opngw/d1.json`: D1 migrations per binding.
    pub d1: Option<Value>,
    /// `/opngw/populate.json`: a Next.js cache to write before the first request (opngw
    /// ADR-0122 addendum 2026-12-07); its values are files in [`Layout::populate_dir`].
    pub populate: Option<Value>,
    /// `OPNGW_WORKFLOW_CLASS`: the `WorkflowEntrypoint` class a workflow component runs.
    pub workflow: Option<String>,
    /// `OPNGW_JSON_VARS`: variables whose text is a JSON value (`json` bindings).
    pub json_vars: Vec<String>,
    /// `OPNGW_IMAGES_BINDING`: the name of the Images pass-through binding the entry module
    /// gives the Worker's handlers (no transformations, opngw ADR-0122 §9).
    pub images: Option<String>,
    /// `OPNGW_VERSION_METADATA` (the binding's name) with the control plane's
    /// `OPNGW_VERSION_ID` and `OPNGW_VERSION_TIMESTAMP`: `{binding, id, tag, timestamp}`.
    pub version_metadata: Option<Value>,
    /// `OPNGW_RATELIMITS`: `{"<binding>": {"limit", "period", "namespace"}}` (Cloudflare's rate
    /// limiting binding, counted in the isolate).
    pub ratelimits: Option<Value>,
    /// `OPNGW_SECRETS_STORE`: bindings whose text (an application secret) the Worker reads as a
    /// Secrets Store secret (`await env.X.get()`).
    pub secrets_store: Vec<String>,
    /// `OPNGW_ANALYTICS`: `{"<binding>": {"database": "<sqlite binding>", "dataset"}}`: Workers
    /// Analytics Engine datasets written to SQLite tables.
    pub analytics: Option<Value>,
    /// `OPNGW_MTLS`: bindings that fetch with a client certificate, each with its PEM
    /// certificate chain and private key (the secrets `OPNGW_MTLS_<BINDING>_CERT` and `_KEY`,
    /// see [`Runtime::with_secrets`]).
    pub mtls: BTreeMap<String, (String, String)>,
    /// `OPNGW_TAIL_CONSUMERS`: service bindings of the Worker's tail consumers (Wrangler's
    /// `tail_consumers`, opngw ADR-0134), kept out of `env`; the isolate's tail sends them its
    /// trace events.
    pub tails: Vec<String>,
    /// `OPNGW_SCRIPT_NAME`: the Worker's name, the `scriptName` of its trace events.
    pub script: Option<String>,
    /// `OPNGW_WORKER_LOADERS`: Worker Loader bindings (Wrangler's `worker_loaders`, opngw
    /// ADR-0135 §1), each with its own cache of loaded Workers.
    pub loaders: Vec<String>,
    /// `OPNGW_DISPATCH`: dispatch namespaces (Wrangler's `dispatch_namespaces`, opngw ADR-0135
    /// §2), `{"<binding>": {"kv", "namespace", "outbound"?, "parameters"?}}`: the hidden KV
    /// binding that holds the namespace's user Workers, the hidden service binding of its
    /// outbound Worker and the parameters that Worker gets.
    pub dispatch: Option<Value>,
    /// `OPNGW_PIPELINES`: pipelines (Wrangler's `pipelines`, opngw ADR-0136 §1),
    /// `{"<binding>": {"queue", "resource", "pipeline", "bucket"}}`: the hidden queue binding
    /// and its resource, the pipeline's name (the files' first path segment) and the hidden
    /// bucket binding that receives the files.
    pub pipelines: Option<Value>,
    /// `OPNGW_CONTAINERS`: Durable Object classes with a container (Wrangler's `containers`,
    /// opngw ADR-0136 §2), `{"<class>": {"image", "instance_type", "memory_mib", "cpu_millis",
    /// "max_instances"}}`: the entry module gives their objects `ctx.container`.
    pub containers: Option<Value>,
}

/// The isolate's binding of its environment's bindings proxy for `ctx.container` (opngw
/// ADR-0136 §2); not in `env`.
pub const CONTAINERS_RPC: &str = "OPNGW_CONTAINERS_RPC";

/// The Worker Loader of an isolate with dispatch namespaces (opngw ADR-0135 §2); not in `env`.
pub const DISPATCH_LOADER: &str = "OPNGW_DISPATCH_LOADER";
/// The isolate's binding of its own outbound entrypoint, the `globalOutbound` of the user
/// Workers it loads (opngw ADR-0135 §2); not in `env`.
pub const DISPATCH_OUTBOUND: &str = "OPNGW_DISPATCH_OUTBOUND";
/// The entry module's export that counts and forwards user Workers' subrequests.
const DISPATCH_ENTRYPOINT: &str = "OpngwDispatchOutbound";

/// Whether `value` is a valid `OPNGW_CONTAINERS`.
fn containers_config(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        !m.is_empty()
            && m.iter().all(|(class, c)| {
                let number = |key: &str| c.get(key).and_then(Value::as_u64).is_some_and(|n| n > 0);
                class_name(class)
                    && c.get("image")
                        .and_then(Value::as_str)
                        .is_some_and(|i| !i.is_empty() && i.len() <= 255)
                    && number("memory_mib")
                    && number("cpu_millis")
                    && number("max_instances")
            })
    })
}

/// Whether `value` is a valid `OPNGW_PIPELINES`.
fn pipelines_config(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        !m.is_empty()
            && m.iter().all(|(binding, p)| {
                let text = |key: &str| p.get(key).and_then(Value::as_str);
                variable(binding)
                    && text("queue").is_some_and(variable)
                    && text("bucket").is_some_and(variable)
                    && text("resource").is_some_and(|r| !r.is_empty() && r.len() <= 63)
                    && text("pipeline").is_some_and(|n| {
                        !n.is_empty()
                            && n.len() <= 63
                            && n.bytes()
                                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
                    })
            })
    })
}

/// Whether `value` is a valid `OPNGW_DISPATCH`.
fn dispatch_config(value: &Value) -> bool {
    value.as_object().is_some_and(|m| {
        !m.is_empty()
            && m.iter().all(|(binding, d)| {
                variable(binding)
                    && d.get("kv").and_then(Value::as_str).is_some_and(variable)
                    && d.get("namespace")
                        .and_then(Value::as_str)
                        .is_some_and(|n| !n.is_empty() && n.len() <= 64)
                    && d.get("outbound")
                        .is_none_or(|o| o.as_str().is_some_and(variable))
                    && d.get("parameters").is_none_or(|p| {
                        p.as_array()
                            .is_some_and(|a| a.iter().all(|n| n.as_str().is_some_and(variable)))
                    })
            })
    })
}

impl Runtime {
    /// The translator's variables of a workload (`OPNGW_WORKFLOW_CLASS`, `OPNGW_JSON_VARS`).
    #[must_use]
    pub fn from_env(env: &BTreeMap<String, String>) -> Self {
        Self {
            images: env
                .get("OPNGW_IMAGES_BINDING")
                .filter(|b| variable(b))
                .cloned(),
            workflow: env
                .get("OPNGW_WORKFLOW_CLASS")
                .filter(|c| class_name(c))
                .cloned(),
            json_vars: names(env.get("OPNGW_JSON_VARS")),
            version_metadata: env
                .get("OPNGW_VERSION_METADATA")
                .filter(|b| variable(b))
                .map(|binding| {
                    serde_json::json!({
                        "binding": binding,
                        "id": env.get("OPNGW_VERSION_ID").cloned().unwrap_or_default(),
                        "tag": "",
                        "timestamp": env.get("OPNGW_VERSION_TIMESTAMP").cloned().unwrap_or_default(),
                    })
                }),
            ratelimits: env
                .get("OPNGW_RATELIMITS")
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(|v| {
                    v.as_object()
                        .is_some_and(|m| m.keys().all(|k| variable(k)))
                }),
            secrets_store: names(env.get("OPNGW_SECRETS_STORE")),
            analytics: env
                .get("OPNGW_ANALYTICS")
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(|v| {
                    v.as_object().is_some_and(|m| {
                        m.iter().all(|(k, a)| {
                            variable(k)
                                && a.get("database")
                                    .and_then(Value::as_str)
                                    .is_some_and(variable)
                                && a.get("dataset").and_then(Value::as_str).is_some()
                        })
                    })
                }),
            mtls: names(env.get("OPNGW_MTLS"))
                .into_iter()
                .map(|b| (b, (String::new(), String::new())))
                .collect(),
            tails: names(env.get("OPNGW_TAIL_CONSUMERS")),
            loaders: names(env.get("OPNGW_WORKER_LOADERS")),
            dispatch: env
                .get("OPNGW_DISPATCH")
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(dispatch_config),
            pipelines: env
                .get("OPNGW_PIPELINES")
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(pipelines_config),
            containers: env
                .get("OPNGW_CONTAINERS")
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .filter(containers_config),
            script: env
                .get("OPNGW_SCRIPT_NAME")
                .filter(|n| !n.is_empty() && n.len() <= 128)
                .cloned(),
            ..Self::default()
        }
    }

    /// The certificates and keys of the `mtls` bindings from the workload's secret values
    /// (`OPNGW_MTLS_<BINDING>_CERT`, `OPNGW_MTLS_<BINDING>_KEY`, PEM); a binding without both
    /// is left out (its fetches then fail as an unbound name would).
    #[must_use]
    pub fn with_secrets(mut self, secrets: &BTreeMap<String, String>) -> Self {
        self.mtls = std::mem::take(&mut self.mtls)
            .into_keys()
            .filter_map(|binding| {
                let secret = |part: &str| {
                    secrets
                        .get(&format!("OPNGW_MTLS_{binding}_{part}"))
                        .filter(|v| v.contains("-----BEGIN"))
                        .cloned()
                };
                Some((binding.clone(), (secret("CERT")?, secret("KEY")?)))
            })
            .collect();
        self
    }

    /// The binding name of the assets worker.
    #[must_use]
    pub fn assets_binding(&self) -> Option<String> {
        let assets = self.assets.as_ref()?;
        Some(
            assets
                .get("binding")
                .and_then(Value::as_str)
                .filter(|b| variable(b))
                .unwrap_or(ASSETS_BINDING)
                .to_owned(),
        )
    }

    /// What the entry module learns (`__OPNGW__`).
    fn entry_json(&self) -> String {
        let assets = self.assets.as_ref().map(|a| {
            serde_json::json!({
                "binding": self.assets_binding(),
                "run_worker_first": a.get("run_worker_first").cloned().unwrap_or(Value::Bool(false)),
                "worker": a.get("worker").and_then(Value::as_bool).unwrap_or(true),
            })
        });
        serde_json::json!({
            "assets": assets,
            "d1": self.d1,
            "populate": self.populate,
            "workflow": self.workflow,
            "images": self.images,
            "version": self.version_metadata,
            "ratelimits": self.ratelimits,
            "secrets_store": self.secrets_store,
            "analytics": self.analytics,
            "dispatch": self.dispatch,
            "pipelines": self.pipelines,
            "containers": self.containers,
        })
        .to_string()
    }
}

/// How an isolate runs (the manifest's `isolate` block).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Isolate {
    /// Main module, relative to the bundle's root.
    pub main: String,
    pub compatibility_date: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub compatibility_flags: Vec<String>,
    /// The workload's `asleep` (opngw ADR-0086, warm isolate hosts): its environment sleeps, the
    /// host keeps it loaded. Not a setting of the isolate and not part of the fingerprint; taken
    /// from the workload by [`split_assignment`].
    #[serde(skip)]
    pub asleep: bool,
}

impl Isolate {
    /// Checks the settings against what this runner's workerd accepts.
    ///
    /// # Errors
    ///
    /// The first problem.
    pub fn check(&self) -> Result<(), String> {
        if !module_path(&self.main)
            || !Path::new(&self.main)
                .extension()
                .is_some_and(|e| e == "js" || e == "mjs")
        {
            return Err(format!(
                "main module {:?} is not a .js or .mjs path",
                self.main
            ));
        }
        if !date(&self.compatibility_date) || self.compatibility_date.as_str() < OLDEST_DATE {
            return Err(format!(
                "compatibility date {:?} is not a date",
                self.compatibility_date
            ));
        }
        // A newer date runs at workerd's own date (opngw ADR-0122 §6), as Wrangler's local
        // runtime does; see [`Isolate::date`].
        if self.compatibility_flags.len() > MAX_FLAGS
            || !self.compatibility_flags.iter().all(|f| {
                !f.is_empty()
                    && f.len() <= 64
                    && f.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            })
        {
            return Err("invalid compatibility flags".into());
        }
        Ok(())
    }
}

impl Isolate {
    /// The compatibility date workerd runs the isolate with: the setting, at most workerd's
    /// own date (opngw ADR-0122 §6).
    #[must_use]
    pub fn date(&self) -> &str {
        self.compatibility_date.as_str().min(WORKERD_DATE)
    }

    /// The compatibility flags workerd gets: the setting without `nodejs_compat` from the date
    /// it became the default on, which workerd otherwise warns about at every start.
    pub fn flags(&self) -> impl Iterator<Item = &str> {
        let implied = self.date() >= NODEJS_COMPAT_DEFAULT;
        self.compatibility_flags
            .iter()
            .map(String::as_str)
            .filter(move |f| !(implied && *f == "nodejs_compat"))
    }
}

/// The compatibility date from which workerd enables `nodejs_compat` by default.
const NODEJS_COMPAT_DEFAULT: &str = "2026-08-04";

/// `YYYY-MM-DD` with digits in the right places (the calendar is workerd's concern).
fn date(value: &str) -> bool {
    value.len() == 10
        && value.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
}

/// A relative path without empty, `.` or `..` segments that fits a tar header.
fn module_path(path: &str) -> bool {
    !path.is_empty()
        && path.len() <= 200
        && !path.starts_with('/')
        && path
            .split('/')
            .all(|p| !p.is_empty() && p != "." && p != "..")
        && !path
            .bytes()
            .any(|b| b.is_ascii_control() || b == b'"' || b == b'\\')
}

/// How workerd loads a module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModuleKind {
    Es,
    CommonJs,
    Wasm,
    Json,
    Text,
    Data,
}

impl ModuleKind {
    fn of(name: &str) -> Self {
        match Path::new(name).extension().and_then(|e| e.to_str()) {
            Some("js" | "mjs") => Self::Es,
            Some("cjs") => Self::CommonJs,
            Some("wasm") => Self::Wasm,
            Some("json") => Self::Json,
            Some("txt" | "html" | "css" | "md" | "svg") => Self::Text,
            _ => Self::Data,
        }
    }

    const fn field(self) -> &'static str {
        match self {
            Self::Es => "esModule",
            Self::CommonJs => "commonJsModule",
            Self::Wasm => "wasm",
            Self::Json => "json",
            Self::Text => "text",
            Self::Data => "data",
        }
    }
}

/// A file of a bundle: its path relative to the bundle (also the module's name) and its type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Module {
    pub name: String,
    pub kind: ModuleKind,
}

/// The modules of a bundle directory, the main module first ([`render`] puts the entry module in
/// front of it; workerd starts with the first).
///
/// # Errors
///
/// The directory can't be read, holds too many files or bytes, a path is unusable, a link, or the
/// main module is missing.
pub fn modules(dir: &Path, main: &str) -> Result<Vec<Module>, String> {
    let mut found = Vec::new();
    let mut bytes = 0u64;
    let mut stack = vec![String::new()];
    while let Some(relative) = stack.pop() {
        let path = dir.join(&relative);
        let entries = std::fs::read_dir(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        for entry in entries {
            let entry = entry.map_err(|e| e.to_string())?;
            let name = entry.file_name().to_string_lossy().into_owned();
            let child = if relative.is_empty() {
                name
            } else {
                format!("{relative}/{name}")
            };
            let kind = entry.file_type().map_err(|e| e.to_string())?;
            if kind.is_dir() {
                stack.push(child);
            } else if kind.is_file() {
                if !module_path(&child) {
                    return Err(format!("bundle file {child:?} has an unusable name"));
                }
                bytes += entry.metadata().map_err(|e| e.to_string())?.len();
                found.push(child);
            } else {
                return Err(format!("bundle entry {child:?} is not a file"));
            }
            if found.len() > MAX_FILES || bytes > MAX_BYTES {
                return Err(format!(
                    "the bundle is larger than {MAX_FILES} files or {} MiB",
                    MAX_BYTES >> 20
                ));
            }
        }
    }
    found.sort();
    if found.iter().any(|f| f == ENTRY_MODULE) {
        return Err(format!("the bundle file name {ENTRY_MODULE:?} is reserved"));
    }
    let Some(position) = found.iter().position(|f| f == main) else {
        return Err(format!("the bundle has no main module {main:?}"));
    };
    let main = found.remove(position);
    Ok(std::iter::once(main)
        .chain(found)
        .map(|name| Module {
            kind: ModuleKind::of(&name),
            name,
        })
        .collect())
}

/// One isolate in a host's config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    /// Workload id: the service's and the socket's name.
    pub name: String,
    /// Container port of its socket.
    pub port: u16,
    /// Directory of its modules, relative to the config file.
    pub dir: String,
    pub modules: Vec<Module>,
    pub isolate: Isolate,
    /// Variables and secret values, as text bindings.
    pub text: BTreeMap<String, String>,
    /// Bindings by name with their kind (`sqlite`, `bucket`, `postgres`).
    pub bindings: BTreeMap<String, String>,
    /// The environment's network: names its bindings service.
    pub network: String,
    /// The environment's bindings socket, relative to [`Layout::sockets_dir`] (a runner's
    /// [`SOCKETS_DIR`]), or the bindings endpoint's address when the layout has no sockets
    /// directory.
    pub socket: String,
    /// Durable Object namespaces whose class this isolate's main module exports (opngw
    /// ADR-0091).
    pub namespaces: Vec<Namespace>,
    /// Durable Object namespaces of its environment as bindings: name, class and the service
    /// (workload) that defines it.
    pub objects: Vec<ObjectBinding>,
    /// Assets, D1 migrations, a workflow class and JSON variables (opngw ADR-0122).
    pub runtime: Runtime,
}

/// A Durable Object namespace an isolate defines (opngw ADR-0091).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Namespace {
    pub class_name: String,
    /// workerd's `uniqueKey`: `<application>-<environment>-<class>`; the directory of the
    /// namespace's objects.
    pub unique_key: String,
}

/// A Durable Object namespace binding (opngw ADR-0091).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectBinding {
    pub name: String,
    pub class_name: String,
    /// The service (workload id) whose worker defines the namespace.
    pub service: String,
}

/// A Durable Object namespace as `OPNGW_BINDINGS` describes it (opngw ADR-0091).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribedObject {
    /// The binding's name.
    pub name: String,
    pub class_name: String,
    /// The isolate component that exports the class.
    pub component: String,
    /// The control plane's unique key, when it sent one: it follows the class's storage across
    /// a rename (Wrangler's `renamed_classes`, opngw ADR-0122), so it can differ from
    /// [`unique_key`] of the class's current name.
    pub unique_key: Option<String>,
}

/// The Durable Object namespaces of a workload's environment whose classes run in workerd, from
/// its `OPNGW_BINDINGS`; a namespace of a container component (`runtime: container`, opngw
/// ADR-0121) lives in its class host and is a binding of the proxy instead.
#[must_use]
pub fn described_objects(env: &BTreeMap<String, String>) -> Vec<DescribedObject> {
    env.get("OPNGW_BINDINGS")
        .and_then(|text| serde_json::from_str::<BTreeMap<String, Value>>(text).ok())
        .unwrap_or_default()
        .into_iter()
        .filter(|(_, value)| value.get("kind").and_then(Value::as_str) == Some(OBJECT_KIND))
        .filter(|(_, value)| value.get("runtime").and_then(Value::as_str) != Some("container"))
        .filter_map(|(name, value)| {
            let field = |key: &str| value.get(key).and_then(Value::as_str).map(str::to_owned);
            let object = DescribedObject {
                class_name: field("class_name")?,
                component: field("component")?,
                // The name in `env` (opngw ADR-0122).
                name: field("binding").unwrap_or(name),
                unique_key: field("unique_key").filter(|k| unique_key_text(k)),
            };
            (variable(&object.name) && class_name(&object.class_name)).then_some(object)
        })
        .collect()
}

/// The binding kind of Durable Object namespaces.
pub const OBJECT_KIND: &str = "durable_object";

/// A namespace's `uniqueKey` (one path component).
#[must_use]
pub fn unique_key(application: &str, environment: &str, class_name: &str) -> String {
    format!("{application}-{environment}-{class_name}")
}

/// Whether `key` can be a namespace's unique key (one path component).
fn unique_key_text(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 255
        && key != "."
        && key != ".."
        && key
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'$' || b == b'.')
}

/// Whether `name` can be a JavaScript class name.
fn class_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$')
}

impl Worker {
    /// Text bindings and bindings of a workload's variables: `OPNGW_` variables other than the
    /// bindings' description stay out, and a binding wins over a variable of the same name.
    #[must_use]
    pub fn environment(
        env: &BTreeMap<String, String>,
        secrets: BTreeMap<String, String>,
    ) -> (BTreeMap<String, String>, BTreeMap<String, String>) {
        let bindings: BTreeMap<String, String> = env
            .get("OPNGW_BINDINGS")
            .and_then(|text| serde_json::from_str::<BTreeMap<String, Value>>(text).ok())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(resource, value)| {
                let kind = value.get("kind")?.as_str()?.to_owned();
                // The name in `env` (opngw ADR-0122): the binding's, else the resource's; the
                // resource's name follows a newline when they differ (see `worker_service`).
                let alias = value
                    .get("binding")
                    .and_then(Value::as_str)
                    .filter(|b| variable(b))
                    .map(str::to_owned);
                let name = alias.clone().unwrap_or_else(|| resource.clone());
                if !variable(&name) {
                    return None;
                }
                let suffix = match &alias {
                    Some(a) if *a != resource => format!("\n{resource}"),
                    _ => String::new(),
                };
                let field = |key: &str| value.get(key).and_then(Value::as_str).unwrap_or_default();
                if kind == OBJECT_KIND {
                    // workerd's own namespaces, except those of class hosts: the proxy's
                    // (opngw ADR-0121), with what the bindings module makes ids of.
                    let (class, key) = (field("class_name"), field("unique_key"));
                    return (field("runtime") == "container"
                        && class_name(class)
                        && !key.is_empty())
                    .then(|| (name, format!("{OBJECT_KIND}\t{class}\t{key}{suffix}")));
                }
                if kind == "postgres" {
                    // A hyperdrive binding for drivers over workerd's sockets (opngw ADR-0121
                    // §11), with the application role's password.
                    let password = secrets.get(&password_variable(&resource));
                    let (database, user) = (field("database"), field("user"));
                    if let Some(password) = password
                        && !database.is_empty()
                        && !user.is_empty()
                    {
                        return Some((
                            name,
                            format!("postgres\t{database}\t{user}\t{password}{suffix}"),
                        ));
                    }
                }
                Some((name, format!("{kind}{suffix}")))
            })
            .collect();
        let text = env
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .chain(secrets)
            .filter(|(key, _)| {
                (!key.starts_with("OPNGW_") || PASSED.contains(&key.as_str()))
                    && !bindings.contains_key(key)
            })
            .collect();
        (text, bindings)
    }
}

/// `OPNGW_BINDING_<NAME>_PASSWORD` of a PostgreSQL binding (opngw ADR-0083).
fn password_variable(name: &str) -> String {
    format!(
        "OPNGW_BINDING_{}_PASSWORD",
        name.to_ascii_uppercase().replace('-', "_")
    )
}

/// The service a hyperdrive binding of the environment `network` connects through: its bindings
/// socket as plain TCP (the proxy recognises PostgreSQL there, opngw ADR-0121 §11).
fn postgres_service(network: &str) -> String {
    format!("opngw-postgres-{network}")
}

/// The binding names of a comma-separated list.
fn names(list: Option<&String>) -> Vec<String> {
    list.map_or_else(Vec::new, |v| {
        v.split(',')
            .map(str::trim)
            .filter(|n| variable(n))
            .map(str::to_owned)
            .collect()
    })
}

/// Whether `name` can be a JavaScript property and binding name.
fn variable(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Everything one isolate host serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Host {
    pub workers: Vec<Worker>,
    /// The host keeps Durable Objects in [`OBJECTS_DIR`] (an object host, opngw ADR-0091).
    pub objects: bool,
    /// V8 heap limit of each isolate in MiB (`--max-old-space-size`). With it the young generation
    /// is 1 MiB (`--max-semi-space-size=1`): it otherwise grows with the request rate in every
    /// isolate (opngw ADR-0086 addendum 2026-12-08).
    pub heap_mib: Option<u64>,
}

impl Host {
    /// Whether workerd has to run with `--experimental`: workerd 1.20261113.1 gates Worker Loader
    /// bindings behind it (opngw ADR-0135 §1), which dispatch namespaces use too (§2). Other
    /// hosts run without.
    #[must_use]
    pub fn experimental(&self) -> bool {
        self.workers
            .iter()
            .any(|w| !w.runtime.loaders.is_empty() || w.runtime.dispatch.is_some())
    }
}

/// Where a host's files, sockets and storage are, and what its isolates may reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    /// Directory of the isolates' static assets, one subdirectory per worker.
    pub assets_dir: String,
    /// Directory of the values of the isolates' Next.js caches to populate, one subdirectory
    /// per worker.
    pub populate_dir: String,
    /// Directory of the environments' bindings sockets ([`Worker::socket`] is relative to it);
    /// `None`: [`Worker::socket`] is the bindings endpoint's address (`127.0.0.1:<port>`).
    pub sockets_dir: Option<String>,
    /// Directory of the Durable Object storage of an object host.
    pub objects_dir: String,
    /// Address the isolates' sockets listen on (`*`, `127.0.0.1`).
    pub listen: String,
    /// The health socket's address; `None` leaves it out.
    pub health: Option<String>,
    /// Address classes the isolates reach outbound (`public`, `private`, `local`, …).
    pub outbound: Vec<String>,
}

impl Layout {
    /// A runner's isolate host container (opngw ADR-0086).
    #[must_use]
    pub fn container() -> Self {
        Self {
            assets_dir: format!("{CONFIG_DIR}/a"),
            populate_dir: format!("{CONFIG_DIR}/p"),
            sockets_dir: Some(SOCKETS_DIR.to_owned()),
            objects_dir: OBJECTS_DIR.to_owned(),
            listen: "*".to_owned(),
            health: Some(format!("*:{HEALTH_PORT}")),
            outbound: vec!["public".to_owned()],
        }
    }

    /// A developer's machine (`opngw dev`, opngw ADR-0124): files under `dir`, the bindings
    /// endpoint on loopback TCP, sockets on `127.0.0.1`, outbound calls to every address (as
    /// Wrangler's local runtime allows), no health socket.
    #[must_use]
    pub fn local(dir: &Path) -> Self {
        let dir = dir.to_string_lossy().replace('\\', "/");
        Self {
            assets_dir: format!("{dir}/assets"),
            populate_dir: format!("{dir}/populate"),
            sockets_dir: None,
            objects_dir: format!("{dir}/objects"),
            listen: "127.0.0.1".to_owned(),
            health: None,
            outbound: ["public", "private", "local", "network", "unix"]
                .map(str::to_owned)
                .to_vec(),
        }
    }

    /// The bindings endpoint of a worker's environment.
    fn bindings_address(&self, socket: &str) -> String {
        match &self.sockets_dir {
            Some(dir) => format!("unix:{dir}/{socket}"),
            None => socket.to_owned(),
        }
    }
}

impl Default for Layout {
    fn default() -> Self {
        Self::container()
    }
}

/// A Cap'n Proto text literal.
#[must_use]
pub fn quote(text: &str) -> String {
    let mut out = String::with_capacity(text.len() + 2);
    out.push('"');
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() && u32::from(c) < 0x80 => {
                let _ = write!(out, "\\x{:02x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// The name of an environment's bindings service.
fn bindings_service(network: &str) -> String {
    format!("opngw-bindings-{network}")
}

/// Tail worker of every isolate: writes its logs and exceptions as JSON lines named after the
/// isolate (`ctx.props.worker`), so the runner can attribute them; workerd's own structured log
/// lines don't name the worker.
const TAIL_WORKER: &str = "export default { tail(events, env, ctx) { const worker = ctx.props?.worker ?? null; for (const e of events) { for (const l of e.logs ?? []) console.log(JSON.stringify({ opngw_worker: worker, level: l.level, message: l.message })); for (const x of e.exceptions ?? []) console.log(JSON.stringify({ opngw_worker: worker, level: \"error\", message: `${x.name}: ${x.message}` })) } } }";
/// Name of the tail service.
pub const TAIL_SERVICE: &str = "opngw-tail";
/// The tail of an isolate with tail consumers (opngw ADR-0134): sends its trace events to the
/// consumers' `tail()` handlers through their service bindings.
const TAILS_WORKER: &str = include_str!("js/opngw-tails.js");

/// The service of a worker's tail consumers.
fn tails_service(worker: &str) -> String {
    format!("opngw-tails-{worker}")
}

/// A worker's tail consumers that are service bindings of its environment, with their resources
/// (opngw ADR-0134).
fn tail_consumers(worker: &Worker) -> Vec<(&str, &str)> {
    worker
        .runtime
        .tails
        .iter()
        .filter_map(|name| {
            let (name, described) = worker.bindings.get_key_value(name)?;
            let (kind, resource) = described
                .split_once('\n')
                .unwrap_or((described.as_str(), name.as_str()));
            (kind == "service").then_some((name.as_str(), resource))
        })
        .collect()
}

/// The service that passes a worker's trace events on to its tail consumers; none without.
fn tails_services(worker: &Worker) -> Vec<String> {
    let consumers = tail_consumers(worker);
    if consumers.is_empty() {
        return Vec::new();
    }
    let bindings: Vec<String> = consumers
        .iter()
        .map(|(name, resource)| {
            format!(
                "(name = {}, wrapped = (moduleName = {}, entrypoint = \"service\", innerBindings = [(name = \"rpc\", service = {}), (name = \"name\", text = {})]))",
                quote(name),
                quote(CLOUDFLARE_MODULE),
                quote(&bindings_service(&worker.network)),
                quote(resource)
            )
        })
        .collect();
    vec![format!(
        "(name = {}, worker = (modules = [(name = \"tails.js\", esModule = {})], compatibilityDate = {}, bindings = [{}]))",
        quote(&tails_service(&worker.name)),
        quote(TAILS_WORKER),
        quote(WORKERD_DATE),
        bindings.join(", ")
    )]
}

/// The Cache API of every isolate (`caches.default`, `caches.open`, opngw ADR-0122 §9): one
/// cache per environment in the host's memory, with Cloudflare's (Miniflare's) rules for what is
/// stored and for how long, ranges and conditional matches; see the module.
const CACHE_WORKER: &str = include_str!("js/opngw-cache.js");
/// Name of the cache service.
pub const CACHE_SERVICE: &str = "opngw-cache";

/// The entry module of an isolate whose main module is `main` (a checked module path).
#[must_use]
pub fn entry_module(main: &str, runtime: &Runtime) -> String {
    let specifier = serde_json::to_string(&format!("./{main}")).unwrap_or_default();
    let mut module = ENTRY_JS
        .replace("__MAIN__", &specifier)
        .replace("__OPNGW__", &runtime.entry_json());
    // Classes with a container (opngw ADR-0136 §2) are exported as subclasses whose objects get
    // `ctx.container`; the explicit export wins over the main module's `export *`.
    for class in runtime
        .containers
        .as_ref()
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|m| m.keys())
        .filter(|c| class_name(c))
    {
        let _ = writeln!(
            module,
            "export const {class} = containerClass(main[{name}], {name});",
            name = serde_json::to_string(class).unwrap_or_default()
        );
    }
    module
}

/// The assets worker of an isolate, with the build's manifest.
#[must_use]
pub fn assets_module(assets: &Value) -> String {
    ASSETS_JS.replace("__ASSETS__", &assets.to_string())
}

/// The services of an isolate's assets: the files (a read-only disk) and the worker.
fn assets_services(worker: &Worker, layout: &Layout) -> Vec<String> {
    let Some(assets) = &worker.runtime.assets else {
        return Vec::new();
    };
    vec![
        format!(
            "(name = {}, disk = (path = {}, writable = false))",
            quote(&assets_files_service(&worker.name)),
            quote(&format!("{}/{}", layout.assets_dir, worker.name))
        ),
        format!(
            "(name = {}, worker = (modules = [(name = \"assets.js\", esModule = {})], compatibilityDate = {}, bindings = [(name = \"FILES\", service = {})]))",
            quote(&assets_service(&worker.name)),
            quote(&assets_module(assets)),
            quote(WORKERD_DATE),
            quote(&assets_files_service(&worker.name))
        ),
    ]
}

/// The network services of an isolate's mTLS certificate bindings (opngw ADR-0122): the
/// internet as the worker reaches it, presenting the binding's client certificate.
fn mtls_services(worker: &Worker, layout: &Layout) -> Vec<String> {
    let allow: Vec<String> = layout.outbound.iter().map(|a| quote(a)).collect();
    worker
        .runtime
        .mtls
        .iter()
        .map(|(binding, (cert, key))| {
            format!(
                "(name = {}, network = (allow = [{}], tlsOptions = (keypair = (privateKey = {}, certificateChain = {}), trustBrowserCas = true)))",
                quote(&mtls_service(&worker.name, binding)),
                allow.join(", "),
                quote(key),
                quote(cert)
            )
        })
        .collect()
}

fn mtls_service(worker: &str, binding: &str) -> String {
    format!("opngw-mtls-{worker}-{binding}")
}

fn assets_service(worker: &str) -> String {
    format!("opngw-assets-{worker}")
}

fn assets_files_service(worker: &str) -> String {
    format!("opngw-assets-files-{worker}")
}

/// The binding through which the entry module reads the values of a Next.js cache to populate;
/// the entry module keeps it from the Worker's `env`.
pub const POPULATE_BINDING: &str = "OPNGW_POPULATE";

fn populate_service(worker: &str) -> String {
    format!("opngw-populate-{worker}")
}

/// The read-only disk with the values of a worker's Next.js cache to populate.
fn populate_services(worker: &Worker, layout: &Layout) -> Vec<String> {
    if worker.runtime.populate.is_none() {
        return Vec::new();
    }
    vec![format!(
        "(name = {}, disk = (path = {}, writable = false))",
        quote(&populate_service(&worker.name)),
        quote(&format!("{}/{}", layout.populate_dir, worker.name))
    )]
}

const HEALTH_WORKER: &str = "export default { fetch() { return new Response(\"ok\") } }";

/// A worker's modules in its config: the generated entry module first, which imports the main
/// module (opngw ADR-0087), then the bundle's modules.
fn worker_modules(worker: &Worker) -> Vec<String> {
    let main = worker
        .modules
        .first()
        .map_or(worker.isolate.main.as_str(), |m| m.name.as_str());
    std::iter::once(format!(
        "(name = {}, esModule = {})",
        quote(ENTRY_MODULE),
        quote(&entry_module(main, &worker.runtime))
    ))
    .chain(worker.modules.iter().map(|m| {
        format!(
            "(name = {}, {} = embed {})",
            quote(&m.name),
            m.kind.field(),
            quote(&format!("{}/{}", worker.dir, m.name))
        )
    }))
    .collect()
}

/// A worker's service in the host's config: its modules, text and bindings, its Durable Object
/// namespaces on the host's disk (`objects`: an object host), its outbound and tail.
#[allow(clippy::too_many_lines)] // one binding kind after the other
fn worker_service(worker: &Worker, objects: bool) -> String {
    let modules = worker_modules(worker);
    let mut bindings: Vec<String> = worker
        .text
        .iter()
        .map(|(k, v)| {
            // JSON values of `vars` (opngw ADR-0122), when they parse.
            if worker.runtime.json_vars.contains(k) && serde_json::from_str::<Value>(v).is_ok() {
                format!("(name = {}, json = {})", quote(k), quote(v))
            } else {
                format!("(name = {}, text = {})", quote(k), quote(v))
            }
        })
        .collect();
    if let Some(binding) = worker.runtime.assets_binding() {
        bindings.push(format!(
            "(name = {}, service = {})",
            quote(&binding),
            quote(&assets_service(&worker.name))
        ));
    }
    if worker.runtime.populate.is_some() {
        bindings.push(format!(
            "(name = {}, service = {})",
            quote(POPULATE_BINDING),
            quote(&populate_service(&worker.name))
        ));
    }
    for binding in worker.runtime.mtls.keys() {
        bindings.push(format!(
            "(name = {}, service = {})",
            quote(binding),
            quote(&mtls_service(&worker.name, binding))
        ));
    }
    for (name, described) in &worker.bindings {
        // Tail consumers are not in `env` (opngw ADR-0134).
        if worker.runtime.tails.contains(name) {
            continue;
        }
        // The resource's name follows a newline when `env` calls it otherwise (opngw ADR-0122).
        let (described, resource) = described
            .split_once('\n')
            .unwrap_or((described.as_str(), name.as_str()));
        // `kind`, or `durable_object\t<class>\t<unique key>` and
        // `postgres\t<database>\t<user>\t<password>` (opngw ADR-0121).
        let mut fields = described.split('\t');
        let kind = fields.next().unwrap_or_default();
        let extra: Vec<&str> = fields.collect();
        let mut inner = vec![
            format!(
                "(name = \"rpc\", service = {})",
                quote(&bindings_service(&worker.network))
            ),
            format!("(name = \"name\", text = {})", quote(resource)),
        ];
        match (kind, extra.as_slice()) {
            (OBJECT_KIND, [class, key]) => {
                inner.push(format!("(name = \"class_name\", text = {})", quote(class)));
                inner.push(format!("(name = \"unique_key\", text = {})", quote(key)));
            }
            ("postgres", [database, user, password]) => inner.push(format!(
                "(name = \"hyperdrive\", hyperdrive = (designator = {}, database = {}, user = {}, password = {}, scheme = \"postgresql\"))",
                quote(&postgres_service(&worker.network)),
                quote(database),
                quote(user),
                quote(password)
            )),
            _ => {}
        }
        bindings.push(format!(
            "(name = {}, wrapped = (moduleName = {}, entrypoint = {}, innerBindings = [{}]))",
            quote(name),
            quote(CLOUDFLARE_MODULE),
            quote(kind),
            inner.join(", ")
        ));
    }
    // Worker Loaders (opngw ADR-0135 §1): no `id`, so each binding keeps its own Workers.
    for loader in &worker.runtime.loaders {
        if !worker.bindings.contains_key(loader) && !worker.text.contains_key(loader) {
            bindings.push(format!("(name = {}, workerLoader = ())", quote(loader)));
        }
    }
    // Dispatch namespaces (opngw ADR-0135 §2): a loader of their own and the isolate's outbound
    // entrypoint, a real service stub the loaded user Workers get as `globalOutbound`.
    // Containers (opngw ADR-0136 §2): the bindings proxy, for `ctx.container`.
    if worker.runtime.containers.is_some() {
        bindings.push(format!(
            "(name = {}, service = {})",
            quote(CONTAINERS_RPC),
            quote(&bindings_service(&worker.network))
        ));
    }
    if worker.runtime.dispatch.is_some() {
        bindings.push(format!(
            "(name = {}, workerLoader = ())",
            quote(DISPATCH_LOADER)
        ));
        bindings.push(format!(
            "(name = {}, service = (name = {}, entrypoint = {}))",
            quote(DISPATCH_OUTBOUND),
            quote(&worker.name),
            quote(DISPATCH_ENTRYPOINT)
        ));
    }
    for object in &worker.objects {
        bindings.push(format!(
            "(name = {}, durableObjectNamespace = (className = {}, serviceName = {}))",
            quote(&object.name),
            quote(&object.class_name),
            quote(&object.service)
        ));
    }
    let flags: Vec<String> = worker.isolate.flags().map(quote).collect();
    // Durable Object namespaces it defines, SQLite-backed, on the host's disk (ADR-0091).
    let objects = if worker.namespaces.is_empty() || !objects {
        String::new()
    } else {
        let namespaces: Vec<String> = worker
            .namespaces
            .iter()
            .map(|n| {
                format!(
                    "(className = {}, uniqueKey = {}, enableSql = true)",
                    quote(&n.class_name),
                    quote(&n.unique_key)
                )
            })
            .collect();
        format!(
            ", durableObjectNamespaces = [{}], durableObjectStorage = (localDisk = {})",
            namespaces.join(", "),
            quote(OBJECTS_SERVICE)
        )
    };
    // The runner's log tail, then the tail consumers' (opngw ADR-0134).
    let consumers = tail_consumers(worker);
    let tails = if consumers.is_empty() {
        String::new()
    } else {
        format!(
            ", (name = {}, props = (json = {}))",
            quote(&tails_service(&worker.name)),
            quote(
                &serde_json::json!({
                    "consumers": consumers.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
                    "script": worker.runtime.script,
                })
                .to_string()
            )
        )
    };
    format!(
        "(name = {}, worker = (modules = [{}], compatibilityDate = {}, compatibilityFlags = [{}], bindings = [{}], globalOutbound = \"internet\", cacheApiOutbound = (name = {}, props = (json = {})){objects}, tails = [(name = {}, props = (json = {})){tails}]))",
        quote(&worker.name),
        modules.join(", "),
        quote(worker.isolate.date()),
        flags.join(", "),
        bindings.join(", "),
        quote(CACHE_SERVICE),
        quote(&serde_json::json!({ "partition": worker.network }).to_string()),
        quote(TAIL_SERVICE),
        quote(&serde_json::json!({ "worker": worker.name }).to_string())
    )
}

/// The host's config in a runner's container ([`Layout::container`]). Every worker reaches the
/// internet's public addresses only (no private network, no Unix sockets) and its environment's
/// bindings through the wrapped module.
#[must_use]
pub fn render(host: &Host) -> String {
    render_with(host, &Layout::container())
}

/// The host's config in `layout`.
#[must_use]
pub fn render_with(host: &Host, layout: &Layout) -> String {
    let allow: Vec<String> = layout.outbound.iter().map(|a| quote(a)).collect();
    let mut services = vec![format!(
        "(name = \"internet\", network = (allow = [{}], tlsOptions = (trustBrowserCas = true)))",
        allow.join(", ")
    )];
    if layout.health.is_some() {
        services.push(format!(
            "(name = \"opngw-health\", worker = (modules = [(name = \"health.js\", esModule = {})], compatibilityDate = {}))",
            quote(HEALTH_WORKER),
            quote(OLDEST_DATE)
        ));
    }
    services.push(
        format!(
            "(name = {}, worker = (modules = [(name = \"tail.js\", esModule = {})], compatibilityDate = {}))",
            quote(TAIL_SERVICE),
            quote(TAIL_WORKER),
            quote(WORKERD_DATE)
        ),
    );
    services.push(format!(
        "(name = {}, worker = (modules = [(name = \"cache.js\", esModule = {})], compatibilityDate = {}))",
        quote(CACHE_SERVICE),
        quote(CACHE_WORKER),
        quote(OLDEST_DATE)
    ));
    let mut networks: Vec<(&str, &str)> = host
        .workers
        .iter()
        .filter(|w| !w.bindings.is_empty() || w.runtime.containers.is_some())
        .map(|w| (w.network.as_str(), w.socket.as_str()))
        .collect();
    networks.sort_unstable();
    networks.dedup();
    for (network, socket) in &networks {
        services.push(format!(
            "(name = {}, external = (address = {}, http = ()))",
            quote(&bindings_service(network)),
            quote(&layout.bindings_address(socket))
        ));
        let postgres = host.workers.iter().any(|w| {
            &w.network == network && w.bindings.values().any(|k| k.starts_with("postgres\t"))
        });
        if postgres {
            services.push(format!(
                "(name = {}, external = (address = {}, tcp = ()))",
                quote(&postgres_service(network)),
                quote(&layout.bindings_address(socket))
            ));
        }
    }
    if host.objects {
        services.push(format!(
            "(name = {}, disk = (path = {}, writable = true))",
            quote(OBJECTS_SERVICE),
            quote(&layout.objects_dir)
        ));
    }
    let mut sockets: Vec<String> = layout
        .health
        .iter()
        .map(|address| {
            format!(
                "(name = \"opngw-health\", address = {}, http = (), service = \"opngw-health\")",
                quote(address)
            )
        })
        .collect();
    for worker in &host.workers {
        services.extend(assets_services(worker, layout));
        services.extend(populate_services(worker, layout));
        services.extend(mtls_services(worker, layout));
        services.extend(tails_services(worker));
        services.push(worker_service(worker, host.objects));
        sockets.push(format!(
            "(name = {}, address = {}, http = (), service = {})",
            quote(&worker.name),
            quote(&format!("{}:{}", layout.listen, worker.port)),
            quote(&worker.name)
        ));
    }
    let extensions = if networks.is_empty() {
        String::new()
    } else {
        format!(
            "  extensions = [(modules = [(name = {}, internal = true, esModule = embed {}), (name = {}, internal = true, esModule = embed {})])],\n",
            quote(BINDINGS_MODULE),
            quote(BINDINGS_FILE),
            quote(CLOUDFLARE_MODULE),
            quote(CLOUDFLARE_FILE)
        )
    };
    format!(
        "# Generated by opngw (opngw ADR-0086).\nusing Workerd = import \"/workerd/workerd.capnp\";\n\nconst config :Workerd.Config = (\n  services = [\n    {}\n  ],\n  sockets = [\n    {}\n  ],\n{extensions}{v8}  logging = (structuredLogging = true),\n);\n",
        services.join(",\n    "),
        sockets.join(",\n    "),
        v8 = host.heap_mib.map_or_else(String::new, |mib| format!(
            "  v8Flags = [\"--max-old-space-size={mib}\", \"--max-semi-space-size=1\"],\n"
        ))
    )
}

/// Lowercase hex.
#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

/// One log line of an isolate, from the host's stdout: the tail worker's JSON for `workload`.
#[must_use]
pub fn log_line(line: &str, workload: &str) -> Option<(bool, String)> {
    let outer: Value = serde_json::from_str(line.trim()).ok()?;
    let inner: Value = serde_json::from_str(outer.get("message")?.as_str()?).ok()?;
    if inner.get("opngw_worker")?.as_str()? != workload {
        return None;
    }
    let error = matches!(
        inner.get("level").and_then(Value::as_str),
        Some("error" | "warn")
    );
    let text = match inner.get("message")? {
        Value::Array(parts) => parts
            .iter()
            .map(|p| match p {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .collect::<Vec<_>>()
            .join(" "),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    Some((error, text))
}

#[cfg(test)]
mod tests;
