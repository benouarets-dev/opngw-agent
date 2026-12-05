//! Quick actions (opngw ADR-0130 §5), Cloudflare Browser Run's REST actions behind the binding:
//! a short-lived session of the tenant renders `url` or `html` and answers content, a
//! screenshot, a PDF, Markdown, links, scraped elements, the accessibility tree or a snapshot of
//! several, in Cloudflare's envelope or as bytes.

use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine as _;
use bytes::Bytes;
use hyper::Response;
use hyper::header::CONTENT_TYPE;
use serde_json::{Map, Value, json};

use super::cdp::Cdp;
use super::{Body, CloseReason, Limits, Pool, full};

/// The in-page helpers.
const PAGE: &str = include_str!("page.js");
/// Cloudflare's upper bounds.
const MAX_GOTO: u64 = 60_000;
const MAX_WAIT: u64 = 120_000;
const DEFAULT_GOTO: u64 = 30_000;
const DEFAULT_ACTION: u64 = 60_000;
/// One CDP command.
const COMMAND: Duration = Duration::from_secs(60);

/// Fields every action takes.
const COMMON: &[&str] = &[
    "url",
    "html",
    "actionTimeout",
    "gotoOptions",
    "waitForSelector",
    "waitForTimeout",
    "viewport",
    "userAgent",
    "setExtraHTTPHeaders",
    "setJavaScriptEnabled",
    "emulateMediaType",
    "cookies",
    "authenticate",
    "rejectResourceTypes",
    "allowResourceTypes",
    "rejectRequestPattern",
    "allowRequestPattern",
    "addScriptTag",
    "addStyleTag",
    "bestAttempt",
];

/// A failed action: HTTP status, Cloudflare's numeric code and the message.
#[derive(Debug)]
struct Failed(u16, u32, String);

impl Failed {
    fn invalid(message: impl Into<String>) -> Self {
        Self(400, 2000, message.into())
    }
}

/// `{"success": false, "errors": [{"code", "message"}]}`.
pub(super) fn failure(status: u16, code: u32, message: &str) -> Response<Body> {
    super::json_answer(
        status,
        &json!({ "success": false, "errors": [{ "code": code, "message": message }] }),
    )
}

/// Runs `action` with Cloudflare's `body` for the tenant.
pub(super) async fn run(
    pool: &Arc<Pool>,
    limits: &Limits,
    action: &str,
    body: &[u8],
) -> Response<Body> {
    let started = Instant::now();
    let answer = attempt(pool, limits, action, body).await;
    let used = started.elapsed().as_millis().to_string();
    let mut response = match answer {
        Ok(response) => response,
        Err(Failed(status, code, message)) => {
            let mut response = failure(status, code, &message);
            if status == 429 {
                let wait = message
                    .rsplit_once("retry in ")
                    .and_then(|(_, s)| s.trim_end_matches(" s").parse::<u64>().ok())
                    .unwrap_or(60);
                if let Ok(value) = wait.to_string().parse() {
                    response.headers_mut().insert("retry-after", value);
                }
            }
            response
        }
    };
    if let Ok(value) = used.parse() {
        response.headers_mut().insert("x-browser-ms-used", value);
    }
    response
}

async fn attempt(
    pool: &Arc<Pool>,
    limits: &Limits,
    action: &str,
    body: &[u8],
) -> Result<Response<Body>, Failed> {
    let specific: &[&str] = match action {
        "content" | "markdown" | "accessibilityTree" => &[],
        "screenshot" => &["screenshotOptions", "selector", "scrollPage"],
        "pdf" => &["pdfOptions"],
        "links" => &["visibleLinksOnly", "excludeExternalLinks"],
        "scrape" => &["elements"],
        "snapshot" => &[
            "formats",
            "screenshotOptions",
            "selector",
            "scrollPage",
            "pdfOptions",
            "visibleLinksOnly",
            "excludeExternalLinks",
            "elements",
        ],
        "json" => {
            return Err(Failed(
                501,
                2003,
                "json needs Workers AI, which opngw does not run yet (ROADMAP M30)".into(),
            ));
        }
        "crawl" => {
            return Err(Failed(
                404,
                2000,
                "crawl is a REST API of Cloudflare's account, not a quick action of the binding"
                    .into(),
            ));
        }
        _ => return Err(Failed(404, 2000, format!("unknown action {action}"))),
    };
    let options: Map<String, Value> = serde_json::from_slice(body)
        .map_err(|e| Failed::invalid(format!("the body is not a JSON object: {e}")))?;
    for key in options.keys() {
        if !COMMON.contains(&key.as_str()) && !specific.contains(&key.as_str()) {
            return Err(Failed::invalid(format!("Unrecognized key: {key}")));
        }
    }
    match (options.get("url"), options.get("html")) {
        (Some(Value::String(_)), None) | (None, Some(Value::String(_))) => {}
        _ => return Err(Failed::invalid("give exactly one of url or html")),
    }
    let formats = formats(action, &options)?;
    if formats.contains(&"json") {
        return Err(Failed(
            501,
            2003,
            "json needs Workers AI, which opngw does not run yet (ROADMAP M30)".into(),
        ));
    }
    let action_timeout = number(&options, "actionTimeout", DEFAULT_ACTION, MAX_WAIT)?;
    if let Err(wait) = pool.count_quick(limits) {
        return Err(Failed(
            429,
            2001,
            format!("Rate limit exceeded, retry in {wait} s"),
        ));
    }
    pool.reserve(limits)
        .map_err(|_| Failed(429, 2001, "Rate limit exceeded, retry in 5 s".into()))?;
    let session = pool
        .open(&limits.tenant, Duration::from_secs(600))
        .await
        .map_err(|f| Failed(503, 2002, f.message))?;
    let result = tokio::time::timeout(
        Duration::from_millis(action_timeout),
        render(&session, &options, &formats),
    )
    .await;
    pool.close(&session, CloseReason::Normal).await;
    let (results, meta) = match result {
        Ok(Ok(done)) => done,
        Ok(Err(failed)) => return Err(failed),
        Err(_) => {
            return Err(Failed(
                504,
                2002,
                format!("the action did not finish within actionTimeout ({action_timeout} ms)"),
            ));
        }
    };
    Ok(answer(action, results, &meta))
}

/// The formats a request renders: one for an action, several for `snapshot`.
fn formats(action: &str, options: &Map<String, Value>) -> Result<Vec<&'static str>, Failed> {
    const ALL: &[&str] = &[
        "content",
        "screenshot",
        "markdown",
        "accessibilityTree",
        "pdf",
        "links",
        "scrape",
        "json",
    ];
    if action != "snapshot" {
        return Ok(ALL.iter().copied().filter(|f| *f == action).collect());
    }
    let Some(list) = options.get("formats") else {
        return Ok(vec!["content", "screenshot"]);
    };
    let list = list
        .as_array()
        .ok_or_else(|| Failed::invalid("formats must be an array"))?;
    let mut out = Vec::new();
    for item in list {
        let name = item.as_str().unwrap_or_default();
        let found = ALL
            .iter()
            .find(|f| **f == name)
            .ok_or_else(|| Failed::invalid(format!("unknown format {name}")))?;
        if !out.contains(found) {
            out.push(*found);
        }
    }
    if out.len() < 2 {
        return Err(Failed::invalid("formats needs at least two entries"));
    }
    Ok(out)
}

fn number(options: &Map<String, Value>, key: &str, default: u64, max: u64) -> Result<u64, Failed> {
    match options.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .filter(|n| *n <= max)
            .ok_or_else(|| Failed::invalid(format!("{key} must be a number up to {max}"))),
    }
}

/// What an action produced.
enum Output {
    Json(Value),
    Bytes(Vec<u8>, &'static str),
}

/// Cloudflare's answer: bytes for a screenshot or a PDF, the envelope otherwise.
fn answer(action: &str, mut results: Vec<(&'static str, Output)>, meta: &Value) -> Response<Body> {
    if action != "snapshot"
        && matches!(results.last(), Some((_, Output::Bytes(..))))
        && let Some((_, Output::Bytes(bytes, content_type))) = results.pop()
    {
        return Response::builder()
            .status(200)
            .header(CONTENT_TYPE, content_type)
            .body(full(Bytes::from(bytes)))
            .unwrap_or_else(|_| failure(500, 2002, "cannot answer"));
    }
    let value = |output: Output| match output {
        Output::Json(value) => value,
        Output::Bytes(bytes, _) => json!(base64::engine::general_purpose::STANDARD.encode(bytes)),
    };
    let result = if action == "snapshot" {
        Value::Object(
            results
                .into_iter()
                .map(|(name, output)| (name.to_owned(), value(output)))
                .collect(),
        )
    } else {
        results
            .pop()
            .map_or(Value::Null, |(_, output)| value(output))
    };
    super::json_answer(
        200,
        &json!({ "success": true, "result": result, "meta": meta, "errors": [] }),
    )
}

/// A page of the session, prepared and loaded as the options say.
struct Page {
    cdp: Cdp,
    session: String,
}

impl Page {
    async fn call(&self, method: &str, params: Value) -> Result<Value, Failed> {
        self.cdp
            .call(Some(&self.session), method, params, COMMAND)
            .await
            .map_err(|e| Failed(422, 2002, e))
    }

    /// Calls a helper of page.js: `name(args…)`.
    async fn helper(&self, call: &str) -> Result<Value, Failed> {
        let answer = self
            .call(
                "Runtime.evaluate",
                json!({
                    "expression": format!("({PAGE}).{call}"),
                    "returnByValue": true,
                    "awaitPromise": true,
                }),
            )
            .await?;
        if let Some(exception) = answer.get("exceptionDetails") {
            return Err(Failed(
                422,
                2002,
                format!(
                    "the page threw: {}",
                    exception["exception"]["description"]
                        .as_str()
                        .or_else(|| exception["text"].as_str())
                        .unwrap_or("an exception")
                ),
            ));
        }
        Ok(answer["result"]["value"].clone())
    }
}

async fn render(
    session: &super::Session,
    options: &Map<String, Value>,
    formats: &[&'static str],
) -> Result<(Vec<(&'static str, Output)>, Value), Failed> {
    let cdp = Cdp::connect(session.address, &session.ws_path)
        .await
        .map_err(|e| Failed(503, 2002, e))?;
    let target = cdp
        .call(
            None,
            "Target.createTarget",
            json!({ "url": "about:blank" }),
            COMMAND,
        )
        .await
        .map_err(|e| Failed(503, 2002, e))?;
    let attached = cdp
        .call(
            None,
            "Target.attachToTarget",
            json!({ "targetId": target["targetId"], "flatten": true }),
            COMMAND,
        )
        .await
        .map_err(|e| Failed(503, 2002, e))?;
    let page = Page {
        cdp,
        session: attached["sessionId"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
    };
    let mut events = page.cdp.events();
    page.call("Page.enable", json!({})).await?;
    page.call("Page.setLifecycleEventsEnabled", json!({ "enabled": true }))
        .await?;
    page.call("Network.enable", json!({})).await?;
    prepare(&page, options).await?;
    let meta = load(&page, options, &mut events).await?;
    let mut results = Vec::new();
    for format in formats {
        results.push((*format, produce(&page, format, options).await?));
    }
    Ok((results, meta))
}

/// Viewport, user agent, headers, JavaScript, media type, cookies and request filters.
async fn prepare(page: &Page, options: &Map<String, Value>) -> Result<(), Failed> {
    let viewport = options
        .get("viewport")
        .cloned()
        .unwrap_or_else(|| json!({}));
    page.call(
        "Emulation.setDeviceMetricsOverride",
        json!({
            "width": viewport["width"].as_u64().unwrap_or(1920),
            "height": viewport["height"].as_u64().unwrap_or(1080),
            "deviceScaleFactor": viewport["deviceScaleFactor"].as_f64().unwrap_or(1.0),
            "mobile": viewport["isMobile"].as_bool().unwrap_or(false),
            "screenOrientation": if viewport["isLandscape"].as_bool().unwrap_or(false) {
                json!({ "type": "landscapePrimary", "angle": 90 })
            } else {
                json!({ "type": "portraitPrimary", "angle": 0 })
            },
        }),
    )
    .await?;
    if viewport["hasTouch"].as_bool().unwrap_or(false) {
        page.call(
            "Emulation.setTouchEmulationEnabled",
            json!({ "enabled": true }),
        )
        .await?;
    }
    if let Some(agent) = options.get("userAgent").and_then(Value::as_str) {
        page.call(
            "Network.setUserAgentOverride",
            json!({ "userAgent": agent }),
        )
        .await?;
    }
    if let Some(headers) = options.get("setExtraHTTPHeaders") {
        page.call("Network.setExtraHTTPHeaders", json!({ "headers": headers }))
            .await?;
    }
    if options.get("setJavaScriptEnabled") == Some(&Value::Bool(false)) {
        page.call(
            "Emulation.setScriptExecutionDisabled",
            json!({ "value": true }),
        )
        .await?;
    }
    if let Some(media) = options.get("emulateMediaType").and_then(Value::as_str) {
        page.call("Emulation.setEmulatedMedia", json!({ "media": media }))
            .await?;
    }
    if let Some(cookies) = options.get("cookies").and_then(Value::as_array) {
        let url = options.get("url").and_then(Value::as_str);
        let cookies: Vec<Value> = cookies
            .iter()
            .map(|c| {
                let mut c = c.clone();
                if c.get("url").is_none()
                    && c.get("domain").is_none()
                    && let Some(url) = url
                {
                    c["url"] = json!(url);
                }
                c
            })
            .collect();
        page.call("Network.setCookies", json!({ "cookies": cookies }))
            .await?;
    }
    intercept(page, options).await
}

/// Request filters and HTTP authentication through the Fetch domain.
#[allow(clippy::too_many_lines)] // the filters and the event loop that applies them
async fn intercept(page: &Page, options: &Map<String, Value>) -> Result<(), Failed> {
    let types = |key: &str| -> Vec<String> {
        options
            .get(key)
            .and_then(Value::as_array)
            .map_or_else(Vec::new, |a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_ascii_lowercase)
                    .collect()
            })
    };
    let pattern = |key: &str| -> Result<Vec<regex::Regex>, Failed> {
        let list = match options.get(key) {
            None => return Ok(Vec::new()),
            Some(Value::String(one)) => vec![one.clone()],
            Some(Value::Array(many)) => many
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect(),
            Some(_) => {
                return Err(Failed::invalid(format!(
                    "{key} must be a string or an array"
                )));
            }
        };
        list.iter()
            .map(|p| {
                regex::Regex::new(p.trim_matches('/'))
                    .map_err(|e| Failed::invalid(format!("{key}: {e}")))
            })
            .collect()
    };
    let (reject_types, allow_types) = (types("rejectResourceTypes"), types("allowResourceTypes"));
    let (reject, allow) = (
        pattern("rejectRequestPattern")?,
        pattern("allowRequestPattern")?,
    );
    let credentials = options.get("authenticate").cloned();
    if reject_types.is_empty()
        && allow_types.is_empty()
        && reject.is_empty()
        && allow.is_empty()
        && credentials.is_none()
    {
        return Ok(());
    }
    if let Some(c) = &credentials
        && (c["username"].as_str().unwrap_or_default().is_empty()
            || c["password"].as_str().unwrap_or_default().is_empty())
    {
        return Err(Failed::invalid(
            "authenticate needs a username and a password",
        ));
    }
    let mut events = page.cdp.events();
    page.call(
        "Fetch.enable",
        json!({ "patterns": [{ "urlPattern": "*" }], "handleAuthRequests": credentials.is_some() }),
    )
    .await?;
    let (cdp, session) = (page.cdp.clone(), page.session.clone());
    tokio::spawn(async move {
        while let Ok(event) = events.recv().await {
            if event["sessionId"].as_str() != Some(session.as_str()) {
                continue;
            }
            let params = &event["params"];
            let request = params["requestId"].clone();
            let (method, answer) = match event["method"].as_str() {
                Some("Fetch.requestPaused") => {
                    let kind = params["resourceType"]
                        .as_str()
                        .unwrap_or("other")
                        .to_ascii_lowercase();
                    let url = params["request"]["url"].as_str().unwrap_or_default();
                    let refused = reject_types.contains(&kind)
                        || reject.iter().any(|r| r.is_match(url))
                        || (!allow_types.is_empty() && !allow_types.contains(&kind))
                        || (!allow.is_empty() && !allow.iter().any(|r| r.is_match(url)));
                    if refused {
                        (
                            "Fetch.failRequest",
                            json!({ "requestId": request, "errorReason": "BlockedByClient" }),
                        )
                    } else {
                        ("Fetch.continueRequest", json!({ "requestId": request }))
                    }
                }
                Some("Fetch.authRequired") => {
                    let c = credentials.clone().unwrap_or_default();
                    (
                        "Fetch.continueWithAuth",
                        json!({
                            "requestId": request,
                            "authChallengeResponse": {
                                "response": "ProvideCredentials",
                                "username": c["username"],
                                "password": c["password"],
                            },
                        }),
                    )
                }
                _ => continue,
            };
            let _ = cdp.call(Some(&session), method, answer, COMMAND).await;
        }
    });
    Ok(())
}

/// Loads the page and waits as asked; answers `meta` (status, title, final URL).
#[allow(clippy::too_many_lines)] // navigation, tags and waits in order
async fn load(
    page: &Page,
    options: &Map<String, Value>,
    events: &mut tokio::sync::broadcast::Receiver<Value>,
) -> Result<Value, Failed> {
    let goto = options
        .get("gotoOptions")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let timeout = match goto.get("timeout") {
        None => DEFAULT_GOTO,
        Some(t) => t.as_u64().filter(|t| *t <= MAX_GOTO).ok_or_else(|| {
            Failed::invalid(format!("gotoOptions.timeout must be up to {MAX_GOTO}"))
        })?,
    };
    let wait_until: Vec<String> = match goto.get("waitUntil") {
        None => vec!["load".into()],
        Some(Value::String(one)) => vec![one.clone()],
        Some(Value::Array(many)) => many
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect(),
        Some(_) => return Err(Failed::invalid("gotoOptions.waitUntil is not valid")),
    };
    let lifecycle: Vec<&str> = wait_until
        .iter()
        .map(|w| match w.as_str() {
            "load" => Ok("load"),
            "domcontentloaded" => Ok("DOMContentLoaded"),
            "networkidle0" => Ok("networkIdle"),
            "networkidle2" => Ok("networkAlmostIdle"),
            other => Err(Failed::invalid(format!("unknown waitUntil {other}"))),
        })
        .collect::<Result<_, _>>()?;
    let best_attempt = options.get("bestAttempt") == Some(&Value::Bool(true));
    let frame = page.call("Page.getFrameTree", json!({})).await?["frameTree"]["frame"]["id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let mut status = Value::Null;
    if let Some(url) = options.get("url").and_then(Value::as_str) {
        let mut params = json!({ "url": url });
        if let Some(referer) = goto.get("referer") {
            params["referrer"] = referer.clone();
        }
        if let Some(policy) = goto.get("referrerPolicy") {
            params["referrerPolicy"] = policy.clone();
        }
        let navigated = page.call("Page.navigate", params).await?;
        if let Some(error) = navigated.get("errorText").and_then(Value::as_str) {
            return Err(Failed(422, 2002, format!("the page did not load: {error}")));
        }
        let loader = navigated["loaderId"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let waited = tokio::time::timeout(Duration::from_millis(timeout), async {
            let mut seen: Vec<String> = Vec::new();
            while let Ok(event) = events.recv().await {
                if event["sessionId"].as_str() != Some(page.session.as_str()) {
                    continue;
                }
                let params = &event["params"];
                match event["method"].as_str() {
                    Some("Network.responseReceived")
                        if params["loaderId"].as_str() == Some(loader.as_str())
                            && params["type"].as_str() == Some("Document")
                            && status.is_null() =>
                    {
                        status = params["response"]["status"].clone();
                    }
                    Some("Page.lifecycleEvent")
                        if params["frameId"].as_str() == Some(frame.as_str())
                            && params["loaderId"].as_str() == Some(loader.as_str()) =>
                    {
                        seen.push(params["name"].as_str().unwrap_or_default().to_owned());
                        if lifecycle.iter().all(|l| seen.iter().any(|s| s == l)) {
                            return;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await;
        if waited.is_err() && !best_attempt {
            return Err(Failed(
                422,
                2002,
                format!("Navigation timeout of {timeout} ms exceeded"),
            ));
        }
    } else if let Some(html) = options.get("html").and_then(Value::as_str) {
        page.call(
            "Page.setDocumentContent",
            json!({ "frameId": frame, "html": html }),
        )
        .await?;
        status = json!(200);
    }
    let scripts = options
        .get("addScriptTag")
        .cloned()
        .unwrap_or_else(|| json!([]));
    let styles = options
        .get("addStyleTag")
        .cloned()
        .unwrap_or_else(|| json!([]));
    if scripts.as_array().is_some_and(|a| !a.is_empty())
        || styles.as_array().is_some_and(|a| !a.is_empty())
    {
        page.helper(&format!("tags({scripts}, {styles})")).await?;
    }
    if let Some(wait) = options.get("waitForSelector") {
        let selector = wait["selector"]
            .as_str()
            .ok_or_else(|| Failed::invalid("waitForSelector.selector is missing"))?;
        let limit = match wait.get("timeout") {
            None => DEFAULT_GOTO,
            Some(t) => t.as_u64().filter(|t| *t <= MAX_WAIT).ok_or_else(|| {
                Failed::invalid(format!("waitForSelector.timeout must be up to {MAX_WAIT}"))
            })?,
        };
        let call = format!(
            "matches({}, {}, {})",
            json!(selector),
            wait["visible"].as_bool().unwrap_or(false),
            wait["hidden"].as_bool().unwrap_or(false)
        );
        let deadline = Instant::now() + Duration::from_millis(limit);
        loop {
            if page.helper(&call).await? == Value::Bool(true) {
                break;
            }
            if Instant::now() >= deadline {
                if best_attempt {
                    break;
                }
                return Err(Failed(
                    422,
                    2002,
                    format!("Waiting for selector `{selector}` failed: {limit} ms exceeded"),
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    if options.contains_key("waitForTimeout") {
        let ms = number(options, "waitForTimeout", 0, MAX_WAIT)?;
        tokio::time::sleep(Duration::from_millis(ms)).await;
    }
    let title = page
        .helper("content() && document.title")
        .await
        .unwrap_or_default();
    let url = page
        .helper("content() && location.href")
        .await
        .unwrap_or_default();
    Ok(json!({ "status": status, "title": title, "finalUrl": url }))
}

/// One format of a loaded page.
async fn produce(
    page: &Page,
    format: &str,
    options: &Map<String, Value>,
) -> Result<Output, Failed> {
    Ok(match format {
        "content" => Output::Json(page.helper("content()").await?),
        "markdown" => Output::Json(page.helper("markdown()").await?),
        "links" => Output::Json(
            page.helper(&format!(
                "links({}, {})",
                options.get("visibleLinksOnly") == Some(&Value::Bool(true)),
                options.get("excludeExternalLinks") == Some(&Value::Bool(true))
            ))
            .await?,
        ),
        "scrape" => {
            let selectors: Vec<String> = options
                .get("elements")
                .and_then(Value::as_array)
                .map_or_else(Vec::new, |list| {
                    list.iter()
                        .filter_map(|e| e["selector"].as_str().map(str::to_owned))
                        .collect()
                });
            if selectors.is_empty() {
                return Err(Failed::invalid("elements needs at least one selector"));
            }
            Output::Json(
                page.helper(&format!("scrape({})", json!(selectors)))
                    .await?,
            )
        }
        "accessibilityTree" => {
            let tree = page.call("Accessibility.getFullAXTree", json!({})).await?;
            Output::Json(accessibility(&tree["nodes"]))
        }
        "screenshot" => screenshot(page, options).await?,
        "pdf" => pdf(page, options).await?,
        _ => return Err(Failed::invalid(format!("unknown format {format}"))),
    })
}

async fn screenshot(page: &Page, options: &Map<String, Value>) -> Result<Output, Failed> {
    let o = options
        .get("screenshotOptions")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let format = o["type"].as_str().unwrap_or("png");
    let content_type = match format {
        "png" => "image/png",
        "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        _ => {
            return Err(Failed::invalid(
                "screenshotOptions.type is png, jpeg or webp",
            ));
        }
    };
    if o.get("quality").is_some() && format == "png" {
        return Err(Failed::invalid(
            "screenshotOptions.quality is not supported for png",
        ));
    }
    if options.get("scrollPage") == Some(&Value::Bool(true)) {
        page.helper("scroll()").await?;
    }
    let mut params = json!({ "format": format, "fromSurface": true });
    if let Some(quality) = o.get("quality") {
        params["quality"] = quality.clone();
    }
    if o["omitBackground"].as_bool().unwrap_or(false) {
        page.call(
            "Emulation.setDefaultBackgroundColorOverride",
            json!({ "color": { "r": 0, "g": 0, "b": 0, "a": 0 } }),
        )
        .await?;
    }
    let clip = if let Some(selector) = options.get("selector").and_then(Value::as_str) {
        let found = page.helper(&format!("box({})", json!(selector))).await?;
        if found.is_null() {
            return Err(Failed(422, 2002, format!("no element matches {selector}")));
        }
        Some(found)
    } else if o["fullPage"].as_bool().unwrap_or(false) {
        let size = page.helper("size()").await?;
        Some(json!({ "x": 0, "y": 0, "width": size["width"], "height": size["height"] }))
    } else {
        o.get("clip").cloned()
    };
    if let Some(mut clip) = clip {
        clip["scale"] = json!(1);
        params["clip"] = clip;
        params["captureBeyondViewport"] = json!(true);
    }
    if let Some(beyond) = o.get("captureBeyondViewport") {
        params["captureBeyondViewport"] = beyond.clone();
    }
    let shot = page.call("Page.captureScreenshot", params).await?;
    decode(&shot["data"]).map(|bytes| Output::Bytes(bytes, content_type))
}

async fn pdf(page: &Page, options: &Map<String, Value>) -> Result<Output, Failed> {
    let o = options
        .get("pdfOptions")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let (mut width, mut height) = paper(o["format"].as_str().unwrap_or("letter"))
        .ok_or_else(|| Failed::invalid("pdfOptions.format is not a known paper format"))?;
    if let Some(w) = o.get("width") {
        width = inches(w).ok_or_else(|| Failed::invalid("pdfOptions.width is not valid"))?;
    }
    if let Some(h) = o.get("height") {
        height = inches(h).ok_or_else(|| Failed::invalid("pdfOptions.height is not valid"))?;
    }
    let margin = |side: &str| o["margin"].get(side).and_then(inches).unwrap_or(0.0);
    let mut params = json!({
        "landscape": o["landscape"].as_bool().unwrap_or(false),
        "displayHeaderFooter": o["displayHeaderFooter"].as_bool().unwrap_or(false),
        "headerTemplate": o["headerTemplate"].as_str().unwrap_or(""),
        "footerTemplate": o["footerTemplate"].as_str().unwrap_or(""),
        "printBackground": o["printBackground"].as_bool().unwrap_or(false),
        "scale": o["scale"].as_f64().unwrap_or(1.0),
        "paperWidth": width,
        "paperHeight": height,
        "marginTop": margin("top"),
        "marginBottom": margin("bottom"),
        "marginLeft": margin("left"),
        "marginRight": margin("right"),
        "preferCSSPageSize": o["preferCSSPageSize"].as_bool().unwrap_or(false),
        "generateTaggedPDF": o["tagged"].as_bool().unwrap_or(false),
        "generateDocumentOutline": o["outline"].as_bool().unwrap_or(false),
    });
    if let Some(ranges) = o["pageRanges"].as_str() {
        params["pageRanges"] = json!(ranges);
    }
    let printed = page.call("Page.printToPDF", params).await?;
    decode(&printed["data"]).map(|bytes| Output::Bytes(bytes, "application/pdf"))
}

/// Puppeteer's paper formats in inches.
fn paper(format: &str) -> Option<(f64, f64)> {
    Some(match format.to_ascii_lowercase().as_str() {
        "letter" => (8.5, 11.0),
        "legal" => (8.5, 14.0),
        "tabloid" => (11.0, 17.0),
        "ledger" => (17.0, 11.0),
        "a0" => (33.1102, 46.811),
        "a1" => (23.3858, 33.1102),
        "a2" => (16.5354, 23.3858),
        "a3" => (11.6929, 16.5354),
        "a4" => (8.2677, 11.6929),
        "a5" => (5.8268, 8.2677),
        "a6" => (4.1339, 5.8268),
        _ => return None,
    })
}

/// A length as Puppeteer takes it (a number of pixels, or a string with px, in, cm or mm).
fn inches(value: &Value) -> Option<f64> {
    if let Some(px) = value.as_f64() {
        return Some(px / 96.0);
    }
    let text = value.as_str()?.trim();
    let (number, factor) = [
        ("px", 1.0 / 96.0),
        ("in", 1.0),
        ("cm", 1.0 / 2.54),
        ("mm", 1.0 / 25.4),
    ]
    .iter()
    .find_map(|(unit, factor)| text.strip_suffix(unit).map(|n| (n, *factor)))
    .unwrap_or((text, 1.0 / 96.0));
    number.trim().parse::<f64>().ok().map(|n| n * factor)
}

fn decode(data: &Value) -> Result<Vec<u8>, Failed> {
    base64::engine::general_purpose::STANDARD
        .decode(data.as_str().unwrap_or_default())
        .map_err(|e| Failed(502, 2002, format!("the browser answered no image: {e}")))
}

/// Chromium's AX nodes as Puppeteer's `accessibility.snapshot()`: `{role, name, children}`
/// without ignored nodes.
#[allow(clippy::items_after_statements)] // the recursive helper belongs here
fn accessibility(nodes: &Value) -> Value {
    let Some(nodes) = nodes.as_array() else {
        return Value::Null;
    };
    let by_id: std::collections::HashMap<&str, &Value> = nodes
        .iter()
        .filter_map(|n| n["nodeId"].as_str().map(|id| (id, n)))
        .collect();
    fn build(
        node: &Value,
        by_id: &std::collections::HashMap<&str, &Value>,
        depth: usize,
    ) -> Vec<Value> {
        let children: Vec<Value> = if depth > 200 {
            Vec::new()
        } else {
            node["childIds"].as_array().map_or_else(Vec::new, |ids| {
                ids.iter()
                    .filter_map(|id| id.as_str().and_then(|id| by_id.get(id)))
                    .flat_map(|child| build(child, by_id, depth + 1))
                    .collect()
            })
        };
        if node["ignored"].as_bool().unwrap_or(false) {
            return children;
        }
        let mut out = json!({
            "role": node["role"]["value"].as_str().unwrap_or(""),
            "name": node["name"]["value"].as_str().unwrap_or(""),
        });
        if let Some(value) = node["value"].get("value") {
            out["value"] = value.clone();
        }
        if !children.is_empty() {
            out["children"] = Value::Array(children);
        }
        vec![out]
    }
    nodes.first().map_or(Value::Null, |root| {
        build(root, &by_id, 0)
            .into_iter()
            .next()
            .unwrap_or(Value::Null)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lengths_and_papers() {
        assert_eq!(inches(&json!(96)), Some(1.0));
        assert_eq!(inches(&json!("1in")), Some(1.0));
        assert!((inches(&json!("25.4mm")).unwrap_or_default() - 1.0).abs() < 1e-9);
        assert_eq!(paper("A4"), Some((8.2677, 11.6929)));
        assert_eq!(paper("b5"), None);
    }

    #[test]
    fn snapshot_formats() {
        let options = |v: Value| v.as_object().cloned().unwrap_or_default();
        assert_eq!(
            formats("snapshot", &options(json!({}))).ok(),
            Some(vec!["content", "screenshot"])
        );
        assert!(formats("snapshot", &options(json!({ "formats": ["markdown"] }))).is_err());
        assert!(
            formats(
                "snapshot",
                &options(json!({ "formats": ["markdown", "nope"] }))
            )
            .is_err()
        );
        assert_eq!(formats("pdf", &options(json!({}))).ok(), Some(vec!["pdf"]));
    }

    #[test]
    fn accessibility_tree_skips_ignored_nodes() {
        let nodes = json!([
            { "nodeId": "1", "role": { "value": "RootWebArea" }, "name": { "value": "T" }, "childIds": ["2"] },
            { "nodeId": "2", "ignored": true, "childIds": ["3"] },
            { "nodeId": "3", "role": { "value": "heading" }, "name": { "value": "Hi" } },
        ]);
        assert_eq!(
            accessibility(&nodes),
            json!({ "role": "RootWebArea", "name": "T", "children": [{ "role": "heading", "name": "Hi" }] })
        );
    }
}
