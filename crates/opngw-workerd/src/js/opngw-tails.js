// The tail of an isolate with tail consumers (Wrangler's `tail_consumers`, opngw ADR-0134).
// workerd hands it the isolate's trace events after each invocation (logs, exceptions, outcome,
// the event); it sends them as JSON to the `tail()` handler of every consumer through the
// consumer's service binding (`POST /.opngw/v1/tail`, see the entry module). `ctx.props`:
// `{ script, consumers }`, the Worker's name and the consumers' binding names.
//
// What opngw itself adds to a request stays out: `x-opngw-` headers, and the runner's
// invocations (`x-opngw-event`) become the event Cloudflare reports for them (scheduled, queue,
// email). Credentials are redacted as Cloudflare redacts them. The events of a tail invocation
// are not passed on, so tail Workers never feed each other in a loop.

const REDACTED = new Set(["authorization", "cookie", "proxy-authorization", "set-cookie", "x-api-key"]);
const MAX_BODY = 1 << 20;

function eventOf(event) {
  const request = event?.request;
  if (!request || typeof request !== "object") return { event: event ?? null };
  const headers = {};
  let invocation = null;
  let caller = false;
  for (const [key, value] of Object.entries(request.headers ?? {})) {
    const name = key.toLowerCase();
    if (name === "x-opngw-event") {
      try {
        invocation = JSON.parse(value);
      } catch {
        invocation = {};
      }
      continue;
    }
    if (name === "x-opngw-caller") caller = true;
    if (name.startsWith("x-opngw-")) continue;
    headers[name] = REDACTED.has(name) ? "REDACTED" : value;
  }
  let path = "";
  try {
    path = new URL(request.url).pathname;
  } catch {}
  if (caller && path === "/.opngw/v1/tail") return { skip: true };
  if (invocation !== null && typeof invocation === "object") return { event: invocation };
  const out = { request: { ...request, headers } };
  if (event.response) out.response = event.response;
  return { event: out };
}

function item(trace, script) {
  const { event, skip } = eventOf(trace.event);
  if (skip) return null;
  return {
    scriptName: trace.scriptName ?? script ?? null,
    entrypoint: trace.entrypoint,
    event,
    eventTimestamp: trace.eventTimestamp ?? null,
    logs: trace.logs ?? [],
    exceptions: trace.exceptions ?? [],
    diagnosticsChannelEvents: trace.diagnosticsChannelEvents ?? [],
    scriptVersion: trace.scriptVersion,
    scriptTags: trace.scriptTags ?? [],
    dispatchNamespace: trace.dispatchNamespace,
    outcome: trace.outcome ?? "unknown",
    executionModel: trace.executionModel ?? "stateless",
    truncated: Boolean(trace.truncated),
    cpuTime: trace.cpuTime ?? 0,
    wallTime: trace.wallTime ?? 0,
  };
}

export default {
  async tail(events, env, ctx) {
    const props = ctx.props ?? {};
    const items = [];
    for (const trace of events) {
      let one;
      try {
        one = item(JSON.parse(JSON.stringify(trace)), props.script);
      } catch {
        continue;
      }
      if (one) items.push(one);
    }
    if (items.length === 0) return;
    let body = JSON.stringify(items);
    if (body.length > MAX_BODY) {
      // Cloudflare marks what it cut as truncated; opngw keeps the outcome and drops the logs.
      body = JSON.stringify(items.map((i) => ({ ...i, logs: [], diagnosticsChannelEvents: [], truncated: true })));
    }
    await Promise.all(
      (props.consumers ?? []).map(async (name) => {
        const consumer = env[name];
        if (!consumer) return;
        try {
          const answer = await consumer.fetch("http://tail/.opngw/v1/tail", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body,
          });
          await answer.body?.cancel();
        } catch {
          // A consumer that is down loses these events, as on Cloudflare.
        }
      }),
    );
  },
};
