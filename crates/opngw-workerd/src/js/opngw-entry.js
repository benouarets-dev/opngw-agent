// Generated entry module of an opngw isolate (opngw ADR-0087). workerd starts with it; it
// imports the bundle's main module and passes everything on to it, except the runner's
// invocations: `POST /.opngw/v1/scheduled` (a cron fire), `POST /.opngw/v1/workflow` (a
// workflow call), `POST /.opngw/v1/queue` (a batch of a queue, opngw ADR-0090) and
// `POST /.opngw/v1/email` (a received message, opngw ADR-0111 §6), which carry the
// environment's OPNGW_INVOCATION_TOKEN as a bearer token, and calls of containers to the
// isolate's Durable Objects (`/.opngw/v1/objects/…`, opngw ADR-0121).
import * as main from __MAIN__;
export * from __MAIN__;

// What the runner found in the bundle's /opngw (opngw ADR-0122 §5): `assets` (binding,
// run_worker_first, worker), `d1` (migrations per binding) and `workflow` (the exported
// WorkflowEntrypoint class of a workflow component); and what the translation asked for:
// `images`, `version` (version metadata), `ratelimits`, `secrets_store`, `analytics` and
// `dispatch` (dispatch namespaces, opngw ADR-0135 §2), `pipelines` (opngw ADR-0136 §1) and
// `containers` (Durable Object classes with a container, ADR-0136 §2).
const OPNGW = __OPNGW__;

const encoder = new TextEncoder();

// Constant-time comparison of two strings.
function same(a, b) {
  const x = encoder.encode(a);
  const y = encoder.encode(b);
  let diff = x.length ^ y.length;
  for (let i = 0; i < Math.max(x.length, y.length); i++) {
    diff |= (x[i] ?? 0) ^ (y[i] ?? 0);
  }
  return diff === 0;
}

function problem(status, code, message) {
  return Response.json({ error: { code, message } }, { status });
}

function text(error) {
  const message = error instanceof Error ? error.message : String(error);
  return message.slice(0, 4096);
}

// The main module's handler `name`: an object's method gets (…args, env, ctx), an entrypoint
// class's method gets (…args) with env and ctx on the instance.
function handler(name, env, ctx) {
  env = withRuntime(env, ctx);
  const target = main.default;
  if (typeof target === "function") {
    if (typeof target.prototype?.[name] !== "function") return null;
    const instance = new target(ctx, env);
    return (...args) => instance[name](...args);
  }
  if (target && typeof target[name] === "function") {
    return (...args) => target[name](...args, env, ctx);
  }
  return null;
}

// Images (opngw ADR-0122 §9): a pass-through binding without transformations. `info()` reads
// the format and size from the image's header; `input().transform().output()` answers the image
// as it came in, so frameworks' image optimization serves the originals.
function imageInfo(bytes) {
  const u8 = new Uint8Array(bytes);
  const be16 = (i) => (u8[i] << 8) | u8[i + 1];
  const be32 = (i) => ((u8[i] << 24) | (u8[i + 1] << 16) | (u8[i + 2] << 8) | u8[i + 3]) >>> 0;
  const le16 = (i) => u8[i] | (u8[i + 1] << 8);
  const le24 = (i) => u8[i] | (u8[i + 1] << 8) | (u8[i + 2] << 16);
  const fileSize = u8.length;
  if (u8[0] === 0x89 && u8[1] === 0x50) {
    return { format: "image/png", fileSize, width: be32(16), height: be32(20) };
  }
  if (u8[0] === 0x47 && u8[1] === 0x49) {
    return { format: "image/gif", fileSize, width: le16(6), height: le16(8) };
  }
  if (u8[0] === 0xff && u8[1] === 0xd8) {
    for (let i = 2; i + 9 < u8.length; ) {
      if (u8[i] !== 0xff) break;
      const marker = u8[i + 1];
      if (marker >= 0xc0 && marker <= 0xcf && ![0xc4, 0xc8, 0xcc].includes(marker)) {
        return { format: "image/jpeg", fileSize, width: be16(i + 7), height: be16(i + 5) };
      }
      i += 2 + be16(i + 2);
    }
    return { format: "image/jpeg", fileSize };
  }
  if (u8[8] === 0x57 && u8[9] === 0x45 && u8[10] === 0x42 && u8[11] === 0x50) {
    const kind = String.fromCharCode(u8[12], u8[13], u8[14], u8[15]);
    if (kind === "VP8X") {
      return { format: "image/webp", fileSize, width: 1 + le24(24), height: 1 + le24(27) };
    }
    if (kind === "VP8L") {
      const b = u8.subarray(21, 25);
      return {
        format: "image/webp",
        fileSize,
        width: 1 + (((b[1] & 0x3f) << 8) | b[0]),
        height: 1 + (((b[3] & 0xf) << 10) | (b[2] << 2) | ((b[1] & 0xc0) >> 6)),
      };
    }
    return { format: "image/webp", fileSize, width: le16(26) & 0x3fff, height: le16(28) & 0x3fff };
  }
  if (/^\s*<(\?xml|svg)/.test(new TextDecoder().decode(u8.subarray(0, 64)))) {
    return { format: "image/svg+xml" };
  }
  return { format: "application/octet-stream", fileSize };
}

async function imageBytes(stream) {
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

function imagesBinding() {
  const input = (stream) => {
    const read = imageBytes(stream);
    const transformer = {
      transform() {
        return transformer;
      },
      draw() {
        return transformer;
      },
      async output() {
        const bytes = await read;
        const type = imageInfo(bytes).format;
        return {
          response: () => new Response(bytes, { headers: { "content-type": type } }),
          contentType: () => type,
          image: () => new Response(bytes).body,
        };
      },
    };
    return transformer;
  };
  return {
    async info(stream) {
      return imageInfo(await imageBytes(stream));
    },
    input,
  };
}

const IMAGES = OPNGW.images ? imagesBinding() : null;

// Rate limiting (Cloudflare's `ratelimits` binding): `limit({ key })` → `{ success }`, a fixed
// window of `period` seconds per namespace and key, counted in this isolate, as Cloudflare
// counts per location (not exact, not global).
const WINDOWS = new Map();
function rateLimiter(config) {
  const limit = Number(config.limit);
  const period = Number(config.period) * 1000;
  const namespace = String(config.namespace ?? "");
  return {
    async limit(options) {
      const key = options?.key;
      if (typeof key !== "string" || key === "") throw new TypeError("limit() needs { key: string }");
      const now = Date.now();
      const id = `${namespace}\n${key}`;
      let w = WINDOWS.get(id);
      if (!w || now >= w.start + period) {
        w = { start: now - (now % period), count: 0 };
        WINDOWS.set(id, w);
        if (WINDOWS.size > 100000) {
          for (const [k, v] of WINDOWS) if (now >= v.start + period) WINDOWS.delete(k);
        }
      }
      w.count += 1;
      return { success: w.count <= limit };
    },
  };
}

// Workers Analytics Engine as translated before opngw ADR-0140 (deployments that still carry
// OPNGW_ANALYTICS): `writeDataPoint({ blobs, doubles, indexes })` appends a row to the
// dataset's table in the application's SQLite database (Cloudflare's columns: timestamp,
// index1, blob1…20, double1…20, _sample_interval), so the dataset is queried with SQL as
// Cloudflare's SQL API queries it. The write runs after the response (ctx.waitUntil).
const ANALYTICS_TABLES = new Set();
function analyticsEngine(db, dataset, ctx) {
  const table = `"${String(dataset).replaceAll('"', '""')}"`;
  const blobs = Array.from({ length: 20 }, (_, i) => `blob${i + 1}`);
  const doubles = Array.from({ length: 20 }, (_, i) => `double${i + 1}`);
  const ready = async () => {
    if (ANALYTICS_TABLES.has(table)) return;
    await db
      .prepare(
        `CREATE TABLE IF NOT EXISTS ${table} (timestamp TEXT NOT NULL, index1 TEXT NOT NULL DEFAULT '', ${blobs.map((b) => `${b} TEXT`).join(", ")}, ${doubles.map((d) => `${d} REAL NOT NULL DEFAULT 0`).join(", ")}, _sample_interval INTEGER NOT NULL DEFAULT 1)`,
      )
      .run();
    ANALYTICS_TABLES.add(table);
  };
  return {
    writeDataPoint(point = {}) {
      const p = point ?? {};
      const b = Array.isArray(p.blobs) ? p.blobs : [];
      const d = Array.isArray(p.doubles) ? p.doubles : [];
      const x = Array.isArray(p.indexes) ? p.indexes : [];
      if (b.length > 20 || d.length > 20 || x.length > 1) {
        throw new RangeError("a data point has at most 20 blobs, 20 doubles and 1 index");
      }
      const blob = (v) => {
        if (v === null || v === undefined) return null;
        if (typeof v === "string") return v;
        const bytes = v instanceof ArrayBuffer ? new Uint8Array(v) : new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
        return new TextDecoder().decode(bytes);
      };
      const row = [
        new Date().toISOString(),
        x.length ? blob(x[0]) ?? "" : "",
        ...blobs.map((_, i) => blob(b[i])),
        ...doubles.map((_, i) => Number(d[i] ?? 0)),
      ];
      const write = ready().then(() =>
        db
          .prepare(`INSERT INTO ${table} (timestamp, index1, ${blobs.join(", ")}, ${doubles.join(", ")}) VALUES (${row.map(() => "?").join(", ")})`)
          .bind(...row)
          .run(),
      ).catch((error) => console.error(`analytics engine ${dataset}: ${text(error)}`));
      if (ctx && typeof ctx.waitUntil === "function") ctx.waitUntil(write);
    },
  };
}

// Dispatch namespaces (Workers for Platforms, opngw ADR-0135 §2): `env.<binding>.get(name, args,
// options)` gives a stub of the user Worker `name` of the namespace. Its upload (the control
// plane's dispatch API) is in the namespace's hidden KV binding: `scripts/<name>` the head
// (etag, main module, compatibility, the parts of its code), `code/<name>/<etag>/<i>` the code
// as JSON text (`{modules: [{name, type, content}], vars}`). The isolate's own loader runs it
// under `<namespace>/<name>@<etag>`, so an upload is picked up at once and two namespaces never
// share a Worker. User Workers get only their variables; every subrequest goes through this
// isolate's `OpngwDispatchOutbound` (their `globalOutbound`), which counts it against the call's
// `limits.subRequests` and hands it to the namespace's outbound Worker, else fetches it with this
// isolate's outbound (public addresses only).
const DISPATCH_CALL = "x-opngw-dispatch-call";
const OUTBOUND_URL = "x-opngw-outbound-url";
const OUTBOUND_PARAMS = "x-opngw-outbound-params";
const DISPATCH_GRACE_MS = 30_000;
// Calls in flight (and for 30 s after they returned, for their waitUntil work): id → state.
const DISPATCH_CALLS = new Map();
// The user Worker's main module is wrapped: the prelude, evaluated before the Worker's own
// modules, gives every fetch() the call's id (AsyncLocalStorage); the wrapper runs each call
// in it and serves RPC methods with the id as their first argument.
const DISPATCH_PRELUDE = `import { AsyncLocalStorage } from "node:async_hooks";
const call = new AsyncLocalStorage();
Object.defineProperty(globalThis, Symbol.for("opngw.dispatch"), { value: call });
const original = globalThis.fetch;
globalThis.fetch = function fetch(input, init) {
  const request = new Request(input, init);
  const id = call.getStore();
  if (id) request.headers.set(${JSON.stringify(DISPATCH_CALL)}, id);
  return original(request);
};`;
function dispatchWrapper(main) {
  return `import "./__opngw_prelude.js";
import * as user from ${JSON.stringify(`./${main}`)};
import { WorkerEntrypoint } from "cloudflare:workers";
const call = globalThis[Symbol.for("opngw.dispatch")];
export default class extends WorkerEntrypoint {
  #target() {
    const target = user.default;
    if (typeof target === "function") return new target(this.ctx, this.env);
    return target;
  }
  fetch(request) {
    const id = request.headers.get(${JSON.stringify(DISPATCH_CALL)});
    const headers = new Headers(request.headers);
    headers.delete(${JSON.stringify(DISPATCH_CALL)});
    const forwarded = new Request(request, { headers });
    const target = this.#target();
    if (typeof target?.fetch !== "function") throw new Error("the Worker has no fetch handler");
    const fetch = typeof user.default === "function" ? () => target.fetch(forwarded) : () => target.fetch(forwarded, this.env, this.ctx);
    return call.run(id, fetch);
  }
  async __opngwRpc(id, method, args) {
    const target = this.#target();
    if (typeof user.default !== "function" || typeof target?.[method] !== "function") {
      throw new TypeError(\`The RPC receiver does not implement the method "\${method}".\`);
    }
    return call.run(id, () => target[method](...args));
  }
}`;
}
const DISPATCH_RESERVED = new Set(["fetch", "connect", "then", "constructor", "scheduled", "queue", "email", "tail", "trace"]);
const DISPATCH_PREFIX = "__opngw";
function dispatchModule(module) {
  const content = String(module.content ?? "");
  switch (module.type) {
    case "esm":
      return { js: content };
    case "cjs":
      return { cjs: content };
    case "text":
      return { text: content };
    case "json":
      return { json: JSON.parse(content) };
    case "data":
      return { data: decode(content).buffer };
    case "wasm":
      return { wasm: decode(content).buffer };
    default:
      throw new TypeError(`unknown module type ${module.type}`);
  }
}
function dispatchNamespace(config, env) {
  const kv = env[config.kv];
  const loader = env.OPNGW_DISPATCH_LOADER;
  const outbound = env.OPNGW_DISPATCH_OUTBOUND;
  const declared = Array.isArray(config.parameters) ? config.parameters : [];
  const load = async (name) => {
    const head = await kv.get(`scripts/${name}`, "json");
    if (!head || typeof head.etag !== "string") throw new Error("Worker not found.");
    return loader.get(`${config.namespace}/${name}@${head.etag}`, async () => {
      const parts = await Promise.all(
        Array.from({ length: Number(head.parts ?? 0) }, (_, i) => kv.get(`code/${name}/${head.etag}/${i}`, "text")),
      );
      if (parts.some((p) => p === null)) throw new Error("Worker not found.");
      const code = JSON.parse(parts.join(""));
      const modules = {
        "__opngw_main.js": { js: dispatchWrapper(head.main_module) },
        "__opngw_prelude.js": { js: DISPATCH_PRELUDE },
      };
      for (const module of code.modules ?? []) {
        if (String(module.name).startsWith(DISPATCH_PREFIX)) continue;
        modules[module.name] = dispatchModule(module);
      }
      const flags = Array.isArray(head.compatibility_flags) ? [...head.compatibility_flags] : [];
      if (!flags.includes("nodejs_compat") && !flags.includes("nodejs_als")) flags.push("nodejs_als");
      return {
        compatibilityDate: head.compatibility_date,
        compatibilityFlags: flags,
        mainModule: "__opngw_main.js",
        modules,
        env: code.vars && typeof code.vars === "object" ? code.vars : {},
        globalOutbound: outbound,
      };
    });
  };
  // One call of a user Worker: its id, limits and outbound parameters until it returned.
  const call = async (name, options, run) => {
    const now = Date.now();
    for (const [id, c] of DISPATCH_CALLS) if (c.ended && now - c.ended > DISPATCH_GRACE_MS) DISPATCH_CALLS.delete(id);
    const worker = await load(String(name));
    const limit = Number(options?.limits?.subRequests);
    const params = {};
    for (const key of declared) {
      if (options?.outbound && Object.hasOwn(options.outbound, key)) params[key] = options.outbound[key];
    }
    const id = crypto.randomUUID();
    DISPATCH_CALLS.set(id, {
      count: 0,
      limit: Number.isFinite(limit) && limit >= 0 ? limit : null,
      outbound: config.outbound ?? null,
      params,
      ended: 0,
    });
    try {
      return await run(worker.getEntrypoint(), id);
    } finally {
      const c = DISPATCH_CALLS.get(id);
      if (c) c.ended = Date.now();
    }
  };
  return Object.freeze({
    get(name, args = {}, options = {}) {
      if (typeof name !== "string" || name === "") throw new TypeError("get() needs the name of a Worker");
      const fetch = (input, init) =>
        call(name, options, (entrypoint, id) => {
          const request = new Request(input, init);
          request.headers.set(DISPATCH_CALL, id);
          return entrypoint.fetch(request);
        });
      return new Proxy(
        {},
        {
          get(_, property) {
            if (property === "fetch") return fetch;
            if (typeof property !== "string" || DISPATCH_RESERVED.has(property)) return undefined;
            return (...rpcArgs) => call(name, options, (entrypoint, id) => entrypoint.__opngwRpc(id, property, rpcArgs));
          },
        },
      );
    },
  });
}
// A request of a user Worker (its `globalOutbound`): counted against its call, then to the
// namespace's outbound Worker (the original URL and the call's parameters as headers, which only
// service calls carry) or out through this isolate's outbound.
export const OpngwDispatchOutbound = {
  async fetch(request, env) {
    const id = request.headers.get(DISPATCH_CALL) ?? "";
    const c = DISPATCH_CALLS.get(id);
    if (!c || (c.ended && Date.now() - c.ended > DISPATCH_GRACE_MS)) {
      throw new Error("a subrequest outside of a dispatched call");
    }
    c.count += 1;
    if (c.limit !== null && c.count > c.limit) throw new Error("Too many subrequests.");
    const headers = new Headers(request.headers);
    headers.delete(DISPATCH_CALL);
    for (const name of [...headers.keys()]) if (name.startsWith("x-opngw-")) headers.delete(name);
    if (c.outbound) {
      headers.set(OUTBOUND_URL, request.url);
      headers.set(OUTBOUND_PARAMS, btoa(String.fromCharCode(...encoder.encode(JSON.stringify(c.params)))));
      return env[c.outbound].fetch(new Request(request, { headers }));
    }
    return fetch(new Request(request, { headers }));
  },
};
// The other side: an outbound Worker gets the user Worker's request with its URL and the
// parameters in its env (variables of the same name win).
function outboundCall(request, env) {
  const url = request.headers.get(OUTBOUND_URL);
  let params = {};
  try {
    params = JSON.parse(new TextDecoder().decode(decode(request.headers.get(OUTBOUND_PARAMS) ?? "")) || "{}");
  } catch {
    params = {};
  }
  const headers = new Headers(request.headers);
  headers.delete(OUTBOUND_URL);
  headers.delete(OUTBOUND_PARAMS);
  headers.delete("x-opngw-caller");
  const added = {};
  for (const [k, v] of Object.entries(params && typeof params === "object" ? params : {})) {
    if (!(k in env)) added[k] = v;
  }
  return {
    request: new Request(url, {
      method: request.method,
      headers,
      body: request.method === "GET" || request.method === "HEAD" ? null : request.body,
      redirect: "manual",
    }),
    env: Object.assign(Object.create(Object.getPrototypeOf(env)), env, added),
  };
}

// Pipelines (opngw ADR-0136 §1): `env.<binding>.send(records)` sends the records (JSON objects)
// as messages of the pipeline's hidden queue, durable once the promise resolves. The Worker
// consumes that queue itself (in batches of up to 100 records or 30 s): each batch becomes one
// gzip NDJSON file `<pipeline>/dt=YYYY-MM-DD/hr=HH/<first message time>-<first message id>.json.gz`
// in the hidden `pipelines` bucket, before and apart from the Worker's own queue() handler; a
// failed write retries the batch, which writes the same file again.
const PIPELINE_MAX_SEND = 1 << 20;
const PIPELINE_MAX_RECORD = 128 << 10;
const PIPELINE_BATCH = 100;
const PIPELINE_BATCH_BYTES = 192 << 10;
const PIPELINE_QUEUES = new Map(Object.values(OPNGW.pipelines ?? {}).map((c) => [c.resource, c]));
function pipeline(config, env) {
  const queue = env[config.queue];
  return Object.freeze({
    async send(records) {
      if (!Array.isArray(records)) throw new TypeError("send() takes an array of records");
      const batches = [];
      let batch = [];
      let bytes = 0;
      let total = 0;
      for (const record of records) {
        if (record === null || typeof record !== "object" || Array.isArray(record)) {
          throw new TypeError("a record is a JSON object");
        }
        const size = encoder.encode(JSON.stringify(record)).length;
        if (size > PIPELINE_MAX_RECORD) throw new RangeError("a record has at most 128 KiB as JSON");
        total += size;
        if (total > PIPELINE_MAX_SEND) throw new RangeError("a send() has at most 1 MiB of records as JSON");
        if (batch.length === PIPELINE_BATCH || bytes + size > PIPELINE_BATCH_BYTES) {
          batches.push(batch);
          batch = [];
          bytes = 0;
        }
        batch.push({ body: record, contentType: "json" });
        bytes += size;
      }
      if (batch.length > 0) batches.push(batch);
      for (const b of batches) await queue.sendBatch(b);
    },
  });
}
async function pipelineSink(config, body, env) {
  const messages = Array.isArray(body.messages) ? body.messages : [];
  const ids = messages.map((m) => String(m.id));
  if (messages.length === 0) return { ack: [], retry: [] };
  try {
    const first = messages[0];
    const at = new Date(Number(first.timestamp ?? Date.now()));
    const iso = at.toISOString();
    const lines = messages.map((m) => {
      const value = messageBody(m.body, m.content_type);
      return JSON.stringify(value instanceof ArrayBuffer ? new TextDecoder().decode(value) : value);
    });
    const ndjson = `${lines.join("\n")}\n`;
    const gzip = await new Response(new Blob([ndjson]).stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer();
    const id = String(first.id).replace(/[^A-Za-z0-9_-]/g, "_");
    const key = `${config.pipeline}/dt=${iso.slice(0, 10)}/hr=${iso.slice(11, 13)}/${at.getTime()}-${id}.json.gz`;
    await env[config.bucket].put(key, gzip, { httpMetadata: { contentType: "application/gzip" } });
    return { ack: ids, retry: [] };
  } catch (error) {
    console.error(`pipeline ${config.pipeline}: ${text(error)}`);
    return { ack: [], retry: ids.map((id) => ({ id })), error: text(error) };
  }
}

// Containers (opngw ADR-0136 §2): the objects of a class in `OPNGW.containers` get
// `ctx.container` (workerd's API: running, start, monitor, destroy, signal, getTcpPort), which
// asks the runner, through the bindings proxy, to run one container of the class's image per
// object in the environment's network; `getTcpPort(port).fetch()` reaches its port. The class
// is exported as a subclass (see `entry_module`), so `@cloudflare/containers` works unchanged.
const CONTAINER_ERROR = "x-opngw-container-error";
const CONTAINER_SETTINGS = "x-opngw-container-settings";
const CONTAINER_STATES = new Map();
const CONTAINER_ENVS = new WeakMap();
function containerClass(Base, name) {
  if (typeof Base !== "function") return Base;
  const config = OPNGW.containers?.[name] ?? {};
  const Wrapped = class extends Base {
    constructor(ctx, env, ...rest) {
      containerContext(ctx, env, name, config);
      super(ctx, containerEnv(env), ...rest);
    }
  };
  Object.defineProperty(Wrapped, "name", { value: name });
  return Wrapped;
}
function containerEnv(env) {
  if (!env || typeof env !== "object" || !("OPNGW_CONTAINERS_RPC" in env)) return env;
  let clean = CONTAINER_ENVS.get(env);
  if (!clean) {
    clean = Object.assign(Object.create(Object.getPrototypeOf(env)), env);
    delete clean.OPNGW_CONTAINERS_RPC;
    CONTAINER_ENVS.set(env, clean);
  }
  return clean;
}
function containerContext(ctx, env, name, config) {
  const rpc = env?.OPNGW_CONTAINERS_RPC;
  if (!rpc || !ctx || ctx.container !== undefined) return ctx;
  const id = ctx.id.toString();
  const base = `http://opngw-bindings/v1/containers/${encodeURIComponent(name)}/${encodeURIComponent(id)}`;
  const settings = JSON.stringify(config);
  const key = `${name}/${id}`;
  const state = CONTAINER_STATES.get(key) ?? { running: false, starting: null };
  CONTAINER_STATES.set(key, state);
  const call = async (op, body) => {
    const response = await rpc.fetch(`${base}/${op}`, {
      method: "POST",
      headers: { "content-type": "application/json", [CONTAINER_SETTINGS]: settings },
      body: JSON.stringify(body ?? {}),
    });
    const value = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(value?.error?.message ?? `container ${op}: HTTP ${response.status}`);
    return value;
  };
  const unsupported = (what) => () => {
    throw new Error(`${what} is not supported on opngw (ADR-0136 §2)`);
  };
  const container = Object.freeze({
    get running() {
      return state.running;
    },
    start(options = {}) {
      if (state.running) throw new Error("start() cannot be called on a container that is already running.");
      state.running = true;
      const starting = call("start", {
        env: options?.env ?? {},
        entrypoint: Array.isArray(options?.entrypoint) ? options.entrypoint : null,
        enableInternet: options?.enableInternet !== false,
      });
      state.starting = starting;
      starting.catch(() => {
        if (state.starting === starting) {
          state.running = false;
          state.starting = null;
        }
      });
    },
    async monitor() {
      if (state.starting) await state.starting;
      for (;;) {
        const answer = await call("monitor");
        if (answer.running) continue;
        state.running = false;
        state.starting = null;
        const code = answer.exit_code;
        if (code !== null && code !== undefined && code !== 0) {
          throw new Error(`container exited with unexpected exit code: ${code}`);
        }
        return;
      }
    },
    async destroy(reason) {
      state.running = false;
      state.starting = null;
      await call("destroy", { reason: reason === undefined ? null : String(reason) });
    },
    signal(signo) {
      call("signal", { signal: Number(signo) }).catch(() => {});
    },
    getTcpPort(port) {
      const p = Number(port);
      if (!Number.isInteger(p) || p < 1 || p > 65535) throw new RangeError("a port is 1 to 65535");
      return Object.freeze({
        async fetch(input, init) {
          if (state.starting) await state.starting;
          const request = new Request(input, init);
          const url = new URL(request.url);
          const headers = new Headers(request.headers);
          headers.set(CONTAINER_SETTINGS, settings);
          const answer = await rpc.fetch(`${base}/ports/${p}${url.pathname}${url.search}`, {
            method: request.method,
            headers,
            body: request.method === "GET" || request.method === "HEAD" ? null : request.body,
            redirect: "manual",
          });
          if (answer.headers.has(CONTAINER_ERROR)) {
            throw new Error(`the container is not listening on port ${p}: ${await answer.text()}`);
          }
          return answer;
        },
        connect: unsupported("connect() to a container port"),
      });
    },
    interceptOutboundHttp: unsupported("interceptOutboundHttp()"),
    interceptOutboundHttps: unsupported("interceptOutboundHttps()"),
    interceptAllOutboundHttp: unsupported("interceptAllOutboundHttp()"),
  });
  // workerd's DurableObject takes only its own state object: the container is set on it.
  Object.defineProperty(ctx, "container", { value: container, configurable: true });
  return ctx;
}

// The Worker's env with what the runtime adds (opngw ADR-0122 §9): Images, version metadata,
// rate limiters, Secrets Store secrets, Analytics Engine datasets, dispatch namespaces and
// pipelines; the SQLite bindings behind the datasets, the KV, service and loader bindings behind
// the namespaces and the queue and bucket bindings behind the pipelines stay out of it.
const BASE = new WeakMap();
let DATASETS = null;
function withRuntime(env, ctx) {
  if (!env || typeof env !== "object") return env;
  // Analytics Engine datasets (opngw ADR-0140): found once, bound to each invocation's ctx.
  if (DATASETS === null) {
    // The SDK marks its datasets; `=== true` keeps service stubs (any property is a method) out.
    const mark = Symbol.for("opngw.analytics_engine");
    DATASETS = Object.keys(env).filter((k) => {
      const v = env[k];
      return v !== null && typeof v === "object" && v[mark] === true;
    });
  }
  const extra = !!(IMAGES || OPNGW.version || OPNGW.ratelimits || OPNGW.secrets_store?.length || OPNGW.analytics || OPNGW.dispatch || OPNGW.pipelines || OPNGW.populate || DATASETS.length);
  if (!extra) return env;
  let base = BASE.get(env);
  if (!base) {
    const added = {};
    if (IMAGES && !env[OPNGW.images]) added[OPNGW.images] = IMAGES;
    if (OPNGW.version) {
      const { id, tag, timestamp } = OPNGW.version;
      added[OPNGW.version.binding] = Object.freeze({ id, tag, timestamp });
    }
    for (const [name, config] of Object.entries(OPNGW.ratelimits ?? {})) added[name] = rateLimiter(config);
    for (const name of OPNGW.secrets_store ?? []) {
      const value = env[name];
      if (typeof value === "string") added[name] = Object.freeze({ get: async () => value });
    }
    for (const [name, config] of Object.entries(OPNGW.dispatch ?? {})) added[name] = dispatchNamespace(config, env);
    for (const [name, config] of Object.entries(OPNGW.pipelines ?? {})) added[name] = pipeline(config, env);
    base = Object.assign(Object.create(Object.getPrototypeOf(env)), env, added);
    for (const config of Object.values(OPNGW.analytics ?? {})) delete base[config.database];
    // The values of the OpenNext cache to populate are the entry module's, not the Worker's.
    if (OPNGW.populate) delete base.OPNGW_POPULATE;
    for (const config of Object.values(OPNGW.dispatch ?? {})) {
      delete base[config.kv];
      if (config.outbound) delete base[config.outbound];
    }
    for (const config of Object.values(OPNGW.pipelines ?? {})) {
      delete base[config.queue];
      delete base[config.bucket];
    }
    if (OPNGW.dispatch) {
      delete base.OPNGW_DISPATCH_LOADER;
      delete base.OPNGW_DISPATCH_OUTBOUND;
    }
    BASE.set(env, base);
  }
  if (!OPNGW.analytics && !DATASETS.length) return base;
  const datasets = {};
  for (const [name, config] of Object.entries(OPNGW.analytics ?? {})) {
    datasets[name] = analyticsEngine(env[config.database], config.dataset, ctx);
  }
  for (const name of DATASETS) datasets[name] = env[name].withContext(ctx);
  return Object.assign(Object.create(base), datasets);
}

// The bytes of base64 text.
function decode(base64) {
  const raw = atob(String(base64 ?? ""));
  const bytes = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) bytes[i] = raw.charCodeAt(i);
  return bytes;
}

// A message's body from its JSON form: the value, the text, or an ArrayBuffer for bytes.
function messageBody(body, contentType) {
  if (contentType !== "bytes") return body;
  return decode(body).buffer;
}

// A MessageBatch like Cloudflare Queues': the first decision per message wins, ackAll and
// retryAll decide the rest.
function messageBatch(body) {
  const decided = new Map();
  const decide = (id, decision) => {
    if (!decided.has(id)) decided.set(id, decision);
  };
  const messages = (Array.isArray(body.messages) ? body.messages : []).map((m) => {
    const id = String(m.id);
    return {
      id,
      timestamp: new Date(Number(m.timestamp ?? Date.now())),
      attempts: Number(m.attempts ?? 1),
      body: messageBody(m.body, m.content_type),
      ack: () => decide(id, { ack: true }),
      retry: (options) => decide(id, { delay: options?.delaySeconds }),
    };
  });
  const batch = {
    queue: String(body.queue ?? ""),
    messages,
    ackAll: () => messages.forEach((m) => m.ack()),
    retryAll: (options) => messages.forEach((m) => m.retry(options)),
  };
  // Undecided messages are acknowledged after a return and retried after a throw.
  const answer = (failed) => {
    const ack = [];
    const retry = [];
    for (const m of messages) {
      const decision = decided.get(m.id) ?? (failed ? { delay: undefined } : { ack: true });
      if (decision.ack) ack.push(m.id);
      else retry.push(decision.delay === undefined ? { id: m.id } : { id: m.id, delay_seconds: decision.delay });
    }
    return { ack, retry };
  };
  return { batch, answer };
}

// Base64 of bytes.
function encode(bytes) {
  let raw = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    raw += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(raw);
}

// The bytes of a raw message: a string, an ArrayBuffer, a typed array or a ReadableStream.
async function rawBytes(raw) {
  if (typeof raw === "string") return encoder.encode(raw);
  if (raw instanceof ArrayBuffer) return new Uint8Array(raw);
  if (ArrayBuffer.isView(raw)) return new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength);
  if (raw instanceof ReadableStream) return new Uint8Array(await new Response(raw).arrayBuffer());
  throw new TypeError("a raw message is a string, an ArrayBuffer, a typed array or a ReadableStream");
}

// Headers of forward() and reply() as a plain object, from a Headers, an object or pairs; the
// names of an object or of pairs keep their case.
function plainHeaders(headers) {
  const out = {};
  if (headers === undefined || headers === null) return out;
  const pairs =
    headers instanceof Headers || Array.isArray(headers) ? [...headers] : Object.entries(headers);
  for (const [name, value] of pairs) {
    new Headers([[name, value]]); // throws for an invalid name or value
    out[String(name)] = String(value);
  }
  return out;
}

// A ForwardableEmailMessage like Cloudflare Email Workers' (opngw ADR-0111 §6): the calls are
// collected and become the answer after the handler returns.
function emailMessage(body) {
  const raw = decode(body.raw);
  const headers = new Headers();
  for (const pair of Array.isArray(body.headers) ? body.headers : []) {
    try {
      headers.append(String(pair[0]), String(pair[1]));
    } catch {
      // A header Headers does not take (an invalid name or value) stays in `raw` only.
    }
  }
  let reject;
  const forward = [];
  const reply = [];
  const pending = [];
  let stream;
  const message = {
    from: String(body.from ?? ""),
    to: String(body.to ?? ""),
    headers,
    get raw() {
      stream ??= new Response(raw).body;
      return stream;
    },
    rawSize: Number(body.raw_size ?? raw.length),
    parsed: {
      id: String(body.id ?? ""),
      domain: String(body.domain ?? ""),
      receivedAt: body.received_at ? new Date(body.received_at) : undefined,
      subject: body.subject ?? undefined,
      messageId: body.message_id ?? undefined,
      text: body.text ?? undefined,
      html: body.html ?? undefined,
      attachments: (Array.isArray(body.attachments) ? body.attachments : []).map((a) => ({
        filename: a.filename ?? undefined,
        contentType: String(a.content_type ?? "application/octet-stream"),
        size: Number(a.size ?? 0),
      })),
      truncated: body.truncated === true,
      auth: {
        spf: body.auth?.spf ?? "none",
        dkim: body.auth?.dkim ?? "none",
        dmarc: body.auth?.dmarc ?? "none",
        dmarcPolicy: body.auth?.dmarc_policy ?? undefined,
      },
    },
    setReject(reason) {
      reject = String(reason ?? "");
    },
    async forward(rcptTo, extra) {
      const fields = plainHeaders(extra);
      for (const name of Object.keys(fields)) {
        const lower = name.toLowerCase();
        if (!lower.startsWith("x-") || lower.startsWith("x-opngw-")) {
          throw new TypeError(`forward() takes only X- headers, not ${name}`);
        }
      }
      forward.push({ to: String(rcptTo), headers: fields });
    },
    reply(outgoing) {
      if (reply.length > 0 || pending.length > 0) {
        return Promise.reject(new Error("reply() can be called once"));
      }
      const recorded = (async () => {
        if (outgoing === null || typeof outgoing !== "object") {
          throw new TypeError("reply() takes an EmailMessage or { subject, text, html, headers }");
        }
        if (outgoing.raw !== undefined) {
          reply.push({ raw: encode(await rawBytes(outgoing.raw)) });
          return;
        }
        const out = {};
        for (const key of ["subject", "text", "html"]) {
          if (outgoing[key] !== undefined) out[key] = String(outgoing[key]);
        }
        const fields = plainHeaders(outgoing.headers);
        if (Object.keys(fields).length > 0) out.headers = fields;
        reply.push(out);
      })();
      pending.push(recorded);
      return recorded;
    },
  };
  // After a return: a reject alone, or the forwards and the reply (a reply that failed to be
  // recorded is left out; its promise rejected for the handler).
  const answer = async () => {
    await Promise.allSettled(pending);
    if (reject !== undefined) return { reject };
    const out = {};
    if (forward.length > 0) out.forward = forward;
    if (reply.length > 0) out.reply = reply;
    return out;
  };
  return { message, answer };
}

async function invoke(kind, request, env, ctx) {
  const token = env.OPNGW_INVOCATION_TOKEN;
  if (!same(request.headers.get("authorization") ?? "", `Bearer ${token}`)) {
    return problem(401, "unauthorized", "the invocation token is missing or wrong");
  }
  let body;
  try {
    body = await request.json();
  } catch {
    return problem(400, "bad_request", "the body is not JSON");
  }
  if (body === null || typeof body !== "object" || Array.isArray(body)) {
    return problem(400, "bad_request", "the body is not a JSON object");
  }
  // A batch of a pipeline's queue becomes a file, whatever the Worker's own queue() does.
  if (kind === "queue" && PIPELINE_QUEUES.has(String(body.queue ?? ""))) {
    return Response.json(await pipelineSink(PIPELINE_QUEUES.get(String(body.queue)), body, env));
  }
  const call =
    kind === "workflow" && OPNGW.workflow
      ? workflowClass(OPNGW.workflow, env, ctx)
      : handler(kind, env, ctx);
  if (!call) {
    return problem(501, "no_handler", `the main module exports no ${kind} handler`);
  }
  try {
    if (kind === "scheduled") {
      const controller = {
        cron: String(body.cron ?? ""),
        scheduledTime: Number(body.scheduled_time ?? Date.now()),
        noRetry() {},
      };
      await call(controller);
      return Response.json({ ok: true });
    }
    if (kind === "queue") {
      const { batch, answer } = messageBatch(body);
      try {
        await call(batch);
      } catch (error) {
        return Response.json({ ...answer(true), error: text(error) });
      }
      return Response.json(answer(false));
    }
    if (kind === "email") {
      const { message, answer } = emailMessage(body);
      await call(message);
      return Response.json(await answer());
    }
    return Response.json(await call(body));
  } catch (error) {
    return problem(500, "failed", text(error));
  }
}

// Durable Object calls of containers (opngw ADR-0121 §3, §4): the bindings proxy sends
// `ANY /.opngw/v1/objects/{class}/{id}/fetch` and `POST …/rpc/{method}` through the gateways
// with the invocation token; the object is reached through this isolate's own namespace binding
// (`x-opngw-object-binding`). RPC values are JSON with tagged values (ADR-0121 §4).
const OBJECTS = "/.opngw/v1/objects/";

function encodeValue(value) {
  if (value === undefined) return { $opngw: "undefined" };
  if (value === null || typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("unsupported_value: a number that is not finite");
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      return { $opngw: "bigint", v: BigInt(value).toString() };
    }
    return value;
  }
  if (typeof value === "bigint") return { $opngw: "bigint", v: value.toString() };
  if (value instanceof Date) return { $opngw: "date", v: value.getTime() };
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    const bytes = value instanceof ArrayBuffer
      ? new Uint8Array(value)
      : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    let raw = "";
    for (const b of bytes) raw += String.fromCharCode(b);
    return { $opngw: "bytes", v: btoa(raw) };
  }
  if (value instanceof Map) {
    return { $opngw: "map", v: [...value].map(([k, v]) => [encodeValue(k), encodeValue(v)]) };
  }
  if (value instanceof Set) return { $opngw: "set", v: [...value].map(encodeValue) };
  if (value instanceof Error) {
    return { $opngw: "error", name: String(value.name), message: String(value.message) };
  }
  if (Array.isArray(value)) return value.map(encodeValue);
  if (typeof value === "object" && (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)) {
    const out = {};
    for (const [k, v] of Object.entries(value)) out[k] = encodeValue(v);
    return Object.hasOwn(value, "$opngw") ? { $opngw: "object", v: out } : out;
  }
  throw new TypeError(`unsupported_value: ${typeof value} cannot leave the isolate`);
}

function decodeValue(value) {
  if (Array.isArray(value)) return value.map(decodeValue);
  if (value === null || typeof value !== "object") return value;
  if (typeof value.$opngw === "string") {
    switch (value.$opngw) {
      case "undefined": return undefined;
      case "bigint": return BigInt(value.v);
      case "date": return new Date(Number(value.v));
      case "bytes": return decode(value.v);
      case "map": return new Map(value.v.map(([k, v]) => [decodeValue(k), decodeValue(v)]));
      case "set": return new Set(value.v.map(decodeValue));
      case "error": {
        const error = new Error(String(value.message ?? ""));
        error.name = String(value.name ?? "Error");
        return error;
      }
      case "object": {
        const out = {};
        for (const [k, v] of Object.entries(value.v ?? {})) out[k] = decodeValue(v);
        return out;
      }
      default: throw new TypeError(`unsupported_value: ${value.$opngw}`);
    }
  }
  const out = {};
  for (const [k, v] of Object.entries(value)) out[k] = decodeValue(v);
  return out;
}

async function objectCall(request, url, env) {
  const [klass, id, call, method, ...rest] = url.pathname.slice(OBJECTS.length).split("/");
  const binding = env[request.headers.get("x-opngw-object-binding") ?? ""];
  if (!binding || typeof binding.idFromString !== "function" || !klass || !id || rest.length > 0) {
    return problem(404, "class_not_found", "no namespace of this isolate for the call");
  }
  let objectId;
  try {
    const name = request.headers.get("x-opngw-object-name");
    objectId = name === null ? binding.idFromString(id) : binding.idFromName(decodeURIComponent(name));
    if (objectId.toString() !== id) throw new TypeError("the name does not make this id");
  } catch (error) {
    return problem(400, "invalid", text(error));
  }
  const stub = binding.get(objectId);
  if (call === "fetch" && method === undefined) {
    const headers = new Headers();
    for (const [key, value] of request.headers) {
      if (key !== "authorization" && !key.startsWith("x-opngw-")) headers.append(key, value);
    }
    const moved = request.headers.get("x-opngw-object-authorization");
    if (moved !== null) headers.set("authorization", moved);
    const target = request.headers.get("x-opngw-object-url") ?? "http://object/";
    const body = request.method === "GET" || request.method === "HEAD" ? undefined : request.body;
    return stub.fetch(new Request(target, { method: request.method, headers, body }));
  }
  if (call !== "rpc" || !method || request.method !== "POST") {
    return problem(404, "unknown_call", "no such object call");
  }
  let args;
  try {
    const body = await request.json();
    args = Array.isArray(body?.args) ? body.args.map(decodeValue) : [];
  } catch (error) {
    return problem(400, "invalid", text(error));
  }
  try {
    const result = await stub[method](...args);
    return Response.json({ result: encodeValue(result) });
  } catch (error) {
    const name = error instanceof Error ? error.name : "Error";
    return Response.json({ exception: { name, message: text(error) } });
  }
}

// Tail Workers (opngw ADR-0134): a producer's tail sends its trace events through a service
// binding as `POST /.opngw/v1/tail` (a JSON array of Cloudflare's TraceItem objects); they reach
// the default export's tail(events, env, ctx).
async function tailCall(request, env, ctx) {
  let events;
  try {
    events = await request.json();
  } catch (error) {
    return problem(400, "invalid", text(error));
  }
  if (!Array.isArray(events)) return problem(400, "invalid", "the trace events are not a JSON array");
  const call = handler("tail", env, ctx);
  if (!call) return problem(501, "no_handler", "the main module exports no tail handler");
  try {
    await call(events);
  } catch (error) {
    return problem(500, "failed", text(error));
  }
  return new Response(null, { status: 204 });
}

// Service bindings of other Workers (opngw ADR-0122 §9): the bindings proxy sets
// `x-opngw-caller` (public requests never carry `x-opngw-` headers, the gateways drop them) and,
// for a binding with an `entrypoint`, `x-opngw-entrypoint`. `POST /.opngw/v1/rpc` with
// `x-opngw-rpc: 1` calls a method of the entrypoint (a WorkerEntrypoint class: the named export,
// else the default export) with the tagged JSON values of Durable Object RPC; every other
// request goes to the entrypoint's fetch.
const RPC_RESERVED = new Set(["fetch", "connect", "constructor", "scheduled", "queue", "email", "tail", "trace", "alarm", "webSocketMessage", "webSocketClose", "webSocketError", "then", "dup"]);
function entrypointOf(name) {
  if (name === null || name === "") return main.default;
  if (name === "default" || !/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(name)) return undefined;
  return main[name];
}
async function serviceCall(request, env, ctx) {
  const name = request.headers.get("x-opngw-entrypoint");
  const target = entrypointOf(name);
  const url = new URL(request.url);
  if (url.pathname === "/.opngw/v1/tail" && request.method === "POST") return tailCall(request, env, ctx);
  if (url.pathname === "/.opngw/v1/rpc" && request.method === "POST" && request.headers.get("x-opngw-rpc") === "1") {
    const fail = (error) => Response.json({ exception: { name: error?.name ?? "Error", message: text(error) } });
    let body;
    try {
      body = await request.json();
    } catch (error) {
      return problem(400, "invalid", text(error));
    }
    const method = body?.method;
    try {
      if (typeof method !== "string" || RPC_RESERVED.has(method) || method.startsWith("#")) {
        throw new TypeError(`The RPC receiver does not implement the method "${method}".`);
      }
      if (typeof target !== "function") {
        throw new TypeError(
          name
            ? `The entrypoint ${name} is not a WorkerEntrypoint class of this Worker.`
            : "The RPC receiver does not implement the method: the default export is not a WorkerEntrypoint class.",
        );
      }
      const instance = new target(ctx, withRuntime(env, ctx));
      const member = instance[method];
      if (member === undefined || Object.hasOwn(Object.prototype, method)) {
        throw new TypeError(`The RPC receiver does not implement the method "${method}".`);
      }
      const args = Array.isArray(body.args) ? body.args.map(decodeValue) : [];
      const result = typeof member === "function" ? await member.apply(instance, args) : await member;
      return Response.json({ result: encodeValue(result) });
    } catch (error) {
      return fail(error);
    }
  }
  if (name === null || name === "") return null;
  const headers = new Headers(request.headers);
  headers.delete("x-opngw-entrypoint");
  const forwarded = new Request(request, { headers });
  if (typeof target === "function" && typeof target.prototype?.fetch === "function") {
    return new target(ctx, withRuntime(env, ctx)).fetch(forwarded);
  }
  if (target && typeof target === "object" && typeof target.fetch === "function") {
    return target.fetch(forwarded, withRuntime(env, ctx), ctx);
  }
  return problem(501, "no_handler", `the entrypoint ${name} has no fetch handler`);
}

export default {
  async fetch(request, env, ctx) {
    if (request.headers.has("x-opngw-caller")) {
      const answer = await serviceCall(request, env, ctx);
      if (answer) return answer;
    }
    if (request.headers.has("x-opngw-caller") && request.headers.has(OUTBOUND_URL)) {
      ({ request, env } = outboundCall(request, env));
    }
    const token = env.OPNGW_INVOCATION_TOKEN;
    if (typeof token === "string" && token !== "") {
      const url = new URL(request.url);
      if (
        url.pathname.startsWith(OBJECTS) &&
        same(request.headers.get("authorization") ?? "", `Bearer ${token}`)
      ) {
        return objectCall(request, url, env);
      }
    }
    if (request.method === "POST" && typeof token === "string" && token !== "") {
      const path = new URL(request.url).pathname;
      if (path === "/.opngw/v1/scheduled") return invoke("scheduled", request, env, ctx);
      if (path === "/.opngw/v1/workflow") return invoke("workflow", request, env, ctx);
      if (path === "/.opngw/v1/queue") return invoke("queue", request, env, ctx);
      if (path === "/.opngw/v1/email") return invoke("email", request, env, ctx);
    }
    if (OPNGW.d1) {
      try {
        await migrate(env);
      } catch (error) {
        return problem(500, "migration_failed", text(error));
      }
    }
    if (OPNGW.populate) await populate(env);
    const fetch = handler("fetch", env, ctx);
    const assets = OPNGW.assets ? env[OPNGW.assets.binding] : null;
    if (assets) {
      const path = new URL(request.url).pathname;
      if (!fetch || !OPNGW.assets.worker) return assets.fetch(request, { redirect: "manual" });
      const read = request.method === "GET" || request.method === "HEAD";
      if (read && !workerFirst(path)) {
        const headers = new Headers(request.headers);
        headers.set("x-opngw-assets", "probe");
        const probe = new Request(request.url, { method: request.method, headers, redirect: "manual" });
        const answer = await assets.fetch(probe);
        if (answer.headers.get("x-opngw-assets-miss") !== "1") return answer;
      }
    }
    if (!fetch) {
      return problem(501, "no_handler", "the main module exports no fetch handler");
    }
    return fetch(request);
  },
};

// `run_worker_first`: true, or patterns (`*` any characters, `!` excludes) that go to the
// Worker before the assets (Cloudflare's semantics).
function workerFirst(path) {
  const rule = OPNGW.assets.run_worker_first;
  if (rule === true) return true;
  if (!Array.isArray(rule)) return false;
  const match = (p) =>
    new RegExp(`^${p.replace(/[.+?^${}()|[\]\\]/g, "\\$&").replaceAll("*", ".*")}$`).test(path);
  const include = rule.filter((p) => !p.startsWith("!"));
  const exclude = rule.filter((p) => p.startsWith("!")).map((p) => p.slice(1));
  return include.some(match) && !exclude.some(match);
}

// D1 migrations (opngw ADR-0122 §5): applied once per isolate before the first request, each
// in one transaction with its row in Wrangler's table; a racing generation fails on the unique
// name and finds it applied.
let migrated = null;
function migrate(env) {
  migrated ??= (async () => {
    for (const db of OPNGW.d1) {
      const d1 = env[db.binding];
      if (!d1 || typeof d1.exec !== "function") continue;
      const table = `"${String(db.table).replaceAll('"', '""')}"`;
      await d1.exec(
        `CREATE TABLE IF NOT EXISTS ${table} (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT UNIQUE, applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP NOT NULL)`,
      );
      const applied = async () =>
        new Set(((await d1.prepare(`SELECT name FROM ${table}`).all()).results ?? []).map((r) => r.name));
      let done = await applied();
      for (const m of db.migrations) {
        if (done.has(m.name)) continue;
        const name = m.name.replaceAll("'", "''");
        const sql = `${m.sql.trim().replace(/;?\s*$/, ";")}\nINSERT INTO ${table} (name) VALUES ('${name}');`;
        try {
          await d1.exec(sql);
        } catch (error) {
          done = await applied();
          if (!done.has(m.name)) throw new Error(`D1 migration ${m.name} of ${db.binding}: ${text(error)}`);
        }
      }
    }
  })().catch((error) => {
    migrated = null;
    throw error;
  });
  return migrated;
}

// An OpenNext cache (opngw ADR-0122 addendum 2026-12-07): what `opennextjs-cloudflare
// populateCache` writes before a deploy, written once per isolate before the first request.
// Only missing keys are written, never overwritten: the keys carry the build id (a new deploy
// gets its own), and an entry the app revalidated since is newer than the build's copy. A failure
// is logged and leaves the entries to the app's own rendering; the next isolate tries again.
let populated = null;
function populate(env) {
  populated ??= (async () => {
    const files = env.OPNGW_POPULATE;
    const value = async (file) => {
      const response = await files.fetch(`http://populate/${file}`);
      if (!response.ok) throw new Error(`value ${file}: ${response.status}`);
      return response;
    };
    const each = async (entries, write) => {
      for (let i = 0; i < entries.length; i += 8) await Promise.all(entries.slice(i, i + 8).map(write));
    };
    const { kv, r2, d1 } = OPNGW.populate;
    if (kv && env[kv.binding]) {
      const store = env[kv.binding];
      const present = new Set();
      for (const prefix of new Set(kv.entries.map((e) => e.key.slice(0, e.key.lastIndexOf("/") + 1)))) {
        let cursor;
        do {
          const page = await store.list({ prefix, cursor });
          for (const key of page.keys) present.add(key.name);
          cursor = page.list_complete ? undefined : page.cursor;
        } while (cursor);
      }
      await each(kv.entries.filter((e) => !present.has(e.key)), async (e) => store.put(e.key, await (await value(e.file)).text()));
    }
    if (r2 && env[r2.binding]) {
      const bucket = env[r2.binding];
      await each(r2.entries, async (e) => {
        if ((await bucket.head(e.key)) === null) await bucket.put(e.key, await (await value(e.file)).arrayBuffer());
      });
    }
    if (d1 && env[d1.binding]) await env[d1.binding].exec(d1.sql);
  })().catch((error) => console.error(`opngw: populating the OpenNext cache: ${text(error)}`));
  return populated;
}

// A Cloudflare `WorkflowEntrypoint` class run with the engine's replay protocol (opngw ADR-0087
// §4): recorded steps return their output, the first new step runs, sleeps and waits suspend.
const SUSPEND = new Promise(() => {});
const UNITS = { millisecond: 1, second: 1e3, minute: 6e4, hour: 36e5, day: 864e5, week: 6048e5, month: 2592e6, year: 31536e6 };
function durationMs(duration) {
  if (typeof duration === "number") return duration;
  const m = /^\s*(\d+(?:\.\d+)?)\s*([a-z]+?)s?\s*$/.exec(String(duration));
  if (!m || !UNITS[m[2]]) throw new TypeError(`invalid duration ${duration}`);
  return Number(m[1]) * UNITS[m[2]];
}
function workflowClass(name, env, ctx) {
  const Class = main[name];
  if (typeof Class !== "function") return null;
  return (body) => runWorkflow(new Class(ctx, withRuntime(env, ctx)), body);
}
async function runWorkflow(workflow, body) {
  const instance = body.instance ?? {};
  const recorded = body.steps ?? {};
  const done = [];
  const outputs = new Map();
  const started = new Map();
  const settled = [];
  let next;
  let wake;
  const suspended = new Promise((resolve) => (wake = resolve));
  const suspend = (what) => {
    if (!next) {
      next = what;
      wake();
    }
    return SUSPEND;
  };
  const replayed = (name) => {
    if (outputs.has(name)) return { found: true, value: outputs.get(name) };
    const step = Object.hasOwn(recorded, name) ? recorded[name] : undefined;
    if (step && Object.hasOwn(step, "output")) return { found: true, value: step.output };
    if (step?.error !== undefined) throw new Error(step.error);
    return { found: false };
  };
  const attempt = async (name, config, fn) => {
    let timer;
    try {
      const work = Promise.resolve().then(fn);
      const bounded = config.timeout
        ? Promise.race([work, new Promise((_, reject) => (timer = setTimeout(() => reject(new Error(`step ${name} timed out`)), durationMs(config.timeout))))])
        : work;
      settled.push(bounded.catch(() => undefined));
      const value = await bounded;
      const output = value === undefined ? null : JSON.parse(JSON.stringify(value));
      done.push({ name, output });
      outputs.set(name, output);
      return output;
    } catch (error) {
      const fatal = error?.name === "NonRetryableError" || error?.constructor?.name === "NonRetryableError";
      const retries = config.retries;
      return suspend({
        kind: "retry",
        name,
        error: text(error),
        ...(fatal
          ? { retries: { limit: 0 } }
          : retries
            ? { retries: { limit: retries.limit, ...(retries.delay !== undefined ? { delay_ms: durationMs(retries.delay) } : {}), ...(retries.backoff ? { backoff: retries.backoff } : {}) } }
            : {}),
      });
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  };
  const step = {
    async do(name, configOrFn, maybeFn) {
      const fn = typeof configOrFn === "function" ? configOrFn : maybeFn;
      const config = typeof configOrFn === "function" ? {} : (configOrFn ?? {});
      const replay = replayed(name);
      if (replay.found) return replay.value;
      if (started.has(name)) return started.get(name);
      if (next) return SUSPEND;
      const promise = attempt(name, config, fn);
      started.set(name, promise);
      return promise;
    },
    async sleep(name, duration) {
      if (replayed(name).found) return;
      return suspend({ kind: "sleep", name, until: new Date(Date.now() + durationMs(duration)).toISOString() });
    },
    async sleepUntil(name, timestamp) {
      if (replayed(name).found) return;
      return suspend({ kind: "sleep", name, until: new Date(timestamp).toISOString() });
    },
    async waitForEvent(name, options) {
      const replay = replayed(name);
      if (replay.found) return { type: options.type, payload: replay.value, timestamp: new Date() };
      return suspend({ kind: "wait", name, event: options.type, ...(options.timeout !== undefined ? { timeout_ms: durationMs(options.timeout) } : {}) });
    },
  };
  const event = { payload: instance.params, timestamp: new Date(instance.created_at ?? Date.now()), instanceId: instance.id };
  const finished = Promise.resolve()
    .then(() => workflow.run(event, step))
    .then((value) => ({ ok: true, value }), (error) => ({ ok: false, error }));
  const outcome = await Promise.race([finished, suspended.then(() => null)]);
  await Promise.allSettled(settled);
  let result;
  if (next) result = next;
  else if (outcome === null) result = { kind: "continue" };
  else if (outcome.ok) result = { kind: "complete", output: outcome.value === undefined ? null : outcome.value };
  else result = { kind: "fail", error: text(outcome.error) };
  return { steps: done, next: result };
}
