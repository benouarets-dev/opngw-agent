// Cloudflare's binding APIs on top of the SDK's (opngw ADR-0122 §9): the wrapped bindings of an
// isolate come from here. Methods the SDK lacks for Cloudflare exactness are added; what opngw
// cannot do throws an Error with the code `unsupported_in_opngw` naming the method.
import * as sdk from "opngw:bindings";

function unsupported(what) {
  const error = new Error(`${what} is not supported on opngw (https://developers.opngw.com/reference/wrangler)`);
  error.code = "unsupported_in_opngw";
  return error;
}

// D1: sessions (read replication) are one primary on opngw, so a session is the database itself
// with a bookmark of null. dump() fails as it does on Cloudflare, where only the retired alpha
// databases had it (workerd's d1-api: "dump() is no longer callable").
export function sqlite(env) {
  const db = sdk.sqlite(env);
  if (typeof db.withSession !== "function") {
    db.withSession = () => ({
      prepare: (sql) => db.prepare(sql),
      batch: (statements) => db.batch(statements),
      getBookmark: () => null,
    });
  }
  if (typeof db.dump !== "function") {
    db.dump = async () => {
      throw new Error("D1_DUMP_ERROR: dump() is not available for D1 databases (it applied only to the deprecated alpha databases)");
    };
  }
  return db;
}

// KV: get and getWithMetadata of up to 100 keys at once answer a Map, as Cloudflare's do.
export function kv(env) {
  const namespace = sdk.kv(env);
  for (const method of ["get", "getWithMetadata"]) {
    const one = namespace[method].bind(namespace);
    namespace[method] = async (key, options) => {
      if (!Array.isArray(key)) return one(key, options);
      if (key.length > 100) throw new TypeError("at most 100 keys at once");
      const type = typeof options === "string" ? options : options?.type;
      if (type && type !== "text" && type !== "json") {
        throw new TypeError(`bulk ${method} reads text or json, not ${type}`);
      }
      const entries = await Promise.all(key.map(async (k) => [k, await one(k, options)]));
      return new Map(
        method === "get" ? entries : entries.map(([k, v]) => [k, v && v.value === null ? null : v]),
      );
    };
  }
  return namespace;
}

// The answer of a bindings RPC call as JSON, or its failure as an Error with the code.
async function answered(response, what) {
  const text = await response.text();
  let value;
  try {
    value = text === "" ? {} : JSON.parse(text);
  } catch {
    value = { message: text };
  }
  if (!response.ok) {
    const error = new Error(`${what}: ${value.message ?? value.error?.message ?? `HTTP ${response.status}`}`);
    error.code = value.error?.code ?? value.error ?? response.headers.get("x-opngw-error");
    throw error;
  }
  return value;
}

// R2's httpMetadata and customMetadata as the headers of an upload.
function uploadHeaders(options) {
  const headers = new Headers();
  const http = options?.httpMetadata;
  if (http instanceof Headers) {
    for (const name of ["content-type", "content-language", "content-disposition", "content-encoding", "cache-control"]) {
      const value = http.get(name);
      if (value !== null) headers.set(name, value);
    }
  } else if (http && typeof http === "object") {
    const fields = { contentType: "content-type", contentLanguage: "content-language", contentDisposition: "content-disposition", contentEncoding: "content-encoding", cacheControl: "cache-control" };
    for (const [field, name] of Object.entries(fields)) {
      if (typeof http[field] === "string") headers.set(name, http[field]);
    }
  }
  for (const [name, value] of Object.entries(options?.customMetadata ?? {})) {
    headers.set(`x-opngw-meta-${name}`, String(value));
  }
  return headers;
}

// R2 multipart uploads (opngw ADR-0122 §9): `…/uploads/{key}` of the bindings RPC, the storage
// node's S3 multipart upload.
function multipartUpload(env, b, key, uploadId) {
  const url = (query) =>
    `http://opngw-bindings/v1/buckets/${encodeURIComponent(env.name)}/uploads/${encodeURIComponent(key)}${query}`;
  const id = `?upload_id=${encodeURIComponent(uploadId)}`;
  return {
    key,
    uploadId,
    async uploadPart(partNumber, value) {
      if (!Number.isInteger(partNumber) || partNumber < 1 || partNumber > 10000) {
        throw new RangeError("uploadPart: the part number is 1 to 10000");
      }
      const body =
        value instanceof ReadableStream
          ? value
          : typeof value === "string" || value instanceof ArrayBuffer || ArrayBuffer.isView(value)
            ? value
            : await new Response(value).arrayBuffer();
      const response = await env.rpc.fetch(url(`${id}&part=${partNumber}`), {
        method: "PUT",
        body,
        ...(body instanceof ReadableStream ? { duplex: "half" } : {}),
      });
      const part = await answered(response, "uploadPart");
      return { partNumber, etag: part.etag };
    },
    async abort() {
      const response = await env.rpc.fetch(url(id), { method: "DELETE" });
      await answered(response, "abort");
    },
    async complete(uploadedParts) {
      const parts = (uploadedParts ?? []).map((p) => ({ part: p.partNumber, etag: p.etag }));
      const response = await env.rpc.fetch(url(id), {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ parts }),
      });
      await answered(response, "complete");
      return b.head(key);
    },
  };
}

export function bucket(env) {
  const b = sdk.bucket(env);
  if (typeof b.createMultipartUpload !== "function") {
    b.createMultipartUpload = async (key, options) => {
      const response = await env.rpc.fetch(
        `http://opngw-bindings/v1/buckets/${encodeURIComponent(env.name)}/uploads/${encodeURIComponent(key)}`,
        { method: "POST", headers: uploadHeaders(options) },
      );
      const created = await answered(response, "createMultipartUpload");
      return multipartUpload(env, b, key, created.upload_id);
    };
  }
  if (typeof b.resumeMultipartUpload !== "function") {
    b.resumeMultipartUpload = (key, uploadId) => multipartUpload(env, b, key, uploadId);
  }
  return b;
}

// Tagged JSON values of RPC (the entry module's, opngw ADR-0121 §4).
function bytes64(text) {
  const raw = atob(text);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i++) out[i] = raw.charCodeAt(i);
  return out;
}
function encodeValue(value) {
  if (value === undefined) return { $opngw: "undefined" };
  if (value === null || typeof value === "boolean" || typeof value === "string") return value;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) throw new TypeError("unsupported_value: a number that is not finite");
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) return { $opngw: "bigint", v: BigInt(value).toString() };
    return value;
  }
  if (typeof value === "bigint") return { $opngw: "bigint", v: value.toString() };
  if (value instanceof Date) return { $opngw: "date", v: value.getTime() };
  if (value instanceof ArrayBuffer || ArrayBuffer.isView(value)) {
    const u8 = value instanceof ArrayBuffer ? new Uint8Array(value) : new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    let raw = "";
    for (const b of u8) raw += String.fromCharCode(b);
    return { $opngw: "bytes", v: btoa(raw) };
  }
  if (value instanceof Map) return { $opngw: "map", v: [...value].map(([k, v]) => [encodeValue(k), encodeValue(v)]) };
  if (value instanceof Set) return { $opngw: "set", v: [...value].map(encodeValue) };
  if (value instanceof Error) return { $opngw: "error", name: String(value.name), message: String(value.message) };
  if (Array.isArray(value)) return value.map(encodeValue);
  if (typeof value === "object" && (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)) {
    const out = {};
    for (const [k, v] of Object.entries(value)) out[k] = encodeValue(v);
    return Object.hasOwn(value, "$opngw") ? { $opngw: "object", v: out } : out;
  }
  throw new TypeError(`unsupported_value: ${typeof value} cannot leave the isolate (opngw carries RPC values as JSON)`);
}
function decodeValue(value) {
  if (Array.isArray(value)) return value.map(decodeValue);
  if (value === null || typeof value !== "object") return value;
  if (typeof value.$opngw === "string") {
    switch (value.$opngw) {
      case "undefined": return undefined;
      case "bigint": return BigInt(value.v);
      case "date": return new Date(Number(value.v));
      case "bytes": return bytes64(value.v);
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

// Service bindings (opngw ADR-0122 §9): fetch reaches the target's entrypoint (the binding's
// `entrypoint` class, else its default export); any other member is an RPC call of that
// WorkerEntrypoint, `POST /.opngw/v1/rpc` through the bindings proxy with the arguments and the
// result as tagged JSON. Values are those of structured clone that JSON can carry (no functions,
// RpcTarget stubs or streams); an exception comes back with its name and message.
export function service(env) {
  const s = sdk.service(env);
  const call = async (method, args) => {
    const response = await s.fetch("http://service/.opngw/v1/rpc", {
      method: "POST",
      headers: { "content-type": "application/json", "x-opngw-rpc": "1" },
      body: JSON.stringify({ method, args: args.map(encodeValue) }),
    });
    const text = await response.text();
    let value;
    try {
      value = JSON.parse(text);
    } catch {
      value = null;
    }
    if (!value || typeof value !== "object" || (!("result" in value) && !value.exception)) {
      throw new Error(`service binding RPC ${method}(): the target answered ${response.status} without an RPC result (is it a Worker on opngw?)`);
    }
    if (value.exception) {
      const error = new Error(String(value.exception.message ?? ""));
      error.name = String(value.exception.name ?? "Error");
      throw error;
    }
    return decodeValue(value.result);
  };
  return new Proxy(s, {
    get(target, property, receiver) {
      if (property in target || typeof property === "symbol" || property === "then") {
        return Reflect.get(target, property, receiver);
      }
      if (property === "connect") {
        return () => {
          throw unsupported("service binding connect()");
        };
      }
      return (...args) => call(String(property), args);
    },
  });
}

export function queue(env) {
  return sdk.queue(env);
}
export function workflow(env) {
  return sdk.workflow(env);
}
export function durable_object(env) {
  return sdk.durable_object(env);
}
export function postgres(env) {
  return sdk.postgres(env);
}

// Email (opngw ADR-0117): Cloudflare's `send_email` binding — `send(EmailMessage)` with `from`,
// `to` and the raw MIME message — and the structured `send({ from, to, subject, text, html, … })`
// of its Email Service, over the bindings RPC (`POST /v1/email/{name}/send` and `…/send_raw`),
// answering `{ messageId }` and throwing errors with Cloudflare's `E_*` code.
function base64(bytes) {
  let binary = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(binary);
}

function bytesOf(value) {
  if (typeof value === "string") return new TextEncoder().encode(value);
  if (ArrayBuffer.isView(value)) return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  return new Uint8Array(value);
}

// An `EmailAddress` (`{ email, name }`) becomes the RPC's `{ address, name }`.
function address(value) {
  if (value && typeof value === "object" && "email" in value) {
    return { address: value.email, name: value.name ?? "" };
  }
  return value;
}

function attachment(value) {
  const out = {
    // Cloudflare's: string content is base64 already.
    content: typeof value.content === "string" ? value.content : base64(bytesOf(value.content)),
    filename: value.filename,
    type: value.type ?? value.contentType ?? "application/octet-stream",
    disposition: value.disposition ?? "attachment",
  };
  if (value.contentId !== undefined) out.content_id = value.contentId;
  return out;
}

export function email(env) {
  const post = async (call, body) => {
    const response = await env.rpc.fetch(
      `http://opngw-bindings/v1/email/${encodeURIComponent(env.name)}/${call}`,
      { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) },
    );
    const text = await response.text();
    let value;
    try {
      value = JSON.parse(text);
    } catch {
      value = {};
    }
    if (!response.ok) {
      const error = new Error(value.error?.message ?? (text || `email: HTTP ${response.status}`));
      error.code = value.error?.code;
      throw error;
    }
    return { messageId: value.message_id };
  };
  const list = (value) => (Array.isArray(value) ? value.map(address) : address(value));
  return {
    async send(message) {
      if (message && message.raw !== undefined && message.subject === undefined) {
        const raw = typeof message.raw === "string" ? message.raw : await new Response(message.raw).text();
        const recipients = Array.isArray(message.to) ? message.to : [message.to];
        return post("send_raw", { from: message.from, recipients, mime_message: raw });
      }
      const body = { from: address(message.from), subject: message.subject };
      for (const field of ["to", "cc", "bcc"]) {
        if (message[field] !== undefined) body[field] = list(message[field]);
      }
      if (message.replyTo !== undefined) body.reply_to = address(message.replyTo);
      for (const field of ["text", "html", "headers", "unsubscribe"]) {
        if (message[field] !== undefined) body[field] = message[field];
      }
      if (message.attachments !== undefined) body.attachments = message.attachments.map(attachment);
      return post("send", body);
    },
  };
}

// Vectorize (opngw ADR-0126): the SDK's index has Cloudflare's methods and shapes (describe,
// query, queryById, insert, upsert, deleteByIds, getByIds) over the bindings RPC.
export function vectorize(env) {
  return sdk.vectorize(env);
}

// Browser Run (opngw ADR-0130): the SDK's binding has Cloudflare's shape for
// @cloudflare/puppeteer and @cloudflare/playwright (fetch on Cloudflare's paths, acquire, launch,
// connectSession, listSessions, getSession, closeSession, history, limits, quickAction).
export function browser(env) {
  return sdk.browser(env);
}

// Images (opngw ADR-0131): the SDK's binding has Cloudflare's chain (input, transform, draw,
// output with response/image/contentType) and info over the bindings RPC.
export function images(env) {
  return sdk.images(env);
}

// Stream (opngw ADR-0131 §7): the SDK's binding has Cloudflare's shape (video(id).details,
// upload, createDirectUpload, videos.list, watermarks …) over the bindings RPC.
export function stream(env) {
  return sdk.stream(env);
}

// Media (opngw ADR-0131 §7): the SDK's binding has Cloudflare's chain
// (input(stream).transform(…).output(…)) over the bindings RPC.
export function media(env) {
  return sdk.media(env);
}

// Realtime (opngw ADR-0156): TURN credentials, Cloudflare's SFU calls and meetings of the
// environment over the bindings RPC.
export function realtime(env) {
  return sdk.realtime(env);
}

// Analytics Engine (opngw ADR-0140): writeDataPoint with Cloudflare's limits and errors over the
// bindings RPC; the entry module gives each invocation its own dataset whose writes go out
// together after the response (ctx.waitUntil).
export function analytics_engine(env) {
  return sdk.analytics_engine(env);
}
