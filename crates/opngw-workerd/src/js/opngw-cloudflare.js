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
// with a bookmark of null; dump() has no equivalent.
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
      throw unsupported("D1 dump()");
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

// R2: multipart uploads are not in the bindings RPC yet.
export function bucket(env) {
  const b = sdk.bucket(env);
  if (typeof b.createMultipartUpload !== "function") {
    b.createMultipartUpload = async () => {
      throw unsupported("R2 createMultipartUpload()");
    };
  }
  if (typeof b.resumeMultipartUpload !== "function") {
    b.resumeMultipartUpload = () => {
      throw unsupported("R2 resumeMultipartUpload()");
    };
  }
  return b;
}

// Service bindings reach the target's fetch; RPC methods of a WorkerEntrypoint are not carried.
export function service(env) {
  const s = sdk.service(env);
  return new Proxy(s, {
    get(target, property, receiver) {
      if (property in target || typeof property === "symbol" || property === "then") {
        return Reflect.get(target, property, receiver);
      }
      return () => Promise.reject(unsupported(`service binding RPC (${String(property)}())`));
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

// Email (opngw ADR-0108 §8): Cloudflare's `send_email` binding — `send(EmailMessage)` with `from`,
// `to` and the raw MIME message — and the structured `send({ from, to, subject, text, html, … })`
// of its Email Service, over the bindings RPC (`POST /v1/email/{name}/messages`).
function base64(text) {
  const bytes = new TextEncoder().encode(text);
  let binary = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  return btoa(binary);
}

function address(value) {
  if (value && typeof value === "object" && "email" in value) {
    return value.name ? `${value.name} <${value.email}>` : value.email;
  }
  return value;
}

export function email(env) {
  const post = async (body) => {
    const response = await env.rpc.fetch(
      `http://opngw-bindings/v1/email/${encodeURIComponent(env.name)}/messages`,
      { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) },
    );
    const text = await response.text();
    let value;
    try {
      value = JSON.parse(text);
    } catch {
      value = { message: text };
    }
    if (!response.ok) {
      const error = new Error(value.message ?? `email: HTTP ${response.status}`);
      error.code = value.error;
      throw error;
    }
    return value;
  };
  const list = (to) => (Array.isArray(to) ? to : [to]).map(address);
  return {
    async send(message) {
      if (message && message.raw !== undefined && message.subject === undefined) {
        const raw = typeof message.raw === "string" ? message.raw : await new Response(message.raw).text();
        const view = await post({ from: address(message.from), to: list(message.to), raw: base64(raw) });
        return { messageId: view.id };
      }
      const view = await post({ ...message, from: address(message.from), to: list(message.to) });
      return { messageId: view.id };
    },
  };
}
