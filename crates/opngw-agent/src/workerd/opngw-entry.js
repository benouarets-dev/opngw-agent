// Generated entry module of an opngw isolate (opngw ADR-0087). workerd starts with it; it
// imports the bundle's main module and passes everything on to it, except the runner's
// invocations: `POST /.opngw/v1/scheduled` (a cron fire), `POST /.opngw/v1/workflow` (a
// workflow call), `POST /.opngw/v1/queue` (a batch of a queue, opngw ADR-0090) and
// `POST /.opngw/v1/email` (a received message, opngw ADR-0111 §6), which carry the
// environment's OPNGW_INVOCATION_TOKEN as a bearer token.
import * as main from __MAIN__;
export * from __MAIN__;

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
  const call = handler(kind, env, ctx);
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

export default {
  async fetch(request, env, ctx) {
    const token = env.OPNGW_INVOCATION_TOKEN;
    if (request.method === "POST" && typeof token === "string" && token !== "") {
      const path = new URL(request.url).pathname;
      if (path === "/.opngw/v1/scheduled") return invoke("scheduled", request, env, ctx);
      if (path === "/.opngw/v1/workflow") return invoke("workflow", request, env, ctx);
      if (path === "/.opngw/v1/queue") return invoke("queue", request, env, ctx);
      if (path === "/.opngw/v1/email") return invoke("email", request, env, ctx);
    }
    const fetch = handler("fetch", env, ctx);
    if (!fetch) {
      return problem(501, "no_handler", "the main module exports no fetch handler");
    }
    return fetch(request);
  },
};
