// Generated entry module of an opngw isolate (opngw ADR-0087). workerd starts with it; it
// imports the bundle's main module and passes everything on to it, except the runner's
// invocations: `POST /.opngw/v1/scheduled` (a cron fire) and `POST /.opngw/v1/workflow` (a
// workflow call), which carry the environment's OPNGW_INVOCATION_TOKEN as a bearer token.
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
    }
    const fetch = handler("fetch", env, ctx);
    if (!fetch) {
      return problem(501, "no_handler", "the main module exports no fetch handler");
    }
    return fetch(request);
  },
};
