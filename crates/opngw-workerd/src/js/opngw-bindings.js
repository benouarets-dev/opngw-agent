// src/errors.ts
var OpngwError = class extends Error {
  name = "OpngwError";
  /** Machine-readable code: the RPC error code (`invalid`, `not_found`, …) or one of the SDK's. */
  code;
  /** HTTP status of the RPC response, `0` for errors raised before or without a request. */
  status;
  constructor(code, message, status = 0, options) {
    super(message, options);
    this.code = code;
    this.status = status;
  }
};
var BindingNotFoundError = class extends OpngwError {
  name = "BindingNotFoundError";
};
var WrongKindError = class extends OpngwError {
  name = "WrongKindError";
};
var InvalidRequestError = class extends OpngwError {
  name = "InvalidRequestError";
};
var NotFoundError = class extends OpngwError {
  name = "NotFoundError";
};
var ObjectNotFoundError = class extends NotFoundError {
  name = "ObjectNotFoundError";
};
var InstanceNotFoundError = class extends NotFoundError {
  name = "InstanceNotFoundError";
};
var WorkflowNotFoundError = class extends NotFoundError {
  name = "WorkflowNotFoundError";
};
var MessageNotFoundError = class extends NotFoundError {
  name = "MessageNotFoundError";
};
var RejectedError = class extends OpngwError {
  name = "RejectedError";
};
var RateLimitedError = class extends OpngwError {
  name = "RateLimitedError";
  retryAfter;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.retryAfter = options?.retryAfter;
  }
};
var EmailSendError = class extends OpngwError {
  name = "EmailSendError";
  retryAfter;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.retryAfter = options?.retryAfter;
  }
};
var InstanceExistsError = class extends OpngwError {
  name = "InstanceExistsError";
};
var InstanceFinishedError = class extends OpngwError {
  name = "InstanceFinishedError";
};
var InstanceBusyError = class extends OpngwError {
  name = "InstanceBusyError";
};
var UnknownCallError = class extends OpngwError {
  name = "UnknownCallError";
};
var MethodNotAllowedError = class extends OpngwError {
  name = "MethodNotAllowedError";
  /** The `allow` header of the answer, if any. */
  allow;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.allow = options?.allow;
  }
};
var PreconditionFailedError = class extends OpngwError {
  name = "PreconditionFailedError";
};
var NotModifiedError = class extends OpngwError {
  name = "NotModifiedError";
};
var RangeNotSatisfiableError = class extends OpngwError {
  name = "RangeNotSatisfiableError";
  size;
  constructor(code, message, status = 0, options) {
    super(code, message, status, options);
    this.size = options?.size;
  }
};
var TooLargeError = class extends OpngwError {
  name = "TooLargeError";
};
var FullError = class extends OpngwError {
  name = "FullError";
};
var UnavailableError = class extends OpngwError {
  name = "UnavailableError";
};
var TimeoutError = class extends OpngwError {
  name = "TimeoutError";
};
var SqliteError = class extends OpngwError {
  name = "SqliteError";
};
var ConfigurationError = class extends OpngwError {
  name = "ConfigurationError";
};
var UnsupportedError = class extends OpngwError {
  name = "UnsupportedError";
};

// src/base64.ts
var ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
var LOOKUP = new Uint8Array(128).fill(255);
for (let i = 0; i < ALPHABET.length; i++) LOOKUP[ALPHABET.charCodeAt(i)] = i;
function encodeBase64(bytes2) {
  let out = "";
  let i = 0;
  for (; i + 2 < bytes2.length; i += 3) {
    const n = bytes2[i] << 16 | bytes2[i + 1] << 8 | bytes2[i + 2];
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + ALPHABET[n >> 6 & 63] + ALPHABET[n & 63];
  }
  const rest = bytes2.length - i;
  if (rest === 1) {
    const n = bytes2[i] << 16;
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + "==";
  } else if (rest === 2) {
    const n = bytes2[i] << 16 | bytes2[i + 1] << 8;
    out += ALPHABET[n >> 18 & 63] + ALPHABET[n >> 12 & 63] + ALPHABET[n >> 6 & 63] + "=";
  }
  return out;
}
function decodeBase64(text) {
  const clean = text.replace(/[\s=]/g, "");
  const out = new Uint8Array(Math.floor(clean.length * 3 / 4));
  let bits = 0;
  let value = 0;
  let o = 0;
  for (let i = 0; i < clean.length; i++) {
    const code = clean.charCodeAt(i);
    const v = code < 128 ? LOOKUP[code] : 255;
    if (v === 255) throw new TypeError("invalid base64");
    value = value << 6 | v;
    bits += 6;
    if (bits >= 8) {
      bits -= 8;
      out[o++] = value >> bits & 255;
    }
  }
  return out.subarray(0, o);
}

// src/values.ts
var WireBigInt = class {
  constructor(value) {
    this.value = value;
  }
};
function encodeValue(value) {
  if (value === null || value === void 0) return null;
  switch (typeof value) {
    case "number":
      if (!Number.isFinite(value)) throw new TypeError(`cannot bind ${String(value)}`);
      return value;
    case "string":
      return value;
    case "boolean":
      return value ? 1 : 0;
    case "bigint":
      return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : new WireBigInt(value);
  }
  if (value instanceof Uint8Array) return { blob: encodeBase64(value) };
  if (value instanceof ArrayBuffer) return { blob: encodeBase64(new Uint8Array(value)) };
  throw new TypeError(`cannot bind a value of type ${Object.prototype.toString.call(value)}`);
}
function decodeValue(value) {
  if (value === null || typeof value === "number" || typeof value === "string") return value;
  if (typeof value === "boolean") return value ? 1 : 0;
  if (typeof value === "object" && "blob" in value && typeof value.blob === "string") {
    return decodeBase64(value.blob);
  }
  throw new TypeError(`unexpected value in a SQLite result: ${JSON.stringify(value)}`);
}
var bigintTag;
function tag() {
  if (!bigintTag) {
    const t = `opngw-bigint-${Math.random().toString(36).slice(2)}:`;
    bigintTag = { tag: t, mark: "\0" + t, text: new RegExp(`"\\\\u0000${t}(-?\\d+)"`, "g") };
  }
  return bigintTag;
}
function toJson(body) {
  let used;
  const text = JSON.stringify(body, (_key, value) => {
    if (!(value instanceof WireBigInt)) return value;
    used ??= tag();
    return used.mark + value.value.toString();
  });
  return used ? text.replace(used.text, "$1") : text;
}

// src/images.ts
var ImagesError = class extends Error {
  name = "ImagesError";
  code;
  constructor(code, message, options) {
    super(`IMAGES_TRANSFORM_ERROR ${code}: ${message}`, options);
    this.code = code;
  }
};
var FORMATS = {
  avif: "image/avif",
  webp: "image/webp",
  jpeg: "image/jpeg",
  jpg: "image/jpeg",
  png: "image/png",
  gif: "image/gif"
};
function outputMimeType(format) {
  if (typeof format !== "string" || !format) throw new ImagesError(9401, "output format is missing");
  const f = format.toLowerCase();
  const mime = FORMATS[f] ?? (Object.values(FORMATS).includes(f) ? f : void 0);
  if (mime) return mime;
  if (f === "rgb" || f === "rgba")
    throw new ImagesError(9432, `output format ${format} is not supported`);
  throw new ImagesError(9401, `unknown output format ${format}`);
}
async function readAll(stream2, options) {
  const chunks = [];
  let size = 0;
  const reader = stream2.getReader();
  for (; ; ) {
    const { done, value } = await reader.read();
    if (done) break;
    chunks.push(value);
    size += value.length;
  }
  const out = new Uint8Array(size);
  let at = 0;
  for (const c of chunks) {
    out.set(c, at);
    at += c.length;
  }
  if (options?.encoding !== "base64") return out;
  const binary = atob(new TextDecoder().decode(out).replace(/\s+/g, ""));
  return Uint8Array.from(binary, (c) => c.charCodeAt(0));
}
function streamOf(bytes2) {
  return new ReadableStream({
    start(controller) {
      controller.enqueue(bytes2);
      controller.close();
    }
  });
}
var ImageTransformationResult = class {
  constructor(bytes2, type) {
    this.bytes = bytes2;
    this.type = type;
  }
  /** The image as a response with its `content-type` (and the headers given). */
  response(options) {
    const headers = new Headers(options?.headers);
    headers.set("content-type", this.type);
    return new Response(this.bytes, { headers });
  }
  contentType() {
    return this.type;
  }
  /** The image's bytes; base64 text with `encoding: "base64"`. */
  image(options) {
    if (options?.encoding !== "base64") return streamOf(this.bytes);
    let binary = "";
    for (const b of this.bytes) binary += String.fromCharCode(b);
    return streamOf(new TextEncoder().encode(btoa(binary)));
  }
};
var ImageTransformer = class _ImageTransformer {
  constructor(backend, input, inputOptions) {
    this.backend = backend;
    this.input = input;
    this.inputOptions = inputOptions;
  }
  transforms = [];
  draws = [];
  bytes;
  transform(transform) {
    this.transforms.push({ ...transform });
    return this;
  }
  /** Draws an image (or another chain's result, its transformations applied) over this one. */
  draw(image, options = {}) {
    this.draws.push({ source: image, options: { ...options } });
    return this;
  }
  /** Runs the chain and returns the image in `options.format`. */
  async output(options) {
    const output = { ...options, format: outputMimeType(options?.format) };
    const wire = { transforms: this.transforms, draws: [], output };
    const parts = [];
    for (const [i, d] of this.draws.entries()) {
      const { composite, ...rest } = d.options;
      if (composite !== void 0 && composite !== "over")
        throw new ImagesError(9432, `composite ${composite} is not supported`);
      let transforms = [];
      if (d.source instanceof _ImageTransformer) {
        if (d.source.draws.length) throw new ImagesError(9432, "nested draws are not supported");
        transforms = d.source.transforms;
        parts.push(await d.source.read());
      } else parts.push(await readAll(d.source));
      wire.draws.push({ image: `draw-${i}`, transforms, ...rest });
    }
    const answer = await this.backend.transform(wire, await this.read(), parts);
    return new ImageTransformationResult(answer.body, answer.contentType);
  }
  read() {
    this.bytes ??= readAll(this.input, this.inputOptions);
    return this.bytes;
  }
};
var ImagesBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "images";
  /** Format, size and dimensions of an image (SVG: the format only). */
  async info(stream2, options) {
    return await this.backend.info(await readAll(stream2, options));
  }
  /** Starts a chain of transformations on an image. */
  input(stream2, options) {
    return new ImageTransformer(this.backend, stream2, options);
  }
  /** Text overlays are not supported on opngw: throws ImagesError 9432. */
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  text(content, options) {
    throw new ImagesError(9432, "text overlays are not supported");
  }
};

// src/stream.ts
var StreamError = class extends Error {
  name = "StreamError";
  code;
  statusCode;
  constructor(code, statusCode, message, options) {
    super(message, options);
    this.code = code;
    this.statusCode = statusCode;
  }
};
var StreamInternalError = class extends StreamError {
  name = "InternalError";
};
var StreamBadRequestError = class extends StreamError {
  name = "BadRequestError";
};
var StreamNotFoundError = class extends StreamError {
  name = "NotFoundError";
};
var StreamForbiddenError = class extends StreamError {
  name = "ForbiddenError";
};
var StreamRateLimitedError = class extends StreamError {
  name = "RateLimitedError";
};
var StreamMaxFileSizeError = class extends StreamError {
  name = "MaxFileSizeError";
};
var BAD_REQUEST = 10006;
function streamError(statusCode, code, message, number) {
  const n = number ?? statusCode;
  switch (code) {
    case "stream_bad_request":
      return new StreamBadRequestError(n, statusCode, message);
    case "stream_not_found":
    case "binding_not_found":
    case "unknown_call":
      return new StreamNotFoundError(n, statusCode, message);
    case "stream_forbidden":
    case "denied":
      return new StreamForbiddenError(n, statusCode, message);
    case "stream_rate_limited":
      return new StreamRateLimitedError(n, statusCode, message);
    case "stream_max_file_size":
      return new StreamMaxFileSizeError(n, statusCode, message);
    default:
      return new StreamInternalError(n, statusCode, message);
  }
}
var enc = encodeURIComponent;
async function json(backend, method, path, body) {
  const res = await backend.call(
    method,
    path,
    body === void 0 ? void 0 : JSON.stringify(body),
    body === void 0 ? void 0 : "application/json"
  );
  return await res.json();
}
function time(value) {
  return value instanceof Date ? value.getTime() : value;
}
async function readAll2(stream2) {
  if (stream2 instanceof Uint8Array) return stream2;
  return new Uint8Array(await new Response(stream2).arrayBuffer());
}
var StreamScopedDownloads = class {
  constructor(backend, id) {
    this.backend = backend;
    this.id = id;
  }
  /** Starts the download (only `default`, the MP4, exists on opngw). */
  generate(downloadType = "default") {
    return json(this.backend, "POST", `videos/${enc(this.id)}/downloads`, { type: downloadType });
  }
  get() {
    return json(this.backend, "GET", `videos/${enc(this.id)}/downloads`);
  }
  /** Removes the download; only `default` (the MP4) exists on opngw. */
  async delete(downloadType = "default") {
    if (downloadType !== "default")
      throw new StreamBadRequestError(BAD_REQUEST, 400, "only the default (MP4) download exists");
    await this.backend.call("DELETE", `videos/${enc(this.id)}/downloads`);
  }
};
var StreamScopedCaptions = class {
  constructor(backend, id) {
    this.backend = backend;
    this.id = id;
  }
  /** Uploads a WebVTT caption for a language. */
  async upload(language, input) {
    const body = typeof input === "string" ? input : await readAll2(input);
    const res = await this.backend.call(
      "PUT",
      `videos/${enc(this.id)}/captions/${enc(language)}`,
      body,
      "text/vtt"
    );
    return await res.json();
  }
  /** Generated captions need AI models opngw does not run: the call answers BadRequestError. */
  generate(language) {
    return json(
      this.backend,
      "POST",
      `videos/${enc(this.id)}/captions/${enc(language)}/generate`,
      {}
    );
  }
  list(language) {
    const q = language === void 0 ? "" : `?language=${enc(language)}`;
    return json(this.backend, "GET", `videos/${enc(this.id)}/captions${q}`);
  }
  /** The caption's WebVTT text. */
  async get(language) {
    const res = await this.backend.call(
      "GET",
      `videos/${enc(this.id)}/captions/${enc(language)}/vtt`
    );
    return res.body ?? new Response("").body;
  }
  async delete(language) {
    await this.backend.call("DELETE", `videos/${enc(this.id)}/captions/${enc(language)}`);
  }
};
var StreamVideoHandle = class {
  constructor(backend, id) {
    this.backend = backend;
    this.id = id;
    this.downloads = new StreamScopedDownloads(backend, id);
    this.captions = new StreamScopedCaptions(backend, id);
  }
  downloads;
  captions;
  details() {
    return json(this.backend, "GET", `videos/${enc(this.id)}`);
  }
  update(params) {
    return json(this.backend, "POST", `videos/${enc(this.id)}`, params);
  }
  async delete() {
    await this.backend.call("DELETE", `videos/${enc(this.id)}`);
  }
  /** A signed playback token for the video. */
  async generateToken(options = {}) {
    const body = {
      ...options,
      expiresAt: time(options.expiresAt),
      notBefore: time(options.notBefore)
    };
    return (await json(this.backend, "POST", `videos/${enc(this.id)}/token`, body)).token;
  }
};
var StreamVideos = class {
  constructor(backend) {
    this.backend = backend;
  }
  list(params = {}) {
    const q = new URLSearchParams();
    for (const [k, v] of Object.entries(params)) if (v !== void 0) q.set(k, String(v));
    const s = q.toString();
    return json(this.backend, "GET", s ? `videos?${s}` : "videos");
  }
};
var StreamWatermarks = class {
  constructor(backend) {
    this.backend = backend;
  }
  /** A watermark profile from an image; a URL is refused (upload the image). */
  async generate(input, params = {}) {
    if (typeof input === "string")
      throw new StreamBadRequestError(
        BAD_REQUEST,
        400,
        "watermarks from a URL are not supported on opngw; upload the image"
      );
    const form = new FormData();
    form.append("file", new Blob([await readAll2(input)]), "watermark");
    for (const [k, v] of Object.entries(params)) if (v !== void 0) form.append(k, String(v));
    const res = await this.backend.call("POST", "watermarks", form);
    return await res.json();
  }
  list() {
    return json(this.backend, "GET", "watermarks");
  }
  get(watermarkId) {
    return json(this.backend, "GET", `watermarks/${enc(watermarkId)}`);
  }
  async delete(watermarkId) {
    await this.backend.call("DELETE", `watermarks/${enc(watermarkId)}`);
  }
};
var StreamBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
    this.videos = new StreamVideos(backend);
    this.watermarks = new StreamWatermarks(backend);
  }
  kind = "stream";
  videos;
  watermarks;
  video(id) {
    return new StreamVideoHandle(this.backend, id);
  }
  /** Copies a video from a URL. */
  upload(url, params = {}) {
    return json(this.backend, "POST", "upload", { ...params, url });
  }
  /** A one-time upload URL for a client; `maxDurationSeconds` is required. */
  createDirectUpload(params) {
    if (typeof params?.maxDurationSeconds !== "number")
      return Promise.reject(
        new StreamBadRequestError(BAD_REQUEST, 400, "maxDurationSeconds is required")
      );
    return json(this.backend, "POST", "direct_upload", params);
  }
  /** A new video from part of another (opngw's addition; Cloudflare's REST API has it). */
  clip(id, params) {
    return json(this.backend, "POST", "clip", { ...params, id });
  }
};

// src/media.ts
var MediaError = class extends Error {
  name = "MediaError";
  code;
  constructor(code, message, options) {
    super(message, options);
    this.code = code;
  }
};
var MEDIA_MAX_INPUT = 1e8;
var MODES = ["video", "spritesheet", "frame", "audio"];
var FITS = ["contain", "cover", "scale-down"];
function checkMediaOptions(options) {
  const bad = (m) => new MediaError(9401, m);
  for (const side of ["width", "height"]) {
    const v = options.transform[side];
    if (v === void 0) continue;
    if (!Number.isInteger(v) || v < 10 || v > 2e3) throw bad(`${side} must be 10\u20132000`);
  }
  const fit = options.transform.fit;
  if (fit !== void 0 && !FITS.includes(fit))
    throw bad("fit must be contain, cover or scale-down");
  const mode = options.output.mode ?? "video";
  if (!MODES.includes(mode)) throw bad("mode must be video, frame, spritesheet or audio");
  const format = options.output.format;
  if (format !== void 0) {
    const ok = mode === "frame" ? format === "jpg" || format === "png" : mode === "audio" && format === "m4a";
    if (!ok) throw bad("format is jpg or png for frames and m4a for audio");
  }
  if (options.output.audio === false && mode === "audio")
    throw bad("audio cannot be false in audio mode");
  const count = options.output.imageCount;
  if (count !== void 0 && (!Number.isInteger(count) || count < 1 || count > 100))
    throw bad("imageCount must be 1\u2013100");
}
async function readAll3(stream2) {
  const chunks = [];
  let size = 0;
  const reader = stream2.getReader();
  for (; ; ) {
    const { done, value } = await reader.read();
    if (done) break;
    size += value.length;
    if (size > MEDIA_MAX_INPUT) {
      await reader.cancel();
      throw new MediaError(9402, "the input is larger than 100 MB");
    }
    chunks.push(value);
  }
  const out = new Uint8Array(size);
  let at = 0;
  for (const c of chunks) {
    out.set(c, at);
    at += c.length;
  }
  return out;
}
var MediaTransformationResult = class {
  constructor(run) {
    this.run = run;
  }
  answer;
  result() {
    this.answer ??= this.run();
    return this.answer;
  }
  /** The output's bytes. */
  async media() {
    const { body } = await this.result();
    return new ReadableStream({
      start(controller) {
        controller.enqueue(body);
        controller.close();
      }
    });
  }
  /** The output as a response with its `content-type`. */
  async response() {
    const { body, contentType } = await this.result();
    return new Response(body, {
      headers: { "content-type": contentType }
    });
  }
  async contentType() {
    return (await this.result()).contentType;
  }
};
var MediaTransformationGenerator = class {
  constructor(transformer) {
    this.transformer = transformer;
  }
  output(output = {}) {
    return this.transformer.output(output);
  }
};
var MediaTransformer = class {
  constructor(backend, input) {
    this.backend = backend;
    this.input = input;
  }
  options = {};
  used = false;
  transform(transform = {}) {
    this.options = { ...transform };
    return new MediaTransformationGenerator(this);
  }
  /** The output; the options are checked here, the input is read and sent on the first read. */
  output(output = {}) {
    if (this.used) throw new MediaError(9401, "the input was already used; call input() again");
    this.used = true;
    const wire = { transform: this.options, output: { ...output } };
    checkMediaOptions(wire);
    return new MediaTransformationResult(
      async () => this.backend.transform(wire, await readAll3(this.input))
    );
  }
};
var MediaBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "media";
  /** Starts a transformation of a video (or audio) input. */
  input(media2) {
    return new MediaTransformer(this.backend, media2);
  }
};

// src/transport.ts
var HTTP_METADATA_HEADERS = [
  ["contentType", "content-type"],
  ["contentLanguage", "content-language"],
  ["contentDisposition", "content-disposition"],
  ["contentEncoding", "content-encoding"],
  ["cacheControl", "cache-control"]
];
var CONDITION_HEADERS = [
  ["ifMatch", "if-match"],
  ["ifNoneMatch", "if-none-match"],
  ["ifUnmodifiedSince", "if-unmodified-since"],
  ["ifModifiedSince", "if-modified-since"]
];
var META_PREFIX = "x-opngw-meta-";
var VERSION_HEADER = "x-opngw-version-id";
var KV_METADATA_HEADER = "x-opngw-kv-metadata";
var KV_EXPIRATION_HEADER = "x-opngw-kv-expiration";
var ERROR_HEADER = "x-opngw-error";
function codeOfStatus(status, kind) {
  switch (status) {
    case 304:
      return "not_modified";
    case 400:
      return kind.sqlite ? "sql" : "invalid";
    case 404:
      return kind.object ? "object_not_found" : kind.key ? "key_not_found" : "binding_not_found";
    case 405:
      return "method_not_allowed";
    case 409:
      return "wrong_kind";
    case 412:
      return "precondition_failed";
    case 413:
      return "too_large";
    case 429:
      return "rate_limited";
    case 507:
      return "full";
    case 416:
      return "range_not_satisfiable";
    case 502:
    case 503:
      return "unavailable";
    case 408:
    case 504:
      return "timeout";
  }
  return `http_${status}`;
}
async function errorFromResponse(response, context, kind = {}) {
  let code = "";
  let message = "";
  try {
    const body = await response.json();
    if (typeof body.error?.code === "string") code = body.error.code;
    if (typeof body.error?.message === "string") message = body.error.message;
  } catch {
  }
  code ||= response.headers.get(ERROR_HEADER) ?? "";
  code ||= codeOfStatus(response.status, kind);
  message ||= response.statusText || `HTTP ${response.status}`;
  const text = `${context}: ${message}`;
  const status = response.status;
  if (/^E_[A-Z0-9_]+$/.test(code)) {
    const seconds = Number(response.headers.get("retry-after") ?? "");
    return new EmailSendError(
      code,
      message,
      status,
      response.headers.has("retry-after") && Number.isFinite(seconds) && seconds >= 0 ? { retryAfter: seconds } : {}
    );
  }
  switch (code) {
    case "invalid":
      return new InvalidRequestError(code, text, status);
    case "binding_not_found":
      return new BindingNotFoundError(code, text, status);
    case "object_not_found":
      return new ObjectNotFoundError(code, text, status);
    case "not_found":
      return kind.object && !/binding/i.test(message) ? new ObjectNotFoundError(code, text, status) : new BindingNotFoundError(code, text, status);
    case "unknown_call":
      return new UnknownCallError(code, text, status);
    case "method_not_allowed": {
      const allow = response.headers.get("allow");
      return new MethodNotAllowedError(code, text, status, allow ? { allow } : {});
    }
    case "wrong_kind":
      return new WrongKindError(code, text, status);
    case "precondition_failed":
      return new PreconditionFailedError(code, text, status);
    case "not_modified":
      return new NotModifiedError(code, text, status);
    case "too_large":
      return new TooLargeError(code, text, status);
    case "range_not_satisfiable": {
      const m = /^bytes \*\/(\d+)$/.exec(response.headers.get("content-range") ?? "");
      return new RangeNotSatisfiableError(code, text, status, m ? { size: Number(m[1]) } : {});
    }
    case "full":
      return new FullError(code, text, status);
    case "instance_not_found":
      return new InstanceNotFoundError(code, text, status);
    case "workflow_not_found":
      return new WorkflowNotFoundError(code, text, status);
    case "instance_exists":
      return new InstanceExistsError(code, text, status);
    case "instance_finished":
      return new InstanceFinishedError(code, text, status);
    case "busy":
      return new InstanceBusyError(code, text, status);
    case "message_not_found":
      return new MessageNotFoundError(code, text, status);
    case "from_not_allowed":
    case "destination_not_allowed":
    case "domain_not_verified":
    case "recipient_suppressed":
      return new RejectedError(code, text, status);
    case "rate_limited":
    case "queue_full":
    case "too_many_sessions": {
      const seconds = Number(response.headers.get("retry-after") ?? "");
      return new RateLimitedError(
        code,
        text,
        status,
        response.headers.has("retry-after") && Number.isFinite(seconds) && seconds >= 0 ? { retryAfter: seconds } : {}
      );
    }
    case "unavailable":
    case "overloaded":
      return new UnavailableError(code, text, status);
    case "unsupported_value":
      return new UnsupportedError(code, text, status);
    case "timeout":
      return new TimeoutError(code, text, status);
  }
  return kind.sqlite ? new SqliteError(code, text, status) : new OpngwError(code, text, status);
}
function networkError(context, cause) {
  const detail = cause instanceof Error ? cause.message : String(cause);
  return new UnavailableError("unavailable", `${context}: ${detail}`, 0, { cause });
}
var UNRESERVED = /^[A-Za-z0-9\-._~]$/;
function encodeKey(key) {
  let out = "";
  for (const byte of new TextEncoder().encode(key)) {
    const c = String.fromCharCode(byte);
    out += c === "/" || UNRESERVED.test(c) ? c : `%${byte.toString(16).toUpperCase().padStart(2, "0")}`;
  }
  const segments = out.split("/");
  return segments.some((s) => s === "." || s === "..") ? segments.join("%2F") : out;
}
var BindingsRpc = class {
  baseUrl;
  fetch;
  constructor(baseUrl, fetchImpl) {
    this.baseUrl = baseUrl.replace(/\/+$/, "");
    this.fetch = fetchImpl ?? ((input, init) => globalThis.fetch(input, init));
  }
  async call(url, init, context) {
    let response;
    try {
      response = await this.fetch(url, init);
    } catch (cause) {
      throw networkError(context, cause);
    }
    return response;
  }
  async expectOk(response, context, kind = {}) {
    if (!response.ok) throw await errorFromResponse(response, context, kind);
    return response;
  }
  async listBindings() {
    const ctx = "bindings";
    const res = await this.expectOk(await this.call(`${this.baseUrl}/v1/bindings`, {}, ctx), ctx);
    return await res.json();
  }
  // --- SQLite -------------------------------------------------------------------------------
  sqliteUrl(name) {
    return `${this.baseUrl}/v1/sqlite/${encodeURIComponent(name)}/query`;
  }
  /**
   * `POST /v1/sqlite/{name}/query`: one statement, or a batch in one transaction; `session` is
   * the `x-opngw-session` header (none outside a session).
   */
  sqliteQuery(name, statements, session) {
    return postSqliteQuery(
      this.fetch,
      this.sqliteUrl(name),
      session === void 0 ? {} : { "x-opngw-session": session },
      statements,
      `sqlite ${name}`
    );
  }
  // --- Buckets ------------------------------------------------------------------------------
  objectUrl(name, key, versionId) {
    const version = versionId === void 0 ? "" : `?version_id=${encodeURIComponent(versionId)}`;
    return `${this.baseUrl}/v1/buckets/${encodeURIComponent(name)}/objects/${encodeKey(key)}${version}`;
  }
  /**
   * `GET`/`HEAD` of an object; `null` for a missing object (`object_not_found`). A missing
   * binding throws `BindingNotFoundError`, also for `HEAD` (by the `x-opngw-error` header); a
   * failed condition throws `PreconditionFailedError` (412) or `NotModifiedError` (304).
   */
  async bucketGet(name, key, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    if (options.range) headers.range = options.range;
    for (const [field, header] of CONDITION_HEADERS) {
      const value = options[field];
      if (value) headers[header] = value;
    }
    const res = await this.call(
      this.objectUrl(name, key, options.versionId),
      { method: options.head ? "HEAD" : "GET", headers },
      ctx
    );
    if (res.status !== 200 && res.status !== 206) {
      const err = await errorFromResponse(res, ctx, { object: true });
      if (err instanceof ObjectNotFoundError) return null;
      throw err;
    }
    return { object: objectFromHeaders(key, res.headers), body: options.head ? null : res.body };
  }
  /** `PUT` of an object; a condition that does not hold throws `PreconditionFailedError`. */
  async bucketPut(name, key, body, options) {
    const ctx = `bucket ${name}`;
    const headers = {};
    for (const [field, header] of CONDITION_HEADERS) {
      const value = options.conditions?.[field];
      if (value) headers[header] = value;
    }
    for (const [field, header] of HTTP_METADATA_HEADERS) {
      const value = options.httpMetadata?.[field];
      if (value) headers[header] = value;
    }
    for (const [k, v] of Object.entries(options.customMetadata ?? {})) {
      headers[META_PREFIX + k.toLowerCase()] = v;
    }
    const init = { method: "PUT", headers, body };
    if (body instanceof ReadableStream) init.duplex = "half";
    const res = await this.expectOk(await this.call(this.objectUrl(name, key), init, ctx), ctx);
    const stored = await res.json();
    const out = {
      key: stored.key || key,
      size: stored.size,
      etag: stored.etag.replace(/"/g, "")
    };
    const version = stored.version_id ?? res.headers.get(VERSION_HEADER);
    if (version) out.version = version;
    return out;
  }
  /**
   * `DELETE` of an object (`204`, also for a missing object); with `versionId` that version is
   * removed for good (ADR-0107).
   */
  async bucketDelete(name, key, versionId) {
    const ctx = `bucket ${name}`;
    const res = await this.call(this.objectUrl(name, key, versionId), { method: "DELETE" }, ctx);
    await this.expectOk(res, ctx);
    await res.body?.cancel();
  }
  /** `GET /v1/buckets/{name}/versions?prefix=&cursor=&limit=` (ADR-0107; limit counts keys). */
  async bucketVersions(name, options) {
    const ctx = `bucket ${name}`;
    const query = new URLSearchParams();
    if (options.prefix !== void 0) query.set("prefix", options.prefix);
    if (options.cursor !== void 0) query.set("cursor", options.cursor);
    if (options.limit !== void 0) query.set("limit", String(options.limit));
    const qs = query.size ? `?${query.toString()}` : "";
    const url = `${this.baseUrl}/v1/buckets/${encodeURIComponent(name)}/versions${qs}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    const body = await res.json();
    return {
      versions: body.versions.map((v) => ({
        key: v.key,
        versionId: v.version_id,
        latest: v.latest,
        deleteMarker: v.delete_marker,
        size: v.size,
        etag: v.etag === null ? void 0 : v.etag.replace(/"/g, ""),
        uploaded: new Date(v.uploaded)
      })),
      truncated: body.truncated,
      cursor: body.cursor ?? void 0
    };
  }
  /** `GET /v1/buckets/{name}/objects?prefix=&delimiter=&cursor=&limit=`. */
  async bucketList(name, options) {
    const ctx = `bucket ${name}`;
    const query = new URLSearchParams();
    if (options.prefix !== void 0) query.set("prefix", options.prefix);
    if (options.delimiter !== void 0) query.set("delimiter", options.delimiter);
    if (options.cursor !== void 0) query.set("cursor", options.cursor);
    if (options.limit !== void 0) query.set("limit", String(options.limit));
    const qs = query.size ? `?${query.toString()}` : "";
    const url = `${this.baseUrl}/v1/buckets/${encodeURIComponent(name)}/objects${qs}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    const body = await res.json();
    return {
      objects: body.objects.map((o) => ({
        ...o,
        etag: o.etag.replace(/"/g, ""),
        uploaded: new Date(o.uploaded)
      })),
      prefixes: body.prefixes ?? [],
      truncated: body.truncated,
      cursor: body.cursor ?? void 0
    };
  }
  // --- KV (ADR-0090) ----------------------------------------------------------------------
  kvUrl(name, rest) {
    return `${this.baseUrl}/v1/kv/${encodeURIComponent(name)}/${rest}`;
  }
  /** `GET /v1/kv/{name}/values/{key}`: the value and its metadata, `null` for a missing key. */
  async kvGet(name, key, cacheTtl) {
    const ctx = `kv ${name}`;
    const query = cacheTtl !== void 0 ? `?cache_ttl=${cacheTtl}` : "";
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}${query}`),
      {},
      ctx
    );
    if (res.status === 404) {
      const error = await errorFromResponse(res, ctx, { key: true });
      if (error.code === "key_not_found") return null;
      throw error;
    }
    await this.expectOk(res, ctx, { key: true });
    const metadata = res.headers.get(KV_METADATA_HEADER);
    const expiration = res.headers.get(KV_EXPIRATION_HEADER);
    return {
      value: new Uint8Array(await res.arrayBuffer()),
      metadata: metadata === null ? null : JSON.parse(decodeURIComponent(metadata)),
      ...expiration !== null ? { expiration: Number(expiration) } : {}
    };
  }
  /** `PUT /v1/kv/{name}/values/{key}`. */
  async kvPut(name, key, value, options) {
    const ctx = `kv ${name}`;
    const params = new URLSearchParams();
    if (options.expiration !== void 0) params.set("expiration", String(options.expiration));
    if (options.expirationTtl !== void 0) {
      params.set("expiration_ttl", String(options.expirationTtl));
    }
    const query = params.size ? `?${params.toString()}` : "";
    const headers = { "content-type": "application/octet-stream" };
    if (options.metadata !== void 0 && options.metadata !== null) {
      headers[KV_METADATA_HEADER] = encodeURIComponent(JSON.stringify(options.metadata));
    }
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}${query}`),
      { method: "PUT", headers, body: value },
      ctx
    );
    await this.expectOk(res, ctx);
  }
  /** `DELETE /v1/kv/{name}/values/{key}`. */
  async kvDelete(name, key) {
    const ctx = `kv ${name}`;
    const res = await this.call(
      this.kvUrl(name, `values/${encodeURIComponent(key)}`),
      { method: "DELETE" },
      ctx
    );
    await this.expectOk(res, ctx);
  }
  /** `GET /v1/kv/{name}/keys?prefix=&cursor=&limit=`. */
  async kvList(name, options) {
    const ctx = `kv ${name}`;
    const params = new URLSearchParams();
    if (options.prefix) params.set("prefix", options.prefix);
    if (options.cursor) params.set("cursor", options.cursor);
    if (options.limit !== void 0) params.set("limit", String(options.limit));
    const query = params.size ? `?${params.toString()}` : "";
    const res = await this.expectOk(await this.call(this.kvUrl(name, `keys${query}`), {}, ctx), ctx);
    const body = await res.json();
    return {
      keys: body.keys,
      complete: body.list_complete,
      ...body.cursor ? { cursor: body.cursor } : {}
    };
  }
  // --- Queues (ADR-0090) ------------------------------------------------------------------
  async queuePost(name, call, body) {
    const ctx = `queue ${name}`;
    const res = await this.expectOk(
      await this.call(
        `${this.baseUrl}/v1/queue/${encodeURIComponent(name)}/${call}`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body)
        },
        ctx
      ),
      ctx
    );
    return res.json();
  }
  /** `POST /v1/queue/{name}/messages` → the messages' ids. */
  async queueSend(name, messages) {
    const answer = await this.queuePost(name, "messages", { messages });
    return answer.ids;
  }
  /** `POST /v1/queue/{name}/pull`. */
  async queuePull(name, options) {
    const body = {};
    if (options.batchSize !== void 0) body.batch_size = options.batchSize;
    if (options.visibilityTimeoutMs !== void 0) {
      body.visibility_timeout_ms = options.visibilityTimeoutMs;
    }
    const answer = await this.queuePost(name, "pull", body);
    return answer.messages;
  }
  /** `POST /v1/queue/{name}/ack`. */
  async queueAck(name, request) {
    return await this.queuePost(name, "ack", {
      acks: request.acks ?? [],
      retries: (request.retries ?? []).map(
        (r) => r.delaySeconds === void 0 ? { lease_id: r.leaseId } : { lease_id: r.leaseId, delay_seconds: r.delaySeconds }
      )
    });
  }
  // --- Workflows (ADR-0091) ---------------------------------------------------------------
  async workflowCall(name, method, rest, body) {
    const ctx = `workflow ${name}`;
    const init = method === "GET" ? {} : {
      method,
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body ?? {})
    };
    const url = `${this.baseUrl}/v1/workflow/${encodeURIComponent(name)}/instances${rest}`;
    return this.expectOk(await this.call(url, init, ctx), ctx);
  }
  /** `POST /v1/workflow/{name}/instances` `{"id"?, "params"?}` → `201 {"id", "status"}`. */
  async workflowCreate(name, body) {
    const res = await this.workflowCall(name, "POST", "", body);
    return await res.json();
  }
  /** `GET /v1/workflow/{name}/instances/{id}`. */
  async workflowStatus(name, id) {
    const res = await this.workflowCall(name, "GET", `/${encodeURIComponent(id)}`);
    return await res.json();
  }
  /** `POST /v1/workflow/{name}/instances/{id}/{pause|resume|terminate|restart}`. */
  async workflowAction(name, id, action) {
    const res = await this.workflowCall(name, "POST", `/${encodeURIComponent(id)}/${action}`, {});
    return await res.json();
  }
  /** `POST /v1/workflow/{name}/instances/{id}/events` `{"type", "payload"?}` → `204`. */
  async workflowEvent(name, id, event) {
    const res = await this.workflowCall(name, "POST", `/${encodeURIComponent(id)}/events`, event);
    await res.body?.cancel();
  }
  // --- Email (ADR-0108, ADR-0117) ----------------------------------------------------------
  /**
   * `POST /v1/email/{name}/send` (ADR-0117 §1's builder, snake case) or `…/send_raw`
   * (`{"from", "recipients", "mime_message"}`), optional `Idempotency-Key` → `200
   * {"message_id", "queued", "suppressed_recipients"}`. Refusals carry Cloudflare's `E_*` codes
   * and are thrown as {@link EmailSendError}.
   */
  async emailSend(name, call, body, idempotencyKey) {
    const ctx = `email ${name}`;
    const headers = { "content-type": "application/json" };
    if (idempotencyKey !== void 0) headers["idempotency-key"] = idempotencyKey;
    const res = await this.expectOk(
      await this.call(
        `${this.baseUrl}/v1/email/${encodeURIComponent(name)}/${call}`,
        { method: "POST", headers, body: JSON.stringify(body) },
        ctx
      ),
      ctx
    );
    const sent = await res.json();
    if (typeof sent?.message_id !== "string" || sent.message_id === "") {
      throw new UnavailableError("unavailable", `${ctx}: the answer has no message_id`, res.status);
    }
    return sent;
  }
  /** `GET /v1/email/{name}/messages/{id}`: the message and its delivery events. */
  async emailStatus(name, id) {
    const ctx = `email ${name}`;
    const url = `${this.baseUrl}/v1/email/${encodeURIComponent(name)}/messages/${encodeURIComponent(id)}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    return await res.json();
  }
  // --- Vector indexes (ADR-0126) -----------------------------------------------------------
  /** `POST /v1/vectorize/{name}/{op}` with the call's JSON; the answer's JSON. */
  async vectorizeCall(name, op, body) {
    const ctx = `vectorize ${name}`;
    const res = await this.expectOk(
      await this.call(
        `${this.baseUrl}/v1/vectorize/${encodeURIComponent(name)}/${op}`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(body)
        },
        ctx
      ),
      ctx
    );
    return res.json();
  }
  /** `GET /v1/vectorize/{name}`: dimensions, metric, vector count, last mutation. */
  async vectorizeDescribe(name) {
    const ctx = `vectorize ${name}`;
    const url = `${this.baseUrl}/v1/vectorize/${encodeURIComponent(name)}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    return res.json();
  }
  // --- Images (ADR-0131 §2) ----------------------------------------------------------------
  /** An `images_<code>` refusal as Cloudflare's ImagesError, any other as the RPC's error. */
  async imagesOk(response, context) {
    if (response.ok) return response;
    let code = "";
    let message = "";
    try {
      const body = await response.clone().json();
      if (typeof body.error?.code === "string") code = body.error.code;
      if (typeof body.error?.message === "string") message = body.error.message;
    } catch {
    }
    code ||= response.headers.get(ERROR_HEADER) ?? "";
    const m = /^images_(\d+)$/.exec(code);
    if (m)
      throw new ImagesError(
        Number(m[1]),
        message || response.statusText || `HTTP ${response.status}`
      );
    throw await errorFromResponse(response, context);
  }
  /** `POST /v1/images/{name}/info` with the image; format, size and dimensions. */
  async imagesInfo(name, image) {
    const ctx = `images ${name}`;
    const res = await this.imagesOk(
      await this.call(
        `${this.baseUrl}/v1/images/${encodeURIComponent(name)}/info`,
        {
          method: "POST",
          headers: { "content-type": "application/octet-stream" },
          body: image
        },
        ctx
      ),
      ctx
    );
    return res.json();
  }
  /**
   * `POST /v1/images/{name}/transform`, multipart: `options` (JSON), `image` and `draw-<n>`; the
   * transformed image and its content type.
   */
  async imagesTransform(name, options, image, draws) {
    const ctx = `images ${name}`;
    const form = new FormData();
    form.append("options", new Blob([JSON.stringify(options)], { type: "application/json" }));
    form.append("image", new Blob([image]), "image");
    draws.forEach(
      (d, i) => form.append(`draw-${i}`, new Blob([d]), `draw-${i}`)
    );
    const res = await this.imagesOk(
      await this.call(
        `${this.baseUrl}/v1/images/${encodeURIComponent(name)}/transform`,
        { method: "POST", body: form },
        ctx
      ),
      ctx
    );
    return {
      body: new Uint8Array(await res.arrayBuffer()),
      contentType: res.headers.get("content-type") ?? options.output.format
    };
  }
  // --- Browsers (ADR-0130) ------------------------------------------------------------------
  /** The URL of `/v1/browser/{name}{path}`. */
  browserUrl(name, path) {
    return `${this.baseUrl}/v1/browser/${encodeURIComponent(name)}${path}`;
  }
  /** `ANY /v1/browser/{name}{path}`: the raw answer, whatever its status. */
  browserFetch(name, path, init = {}) {
    return this.call(this.browserUrl(name, path), init, `browser ${name}`);
  }
  /** `ANY /v1/browser/{name}{path}` with a JSON answer; a failed call throws its error. */
  async browserCall(name, path, init = {}) {
    const ctx = `browser ${name}`;
    const res = await this.expectOk(await this.call(this.browserUrl(name, path), init, ctx), ctx);
    return res.json();
  }
  // --- Stream and media (ADR-0131 §7) -------------------------------------------------------
  /** The RPC's error envelope: `{"error": {"code", "message", "status"}}` (or the header). */
  async envelope(response) {
    let code = "";
    let message = "";
    let number;
    try {
      const body = await response.clone().json();
      if (typeof body.error?.code === "string") code = body.error.code;
      if (typeof body.error?.message === "string") message = body.error.message;
      if (typeof body.error?.status === "number") number = body.error.status;
    } catch {
    }
    code ||= response.headers.get(ERROR_HEADER) ?? "";
    message ||= response.statusText || `HTTP ${response.status}`;
    return { code, message, number };
  }
  /**
   * `method /v1/stream/{name}/{path}`: the successful answer; a failure throws Cloudflare's
   * stream error for its code (see {@link streamError}).
   */
  /** `POST /v1/analytics_engine/{name}/write` with up to 250 data points (ADR-0140); `204`. */
  async analyticsEngineWrite(name, points) {
    const ctx = `analytics engine ${name}`;
    const init = {
      method: "POST",
      body: JSON.stringify({ data_points: points }),
      headers: { "content-type": "application/json" }
    };
    const url = `${this.baseUrl}/v1/analytics_engine/${encodeURIComponent(name)}/write`;
    const res = await this.expectOk(await this.call(url, init, ctx), ctx);
    await res.body?.cancel();
  }
  /** `{method} /v1/realtime/{name}/{path}` with the call's JSON; the answer's JSON (ADR-0156). */
  async realtimeCall(name, method, path, body) {
    const ctx = `realtime ${name}`;
    const init = { method };
    if (body !== void 0) {
      init.body = JSON.stringify(body);
      init.headers = { "content-type": "application/json" };
    }
    const res = await this.expectOk(
      await this.call(`${this.baseUrl}/v1/realtime/${encodeURIComponent(name)}/${path}`, init, ctx),
      ctx
    );
    return await res.json();
  }
  async streamCall(name, method, path, body, contentType) {
    const ctx = `stream ${name}`;
    const init = { method };
    if (body !== void 0) init.body = body;
    if (contentType) init.headers = { "content-type": contentType };
    const res = await this.call(
      `${this.baseUrl}/v1/stream/${encodeURIComponent(name)}/${path}`,
      init,
      ctx
    );
    if (res.ok) return res;
    const e = await this.envelope(res);
    throw streamError(res.status, e.code, e.message, e.number);
  }
  /**
   * `POST /v1/media/{name}/transform`, multipart: `options` (JSON `{transform, output}`) and
   * `input`; the output and its content type. `media_<n>` failures are Cloudflare's MediaError.
   */
  async mediaTransform(name, options, input) {
    const ctx = `media ${name}`;
    const form = new FormData();
    form.append("options", new Blob([JSON.stringify(options)], { type: "application/json" }));
    form.append("input", new Blob([input]), "input");
    const res = await this.call(
      `${this.baseUrl}/v1/media/${encodeURIComponent(name)}/transform`,
      { method: "POST", body: form },
      ctx
    );
    if (!res.ok) {
      const e = await this.envelope(res);
      const m = /^media_(\d+)$/.exec(e.code);
      if (m) throw new MediaError(Number(m[1]), e.message);
      throw await errorFromResponse(res, ctx);
    }
    return {
      body: new Uint8Array(await res.arrayBuffer()),
      contentType: res.headers.get("content-type") ?? "application/octet-stream"
    };
  }
  // --- Services -----------------------------------------------------------------------------
  /** `ANY /v1/service/{name}/{path}` (see {@link serviceCall}). */
  service(name, pathAndQuery, init) {
    return serviceCall(this.fetch, this.baseUrl, name, pathAndQuery, init);
  }
  // --- Durable Objects (ADR-0121 §6) -------------------------------------------------------
  /** The proxy's URL of one object: `/v1/objects/{binding}/{id}`. */
  durableObjectUrl(name, id) {
    return `${this.baseUrl}/v1/objects/${encodeURIComponent(name)}/${id}`;
  }
  /** `POST /v1/objects/{name}/{id}/rpc/{method}`: the answer's `result` or `exception`. */
  async objectRpc(name, id, method, args, headers) {
    const ctx = `durable_object ${name}`;
    const url = `${this.durableObjectUrl(name, id)}/rpc/${encodeURIComponent(method)}`;
    const init = {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: JSON.stringify({ args })
    };
    const res = await this.expectOk(await this.call(url, init, ctx), ctx);
    return await res.json();
  }
  /**
   * `ANY /v1/objects/{name}/{id}/fetch/{rest}`: the proxy's own failures (with `x-opngw-error`)
   * are thrown, every other answer is the object's and returned unchanged.
   */
  async objectFetch(name, id, pathAndQuery, init) {
    const ctx = `durable_object ${name}`;
    const path = pathAndQuery.startsWith("/") ? pathAndQuery : `/${pathAndQuery}`;
    let response;
    try {
      response = await this.fetch(`${this.durableObjectUrl(name, id)}/fetch${path}`, init);
    } catch (cause) {
      if (init.signal?.aborted) throw cause;
      throw networkError(ctx, cause);
    }
    const code = response.headers.get(ERROR_HEADER);
    if (code && OBJECT_FAILURES.has(code)) throw await errorFromResponse(response, ctx);
    return response;
  }
  /** A class host's call for its own object's WebSockets (`/v1/objects/{name}/{id}/{rest}`). */
  async objectCallback(name, id, rest, init) {
    const ctx = `durable_object ${name}`;
    return this.expectOk(
      await this.call(`${this.durableObjectUrl(name, id)}${rest}`, init, ctx),
      ctx
    );
  }
  // --- PostgreSQL ---------------------------------------------------------------------------
  /** `GET /v1/postgres/{name}?role=app|owner`. */
  async postgres(name, role) {
    const ctx = `postgres ${name}`;
    const url = `${this.baseUrl}/v1/postgres/${encodeURIComponent(name)}?role=${role}`;
    const res = await this.expectOk(await this.call(url, {}, ctx), ctx);
    const body = await res.json();
    return {
      connectionString: body.connection_string,
      host: body.host,
      port: body.port,
      database: body.database,
      user: body.user,
      password: body.password
    };
  }
};
var OBJECT_FAILURES = /* @__PURE__ */ new Set([
  "binding_not_found",
  "wrong_kind",
  "unknown_call",
  "invalid",
  "unavailable",
  "timeout",
  "overloaded"
]);
var SERVICE_FAILURES = /* @__PURE__ */ new Set([
  "binding_not_found",
  "wrong_kind",
  "unknown_call",
  "invalid",
  "unavailable",
  "timeout"
]);
async function serviceCall(fetchImpl, baseUrl, name, pathAndQuery, init) {
  const ctx = `service ${name}`;
  const path = pathAndQuery.startsWith("/") ? pathAndQuery : `/${pathAndQuery}`;
  const url = `${baseUrl.replace(/\/+$/, "")}/v1/service/${encodeURIComponent(name)}${path}`;
  let response;
  try {
    response = await fetchImpl(url, init);
  } catch (cause) {
    if (init.signal?.aborted) throw cause;
    throw networkError(ctx, cause);
  }
  const code = response.headers.get(ERROR_HEADER);
  if (code && SERVICE_FAILURES.has(code)) throw await errorFromResponse(response, ctx);
  return response;
}
async function postSqliteQuery(fetchImpl, url, headers, statements, context) {
  const body = statements.length === 1 ? statements[0] : { batch: statements };
  let res;
  try {
    res = await fetchImpl(url, {
      method: "POST",
      headers: { "content-type": "application/json", ...headers },
      body: toJson(body)
    });
  } catch (cause) {
    throw networkError(context, cause);
  }
  if (!res.ok) throw await errorFromResponse(res, context, { sqlite: true });
  return await res.json();
}
function objectFromHeaders(key, headers) {
  const customMetadata = {};
  headers.forEach((value, name) => {
    if (name.startsWith(META_PREFIX)) customMetadata[name.slice(META_PREFIX.length)] = value;
  });
  const httpMetadata = {};
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = headers.get(header);
    if (value !== null) httpMetadata[field] = value;
  }
  const modified = headers.get("last-modified");
  const contentRange = headers.get("content-range");
  let size = Number(headers.get("content-length") ?? "0");
  let range;
  const m = contentRange ? /bytes (\d+)-(\d+)\/(\d+|\*)/.exec(contentRange) : null;
  if (m) {
    range = { offset: Number(m[1]), length: Number(m[2]) - Number(m[1]) + 1 };
    if (m[3] !== "*") size = Number(m[3]);
  }
  const object = {
    key,
    size,
    etag: (headers.get("etag") ?? "").replace(/^W\//, "").replace(/"/g, ""),
    uploaded: modified ? new Date(modified) : /* @__PURE__ */ new Date(0),
    httpMetadata,
    customMetadata,
    range
  };
  const version = headers.get(VERSION_HEADER);
  if (version) object.version = version;
  return object;
}

// src/bucket.ts
var MAX_KEY_BYTES = 1024;
var MAX_CUSTOM_METADATA_BYTES = 2048;
function nonNegativeInteger(n) {
  return Number.isSafeInteger(n) && n >= 0;
}
function rangeHeader(range) {
  if ("suffix" in range) {
    if (!nonNegativeInteger(range.suffix) || range.suffix === 0) {
      throw new InvalidRequestError("invalid", "a suffix range needs a positive integer suffix");
    }
    return `bytes=-${range.suffix}`;
  }
  if (!nonNegativeInteger(range.offset)) {
    throw new InvalidRequestError("invalid", "a range offset is a non-negative integer");
  }
  if (range.length === void 0) return `bytes=${range.offset}-`;
  if (!nonNegativeInteger(range.length) || range.length === 0) {
    throw new InvalidRequestError("invalid", "a range length is a positive integer");
  }
  return `bytes=${range.offset}-${range.offset + range.length - 1}`;
}
function quoteEtag(etag) {
  const t = etag.trim();
  return t === "*" || t.startsWith('"') || t.startsWith('W/"') ? t : `"${t}"`;
}
function httpDate(date, what) {
  if (!(date instanceof Date) || Number.isNaN(date.getTime())) {
    throw new InvalidRequestError("invalid", `onlyIf: ${what} is not a valid Date`);
  }
  return date.toUTCString();
}
function conditions(onlyIf) {
  const out = {};
  if (!onlyIf) return out;
  if (onlyIf instanceof Headers) {
    for (const [field, header] of CONDITION_HEADERS) {
      const value = onlyIf.get(header);
      if (value) out[field] = value;
    }
    return out;
  }
  if (onlyIf.etagMatches) out.ifMatch = quoteEtag(onlyIf.etagMatches);
  if (onlyIf.etagDoesNotMatch) out.ifNoneMatch = quoteEtag(onlyIf.etagDoesNotMatch);
  if (onlyIf.uploadedBefore !== void 0)
    out.ifUnmodifiedSince = httpDate(onlyIf.uploadedBefore, "uploadedBefore");
  if (onlyIf.uploadedAfter !== void 0)
    out.ifModifiedSince = httpDate(onlyIf.uploadedAfter, "uploadedAfter");
  return out;
}
function writeHttpMetadata(headers) {
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = this.httpMetadata[field];
    if (value) headers.set(header, value);
  }
  headers.set("etag", this.httpEtag);
}
function makeObject(o) {
  const obj = {
    key: o.key,
    size: o.size,
    etag: o.etag,
    httpEtag: `"${o.etag}"`,
    uploaded: o.uploaded,
    httpMetadata: o.httpMetadata ?? {},
    customMetadata: o.customMetadata ?? {},
    writeHttpMetadata
  };
  if (o.range) obj.range = o.range;
  if (o.version) obj.version = o.version;
  return obj;
}
function withBody(object, stream2) {
  const response = new Response(stream2);
  return Object.assign(object, {
    get body() {
      return response.body ?? new ReadableStream();
    },
    get bodyUsed() {
      return response.bodyUsed;
    },
    arrayBuffer: () => response.arrayBuffer(),
    bytes: async () => new Uint8Array(await response.arrayBuffer()),
    text: () => response.text(),
    json: () => response.json(),
    blob: () => response.blob()
  });
}
function versionIdOf(versionId) {
  if (typeof versionId !== "string" || !versionId || versionId.length > 1024) {
    throw new InvalidRequestError("invalid", "a version id has 1 to 1024 characters");
  }
  return versionId;
}
var LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/;
function validateKey(key) {
  if (typeof key !== "string" || !key) {
    throw new InvalidRequestError("invalid", "an object key must not be empty");
  }
  if (LONE_SURROGATE.test(key)) {
    throw new InvalidRequestError("invalid", "an object key must be valid Unicode");
  }
  if (new TextEncoder().encode(key).length > MAX_KEY_BYTES) {
    throw new InvalidRequestError("invalid", `an object key has at most ${MAX_KEY_BYTES} bytes`);
  }
  if (key === "." || key === "..") {
    throw new InvalidRequestError("invalid", `the object key ${key} cannot be used in a URL`);
  }
}
var TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/;
var PRINTABLE_ASCII = /^[\x20-\x7e]*$/;
function normalizeCustomMetadata(metadata) {
  const out = {};
  let bytes2 = 0;
  for (const [name, value] of Object.entries(metadata ?? {})) {
    if (!TOKEN.test(name)) {
      throw new InvalidRequestError(
        "invalid",
        `metadata name ${JSON.stringify(name)} is not an HTTP token`
      );
    }
    if (typeof value !== "string" || !PRINTABLE_ASCII.test(value) || value.trim() !== value) {
      throw new InvalidRequestError(
        "invalid",
        `metadata ${name}: values are printable ASCII without leading or trailing spaces`
      );
    }
    const lower = name.toLowerCase();
    if (Object.hasOwn(out, lower)) {
      throw new InvalidRequestError("invalid", `metadata name ${lower} is given twice`);
    }
    out[lower] = value;
    bytes2 += lower.length + value.length;
  }
  if (bytes2 > MAX_CUSTOM_METADATA_BYTES) {
    throw new TooLargeError(
      "too_large",
      `custom metadata has ${bytes2} bytes; names and values together have at most ${MAX_CUSTOM_METADATA_BYTES}`
    );
  }
  return out;
}
function httpMetadataOf(given) {
  const out = {};
  for (const [field, header] of HTTP_METADATA_HEADERS) {
    const value = given instanceof Headers ? given.get(header) : given?.[field];
    if (value) out[field] = value;
  }
  return out;
}
var BucketBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "bucket";
  async get(key, options = {}) {
    validateKey(key);
    const request = conditions(options.onlyIf);
    if (options.range) request.range = rangeHeader(options.range);
    if (options.versionId !== void 0) request.versionId = versionIdOf(options.versionId);
    let found;
    try {
      found = await this.backend.get(key, request);
    } catch (err) {
      if (!(err instanceof PreconditionFailedError || err instanceof NotModifiedError)) throw err;
      const meta = await this.backend.get(key, {
        head: true,
        ...request.versionId !== void 0 ? { versionId: request.versionId } : {}
      });
      return meta ? makeObject(meta.object) : null;
    }
    if (!found) return null;
    return withBody(makeObject(found.object), found.body ?? new ReadableStream());
  }
  /**
   * Metadata only, or `null` when the object does not exist; with `versionId` that version's
   * (`null` also for a delete marker).
   */
  async head(key, options = {}) {
    validateKey(key);
    const found = await this.backend.get(key, {
      head: true,
      ...options.versionId !== void 0 ? { versionId: versionIdOf(options.versionId) } : {}
    });
    return found ? makeObject(found.object) : null;
  }
  async put(key, value, options = {}) {
    validateKey(key);
    const customMetadata = normalizeCustomMetadata(options.customMetadata);
    const httpMetadata = httpMetadataOf(options.httpMetadata);
    const wire = conditions(options.onlyIf);
    let body;
    if (value === null || typeof value === "string" || value instanceof ReadableStream) {
      body = value;
    } else if (value instanceof Blob) {
      body = value;
      if (!httpMetadata.contentType && value.type) httpMetadata.contentType = value.type;
    } else if (value instanceof ArrayBuffer) {
      body = value;
    } else {
      body = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
    }
    let stored;
    try {
      stored = await this.backend.put(key, body, {
        httpMetadata,
        customMetadata,
        ...Object.keys(wire).length ? { conditions: wire } : {}
      });
    } catch (err) {
      if (err instanceof PreconditionFailedError && options.onlyIf) return null;
      throw err;
    }
    return makeObject({ ...stored, uploaded: /* @__PURE__ */ new Date(), httpMetadata, customMetadata });
  }
  /** Deletes one or more objects; missing objects are not an error. */
  async delete(keys) {
    const list2 = Array.isArray(keys) ? keys : [keys];
    list2.forEach(validateKey);
    await Promise.all(list2.map((k) => this.backend.delete(k)));
  }
  /**
   * Removes one version of an object for good (opngw ADR-0107); the newest remaining version
   * becomes current. A missing version is not an error.
   */
  async deleteVersion(key, versionId) {
    validateKey(key);
    await this.backend.delete(key, versionIdOf(versionId));
  }
  /**
   * One page of every version and delete marker (opngw ADR-0107); pass `cursor` to continue
   * while `truncated`. A bucket without versioning lists its objects with the version `"null"`.
   */
  async listVersions(options = {}) {
    if (options.limit !== void 0 && (options.limit < 1 || options.limit > 1e3)) {
      throw new InvalidRequestError("invalid", "limit must be between 1 and 1000");
    }
    const page = await this.backend.listVersions(options);
    const listing = {
      versions: page.versions.map((v) => {
        const out = {
          key: v.key,
          versionId: v.versionId,
          latest: v.latest,
          deleteMarker: v.deleteMarker,
          size: v.size,
          uploaded: v.uploaded
        };
        if (v.etag !== void 0) out.etag = v.etag;
        return out;
      }),
      truncated: page.truncated
    };
    if (page.cursor !== void 0) listing.cursor = page.cursor;
    return listing;
  }
  /** One page of objects; pass `cursor` to continue while `truncated` is true. */
  async list(options = {}) {
    if (options.limit !== void 0 && (options.limit < 1 || options.limit > 1e3)) {
      throw new InvalidRequestError("invalid", "limit must be between 1 and 1000");
    }
    const page = await this.backend.list(options);
    const listing = {
      objects: page.objects.map((o) => makeObject(o)),
      delimitedPrefixes: page.prefixes,
      truncated: page.truncated
    };
    if (page.cursor !== void 0) listing.cursor = page.cursor;
    return listing;
  }
  /**
   * Every object, page by page (`limit` per page), starting at `cursor`: `for await (const o of
   * bucket.listAll({ prefix }))`. Like Go's `Bucket.All` and Python's `list_all`.
   */
  async *listAll(options = {}) {
    let cursor = options.cursor;
    for (; ; ) {
      const page = await this.list({ ...options, ...cursor !== void 0 ? { cursor } : {} });
      yield* page.objects;
      if (!page.truncated || page.cursor === void 0) return;
      cursor = page.cursor;
    }
  }
};
function rpcBucketBackend(rpc, name) {
  return {
    get: (key, options) => rpc.bucketGet(name, key, options),
    put: (key, body, options) => rpc.bucketPut(name, key, body, options),
    delete: (key, versionId) => rpc.bucketDelete(name, key, versionId),
    list: (options) => rpc.bucketList(name, options),
    listVersions: (options) => rpc.bucketVersions(name, options)
  };
}

// src/rpc-value.ts
var TAG = "$opngw";
function unsupported(message) {
  return new UnsupportedError("unsupported_value", `${message} (opngw ADR-0121 \xA74)`);
}
function isPlainObject(value) {
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}
function encodeValue2(value, depth = 0) {
  if (depth > 256) throw unsupported("the value nests deeper than 256 levels");
  switch (typeof value) {
    case "undefined":
      return { [TAG]: "undefined" };
    case "boolean":
    case "string":
      return value;
    case "number":
      if (!Number.isFinite(value)) throw unsupported("NaN and infinities have no JSON form");
      return value;
    case "bigint":
      return { [TAG]: "bigint", v: value.toString() };
    case "function":
    case "symbol":
      throw unsupported(`a ${typeof value} cannot be sent`);
  }
  if (value === null) return null;
  const object = value;
  if (object instanceof Uint8Array) return { [TAG]: "bytes", v: encodeBase64(object) };
  if (object instanceof ArrayBuffer)
    return { [TAG]: "bytes", v: encodeBase64(new Uint8Array(object)) };
  if (ArrayBuffer.isView(object)) {
    return {
      [TAG]: "bytes",
      v: encodeBase64(new Uint8Array(object.buffer, object.byteOffset, object.byteLength))
    };
  }
  if (object instanceof Date) return { [TAG]: "date", v: object.getTime() };
  if (object instanceof Map) {
    const entries = [];
    for (const [k, v] of object)
      entries.push([encodeValue2(k, depth + 1), encodeValue2(v, depth + 1)]);
    return { [TAG]: "map", v: entries };
  }
  if (object instanceof Set) {
    const items = [];
    for (const v of object) items.push(encodeValue2(v, depth + 1));
    return { [TAG]: "set", v: items };
  }
  if (object instanceof Error) return { [TAG]: "error", name: object.name, message: object.message };
  if (Array.isArray(object)) {
    const items = [];
    for (let i = 0; i < object.length; i++) items.push(encodeValue2(object[i], depth + 1));
    return items;
  }
  if (!isPlainObject(object)) {
    const name = object.constructor?.name ?? "object";
    throw unsupported(`an instance of ${name} cannot be sent`);
  }
  const out = {};
  for (const [k, v] of Object.entries(object)) out[k] = encodeValue2(v, depth + 1);
  return Object.hasOwn(object, TAG) ? { [TAG]: "object", v: out } : out;
}
function decodeValue2(wire) {
  if (wire === null || typeof wire !== "object") return wire;
  if (Array.isArray(wire)) return wire.map((v2) => decodeValue2(v2));
  const object = wire;
  if (!Object.hasOwn(object, TAG)) {
    const out = {};
    for (const [k, v2] of Object.entries(object)) out[k] = decodeValue2(v2);
    return out;
  }
  const tag2 = object[TAG];
  const v = object.v;
  switch (tag2) {
    case "bigint":
      if (typeof v !== "string" || !/^-?\d+$/.test(v)) throw unsupported(`bigint ${String(v)}`);
      return BigInt(v);
    case "bytes":
      if (typeof v !== "string") throw unsupported("bytes without base64 text");
      return decodeBase64(v);
    case "date":
      if (typeof v !== "number") throw unsupported("date without a number");
      return new Date(v);
    case "undefined":
      return void 0;
    case "map": {
      if (!Array.isArray(v)) throw unsupported("map without entries");
      const map = /* @__PURE__ */ new Map();
      for (const pair of v) {
        if (!Array.isArray(pair) || pair.length !== 2)
          throw unsupported("a map entry is not a pair");
        map.set(decodeValue2(pair[0]), decodeValue2(pair[1]));
      }
      return map;
    }
    case "set": {
      if (!Array.isArray(v)) throw unsupported("set without items");
      return new Set(v.map((x) => decodeValue2(x)));
    }
    case "error": {
      const error = new Error(typeof object.message === "string" ? object.message : "");
      error.name = typeof object.name === "string" ? object.name : "Error";
      return error;
    }
    case "object": {
      if (v === null || typeof v !== "object" || Array.isArray(v)) {
        throw unsupported("object tag without an object");
      }
      const out = {};
      for (const [k, x] of Object.entries(v)) out[k] = decodeValue2(x);
      return out;
    }
  }
  throw unsupported(`unknown tag ${JSON.stringify(tag2)}`);
}

// src/sha256.ts
var K = new Uint32Array([
  1116352408,
  1899447441,
  3049323471,
  3921009573,
  961987163,
  1508970993,
  2453635748,
  2870763221,
  3624381080,
  310598401,
  607225278,
  1426881987,
  1925078388,
  2162078206,
  2614888103,
  3248222580,
  3835390401,
  4022224774,
  264347078,
  604807628,
  770255983,
  1249150122,
  1555081692,
  1996064986,
  2554220882,
  2821834349,
  2952996808,
  3210313671,
  3336571891,
  3584528711,
  113926993,
  338241895,
  666307205,
  773529912,
  1294757372,
  1396182291,
  1695183700,
  1986661051,
  2177026350,
  2456956037,
  2730485921,
  2820302411,
  3259730800,
  3345764771,
  3516065817,
  3600352804,
  4094571909,
  275423344,
  430227734,
  506948616,
  659060556,
  883997877,
  958139571,
  1322822218,
  1537002063,
  1747873779,
  1955562222,
  2024104815,
  2227730452,
  2361852424,
  2428436474,
  2756734187,
  3204031479,
  3329325298
]);
var rotr = (x, n) => x >>> n | x << 32 - n;
function sha256(data) {
  const length = data.length;
  const padded = new Uint8Array(length + 9 + 63 >> 6 << 6);
  padded.set(data);
  padded[length] = 128;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(length / 536870912));
  view.setUint32(padded.length - 4, length << 3 >>> 0);
  const h = new Uint32Array([
    1779033703,
    3144134277,
    1013904242,
    2773480762,
    1359893119,
    2600822924,
    528734635,
    1541459225
  ]);
  const w = new Uint32Array(64);
  for (let off = 0; off < padded.length; off += 64) {
    for (let i = 0; i < 16; i++) w[i] = view.getUint32(off + i * 4);
    for (let i = 16; i < 64; i++) {
      const a2 = w[i - 15];
      const b2 = w[i - 2];
      const s0 = rotr(a2, 7) ^ rotr(a2, 18) ^ a2 >>> 3;
      const s1 = rotr(b2, 17) ^ rotr(b2, 19) ^ b2 >>> 10;
      w[i] = w[i - 16] + s0 + w[i - 7] + s1 >>> 0;
    }
    let a = h[0];
    let b = h[1];
    let c = h[2];
    let d = h[3];
    let e = h[4];
    let f = h[5];
    let g = h[6];
    let hh = h[7];
    for (let i = 0; i < 64; i++) {
      const s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
      const ch = e & f ^ ~e & g;
      const t1 = hh + s1 + ch + K[i] + w[i] >>> 0;
      const s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
      const maj = a & b ^ a & c ^ b & c;
      const t2 = s0 + maj >>> 0;
      hh = g;
      g = f;
      f = e;
      e = d + t1 >>> 0;
      d = c;
      c = b;
      b = a;
      a = t1 + t2 >>> 0;
    }
    h[0] = h[0] + a;
    h[1] = h[1] + b;
    h[2] = h[2] + c;
    h[3] = h[3] + d;
    h[4] = h[4] + e;
    h[5] = h[5] + f;
    h[6] = h[6] + g;
    h[7] = h[7] + hh;
  }
  const out = new Uint8Array(32);
  const outView = new DataView(out.buffer);
  for (let i = 0; i < 8; i++) outView.setUint32(i * 4, h[i]);
  return out;
}
function hmacSha256(key, data) {
  const block = new Uint8Array(64);
  block.set(key.length > 64 ? sha256(key) : key);
  const inner = new Uint8Array(64 + data.length);
  const outer = new Uint8Array(64 + 32);
  for (let i = 0; i < 64; i++) {
    inner[i] = block[i] ^ 54;
    outer[i] = block[i] ^ 92;
  }
  inner.set(data, 64);
  outer.set(sha256(inner), 64);
  return sha256(outer);
}
function toHex(bytes2) {
  let out = "";
  for (const b of bytes2) out += b.toString(16).padStart(2, "0");
  return out;
}

// src/durable-objects.ts
var utf8 = new TextEncoder();
function encodeObjectName(name) {
  return encodeURIComponent(name).replace(
    /[!'()*]/g,
    (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  );
}
var OBJECT_CHAIN = Symbol.for("opngw.objectChain");
var STUB_TARGET = Symbol.for("opngw.stubTarget");
function currentChain() {
  const provider = globalThis[OBJECT_CHAIN];
  return typeof provider === "function" ? provider() ?? void 0 : void 0;
}
var ObjectId = class {
  constructor(hex, name) {
    this.hex = hex;
    this.name = name;
  }
  toString() {
    return this.hex;
  }
  equals(other) {
    return other.toString() === this.hex;
  }
};
function remoteError(exception) {
  const error = new Error(typeof exception.message === "string" ? exception.message : "");
  error.name = typeof exception.name === "string" && exception.name ? exception.name : "Error";
  return error;
}
var DurableObjectClient = class {
  constructor(name, config, rpc) {
    this.name = name;
    this.rpc = rpc;
    if (!config.unique_key) {
      throw new ConfigurationError(
        "not_configured",
        `binding ${name}: OPNGW_BINDINGS has no unique_key for this namespace (the runner's agent is older than 0.1.6)`
      );
    }
    this.className = config.class_name;
    this.component = config.component;
    this.runtime = config.runtime;
    this.uniqueKey = config.unique_key;
    this.key = sha256(utf8.encode(config.unique_key));
  }
  kind = "durable_object";
  className;
  component;
  runtime;
  uniqueKey;
  key;
  mac(data) {
    return hmacSha256(this.key, data).subarray(0, 16);
  }
  idOf(first, name) {
    const raw = new Uint8Array(32);
    raw.set(first);
    raw.set(this.mac(first), 16);
    return new ObjectId(toHex(raw), name);
  }
  idFromName(name) {
    return this.idOf(this.mac(utf8.encode(name)), name);
  }
  newUniqueId() {
    return this.idOf(crypto.getRandomValues(new Uint8Array(16)));
  }
  idFromString(id) {
    const hex = id.toLowerCase();
    if (!/^[0-9a-f]{64}$/.test(hex)) {
      throw new InvalidRequestError(
        "invalid",
        `binding ${this.name}: an object id is 64 hex digits`
      );
    }
    const first = new Uint8Array(16);
    for (let i = 0; i < 16; i++) first[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
    if (this.idOf(first).toString() !== hex) {
      throw new InvalidRequestError(
        "invalid",
        `binding ${this.name}: the id does not belong to this namespace`
      );
    }
    return new ObjectId(hex);
  }
  get(id) {
    const target = {
      id,
      name: id.name,
      fetch: (input, init) => this.fetchObject(id, input, init)
    };
    return new Proxy(target, {
      get: (t, prop) => {
        if (prop === "id" || prop === "name" || prop === "fetch") return t[prop];
        if (prop === STUB_TARGET) return { namespace: this, id };
        if (typeof prop === "symbol" || prop === "then" || prop === "toJSON") return void 0;
        return (...args) => this.call(id, prop, args);
      }
    });
  }
  getByName(name) {
    return this.get(this.idFromName(name));
  }
  jurisdiction() {
    return this;
  }
  /** The proxy's URL of an object, `/v1/objects/{binding}/{id}`: the root of its routes. */
  endpoint(id) {
    return this.rpc().durableObjectUrl(this.name, id.toString());
  }
  /** The headers of a call to an object: its name and the current event's chain. */
  headers(id) {
    const headers = {};
    if (id.name !== void 0) headers["x-opngw-object-name"] = encodeObjectName(id.name);
    const chain = currentChain();
    if (chain) headers["x-opngw-object-chain"] = chain;
    return headers;
  }
  /** An RPC call: the method's decoded result, or its exception thrown with the remote name. */
  async call(id, method, args) {
    const encoded = args.map((a) => encodeValue2(a));
    const answer = await this.rpc().objectRpc(
      this.name,
      id.toString(),
      method,
      encoded,
      this.headers(id)
    );
    if (answer.exception) throw remoteError(answer.exception);
    return Object.hasOwn(answer, "result") ? decodeValue2(answer.result) : void 0;
  }
  /** The object's `fetch`: the request's path and query route it, its whole URL reaches the object. */
  async fetchObject(id, input, init) {
    const request = new Request(input, init);
    const url = new URL(request.url);
    const headers = new Headers(request.headers);
    headers.set("x-opngw-object-url", request.url);
    for (const [k, v] of Object.entries(this.headers(id))) headers.set(k, v);
    const forward = {
      method: request.method,
      headers,
      redirect: "manual",
      signal: request.signal
    };
    if (request.body) {
      forward.body = request.body;
      forward.duplex = "half";
    }
    return this.rpc().objectFetch(this.name, id.toString(), url.pathname + url.search, forward);
  }
  /** A class host's call for its object's WebSockets (ADR-0121 §7). */
  callback(id, rest, init) {
    return this.rpc().objectCallback(this.name, id, rest, init);
  }
};

// src/kv.ts
var KV_MAX_KEY = 512;
var KV_MAX_VALUE = 2 << 20;
var KV_MAX_METADATA = 1024;
var encoder = new TextEncoder();
var decoder = new TextDecoder();
function checkKey(key) {
  if (typeof key !== "string" || key === "") {
    throw new InvalidRequestError("invalid", "a key is a non-empty string");
  }
  if (encoder.encode(key).length > KV_MAX_KEY) {
    throw new TooLargeError("too_large", `a key has at most ${KV_MAX_KEY} bytes`);
  }
}
function convert(bytes2, type) {
  switch (type) {
    case "text":
      return decoder.decode(bytes2);
    case "json":
      return JSON.parse(decoder.decode(bytes2));
    case "arrayBuffer":
      return bytes2.slice().buffer;
    case "stream":
      return new ReadableStream({
        start(controller) {
          controller.enqueue(bytes2);
          controller.close();
        }
      });
  }
}
async function bytesOf(value) {
  if (typeof value === "string") return encoder.encode(value);
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  if (ArrayBuffer.isView(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (value instanceof ReadableStream) {
    return new Uint8Array(await new Response(value).arrayBuffer());
  }
  throw new InvalidRequestError(
    "invalid",
    "a value is a string, ArrayBuffer, ArrayBufferView or ReadableStream"
  );
}
function optionsOf(options) {
  if (options === void 0) return { type: "text" };
  if (typeof options === "string") return { type: options };
  return {
    type: options.type ?? "text",
    ...options.cacheTtl !== void 0 ? { cacheTtl: options.cacheTtl } : {}
  };
}
var KvNamespace = class {
  kind = "kv";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  async get(key, options) {
    if (Array.isArray(key)) {
      const result = await this.getWithMetadata(key, options);
      return new Map([...result].map(([k, v]) => [k, v.value]));
    }
    return (await this.getWithMetadata(key, options)).value;
  }
  async getWithMetadata(key, options) {
    const { type, cacheTtl } = optionsOf(options);
    if (Array.isArray(key)) {
      if (key.length > 100) {
        throw new InvalidRequestError("invalid", "get takes at most 100 keys at once");
      }
      if (type !== "text" && type !== "json") {
        throw new InvalidRequestError("invalid", "several keys are read as text or json");
      }
      const entries = await Promise.all(
        key.map(async (k) => [k, await this.one(k, type, cacheTtl)])
      );
      return new Map(entries);
    }
    return this.one(key, type, cacheTtl);
  }
  async one(key, type, cacheTtl) {
    checkKey(key);
    if (cacheTtl !== void 0 && !(Number.isInteger(cacheTtl) && cacheTtl >= 30)) {
      throw new InvalidRequestError("invalid", "cacheTtl is a whole number of at least 30 seconds");
    }
    const entry = await this.backend.get(key, cacheTtl);
    if (!entry) return { value: null, metadata: null, cacheStatus: null };
    return {
      value: convert(entry.value, type),
      metadata: entry.metadata ?? null,
      cacheStatus: null
    };
  }
  /** Stores `value` under `key`; last write wins. */
  async put(key, value, options = {}) {
    checkKey(key);
    const bytes2 = await bytesOf(value);
    if (bytes2.length > KV_MAX_VALUE) {
      throw new TooLargeError("too_large", "a value has at most 2 MiB");
    }
    if (options.metadata !== void 0 && options.metadata !== null) {
      const text = JSON.stringify(options.metadata);
      if (encoder.encode(text).length > KV_MAX_METADATA) {
        throw new TooLargeError("too_large", "metadata has at most 1024 bytes as JSON");
      }
    }
    await this.backend.put(key, bytes2, options);
  }
  /** Removes `key`; a missing key is no error. */
  async delete(key) {
    checkKey(key);
    await this.backend.delete(key);
  }
  /** Keys in the order of their UTF-8 bytes, a page of at most `limit`. */
  async list(options = {}) {
    const limit = options.limit ?? 1e3;
    if (!Number.isInteger(limit) || limit < 1 || limit > 1e3) {
      throw new InvalidRequestError("invalid", "limit is 1 to 1000");
    }
    const page = await this.backend.list({ ...options, limit });
    const keys = page.keys;
    return page.complete || !page.cursor ? { keys, list_complete: true, cacheStatus: null } : { keys, list_complete: false, cursor: page.cursor, cacheStatus: null };
  }
};

// src/vectorize.ts
var VECTORIZE_MAX_DIMENSIONS = 1536;
var VECTORIZE_MAX_BATCH = 1e3;
var VECTORIZE_MAX_IDS = 1e3;
var VECTORIZE_MAX_ID = 64;
var VECTORIZE_MAX_METADATA = 10 << 10;
var VECTORIZE_MAX_TOP_K = 100;
var VECTORIZE_MAX_TOP_K_WITH_DATA = 50;
var encoder2 = new TextEncoder();
var bytes = (text) => encoder2.encode(text).length;
function invalid(name, message) {
  return new InvalidRequestError("invalid", `vectorize ${name}: ${message}`);
}
function values(name, input, what) {
  const list2 = input instanceof Float32Array || input instanceof Float64Array ? Array.from(input) : Array.isArray(input) ? input : void 0;
  if (!list2) throw invalid(name, `${what} are a list of numbers`);
  if (list2.length === 0 || list2.length > VECTORIZE_MAX_DIMENSIONS)
    throw invalid(name, `${what}: 1\u2013${VECTORIZE_MAX_DIMENSIONS} values`);
  for (const v of list2) {
    if (typeof v !== "number" || !Number.isFinite(v))
      throw invalid(name, `${what} are finite numbers`);
  }
  return list2;
}
function checkId(name, id) {
  if (typeof id !== "string" || id.length === 0 || bytes(id) > VECTORIZE_MAX_ID)
    throw invalid(name, "an id is 1\u201364 bytes of text");
  return id;
}
function wireVector(name, v, i) {
  if (typeof v !== "object" || v === null) throw invalid(name, `vectors[${i}] is an object`);
  const out = {
    id: checkId(name, v.id),
    values: values(name, v.values, `vectors[${i}].values`)
  };
  if (v.namespace !== void 0 && v.namespace !== null) {
    if (typeof v.namespace !== "string" || bytes(v.namespace) > VECTORIZE_MAX_ID)
      throw invalid(name, `vectors[${i}].namespace is text of at most 64 bytes`);
    out.namespace = v.namespace;
  }
  if (v.metadata !== void 0 && v.metadata !== null) {
    if (typeof v.metadata !== "object" || Array.isArray(v.metadata))
      throw invalid(name, `vectors[${i}].metadata is an object`);
    if (bytes(JSON.stringify(v.metadata)) > VECTORIZE_MAX_METADATA)
      throw invalid(name, `vectors[${i}].metadata is at most 10 KiB`);
    out.metadata = v.metadata;
  }
  return out;
}
function checkIds(name, ids) {
  if (!Array.isArray(ids)) throw invalid(name, "ids is a list of ids");
  if (ids.length > VECTORIZE_MAX_IDS)
    throw new TooLargeError("too_large", `vectorize ${name}: at most ${VECTORIZE_MAX_IDS} ids`);
  return ids.map((id) => checkId(name, id));
}
function wireOptions(name, options = {}) {
  const out = {};
  const data = options.returnValues === true || options.returnMetadata === true || options.returnMetadata === "all";
  const max = data ? VECTORIZE_MAX_TOP_K_WITH_DATA : VECTORIZE_MAX_TOP_K;
  if (options.topK !== void 0) {
    if (!Number.isInteger(options.topK) || options.topK < 1 || options.topK > max)
      throw invalid(
        name,
        `topK is 1\u2013${max}${data ? " with returnValues or returnMetadata: all" : ""}`
      );
    out.topK = options.topK;
  }
  if (options.namespace !== void 0) {
    if (typeof options.namespace !== "string" || bytes(options.namespace) > VECTORIZE_MAX_ID)
      throw invalid(name, "namespace is text of at most 64 bytes");
    out.namespace = options.namespace;
  }
  if (options.returnValues !== void 0) out.returnValues = options.returnValues;
  if (options.returnMetadata !== void 0) out.returnMetadata = options.returnMetadata;
  if (options.filter !== void 0) {
    const compact = JSON.stringify(options.filter);
    if (Object.keys(options.filter).length === 0 || bytes(compact) >= 2048)
      throw invalid(name, "a filter is non-empty and under 2048 bytes");
    out.filter = options.filter;
  }
  return out;
}
function vector(v) {
  const out = { id: v.id, values: v.values ?? [] };
  if (v.namespace !== void 0 && v.namespace !== null) out.namespace = v.namespace;
  if (v.metadata !== void 0 && v.metadata !== null) out.metadata = v.metadata;
  return out;
}
function matches(answer) {
  const wire = answer;
  const list2 = (wire.matches ?? []).map((m) => {
    const out = { id: m.id, score: m.score ?? 0 };
    if (m.values !== void 0) out.values = m.values;
    if (m.namespace !== void 0 && m.namespace !== null) out.namespace = m.namespace;
    if (m.metadata !== void 0 && m.metadata !== null) out.metadata = m.metadata;
    return out;
  });
  return { matches: list2, count: wire.count ?? list2.length };
}
function mutation(answer) {
  const wire = answer;
  return { mutationId: wire.mutationId ?? "", ids: wire.ids ?? [], count: wire.count ?? 0 };
}
var VectorizeIndex = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "vectorize";
  /** Dimensions, vector count and the last mutation (Cloudflare's `VectorizeIndexInfo`). */
  async describe() {
    const wire = await this.backend.describe();
    return {
      vectorCount: wire.vectorCount ?? 0,
      dimensions: wire.dimensions ?? 0,
      processedUpToDatetime: wire.processedUpToDatetime ?? 0,
      processedUpToMutation: wire.processedUpToMutation ?? 0,
      ...wire.metric ? { metric: wire.metric } : {}
    };
  }
  /** The `topK` nearest vectors to `vector`, best first (scores as Vectorize's for the metric). */
  async query(vector2, options) {
    const body = {
      vector: values(this.name, vector2, "the query's values"),
      ...wireOptions(this.name, options)
    };
    return matches(await this.backend.call("query", body));
  }
  /** The nearest vectors to the stored vector `vectorId`; none when it does not exist. */
  async queryById(vectorId, options) {
    const body = { id: checkId(this.name, vectorId), ...wireOptions(this.name, options) };
    return matches(await this.backend.call("query", body));
  }
  /** Inserts vectors; an id that exists keeps its vector. */
  insert(vectors) {
    return this.write("insert", vectors);
  }
  /** Inserts vectors or replaces existing ones in full (values, namespace and metadata). */
  upsert(vectors) {
    return this.write("upsert", vectors);
  }
  async deleteByIds(ids) {
    return mutation(await this.backend.call("delete_by_ids", { ids: checkIds(this.name, ids) }));
  }
  /** The vectors with these ids, with values, namespace and metadata; unknown ids are left out. */
  async getByIds(ids) {
    const answer = await this.backend.call("get_by_ids", { ids: checkIds(this.name, ids) });
    return (answer.vectors ?? []).map(vector);
  }
  async write(op, vectors) {
    if (!Array.isArray(vectors)) throw invalid(this.name, "vectors is a list of vectors");
    if (vectors.length > VECTORIZE_MAX_BATCH)
      throw new TooLargeError(
        "too_large",
        `vectorize ${this.name}: at most ${VECTORIZE_MAX_BATCH} vectors per call`
      );
    const body = { vectors: vectors.map((v, i) => wireVector(this.name, v, i)) };
    return mutation(await this.backend.call(op, body));
  }
};

// src/realtime.ts
var seg = (s) => encodeURIComponent(s);
var RealtimeBinding = class {
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  kind = "realtime";
  /** Short-lived TURN credentials (`ttl` in seconds, 1–172800, default 86400). */
  async generateIceServers(options = {}) {
    return await this.backend.call("POST", "turn/ice-servers", options);
  }
  /** Cloudflare's `sessions/new`; answers `{sessionId, sessionDescription?}`. */
  async newSession(body = {}) {
    return await this.backend.call("POST", "sfu/sessions/new", body);
  }
  /** Cloudflare's `tracks/new` (local tracks with an offer, remote tracks by session and name). */
  async newTracks(sessionId, body) {
    return await this.backend.call(
      "POST",
      `sfu/sessions/${seg(sessionId)}/tracks/new`,
      body
    );
  }
  /** Cloudflare's `renegotiate`: the client's answer (or offer). */
  async renegotiate(sessionId, sessionDescription) {
    return await this.backend.call("PUT", `sfu/sessions/${seg(sessionId)}/renegotiate`, {
      sessionDescription
    });
  }
  /** Cloudflare's `tracks/close`. */
  async closeTracks(sessionId, body) {
    return await this.backend.call(
      "PUT",
      `sfu/sessions/${seg(sessionId)}/tracks/close`,
      body
    );
  }
  /**
   * Cloudflare's `datachannels/new`: publish a channel (`{location: "local", dataChannelName}`) or
   * subscribe to another session's (`{location: "remote", sessionId, dataChannelName}`); open each
   * with `negotiated: true` and the `id` of the answer.
   */
  async newDataChannels(sessionId, body) {
    return await this.backend.call(
      "POST",
      `sfu/sessions/${seg(sessionId)}/datachannels/new`,
      body
    );
  }
  /** `tracks/update`: the preferred simulcast layer of pulled tracks. */
  async updateTracks(sessionId, body) {
    return await this.backend.call(
      "PUT",
      `sfu/sessions/${seg(sessionId)}/tracks/update`,
      body
    );
  }
  /** Cloudflare's `GET sessions/{id}`: the session's tracks. */
  async getSession(sessionId) {
    return await this.backend.call("GET", `sfu/sessions/${seg(sessionId)}`);
  }
  /** A new meeting. */
  async createMeeting(options = {}) {
    return await this.backend.call("POST", "meetings", {
      title: options.title,
      record_on_start: options.recordOnStart
    });
  }
  /** A meeting by id. */
  async getMeeting(id) {
    return await this.backend.call("GET", `meetings/${seg(id)}`);
  }
  /** Adds a participant; its `token` joins the meeting from a client kit. */
  async addParticipant(meetingId, p) {
    return await this.backend.call("POST", `meetings/${seg(meetingId)}/participants`, {
      name: p.name,
      preset_name: p.presetName ?? "group_call_participant",
      custom_participant_id: p.customParticipantId,
      picture: p.picture
    });
  }
  /** A new token for a participant; older ones stop working. */
  async refreshParticipantToken(meetingId, participantId) {
    return await this.backend.call(
      "POST",
      `meetings/${seg(meetingId)}/participants/${seg(participantId)}/token`
    );
  }
};

// src/analytics-engine.ts
var MARK = Symbol.for("opngw.analytics_engine");
var MAX_BLOBS = 20;
var MAX_DOUBLES = 20;
var MAX_INDEXES = 1;
var MAX_BLOB_BYTES = 16e3;
var MAX_INDEX_BYTES = 96;
var MAX_POINTS = 250;
var utf82 = new TextEncoder();
function fail(message) {
  throw new TypeError(`writeDataPoint(): ${message}`);
}
function list(point, key) {
  const value = point[key];
  if (value === void 0 || value === null) return [];
  if (!Array.isArray(value)) fail(`${key} is an array`);
  return value;
}
function wireValue(value, what) {
  if (value === null || value === void 0) return [null, 0];
  if (typeof value === "string") return [value, utf82.encode(value).length];
  let bytes2;
  if (value instanceof ArrayBuffer) bytes2 = new Uint8Array(value);
  else if (ArrayBuffer.isView(value))
    bytes2 = new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  if (!bytes2) fail(`${what} is a string, an ArrayBuffer or null`);
  return [{ base64: encodeBase64(bytes2) }, bytes2.length];
}
function encodeDataPoint(point = {}) {
  if (typeof point !== "object" || point === null) fail("a data point is an object");
  const blobs = list(point, "blobs");
  const doubles = list(point, "doubles");
  const indexes = list(point, "indexes");
  if (doubles.length > MAX_DOUBLES) fail(`Maximum of ${MAX_DOUBLES} doubles supported.`);
  if (blobs.length > MAX_BLOBS) fail(`Maximum of ${MAX_BLOBS} blobs supported.`);
  if (indexes.length > MAX_INDEXES) fail(`Maximum of ${MAX_INDEXES} indexes supported.`);
  let size = 0;
  const wireBlobs = blobs.map((b) => {
    const [v, n] = wireValue(b, "a blob");
    size += n;
    return v;
  });
  if (size > MAX_BLOB_BYTES) fail(`Cumulative size of blobs exceeds ${MAX_BLOB_BYTES} bytes).`);
  const wireIndexes = indexes.map((i) => {
    const [v, n] = wireValue(i, "an index");
    if (n > MAX_INDEX_BYTES) fail(`Size of indexes[0] exceeds ${MAX_INDEX_BYTES} bytes).`);
    return v;
  });
  for (const d of doubles) {
    if (typeof d !== "number" || !Number.isFinite(d)) fail("doubles are finite numbers");
  }
  const out = {};
  if (point.blobs != null) out.blobs = wireBlobs;
  if (point.doubles != null) out.doubles = doubles;
  if (point.indexes != null) out.indexes = wireIndexes;
  return out;
}
var AnalyticsEngineDataset = class _AnalyticsEngineDataset {
  constructor(name, backend, ctx) {
    this.name = name;
    this.backend = backend;
    this.ctx = ctx;
  }
  kind = "analytics_engine";
  [MARK] = true;
  pending = [];
  scheduled = false;
  written = 0;
  inflight = /* @__PURE__ */ new Set();
  /**
   * Checks the point (throws a `TypeError` with Cloudflare's message) and sends it in the
   * background with the other points of this turn.
   */
  writeDataPoint(point) {
    const wire = encodeDataPoint(point);
    if (this.ctx) {
      if (this.written >= MAX_POINTS) {
        console.warn(
          `analytics engine ${this.name}: more than ${MAX_POINTS} data points in one invocation; the point is dropped`
        );
        return;
      }
      this.written++;
    }
    this.pending.push(wire);
    if (!this.scheduled) {
      this.scheduled = true;
      queueMicrotask(() => this.send());
    }
  }
  /** Waits until everything written so far is sent (opngw's; Cloudflare has none). */
  async flush() {
    this.send();
    while (this.inflight.size > 0) await Promise.all([...this.inflight]);
  }
  /** The dataset of one invocation: its sends go to `ctx.waitUntil`, at most 250 points. */
  withContext(ctx) {
    return new _AnalyticsEngineDataset(this.name, this.backend, ctx);
  }
  send() {
    this.scheduled = false;
    const points = this.pending;
    this.pending = [];
    for (let i = 0; i < points.length; i += MAX_POINTS) {
      const sent = this.backend.write(points.slice(i, i + MAX_POINTS)).catch((err) => {
        console.error(`analytics engine ${this.name}: writing data points failed:`, err);
      }).finally(() => this.inflight.delete(sent));
      this.inflight.add(sent);
      this.ctx?.waitUntil(sent);
    }
  }
};

// src/postgres.ts
var PostgresBinding = class {
  constructor(name, resolver, initial) {
    this.name = name;
    this.resolver = resolver;
    if (initial) {
      this.resolved = initial;
      this.cache.set("app", Promise.resolve(initial));
    }
  }
  kind = "postgres";
  cache = /* @__PURE__ */ new Map();
  resolved;
  /** Connection data for the application role (default) or the owner role (migrations). */
  info(role = "app") {
    let pending = this.cache.get(role);
    if (!pending) {
      pending = this.resolver(role);
      this.cache.set(role, pending);
      pending.then(
        (info) => {
          if (role === "app") this.resolved = info;
        },
        () => this.cache.delete(role)
      );
    }
    return pending;
  }
  current() {
    if (!this.resolved) {
      throw new ConfigurationError(
        "not_ready",
        `postgres binding ${this.name}: call "await env.${this.name}.info()" (or loadEnv()) before reading connection values synchronously`
      );
    }
    return this.resolved;
  }
  get connectionString() {
    return this.current().connectionString;
  }
  get host() {
    return this.current().host;
  }
  get port() {
    return this.current().port;
  }
  get database() {
    return this.current().database;
  }
  get user() {
    return this.current().user;
  }
  get password() {
    return this.current().password;
  }
};

// src/queue.ts
var QUEUE_MAX_MESSAGE = 128 << 10;
var QUEUE_MAX_BATCH = 100;
var QUEUE_MAX_BATCH_BYTES = 256 << 10;
var QUEUE_MAX_DELAY = 12 * 3600;
var encoder3 = new TextEncoder();
function wireMessage(body, contentType, delaySeconds) {
  let type;
  if (contentType === void 0 || contentType === "v8") {
    type = body instanceof ArrayBuffer || ArrayBuffer.isView(body) ? "bytes" : "json";
  } else if (contentType === "json" || contentType === "text" || contentType === "bytes") {
    type = contentType;
  } else {
    throw new InvalidRequestError("invalid", `unknown content type ${String(contentType)}`);
  }
  let wire;
  let size;
  if (type === "bytes") {
    if (!(body instanceof ArrayBuffer || ArrayBuffer.isView(body))) {
      throw new InvalidRequestError("invalid", "a bytes message's body is an ArrayBuffer or view");
    }
    const bytes2 = body instanceof ArrayBuffer ? new Uint8Array(body) : new Uint8Array(body.buffer, body.byteOffset, body.byteLength);
    wire = encodeBase64(bytes2);
    size = bytes2.length;
  } else if (type === "text") {
    if (typeof body !== "string") {
      throw new InvalidRequestError("invalid", "a text message's body is a string");
    }
    wire = body;
    size = encoder3.encode(body).length;
  } else {
    const text = JSON.stringify(body);
    if (text === void 0) {
      throw new InvalidRequestError("invalid", "a json message's body must be JSON-serializable");
    }
    wire = body;
    size = encoder3.encode(text).length;
  }
  if (size > QUEUE_MAX_MESSAGE) {
    throw new TooLargeError("too_large", "a message has at most 128 KiB");
  }
  if (delaySeconds !== void 0 && !(Number.isInteger(delaySeconds) && delaySeconds >= 0 && delaySeconds <= QUEUE_MAX_DELAY)) {
    throw new InvalidRequestError("invalid", "delaySeconds is a whole number from 0 to 43200");
  }
  return {
    message: {
      body: wire,
      content_type: type,
      ...delaySeconds !== void 0 ? { delay_seconds: delaySeconds } : {}
    },
    size
  };
}
function messageBody(body, contentType) {
  if (contentType !== "bytes") return body;
  return decodeBase64(typeof body === "string" ? body : "").slice().buffer;
}
var QueueBinding = class {
  kind = "queue";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  /** Sends one message; it is stored durably when the promise resolves. */
  async send(body, options = {}) {
    const { message } = wireMessage(body, options.contentType, options.delaySeconds);
    await this.backend.send([message]);
  }
  /** Sends up to 100 messages (256 KiB together) in one call, all or none. */
  async sendBatch(messages, options = {}) {
    const wire = [];
    let total = 0;
    for (const m of messages) {
      const { message, size } = wireMessage(
        m.body,
        m.contentType,
        m.delaySeconds ?? options.delaySeconds
      );
      wire.push(message);
      total += size;
    }
    if (wire.length === 0) return;
    if (wire.length > QUEUE_MAX_BATCH) {
      throw new TooLargeError("too_large", "a batch has at most 100 messages");
    }
    if (total > QUEUE_MAX_BATCH_BYTES) {
      throw new TooLargeError("too_large", "a batch has at most 256 KiB");
    }
    await this.backend.send(wire);
  }
  /** Leases up to `batchSize` messages (a pull consumer); acknowledge them with `ack`. */
  async pull(options = {}) {
    const pulled = await this.backend.pull(options);
    return pulled.map((m) => ({
      id: m.id,
      leaseId: m.lease_id,
      timestamp: new Date(m.timestamp),
      attempts: m.attempts,
      body: messageBody(m.body, m.content_type)
    }));
  }
  /** Deletes acknowledged messages and returns retried ones to the queue (after a delay). */
  async ack(request) {
    return this.backend.ack(Array.isArray(request) ? { acks: request } : request);
  }
};

// src/service.ts
var ServiceBinding = class {
  kind = "service";
  name;
  send;
  constructor(name, send) {
    this.name = name;
    this.send = send;
  }
  /**
   * Sends a request to the bound component, as `fetch` does. Only the path and query of the URL
   * count (`"/charges"`, `"http://payments/charges"` and a `Request` for any host are the same);
   * method, headers and body are passed on, redirects come back as they are. Throws
   * `BindingNotFoundError`, `WrongKindError` or `UnavailableError` (no ready instance of the
   * target within 30 s) for failures of the binding; the target's own answers, errors included,
   * are returned.
   */
  async fetch(input, init) {
    const request = input instanceof Request && init === void 0 ? input : new Request(
      input instanceof Request ? input : new URL(String(input), `http://${this.name}`),
      init
    );
    const url = new URL(request.url);
    const hasBody = request.body !== null && request.method !== "GET" && request.method !== "HEAD";
    return this.send(url.pathname + url.search, {
      method: request.method,
      headers: request.headers,
      redirect: "manual",
      signal: request.signal,
      ...hasBody ? { body: request.body, duplex: "half" } : {}
    });
  }
};

// src/split.ts
function splitStatements(text) {
  const out = [];
  let start = 0;
  let i = 0;
  let meaningful = false;
  const push = (end) => {
    const stmt = text.slice(start, end).trim();
    if (meaningful && stmt) out.push(stmt);
    meaningful = false;
  };
  while (i < text.length) {
    const c = text[i];
    const next = text[i + 1];
    if (c === "-" && next === "-") {
      const nl = text.indexOf("\n", i);
      i = nl === -1 ? text.length : nl + 1;
      continue;
    }
    if (c === "/" && next === "*") {
      const end = text.indexOf("*/", i + 2);
      i = end === -1 ? text.length : end + 2;
      continue;
    }
    if (c === "'" || c === '"' || c === "`" || c === "[") {
      const close = c === "[" ? "]" : c;
      let j = i + 1;
      while (j < text.length) {
        if (text[j] === close) {
          if (close !== "]" && text[j + 1] === close) {
            j += 2;
            continue;
          }
          break;
        }
        j++;
      }
      meaningful = true;
      i = j + 1;
      continue;
    }
    if (c === "$") {
      const m = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/.exec(text.slice(i));
      if (m) {
        const tag2 = m[0];
        const end = text.indexOf(tag2, i + tag2.length);
        meaningful = true;
        i = end === -1 ? text.length : end + tag2.length;
        continue;
      }
    }
    if (c === ";") {
      push(i);
      start = i + 1;
      i++;
      continue;
    }
    if (!/\s/.test(c)) meaningful = true;
    i++;
  }
  push(text.length);
  return out;
}

// src/sqlite.ts
var CONSTRAINTS = /* @__PURE__ */ new Set(["first-primary", "first-unconstrained"]);
function answerOf(answer) {
  return Array.isArray(answer) ? { results: answer } : answer;
}
function toMeta(meta) {
  const out = {
    changes: meta?.changes ?? 0,
    last_row_id: meta?.last_row_id ?? 0,
    duration: meta?.duration_ms ?? 0
  };
  if (typeof meta?.served_by_primary === "boolean") out.served_by_primary = meta.served_by_primary;
  if (typeof meta?.served_by_region === "string") out.served_by_region = meta.served_by_region;
  return out;
}
function toRaw(result) {
  return {
    columns: result.columns,
    rows: result.rows.map((row) => row.map(decodeValue)),
    meta: toMeta(result.meta)
  };
}
function toObjects(raw) {
  return raw.rows.map((row) => {
    const obj = {};
    raw.columns.forEach((name, i) => {
      obj[name] = row[i] ?? null;
    });
    return obj;
  });
}
var SqlitePreparedStatement = class _SqlitePreparedStatement {
  constructor(db, sql, params = [], session) {
    this.db = db;
    this.sql = sql;
    this.params = params;
    this.session = session;
  }
  bind(...values2) {
    return new _SqlitePreparedStatement(this.db, this.sql, values2, this.session);
  }
  /** @internal */
  toWire() {
    return { sql: this.sql, params: this.params.map(encodeValue) };
  }
  /** All rows as objects. */
  async all() {
    const raw = await this.db.executeOne(this, this.session);
    return { results: toObjects(raw), success: true, meta: raw.meta };
  }
  async first(column) {
    const raw = await this.db.executeOne(this, this.session);
    const [row] = toObjects(raw);
    if (!row) return null;
    if (column === void 0) return row;
    if (!(column in row)) {
      throw new OpngwError("invalid", `column ${column} is not in the result`);
    }
    return row[column] ?? null;
  }
  /** Runs the statement; the result carries meta data and no rows. */
  async run() {
    const raw = await this.db.executeOne(this, this.session);
    return { results: [], success: true, meta: raw.meta };
  }
  async raw(options) {
    const raw = await this.db.executeOne(this, this.session);
    const rows = raw.rows;
    return options?.columnNames ? [raw.columns, ...rows] : rows;
  }
};
var SqliteBinding = class {
  constructor(name, executor) {
    this.name = name;
    this.executor = executor;
  }
  kind = "sqlite";
  prepare(sql) {
    return new SqlitePreparedStatement(this, sql);
  }
  /** Runs the statements in one transaction: all or none. */
  batch(statements) {
    return this.runBatch(statements);
  }
  /**
   * Starts a session (D1's `withSession`, opngw ADR-0125): its queries see at least the state of
   * the session's earlier queries, while reads may be answered by a read replica. Starts with
   * `"first-unconstrained"` (any copy, the default), `"first-primary"`, or a bookmark of an
   * earlier session's `getBookmark()` to continue at least from there. Queries outside a
   * session always reach the primary.
   */
  withSession(constraintOrBookmark = "first-unconstrained") {
    return new SqliteSession(this, constraintOrBookmark);
  }
  /** @internal */
  async runBatch(statements, session) {
    if (statements.length === 0) return [];
    const results = await this.query(
      statements.map((s) => s.toWire()),
      session
    );
    return results.map((r) => {
      const raw = toRaw(r);
      return { results: toObjects(raw), success: true, meta: raw.meta };
    });
  }
  /** @internal */
  async query(statements, session) {
    if (!session) return answerOf(await this.executor.query(statements)).results;
    const answer = answerOf(await this.executor.query(statements, session.header()));
    if (typeof answer.bookmark === "string") session.saw(answer.bookmark);
    return answer.results;
  }
  /**
   * Runs SQL text without parameters, split at top-level semicolons, as one transaction.
   * Trigger bodies with inner semicolons are not split correctly: use `prepare()` for those.
   */
  async exec(sql) {
    const statements = splitStatements(sql);
    if (statements.length === 0) return { count: 0, duration: 0 };
    const results = await this.query(statements.map((s) => ({ sql: s, params: [] })));
    return {
      count: results.length,
      duration: results.reduce((sum, r) => sum + (r.meta?.duration_ms ?? 0), 0)
    };
  }
  /**
   * Runs statements in one transaction and returns raw results (columns, rows as arrays, meta).
   * Not part of D1: drivers such as Strata's use it to keep duplicate column names apart.
   */
  async execute(statements) {
    if (statements.length === 0) return [];
    const wire = statements.map((s) => ({ sql: s.sql, params: (s.params ?? []).map(encodeValue) }));
    return (await this.query(wire)).map(toRaw);
  }
  /** @internal */
  async executeOne(statement, session) {
    const [result] = await this.query([statement.toWire()], session);
    if (!result) throw new OpngwError("invalid", "the SQLite query API returned no result");
    return toRaw(result);
  }
};
var SqliteSession = class {
  /** @internal */
  constructor(db, initial) {
    this.db = db;
    this.initial = initial;
  }
  #bookmark = null;
  /** A statement that runs in this session. */
  prepare(sql) {
    return new SqlitePreparedStatement(this.db, sql, [], this);
  }
  /** Runs the statements in one transaction in this session. */
  batch(statements) {
    return this.db.runBatch(statements, this);
  }
  /**
   * The latest state the session has seen: pass it to `withSession` to continue there. `null`
   * before the first query (and from servers before read replicas).
   */
  getBookmark() {
    return this.#bookmark;
  }
  /** @internal The `x-opngw-session` of the next query. */
  header() {
    const initial = this.initial;
    const bookmark = this.#bookmark;
    if (bookmark === null) return initial;
    return !CONSTRAINTS.has(initial) && initial > bookmark ? initial : bookmark;
  }
  /** @internal */
  saw(bookmark) {
    if (this.#bookmark === null || bookmark > this.#bookmark) this.#bookmark = bookmark;
  }
};

// src/workflow-binding.ts
var WORKFLOW_MAX_BATCH = 100;
var WORKFLOW_MAX_JSON = 1 << 20;
var WORKFLOW_MAX_EVENT_TYPE = 256;
var STATUSES = /* @__PURE__ */ new Set([
  "queued",
  "running",
  "paused",
  "errored",
  "terminated",
  "complete",
  "waiting",
  "waitingForPause"
]);
var ID = /^[A-Za-z0-9_][A-Za-z0-9_-]{0,99}$/;
function isWorkflowInstanceId(id) {
  return typeof id === "string" && ID.test(id);
}
function checkId2(id) {
  if (!isWorkflowInstanceId(id)) {
    throw new InvalidRequestError(
      "invalid",
      "an instance id has 1\u2013100 characters of [A-Za-z0-9_-] and does not start with -"
    );
  }
  return id;
}
var encoder4 = new TextEncoder();
function checkJson(value, what) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch (cause) {
    throw new InvalidRequestError("invalid", `${what} is not JSON`, 0, { cause });
  }
  if (text !== void 0 && encoder4.encode(text).length > WORKFLOW_MAX_JSON) {
    throw new TooLargeError("too_large", `${what} has at most 1 MiB as JSON`);
  }
}
function statusName(status) {
  return typeof status === "string" && STATUSES.has(status) ? status : "unknown";
}
var WorkflowInstance = class {
  id;
  backend;
  constructor(id, backend) {
    this.id = id;
    this.backend = backend;
  }
  /** The instance's status, with its output once complete and its error once errored. */
  async status() {
    const wire = await this.backend.status(this.id);
    return {
      status: statusName(wire.status),
      ...wire.output !== void 0 && wire.output !== null ? { output: wire.output } : {},
      ...wire.error ? { error: { name: wire.error.name, message: wire.error.message } } : {}
    };
  }
  /**
   * Pauses the instance: the engine does not call it until `resume` (a call in flight finishes
   * first, `waitingForPause`). Throws `InstanceFinishedError` once it has ended.
   */
  async pause() {
    await this.backend.action(this.id, "pause");
  }
  /** Resumes a paused instance. Throws `InstanceFinishedError` once it has ended. */
  async resume() {
    await this.backend.action(this.id, "resume");
  }
  /** Ends the instance as `terminated`. */
  async terminate() {
    await this.backend.action(this.id, "terminate");
  }
  /**
   * Starts the instance again with its params, dropping its steps and events (also once it has
   * ended). Throws `InstanceBusyError` while a call of the engine holds it.
   */
  async restart() {
    await this.backend.action(this.id, "restart");
  }
  /** Delivers an event to `step.waitForEvent(…, { type })`; kept until a step waits for it. */
  async sendEvent(event) {
    if (typeof event?.type !== "string" || event.type.trim() === "" || encoder4.encode(event.type).length > WORKFLOW_MAX_EVENT_TYPE) {
      throw new InvalidRequestError("invalid", "an event's type has 1\u2013256 characters");
    }
    if (event.payload !== void 0) checkJson(event.payload, "an event's payload");
    await this.backend.event(
      this.id,
      event.payload === void 0 ? { type: event.type } : { type: event.type, payload: event.payload }
    );
  }
};
var WorkflowBinding = class {
  kind = "workflow";
  name;
  backend;
  constructor(name, backend) {
    this.name = name;
    this.backend = backend;
  }
  body(options) {
    const body = {};
    if (options?.id !== void 0) body.id = checkId2(options.id);
    if (options?.params !== void 0) {
      checkJson(options.params, "params");
      body.params = options.params;
    }
    return body;
  }
  /**
   * Starts an instance (with the engine's UUID as its id unless `id` is given). Throws
   * `InstanceExistsError` when the id is taken, `WorkflowNotFoundError` when no live deployment
   * has the workflow.
   */
  async create(options) {
    const created = await this.backend.create(this.body(options));
    return new WorkflowInstance(created.id, this.backend);
  }
  /**
   * Starts up to 100 instances, one after another. Like Cloudflare's, it is idempotent: an id
   * that exists already gives a handle to that instance instead of an error.
   */
  async createBatch(batch) {
    if (batch.length > WORKFLOW_MAX_BATCH) {
      throw new InvalidRequestError("invalid", "createBatch takes at most 100 instances");
    }
    const bodies = batch.map((options) => this.body(options));
    const instances = [];
    for (const body of bodies) {
      try {
        const created = await this.backend.create(body);
        instances.push(new WorkflowInstance(created.id, this.backend));
      } catch (error) {
        if (!(error instanceof InstanceExistsError) || body.id === void 0) throw error;
        instances.push(new WorkflowInstance(body.id, this.backend));
      }
    }
    return instances;
  }
  /** The instance of that id; throws `InstanceNotFoundError` when there is none. */
  async get(id) {
    checkId2(id);
    const found = await this.backend.status(id);
    return new WorkflowInstance(found.id || id, this.backend);
  }
};

// src/workerd.ts
var BASE = "http://opngw-bindings";
function rpcOf(env) {
  return new BindingsRpc(BASE, (input, init) => env.rpc.fetch(input, init));
}
function sqlite(env) {
  const rpc = rpcOf(env);
  return new SqliteBinding(env.name, {
    query: (statements, session) => rpc.sqliteQuery(env.name, statements, session)
  });
}
function bucket(env) {
  return new BucketBinding(env.name, rpcBucketBackend(rpcOf(env), env.name));
}
function service(env) {
  const rpc = rpcOf(env);
  return new ServiceBinding(env.name, (path, init) => rpc.service(env.name, path, init));
}
function kv(env) {
  const rpc = rpcOf(env);
  return new KvNamespace(env.name, {
    get: (k, ttl) => rpc.kvGet(env.name, k, ttl),
    put: (k, v, o) => rpc.kvPut(env.name, k, v, o),
    delete: (k) => rpc.kvDelete(env.name, k),
    list: (o) => rpc.kvList(env.name, o)
  });
}
function vectorize(env) {
  const rpc = rpcOf(env);
  return new VectorizeIndex(env.name, {
    call: (op, body) => rpc.vectorizeCall(env.name, op, body),
    describe: () => rpc.vectorizeDescribe(env.name)
  });
}
function images(env) {
  const rpc = rpcOf(env);
  return new ImagesBinding(env.name, {
    info: (image) => rpc.imagesInfo(env.name, image),
    transform: (options, image, draws) => rpc.imagesTransform(env.name, options, image, draws)
  });
}
function unsupportedInOpngw(what) {
  return new UnsupportedError(
    "unsupported_in_opngw",
    `${what} of Cloudflare's browser binding is not available on opngw (ADR-0130)`
  );
}
function browser(env) {
  const base = `${BASE}/v1/browser/${encodeURIComponent(env.name)}`;
  const send = (path, init) => env.rpc.fetch(`${base}${path}`, init);
  const json2 = async (path, init) => {
    const res = await send(path, init);
    if (!res.ok) throw await errorFromResponse(res, `browser ${env.name}`);
    return res.json();
  };
  const session = (id) => `/v1/devtools/browser/${encodeURIComponent(id)}`;
  const checkOptions = (options) => {
    for (const key of ["recording", "guardrails", "outboundByHost"]) {
      if (options?.[key] !== void 0) throw unsupportedInOpngw(`the option ${key}`);
    }
  };
  const acquire = async (options) => {
    checkOptions(options);
    const query = options?.keepAlive !== void 0 ? `?keep_alive=${options.keepAlive}` : "";
    return await json2(`/v1/devtools/browser${query}`, { method: "POST" });
  };
  const connectSession = (sessionId) => Promise.resolve({
    sessionId,
    webSocket: {
      fetch: (_input, init) => {
        const headers = new Headers(init?.headers);
        headers.set("upgrade", "websocket");
        return send(session(sessionId), { ...init, method: "GET", headers, body: null });
      }
    }
  });
  return {
    fetch: (input, init) => {
      const request = new Request(input, init);
      const url = new URL(request.url);
      return env.rpc.fetch(`${base}${url.pathname}${url.search}`, request);
    },
    acquire,
    launch: async (options) => connectSession((await acquire(options)).sessionId),
    connectSession,
    listSessions: async () => (await json2("/v1/sessions")).sessions ?? [],
    getSession: async (sessionId) => {
      const res = await send(session(sessionId));
      if (res.status === 404) {
        const error = await errorFromResponse(res, `browser ${env.name}`);
        if (error.code === "binding_not_found") throw error;
        return null;
      }
      if (!res.ok) throw await errorFromResponse(res, `browser ${env.name}`);
      return await res.json();
    },
    closeSession: (sessionId) => json2(session(sessionId), { method: "DELETE" }),
    history: async () => (await json2("/v1/history")).history ?? [],
    limits: () => json2("/v1/limits"),
    quickAction: (action, body) => send(`/quick/${encodeURIComponent(action)}`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body)
    }),
    getLiveView: async (sessionId, options) => {
      const query = new URLSearchParams({ mode: options?.mode ?? "view" });
      if (options?.targetId) query.set("target_id", options.targetId);
      if (options?.liveViewUrlExpiresInMs !== void 0) {
        query.set("expires_in_ms", String(options.liveViewUrlExpiresInMs));
      }
      return await json2(`${session(sessionId)}/live_view?${query}`);
    },
    script: () => {
      throw unsupportedInOpngw("script");
    },
    get devtools() {
      throw unsupportedInOpngw("devtools");
    }
  };
}
function stream(env) {
  const rpc = rpcOf(env);
  return new StreamBinding(env.name, {
    call: (method, path, body, contentType) => rpc.streamCall(env.name, method, path, body, contentType)
  });
}
function media(env) {
  const rpc = rpcOf(env);
  return new MediaBinding(env.name, {
    transform: (options, input) => rpc.mediaTransform(env.name, options, input)
  });
}
function realtime(env) {
  const rpc = rpcOf(env);
  return new RealtimeBinding(env.name, {
    call: (method, path, body) => rpc.realtimeCall(env.name, method, path, body)
  });
}
function analytics_engine(env) {
  const rpc = rpcOf(env);
  return new AnalyticsEngineDataset(env.name, {
    write: (points) => rpc.analyticsEngineWrite(env.name, points)
  });
}
function queue(env) {
  const rpc = rpcOf(env);
  return new QueueBinding(env.name, {
    send: (m) => rpc.queueSend(env.name, m),
    pull: (o) => rpc.queuePull(env.name, o),
    ack: (r) => rpc.queueAck(env.name, r)
  });
}
function workflow(env) {
  const rpc = rpcOf(env);
  return new WorkflowBinding(env.name, {
    create: (b) => rpc.workflowCreate(env.name, b),
    status: (id) => rpc.workflowStatus(env.name, id),
    action: (id, a) => rpc.workflowAction(env.name, id, a),
    event: (id, e) => rpc.workflowEvent(env.name, id, e)
  });
}
function durable_object(env) {
  return new DurableObjectClient(
    env.name,
    { class_name: env.class_name, unique_key: env.unique_key, runtime: "container" },
    () => rpcOf(env)
  );
}
function postgres(env) {
  const rpc = rpcOf(env);
  const binding = new PostgresBinding(env.name, (role) => rpc.postgres(env.name, role));
  const hyperdrive = () => {
    if (!env.hyperdrive) {
      throw new ConfigurationError(
        "not_configured",
        `binding ${env.name}: this isolate has no PostgreSQL connection (the runner gave no hyperdrive binding); info() still works`
      );
    }
    return env.hyperdrive;
  };
  return Object.defineProperties(binding, {
    connectionString: { get: () => hyperdrive().connectionString, enumerable: true },
    host: { get: () => hyperdrive().host, enumerable: true },
    port: { get: () => hyperdrive().port, enumerable: true },
    user: { get: () => hyperdrive().user, enumerable: true },
    password: { get: () => hyperdrive().password, enumerable: true },
    database: { get: () => hyperdrive().database, enumerable: true },
    connect: { value: () => hyperdrive().connect() },
    owner: {
      value: async () => {
        const h = hyperdrive();
        const owner = await rpc.postgres(env.name, "owner");
        const host = h.host;
        const port = h.port;
        return {
          connectionString: `postgresql://${encodeURIComponent(owner.user)}:${encodeURIComponent(owner.password)}@${host}:${port}/${encodeURIComponent(owner.database)}?sslmode=disable`,
          host,
          port,
          user: owner.user,
          password: owner.password,
          database: owner.database
        };
      }
    }
  });
}
export {
  analytics_engine,
  browser,
  bucket,
  durable_object,
  images,
  kv,
  media,
  postgres,
  queue,
  realtime,
  service,
  sqlite,
  stream,
  vectorize,
  workflow
};
