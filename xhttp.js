// XHTTP transport (wire-compatible with xray-core splithttp/XHTTP clients).
// هر اتصال تونل اینجا به شکل درخواست‌های HTTP عادی می‌آید:
//   GET  {path}/{sessionId}        ← پای‌یکان دانلود (پاسخ استریم)
//   POST {path}/{sessionId}/{seq}  ← بسته‌های آپلود (packet-up)
//   POST {path}/{sessionId}        ← آپلود استریم (stream-up)
//   POST {path}                    ← هر دو جهت روی یک درخواست (stream-one)
// منطق VLESS در session.js با همین ترنسپورت اجرا می‌شود.

import { runPipe } from "./session.js";
import { getDb } from "./db.js";

const MAX_PACKET_BYTES = 1_100_000;
const SESSION_REAP_MS = 30_000;
const MAX_SESSIONS = 4096;
const HOLD_OPEN_MAX_MS = 15 * 60_000;

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// پدینگ پاسخ، مطابق رفتار پیش‌فرض xray (طول تصادفی ۱۰۰ تا ۱۰۰۰)
function paddingValue() {
  return "X".repeat(100 + Math.floor(Math.random() * 901));
}

function tunnelHeaders(request) {
  const headers = new Headers();
  const origin = request.headers.get("origin");
  headers.set("Access-Control-Allow-Origin", origin || "*");
  headers.set("X-Padding", paddingValue());
  return headers;
}

function clientIpFromRequest(request) {
  const xff = request.headers.get("x-forwarded-for");
  if (xff) {
    const parts = String(xff).split(",").map((s) => s.trim()).filter(Boolean);
    if (parts.length) return parts[parts.length - 1];
  }
  const real = request.headers.get("x-real-ip");
  if (real) return String(real).trim();
  return "unknown";
}

// ---------------------------------------------------------------
// صف آپلود مرتب‌شده: بسته‌ها با شماره‌ی توالی به ترتیب تحویل داده می‌شوند
// یا (در حالت stream-up) بدنه‌ی یک درخواست استریم مستقیماً خوانده می‌شود.
// ---------------------------------------------------------------
class UploadQueue {
  constructor() {
    this.packets = new Map();
    this.nextSeq = 0;
    this.reader = null;
    this.closed = false;
    this.heapBytes = 0;
    this._waiters = [];
    this._readerDoneHooks = [];
  }

  _wake() {
    for (const w of this._waiters.splice(0)) w();
  }

  wait() {
    return new Promise((resolve) => this._waiters.push(resolve));
  }

  pushPacket(seq, chunk) {
    if (this.closed || this.reader) return false;
    if (seq < this.nextSeq) return true; // بسته‌ی تکراری قدیمی؛ دور انداخته می‌شود
    const list = this.packets.get(seq) || [];
    list.push(chunk);
    this.packets.set(seq, list);
    this.heapBytes += chunk.length;
    this._wake();
    return true;
  }

  pushReader(reader) {
    if (this.closed || this.reader) return false;
    this.reader = reader;
    this.packets.clear();
    this._wake();
    return true;
  }

  onReaderDone(fn) {
    this._readerDoneHooks.push(fn);
  }

  end() {
    if (this.closed) return;
    this.closed = true;
    this._wake();
    this._fireReaderDone();
  }

  _fireReaderDone() {
    for (const fn of this._readerDoneHooks.splice(0)) {
      try {
        fn();
      } catch {
          
      }
    }
  }

  // Uint8Array بعدی به ترتیب؛ null یعنی پایان
  async read() {
    while (true) {
      if (this.reader) {
        let res;
        try {
          res = await this.reader.read();
        } catch {
          this._fireReaderDone();
          return null;
        }
        if (res.done) {
          this._fireReaderDone();
          return null;
        }
        if (res.value && res.value.length) return res.value;
        continue;
      }
      while (this.packets.has(this.nextSeq)) {
        const list = this.packets.get(this.nextSeq);
        const chunk = list.shift();
        if (!list.length) this.packets.delete(this.nextSeq);
        if (chunk && chunk.length) {
          this.nextSeq += 1;
          return chunk;
        }
      }
      for (const key of [...this.packets.keys()]) {
        if (key < this.nextSeq) {
          const list = this.packets.get(key);
          this.heapBytes -= list.reduce((s, c) => s + c.length, 0);
          this.packets.delete(key);
        }
      }
      if (this.closed) return null;
      await this.wait();
    }
  }
}

// ---------------------------------------------------------------
// بافر دانلود: خروجی GET به شکل استریم با فشار برگشتی واقعی
// ---------------------------------------------------------------
class Downstream {
  constructor() {
    this.chunks = [];
    this.bytes = 0;
    this.closed = false;
    this.failure = null;
    this._waiters = [];
    this.onCancel = null;
  }

  _wake() {
    for (const w of this._waiters.splice(0)) w();
  }

  push(u8) {
    if (this.closed) return;
    this.chunks.push(u8);
    this.bytes += u8.length;
    this._wake();
  }

  end() {
    if (this.closed) return;
    this.closed = true;
    this._wake();
  }

  fail(err) {
    if (this.closed) return;
    this.closed = true;
    this.failure = err || new Error("closed");
    this._wake();
  }

  waitForData() {
    return new Promise((resolve) => this._waiters.push(resolve));
  }

  start() {
    const self = this;
    return new ReadableStream({
      async pull(controller) {
        while (!self.chunks.length && !self.closed) {
          await self.waitForData();
        }
        if (self.chunks.length) {
          const c = self.chunks.shift();
          self.bytes = Math.max(0, self.bytes - c.length);
          controller.enqueue(c);
          return;
        }
        if (self.failure) controller.error(self.failure);
        else controller.close();
      },
      cancel() {
        if (self.onCancel) self.onCancel();
      },
    });
  }
}

// ---------------------------------------------------------------
// آداپتر ترنسپورت با همین رابطی که session.js از ws می‌خواهد
// ---------------------------------------------------------------
class TunnelTransport {
  constructor(endSession) {
    this.readyState = 1;
    this._paused = false;
    this._resumeWaiters = [];
    this._handlers = { message: [], close: [], error: [] };
    this._endSession = endSession;
    this._socket = {
      pause: () => {
        this._paused = true;
      },
      resume: () => {
        this._paused = false;
        for (const w of this._resumeWaiters.splice(0)) w();
      },
    };
  }

  get bufferedAmount() {
    return this.downstream ? this.downstream.bytes : 0;
  }

  send(u8) {
    if (this.readyState === 1 && this.downstream) this.downstream.push(u8);
  }

  close(_code, _reason) {
    if (this.readyState !== 1) return;
    this.readyState = 0;
    this._resolveResumes();
    if (this.downstream) this.downstream.end();
    this._dispatch("close", {});
    this._endSession();
  }

  addEventListener(type, cb) {
    if (!this._handlers[type]) this._handlers[type] = [];
    this._handlers[type].push(cb);
  }

  _resolveResumes() {
    for (const w of this._resumeWaiters.splice(0)) w();
  }

  waitResumed() {
    if (!this._paused || this.readyState !== 1) return Promise.resolve();
    return new Promise((resolve) => this._resumeWaiters.push(resolve));
  }

  _dispatch(type, ev) {
    for (const cb of (this._handlers[type] || []).slice()) {
      try {
        cb(ev);
      } catch {
          
      }
    }
  }

  dispatchMessage(data) {
    this._dispatch("message", { data });
  }
}

// پمپ آپلود: از صف مرتب‌شده می‌خواند و به‌صورت «پیام» تحویل session.js می‌دهد
async function pumpUpstream(transport, queue) {
  try {
    while (transport.readyState === 1 && !queue.closed) {
      if (transport._paused) {
        await transport.waitResumed();
        if (transport.readyState !== 1) break;
        continue;
      }
      const chunk = await queue.read();
      if (chunk === null || transport.readyState !== 1) break;
      transport.dispatchMessage(chunk);
    }
  } catch {
      
  }
  transport.close(1000, "upstream closed");
}

// ---------------------------------------------------------------
// مدیریت نشست‌ها (مثل xray: ۳۰ ثانیه فرصت برای رسیدن GET دانلود)
// ---------------------------------------------------------------
const sessions = new Map();

function endSession(session) {
  if (session.closed) return;
  session.closed = true;
  if (session.reapTimer) {
    clearTimeout(session.reapTimer);
    session.reapTimer = null;
  }
  session.queue.end();
  if (session.downstream) session.downstream.end();
  sessions.delete(session.id);
}

function upsertSession(sessionId) {
  let session = sessions.get(sessionId);
  if (session) {
    if (session.reapTimer) {
      clearTimeout(session.reapTimer);
      session.reapTimer = null;
    }
    return session;
  }
  session = {
    id: sessionId,
    queue: new UploadQueue(),
    downstream: null,
    transport: null,
    closed: false,
    reapTimer: null,
    created: Date.now(),
  };
  if (sessions.size >= MAX_SESSIONS) {
    for (const [key, old] of sessions) {
      if (!old.downstream) {
        endSession(old);
        if (sessions.size < MAX_SESSIONS) break;
      }
    }
  }
  sessions.set(sessionId, session);
  const reap = setTimeout(() => {
    if (sessions.get(sessionId) === session && !session.downstream) {
      endSession(session);
    }
  }, SESSION_REAP_MS);
  if (reap.unref) reap.unref();
  session.reapTimer = reap;
  return session;
}

function startVlessSession(session, clientIp, withDownstream) {
  const transport = new TunnelTransport(() => endSession(session));
  session.transport = transport;
  if (withDownstream) {
    const downstream = new Downstream();
    downstream.onCancel = () => endSession(session);
    session.downstream = downstream;
    transport.downstream = downstream;
    pumpUpstream(transport, session.queue);
    runPipe(transport, clientIp).catch(() => {});
    return downstream;
  }
  pumpUpstream(transport, session.queue);
  runPipe(transport, clientIp).catch(() => {});
  return null;
}

// ---------------------------------------------------------------
// خواندن بدنه‌ی بسته‌های packet-up با سقف حجم
// ---------------------------------------------------------------
async function readBoundedBody(body) {
  if (!body) return new Uint8Array(0);
  const reader = body.getReader();
  const chunks = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.length;
    if (total > MAX_PACKET_BYTES) {
      try {
        await reader.cancel();
      } catch {
          
      }
      return null;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let pos = 0;
  for (const c of chunks) {
    out.set(c, pos);
    pos += c.length;
  }
  return out;
}

// پاسخی که تا پایان بدنه‌ی آپلود (یا پایان نشست) باز می‌ماند — مثل xray که
// برای stream-up پاسخ را باز نگه می‌دارد
function holdOpenStream(donePromise) {
  return new ReadableStream({
    async pull(controller) {
      const winner = await Promise.race([
        donePromise.then(() => "done"),
        delay(HOLD_OPEN_MAX_MS).then(() => "timeout"),
      ]);
      if (winner === "timeout") return; // دوباره منتظر می‌ماند
      controller.close();
    },
  });
}

function parseSessionParts(rest) {
  // rest = "" یا "/<session>" یا "/<session>/<seq>"
  const segs = rest.split("/").filter(Boolean);
  if (!segs.length) return { sessionId: "" };
  const sessionId = segs[0];
  if (!/^[A-Za-z0-9_\-]{8,64}$/.test(sessionId)) return null;
  if (segs.length === 1) return { sessionId };
  if (segs.length === 2 && /^\d+$/.test(segs[1])) {
    return { sessionId, seq: segs[1] };
  }
  return null;
}

// تشخیص اینکه آیا مسیر به یک پای‌ه‌ی تونل ختم است
export async function matchTunnelPath(pathname) {
  const paths = await getDb().listTunnelPaths();
  if (paths.has(pathname)) return pathname;
  for (const base of paths) {
    if (pathname.startsWith(base + "/")) return base;
  }
  return null;
}

// درخواست تونل؟ اگر بله، خودش پاسخ می‌دهد؛ اگر خیر null برمی‌گرداند تا
// مسیرِ عادی (فایل قلابی و …) اجرا شود.
export async function handleTunnelTraffic(request, url) {
  const method = request.method;
  if (method !== "GET" && method !== "POST" && method !== "OPTIONS") return null;

  const base = await matchTunnelPath(url.pathname);
  if (!base) return null;
  const rest = url.pathname.slice(base.length);
  const parts = parseSessionParts(rest);
  if (parts === null) {
    // شکل مسیر نامعتبر است؛ مثل یک وب‌اپ عادی رفتار می‌کنیم
    if (method === "OPTIONS") {
      return new Response(null, { status: 200, headers: tunnelHeaders(request) });
    }
    return new Response(null, {
      status: 302,
      headers: { Location: "/", "Cache-Control": "no-store" },
    });
  }

  const sessionId = parts.sessionId || "";
  const seq = parts.seq || "";

  // preflight مرورگر (فقط برای dialer مرورگری)
  if (method === "OPTIONS") {
    return new Response(null, { status: 200, headers: tunnelHeaders(request) });
  }

  const clientIp = clientIpFromRequest(request);

  // GET روی خود پایه‌ی مسیر = همان فایل قلابی؛ به لایه‌ی تونل نمی‌رود
  if (method === "GET" && !sessionId) return null;

  // stream-one: بدون شناسه‌ی نشست؛ هر دو جهت روی همین درخواست
  if (!sessionId) {
    const session = {
      id: "",
      queue: new UploadQueue(),
      downstream: null,
      transport: null,
      closed: false,
      reapTimer: null,
      created: Date.now(),
    };
    if (request.body) {
      session.queue.pushReader(request.body.getReader());
    }
    const downstream = startVlessSession(session, clientIp, true);
    return new Response(downstream.start(), {
      status: 200,
      headers: streamHeaders(request),
    });
  }

  // GET با شناسه‌ی نشست و بدون شماره‌ی توالی = پای‌یکان دانلود
  if (method === "GET" && !seq) {
    const session = upsertSession(sessionId);
    if (session.downstream) {
      // GET تکراری برای همین نشست؛ فقط ACK می‌دهیم
      return new Response(null, { status: 200, headers: streamHeaders(request) });
    }
    const downstream = startVlessSession(session, clientIp, true);
    return new Response(downstream.start(), {
      status: 200,
      headers: streamHeaders(request),
    });
  }

  // آپلودها
  const session = upsertSession(sessionId);

  if (seq) {
    // packet-up: بدنه‌ی کامل خوانده و به‌ترتیب توالی می‌نشیند
    const chunk = await readBoundedBody(request.body);
    if (chunk === null) {
      return new Response(null, {
        status: 413,
        headers: tunnelHeaders(request),
      });
    }
    if (!session.queue.pushPacket(parseInt(seq, 10), chunk)) {
      return new Response(null, { status: 409, headers: tunnelHeaders(request) });
    }
    const headers = tunnelHeaders(request);
    headers.set("Cache-Control", "no-store");
    return new Response(null, { status: 200, headers });
  }

  // stream-up: بدنه‌ی استریم مستقیم به صف وصل می‌شود
  if (!request.body) {
    const headers = tunnelHeaders(request);
    headers.set("X-Accel-Buffering", "no");
    headers.set("Cache-Control", "no-store");
    return new Response(null, { status: 200, headers });
  }
  let bodyDone;
  const bodyDonePromise = new Promise((resolve) => {
    bodyDone = resolve;
  });
  if (!session.queue.pushReader(request.body.getReader())) {
    return new Response(null, { status: 409, headers: tunnelHeaders(request) });
  }
  session.queue.onReaderDone(() => bodyDone());
  if (session.transport) {
    session.transport.addEventListener("close", () => bodyDone());
  }
  const headers = tunnelHeaders(request);
  headers.set("X-Accel-Buffering", "no");
  headers.set("Cache-Control", "no-store");
  return new Response(holdOpenStream(bodyDonePromise), {
    status: 200,
    headers,
  });
}

function streamHeaders(request) {
  const headers = tunnelHeaders(request);
  headers.set("X-Accel-Buffering", "no");
  headers.set("Cache-Control", "no-store");
  headers.set("Content-Type", "text/event-stream");
  return headers;
}

// فقط برای تست داخلی
export function _sessionsCount() {
  return sessions.size;
}
