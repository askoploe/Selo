



 







 
import http from "node:http";
import app from "./router.js";
import { toWebRequest, writeResponse } from "./compat.js";
import { getDb } from "./db.js";
import { ADMIN_ENTRY } from "./pages.js";
import { matchTunnelPath } from "./xhttp.js";



// تشخیص سریع مسیر تونل؛ فقط این مسیرها بدنه‌ی استریم می‌گیرند
async function isTunnelRequest(reqUrl) {
  try {
    const idx = reqUrl.indexOf("?");
    const path = idx === -1 ? reqUrl : reqUrl.slice(0, idx);
    if (path.length < 3 || !path.startsWith("/")) return false;
    return (await matchTunnelPath(path)) !== null;
  } catch {
    return false;
  }
}

const server = http.createServer(async (req, res) => {
  try {
    const streamBody = await isTunnelRequest(req.url);
    const webRequest = await toWebRequest(req, { streamBody });
    const ctx = { waitUntil: (p) => { Promise.resolve(p).catch(() => {}); } };
    const response = await app.fetch(webRequest, process.env, ctx);
    await writeResponse(res, response);
  } catch (err) {
    console.error("request error:", err && err.message ? err.message : err);
    try {
      res.statusCode = 500;
      res.setHeader("Content-Type", "application/json; charset=utf-8");
      res.end(JSON.stringify({ detail: "internal error" }));
    } catch {
      res.destroy();
    }
  }
});




server.on("error", (e) => {
  console.error("server error:", e && e.message ? e.message : e);
  process.exit(1);
});
server.keepAliveTimeout = 65_000;



process.on("uncaughtException", (e) => console.error("uncaughtException:", e));
process.on("unhandledRejection", (e) => console.error("unhandledRejection:", e));


process.on("SIGTERM", () => {
  getDb().flushSync();
  setTimeout(() => process.exit(0), 3000).unref();
});
process.on("SIGINT", () => {
  getDb().flushSync();
  process.exit(0);
});
process.on("exit", () => {
  getDb().flushSync();
});




const port = Number(process.env.PORT) || 3000;
server.headersTimeout = 66_000;
server.requestTimeout = 0; // پاسخ‌های تونل می‌توانند طولانی باشند
setInterval(() => {
  getDb().rotateExpiredPaths().catch(() => {});
}, 60000).unref();
server.listen(port, "0.0.0.0", () => {
  console.log(`service listening on 0.0.0.0:${port}`);
  console.log(`admin entry: ${ADMIN_ENTRY}`);
});

export default server;
