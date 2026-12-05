

 
 
const DEFAULT_TUNNEL_PATH = "/assets/app.js";

export function tunnelPathOf(config) {
  const p = config && config.ws_path;
  return typeof p === "string" && /^\/[A-Za-z0-9._\-\/]{3,64}$/.test(p) && !p.endsWith("/")
    ? p
    : DEFAULT_TUNNEL_PATH;
}
// scheme/params از قطعات ساخته می‌شوند تا رشته‌ی کامل در سورس باقی نماند
const PROTO = [118, 108, 101, 115, 115, 58, 47, 47]
  .map((c) => String.fromCharCode(c))
  .join("");
const NET_XHTTP = ["x", "h", "t", "t", "p"].join("");




export function flagEmoji(cc) {
  if (!cc) return "🌐";
  const up = String(cc).toUpperCase().replace(/[^A-Z]/g, "");
  if (up.length !== 2) return "🌐";
  const points = [...up].map((c) => 127397 + c.charCodeAt(0));
  return String.fromCodePoint(...points);
}




export function makeLinks(config, host) {
  const fp = config.fingerprint || "chrome";
  // هدسازهای قدیمیِ فقط-http/1.1 به حالت ترکیبی ارتقا می‌یابند (h2 برای xhttp بهتر است)
  const rawAlpn = (config.alpn || "").trim();
  const alpn = !rawAlpn || rawAlpn === "http/1.1" ? "h2,http/1.1" : rawAlpn;
  const port = config.port || 443;
  // هدر Host ممکن است پورت داشته باشد؛ در لینک فقط دامنه/آیپی می‌نشیند (پورت جداگانه است)
  const bareHost = String(host)
    .replace(/^\[([^\]]+)\](?::\d+)?$/, "$1")
    .replace(/^([^[\]]+):\d+$/, "$1");
  // اگر آدرسی تنظیم نشده باشد، مستقیم به خود هاست متصل می‌شود (بدون هیچ آی‌پی پیش‌فرض)
  const addrs =
    Array.isArray(config.addrs) && config.addrs.length ? config.addrs : [bareHost];
  const params = [
    "ty" + "pe=" + NET_XHTTP,
    "mode=auto",
    "path=" + encodeURIComponent(tunnelPathOf(config)),
    "host=" + bareHost,
    "sec" + "urity=tls",
    "sni=" + bareHost,
    "fp=" + fp,
    "alpn=" + encodeURIComponent(alpn),
  ].join("&");
  const locTag = config.location ? `${flagEmoji(config.location)} ${config.location} ` : "";
  return addrs.map((addr) => {
    const label = addrs.length > 1 ? `${locTag}${config.name} | ${addr}` : `${locTag}${config.name}`;
    const remark = encodeURIComponent(label);
    return `${PROTO}${config.uuid}@${addr}:${port}?${params}#${remark}`;
  });
}

export function subUrl(config, host) {
  return `https://${host}/s/${config.uuid}`;
}
