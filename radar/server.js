// Радар: статичний PWA + проксі до публічного API Bybit (без ключів, лише ринкові дані)
const http = require("http"), https = require("https"), fs = require("fs"), path = require("path");
const PORT = process.env.PORT || 8080;
const ALLOW = new Set(["tickers", "kline", "orderbook", "open-interest", "funding/history", "recent-trade"]);
const FILES = {
  "/": ["index.html", "text/html; charset=utf-8"],
  "/index.html": ["index.html", "text/html; charset=utf-8"],
  "/manifest.json": ["manifest.json", "application/manifest+json"],
  "/sw.js": ["sw.js", "application/javascript"],
  "/icon-180.png": ["icon-180.png", "image/png"],
  "/icon-512.png": ["icon-512.png", "image/png"],
};
const cache = new Map();
function proxy(url, res) {
  const m = url.pathname.replace(/^\/api\//, "");
  if (!ALLOW.has(m)) { res.writeHead(404); return res.end('{"retCode":404,"retMsg":"not allowed"}'); }
  const q = url.search || "";
  const key = m + q, hit = cache.get(key), ttl = m === "tickers" ? 1500 : 3000;
  const send = (code, body) => { res.writeHead(code, { "content-type": "application/json", "cache-control": "no-store" }); res.end(body); };
  if (hit && Date.now() - hit.t < ttl) return send(200, hit.b);
  const rq = https.get({ host: "api.bybit.com", path: "/v5/market/" + m + q, headers: { "user-agent": "radar/1.0" }, timeout: 8000 }, (r) => {
    let b = ""; r.on("data", (d) => (b += d)); r.on("end", () => {
      if (r.statusCode === 200) { cache.set(key, { t: Date.now(), b }); if (cache.size > 500) cache.clear(); }
      send(r.statusCode === 200 ? 200 : 502, r.statusCode === 200 ? b : '{"retCode":502,"retMsg":"bybit ' + r.statusCode + '"}');
    });
  });
  rq.on("timeout", () => rq.destroy(new Error("timeout")));
  rq.on("error", () => send(502, '{"retCode":502,"retMsg":"proxy error"}'));
}
http.createServer((req, res) => {
  const url = new URL(req.url, "http://x");
  if (url.pathname.startsWith("/api/")) return proxy(url, res);
  const f = FILES[url.pathname];
  if (!f) { res.writeHead(404); return res.end("not found"); }
  fs.readFile(path.join(__dirname, f[0]), (e, d) => {
    if (e) { res.writeHead(500); return res.end("err"); }
    res.writeHead(200, { "content-type": f[1], "cache-control": "no-cache" }); res.end(d);
  });
}).listen(PORT, () => console.log("Радар слухає порт " + PORT));
