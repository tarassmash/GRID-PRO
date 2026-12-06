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
const TTL = { tickers: 3000, kline: 15000, orderbook: 5000, "open-interest": 30000 };
let last = 0; // не частіше ~6 запитів/с до Bybit
const pending = new Map();
function fetchBybit(m, q) {
  const key = m + q;
  if (pending.has(key)) return pending.get(key);
  const p = new Promise((resolve) => {
    const wait = Math.max(0, last + 160 - Date.now()); last = Date.now() + wait;
    setTimeout(() => {
      const rq = https.get({ host: "api.bybit.com", path: "/v5/market/" + m + q, headers: { "user-agent": "radar/1.0" }, timeout: 8000 }, (r) => {
        let b = ""; r.on("data", (d) => (b += d)); r.on("end", () => {
          let ok = false; try { ok = r.statusCode === 200 && JSON.parse(b).retCode === 0; } catch (e) {}
          resolve({ ok, body: b, code: r.statusCode });
        });
      });
      rq.on("timeout", () => rq.destroy(new Error("timeout")));
      rq.on("error", () => resolve({ ok: false, body: "", code: 0 }));
    }, wait);
  }).finally(() => pending.delete(key));
  pending.set(key, p);
  return p;
}
async function proxy(url, res) {
  const m = url.pathname.replace(/^\/api\//, "");
  const send = (code, body) => { res.writeHead(code, { "content-type": "application/json", "cache-control": "no-store" }); res.end(body); };
  if (!ALLOW.has(m)) return send(404, '{"retCode":404,"retMsg":"not allowed"}');
  const q = url.search || "", key = m + q, hit = cache.get(key), ttl = TTL[m] || 5000;
  if (hit && Date.now() - hit.t < ttl) return send(200, hit.b);
  const r = await fetchBybit(m, q);
  if (r.ok) { cache.set(key, { t: Date.now(), b: r.body }); if (cache.size > 800) cache.clear(); return send(200, r.body); }
  if (hit && Date.now() - hit.t < 120000) return send(200, hit.b); // віддаємо трохи застарілі дані, якщо Bybit обмежив
  let msg = "bybit " + r.code; try { msg = JSON.parse(r.body).retMsg || msg; } catch (e) {}
  send(502, JSON.stringify({ retCode: 502, retMsg: msg }));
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
