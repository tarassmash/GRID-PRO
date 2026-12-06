#!/usr/bin/env python3
"""Бот Bybit с одной кнопкой: шорт-сетки с якорем (buy stop = замок) и триггеры на пробой вверх, 24/7.

До 50 USDT маржи. Все ордера лежат на бирже (префикс orderLinkId "ss1"), список своих монет — в
/data/short_state.json, поэтому после перезапуска сервера бот продолжает с того же места."""
import base64, hashlib, hmac, json, os, signal, sys, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ON_SERVER = bool(os.environ.get("PORT") or os.environ.get("RAILWAY_ENVIRONMENT"))
PORT = int(os.environ.get("PORT") or 8765)
DATA_DIR = os.environ.get("DATA_DIR") or (os.path.isdir("/data") and "/data") or os.path.dirname(os.path.abspath(__file__))
STATE_PATH = os.path.join(DATA_DIR, "short_state.json")
APP_PASSWORD = os.environ.get("APP_PASSWORD", "")
KEY, SECRET = os.environ.get("BYBIT_API_KEY", ""), os.environ.get("BYBIT_API_SECRET", "")
NETWORK = os.environ.get("BYBIT_ENV") or "mainnet"
STOP_ALL = os.environ.get("STOP_ALL") == "1"
HOSTS = {"testnet": "https://api-testnet.bybit.com", "demo": "https://api-demo.bybit.com",
         "mainnet": "https://api.bybit.com"}

class BybitError(Exception):
    pass


# Общий на весь процесс ограничитель запросов к Bybit: все сетки и авто-режим ходят с одного ключа,
# и пачкой запросов разом ловили «Too many visits» (код 10006). Подписанные запросы — не чаще
# раза в RATE_SIGNED сек, публичные — раз в RATE_PUBLIC сек; на 10006 ждём и повторяем.
RATE_SIGNED = 0.15
RATE_PUBLIC = 0.05
RATE_RETRIES = 4
_RATE_LOCK = threading.Lock()
_RATE_NEXT = {"signed": 0.0, "public": 0.0}


def _rate_wait(signed):
    k, gap = ("signed", RATE_SIGNED) if signed else ("public", RATE_PUBLIC)
    with _RATE_LOCK:
        now = time.time()
        at = max(now, _RATE_NEXT[k])
        _RATE_NEXT[k] = at + gap
    if at > now:
        time.sleep(at - now)


def _rate_backoff(signed, sec):
    """Bybit сказал «слишком часто» — притормаживаем всех на sec секунд."""
    with _RATE_LOCK:
        k = "signed" if signed else "public"
        _RATE_NEXT[k] = max(_RATE_NEXT[k], time.time() + sec)


class Bybit:
    def __init__(self, key, secret, network, cat="spot"):
        self.cat = cat
        self.key, self.secret = key.strip(), secret.strip().encode()
        self.base = HOSTS[network]
        self.offset = 0
        self.recv = "10000"

    def _req(self, method, path, params=None, signed=False):
        for attempt in range(RATE_RETRIES + 1):
            try:
                return self._req1(method, path, params, signed)
            except BybitError as e:
                msg = str(e)
                limited = "10006" in msg or "HTTP 429" in msg or "HTTP 403" in msg or "Too many visits" in msg
                if not limited or attempt == RATE_RETRIES:
                    raise
                _rate_backoff(signed, 1.0 * (attempt + 1))

    def _req1(self, method, path, params=None, signed=False):
        _rate_wait(signed)
        params = params or {}
        url, data = self.base + path, None
        headers = {"Content-Type": "application/json"}
        if method == "GET":
            payload = urllib.parse.urlencode(params)
            if payload:
                url += "?" + payload
        else:
            payload = json.dumps(params, separators=(",", ":"))
            data = payload.encode()
        if signed:
            ts = str(int(time.time() * 1000 + self.offset))
            sign = hmac.new(self.secret, (ts + self.key + self.recv + payload).encode(),
                            hashlib.sha256).hexdigest()
            headers.update({"X-BAPI-API-KEY": self.key, "X-BAPI-TIMESTAMP": ts,
                            "X-BAPI-SIGN": sign, "X-BAPI-RECV-WINDOW": self.recv})
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                res = json.loads(r.read())
        except urllib.error.HTTPError as e:
            raise BybitError(f"HTTP {e.code}: {e.read()[:200].decode(errors='ignore')}")
        except urllib.error.URLError as e:
            raise BybitError(f"Нет связи с Bybit: {e.reason}")
        if res.get("retCode") != 0:
            raise BybitError(f"{res.get('retMsg')} (код {res.get('retCode')})")
        return res["result"]

    def sync_time(self):
        r = self._req("GET", "/v5/market/time")
        self.offset = int(r["timeNano"]) / 1e6 - time.time() * 1000

    def price(self, sym):
        return self.bbo(sym)[0]

    def bbo(self, sym):
        """Последняя цена, лучшая покупка и лучшая продажа в стакане."""
        t = self._req("GET", "/v5/market/tickers", {"category": self.cat, "symbol": sym})["list"][0]
        last = Decimal(t["lastPrice"])
        bid = Decimal(t.get("bid1Price") or "0") or last
        ask = Decimal(t.get("ask1Price") or "0") or last
        return last, bid, ask

    def instrument(self, sym):
        r = self._req("GET", "/v5/market/instruments-info", {"category": self.cat, "symbol": sym})
        if not r["list"]:
            raise BybitError(f"Пара {sym} не найдена ({'спот' if self.cat == 'spot' else 'фьючерсы USDT'})")
        return r["list"][0]

    def balances(self):
        r = self._req("GET", "/v5/account/wallet-balance", {"accountType": "UNIFIED"}, True)
        out = {}
        for acc in r.get("list", []):
            for c in acc.get("coin", []):
                bal = Decimal(c.get("walletBalance") or "0")
                locked = Decimal(c.get("locked") or "0")
                out[c["coin"]] = {"total": bal, "free": bal - locked}
            out["_margin"] = Decimal(acc.get("totalAvailableBalance") or "0")
            out["_equity"] = Decimal(acc.get("totalEquity") or acc.get("totalWalletBalance") or "0")
        return out

    def place(self, sym, side, qty, price=None, market_quote=None, market=False, reduce_only=False,
              post_only=True):
        body = {"category": self.cat, "symbol": sym, "side": side,
                "orderLinkId": "grid" + uuid.uuid4().hex[:24]}
        if self.cat == "linear":
            body["positionIdx"] = 0
        if reduce_only:
            body["reduceOnly"] = True
        if market_quote is not None:
            body.update({"orderType": "Market", "qty": str(market_quote), "marketUnit": "quoteCoin"})
        elif market:
            body.update({"orderType": "Market", "qty": str(qty)})
            if self.cat == "spot":
                body["marketUnit"] = "baseCoin"
        else:
            body.update({"orderType": "Limit", "qty": str(qty), "price": str(price),
                         "timeInForce": "PostOnly" if post_only else "GTC"})
        return self._req("POST", "/v5/order/create", body, True)["orderId"]

    def open_ids(self, sym):
        ids, cursor = set(), ""
        while True:
            p = {"category": self.cat, "symbol": sym, "limit": 50}
            if cursor:
                p["cursor"] = cursor
            r = self._req("GET", "/v5/order/realtime", p, True)
            ids.update(o["orderId"] for o in r.get("list", []))
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("list"):
                return ids

    def order(self, sym, oid):
        r = self._req("GET", "/v5/order/history", {"category": self.cat, "symbol": sym, "orderId": oid}, True)
        return r["list"][0] if r.get("list") else None

    def set_leverage(self, sym, lev):
        try:
            self._req("POST", "/v5/position/switch-mode", {"category": "linear", "symbol": sym, "mode": 0}, True)
        except BybitError:
            pass  # уже односторонний режим или есть позиция
        try:
            self._req("POST", "/v5/position/set-leverage", {"category": "linear", "symbol": sym,
                      "buyLeverage": str(lev), "sellLeverage": str(lev)}, True)
        except BybitError as e:
            if "110043" not in str(e):  # плечо уже такое
                raise

    def position(self, sym):
        r = self._req("GET", "/v5/position/list", {"category": "linear", "symbol": sym}, True)
        for p in r.get("list", []):
            if Decimal(p.get("size") or "0") > 0:
                return p
        return None

    def taken(self, sym=None):
        """Монеты USDT-фьючерсов, где на счёте уже есть позиция или открытые ордера (любого бота).
        {символ: "позиция" / "ордера"}."""
        out, base = {}, {"category": "linear"}
        base.update({"symbol": sym} if sym else {"settleCoin": "USDT"})
        cursor = ""
        while True:
            r = self._req("GET", "/v5/position/list", dict(base, limit=200, **({"cursor": cursor} if cursor else {})), True)
            for p in r.get("list", []):
                if Decimal(p.get("size") or "0") > 0:
                    out[p["symbol"]] = "позиция"
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("list"):
                break
        cursor = ""
        while True:
            r = self._req("GET", "/v5/order/realtime", dict(base, limit=50, **({"cursor": cursor} if cursor else {})), True)
            for o in r.get("list", []):
                out.setdefault(o["symbol"], "ордера")
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("list"):
                break
        return out

    def cancel(self, sym, oid):
        self._req("POST", "/v5/order/cancel", {"category": self.cat, "symbol": sym, "orderId": oid}, True)

# ---------- настройки стратегии ----------
USE = Decimal("0.90")          # доля депозита в работе…
CAP = Decimal("50")            # …но не больше 50 USDT маржи на весь бот
MAX_SLOTS = 3                  # шорт-сеток одновременно (половина бюджета, из неё половина — запас под якорь)
LEVELS = 4                     # Sell-лимиток в сетке
FIRST = Decimal("0.0005")      # первая Sell: на 0.05% выше цены
STEP = Decimal("0.003")        # шаг между Sell: 0.3%; якорь (buy stop) — ещё на шаг выше верхней Sell
TP = Decimal("0.004")          # тейк всего шорта: 0.4% ниже средней
FOLLOW = Decimal("0.006")      # цена ушла вниз от нижней Sell, а позиции нет — переставить сетку
IDLE_SEC = 15 * 60
COOLDOWN = 15 * 60
TRIG_COINS = 100               # на скольких монетах стоят триггеры на пробой вверх (вторая половина бюджета)
TRIG_MAX = 3                   # позиций по пробою одновременно
TRIG_LEV = Decimal("20")       # плечо пробойных лонгов не выше 20x
TRIG_ABOVE = Decimal("0.002")  # триггер на 0.2% выше максимума за час
TRIG_TRAIL = Decimal("0.01")   # стоп и трейлинг: 1%
TRIG_REFRESH = 30 * 60         # обновлять уровень триггера
TRIG_BATCH = 12                # сколько монет обрабатывать за одну проверку, чтобы не задерживать якоря и тейки
MIN_TURNOVER = 3e6             # оборот за сутки, USDT
PUMP_SKIP = 1.5                # в шорт не брать монету, выросшую за 30 минут больше чем на столько %
CRYPTO_TYPES = {"", "innovation", "adventure"}   # без акций, металлов, нефти, форекса
STABLES = {"USDC", "FDUSD", "TUSD", "DAI", "USDE", "USDD", "PYUSD", "BUSD", "EUR", "USDR", "USD1", "RLUSD", "XAUT", "PAXG"}
PREFIX = "ss1"                 # ss1g — Sell сетки, ss1t — тейк, ss1a — якорь, ss1b — триггер пробоя
LONG, SHORT = 1, 2             # positionIdx в хедж-режиме
DAY_LOSS = Decimal("0.25")     # счёт потерял за день 25% — снять всё, закрыть всё, до конца суток (UTC) не торговать
POLL = 4


def q(x, step, up=False):
    return (Decimal(x) / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step


def kind(o):
    return str(o.get("orderLinkId") or "")[:4]


def load_state():
    st = {"enabled": False, "slots": {}, "trig": {}, "hedged": [], "cool": {}, "start_equity": None}
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            st.update(json.load(f))
    except FileNotFoundError:
        pass
    return st


class ShortBot:
    def __init__(self, api, pub=None):
        self.api, self.pub = api, pub or Bybit("", "", "mainnet", "linear")
        self.lock = threading.RLock()
        self.st = load_state()
        self.log, self.view, self.error = [], {"equity": None, "positions": [], "armed": 0}, ""
        self.wake = threading.Event()
        self._inst, self._inst_t, self._scan, self._scan_t, self._top, self._top_t = {}, 0, [], 0, [], 0

    def say(self, text):
        print(time.strftime("%H:%M:%S"), text, flush=True)
        self.log.insert(0, {"t": int(time.time()), "text": text})
        del self.log[40:]

    def save(self):
        with self.lock:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(STATE_PATH + ".tmp", "w", encoding="utf-8") as f:
                json.dump(self.st, f)
            os.replace(STATE_PATH + ".tmp", STATE_PATH)

    def forget(self, book, sym, cool=0):
        with self.lock:
            self.st[book].pop(sym, None)
            if cool:
                self.st["cool"][sym] = time.time() + cool
            self.save()

    def set_enabled(self, on):
        with self.lock:
            if on == self.st["enabled"]:
                return
            self.st["enabled"] = on
            if on:
                self.st["start_equity"], self.st["cool"] = None, {}
            self.save()
        self.say("▶ запущено" if on else "■ СТОП: знімаю ордери і тригери, закриваю свої позиції по ринку")
        self.wake.set()

    def reset_limit(self):
        """Кнопка на странице: снять дневной блок и сразу торговать. Новый лимит -25% — от текущего баланса."""
        with self.lock:
            if not self.st.get("locked") or STOP_ALL:
                return
            self.st.update(locked=False, day=None)     # day=None — следующая проверка возьмёт новую точку отсчёта
            self.save()
        self.say("🔓 денний ліміт скинуто вручну, новий відлік −25% від поточного балансу")
        self.set_enabled(True)

    # ---------- биржа ----------
    def pages(self, path, params):
        out, cursor = [], ""
        while True:
            p = dict(params, **({"cursor": cursor} if cursor else {}))
            r = self.api._req("GET", path, p, True)
            out += r.get("list", [])
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("list"):
                return out

    def orders(self):
        out = {}
        for o in self.pages("/v5/order/realtime", {"category": "linear", "settleCoin": "USDT", "limit": 50}):
            out.setdefault(o["symbol"], []).append(o)
        return out

    def positions(self):
        """{символ: {positionIdx: позиция}} — в хедж-режиме у монеты может быть и лонг, и шорт."""
        out = {}
        for p in self.pages("/v5/position/list", {"category": "linear", "settleCoin": "USDT", "limit": 200}):
            if Decimal(p.get("size") or "0") > 0:
                out.setdefault(p["symbol"], {})[int(p.get("positionIdx") or 0)] = p
        return out

    def mine(self, sym):
        r = self.api._req("GET", "/v5/order/realtime", {"category": "linear", "symbol": sym, "limit": 50}, True)
        return [o for o in r.get("list", []) if str(o.get("orderLinkId") or "").startswith(PREFIX)]

    def cancel(self, sym, orders):
        for o in orders:
            try:
                self.api.cancel(sym, o["orderId"])
            except BybitError as e:
                if "110001" not in str(e):      # уже исполнен или отменён
                    raise

    def order(self, tag, sym, side, qty, idx, price=None, reduce_only=False, tif="PostOnly", **extra):
        body = {"category": "linear", "symbol": sym, "side": side, "positionIdx": idx, "qty": str(qty),
                "orderLinkId": PREFIX + tag + uuid.uuid4().hex[:24], "reduceOnly": reduce_only,
                "orderType": "Market" if price is None else "Limit"}
        if price is not None:
            body.update(price=str(price), timeInForce=tif)
        body.update(extra)
        return self.api._req("POST", "/v5/order/create", body, True)

    def post(self, path, body, same=()):
        try:
            self.api._req("POST", path, body, True)
        except BybitError as e:
            if not any(code in str(e) for code in same):     # «уже так и есть»
                raise

    def hedge(self, sym, lev):
        """Хедж-режим (лонг и шорт отдельно, нужен для якоря) и плечо."""
        if sym not in self.st["hedged"]:
            self.post("/v5/position/switch-mode", {"category": "linear", "symbol": sym, "mode": 3}, ("110025",))
            with self.lock:
                self.st["hedged"].append(sym)
                self.save()
        self.post("/v5/position/set-leverage", {"category": "linear", "symbol": sym, "buyLeverage": f"{lev:f}",
                                                "sellLeverage": f"{lev:f}"}, ("110043",))

    def unhedge(self, orders, positions):
        """После остановки вернуть монетам обычный односторонний режим, чтобы не мешать другим ботам."""
        for sym in [s for s in self.st["hedged"] if s not in orders and s not in positions][:TRIG_BATCH]:
            try:
                self.post("/v5/position/switch-mode", {"category": "linear", "symbol": sym, "mode": 0}, ("110025",))
            except BybitError as e:
                self.say(f"{sym}: не вдалося повернути звичайний режим: {e}")
            with self.lock:
                self.st["hedged"].remove(sym)
                self.save()

    def instruments(self):
        if time.time() - self._inst_t > 3600:
            out, cursor = {}, ""
            while True:
                p = {"category": "linear", "limit": 1000}
                if cursor:
                    p["cursor"] = cursor
                r = self.pub._req("GET", "/v5/market/instruments-info", p)
                for i in r.get("list", []):
                    if (i.get("quoteCoin") == "USDT" and i.get("contractType") == "LinearPerpetual"
                            and i.get("status") == "Trading" and str(i.get("symbolType") or "") in CRYPTO_TYPES
                            and i.get("baseCoin") not in STABLES):
                        out[i["symbol"]] = i
                cursor = r.get("nextPageCursor") or ""
                if not cursor or not r.get("list"):
                    break
            self._inst, self._inst_t = out, time.time()
        return self._inst

    def tick_of(self, sym):
        i = self.instruments().get(sym) or self.api.instrument(sym)
        return Decimal(i["priceFilter"]["tickSize"])

    def top(self):
        """Ликвидные криптомонеты по убыванию оборота."""
        if time.time() - self._top_t > 300:
            inst = self.instruments()
            tick = self.pub._req("GET", "/v5/market/tickers", {"category": "linear"}).get("list", [])
            rows = sorted(((float(t.get("turnover24h") or 0), t["symbol"]) for t in tick if t["symbol"] in inst), reverse=True)
            self._top, self._top_t = [s for turn, s in rows if turn >= MIN_TURNOVER], time.time()
        return self._top

    def klines(self, sym, n):
        return self.pub._req("GET", "/v5/market/kline",
                             {"category": "linear", "symbol": sym, "interval": "1", "limit": n}).get("list", [])

    def candidates(self):
        """Для шорта: самые подвижные за 30 минут, кроме тех, что сейчас пампят."""
        if time.time() - self._scan_t < 60:
            return self._scan

        def one(sym):
            try:
                k = self.klines(sym, 30)
            except BybitError:
                return None
            if len(k) < 25:
                return None
            first, last = float(k[-1][1]), float(k[0][4])
            lo, hi = min(float(x[3]) for x in k), max(float(x[2]) for x in k)
            if first <= 0 or lo <= 0 or (last / first - 1) * 100 > PUMP_SKIP:
                return None
            return (hi / lo - 1, sym)

        with ThreadPoolExecutor(max_workers=8) as ex:
            rows = sorted((r for r in ex.map(one, self.top()[:60]) if r), reverse=True)
        self._scan, self._scan_t = [s for _, s in rows], time.time()
        return self._scan

    # ---------- шорт-сетка с якорем ----------
    def plan(self, sym, margin):
        """Цены и количество для Sell-сетки или None. margin — на саму сетку; столько же остаётся под якорь."""
        i = self.instruments()[sym]
        lot, tick = i["lotSizeFilter"], Decimal(i["priceFilter"]["tickSize"])
        step = Decimal(lot["qtyStep"])
        lev = Decimal(i["leverageFilter"]["maxLeverage"])
        _, _, ask = self.api.bbo(sym)
        notional = margin / (1 / lev + Decimal("0.0012"))
        rows = []
        for n in range(LEVELS):
            price = q(ask * (1 + FIRST + STEP * n), tick, up=True)
            qty = q(notional / LEVELS / price, step)
            if qty < Decimal(lot.get("minOrderQty") or "0") or qty * price < Decimal(lot.get("minNotionalValue") or "5"):
                return None
            rows.append((price, qty))
        return lev, rows

    def anchor(self, sym, qty, price):
        self.order("a", sym, "Buy", qty, LONG, triggerPrice=str(price), triggerDirection=1, triggerBy="LastPrice")

    def place_grid(self, sym, slot):
        plan = self.plan(sym, Decimal(slot["margin"]) / 2)
        if not plan:
            raise BybitError("лот менше мінімуму біржі")
        lev, rows = plan
        self.hedge(sym, lev)
        top = q(rows[-1][0] * (1 + STEP), self.tick_of(sym), up=True)
        self.anchor(sym, sum(qty for _, qty in rows), top)       # якорь раньше сетки: без защиты не продаём
        for price, qty in rows:
            self.order("g", sym, "Sell", qty, SHORT, price)
        slot.update(t=time.time(), low=str(rows[0][0]), anchor=str(top))
        self.say(f"{sym}: Sell-сітка {len(rows)} ордерів + якір {top}, плече {lev:f}x")

    def drop(self, sym, why, cool=COOLDOWN):
        """Убрать монету. Если пока снимали ордера открылась позиция — монета остаётся под присмотром."""
        self.cancel(sym, self.mine(sym))
        if self.positions().get(sym):
            return
        self.forget("slots", sym, cool)
        self.say(f"{sym}: {why}")

    def trail(self, sym, pos):
        tick = self.tick_of(sym)
        dist = max(q(Decimal(pos["avgPrice"]) * TRIG_TRAIL, tick), tick)
        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": LONG,
                                                "tpslMode": "Full", "trailingStop": str(dist)}, ("34040",))
        self.say(f"{sym}: лонг {pos['size']}, трейлінг {dist}")

    def manage(self, sym, slot, orders, pos):
        mine = [o for o in orders if str(o.get("orderLinkId") or "").startswith(PREFIX)]
        sells = [o for o in mine if kind(o) == "ss1g"]
        takes = [o for o in mine if kind(o) == "ss1t"]
        anchors = [o for o in mine if kind(o) == "ss1a"]
        short, long_ = pos.get(SHORT), pos.get(LONG)
        if short and long_:                          # замок: тейк снят, убыток дальше не растёт
            self.cancel(sym, sells + takes)
            need = Decimal(short["size"]) - Decimal(long_["size"])
            if need > 0 and not anchors:
                self.order("a", sym, "Buy", need, LONG)
            if not slot.get("lock"):
                slot.update(had=True, lock=True)
                self.save()
                self.say(f"🔒 {sym}: памп — якір спрацював, шорт {short['size']} і лонг {long_['size']} у замку")
            return
        if long_:                                    # шорта нет, остался один якорный лонг — не бросаем без стопа
            self.cancel(sym, mine)
            self.trail(sym, long_)
            with self.lock:
                self.st["trig"][sym] = {"had": True, "t": time.time()}
                self.forget("slots", sym)
            return
        if short:
            if not slot.get("had"):
                slot["had"] = True
                self.save()
            size = Decimal(short["size"])
            whole = size + sum((Decimal(o.get("leavesQty") or o["qty"]) for o in sells), Decimal(0))
            if len(anchors) != 1 or Decimal(anchors[0]["qty"]) != whole:
                self.cancel(sym, anchors)
                if self.api.price(sym) >= Decimal(slot["anchor"]):   # цена уже выше якоря — запираем сразу
                    self.cancel(sym, sells)
                    self.order("a", sym, "Buy", size, LONG)
                    return
                self.anchor(sym, whole, slot["anchor"])
            target = q(Decimal(short["avgPrice"]) * (1 - TP), self.tick_of(sym))
            if len(takes) == 1 and Decimal(takes[0]["price"]) == target and Decimal(takes[0]["qty"]) == size:
                return
            self.cancel(sym, takes)
            self.order("t", sym, "Buy", size, SHORT, target, reduce_only=True, tif="GTC")
            return self.say(f"{sym}: шорт {size}, тейк {target}, якір {slot['anchor']}")
        if slot.get("had"):
            return self.drop(sym, "позиція закрита (тейк, ліквідація або вручну)", cool=0)
        if not sells:
            self.cancel(sym, anchors)
            try:
                return self.place_grid(sym, slot)
            except (BybitError, KeyError) as e:
                return self.drop(sym, f"сітку не виставлено: {e}")
        if time.time() - slot.get("t", 0) > IDLE_SEC:
            return self.drop(sym, "немає угод 15 хв — беру іншу монету")
        if self.api.price(sym) < Decimal(slot["low"]) * (1 - FOLLOW):
            self.cancel(sym, sells + anchors)       # на следующей проверке сетка встанет у новой цены

    def fill_slots(self, orders, positions, budget, available):
        each = budget / 2 / MAX_SLOTS
        want = MAX_SLOTS if each >= Decimal("1.2") else 1
        free = want - len(self.st["slots"])
        if free <= 0:
            return
        now = time.time()
        for sym in self.candidates():
            if free <= 0 or not self.st["enabled"]:
                return
            margin = q(min(budget / 2 / want, available * Decimal("0.98")), Decimal("0.01"))
            if margin <= 0:
                return
            if sym in self.st["slots"] or sym in self.st["trig"] or sym in positions or sym in orders \
                    or self.st["cool"].get(sym, 0) > now:
                continue                    # занято нами, другим ботом или вручную
            try:
                if not self.plan(sym, margin / 2):
                    continue
                with self.lock:             # сначала запоминаем монету, потом ставим ордера
                    slot = self.st["slots"][sym] = {"margin": str(margin), "t": now, "low": "0"}
                    self.save()
                self.place_grid(sym, slot)
                self.save()
            except BybitError as e:
                self.say(f"{sym}: {e}")
                self.drop(sym, "сітку не виставлено")
                if sym not in self.st["slots"]:
                    continue
            available -= margin
            free -= 1

    # ---------- триггеры на пробой вверх ----------
    def arm(self, sym, margin):
        """Условный Buy выше часового максимума, сразу со стопом. Денег не занимает, пока не сработал."""
        i = self.instruments()[sym]
        lot, tick = i["lotSizeFilter"], Decimal(i["priceFilter"]["tickSize"])
        lev = min(Decimal(i["leverageFilter"]["maxLeverage"]), TRIG_LEV)
        k = self.klines(sym, 60)
        if not k:
            return False
        price = q(max(Decimal(x[2]) for x in k) * (1 + TRIG_ABOVE), tick, up=True)
        qty = q(margin * lev / price, Decimal(lot["qtyStep"]))
        if qty < Decimal(lot.get("minOrderQty") or "0") or qty * price < Decimal(lot.get("minNotionalValue") or "5"):
            return False
        self.hedge(sym, lev)
        self.order("b", sym, "Buy", qty, LONG, triggerPrice=str(price), triggerDirection=1, triggerBy="LastPrice",
                   stopLoss=str(q(price * (1 - TRIG_TRAIL), tick)))
        return True

    def triggers(self, orders, positions, budget):
        now = time.time()
        held = 0
        for sym, t in list(self.st["trig"].items()):
            armed = [o for o in orders.get(sym, []) if kind(o) == "ss1b"]
            long_ = positions.get(sym, {}).get(LONG)
            try:
                if long_:
                    held += 1
                    if not t.get("had") or Decimal(long_.get("trailingStop") or "0") == 0:
                        t["had"] = True
                        self.save()
                        self.trail(sym, long_)
                elif t.get("had"):
                    self.forget("trig", sym, 3600)
                    self.say(f"{sym}: пробійна позиція закрита")
                elif not armed:
                    self.forget("trig", sym, 600)          # сработал и закрылся между проверками или отклонён
            except BybitError as e:
                self.say(f"{sym}: {e}")
        waiting = [(s, t) for s, t in self.st["trig"].items() if not t.get("had")]
        if held >= TRIG_MAX:                               # лимит набран — остальные триггеры снять
            for sym, _ in waiting:
                self.cancel(sym, [o for o in orders.get(sym, []) if kind(o) == "ss1b"])
                self.forget("trig", sym)
            return
        done = 0
        for sym, t in waiting:                             # раз в полчаса уровень пересчитывается
            if done >= TRIG_BATCH:
                return
            if now - t["t"] > TRIG_REFRESH:
                self.cancel(sym, [o for o in orders.get(sym, []) if kind(o) == "ss1b"])
                self.forget("trig", sym)
                done += 1
        margin = budget / 2 / TRIG_MAX
        for sym in self.top():
            if done >= TRIG_BATCH or len(self.st["trig"]) >= TRIG_COINS or not self.st["enabled"]:
                return
            if sym in self.st["trig"] or sym in self.st["slots"] or sym in positions or sym in orders \
                    or self.st["cool"].get(sym, 0) > now:
                continue
            done += 1
            with self.lock:
                self.st["trig"][sym] = {"t": now}
                self.save()
            try:
                if not self.arm(sym, margin):
                    self.forget("trig", sym, 3600)
            except (BybitError, KeyError) as e:
                self.forget("trig", sym, 3600)
                self.say(f"{sym}: тригер не поставлено: {e}")

    # ---------- остановка ----------
    def close_all(self, orders):
        """Кнопка СТОП: только свои монеты. Сначала снять все свои ордера и триггеры, потом закрыть позиции."""
        books = [(book, sym) for book in ("slots", "trig") for sym in list(self.st[book])]
        if not books:
            return
        failed = set()
        for _, sym in books:
            try:
                self.cancel(sym, [o for o in orders.get(sym, []) if str(o.get("orderLinkId") or "").startswith(PREFIX)])
            except BybitError as e:
                failed.add(sym)
                self.say(f"{sym}: {e}")
        positions = self.positions()
        for book, sym in books:
            pos = {i: p for i, p in positions.get(sym, {}).items() if i in (LONG, SHORT)}
            try:
                for idx, p in pos.items():
                    self.order("c", sym, "Buy" if idx == SHORT else "Sell", p["size"], idx, reduce_only=True)
                    self.say(f"{sym}: {'шорт' if idx == SHORT else 'лонг'} {p['size']} закрито по ринку")
                if not pos and sym not in failed:       # позиция есть — убедимся на следующей проверке, что закрылась
                    self.forget(book, sym)
            except BybitError as e:
                self.say(f"{sym}: {e}")

    # ---------- дневной лимит на весь счёт ----------
    def day_guard(self, bal):
        """True — лимит сработал: на счёте снимается и закрывается всё, включая чужое (другие боты, ручные)."""
        if "_equity" not in bal:
            return bool(self.st.get("locked"))     # биржа не отдала баланс — решение не меняем
        equity, today = bal["_equity"], time.strftime("%Y-%m-%d", time.gmtime())
        with self.lock:
            if self.st.get("day") != today:
                self.st.update(day=today, day_equity=str(equity), locked=False)
                self.save()
            base = Decimal(self.st["day_equity"])
            if not self.st.get("locked") and base > 0 and equity <= base * (1 - DAY_LOSS):
                self.st.update(locked=True, enabled=False)
                self.save()
                self.say(f"🛑 ДЕННИЙ ЛІМІТ: рахунок {equity:.2f} з {base:.2f} USDT. Знімаю всі заявки і закриваю все")
        if self.st.get("locked"):
            self.flatten()
            return True
        return False

    def flatten(self):
        """Повторяется каждую проверку до конца суток: что другие боты поставят заново, тоже снимается."""
        failed = []
        try:                                # кто продолжает ставить: монета и метка ордера бота
            for sym, rows in self.orders().items():
                tags = sorted({str(o.get("orderLinkId") or "без мітки (вручну?)")[:6] for o in rows})
                self.say(f"{sym}: знімаю заявок {len(rows)}, мітка: {', '.join(tags)}")
        except BybitError as e:
            failed.append(str(e))
        for body in ({"category": "linear", "settleCoin": "USDT"}, {"category": "linear", "settleCoin": "USDC"},
                     {"category": "spot"}):
            try:
                self.api._req("POST", "/v5/order/cancel-all", body, True)
            except BybitError as e:
                failed.append(str(e))
        for coin in ("USDT", "USDC"):
            try:
                rows = self.pages("/v5/position/list", {"category": "linear", "settleCoin": coin, "limit": 200})
            except BybitError as e:
                failed.append(str(e))
                continue
            for p in rows:
                if Decimal(p.get("size") or "0") <= 0:
                    continue
                try:
                    self.order("c", p["symbol"], "Buy" if p["side"] == "Sell" else "Sell", p["size"],
                               int(p.get("positionIdx") or 0), reduce_only=True)
                    self.say(f"{p['symbol']}: позицію {p['size']} закрито по ринку (денний ліміт)")
                except BybitError as e:
                    failed.append(f"{p['symbol']}: {e}")
        if failed:
            raise BybitError("денний ліміт, не все знято: " + "; ".join(failed[:3]))
        with self.lock:
            if self.st["slots"] or self.st["trig"]:
                self.st["slots"], self.st["trig"] = {}, {}
                self.save()

    def step(self):
        bal = self.api.balances()
        if self.day_guard(bal):
            self.view = {"equity": float(bal["_equity"]) if "_equity" in bal else None, "positions": [], "armed": 0}
            return
        orders = self.orders()              # сначала ордера, потом позиции: исполнение между запросами не потеряется
        positions = self.positions()
        equity, available = bal.get("_equity", Decimal(0)), bal.get("_margin", Decimal(0))
        if self.st["enabled"] and not self.st.get("start_equity"):
            self.st["start_equity"] = str(equity)
            self.save()
        if self.st["enabled"]:
            budget = min(equity * USE, CAP)
            for sym, slot in list(self.st["slots"].items()):
                try:
                    self.manage(sym, slot, orders.get(sym, []), positions.get(sym, {}))
                except (BybitError, KeyError) as e:
                    self.say(f"{sym}: {e}")
            self.fill_slots(orders, positions, budget, available)
            self.triggers(orders, positions, budget)
        else:
            self.close_all(orders)
            if not self.st["slots"] and not self.st["trig"]:
                self.unhedge(orders, positions)
        rows = []
        for sym, slot in self.st["slots"].items():
            pos = positions.get(sym, {})
            pnl = sum(float(p.get("unrealisedPnl") or 0) for p in pos.values())
            text = "🔒 замок" if SHORT in pos and LONG in pos else \
                   "шорт " + pos[SHORT]["size"] if SHORT in pos else "чекає на ціну"
            rows.append({"symbol": sym, "text": text, "pnl": pnl})
        for sym, t in self.st["trig"].items():
            p = positions.get(sym, {}).get(LONG)
            if p:
                rows.append({"symbol": sym, "text": "пробій, лонг " + p["size"], "pnl": float(p.get("unrealisedPnl") or 0)})
        self.view = {"equity": float(equity), "positions": rows,
                     "armed": sum(1 for t in self.st["trig"].values() if not t.get("had"))}

    def run(self):
        synced = 0
        while True:
            try:
                if time.time() - synced > 600:
                    self.api.sync_time()
                    synced = time.time()
                self.step()
                self.error = ""
            except Exception as e:          # цикл 24/7 не должен умирать
                if str(e) != self.error:
                    self.say("помилка: " + str(e))
                self.error, synced = str(e), 0
            self.wake.wait(POLL)
            self.wake.clear()

    def status(self):
        eq, start = self.view["equity"], self.st.get("start_equity")
        day = self.st.get("day_equity")
        return {"locked": bool(self.st.get("locked")),
                "limit": float(Decimal(day) * (1 - DAY_LOSS)) if day else None,
                "enabled": self.st["enabled"],
                "closing": not self.st["enabled"] and bool(self.st["slots"] or self.st["trig"]),
                "equity": eq, "result": eq - float(start) if eq is not None and start else None,
                "positions": self.view["positions"], "armed": self.view["armed"],
                "error": self.error, "log": self.log[:15],
                "blocked": "Денний ліміт -25% спрацював. Торгівля заблокована до 00:00 UTC" if self.st.get("locked") else
                           "STOP_ALL=1 у змінних Railway" if STOP_ALL else
                           "немає ключів Bybit" if not (KEY and SECRET) else
                           "не задано APP_PASSWORD" if ON_SERVER and not APP_PASSWORD else ""}


# ---------- страница ----------
PAGE = """<!doctype html><html lang="uk"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Шорт-бот</title><style>
body{margin:0;background:#0e1116;color:#e8eaed;font:16px/1.45 system-ui,sans-serif}
main{max-width:440px;margin:0 auto;padding:24px 16px;text-align:center}
#b{width:100%;padding:34px 8px;font-size:28px;font-weight:700;border:0;border-radius:18px;color:#fff;background:#d93a49;cursor:pointer}
#b.on{background:#4a5160}#r{width:100%;margin-top:12px;padding:18px 8px;font-size:19px;font-weight:700;border:2px solid #e0a526;border-radius:14px;background:none;color:#e0a526;cursor:pointer}#b:disabled{opacity:.45}
.eq{font-size:34px;margin:22px 0 0}.mut{color:#8b93a1;font-size:13px}
ul{list-style:none;padding:0;text-align:left}li{padding:8px 0;border-bottom:1px solid #232833;display:flex;justify-content:space-between;gap:8px}
#log li{font-size:13px;color:#aab1bd;display:block}.err{color:#ff7b86}
</style></head><body><main>
<button id="b" disabled>…</button>
<button id="r" hidden>🔓 Скинути ліміт і торгувати</button>
<p class="mut">До 50 USDT маржі · шорт-сітка з якорем (замок при пампі) · тригери пробою на 100 монетах, до 3 позицій · <b>можна втратити гроші</b></p>
<div class="eq" id="eq">—</div><div class="mut" id="res"></div><p class="err" id="err" role="alert"></p>
<div class="mut" id="lim"></div><ul id="pos"></ul><ul id="log"></ul></main><script>
const $=i=>document.getElementById(i);let S=null;
const li=(ul,a,b)=>{const e=document.createElement("li");for(const t of [a,b]){if(t===undefined)continue;const s=document.createElement("span");s.textContent=t;e.append(s)}$(ul).append(e)};
function show(){const b=$("b");b.disabled=!!S.blocked||S.closing;b.className=S.enabled?"on":"";
 $("r").hidden=!S.locked;
 b.textContent=S.closing?"ЗАКРИВАЮ…":S.enabled?"■ СТОП і закрити все":"▶ SELL + ПРОБОЇ";
 $("eq").textContent=S.equity==null?"—":S.equity.toFixed(2)+" USDT";
 $("res").textContent=S.result==null?"":"з моменту запуску: "+(S.result>=0?"+":"")+S.result.toFixed(2)+" USDT";
 $("lim").textContent=S.limit==null?"":"денний ліміт −25%: все зупиниться на "+S.limit.toFixed(2)+" USDT";
 $("err").textContent=[S.blocked,S.error].filter(Boolean).join(" · ");$("pos").textContent="";$("log").textContent="";
 if(S.armed)li("pos","тригери на пробій",S.armed+" монет");
 for(const p of S.positions)li("pos",p.symbol,p.text+(p.pnl?" · "+p.pnl.toFixed(2):""));
 for(const l of S.log)li("log",new Date(l.t*1000).toLocaleTimeString()+"  "+l.text)}
async function poll(){try{const r=await fetch("/api/status");S=await r.json();show()}catch(e){$("err").textContent="немає звʼязку з сервером"}}
$("b").onclick=async()=>{$("b").disabled=true;await fetch("/api/toggle",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({on:!S.enabled})});poll()};
$("r").onclick=async()=>{if(!confirm("Скинути денний ліміт і знову торгувати? Можна втратити ще 25% і більше."))return;
 await fetch("/api/reset",{method:"POST",headers:{"Content-Type":"application/json"},body:"{}"});poll()};
poll();setInterval(poll,3000);
</script></body></html>"""

BOT = None


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _auth_ok(self):
        if not APP_PASSWORD:
            return not ON_SERVER
        h = self.headers.get("Authorization", "")
        if h.startswith("Basic "):
            try:
                pw = base64.b64decode(h[6:]).decode("utf-8").partition(":")[2]
                return hmac.compare_digest(pw.encode(), APP_PASSWORD.encode())
            except Exception:
                return False
        return False

    def _send(self, code, body, ctype="application/json; charset=utf-8", auth=False):
        data = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode()
        self.send_response(code)
        if auth:
            self.send_header("WWW-Authenticate", 'Basic realm="Grid bot", charset="UTF-8"')
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/api/ping":
            return self._send(200, {"ok": True})
        if not self._auth_ok():
            return self._send(401, {"error": "auth"}, auth=True)
        if self.path == "/":
            return self._send(200, PAGE.encode(), "text/html; charset=utf-8")
        if self.path == "/api/status":
            return self._send(200, BOT.status())
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._auth_ok():
            return self._send(401, {"error": "auth"}, auth=True)
        if self.path not in ("/api/toggle", "/api/reset") or not (self.headers.get("Content-Type") or "").startswith("application/json"):
            return self._send(404, {"error": "not found"})
        n = int(self.headers.get("Content-Length") or 0)
        on = json.loads(self.rfile.read(n) or b"{}").get("on") is True
        if self.path == "/api/reset":
            BOT.reset_limit()
            return self._send(200, BOT.status())
        if on and BOT.status()["blocked"]:
            return self._send(403, {"error": BOT.status()["blocked"]})
        BOT.set_enabled(on)
        self._send(200, BOT.status())


def main():
    global BOT
    BOT = ShortBot(Bybit(KEY, SECRET, NETWORK, "linear"))
    if STOP_ALL:
        BOT.set_enabled(False)
    if KEY and SECRET:
        threading.Thread(target=BOT.run, daemon=True).start()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))   # ордера и тейки остаются на бирже
    print(f"шорт-бот: порт {PORT}, увімкнено: {BOT.st['enabled']}", flush=True)
    ThreadingHTTPServer(("0.0.0.0" if ON_SERVER else "127.0.0.1", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
