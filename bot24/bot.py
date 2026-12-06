#!/usr/bin/env python3
"""Шорт-сетка Bybit с одной кнопкой: 90% депозита, максимальное плечо, без стоп-лосса, 24/7.

Все ордера лежат на бирже (префикс orderLinkId "ss1"), список своих монет — в /data/short_state.json,
поэтому после перезапуска сервера бот продолжает с того же места и ничего не закрывает."""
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
USE = Decimal("0.90")          # доля депозита в работе
MAX_SLOTS = 3                  # монет одновременно (на совсем малом депозите — одна)
LEVELS = 4                     # Sell-лимиток в сетке
FIRST = Decimal("0.0005")      # первая Sell: на 0.05% выше цены
STEP = Decimal("0.003")        # шаг между Sell: 0.3%
TP = Decimal("0.004")          # тейк всей позиции: 0.4% ниже средней
FOLLOW = Decimal("0.006")      # цена ушла вниз от нижней Sell, а позиции нет — переставить сетку
IDLE_SEC = 15 * 60             # за это время ни одной сделки — взять другую монету
COOLDOWN = 15 * 60
MIN_TURNOVER = 10e6            # оборот за сутки, USDT
PUMP_SKIP = 1.5                # не брать монету, выросшую за 30 минут больше чем на столько %
CRYPTO_TYPES = {"", "innovation", "adventure"}   # без акций, металлов, нефти, форекса
STABLES = {"USDC", "FDUSD", "TUSD", "DAI", "USDE", "USDD", "PYUSD", "BUSD", "EUR", "USDR", "USD1", "RLUSD", "XAUT", "PAXG"}
PREFIX = "ss1"
DAY_LOSS = Decimal("0.25")     # счёт потерял за день 25% — снять всё, закрыть всё, до конца суток (UTC) не торговать
POLL = 4


def q(x, step, up=False):
    return (Decimal(x) / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step


def load_state():
    st = {"enabled": False, "slots": {}, "cool": {}, "start_equity": None}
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
        self.log, self.view, self.error = [], {"equity": None, "positions": []}, ""
        self.wake = threading.Event()
        self._inst, self._inst_t, self._scan, self._scan_t = {}, 0, [], 0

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

    def set_enabled(self, on):
        with self.lock:
            if on == self.st["enabled"]:
                return
            self.st["enabled"] = on
            if on:
                self.st["start_equity"], self.st["cool"] = None, {}
            self.save()
        self.say("▶ запущено" if on else "■ СТОП: знімаю ордери і закриваю свої шорти по ринку")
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

    # ---------- чтение счёта ----------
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
        rows = self.pages("/v5/position/list", {"category": "linear", "settleCoin": "USDT", "limit": 200})
        return {p["symbol"]: p for p in rows if Decimal(p.get("size") or "0") > 0}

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

    def order(self, sym, side, qty, price=None, reduce_only=False, tif="PostOnly"):
        body = {"category": "linear", "symbol": sym, "side": side, "positionIdx": 0, "qty": str(qty),
                "orderLinkId": PREFIX + uuid.uuid4().hex[:24], "reduceOnly": reduce_only,
                "orderType": "Market" if price is None else "Limit"}
        if price is not None:
            body.update(price=str(price), timeInForce=tif)
        return self.api._req("POST", "/v5/order/create", body, True)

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

    def candidates(self):
        """Самые подвижные за 30 минут ликвидные криптомонеты, кроме тех, что сейчас пампят."""
        if time.time() - self._scan_t < 60:
            return self._scan
        inst = self.instruments()
        tick = self.pub._req("GET", "/v5/market/tickers", {"category": "linear"}).get("list", [])
        pool = sorted(((float(t.get("turnover24h") or 0), t["symbol"]) for t in tick if t["symbol"] in inst), reverse=True)
        pool = [s for turn, s in pool if turn >= MIN_TURNOVER][:60]

        def one(sym):
            try:
                k = self.pub._req("GET", "/v5/market/kline",
                                  {"category": "linear", "symbol": sym, "interval": "1", "limit": 30}).get("list", [])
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
            rows = sorted((r for r in ex.map(one, pool) if r), reverse=True)
        self._scan, self._scan_t = [s for _, s in rows], time.time()
        return self._scan

    # ---------- сетка ----------
    def plan(self, sym, margin):
        """Цены и количество для Sell-сетки или None, если лот меньше минимума биржи."""
        i = self.instruments()[sym]
        lot, tick = i["lotSizeFilter"], Decimal(i["priceFilter"]["tickSize"])
        step = Decimal(lot["qtyStep"])
        lev = Decimal(i["leverageFilter"]["maxLeverage"])
        _, _, ask = self.api.bbo(sym)
        notional = margin / (1 / lev + Decimal("0.0012"))      # запас на комиссии, чтобы не выйти за свои 90%
        rows = []
        for n in range(LEVELS):
            price = q(ask * (1 + FIRST + STEP * n), tick, up=True)
            qty = q(notional / LEVELS / price, step)
            if qty < Decimal(lot.get("minOrderQty") or "0") or qty * price < Decimal(lot.get("minNotionalValue") or "5"):
                return None
            rows.append((price, qty))
        return lev, rows

    def place_grid(self, sym, slot):
        plan = self.plan(sym, Decimal(slot["margin"]))
        if not plan:
            raise BybitError("лот менше мінімуму біржі")
        lev, rows = plan
        self.api.set_leverage(sym, lev)
        for price, qty in rows:
            self.order(sym, "Sell", qty, price)
        slot.update(t=time.time(), low=str(rows[0][0]))
        self.say(f"{sym}: Sell-сітка {len(rows)} ордерів, плече {lev:f}x, маржа {slot['margin']} USDT")

    def drop(self, sym, why, cool=True):
        """Убрать монету. Если пока снимали ордера открылась позиция — монета остаётся под присмотром."""
        self.cancel(sym, self.mine(sym))
        if self.api.position(sym):
            return
        with self.lock:
            self.st["slots"].pop(sym, None)
            if cool:
                self.st["cool"][sym] = time.time()
            self.save()
        self.say(f"{sym}: {why}")

    def manage(self, sym, slot, orders, pos):
        mine = [o for o in orders if str(o.get("orderLinkId") or "").startswith(PREFIX)]
        sells = [o for o in mine if o["side"] == "Sell"]
        buys = [o for o in mine if o["side"] == "Buy"]
        if pos and pos["side"] != "Sell":
            self.cancel(sym, mine)
            with self.lock:
                self.st["slots"].pop(sym, None)
                self.save()
            return self.say(f"{sym}: на монеті чужий лонг — не чіпаю його, свої ордери зняв")
        if pos:
            if not slot.get("had"):
                slot["had"] = True
                self.save()
            tick = Decimal(self.instruments()[sym]["priceFilter"]["tickSize"]) if sym in self.instruments() \
                else Decimal(self.api.instrument(sym)["priceFilter"]["tickSize"])
            target, size = q(Decimal(pos["avgPrice"]) * (1 - TP), tick), Decimal(pos["size"])
            if len(buys) == 1 and Decimal(buys[0]["price"]) == target and Decimal(buys[0]["qty"]) == size:
                return
            self.cancel(sym, buys)
            self.order(sym, "Buy", size, target, reduce_only=True, tif="GTC")
            return self.say(f"{sym}: шорт {size}, тейк {target}")
        if slot.get("had"):
            return self.drop(sym, "позиція закрита (тейк, ліквідація або вручну)", cool=False)
        if not sells:
            try:
                return self.place_grid(sym, slot)
            except (BybitError, KeyError) as e:
                return self.drop(sym, f"сітку не виставлено: {e}")
        if time.time() - slot.get("t", 0) > IDLE_SEC:
            return self.drop(sym, "немає угод 15 хв — беру іншу монету")
        price = self.api.price(sym)
        if price < Decimal(slot["low"]) * (1 - FOLLOW):
            self.cancel(sym, sells)         # на следующей проверке сетка встанет у новой цены

    def close(self, sym):
        self.cancel(sym, self.mine(sym))
        pos = self.api.position(sym)
        if pos and pos["side"] == "Sell":
            self.order(sym, "Buy", pos["size"], reduce_only=True)
            self.say(f"{sym}: шорт {pos['size']} закрито по ринку")
            return                          # убедимся на следующей проверке, что позиции нет
        with self.lock:
            self.st["slots"].pop(sym, None)
            self.save()

    def fill_slots(self, orders, positions, equity, available):
        budget = equity * USE
        want = MAX_SLOTS if budget / MAX_SLOTS >= Decimal("0.6") else 1
        free = want - len(self.st["slots"])
        if free <= 0:
            return
        used = sum((Decimal(s["margin"]) for s in self.st["slots"].values()), Decimal(0))
        now = time.time()
        for sym in self.candidates():
            if free <= 0 or not self.st["enabled"]:
                return
            margin = q(min(budget / want, budget - used, available * Decimal("0.98")), Decimal("0.01"))
            if margin <= 0:
                return
            if sym in self.st["slots"] or sym in positions or sym in orders \
                    or now - self.st["cool"].get(sym, 0) < COOLDOWN:
                continue                    # занято нами, другим ботом или вручную
            try:
                if not self.plan(sym, margin):
                    continue
                with self.lock:             # сначала запоминаем монету, потом ставим ордера
                    slot = self.st["slots"][sym] = {"margin": str(margin), "t": now, "low": "0"}
                    self.save()
                self.place_grid(sym, slot)
                self.save()
            except BybitError as e:
                self.say(f"{sym}: {e}")
                if sym in self.st["slots"]:
                    self.drop(sym, "сітку не виставлено")
                self.st["cool"][sym] = now
                if sym not in self.st["slots"]:
                    continue
            used += margin
            available -= margin
            free -= 1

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
                    self.api._req("POST", "/v5/order/create", {
                        "category": "linear", "symbol": p["symbol"], "orderType": "Market", "qty": p["size"],
                        "side": "Buy" if p["side"] == "Sell" else "Sell", "reduceOnly": True,
                        "positionIdx": int(p.get("positionIdx") or 0),
                        "orderLinkId": PREFIX + uuid.uuid4().hex[:24]}, True)
                    self.say(f"{p['symbol']}: позицію {p['size']} закрито по ринку (денний ліміт)")
                except BybitError as e:
                    failed.append(f"{p['symbol']}: {e}")
        if failed:
            raise BybitError("денний ліміт, не все знято: " + "; ".join(failed[:3]))
        with self.lock:
            if self.st["slots"]:
                self.st["slots"] = {}
                self.save()

    def step(self):
        bal = self.api.balances()
        if self.day_guard(bal):
            self.view = {"equity": float(bal["_equity"]) if "_equity" in bal else None, "positions": []}
            return
        orders = self.orders()              # сначала ордера, потом позиции: исполнение между запросами не потеряется
        positions = self.positions()
        equity, available = bal.get("_equity", Decimal(0)), bal.get("_margin", Decimal(0))
        enabled = self.st["enabled"]
        if enabled and not self.st.get("start_equity"):
            self.st["start_equity"] = str(equity)
            self.save()
        for sym, slot in list(self.st["slots"].items()):
            try:
                if self.st["enabled"]:
                    self.manage(sym, slot, orders.get(sym, []), positions.get(sym))
                else:
                    self.close(sym)
            except (BybitError, KeyError) as e:
                self.say(f"{sym}: {e}")
        if self.st["enabled"]:
            self.fill_slots(orders, positions, equity, available)
        self.view = {"equity": float(equity), "positions": [
            {"symbol": s, "size": positions[s]["size"], "pnl": float(positions[s].get("unrealisedPnl") or 0)}
            if s in positions else {"symbol": s, "size": None, "pnl": 0} for s in self.st["slots"]]}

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
                "enabled": self.st["enabled"], "closing": not self.st["enabled"] and bool(self.st["slots"]),
                "equity": eq, "result": eq - float(start) if eq is not None and start else None,
                "positions": self.view["positions"], "error": self.error, "log": self.log[:15],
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
<p class="mut">Шорт-сітка · 90% депозиту · максимальне плече · <b>без стоп-лосса: можна втратити весь депозит</b></p>
<div class="eq" id="eq">—</div><div class="mut" id="res"></div><p class="err" id="err" role="alert"></p>
<div class="mut" id="lim"></div><ul id="pos"></ul><ul id="log"></ul></main><script>
const $=i=>document.getElementById(i);let S=null;
const li=(ul,a,b)=>{const e=document.createElement("li");for(const t of [a,b]){if(t===undefined)continue;const s=document.createElement("span");s.textContent=t;e.append(s)}$(ul).append(e)};
function show(){const b=$("b");b.disabled=!!S.blocked||S.closing;b.className=S.enabled?"on":"";
 $("r").hidden=!S.locked;
 b.textContent=S.closing?"ЗАКРИВАЮ…":S.enabled?"■ СТОП і закрити все":"▶ SELL 90%";
 $("eq").textContent=S.equity==null?"—":S.equity.toFixed(2)+" USDT";
 $("res").textContent=S.result==null?"":"з моменту запуску: "+(S.result>=0?"+":"")+S.result.toFixed(2)+" USDT";
 $("lim").textContent=S.limit==null?"":"денний ліміт −25%: все зупиниться на "+S.limit.toFixed(2)+" USDT";
 $("err").textContent=[S.blocked,S.error].filter(Boolean).join(" · ");$("pos").textContent="";$("log").textContent="";
 for(const p of S.positions)li("pos",p.symbol,p.size?"шорт "+p.size+" · "+p.pnl.toFixed(2):"чекає на ціну");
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
