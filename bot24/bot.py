#!/usr/bin/env python3
"""Бот Bybit с одной кнопкой: шорт-сетки с якорем (buy stop = замок), 24/7.

До 20 монет, позиция по каждой не больше 50 USDT. Все ордера лежат на бирже (префикс orderLinkId "ss1"), список своих монет — в
/data/short_state.json, поэтому после перезапуска сервера бот продолжает с того же места."""
import base64, hashlib, hmac, json, os, signal, sys, threading, time, urllib.error, urllib.parse, urllib.request, uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import backtest

ON_SERVER = bool(os.environ.get("PORT") or os.environ.get("RAILWAY_ENVIRONMENT"))
PORT = int(os.environ.get("PORT") or 8765)
DATA_DIR = os.environ.get("DATA_DIR") or (os.path.isdir("/data") and "/data") or os.path.dirname(os.path.abspath(__file__))
STATE_PATH = os.path.join(DATA_DIR, "short_state.json")
LOG_PATH = os.path.join(DATA_DIR, "short_log.jsonl")
TEST_PATH = os.path.join(DATA_DIR, "backtest.json")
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
POS_CHOICES = (5, 10, 25, 50, 100, 200, 500)
TP_CHOICES = ("0.3", "0.5", "1", "1.5", "3")   # тейк, % ниже средней цены шорта (выбирается перед запуском)
FIRST_CHOICES = (0.5, 1, 2, 3)       # на сколько процентов выше цены стоит первая Sell (выбирается перед запуском)
POS = Decimal("50")           # позиция по одной монете (стоимость вместе с плечом) не больше 50 USDT
MAX_SLOTS = 20                 # монет одновременно, насколько хватает 90% депозита
PER_STEP = 4                   # новых сеток за одну проверку, чтобы не оставлять открытые без присмотра
MODES = {"grid": (4, Decimal("0.03"), Decimal("0.03"), Decimal("0.90"), 20, 4, None, Decimal("0.10"), False),     # (уровней, первая Sell, тейк, доля депозита, монет, новых за проверку, докупка-триггер, якорь)
         "ultra": (1, Decimal("0.005"), Decimal("0.003"), Decimal("0.90"), 20, 4, None, Decimal("0.065"), False),   # ультра-быстрые тейки: одна Post-Only Sell +0.5%, тейк 0.3%, якорь +1.5%
         "fast": (3, Decimal("0.03"), Decimal("0.015"), Decimal("0.97"), 200, 10, None, Decimal("0.08"), True),
         "brk": (1, Decimal("0.03"), Decimal("0.03"), Decimal("0.97"), 300, 20, None, Decimal("0.05"), True)}   # последнее — Sell и докупка тригерами (маржу не занимают), резерв только под якорь   # быстрый скальпинг: одна Sell на +1%, тейк 0.5%, почти весь депозит
MODE = "grid"
BRK_WIN = 30                   # пробой: максимум за последние 30 минут
BRK_BUF = 0.001                # …тригер Buy на 0.1% выше максимума
BRK_NEAR = 0.03                # …ставим тригер, если цена не дальше 3% под уровнем
BRK_VOL = 0.0                  # …оборот-фильтр выключен (0): тригеры на максимум монет, сначала идут те, где оборот растёт быстрее
BRK_TRAIL = Decimal("0.025")   # трейлинг на лонге пробоя: 2.5% от максимума
BRK_LOCK = Decimal("0.05")     # замок: Sell-тригер на 5% ниже входа — ставится, только когда CVD и OI падают
BRK_CVD = Decimal("-0.10")     # CVD за 3 минуты ≤ −0.10 …
BRK_OI = Decimal("-0.002")     # … и OI за 15 минут ≤ −0.2% = пробой слабеет
BRK_LEV = 10                   # плечо на монету не выше 10x
BRK_EXPO = Decimal("3")        # сумма открытых лонгов не больше 3× счёта
BRK_SCAN = 60
FAST_OFFS = (Decimal("0"), Decimal("0.03"), Decimal("0.12"))   # быстрый режим: Sell на F, F+3%, F+12% — третья высоко, чтобы сильно улучшать среднюю
TRIG = False
DCA = None                     # триггер-доливка (только быстрый режим): +10% от первой точки входа, тот же объём
LEVELS = 4                     # Sell-лимиток в сетке
FIRST = Decimal("0.03")        # первая Sell: на 3% выше цены
STEP = Decimal("0.003")        # запас 0.3% между стопом/якорем и ценой ликвидации
GRID = Decimal("0.03")         # между Sell: 3%, дальше каждый промежуток вдвое шире (6%, 12%)
ANCHOR = Decimal("0.10")       # якорь (buy stop) на 10% выше верхнего Sell
TP = Decimal("0.03")           # тейк всего шорта: 3% ниже средней
FOLLOW = Decimal("0.006")      # цена ушла вниз ещё на 0.6% от места, где ставили сетку, а позиции нет — переставить
IDLE_SEC = 15 * 60
COOLDOWN = 15 * 60
LOCK_COOL = 3600               # пауза на монету после закрытого замка
EXIT_DROP = Decimal("0.015")   # быстрый режим: выход из замка, если цена на 1.5%+ ниже максимума за час и ниже, чем 3 минуты назад…
EXIT_CVD = Decimal("-0.15")    # …и CVD за 3 минуты отрицательный (продавцы по рынку преобладают на 15%+)…
EXIT_OI = Decimal("-0.003")    # …и открытый интерес за 15 минут упал на 0.3%+
PUMP_TRAIL = Decimal("0.025")   # ультра: трейлинг на лонг-ноге замка — тянется за пампом вверх, закрывается на развороте (2.5% от макс.)
TRAIL = Decimal("0.025")       # трейлинг-стоп на шорте: 1.2% от цены
LEG_STOP = Decimal("0.05")     # человек закрыл одну сторону замка — стоп на оставшуюся: 5% от цены
TRIG_TRAIL = Decimal("0.01")   # трейлинг 1% для лонга, оставшегося без шорта
TRIG_BATCH = 12                # сколько монет обрабатывать за одну проверку, чтобы не задерживать якоря и тейки
MIN_TURNOVER = 3e6             # оборот за сутки, USDT
ULTRA_TURNOVER = 3e6          # ультра-режим: только ликвидные монеты
ULTRA_RANGE = 4.0              # …суточный размах не меньше 4% (тейк 0.3% берётся сразу)
PUMP_IMPULSE = 1.0             # защита от пампа: цена за последние 5 минут выросла от минимума на 1%+ — сетку снимаем
PUMP_COOL = 600                # …и монету не берём 10 минут
FAST_TURNOVER = 1e6            # быстрый режим: оборот за сутки не меньше 1 млн USDT
FAST_DOWN = -1.0               # …за сутки минус не менее 1%
FAST_RANGE = 6.0               # …суточный размах (макс/мин) не меньше 6%: 1.5% берётся легко
EXPO_X = Decimal("5")          # быстрый режим: заявки-тригеры ставятся на все монеты, но сумма ОТКРЫТЫХ шортов не больше 5× счёта
PUMP_SKIP = 1.5                # в шорт не брать монету, выросшую за 30 минут больше чем на столько %
CRYPTO_TYPES = {"", "innovation", "adventure"}   # без акций, металлов, нефти, форекса
STABLES = {"USDC", "FDUSD", "TUSD", "DAI", "USDE", "USDD", "PYUSD", "BUSD", "EUR", "USDR", "USD1", "RLUSD", "XAUT", "PAXG"}
PREFIX = "ss1"                 # ss1g — Sell сетки, ss1t — тейк, ss1a — якорь, ss1b — старый триггер пробоя (снимается)
LONG, SHORT = 1, 2             # positionIdx в хедж-режиме
DAY_LOSS = Decimal("0.80")     # счёт потерял за день 50% — снять всё, закрыть всё, до конца суток (UTC) не торговать
REBASE = "2026-12-07"          # рахунок поповнили: один раз узяти нинішній баланс за старт доби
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


def need_margin(lev):
    """Маржа на монету: Sell-сетка и такой же якорь."""
    return q((1 if TRIG else 2) * POS * (1 / lev + Decimal("0.0012")), Decimal("0.01"), up=True)


LOG_KEEP = 1500

# пояснение к записи журнала: первое совпавшее начало фразы
WHY = (
    ("стоп на ногу", "Від замка залишилась одна сторона. Бот поставив на неї стоп на біржі: 3% від ціни в той момент. Якщо ціна дійде туди, сторона закриється по ринку зі збитком. Стоп можна посунути чи зняти на Bybit, бот його не поверне."),
    ("помилка", "Запит до Bybit або сам бот дав помилку. Бот не зупиняється і повторить спробу за кілька секунд."),
    ("ДЕННИЙ ЛІМІТ", "Рахунок за добу (від 00:00 UTC) впав на 50%. Бот знімає ВСІ заявки і закриває ВСІ позиції на рахунку, включно з ручними та іншими ботами, і вимикається."),
    ("денний ліміт скинуто", "Ви натиснули кнопку скидання. Нові −50% рахуються від поточного балансу, тобто за добу можна втратити ще."),
    ("позицію", "Спрацював денний ліміт: позиція закривається ринковим ордером за поточною ціною."),
    ("знімаю заявок", "Денний ліміт: знімаються всі заявки на монеті. Мітка показує, хто їх ставив (ss1 — цей бот)."),
    ("запущено", "Бот увімкнено: він вибирає рухливі монети без пампу і ставить на них Sell-сітки."),
    ("СТОП", "Ви натиснули СТОП: бот знімає свої ордери і закриває свої позиції по ринку, збиток чи прибуток фіксується."),
    ("Sell-сітка", "Поставлено 4 лімітні продажі вище ціни: перший на 1,5% вище, далі все ширше. Поки ціна до них не дійшла, позиції немає. Вище стоїть якір (buy stop) на випадок пампу."),
    ("тейк", "Частина лімітних продажів виконалась: відкрито шорт. Тейк — лімітна покупка нижче середньої ціни, вона фіксує прибуток. Якір захищає, якщо ціна піде вгору."),
    ("якір спрацював: замок", "Ціна виросла до якоря: відкрито лонг такого ж розміру, як шорт. Мінус тепер не росте і не зменшується. Бот замок не закриває: виходьте з нього лімітками на Bybit. Кнопка СТОП і денний ліміт закривають і замки."),
    ("замок закрито", "Обох сторін замка на біржі більше немає, місце звільнено."),
    ("лонг на пампі закрито", "Трейлінг-стоп спрацював після відкату від максимуму. Підсумок — у записі «результат угоди»."),
    ("вже вище якоря", "Ціна проскочила рівень якоря раніше, ніж його вдалося поставити, тому лонг куплено одразу."),
    ("якір ближче", "Біржа показує ліквідацію шорта нижче за звичайний рівень якоря, тому якір присунуто, щоб він спрацював раніше."),
    ("результат угоди", "Фактичний результат за даними Bybit, з урахуванням комісій."),
    ("позиція закрита", "Позиції на біржі більше немає: спрацював тейк, ліквідація або її закрили вручну. Точний результат — у записі «результат угоди» та на вкладці «Угоди»."),
    ("немає угод 15 хв", "За 15 хвилин ціна не дійшла до жодного продажу, тому монету замінено на іншу."),
    ("переставляю сітку", "Ціна пішла вниз від сітки на 0,6% і більше: продажі стоять надто далеко, їх буде поставлено ближче."),
    ("не вистачає депозиту", "Маржа всіх монет не може перевищити 90% рахунку, і на кожну потрібен запас під якір."),
    ("сітку не виставлено", "Біржа відхилила ордер або монета не підходить за мінімальним лотом. Її пропущено на 15 хвилин."),
    ("тільки лонг", "Шорт уже закритий, а лонг від якоря залишився. Бот його сам не закриває, але ставить на нього стоп."),
    ("трейлінг", "На лонг поставлено трейлінг-стоп: він піднімається за ціною і закриває лонг, коли вона відкотиться від максимуму."),
    ("новий день", "О 00:00 UTC бот запам'ятовує баланс: від нього рахується денний ліміт −50%."),
)


def why_of(text):
    return next((why for key, why in WHY if key in text), "")


def load_log():
    try:
        with open(LOG_PATH, encoding="utf-8") as f:
            lines = f.readlines()
    except FileNotFoundError:
        return []
    rows = []
    for line in reversed(lines[-LOG_KEEP:]):       # новые сверху; оборванную строку пропускаем
        try:
            rows.append(json.loads(line))
        except ValueError:
            pass
    return rows


def worth(o):
    """Стоимость неисполненной части лимитки, USDT."""
    return Decimal(o.get("leavesQty") or o["qty"]) * Decimal(o["price"])


class ShortBot:
    def __init__(self, api, pub=None):
        self.api, self.pub = api, pub or Bybit("", "", "mainnet", "linear")
        self.lock = threading.RLock()
        self.st = load_state()
        self.log, self.view, self.error = load_log(), {"equity": None, "positions": [], "armed": 0}, ""
        self.note, self._hist, self._hist_t, self._written = "", None, 0, len(self.log)
        self.wake = threading.Event()
        self.test = {"running": False, "progress": "", "error": "", "result": None}
        try:
            with open(TEST_PATH, encoding="utf-8") as f:
                saved = json.load(f)
            if saved.get("v") == backtest.VERSION and saved.get("pos") == float(POS):
                self.test["result"] = dict(saved, now={"tp": float(TP), "gap": float(ANCHOR)})
        except (OSError, ValueError):
            pass
        self.budget = Decimal(0)
        self._inst, self._inst_t, self._scan, self._scan_t, self._top, self._top_t = {}, 0, [], 0, [], 0

    def say(self, text):
        print(time.strftime("%H:%M:%S"), text, flush=True)
        row = {"t": int(time.time()), "text": text, "why": why_of(text)}
        with self.lock:
            self.log.insert(0, row)
            del self.log[LOG_KEEP:]
            try:                             # журнал переживает перезапуски; сбой диска не должен мешать торговле
                os.makedirs(DATA_DIR, exist_ok=True)
                self._written += 1
                if self._written > 2 * LOG_KEEP:
                    with open(LOG_PATH, "w", encoding="utf-8") as f:
                        f.writelines(json.dumps(x, ensure_ascii=False) + "\n" for x in reversed(self.log))
                    self._written = len(self.log)
                else:
                    with open(LOG_PATH, "a", encoding="utf-8") as f:
                        f.write(json.dumps(row, ensure_ascii=False) + "\n")
            except OSError as e:
                print("журнал не записано:", e, flush=True)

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

    def set_pos(self, v):
        """Размер позиции на монету выбирается перед запуском (пока бот стоит)."""
        global POS
        with self.lock:
            if self.st["enabled"] or v not in POS_CHOICES or Decimal(v) == POS:
                return
            POS = Decimal(v)
            self.st["pos"] = v
            self.save()
        self.say(f"позиція на монету: {v} USDT")

    def set_tp(self, v):
        global TP
        v = str(v)
        with self.lock:
            if self.st["enabled"] or v not in TP_CHOICES or Decimal(v) / 100 == TP:
                return
            TP = Decimal(v) / 100
            self.st["tp"] = v
            self.save()
        self.say(f"тейк: {v}% нижче середньої")

    def set_first(self, v):
        """Первая Sell: 1, 2 или 3% над ценой; выбирается перед запуском (пока бот стоит)."""
        global FIRST
        with self.lock:
            if self.st["enabled"] or v not in FIRST_CHOICES or Decimal(str(v)) / 100 == FIRST:
                return
            FIRST = Decimal(str(v)) / 100
            self.st["first"] = v
            self.save()
        self.say(f"перша заявка на продаж: +{v}%")

    def set_mode(self, m):
        """Режим выбирается перед запуском (пока бот стоит)."""
        global MODE, LEVELS, FIRST, TP, USE, MAX_SLOTS, PER_STEP, DCA, ANCHOR, TRIG
        with self.lock:
            if self.st["enabled"] or m not in MODES or m == MODE:
                return
            MODE = m
            LEVELS, FIRST, TP, USE, MAX_SLOTS, PER_STEP, DCA, ANCHOR, TRIG = MODES[m]
            self.st.pop("first", None)           # у каждого режима свои значения по умолчанию
            self.st.pop("tp", None)              # у каждого режима свой тейк по умолчанию
            self.st["mode"] = m
            self.save()
        self.say("режим: " + ("⚡⚡ ультра-тейки (1 заявка +0.5%, тейк 0.3%, захист від пампу)" if m == "ultra" else "🚀 пробій: тригери Buy над 30-хв максимумом на максимумі монет (до 300), трейлінг 2.5%, замок −5% при падінні CVD і OI" if m == "brk" else "⚡ швидкий скальпінг (3 заявки (перша, +3% і +12% далі), тейк 1.5%, без докупки, майже весь депозит, до 200 монет у тренді вниз)" if m == "fast" else "звичайна сітка"))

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
        """Кнопка на странице: снять дневной блок и сразу торговать. Новый лимит -50% — от текущего баланса."""
        with self.lock:
            if not self.st.get("locked") or STOP_ALL:
                return
            self.st.update(locked=False, day=None)     # day=None — следующая проверка возьмёт новую точку отсчёта
            self.save()
        self.say("🔓 денний ліміт скинуто вручну, новий відлік −80% від поточного балансу")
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
        """Освободившимся монетам вернуть монетам обычный односторонний режим, чтобы не мешать другим ботам."""
        busy = set(orders) | set(positions) | set(self.st["slots"]) | set(self.st["trig"])
        for sym in [s for s in self.st["hedged"] if s not in busy][:TRIG_BATCH]:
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
        if MODE in ("fast", "ultra"):            # скальпинг: монеты в нисходящем тренде с запасом волатильности, одним запросом тикеров
            inst = self.instruments()
            rows = []
            for t in self.pub._req("GET", "/v5/market/tickers", {"category": "linear"}).get("list", []):
                try:
                    if t["symbol"] not in inst or float(t.get("turnover24h") or 0) < (ULTRA_TURNOVER if MODE == "ultra" else FAST_TURNOVER):
                        continue
                    last, hi, lo = float(t["lastPrice"]), float(t["highPrice24h"]), float(t["lowPrice24h"])
                    chg, prev1h = float(t["price24hPcnt"]) * 100, float(t.get("prevPrice1h") or 0)
                    if lo <= 0 or last <= 0 or prev1h <= 0:
                        continue
                    rng = (hi / lo - 1) * 100
                    # тренд вниз: за сутки минус и за час не растёт; запас хода: суточный размах хватает на 1.5% с запасом
                    if MODE == "ultra":      # защита от пампа на входе: не берём растущие и «горячие» монеты
                        ok = chg <= 0 and last <= prev1h and rng >= ULTRA_RANGE
                    else:
                        ok = chg <= FAST_DOWN and last <= prev1h * 1.002 and rng >= FAST_RANGE
                    if ok:
                        rows.append((rng, t["symbol"]))
                except (KeyError, ValueError):
                    continue
            self._scan = [sym for _, sym in sorted(rows, reverse=True)]
            self._scan_t = time.time()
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
            rows = sorted((r for r in ex.map(one, self.top()[:150]) if r), reverse=True)
        self._scan, self._scan_t = [s for _, s in rows], time.time()
        return self._scan

    # ---------- шорт-сетка с якорем ----------
    def plan(self, sym):
        """Цены и количество для Sell-сетки на POS USDT или None, если лот биржи в это не помещается."""
        i = self.instruments()[sym]
        lot, tick = i["lotSizeFilter"], Decimal(i["priceFilter"]["tickSize"])
        step = Decimal(lot["qtyStep"])
        lev = Decimal(i["leverageFilter"]["maxLeverage"])
        _, _, ask = self.api.bbo(sym)
        rows = []
        for n in range(LEVELS):
            off = FAST_OFFS[n] if MODE == "fast" and n < len(FAST_OFFS) else GRID * (2 ** n - 1)
            price = q(ask * (1 + FIRST + off), tick, up=True)
            qty = q(POS / LEVELS / price, step)
            if qty < Decimal(lot.get("minOrderQty") or "0") or qty * price < Decimal(lot.get("minNotionalValue") or "5"):
                return None
            rows.append((price, qty))
        return lev, rows

    def anchor(self, sym, qty, price):
        self.order("a", sym, "Buy", qty, LONG, triggerPrice=str(price), triggerDirection=1, triggerBy="LastPrice")

    def place_grid(self, sym, slot):
        plan = self.plan(sym)
        if not plan:
            raise BybitError("лот менше мінімуму біржі")
        lev, rows = plan
        margin = need_margin(lev)
        used = sum((Decimal(x["margin"]) for s_, x in self.st["slots"].items() if s_ != sym), Decimal(0))
        if not TRIG and used + margin > self.budget:         # без запаса маржи якорю нечем будет купить
            raise BybitError("не вистачає депозиту на сітку з якорем")
        slot["margin"] = str(margin)
        slot["born"] = time.time()
        self.hedge(sym, lev)
        top = q(rows[-1][0] * (1 + ANCHOR), self.tick_of(sym), up=True)
        self.anchor(sym, sum(qty for _, qty in rows), top)       # якорь раньше сетки: без защиты не продаём
        for price, qty in rows:
            if TRIG:                             # Sell тригером: маржа нужна, только когда сработал
                self.order("g", sym, "Sell", qty, SHORT, price, tif="GTC",
                           triggerPrice=str(price), triggerDirection=1, triggerBy="LastPrice")
            else:
                self.order("g", sym, "Sell", qty, SHORT, price)
        if DCA:                                  # триггер-лимитка на тот же объём: маржу не занимает, пока не сработала
            dca = q(rows[0][0] * (1 + DCA), self.tick_of(sym), up=True)
            self.order("d", sym, "Sell", sum(qty for _, qty in rows), SHORT, dca, tif="GTC",
                       triggerPrice=str(dca), triggerDirection=1, triggerBy="LastPrice")
        slot.update(t=time.time(), low=str(rows[0][0]), anchor=str(top), gap=str(ANCHOR))
        self.say(f"{sym}: Sell-сітка {len(rows)} ордерів + якір {top}, плече {lev:f}x · продажі: "
                 + ", ".join(f"{qty} по {price}" for price, qty in rows))

    def drop(self, sym, why, cool=COOLDOWN):
        """Убрать монету. Если пока снимали ордера открылась позиция — монета остаётся под присмотром."""
        self.cancel(sym, self.mine(sym))
        if self.positions().get(sym):
            return
        slot = self.st["slots"].get(sym) or {}
        self.forget("slots", sym, cool)
        self.say(f"{sym}: {why}")
        if slot.get("had"):
            self.report(sym, slot.get("born") or slot.get("t", 0))

    def closed(self, params):
        return self.pages("/v5/position/closed-pnl", dict({"category": "linear", "limit": 100}, **params))

    def report(self, sym, since):
        """Записать в журнал, чем кончилась монета."""
        try:
            rows = self.closed({"symbol": sym, "startTime": int((since - 2) * 1000)})
        except BybitError as e:
            return self.say(f"{sym}: результат угоди не отримано: {e}")
        if rows:
            total = sum(float(r.get("closedPnl") or 0) for r in rows)
            self.say(f"{sym}: результат угоди {total:+.4f} USDT (закриттів: {len(rows)})")

    def btc5(self):
        """BTCUSDT, свечи 5 минут за сутки (для графика рядом с доходом)."""
        if getattr(self, "_btc", None) is None or time.time() - self._btc_t > 30:
            rows = self.pub._req("GET", "/v5/market/kline", {"category": "linear", "symbol": "BTCUSDT", "interval": "5", "limit": 288}).get("list", [])
            self._btc = [[int(r[0]) // 1000, float(r[1]), float(r[2]), float(r[3]), float(r[4])] for r in reversed(rows)]
            self._btc_t = time.time()
        return self._btc

    def history(self):
        """Закрытые сделки всего счёта за сутки по данным Bybit."""
        if self._hist is None or time.time() - self._hist_t > 20:
            rows = self.closed({"startTime": int((time.time() - 86400 + 60) * 1000)})
            trades = [{"t": int(r.get("updatedTime") or r.get("createdTime") or 0) // 1000, "symbol": r["symbol"],
                       "side": "шорт" if r.get("side") == "Buy" else "лонг", "qty": r.get("closedSize") or r.get("qty"),
                       "entry": r.get("avgEntryPrice"), "exit": r.get("avgExitPrice"),
                       "fee": float(r.get("openFee") or 0) + float(r.get("closeFee") or 0),
                       "pnl": float(r.get("closedPnl") or 0)} for r in rows]
            trades.sort(key=lambda x: x["t"], reverse=True)
            now = time.time()
            hours = []
            for i in range(23, -1, -1):
                t0, t1 = int(now - (i + 1) * 3600), (int(now - i * 3600) if i else int(now) + 5)
                sel = [x for x in trades if t0 <= x["t"] < t1]
                hours.append({"t": t0, "pnl": sum(x["pnl"] for x in sel), "n": len(sel)})
            asc, cum, curve = sorted(trades, key=lambda x: x["t"]), 0.0, []
            for x in asc:
                cum += x["pnl"]
                curve.append([x["t"], round(cum, 4)])
            if len(curve) > 400:
                keep = max(1, len(curve) // 400)
                curve = curve[::keep] + ([curve[-1]] if curve[-1] != curve[::keep][-1] else [])
            total = sum(x["pnl"] for x in trades)
            span_h = max(1.0, min(24.0, (now - asc[0]["t"]) / 3600)) if asc else 1.0
            self._hist = {"count": len(trades), "wins": sum(1 for x in trades if x["pnl"] > 0),
                          "plus": sum(x["pnl"] for x in trades if x["pnl"] > 0),
                          "minus": sum(x["pnl"] for x in trades if x["pnl"] <= 0),
                          "fees": sum(x["fee"] for x in trades), "trades": trades[:300],
                          "hours": hours, "hour": hours[-1], "curve": curve, "span_h": span_h,
                          "per_hour": total / span_h, "now": int(now)}
            self._hist_t = time.time()
        return self._hist

    def describe(self, sym, slot, orders, pos):
        """Что сейчас с монетой — словами и цифрами."""
        mine = [o for o in orders if str(o.get("orderLinkId") or "").startswith(PREFIX)]
        sells = sorted((o for o in mine if kind(o) == "ss1g"), key=lambda o: Decimal(o["price"]))
        take = next((o["price"] for o in mine if kind(o) == "ss1t"), None)
        anchor = next((o.get("triggerPrice") for o in mine if kind(o) == "ss1a"), slot.get("anchor"))
        short, long_ = pos.get(SHORT), pos.get(LONG)
        waiting = ", ".join(f"{o.get('leavesQty') or o['qty']} по {o['price']}" for o in sells)
        pnl = sum(float(p.get("unrealisedPnl") or 0) for p in pos.values())
        if slot.get("lock") or (short and long_):
            title = "замок, бот не чіпає"
            lines = [f"{name}: {p['size']} по {p['avgPrice']}, зараз {float(p.get('unrealisedPnl') or 0):+.2f} USDT"
                     for name, p in (("Шорт", short), ("Лонг", long_)) if p]
            if short and long_ and Decimal(short["size"]) != Decimal(long_["size"]):
                lines.append("Сторони різного розміру: різницю бот не закриває, вона без захисту.")
            if short and long_:
                lines.append("Вихід тільки вручну (або «СТОП»). Закриєте одну сторону — поставлю стоп на другу.")
            else:
                left = short or long_
                has = left and Decimal(left.get("stopLoss") or "0") > 0
                lines.append(f"Залишилась одна сторона, стоп: {left['stopLoss']}" if has else
                             "Увага: залишилась одна сторона, стопа на біржі зараз немає.")
        elif short:
            mark = short.get("markPrice")
            value = float(short["size"]) * float(mark or short["avgPrice"])
            title = f"відкрито шорт на {value:.2f} USDT"
            lines = [f"Продано {short['size']} в середньому по {short['avgPrice']}" + (f", зараз ціна {mark}" if mark else ""),
                     f"Тейк (прибуток): {take or 'ставиться'}"]
            if anchor and mark and float(mark) > 0:
                lines.append(f"Якір (при пампі): {anchor}, це на {(float(anchor) / float(mark) - 1) * 100:+.2f}% від ціни")
            lines.append("Ще чекають продажі: " + waiting if waiting else "Усі продажі сітки виконані або зняті")
        else:
            left = max(0, int((IDLE_SEC - (time.time() - slot.get("t", 0))) // 60))
            title = "чекає на ціну, позиції немає"
            lines = ["Лімітні продажі: " + (waiting or "ставляться"), f"Якір: {anchor}",
                     f"Якщо жоден не виконається ще ≈{left} хв, візьму іншу монету"]
        lk = bool(slot.get("lock") or (short and long_))
        sg = self.__dict__.get("_sg", {}).get(sym, (0, 0))[1] if lk and short and long_ else 0
        return {"symbol": sym, "title": title, "lines": lines, "pnl": pnl, "lock": lk, "sig": sg}

    def trail(self, sym, pos):
        tick = self.tick_of(sym)
        dist = max(q(Decimal(pos["avgPrice"]) * TRIG_TRAIL, tick), tick)
        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": LONG,
                                                "tpslMode": "Full", "trailingStop": str(dist)}, ("34040",))
        self.say(f"{sym}: лонг {pos['size']}, трейлінг {dist}")

    def lock_exit(self, sym, slot, short, long_):
        """Быстрый режим: когда падение подтверждено ценой, CVD и открытым интересом — закрыть лонг-ногу замка
        и оставить шорт с трейлинг-стопом, чтобы взять остаток падения."""
        now = time.time()
        xt = self.__dict__.setdefault("_xt", {})
        if now - xt.get(sym, 0) < 20:
            return
        xt[sym] = now
        try:
            ks = self.klines(sym, 60)                         # новые свечи первыми
            if len(ks) < 10:
                return
            peak = max(Decimal(k[2]) for k in ks)
            price = Decimal(ks[0][4])
            if not (price <= peak * (1 - EXIT_DROP) and price < Decimal(ks[3][4])):
                return
            tr = self.pub._req("GET", "/v5/market/recent-trade", {"category": "linear", "symbol": sym, "limit": 1000}).get("list", [])
            cut = (now - 180) * 1000
            buy = sum(Decimal(t["size"]) for t in tr if t.get("side") == "Buy" and float(t["time"]) >= cut)
            sell = sum(Decimal(t["size"]) for t in tr if t.get("side") == "Sell" and float(t["time"]) >= cut)
            if len([t for t in tr if float(t["time"]) >= cut]) < 50 or buy + sell == 0:
                return
            cvd = (buy - sell) / (buy + sell)
            if cvd > EXIT_CVD:
                return
            oi = self.pub._req("GET", "/v5/market/open-interest", {"category": "linear", "symbol": sym, "intervalTime": "5min", "limit": 4}).get("list", [])
            if len(oi) < 4 or Decimal(oi[3]["openInterest"]) == 0:
                return
            doi = Decimal(oi[0]["openInterest"]) / Decimal(oi[3]["openInterest"]) - 1
            if doi > EXIT_OI:
                return
        except (BybitError, KeyError, ValueError, ArithmeticError):
            return
        tick = self.tick_of(sym)
        self.order("x", sym, "Sell", Decimal(long_["size"]), LONG, reduce_only=True)      # лонг-нога закрывается по рынку
        self.say(f"{sym}: падіння підтверджено (ціна {price}, макс {peak}, CVD {cvd:+.2f}, OI {doi*100:+.2f}%): закриваю лонг {long_['size']}")
        try:
            self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": SHORT, "tpslMode": "Full",
                                                    "trailingStop": str(q(price * TRAIL, tick, up=True))}, ("34040",))
            self.say(f"{sym}: на шорт {short['size']} поставлено трейлінг {TRAIL * 100:.1f}%, беру падіння")
        except BybitError as e:
            self.say(f"{sym}: трейлінг не виставлено: {e}")
        slot["exit"] = True
        self.save()

    def flow(self, sym):
        """(CVD за 3 хв, зміна OI за 15 хв) або None, якщо даних мало."""
        tr = self.pub._req("GET", "/v5/market/recent-trade", {"category": "linear", "symbol": sym, "limit": 1000}).get("list", [])
        cut = (time.time() - 180) * 1000
        rec = [t for t in tr if float(t["time"]) >= cut]
        b = sum(Decimal(t["size"]) for t in rec if t.get("side") == "Buy")
        sl = sum(Decimal(t["size"]) for t in rec if t.get("side") == "Sell")
        if len(rec) < 30 or b + sl == 0:
            return None
        oi = self.pub._req("GET", "/v5/market/open-interest", {"category": "linear", "symbol": sym, "intervalTime": "5min", "limit": 4}).get("list", [])
        if len(oi) < 4 or Decimal(oi[3]["openInterest"]) == 0:
            return None
        return (b - sl) / (b + sl), Decimal(oi[0]["openInterest"]) / Decimal(oi[3]["openInterest"]) - 1

    def brk_scan(self):
        """Монеты у пробоя 30-минутного максимума при растущем обороте: {символ: (уровень, во сколько раз оборот)} и признак «свежее»."""
        if time.time() - getattr(self, "_brk_t", 0) < BRK_SCAN:
            return self._brk, False

        def one(sym):
            try:
                k = self.klines(sym, BRK_WIN + 1)
                if len(k) < BRK_WIN + 1:
                    return None
                price, hi = float(k[0][4]), max(float(x[2]) for x in k[1:])
                rec, base = sum(float(x[6]) for x in k[:3]) / 3, sum(float(x[6]) for x in k[3:]) / (len(k) - 3)
            except (BybitError, KeyError, ValueError, IndexError):
                return None
            if base <= 0 or hi <= 0 or price <= 0:
                return None
            level, ratio = hi * (1 + BRK_BUF), rec / base
            if price >= level or price < level * (1 - BRK_NEAR) or ratio < BRK_VOL:
                return None
            return ratio, sym, level

        with ThreadPoolExecutor(max_workers=8) as ex:
            rows = sorted((r for r in ex.map(one, self.top()[:500]) if r), reverse=True)
        self._brk = {sym: (Decimal(repr(level)), ratio) for ratio, sym, level in rows}
        self._brk_t = time.time()
        return self._brk, True

    def brk_place(self, sym, level, available):
        i = self.instruments()[sym]
        lot, tick, step = i["lotSizeFilter"], Decimal(i["priceFilter"]["tickSize"]), Decimal(i["lotSizeFilter"]["qtyStep"])
        trig = q(level, tick, up=True)
        qty = q(POS / trig, step)
        if qty < Decimal(lot.get("minOrderQty") or "0") or qty * trig < Decimal(lot.get("minNotionalValue") or "5"):
            return False
        lev = min(Decimal(i["leverageFilter"]["maxLeverage"]), Decimal(BRK_LEV))
        if POS / lev * Decimal("1.02") > available * Decimal("0.98"):
            return False
        self.hedge(sym, lev)
        self.order("b", sym, "Buy", qty, LONG, triggerPrice=str(trig), triggerDirection=1, triggerBy="LastPrice")
        with self.lock:
            self.st["trig"][sym] = {"set": time.time(), "level": str(trig), "qty": str(qty)}
            self.save()
        return True

    def brk_step(self, orders, positions, equity, available):
        """Режим пробоя: тригеры Buy над максимумом на многих монетах; лонг ведёт трейлинг; при слабости CVD+OI — замок Sell на −5%."""
        now = time.time()
        scan, fresh = self.brk_scan()
        for sym, t in list(self.st["trig"].items()):
            pos = positions.get(sym, {})
            long_, short = pos.get(LONG), pos.get(SHORT)
            mine = [o for o in orders.get(sym, []) if str(o.get("orderLinkId") or "").startswith(PREFIX)]
            buys, locks = [o for o in mine if kind(o) == "ss1b"], [o for o in mine if kind(o) == "ss1k"]
            try:
                if short:                                        # замок собрался (или остался один шорт): дальше ведёт manage()
                    self.cancel(sym, buys + locks)
                    with self.lock:
                        self.st["trig"].pop(sym, None)
                        self.st["slots"][sym] = {"margin": "0", "t": now, "low": "0", "had": True, "lock": True,
                                                 "born": t.get("since") or t.get("set", now)}
                        self.save()
                    if long_:
                        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": LONG,
                                                                "tpslMode": "Full", "trailingStop": "0"}, ("34040",))
                    self.say(f"🔒 {sym}: пробій хибний, замок: шорт {short['size']}" + (f", лонг {long_['size']}" if long_ else "") + ". Далі веде замок")
                elif long_:
                    tick = self.tick_of(sym)
                    if not t.get("had"):
                        t.update(had=True, since=now, entry=long_["avgPrice"])
                        self.save()
                        self.cancel(sym, buys)
                        self.say(f"🚀 {sym}: пробій, лонг {long_['size']} по {long_['avgPrice']}")
                    if not t.get("trl") and now - t.get("trl_try", 0) > 30:
                        t["trl_try"] = now
                        price = self.api.price(sym)
                        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": LONG, "tpslMode": "Full",
                                                                "trailingStop": str(q(price * BRK_TRAIL, tick, up=True))}, ("34040",))
                        t["trl"] = True
                        self.save()
                        self.say(f"{sym}: трейлінг {BRK_TRAIL * 100:.1f}% на лонг, тягну памп")
                    if not locks and now - t.get("chk", 0) >= 20:
                        t["chk"] = now
                        f = self.flow(sym)
                        if f and f[0] <= BRK_CVD and f[1] <= BRK_OI:       # пробой слабеет: CVD и OI падают — замок Sell на −5% от входа
                            lvl, price, size = q(Decimal(t["entry"]) * (1 - BRK_LOCK), tick), self.api.price(sym), long_["size"]
                            if price <= lvl:
                                self.order("k", sym, "Sell", size, SHORT)
                            else:
                                self.order("k", sym, "Sell", size, SHORT, triggerPrice=str(lvl), triggerDirection=2, triggerBy="LastPrice")
                            self.say(f"{sym}: CVD {f[0]:+.2f} і OI {f[1] * 100:+.2f}% падають — замок: Sell {size} на {lvl} ({BRK_LOCK * 100:.0f}% нижче входу)")
                elif t.get("had"):
                    self.cancel(sym, buys + locks)
                    self.forget("trig", sym, LOCK_COOL)
                    self.say(f"{sym}: лонг пробою закрито (трейлінг або вручну)")
                    if t.get("since"):
                        self.report(sym, t["since"])
                elif now - t.get("set", 0) > 30:                    # ще не спрацював: тримаємо тригер, поки монета у списку і рівень той самий
                    cand = scan.get(sym)
                    if not buys or (fresh and (not cand or abs(cand[0] / Decimal(t["level"]) - 1) > Decimal("0.004"))):
                        self.cancel(sym, buys)
                        self.forget("trig", sym)
            except (BybitError, KeyError, ValueError, ArithmeticError) as e:
                self.say(f"{sym}: {e}")
        armed = sum(1 for t in self.st["trig"].values() if not t.get("had"))
        held = sum(1 for t in self.st["trig"].values() if t.get("had"))
        opened = sum((Decimal(positions[s][LONG]["size"]) * Decimal(positions[s][LONG].get("avgPrice") or 0)
                      for s in self.st["trig"] if s in positions and LONG in positions[s]), Decimal(0))
        self.note = f"Пробій: тригери Buy стоять на {armed} монетах, відкрито лонгів {held}."
        if opened >= equity * BRK_EXPO:
            self.note += f" Ліміт: лонги на {opened:.0f} USDT з {equity * BRK_EXPO:.0f} ({BRK_EXPO}× рахунку), нові тригери не ставлю."
            return
        bad, placed = self.__dict__.setdefault("_brk_bad", {}), 0
        for sym, (level, ratio) in scan.items():
            if len(self.st["trig"]) + sum(1 for x in self.st["slots"].values() if not x.get("lock")) >= MAX_SLOTS or placed >= PER_STEP:
                break
            if sym in self.st["trig"] or sym in self.st["slots"] or sym in positions or sym in orders \
                    or self.st["cool"].get(sym, 0) > now or bad.get(sym, 0) > now:
                continue
            try:
                if self.brk_place(sym, level, available):
                    placed += 1
                    self.say(f"{sym}: тригер Buy на {level:.8g} (30-хв максимум), обсяг ×{ratio:.1f}")
            except BybitError as e:
                bad[sym] = now + 600
                self.say(f"{sym}: тригер не виставлено: {e}")

    def lock_data(self, sym):
        """Данные для графика замка: цена 1м, OI 5м, накопленный CVD по минутам + уровень сигнала разворота пампа."""
        c = self.__dict__.setdefault("_ld", {})
        if sym in c and time.time() - c[sym][0] < 15:
            return c[sym][1]
        ks = self.klines(sym, 60)                                  # новые свечи первыми
        pts = [[int(k[0]) // 1000, float(k[4])] for k in reversed(ks)]
        tr = self.pub._req("GET", "/v5/market/recent-trade", {"category": "linear", "symbol": sym, "limit": 1000}).get("list", [])
        oi = self.pub._req("GET", "/v5/market/open-interest", {"category": "linear", "symbol": sym, "intervalTime": "5min", "limit": 13}).get("list", [])
        oiv = [[int(r["timestamp"]) // 1000, float(r["openInterest"])] for r in reversed(oi)]
        by = {}
        for t in tr:
            m = int(float(t["time"]) // 60000) * 60
            by[m] = by.get(m, 0.0) + (float(t["size"]) if t.get("side") == "Buy" else -float(t["size"]))
        cum, cvd = 0.0, []
        for m in sorted(by):
            cum += by[m]
            cvd.append([m, round(cum, 6)])
        lvl, txt = 0, "падіння поки не видно"
        if len(ks) >= 10:
            peak, price = max(float(k[2]) for k in ks), float(ks[0][4])
            down = 1 - price / peak if peak else 0
            cut = (time.time() - 180) * 1000
            recent = [t for t in tr if float(t["time"]) >= cut]
            b = sum(float(t["size"]) for t in recent if t.get("side") == "Buy")
            sl = sum(float(t["size"]) for t in recent if t.get("side") == "Sell")
            cv = (b - sl) / (b + sl) if len(recent) >= 50 and b + sl > 0 else None
            doi = oiv[-1][1] / oiv[-4][1] - 1 if len(oiv) >= 4 and oiv[-4][1] else None
            falling = price < float(ks[3][4])
            c_ok, o_ok = cv is not None and cv <= float(EXIT_CVD), doi is not None and doi <= float(EXIT_OI)
            if down >= float(EXIT_DROP) and falling and c_ok and o_ok:
                lvl = 2
            elif down >= 0.007 and falling and cv is not None and cv <= -0.05 and doi is not None and doi <= -0.001:
                lvl = 1
            txt = (f"ціна {down * 100:.2f}% нижче піку години, CVD {cv:+.2f}" if cv is not None else f"ціна {down * 100:.2f}% нижче піку години, CVD н/д") + \
                  (f", OI {doi * 100:+.2f}%" if doi is not None else ", OI н/д")
        d = {"p": pts, "oi": oiv, "cvd": cvd, "sig": {"lvl": lvl, "txt": txt}}
        c[sym] = (time.time(), d)
        return d

    def lock_signal(self, sym):
        """Замок: следим за разворотом пампа и сообщаем человеку, где закрывать ногу вручную. Ничего сам не закрывает."""
        now = time.time()
        st = self.__dict__.setdefault("_sg", {})
        if now - st.get(sym, (0, 0))[0] < 20:
            return
        try:
            lvl = self.lock_data(sym)["sig"]
        except (BybitError, KeyError, ValueError, ArithmeticError, IndexError):
            return
        old = st.get(sym, (0, 0))[1]
        st[sym] = (now, lvl["lvl"])
        if lvl["lvl"] > old:
            self.say(f"{sym}: {'🔴 ПАДІННЯ ПІДТВЕРДЖЕНО — час закривати лонг-ногу' if lvl['lvl'] == 2 else '🟡 памп слабшає'} ({lvl['txt']})")

    def leg_stop(self, sym, slot, pos, idx):
        """От замка осталась одна сторона: один раз поставить на неё стоп. Чужой/передвинутый стоп не трогаем."""
        if slot.get("leg") or time.time() - slot.get("leg_try", 0) < 30:
            return
        slot["leg_try"] = time.time()
        name = "шорт" if idx == SHORT else "лонг"
        if Decimal(pos.get("stopLoss") or "0") > 0:
            slot["leg"] = True
            self.save()
            return self.say(f"{sym}: залишився {name} {pos['size']}, на ньому вже є стоп {pos['stopLoss']}, не міняю")
        price, tick = self.api.price(sym), self.tick_of(sym)
        liq = Decimal(pos.get("liqPrice") or "0")
        if idx == SHORT:
            stop = price * (1 + LEG_STOP)
            if 0 < liq * (1 - STEP) < stop:          # стоп обязан сработать раньше ликвидации
                stop = liq * (1 - STEP)
        else:
            stop = price * (1 - LEG_STOP)
            if liq * (1 + STEP) > stop:
                stop = liq * (1 + STEP)
        stop = q(stop, tick, up=idx == LONG)
        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": idx,
                                                "tpslMode": "Full", "stopLoss": str(stop), "slTriggerBy": "LastPrice",
                                                "slOrderType": "Market"}, ("34040",))
        slot["leg"] = True
        self.save()
        self.say(f"{sym}: стоп на ногу: залишився {name} {pos['size']}, стоп {stop} (ціна зараз {price})")

    def manage(self, sym, slot, orders, pos):
        mine = [o for o in orders if str(o.get("orderLinkId") or "").startswith(PREFIX)]
        sells = [o for o in mine if kind(o) == "ss1g"]
        takes = [o for o in mine if kind(o) == "ss1t"]
        anchors = [o for o in mine if kind(o) == "ss1a"]
        dcas = [o for o in mine if kind(o) == "ss1d"]
        short, long_ = pos.get(SHORT), pos.get(LONG)
        # настройку якоря поменяли: сетки без позиции переставить; у открытого шорта якорь только отодвигаем —
        # придвинутый мог бы сразу запереть его в замок
        if not long_ and slot.get("anchor") and slot.get("gap") != str(ANCHOR) \
                and (not short or ANCHOR > Decimal(slot.get("gap") or STEP)):
            old = Decimal(slot["anchor"]) / (1 + Decimal(slot.get("gap") or STEP))
            self.cancel(sym, anchors if short else sells + anchors + dcas)    # без позиции сетка встанет заново целиком
            slot.update(anchor=str(q(old * (1 + ANCHOR), self.tick_of(sym), up=True)), gap=str(ANCHOR))
            self.save()
            if not short:
                return
            anchors = []
        if slot.get("lock"):                         # замок держим и не трогаем: выходит из него только человек
            if short and long_:
                if slot.pop("leg", None):            # вторую сторону открыли снова — потом стоп поставим заново
                    self.save()
                if MODE == "ultra" and not slot.get("lt") and time.time() - slot.get("lt_try", 0) > 30:
                    slot["lt_try"] = time.time()                 # лонг-нога замка едет вверх за пампом на трейлинге
                    try:
                        price, tick = self.api.price(sym), self.tick_of(sym)
                        self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": LONG, "tpslMode": "Full",
                                                                "trailingStop": str(q(price * PUMP_TRAIL, tick, up=True))}, ("34040",))
                        slot["lt"] = True
                        self.save()
                        self.say(f"{sym}: на лонг {long_['size']} поставлено трейлінг {PUMP_TRAIL * 100:.1f}%, беру рух пампу")
                    except BybitError as e:
                        self.say(f"{sym}: трейлінг на лонг не виставлено: {e}")
                self.lock_signal(sym)
                if MODE in ("fast", "ultra", "brk") and not slot.get("exit"):
                    self.lock_exit(sym, slot, short, long_)
                return
            if short and not long_ and MODE == "ultra" and slot.get("lt") and not slot.get("exit"):
                slot["exit"] = True                              # лонг закрылся на развороте пампа — шорт едет вниз на трейлинге
                try:
                    price, tick = self.api.price(sym), self.tick_of(sym)
                    self.post("/v5/position/trading-stop", {"category": "linear", "symbol": sym, "positionIdx": SHORT, "tpslMode": "Full",
                                                            "trailingStop": str(q(price * TRAIL, tick, up=True))}, ("34040",))
                    self.say(f"{sym}: лонг закрито на розвороті, на шорт {short['size']} трейлінг {TRAIL * 100:.1f}%, беру падіння")
                except BybitError as e:
                    self.say(f"{sym}: трейлінг на шорт не виставлено: {e}")
                self.save()
            if short or long_:
                return self.leg_stop(sym, slot, short or long_, SHORT if short else LONG)
            return self.drop(sym, "замок закрито, місце вільне", cool=LOCK_COOL)
        if short and long_:                          # якорь сработал — замок
            self.cancel(sym, sells + takes + anchors + dcas)
            need = Decimal(short["size"]) - Decimal(long_["size"])
            if need > 0:
                self.order("a", sym, "Buy", need, LONG)
            slot.update(had=True, lock=True)
            self.save()
            sizes = f"шорт {short['size']}, лонг {max(Decimal(long_['size']), Decimal(short['size']))}"
            return self.say(f"🔒 {sym}: памп, якір спрацював: замок, {sizes}. Не чіпаю")
        if long_:                                    # шорта нет, остался один лонг: не закрываем, решает человек
            self.cancel(sym, mine)
            slot.update(had=True, lock=True)
            self.save()
            return self.say(f"⚠ {sym}: залишився тільки лонг {long_['size']}")
        if short:
            if not slot.get("had"):
                slot["had"] = True
                self.save()
            size = Decimal(short["size"])
            total = size * Decimal(short["avgPrice"]) + sum((worth(o) for o in sells), Decimal(0))
            for o in sorted(sells, key=lambda o: Decimal(o["price"]), reverse=True):
                if total <= POS * Decimal("1.02"):       # лишние Sell снимаем, чтобы позиция не росла выше лимита
                    break
                self.cancel(sym, [o])
                sells.remove(o)
                total -= worth(o)
            whole = size + sum((Decimal(o.get("leavesQty") or o["qty"]) for o in sells), Decimal(0))
            level = Decimal(slot["anchor"])
            liq = Decimal(short.get("liqPrice") or "0")
            if 0 < liq * (1 - STEP) < level:            # якорь обязан сработать раньше ликвидации шорта
                level = q(liq * (1 - STEP), self.tick_of(sym))
            if len(anchors) != 1 or Decimal(anchors[0]["qty"]) != whole \
                    or abs(Decimal(anchors[0]["triggerPrice"]) / level - 1) > Decimal("0.001"):
                self.cancel(sym, anchors)
                if self.api.price(sym) >= level:        # цена уже выше якоря — запираем сразу
                    self.cancel(sym, sells + takes + dcas)
                    self.order("a", sym, "Buy", size, LONG)     # на следующей проверке это замок
                    return self.say(f"{sym}: ціна вже вище якоря, купую лонг {size} по ринку")
                self.anchor(sym, whole, level)
                if level < Decimal(slot["anchor"]):
                    self.say(f"{sym}: якір ближче, {level}: перед ліквідацією шорта ({liq})")
            target = q(Decimal(short["avgPrice"]) * (1 - TP), self.tick_of(sym))
            if len(takes) == 1 and Decimal(takes[0]["price"]) == target and Decimal(takes[0]["qty"]) == size:
                return
            self.cancel(sym, takes)
            self.order("t", sym, "Buy", size, SHORT, target, reduce_only=True, tif="GTC")
            return self.say(f"{sym}: шорт {size}, тейк {target}, якір {level}")
        if slot.get("had"):
            return self.drop(sym, "позиція закрита (тейк, ліквідація або вручну)", cool=0)
        if sum((worth(o) for o in sells), Decimal(0)) > POS * Decimal("1.02"):
            return self.cancel(sym, sells + anchors + dcas)   # старая большая сетка: переставится меньшей
        if MODE == "ultra" and not short and not long_ and sells:        # защита от пампа: резкий рост цены — снимаем заявки, монету пропускаем
            pg = self.__dict__.setdefault("_pg", {})
            if time.time() - pg.get(sym, 0) >= 10:
                pg[sym] = time.time()
                try:
                    ks = self.klines(sym, 5)
                    lo = min(Decimal(k[3]) for k in ks)
                    if len(ks) >= 3 and (Decimal(ks[0][4]) / lo - 1) * 100 >= Decimal(str(PUMP_IMPULSE)):
                        self.cancel(sym, sells + anchors + dcas)
                        return self.drop(sym, f"захист від пампу: +{(Decimal(ks[0][4]) / lo - 1) * 100:.1f}% за 5 хв, заявки зняті", cool=PUMP_COOL)
                except (BybitError, ArithmeticError, ValueError, KeyError):
                    pass
        if TRIG and getattr(self, "expo_full", False) and not short and not long_:
            return self.cancel(sym, sells + anchors + dcas)        # ліміт позицій: нові входи зупинено
        if not sells:
            self.cancel(sym, anchors + dcas)
            try:
                return self.place_grid(sym, slot)
            except (BybitError, KeyError) as e:
                return self.drop(sym, f"сітку не виставлено: {e}")
        if time.time() - slot.get("t", 0) > IDLE_SEC:
            return self.drop(sym, "немає угод 15 хв — беру іншу монету")
        if self.api.price(sym) < Decimal(slot["low"]) * (1 - FIRST - FOLLOW):
            self.cancel(sym, sells + anchors + dcas)       # на следующей проверке сетка встанет у новой цены
            self.say(f"{sym}: ціна пішла вниз, переставляю сітку")

    def working(self):
        """Занятые рабочие места: замки своих мест не занимают."""
        return sum(1 for x in self.st["slots"].values() if not x.get("lock")) + len(self.st["trig"])

    def expo_check(self, positions, equity):
        """Быстрый режим: считаем реально открытые шорты; при превышении 5× счёта новые входы не допускаем
        (заявки без позиции снимаются), как только упало ниже 90% лимита — снова ставим."""
        if not TRIG:
            self.expo_full = False
            return
        opened = sum((Decimal(x[SHORT]["size"]) * Decimal(x[SHORT].get("avgPrice") or 0) for x in positions.values() if SHORT in x), Decimal(0))
        cap = equity * EXPO_X
        full = getattr(self, "expo_full", False)
        self.expo_full = opened >= cap if not full else opened >= cap * Decimal("0.9")
        if self.expo_full:
            self.note = (f"Ліміт позицій: відкрито шортів на {opened:.0f} USDT з {cap:.0f} ({EXPO_X}× рахунку). "
                         f"Нові входи зупинено, заявки без позиції зняті.")

    def fill_slots(self, orders, positions, budget, available):
        if TRIG and getattr(self, "expo_full", False):
            return
        used = sum((Decimal(x["margin"]) for x in self.st["slots"].values()), Decimal(0))
        now, placed = time.time(), 0
        short_of_money = 0
        if self.working() >= MAX_SLOTS:
            self.note = f"Усі {MAX_SLOTS} робочих місць зайняті, нові монети не беру. Замки місць не займають."
        for sym in self.candidates():
            if self.working() >= MAX_SLOTS or placed >= PER_STEP or not self.st["enabled"]:
                return
            if sym in self.st["slots"] or sym in self.st["trig"] or sym in positions or sym in orders \
                    or self.st["cool"].get(sym, 0) > now:
                continue                    # занято нами, другим ботом или вручную
            try:
                lev = Decimal(self.instruments()[sym]["leverageFilter"]["maxLeverage"])
                margin = need_margin(lev)
                if (not TRIG and used + margin > budget) or margin > available * Decimal("0.98"):
                    short_of_money += 1
                    self.note = (f"На частину монет не вистачає грошей: зайнято під маржу {used:.2f} з {budget:.2f} USDT "
                                 f"(90% рахунку), вільно на біржі {available:.2f}.")
                    continue
                if not self.plan(sym):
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
            used, available, placed = (used, available, placed + 1) if TRIG else (used + margin, available - margin, placed + 1)
        if not short_of_money and self.working() < MAX_SLOTS:
            self.note = "Вільні місця є, але зараз немає більше монет, що підходять (ліквідні, без пампу, не на паузі)."

    # ---------- триггеры пробоя убраны: остаются только якоря над шорт-сетками ----------
    def old_triggers(self, orders, positions):
        """Снять оставшиеся триггеры пробоя; уже открытые по ним позиции вести с трейлингом до закрытия."""
        cancelled = 0
        for sym, t in list(self.st["trig"].items()):
            armed = [o for o in orders.get(sym, []) if kind(o) == "ss1b"]
            long_ = positions.get(sym, {}).get(LONG)
            try:
                if long_:
                    if (not t.get("had") or Decimal(long_.get("trailingStop") or "0") == 0) \
                            and time.time() - t.get("set", 0) > 10:
                        t["had"] = True
                        self.save()
                        self.trail(sym, long_)
                elif t.get("had"):
                    self.forget("trig", sym, LOCK_COOL)
                    self.say(f"{sym}: лонг на пампі закрито (трейлінг або вручну)")
                    if t.get("since"):
                        self.report(sym, t["since"])
                elif not armed:
                    self.forget("trig", sym)
                elif cancelled < 2 * TRIG_BATCH:           # забудем на следующей проверке, если не успел сработать
                    cancelled += len(armed)
                    self.cancel(sym, armed)
            except BybitError as e:
                self.say(f"{sym}: {e}")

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
                self.st.update(day=today, day_equity=str(equity), locked=False, rebase=REBASE)
                self.save()
                self.say(f"новий день {today}: баланс {equity:.2f}, ліміт спрацює на {equity * (1 - DAY_LOSS):.2f} USDT")
            elif self.st.get("rebase") != REBASE and not self.st.get("locked") and equity > 0:
                old = Decimal(self.st["day_equity"])
                self.st.update(day_equity=str(equity), start_equity=str(equity), rebase=REBASE)
                self.save()
                self.say(f"ліміт перераховано після поповнення: старт {old:.2f} → {equity:.2f}, "
                         f"спрацює на {equity * (1 - DAY_LOSS):.2f} USDT")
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
            self.note = "Денний ліміт: торгівля заблокована, все знято і закрито."
            return
        orders = self.orders()              # сначала ордера, потом позиции: исполнение между запросами не потеряется
        positions = self.positions()
        equity, available = bal.get("_equity", Decimal(0)), bal.get("_margin", Decimal(0))
        if self.st["enabled"] and not self.st.get("start_equity"):
            self.st["start_equity"] = str(equity)
            self.save()
        if self.st["enabled"]:
            budget = self.budget = equity * USE
            self.expo_check(positions, equity)
            for sym, slot in list(self.st["slots"].items()):
                try:
                    self.manage(sym, slot, orders.get(sym, []), positions.get(sym, {}))
                except (BybitError, KeyError) as e:
                    self.say(f"{sym}: {e}")
            if MODE == "brk":
                self.brk_step(orders, positions, equity, available)
            else:
                self.fill_slots(orders, positions, budget, available)
                self.old_triggers(orders, positions)
            self.unhedge(orders, positions)
        else:
            self.note = "Бот вимкнений: нічого не відкриває. Натисніть «▶ SELL», щоб почати."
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
                rows.append({"symbol": sym, "text": "памп, лонг " + p["size"], "pnl": float(p.get("unrealisedPnl") or 0)})
        now = [self.describe(sym, slot, orders.get(sym, []), positions.get(sym, {})) for sym, slot in self.st["slots"].items()]
        for sym in self.st["trig"]:
            p = positions.get(sym, {}).get(LONG)
            if p:
                mark, dist = p.get("markPrice"), p.get("trailingStop")
                now.append({"symbol": sym, "title": "лонг на пампі, тягнеться трейлінгом", "pnl": float(p.get("unrealisedPnl") or 0),
                            "lines": [f"Куплено {p['size']} по {p['avgPrice']}" + (f", зараз ціна {mark}" if mark else ""),
                                      f"Трейлінг-стоп: вихід, коли ціна відкотиться від максимуму на {dist or '1%'}"]})
        self.view = {"equity": float(equity), "positions": rows, "now": now,
                     "available": float(available), "checked": int(time.time()),
                     "armed": 0 if MODE == "brk" else sum(1 for t in self.st["trig"].values() if not t.get("had"))}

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

    # ---------- перевірка на історії (тільки читає ціни) ----------
    def start_test(self):
        with self.lock:
            if self.test["running"]:
                return
            self.test.update(running=True, error="", progress="починаю")
        threading.Thread(target=self.run_test, daemon=True).start()

    def hours_report(self):
        """Один раз: у які години BTC частіше падає (в журнал Railway). На торгівлю не впливає."""
        path = os.path.join(DATA_DIR, "btc_hours.json")
        if os.path.exists(path):
            return
        try:
            r = backtest.btc_hours(self.pub)
            print(f"btc години: свічок {r['hours']}, усього падінь {r['all']['down']}%, середня зміна {r['all']['avg']}%", flush=True)
            for h in r["by"]:
                print(f"btc година {h['hour']:02d}: " + " | ".join(
                    f"{k} n={h[k]['n']} down={h[k]['down']} avg={h[k]['avg']}" for k in ("year", "last90", "older", "newer")), flush=True)
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(path, "w", encoding="utf-8") as f:
                json.dump(r, f)
        except Exception as e:
            print("btc години не вдалося:", e, flush=True)

    def run_test(self):
        params = {"pos": float(POS), "levels": LEVELS, "first": float(FIRST), "step": float(GRID),
                  "follow": float(FOLLOW), "idle": IDLE_SEC, "cooldown": COOLDOWN, "slots": MAX_SLOTS,
                  "pump_skip": PUMP_SKIP, "lock_cool": LOCK_COOL}
        try:
            result = backtest.run(self.pub, self.top(), params, lambda text: self.test.update(progress=text),
                                  now=(float(TP), float(ANCHOR)))
            result.update(now={"tp": float(TP), "gap": float(ANCHOR)}, pos=float(POS))
            for r in result["rows"]:            # в журнал сервера Railway
                print(f"перевірка {result['days']}д {result['coins']} монет: тейк {r['tp']:.1%} якір {r['gap']:.0%}: "
                      f"тейків {r['takes']} {r['take_sum']:+.2f}, замків {r['locks']} {-r['lock_sum']:+.2f}, "
                      f"відкриті {r['open_n']} {r['open_sum']:+.2f}, разом {r['total']:+.2f} "
                      f"(половини {r['first']:+.2f} / {r['second']:+.2f})", flush=True)
            for f in result["filters"]:
                print(f"фільтр {result['long_days']}д: {f['name']}: разом {f['total']:+.2f}, по тижнях "
                      + " / ".join(f"{x:+.2f}" for x in f["weeks"])
                      + f", тейків {f['takes']}, замків {f['locks']}, годин на добу {f['hours']}", flush=True)
            for f in result["sides"]:
                print(f"сторони {result['long_days']}д: {f['name']}: разом {f['total']:+.2f}, по тижнях "
                      + " / ".join(f"{x:+.2f}" for x in f["weeks"])
                      + f", тейків {f['takes']}, замків {f['locks']}", flush=True)
            self.test.update(result=result)
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(TEST_PATH, "w", encoding="utf-8") as f:
                json.dump(result, f)
        except Exception as e:
            print("перевірка не вдалася:", e, flush=True)
            self.test.update(error=str(e))
        finally:
            self.test.update(running=False, progress="")

    def status(self):
        eq, start = self.view["equity"], self.st.get("start_equity")
        day = self.st.get("day_equity")
        return {"note": self.note, "now": self.view.get("now", []), "checked": self.view.get("checked"),
                "available": self.view.get("available"), "day_start": float(day) if day else None,
                "locked": bool(self.st.get("locked")),
                "limit": float(Decimal(day) * (1 - DAY_LOSS)) if day else None,
                "enabled": self.st["enabled"], "slots": MAX_SLOTS, "mode": MODE, "first": float(FIRST * 100), "tp": float(TP * 100), "pos": int(POS), "pos_choices": list(POS_CHOICES),
                "closing": not self.st["enabled"] and bool(self.st["slots"] or self.st["trig"]),
                "equity": eq, "result": eq - float(start) if eq is not None and start else None,
                "positions": self.view["positions"], "armed": self.view["armed"],
                "error": self.error,
                "blocked": "Денний ліміт -80% спрацював. Торгівля заблокована до 00:00 UTC" if self.st.get("locked") else
                           "STOP_ALL=1 у змінних Railway" if STOP_ALL else
                           "немає ключів Bybit" if not (KEY and SECRET) else
                           "не задано APP_PASSWORD" if ON_SERVER and not APP_PASSWORD else ""}


# ---------- страница ----------
PAGE = """<!doctype html><html lang="uk"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>Шорт-бот</title><style>
body{margin:0;background:#0e1116;color:#e8eaed;font:16px/1.45 system-ui,sans-serif}
main{position:relative;max-width:640px;margin:0 auto;padding:20px 14px;text-align:center}
#b{width:100%;padding:28px 8px;font-size:28px;font-weight:700;border:0;border-radius:18px;color:#fff;background:#d93a49;cursor:pointer}
#b.on{background:#4a5160}#r{width:100%;margin-top:12px;padding:16px 8px;font-size:19px;font-weight:700;border:2px solid #e0a526;border-radius:14px;background:none;color:#e0a526;cursor:pointer}#b:disabled{opacity:.45}
.eq{font-size:34px;margin:18px 0 0}.mut{color:#8b93a1;font-size:13px}.err{color:#ff7b86}
.plus{color:#4cc38a}.minus{color:#ff7b86}
nav{display:flex;gap:6px;margin:16px 0 8px}nav button{flex:1;padding:11px 4px;border:1px solid #2c3340;border-radius:10px;background:none;color:#aab1bd;font-size:15px;cursor:pointer}
nav button.sel{background:#232b38;color:#fff}
.card{text-align:left;border:1px solid #232833;border-radius:12px;padding:10px 12px;margin:8px 0;font-size:13px;overflow-wrap:break-word}
.head{display:flex;justify-content:space-between;align-items:flex-start;gap:10px;font-size:15px}
.head b{min-width:0}.head span{flex:none;white-space:nowrap;font-variant-numeric:tabular-nums}
table{width:100%;border-collapse:collapse;font-size:13px;font-variant-numeric:tabular-nums;margin:8px 0}
td,th{border:1px solid #2c3340;padding:9px 1px;text-align:center;white-space:nowrap}th{color:#8b93a1;font-weight:400}
td.cur{outline:2px solid #e0a526;outline-offset:-2px}
#go{width:100%;padding:13px 8px;margin:6px 0;border:1px solid #2c3340;border-radius:10px;background:#232b38;color:#fff;font-size:15px;cursor:pointer}#go:disabled{opacity:.5}
h3{text-align:left;font-size:15px;margin:16px 0 4px}.why{color:#8b93a1;margin-top:4px}details{text-align:left;font-size:13px;color:#aab1bd;margin-top:10px}
</style></head><body><main>
<div style="text-align:right;margin:0 0 8px"><select id="mode" title="Режим" style="font-size:13px;padding:4px 6px;background:#232b38;color:#fff;border:1px solid #2c3340;border-radius:8px;max-width:130px"><option value="grid">Сітка</option><option value="fast">⚡ Скальпінг</option><option value="ultra">⚡⚡ Ультра-тейки</option><option value="brk">🚀 Пробій</option></select></div>
<button id="b" disabled>…</button>
<div id="pw" style="margin:6px 0"><label class="mut">Перша заявка на продаж: <select id="first" style="font-size:16px;padding:6px 8px;background:#232b38;color:#fff;border:1px solid #2c3340;border-radius:8px"><option value="0.5">+0.5%</option><option value="1">+1%</option><option value="2">+2%</option><option value="3">+3%</option></select></label><br><label class="mut">Тейк (нижче середньої): <select id="tp" style="font-size:16px;padding:6px 8px;background:#232b38;color:#fff;border:1px solid #2c3340;border-radius:8px"><option value="0.3">0.3%</option><option value="0.5">0.5%</option><option value="1">1%</option><option value="1.5">1.5%</option><option value="3">3%</option></select></label><br><label class="mut">Позиція на монету, USDT: <select id="pos" style="font-size:16px;padding:6px 8px;background:#232b38;color:#fff;border:1px solid #2c3340;border-radius:8px"></select></label></div>
<button id="r" hidden>🔓 Скинути ліміт і торгувати</button>
<p class="mut">До 20 монет · шорт-сітка з якорем (при пампі замок) · <b>можна втратити гроші</b></p>
<div class="eq" id="eq">—</div><div class="mut" id="res"></div><div class="mut" id="hr" style="margin-top:4px"></div><div id="mini" class="card" style="margin:10px 0;text-align:left" hidden></div><div class="mut" id="lim"></div><div id="sg"></div><p class="err" id="err" role="alert"></p>
<details><summary>Як працює бот</summary>
<p>1. Вибирає рухливі ліквідні монети, які зараз не пампляться, і ставить 4 лімітні продажі: перший на 3% вище ціни, наступні ще через 3%, 6% і 12% (разом до 50 USDT на монету, максимальне плече).</p>
<p>2. Коли продажі виконуються, відкривається шорт. Тейк на 3% нижче середньої ціни фіксує прибуток.</p>
<p>3. На 10% вище верхнього продажу стоїть якір. Якщо ціна дійшла до нього, купується лонг і виходить замок. Бот його не закриває, виходьте вручну. Якщо закриєте одну сторону, на другу бот поставить стоп 3% від ціни; замки стоять окремо і не займають 20 робочих місць, але гроші в них зайняті.</p>
<p>4. Якщо рахунок за добу впав на 50%, знімається і закривається все на рахунку, бот вимикається.</p>
</details>
<nav><button id="t-now" class="sel">Зараз</button><button id="t-log">Журнал</button><button id="t-pnl">Дохід</button><button id="t-hist">Угоди 24 год</button><button id="t-test">Перевірка</button></nav>
<section id="p-now"></section><section id="p-log" hidden></section><section id="p-pnl" hidden></section><section id="p-hist" hidden></section><section id="p-test" hidden></section>
</main><script>
const $=i=>document.getElementById(i);let S=null,tab="now";const OPEN=new Set(),LD={},PS={};
const el=(tag,text,cls)=>{const e=document.createElement(tag);if(text!==undefined)e.textContent=text;if(cls)e.className=cls;return e};
const sign=(v,d=2)=>(v>0?"+":"")+v.toFixed(d), tone=v=>v>0?"plus":v<0?"minus":"";
const when=t=>new Date(t*1000).toLocaleString("uk-UA",{day:"2-digit",month:"2-digit",hour:"2-digit",minute:"2-digit",second:"2-digit"});
function card(left,right,rcls,lines,why){const c=el("div",undefined,"card"),h=el("div",undefined,"head");
 h.append(el("b",left));if(right)h.append(el("span",right,rcls));c.append(h);
 for(const t of lines||[])c.append(el("div",t));if(why)c.append(el("div",why,"why"));return c}
function posUi(){const tp=$("tp");tp.disabled=S.enabled||S.closing;if(S.enabled||S.closing||!tp.dataset.touched)tp.value=String(S.tp);
 const f=$("first");f.disabled=S.enabled||S.closing;if(S.enabled||S.closing||!f.dataset.touched)f.value=String(S.first);
 const m=$("mode");m.disabled=S.enabled||S.closing;if(S.enabled||S.closing||!m.dataset.touched)m.value=S.mode;
 const sel=$("pos");if(!sel.options.length){S.pos_choices.forEach(v=>sel.append(new Option(v,v)));sel.dataset.touched=""}
 sel.disabled=S.enabled||S.closing;if(S.enabled||S.closing||!sel.dataset.touched)sel.value=S.pos}
function show(){posUi();const b=$("b");b.disabled=!!S.blocked||S.closing;b.className=S.enabled?"on":"";
 $("r").hidden=!S.locked;sigUi();
 b.textContent=S.closing?"ЗАКРИВАЮ…":S.enabled?"■ СТОП і закрити все":"▶ SELL";
 $("eq").textContent=S.equity==null?"—":S.equity.toFixed(2)+" USDT";
 $("res").textContent=[S.result==null?"":"з моменту запуску: "+sign(S.result)+" USDT",S.available==null?"":"вільно: "+S.available.toFixed(2)].filter(Boolean).join(" · ");
 $("lim").textContent=S.limit==null?"":"денний ліміт: старт доби "+S.day_start.toFixed(2)+", все зупиниться на "+S.limit.toFixed(2)+" USDT"+
   (S.equity>S.limit?" (залишилось "+(S.equity-S.limit).toFixed(2)+")":"");
 $("err").textContent=[S.blocked,S.error].filter(Boolean).join(" · ");
 const p=$("p-now");p.textContent="";
 if(S.note)p.append(card("Що відбувається","","",[S.note],S.checked?"остання перевірка біржі: "+when(S.checked):""));
 if(S.armed)p.append(card("Старі тригери","","",["знімаю, залишилось "+S.armed]));
 const add=c=>{const k=card(c.symbol+" · "+c.title,c.pnl?sign(c.pnl,3):"",tone(c.pnl),c.lines);
  if(c.lock){if(c.sig)k.style.borderColor=c.sig>1?"#ff7b86":"#e0a526";const o=OPEN.has(c.symbol),bt=el("button",(o?"▼ ":"▶ ")+"Графік: ціна, OI, CVD");bt.style.cssText="margin-top:8px;width:100%;padding:9px;border-radius:10px;border:1px solid #2a3142;background:#1a2030;color:#e6e9ef;font-size:15px";
   const bx=el("div");bt.onclick=()=>{if(OPEN.has(c.symbol))OPEN.delete(c.symbol);else OPEN.add(c.symbol);show()};k.append(bt,bx);if(o)lkLoad(c.symbol,bx)}
  p.append(k)};
 const work=S.now.filter(c=>!c.lock),locks=S.now.filter(c=>c.lock);
 if(S.now.length)p.append(el("h3","Робочі боти: "+work.length+" з "+S.slots));work.forEach(add);
 if(locks.length){const sum=locks.reduce((a,c)=>a+c.pnl,0);
  p.append(el("h3","🔒 Замки окремо: "+locks.length+" · разом "+sign(sum)+" USDT"));locks.forEach(add)}}
function lkSvg(d){const W=600,P=70,G=6,L=4,R=4,p=d.p;if(!p||p.length<3)return"";const t0=p[0][0],t1=p[p.length-1][0],X=t=>L+(t-t0)/((t1-t0)||1)*(W-L-R);
 const pan=(i,arr,col,name,zero)=>{if(!arr||arr.length<2)return"";const y0=i*(P+G),vs=arr.map(a=>a[1]);let hi=Math.max(...vs),lo=Math.min(...vs);if(zero){hi=Math.max(hi,0);lo=Math.min(lo,0)}if(hi-lo<1e-12){hi+=1;lo-=1}const Y=v=>y0+4+(hi-v)/(hi-lo)*(P-8);
  let s=`<rect x="0" y="${y0}" width="${W}" height="${P}" fill="#0e1117" rx="6"/>`;if(zero)s+=`<line x1="${L}" x2="${W-R}" y1="${Y(0)}" y2="${Y(0)}" stroke="#3a4152"/>`;
  s+=`<path d="${arr.map((a,k)=>(k?"L":"M")+X(Math.max(t0,a[0])).toFixed(1)+" "+Y(a[1]).toFixed(1)).join("")}" fill="none" stroke="${col}" stroke-width="1.8" stroke-linejoin="round"/>`;
  return s+`<text x="8" y="${y0+14}" fill="${col}" font-size="12">${name}</text>`};
 return `<svg viewBox="0 0 ${W} ${3*P+2*G}" style="width:100%;height:auto;display:block;margin-top:8px">${pan(0,p,"#e0a526","Ціна "+p[p.length-1][1],0)}${pan(1,d.oi,"#6aa8ff","Відкритий інтерес OI (5 хв)",0)}${pan(2,d.cvd,"#4cc38a","CVD накопичений (по хвилинах)",1)}</svg>`}
async function lkLoad(sym,box){const o=LD[sym];if(o&&o.d)box.innerHTML=lkSvg(o.d)+"<div class=mut>"+o.d.sig.txt+"</div>";
 if(o&&Date.now()-o.t<15000)return;LD[sym]={t:Date.now(),d:o&&o.d};try{const d=await get("/api/lock?s="+sym);LD[sym]={t:Date.now(),d:d};box.innerHTML=lkSvg(d)+"<div class=mut>"+d.sig.txt+"</div>"}catch(e){if(!o||!o.d)box.textContent="немає даних"}}
function beep(l){try{navigator.vibrate&&navigator.vibrate(l>1?[300,100,300,100,300]:[200])}catch(e){}try{const a=new (window.AudioContext||window.webkitAudioContext)(),n=l>1?3:1;for(let i=0;i<n;i++){const o=a.createOscillator(),g=a.createGain();o.frequency.value=l>1?880:520;o.connect(g);g.connect(a.destination);g.gain.value=.2;o.start(a.currentTime+i*.35);o.stop(a.currentTime+i*.35+.2)}}catch(e){}}
function sigUi(){const box=$("sg");box.textContent="";const hot=S.now.filter(c=>c.lock&&c.sig>0).sort((a,b)=>b.sig-a.sig);
 for(const c of hot){const k=card((c.sig>1?"🔴 ":"🟡 ")+c.symbol,c.sig>1?"ЗАКРИВАЙ ЛОНГ":"памп слабшає",c.sig>1?"minus":"mut",[c.sig>1?"Падіння підтверджене ціною, CVD і OI одразу. Час закрити лонг-ногу вручну.":"Памп втрачає силу, чекай підтвердження."]);k.style.borderColor=c.sig>1?"#ff7b86":"#e0a526";box.append(k)}
 let up=0;for(const c of S.now){if(!c.lock)continue;const o=PS[c.symbol]||0;if((c.sig||0)>o)up=Math.max(up,c.sig);PS[c.symbol]=c.sig||0}if(up)beep(up)}
async function get(u){const r=await fetch(u);const j=await r.json();if(!r.ok)throw new Error(j.error||r.status);return j}
async function poll(){try{S=await get("/api/status");show()}catch(e){$("err").textContent="немає звʼязку з сервером"}}

const hh=t=>new Date(t*1000).toLocaleTimeString("uk-UA",{hour:"2-digit",minute:"2-digit"});
function curveSvg(h){const W=600,H=220,L=46,R=8,T=14,B=22,now=h.now,t0=now-86400,pts=[[t0,0],...h.curve.filter(p=>p[0]>=t0)];
 const last=pts[pts.length-1][1];pts.push([now,last]);
 let lo=Math.min(0,...pts.map(p=>p[1])),hi=Math.max(0,...pts.map(p=>p[1]));if(hi-lo<1){hi+=.5;lo-=.5}
 const X=t=>L+(t-t0)/86400*(W-L-R),Y=v=>T+(hi-v)/(hi-lo)*(H-T-B),col=last>=0?"#4cc38a":"#ff7b86";
 let d="";pts.forEach((p,i)=>{d+=(i?"L":"M")+X(p[0]).toFixed(1)+" "+Y(p[1]).toFixed(1)});
 const area=d+"L"+X(now).toFixed(1)+" "+Y(0).toFixed(1)+"L"+X(t0).toFixed(1)+" "+Y(0).toFixed(1)+"Z";
 let g="";for(const v of [hi,0,lo])g+=`<line x1="${L}" x2="${W-R}" y1="${Y(v)}" y2="${Y(v)}" stroke="${v===0?"#6b7385":"#2c3340"}" stroke-dasharray="${v===0?"":"3 4"}"/><text x="${L-5}" y="${Y(v)+4}" text-anchor="end" fill="#8b93a1" font-size="11">${v.toFixed(Math.abs(hi-lo)<5?1:0)}</text>`;
 for(let k=0;k<=4;k++){const t=t0+k*21600;g+=`<text x="${X(t)}" y="${H-5}" text-anchor="${k?k===4?"end":"middle":"start"}" fill="#8b93a1" font-size="11">${hh(t)}</text>`}
 const dots=h.curve.length<=60?h.curve.filter(p=>p[0]>=t0).map(p=>`<circle cx="${X(p[0]).toFixed(1)}" cy="${Y(p[1]).toFixed(1)}" r="2" fill="${col}"/>`).join(""):"";
 return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${g}<path d="${area}" fill="${col}" fill-opacity=".14"/><path d="${d}" fill="none" stroke="${col}" stroke-width="2" stroke-linejoin="round"/>${dots}</svg>`}
function btcSvg(c,h){const W=600,H=190,L=46,R=8,T=14,B=22,now=h.now,t0=now-86400,cs=c.filter(k=>k[0]>=t0-300);if(!cs.length)return"";
 let hi=Math.max(...cs.map(k=>k[2])),lo=Math.min(...cs.map(k=>k[3]));if(hi-lo<1)hi=lo+1;const pd=(hi-lo)*.04;hi+=pd;lo-=pd;
 const X=t=>L+(t-t0)/86400*(W-L-R),Y=v=>T+(hi-v)/(hi-lo)*(H-T-B),bw=Math.max(1.2,(W-L-R)/288*.7);let g="";
 for(const v of [hi,(hi+lo)/2,lo])g+=`<line x1="${L}" x2="${W-R}" y1="${Y(v)}" y2="${Y(v)}" stroke="#2c3340" stroke-dasharray="3 4"/><text x="${L-5}" y="${Y(v)+4}" text-anchor="end" fill="#8b93a1" font-size="11">${v.toFixed(0)}</text>`;
 for(let k=0;k<=4;k++){const t=t0+k*21600;g+=`<text x="${X(t)}" y="${H-5}" text-anchor="${k?k===4?"end":"middle":"start"}" fill="#8b93a1" font-size="11">${hh(t)}</text>`}
 let b="";cs.forEach(k=>{const x=X(k[0]),up=k[4]>=k[1],col=up?"#4cc38a":"#ff7b86",y1=Y(Math.max(k[1],k[4])),y2=Y(Math.min(k[1],k[4]));
  b+=`<line x1="${x.toFixed(1)}" x2="${x.toFixed(1)}" y1="${Y(k[2]).toFixed(1)}" y2="${Y(k[3]).toFixed(1)}" stroke="${col}"/><rect x="${(x-bw/2).toFixed(1)}" y="${y1.toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1,y2-y1).toFixed(1)}" fill="${col}"/>`});
 return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${g}${b}</svg>`}
function barsSvg(h){const W=600,H=190,L=46,R=8,T=16,B=22,hs=h.hours,mx=Math.max(.5,...hs.map(x=>Math.abs(x.pnl)));
 const hi=Math.max(0,...hs.map(x=>x.pnl),.3),lo=Math.min(0,...hs.map(x=>x.pnl)),Y=v=>T+(hi-v)/(hi-lo)*(H-T-B),bw=(W-L-R)/24;
 let g=`<line x1="${L}" x2="${W-R}" y1="${Y(0)}" y2="${Y(0)}" stroke="#6b7385"/><text x="${L-5}" y="${Y(hi)+4}" text-anchor="end" fill="#8b93a1" font-size="11">${hi.toFixed(1)}</text><text x="${L-5}" y="${Y(0)+4}" text-anchor="end" fill="#8b93a1" font-size="11">0</text>`;
 if(lo<0)g+=`<text x="${L-5}" y="${Y(lo)+4}" text-anchor="end" fill="#8b93a1" font-size="11">${lo.toFixed(1)}</text>`;
 hs.forEach((x,i)=>{const x0=L+i*bw+2,y1=Y(Math.max(0,x.pnl)),y2=Y(Math.min(0,x.pnl)),c=x.pnl>=0?"#4cc38a":"#ff7b86";
  g+=`<rect x="${x0}" y="${y1}" width="${bw-4}" height="${Math.max(1,y2-y1)}" rx="2" fill="${c}" fill-opacity="${i===23?1:.85}"/>`;
  if(Math.abs(x.pnl)>=.35*mx)g+=`<text x="${x0+(bw-4)/2}" y="${x.pnl>=0?y1-3:y2+11}" text-anchor="middle" fill="#cfd5df" font-size="9.5">${x.pnl>0?"+":""}${x.pnl.toFixed(1)}</text>`;
  if(i%3===0||i===23)g+=`<text x="${x0+(bw-4)/2}" y="${H-5}" text-anchor="middle" fill="#8b93a1" font-size="10">${new Date(x.t*1000).toLocaleTimeString("uk-UA",{hour:"2-digit"})}:00</text>`});
 return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${g}</svg>`}
async function showPnl(p,h){await loadBtc();p.textContent="";const total=h.plus+h.minus,hr=h.hour;
 p.append(card("За останню годину",sign(hr.pnl)+" USDT",tone(hr.pnl),["угод: "+hr.n]));
 p.append(card("За 24 години",sign(total)+" USDT",tone(total),["середнє за годину: "+sign(h.per_hour)+" USDT (за "+h.span_h.toFixed(1)+" год)","угод: "+h.count+", з прибутком: "+h.wins+" · комісії вже враховані"]));
 if(BTCD.length){const cb=el("div",undefined,"card");cb.append(el("div","Дохід і біткоїн разом","head"));cb.append(comboEl(h));p.append(cb)}
 const c1=el("div",undefined,"card");c1.append(el("div","Накопичений дохід за 24 год, USDT","head"));const d1=el("div");d1.innerHTML=curveSvg(h);c1.append(d1);
 c1.append(el("div","Кожен злам лінії вниз — збиткова угода, підйом — прибуткова.","why"));p.append(c1);
 const c2=el("div",undefined,"card");c2.append(el("div","Дохід по годинах, USDT (останній стовпчик — поточна година)","head"));const d2=el("div");d2.innerHTML=barsSvg(h);c2.append(d2);p.append(c2)}
let RNG=6,BTCD=[];
async function loadBtc(){try{BTCD=(await get("/api/btc")).c}catch(e){}}
function comboSvg(c,h,hrs){const W=600,H=230,L=46,R=50,T=14,B=22,now=h.now,t0=now-hrs*3600,cs=c.filter(k=>k[0]>=t0-300);if(cs.length<2)return"";
 let v0=0;for(const p of h.curve)if(p[0]<t0)v0=p[1];const inc=[[t0,0],...h.curve.filter(p=>p[0]>=t0).map(p=>[p[0],p[1]-v0])],last=inc[inc.length-1][1];inc.push([now,last]);
 let ih=Math.max(0,...inc.map(p=>p[1])),il=Math.min(0,...inc.map(p=>p[1]));if(ih-il<.5){ih+=.25;il-=.25}
 let bh=Math.max(...cs.map(k=>k[4])),bl=Math.min(...cs.map(k=>k[4]));if(bh-bl<1)bh=bl+1;const pd=(bh-bl)*.05;bh+=pd;bl-=pd;
 const X=t=>L+(t-t0)/(hrs*3600)*(W-L-R),YI=v=>T+(ih-v)/(ih-il)*(H-T-B),YB=v=>T+(bh-v)/(bh-bl)*(H-T-B),col=last>=0?"#4cc38a":"#ff7b86";
 let g=`<line x1="${L}" x2="${W-R}" y1="${YI(0)}" y2="${YI(0)}" stroke="#6b7385"/>`;
 for(const v of [ih,il])g+=`<text x="${L-5}" y="${YI(v)+4}" text-anchor="end" fill="${col}" font-size="11">${v.toFixed(1)}</text>`;
 g+=`<text x="${L-5}" y="${YI(0)+4}" text-anchor="end" fill="${col}" font-size="11">0</text>`;
 for(const v of [bh,bl])g+=`<text x="${W-R+5}" y="${YB(v)+4}" fill="#e0a526" font-size="11">${v.toFixed(0)}</text>`;
 for(let k=0;k<=4;k++){const t=t0+k*hrs*900;g+=`<text x="${X(t)}" y="${H-5}" text-anchor="${k?k===4?"end":"middle":"start"}" fill="#8b93a1" font-size="11">${hh(t)}</text>`;if(k&&k<4)g+=`<line x1="${X(t)}" x2="${X(t)}" y1="${T}" y2="${H-B}" stroke="#232833"/>`}
 const bp=cs.map((k,i)=>(i?"L":"M")+X(k[0]).toFixed(1)+" "+YB(k[4]).toFixed(1)).join(""),ip=inc.map((p,i)=>(i?"L":"M")+X(p[0]).toFixed(1)+" "+YI(p[1]).toFixed(1)).join("");
 return `<svg viewBox="0 0 ${W} ${H}" style="width:100%;height:auto;display:block">${g}<path d="${bp}" fill="none" stroke="#e0a526" stroke-width="1.6" stroke-linejoin="round"/><path d="${ip}" fill="none" stroke="${col}" stroke-width="2.4" stroke-linejoin="round"/></svg>`}
function corr(c,h,hrs){const t0=h.now-hrs*3600,cs=c.filter(k=>k[0]>=t0-300),at=t=>{let v=0;for(const p of h.curve){if(p[0]<=t)v=p[1];else break}return v},xs=[],ys=[];
 for(let i=6;i<cs.length;i+=6){xs.push((cs[i][4]/cs[i-6][4]-1)*100);ys.push(at(cs[i][0])-at(cs[i-6][0]))}
 if(xs.length<6)return null;const m=a=>a.reduce((s,v)=>s+v,0)/a.length,mx=m(xs),my=m(ys);let a=0,b=0,d=0;
 for(let i=0;i<xs.length;i++){a+=(xs[i]-mx)*(ys[i]-my);b+=(xs[i]-mx)**2;d+=(ys[i]-my)**2}return b&&d?a/Math.sqrt(b*d):null}
function comboEl(h){const w=el("div"),bar=el("div"),d=el("div"),info=el("div","","why");bar.style.cssText="display:flex;gap:6px;margin:4px 0 6px";
 function draw(){bar.textContent="";[3,6,12,24].forEach(n=>{const b=el("button",n+" год");b.style.cssText="flex:1;padding:6px;border:1px solid #2c3340;border-radius:8px;color:#fff;background:"+(n===RNG?"#3a4558":"#232b38");b.onclick=()=>{RNG=n;draw()};bar.append(b)});
  d.innerHTML=comboSvg(BTCD,h,RNG);const r=corr(BTCD,h,RNG);
  info.textContent="Жовта лінія — BTC (ціна справа), кольорова — ваш дохід за цей період (зліва, USDT)."+(r==null?"":" Звʼязок змін за 30 хв: "+(r>=0?"+":"")+r.toFixed(2)+(r<-.3?" — дохід росте, коли BTC падає":r>.3?" — дохід росте разом із BTC":" — звʼязку майже нема"))}
 draw();w.append(bar,d,info);return w}
async function hourLine(){try{const h=await get("/api/history");$("hr").textContent="за годину: "+sign(h.hour.pnl)+" USDT ("+h.hour.n+" угод) · за 24 год: "+sign(h.plus+h.minus)+" · середнє: "+sign(h.per_hour)+"/год";$("hr").className="mut "+tone(h.hour.pnl);
 await loadBtc();const m=$("mini");m.hidden=false;m.textContent="";const a=el("div","Дохід за 24 години, USDT: "+sign(h.plus+h.minus),"mut"),d1=el("div"),b=el("div","По годинах, USDT","mut"),d2=el("div");b.style.marginTop="8px";d1.innerHTML=curveSvg(h);d2.innerHTML=barsSvg(h);m.append(a,d1,b,d2);if(BTCD.length){const k=el("div","Дохід і біткоїн разом","mut");k.style.marginTop="8px";m.append(k,comboEl(h))}}catch(e){}}
const pct=v=>String(+(v*100).toFixed(1)).replace(".",",")+"%";
function showTest(p,j){p.textContent="";const go=el("button",j.running?"Рахую… "+j.progress:"Перерахувати на свіжих цінах (3–8 хв)");
 go.id="go";go.disabled=j.running;go.onclick=async()=>{go.disabled=true;await fetch("/api/backtest",{method:"POST",headers:{"Content-Type":"application/json"},body:"{}"});more()};p.append(go);
 if(j.error)p.append(el("p","не вдалося: "+j.error,"err"));
 const R=j.result;if(!R){p.append(el("p","Результатів ще немає.","mut"));return}
 const near=(a,b)=>Math.abs(a-b)<1e-9,find=(tp,gap)=>R.rows.find(r=>near(r.tp,tp)&&near(r.gap,gap)),isNow=r=>near(r.tp,R.now.tp)&&near(r.gap,R.now.gap);
 if(R.filters&&R.filters.length){p.append(el("h3","Коли не торгувати: "+R.long_days+" день, ваші налаштування"));
  for(const f of R.filters)p.append(card(f.name,sign(f.total),tone(f.total),["по тижнях: "+f.weeks.map(x=>sign(x,0)).join(" / "),
   "тейків: "+f.takes+", замків: "+f.locks+", торгує ~"+f.hours+" год на добу"]))}
 if(R.sides&&R.sides.length){p.append(el("h3","Шорт, лонг чи обидві сторони: "+R.long_days+" день"));
  for(const f of R.sides)p.append(card(f.name,sign(f.total),tone(f.total),["по тижнях: "+f.weeks.map(x=>sign(x,0)).join(" / "),
   "тейків: "+f.takes+", замків: "+f.locks]));
  p.append(el("p","Тільки перевірка: сам бот торгує лише шорт.","mut"))}
 p.append(el("h3","Підсумок за "+R.days+" днів, USDT"));
 const tb=el("table"),head=el("tr");head.append(el("th","якір\\\\тейк"));for(const tp of R.takes)head.append(el("th",pct(tp)));tb.append(head);
 for(const gap of R.gaps){const tr=el("tr");tr.append(el("th",pct(gap)));
  for(const tp of R.takes){const r=find(tp,gap);tr.append(el("td",sign(r.total,0),tone(r.total)+(isNow(r)?" cur":"")))}tb.append(tr)}
 p.append(tb);
 p.append(card("Як читати","","",["Жовта рамка: ваші теперішні налаштування.",
  "Підсумок = прибуток з тейків − мінус, замкнений у замках ± відкриті шорти.",
  R.coins+" монет, 20 місць по "+R.pos+" USDT, комісії враховані. Пораховано "+when(R.t)+"."],
  "Це минуле, а не обіцянка. З дальнім якорем один замок дуже дорогий (при 20% це понад 15 USDT на позицію 50), і денний ліміт чи ліквідація настали б раніше, ніж показує симуляція. Не враховано проковзування, фандинг і ваш ручний вихід із замків: кожен замок пораховано як зафіксований мінус, а монета через годину торгується знову. Гроші в симуляції не обмежені: на малому депозиті замки займуть маржу, і бот перестане брати нові монети."));
 p.append(el("h3","10 кращих варіантів і ваш теперішній"));
 for(const r of [...R.rows].sort((a,b)=>b.total-a.total).filter((r,i)=>i<10||isNow(r)))p.append(card("тейк "+pct(r.tp)+" · якір "+pct(r.gap)+(isNow(r)?" (зараз)":""),sign(r.total),tone(r.total),
  ["тейків: "+r.takes+" ("+sign(r.take_sum)+")","замків: "+r.locks+" ("+sign(-r.lock_sum)+")","відкритих шортів у кінці: "+r.open_n+" ("+sign(r.open_sum)+")",
   "перша половина тижня "+sign(r.first)+" · друга "+sign(r.second)]))}
async function more(){const name=tab;if(name==="now")return;const p=$("p-"+name);
 try{
  if(name==="test"){showTest(p,await get("/api/backtest"))}
  else if(name==="pnl"){showPnl(p,await get("/api/history"))}
  else if(name==="log"){const j=await get("/api/log");p.textContent="";
   if(!j.log.length)p.append(el("p","Записів ще немає. Журнал ведеться з цього оновлення; раніші угоди дивіться на вкладці «Угоди».","mut"));
   for(const l of j.log){const c=el("div",undefined,"card");c.append(el("div",when(l.t),"mut"),el("div",l.text));if(l.why)c.append(el("div",l.why,"why"));p.append(c)}}
  else{const h=await get("/api/history");p.textContent="";const total=h.plus+h.minus;
   p.append(card("Разом за 24 години",sign(total)+" USDT",tone(total),["закриттів: "+h.count+", з прибутком: "+h.wins,
     "прибуткові: "+sign(h.plus)+" · збиткові: "+sign(h.minus),"комісії (вже враховані): "+h.fees.toFixed(2)],
     "За даними Bybit по всьому рахунку, включно з іншими ботами та ручними угодами."));
   for(const t of h.trades)p.append(card(t.symbol+" · "+t.side,sign(t.pnl,3),tone(t.pnl),[when(t.t)+" · кількість "+t.qty,"вхід "+t.entry+" → вихід "+t.exit]))}
 }catch(e){p.textContent="";p.append(el("p","не вдалося завантажити: "+e.message,"err"))}}
const TABS=["now","log","pnl","hist","test"];for(const name of TABS)$("t-"+name).onclick=()=>{tab=name;for(const n of TABS){$("p-"+n).hidden=n!==name;$("t-"+n).className=n===name?"sel":""}more()};
$("b").onclick=async()=>{$("b").disabled=true;await fetch("/api/toggle",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({on:!S.enabled,pos:+$("pos").value,mode:$("mode").value,first:+$("first").value,tp:$("tp").value})});poll()};
$("r").onclick=async()=>{if(!confirm("Скинути денний ліміт і знову торгувати? Можна втратити ще 50% і більше."))return;
 await fetch("/api/reset",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({pos:+$("pos").value,mode:$("mode").value,first:+$("first").value,tp:$("tp").value})});poll()};
$("tp").onchange=()=>{$("tp").dataset.touched="1"};
$("first").onchange=()=>{$("first").dataset.touched="1"};
$("mode").onchange=()=>{$("mode").dataset.touched="1";const d={grid:["3","3"],fast:["3","1.5"],ultra:["0.5","0.3"],brk:["3","3"]}[$("mode").value];
 $("first").value=d[0];$("tp").value=d[1];$("first").dataset.touched="1";$("tp").dataset.touched="1"};
$("pos").onchange=()=>{$("pos").dataset.touched="1"};
poll();hourLine();setInterval(hourLine,30000);setInterval(poll,3000);setInterval(more,15000);setInterval(()=>{if(tab==="test"&&$("go")&&$("go").disabled)more()},3000);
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
        if self.path == "/api/log":
            with BOT.lock:
                return self._send(200, {"log": BOT.log[:500]})
        if self.path == "/api/backtest":
            return self._send(200, BOT.test)
        if self.path.startswith("/api/lock?s="):
            sym = self.path.split("=", 1)[1][:30]
            if sym not in BOT.st["slots"]:
                return self._send(404, {"error": "немає такої монети в замку"})
            try:
                return self._send(200, BOT.lock_data(sym))
            except Exception as e:
                return self._send(502, {"error": str(e)[:100]})
        if self.path == "/api/btc":
            try:
                return self._send(200, {"c": BOT.btc5()})
            except Exception as e:
                return self._send(502, {"error": str(e)[:100]})
        if self.path == "/api/history":
            try:
                return self._send(200, BOT.history())
            except BybitError as e:
                return self._send(502, {"error": str(e)})
        self._send(404, {"error": "not found"})

    def do_POST(self):
        if not self._auth_ok():
            return self._send(401, {"error": "auth"}, auth=True)
        if self.path not in ("/api/toggle", "/api/reset", "/api/backtest") or not (self.headers.get("Content-Type") or "").startswith("application/json"):
            return self._send(404, {"error": "not found"})
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n) or b"{}")
        on = body.get("on") is True
        if body.get("mode") in MODES and (on or self.path == "/api/reset"):
            BOT.set_mode(body["mode"])
        if str(body.get("tp")) in TP_CHOICES and (on or self.path == "/api/reset"):
            BOT.set_tp(body["tp"])
        if body.get("first") in FIRST_CHOICES and (on or self.path == "/api/reset"):
            BOT.set_first(body["first"])
        if isinstance(body.get("pos"), int) and (on or self.path == "/api/reset"):
            BOT.set_pos(body["pos"])
        if self.path == "/api/backtest":
            BOT.start_test()
            return self._send(200, BOT.test)
        if self.path == "/api/reset":
            BOT.reset_limit()
            return self._send(200, BOT.status())
        if on and BOT.status()["blocked"]:
            return self._send(403, {"error": BOT.status()["blocked"]})
        BOT.set_enabled(on)
        self._send(200, BOT.status())


def main():
    global BOT
    global POS, MODE, LEVELS, FIRST, TP, USE, MAX_SLOTS, PER_STEP, DCA, ANCHOR, TRIG
    BOT = ShortBot(Bybit(KEY, SECRET, NETWORK, "linear"))
    if BOT.st.get("mode") in MODES:
        MODE = BOT.st["mode"]
        LEVELS, FIRST, TP, USE, MAX_SLOTS, PER_STEP, DCA, ANCHOR, TRIG = MODES[MODE]
    if BOT.st.get("first") in FIRST_CHOICES:
        FIRST = Decimal(str(BOT.st["first"])) / 100
    if BOT.st.get("tp") in TP_CHOICES:
        TP = Decimal(BOT.st["tp"]) / 100
    if BOT.st.get("pos") in POS_CHOICES:
        POS = Decimal(BOT.st["pos"])
    if STOP_ALL:
        BOT.set_enabled(False)
    if KEY and SECRET:
        threading.Thread(target=BOT.run, daemon=True).start()
    if ON_SERVER and not BOT.test["result"]:               # перший раз порахувати самому
        threading.Timer(30, BOT.start_test).start()
    if ON_SERVER:
        threading.Timer(10, BOT.hours_report).start()
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))   # ордера и тейки остаются на бирже
    print(f"шорт-бот: порт {PORT}, увімкнено: {BOT.st['enabled']}", flush=True)
    ThreadingHTTPServer(("0.0.0.0" if ON_SERVER else "127.0.0.1", PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
