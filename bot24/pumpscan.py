"""Памп-сканер: шукає монети Bybit, де на 5-хвилинних свічках з'явився різкий імпульс вгору
з великим сплеском обсягу після спокійного відрізка (приклад: вертикальна зелена свічка після плоскої години).

Ордерів не ставить і торгівлі бота не зачіпає: читає тільки публічні ціни. Показує кандидатів
на ПОКУПКУ (лонг) і веде облік: що зробила ціна через 15/30/60 хв після кожного сигналу,
щоб правила можна було перевірити на реальних даних, а не на словах."""
import json
import os
import threading
import time
import uuid
from collections import deque
from decimal import Decimal, ROUND_DOWN, ROUND_UP

TF = "5"                      # таймфрейм свічок, хвилин
PERIOD = 30                   # секунд між скануваннями
MIN_TURNOVER = 300_000        # мінімальний обіг за 24 год, USDT (щоб не ловити мертві монети)
PRE_HOUR = 0.03               # кандидат, якщо ціна за годину виросла хоча б на 3%...
PRE_SNAP = 0.02               # ...або за ~10 хв за нашими знімками хоча б на 2%
MAX_KLINES = 25               # скільки кандидатів перевіряємо свічками за один прохід
COOLDOWN = 3600               # одну монету не сигналимо частіше разу на годину
KEEP = 200                    # скільки сигналів лишаємо в історії
CHECKS = (15, 30, 60)         # через скільки хвилин міряємо результат сигналу

RULES = {
    "imp_min": 0.04,          # ріст за останню або дві свічки, не менше 4%
    "imp_max": 0.20,          # більше 20% — уже пізно, не наздоганяємо
    "vol_x": 6.0,             # обіг свічки не менше ніж у 6 разів вище середнього
    "vol_n": 20,              # середнє беремо за 20 свічок до імпульсу
    "break_n": 24,            # закриття вище максимуму за останні 24 свічки (2 години)
    "quiet_n": 12,            # перед імпульсом 12 свічок (1 година) були спокійними...
    "quiet_max": 0.08,        # ...розмах від мінімуму до максимуму не більше 8%
    "close_pos": 0.6,         # закриття у верхніх 40% діапазону свічки (не відкат)
    "max_ext": 0.35,          # від мінімуму за 2 години не більше +35%
    "stop_pad": 0.002,        # стоп трохи нижче низу імпульсу
}


def mean(a):
    return sum(a) / len(a) if a else 0.0


def evaluate(c, r=RULES):
    """c: свічки від старої до нової, кожна (ts, open, high, low, close, turnover); остання — поточна.
    Повертає (сигнал або None, причина відмови)."""
    need = r["break_n"] + 3
    if len(c) < need:
        return None, "мало свічок"
    cur, prev = c[-1], c[-2]
    o, h, lo, cl = cur[1], cur[2], cur[3], cur[4]
    imp = max(cl / o - 1, cl / prev[1] - 1)               # остання свічка або дві останні
    if imp < r["imp_min"]:
        return None, "імпульс малий (%.1f%%)" % (imp * 100)
    if imp > r["imp_max"]:
        return None, "уже пізно (+%.0f%%)" % (imp * 100)
    base = [x[5] for x in c[-2 - r["vol_n"]:-2]]
    avg = mean(base)
    if avg <= 0:
        return None, "немає обсягу"
    vx = max(cur[5], prev[5]) / avg
    if vx < r["vol_x"]:
        return None, "обсяг ×%.1f замало" % vx
    old = c[-2 - r["break_n"]:-2]
    top = max(x[2] for x in old)
    if cl <= top:
        return None, "не пробив максимум 2 год"
    quiet = c[-2 - r["quiet_n"]:-2]
    rng = max(x[2] for x in quiet) / min(x[3] for x in quiet) - 1
    if rng > r["quiet_max"]:
        return None, "перед цим не було тиші (%.0f%%)" % (rng * 100)
    pos = (cl - lo) / (h - lo) if h > lo else 0.0
    if pos < r["close_pos"]:
        return None, "відкат від піку свічки"
    ext = cl / min(x[3] for x in c[-r["break_n"]:]) - 1
    if ext > r["max_ext"]:
        return None, "уже виросла на %.0f%% за 2 год" % (ext * 100)
    stop = min(prev[3], lo) * (1 - r["stop_pad"])
    return {"price": cl, "imp": imp * 100, "vol_x": vx, "brk": (cl / top - 1) * 100,
            "stop": stop, "risk": (cl / stop - 1) * 100, "quiet": rng * 100, "ext": ext * 100}, ""


def q(x, step, up=False):
    return (Decimal(x) / step).to_integral_value(rounding=ROUND_UP if up else ROUND_DOWN) * step


class AutoBuy:
    """Автопокупка тригерами. За замовчуванням ВИМКНЕНА: вмикається кнопкою на вкладці «Памп».

    На максимум ліквідних монет заздалегідь стоїть умовний ордер: Buy по ринку, коли ціна піднялась на TRIG_PCT
    вище за теперішню (тригер за останньою ціною). Біржа купує сама, без нашого запиту. Стопа немає.
    Щойно позиція з'явилась, ставимо трейлінг-стоп (активація на +10% від входу) і один добор на ту саму суму,
    якщо ціна впаде на 10%. Тригер, від якого ціна відійшла більше ніж на REARM_DRIFT%, переставляється. Умовний ордер маржі не
    займає, її перевіряють лише коли він спрацьовує, тож рахунок обмежує, скільки позицій відкриється одночасно.
    Чужі ордери і позиції (бот, вручну) не чіпаємо: наші ордери мають orderLinkId, що починається з «pump»."""
    SIZE = Decimal("25")          # розмір позиції, USDT (із плечем)
    LEV = 5                       # плече
    MAX_ARMED = 150               # скільки монет тримаємо під тригером (знижується само, якщо біржа відмовляє)
    TRIG_PCT = Decimal("4.0")     # тригер над ціною, %
    DCA_DROP = Decimal("10.0")    # один добор на SIZE USDT, якщо ціна впала на 10% від входу (стопа немає)
    ACT_PCT = Decimal("10.0")     # від входу +10%: «тейк»-рівень, на якому вмикається трейлінг (замість фіксованого тейку)
    TRAIL_PCT = Decimal("3.0")    # трейлінг-стоп іде за піком на відстані 3% від входу
    REARM_DRIFT = 1.0             # переставляємо тригер, коли ціна відійшла від бази на 1% і більше
    QUIET_1H = 0.03               # беремо монети, що за годину рухались не більше ніж на 3%
    MIN_TURNOVER = 500_000        # обіг за 24 год, USDT
    PER_CYCLE = 25                # не більше стільки нових/оновлених ордерів за прохід (не гальмуємо бота)
    SYNC = 20                     # як часто звіряємось з біржею, сек
    MAX_OPEN = 3                  # одночасно відкритих автопозицій; досягли — усі тригери знімаємо
    MAX_DAY = 10                  # спрацювань за добу (UTC)
    DAY_STOP = -5.0               # збиток за добу, після якого пауза до кінця доби, USDT
    HOLD_MIN = 240                # хвилин, після яких позицію все одно закриваємо по ринку (страховка)
    COOL = 1800                   # після спрацювання монету не озброюємо 30 хв
    MIN_FREE = 8.0                # вільної маржі менше — тригери не тримаємо, USDT

    def __init__(self, api, instruments, say, held, state, blocked=lambda: False):
        self.api, self.instruments, self.say, self.held, self.blocked = api, instruments, say, held, blocked
        self.st = state
        for k, v in (("on", False), ("armed", {}), ("open", {}), ("day", ""), ("day_n", 0), ("day_pnl", 0.0),
                     ("trades", []), ("tries", []), ("lev", []), ("cool", {})):
            self.st.setdefault(k, v)
        self.lock = threading.Lock()          # стан для статусу
        self.work = threading.Lock()          # одна операція з біржею за раз
        self.cap = self.MAX_ARMED
        self.bad = {}                         # монета: до якого часу пропускаємо після помилки біржі
        self.synced = 0

    # ---------- керування ----------
    def set_on(self, v):
        with self.lock:
            self.st["on"] = bool(v)
        self.say("🚀 автопокупка тригерами: " + ("УВІМКНЕНО, до %d монет, %s USDT на позицію" % (self.MAX_ARMED, self.SIZE) if v else "вимкнено, знімаю тригери"))
        if not v:
            threading.Thread(target=self.disarm_all, daemon=True).start()

    def _today(self):
        d = time.strftime("%Y-%m-%d", time.gmtime())
        if self.st["day"] != d:
            self.st.update(day=d, day_n=0, day_pnl=0.0)

    def _try(self, sym, text):
        with self.lock:
            self.st["tries"] = ([{"t": int(time.time()), "sym": sym, "text": text}] + self.st["tries"])[:15]
        self.say("🚀 %s: %s" % (sym, text))
        return text

    # ---------- біржа ----------
    def _pages(self, path, params):
        out, cursor = [], ""
        while True:
            p = dict(params, limit=200 if "position" in path else 50)
            if cursor:
                p["cursor"] = cursor
            r = self.api._req("GET", path, p, True)
            out += r.get("list", [])
            cursor = r.get("nextPageCursor") or ""
            if not cursor or not r.get("list"):
                return out

    def _state(self):
        """Позиції і ордери всього рахунку: (позиції, наші тригери входу, монети з чужими ордерами, наші добори)."""
        pos = {p["symbol"]: p for p in self._pages("/v5/position/list", {"category": "linear", "settleCoin": "USDT"})
               if Decimal(p.get("size") or "0") > 0}
        mine, other, dca = {}, set(), {}
        for o in self._pages("/v5/order/realtime", {"category": "linear", "settleCoin": "USDT"}):
            link = str(o.get("orderLinkId") or "")
            if link.startswith("pumpDCA"):
                if o.get("orderStatus") in ("Untriggered", "New"):
                    dca[o["symbol"]] = o
            elif link.startswith("pump"):
                if o.get("orderStatus") in ("Untriggered", "New"):
                    mine[o["symbol"]] = o
            else:
                other.add(o["symbol"])
        return pos, mine, other, dca

    def _cancel(self, sym, oid):
        try:
            self.api._req("POST", "/v5/order/cancel", {"category": "linear", "symbol": sym, "orderId": oid}, True)
        except Exception as e:
            if "110001" not in str(e) and "not exist" not in str(e).lower():     # «ордера вже немає» — нормально
                raise

    def disarm_all(self):
        """Зняти всі НАШІ тригери (за orderLinkId), чужі ордери не чіпаємо."""
        with self.work:
            n = 0
            try:
                _, mine, _, dca = self._state()
                for sym, o in list(mine.items()) + list(dca.items()):
                    self._cancel(sym, o["orderId"])
                    n += 1
            except Exception as e:
                self.say("🚀 не вдалося зняти тригери: %s" % str(e)[:120])
                return
            with self.lock:
                self.st["armed"] = {}
            self.say("🚀 тригери зняті: %d" % n)

    # ---------- ордер ----------
    def _plan(self, sym, last, inst):
        lot, tick = inst["lotSizeFilter"], Decimal(inst["priceFilter"]["tickSize"])
        step, minq = Decimal(lot["qtyStep"]), Decimal(lot.get("minOrderQty") or "0")
        minnot = Decimal(lot.get("minNotionalValue") or "5")
        trig = q(last * (1 + self.TRIG_PCT / 100), tick, up=True)
        if trig <= last:
            return None
        qty = q(self.SIZE / trig, step)
        if qty < minq or qty * trig < minnot:
            qty = max(minq, q(minnot / trig, step, up=True))
            if qty * trig > self.SIZE * Decimal("1.5"):
                return None                                  # мінімальний лот надто дорогий
        return trig, qty

    def _arm(self, sym, last, inst):
        plan = self._plan(sym, last, inst)
        if not plan:
            self.bad[sym] = time.time() + 6 * 3600
            return False
        trig, qty = plan
        if sym not in self.st["lev"]:
            lev = min(Decimal(self.LEV), Decimal(inst["leverageFilter"]["maxLeverage"]))
            try:
                self.api._req("POST", "/v5/position/set-leverage", {"category": "linear", "symbol": sym,
                              "buyLeverage": format(lev, "f"), "sellLeverage": format(lev, "f")}, True)
            except Exception as e:
                if "110043" not in str(e):
                    raise
            self.st["lev"] = (self.st["lev"] + [sym])[-600:]
        body = {"category": "linear", "symbol": sym, "side": "Buy", "orderType": "Market", "qty": str(qty),
                "triggerPrice": str(trig), "triggerDirection": 1, "triggerBy": "LastPrice", "positionIdx": 0,
                "orderLinkId": "pump" + uuid.uuid4().hex[:20]}
        r = self.api._req("POST", "/v5/order/create", body, True)
        with self.lock:
            self.st["armed"][sym] = {"oid": r.get("orderId", ""), "base": float(last), "trig": str(trig), "t": int(time.time())}
        return True

    def _rearm(self, sym, last, inst, oid):
        plan = self._plan(sym, last, inst)
        if not plan:
            self._cancel(sym, oid)
            with self.lock:
                self.st["armed"].pop(sym, None)
            return False
        trig, qty = plan
        self.api._req("POST", "/v5/order/amend", {"category": "linear", "symbol": sym, "orderId": oid, "qty": str(qty),
                      "triggerPrice": str(trig)}, True)
        with self.lock:
            self.st["armed"][sym].update(base=float(last), trig=str(trig), t=int(time.time()))
        return True

    # ---------- головний прохід ----------
    def tick(self, tickers, now):
        """Викликається сканером після кожного перегляду тикерів."""
        if not self.st["on"] and not self.st["armed"] and not self.st["open"]:
            return
        if not self.work.acquire(blocking=False):
            return
        try:
            self._tick(tickers, now)
        except Exception as e:
            self.say("🚀 помилка проходу автопокупки: %s" % str(e)[:150])
        finally:
            self.work.release()

    def _tick(self, tickers, now):
        self._today()
        if now - self.synced < self.SYNC and self.st["on"]:
            return
        self.synced = now
        pos, mine, other, dca = self._state()
        if self.st.get("v") != 3:                                 # старі тригери мали стоп/тейк: знімаємо, поставимо заново без них
            for sym, o in mine.items():
                self._cancel(sym, o["orderId"])
            mine = {}
            with self.lock:
                self.st["armed"], self.st["v"] = {}, 3
        for sym, o in dca.items():                                # добір без позиції: скасовуємо, щоб він не відкрив нову
            if sym not in pos:
                self._cancel(sym, o["orderId"])
        # 1. що спрацювало: тригера немає, а позиція є
        for sym in list(self.st["armed"]):
            if sym not in mine:
                p = pos.get(sym)
                with self.lock:
                    self.st["armed"].pop(sym, None)
                if p and p.get("side") == "Buy":
                    self._opened(sym, p, now)
        for sym, o in mine.items():                               # тригери, яких ми не пам'ятаємо (після збою стану)
            if sym not in self.st["armed"]:
                with self.lock:
                    self.st["armed"][sym] = {"oid": o["orderId"], "base": 0.0, "trig": o.get("triggerPrice", ""), "t": int(now)}
        self._manage(pos, now, dca)
        # 2. ліміти
        stop = None
        if not self.st["on"]:
            stop = "вимкнено"
        elif self.blocked():
            stop = "бот зупинено (STOP_ALL)"
        elif self.st["day_pnl"] <= self.DAY_STOP:
            stop = "збиток за добу %.2f USDT, пауза до кінця доби" % self.st["day_pnl"]
        elif len(self.st["open"]) >= self.MAX_OPEN:
            stop = "вже відкрито %d автопозицій" % len(self.st["open"])
        elif self.st["day_n"] >= self.MAX_DAY:
            stop = "за добу вже %d спрацювань" % self.st["day_n"]
        else:
            try:
                if float(self.api.balances().get("_margin") or 0) < self.MIN_FREE:
                    stop = "вільної маржі менше %.0f USDT" % self.MIN_FREE
            except Exception:
                pass
        if stop:
            if mine:
                self.say("🚀 тригери знімаю: %s" % stop)
                for sym, o in mine.items():
                    self._cancel(sym, o["orderId"])
                with self.lock:
                    self.st["armed"] = {}
            return
        # 3. кого озброювати
        inst, held = self.instruments(), set(self.held())
        want = []
        for t in tickers:
            sym = t.get("symbol", "")
            try:
                last, h1 = float(t["lastPrice"]), float(t.get("prevPrice1h") or 0)
                if (sym in inst and sym not in held and sym not in pos and sym not in other
                        and float(t.get("turnover24h") or 0) >= self.MIN_TURNOVER and last > 0 and h1 > 0
                        and abs(last / h1 - 1) <= self.QUIET_1H
                        and self.st["cool"].get(sym, 0) < now and self.bad.get(sym, 0) < now):
                    want.append((float(t["turnover24h"]), sym, Decimal(t["lastPrice"])))
            except (ValueError, KeyError):
                pass
        want.sort(reverse=True)
        want = want[:self.cap]
        keep = {sym for _, sym, _ in want}
        px = {sym: last for _, sym, last in want}
        placed = moved = cancelled = errors = 0
        for sym, o in list(mine.items()):                           # монета вибула зі списку (рух, обіг, позиція, бот): знімаємо
            if sym not in keep:
                try:
                    self._cancel(sym, o["orderId"])
                    cancelled += 1
                    with self.lock:
                        self.st["armed"].pop(sym, None)
                except Exception:
                    errors += 1
        budget = self.PER_CYCLE
        for _, sym, last in want:
            if budget <= 0:
                break
            a = self.st["armed"].get(sym)
            try:
                if a and sym in mine:
                    base = a.get("base") or 0
                    if base <= 0 or abs(float(last) / base - 1) * 100 >= self.REARM_DRIFT:
                        budget -= 1
                        moved += self._rearm(sym, last, inst[sym], mine[sym]["orderId"])
                elif len(self.st["armed"]) < self.cap:
                    budget -= 1
                    placed += self._arm(sym, last, inst[sym])
            except Exception as e:
                errors += 1
                self.bad[sym] = now + 1800
                if "110009" in str(e) or "number of stop orders" in str(e).lower() or "maximum allowable" in str(e).lower():
                    self.cap = max(1, len(self.st["armed"]))
                    self.say("🚀 біржа більше не приймає умовні ордери: ліміт тригерів тепер %d (%s)" % (self.cap, str(e)[:80]))
                    break
                if errors <= 3:
                    self.say("🚀 %s: тригер не виставлено: %s" % (sym, str(e)[:100]))
        if placed or moved or cancelled:
            self.say("🚀 тригери: нових %d, переставлено %d, знято %d; на біржі %d з %d" % (placed, moved, cancelled, len(self.st["armed"]), len(keep)))

    def _protect(self, sym, p):
        """Стопа немає (так задумано). Фіксованого тейку теж: вмикаємо трейлінг-стоп, який активується на +ACT_PCT% від
        середньої ціни входу і далі йде за піком на TRAIL_PCT%. Якщо до позиції прикріпився старий стоп/тейк, знімаємо їх."""
        tick = Decimal(self.instruments()[sym]["priceFilter"]["tickSize"])
        entry = Decimal(p["avgPrice"])
        mark = Decimal(p.get("markPrice") or entry)
        act = q(entry * (1 + self.ACT_PCT / 100), tick, up=True)
        dist = max(q(entry * self.TRAIL_PCT / 100, tick, up=True), tick)
        base = {"category": "linear", "symbol": sym, "positionIdx": 0, "tpslMode": "Full", "stopLoss": "0"}
        trail = dict(base, takeProfit="0", trailingStop=str(dist), activePrice=str(act))
        if mark >= act:
            del trail["activePrice"]                     # ціна вже вище +10%: трейлінг вмикається одразу
        try:
            self.api._req("POST", "/v5/position/trading-stop", trail, True)
            return "без стопу, трейлінг %s від піку вмикається на %s від середньої %s" % (dist, "зараз" if mark >= act else act, entry)
        except Exception as e:
            err = str(e)[:80]
        try:                                             # біржа не прийняла трейлінг: фіксований тейк +10%
            self.api._req("POST", "/v5/position/trading-stop", dict(base, takeProfit=str(act), tpTriggerBy="MarkPrice"), True)
            return "трейлінг не прийнято (%s), без стопу, фіксований тейк %s" % (err, act)
        except Exception:
            return "ТРЕЙЛІНГ І ТЕЙК НЕ ВИСТАВЛЕНО (%s): позиція без жодного виходу" % err

    def _dca(self, sym, p):
        """Один добор на SIZE USDT: умовний Buy по ринку, коли ціна впаде на DCA_DROP% від входу. Стоїть на біржі."""
        inst = self.instruments()[sym]
        lot, tick = inst["lotSizeFilter"], Decimal(inst["priceFilter"]["tickSize"])
        step, minq = Decimal(lot["qtyStep"]), Decimal(lot.get("minOrderQty") or "0")
        minnot = Decimal(lot.get("minNotionalValue") or "5")
        trig = q(Decimal(p["avgPrice"]) * (1 - self.DCA_DROP / 100), tick)
        if trig <= 0:
            return "добір не виставлено: ціна тригера нульова"
        qty = q(self.SIZE / trig, step)
        if qty < minq or qty * trig < minnot:
            qty = max(minq, q(minnot / trig, step, up=True))
            if qty * trig > self.SIZE * Decimal("1.5"):
                return "добір не виставлено: мінімальний лот надто дорогий"
        try:
            self.api._req("POST", "/v5/order/create", {"category": "linear", "symbol": sym, "side": "Buy", "orderType": "Market",
                          "qty": str(qty), "triggerPrice": str(trig), "triggerDirection": 2, "triggerBy": "LastPrice",
                          "positionIdx": 0, "orderLinkId": "pumpDCA" + uuid.uuid4().hex[:16]}, True)
        except Exception as e:
            return "добір не виставлено: %s" % str(e)[:80]
        return "добір %s USDT на %s (−%s%%)" % (self.SIZE, trig, self.DCA_DROP)

    def _opened(self, sym, p, now):
        with self.lock:
            self.st["day_n"] += 1
            self.st["cool"][sym] = now + self.COOL
            self.st["open"][sym] = {"t": int(now), "entry": p.get("avgPrice"), "qty": p["size"]}
        try:
            how = self._protect(sym, p)
        except Exception as e:
            how = "ЗАХИСТ НЕ ВИСТАВЛЕНО: %s" % str(e)[:80]
        try:
            how += "; " + self._dca(sym, p)
        except Exception as e:
            how += "; добір не виставлено: %s" % str(e)[:80]
        self._try(sym, "тригер спрацював: куплено %s по %s (≈%.1f USDT); %s" % (
            p["size"], p.get("avgPrice"), float(Decimal(p["size"]) * Decimal(p.get("avgPrice") or 0)), how))

    def _close(self, sym, size):
        self.api._req("POST", "/v5/order/create", {"category": "linear", "symbol": sym, "side": "Sell", "orderType": "Market",
                      "qty": str(size), "reduceOnly": True, "positionIdx": 0,
                      "orderLinkId": "pump" + uuid.uuid4().hex[:20]}, True)

    def _manage(self, pos, now, dca):
        """Добір спрацював: трейлінг перераховуємо від нової середньої. Позиція закрилась: скасовуємо добір, що лишився,
        і записуємо результат. Тримали довше HOLD_MIN: закриваємо по ринку."""
        for sym, o in list(self.st["open"].items()):
            try:
                p = pos.get(sym)
                if p and p.get("side") != "Buy":
                    p = None                                        # не наша
                if p and now - o["t"] > self.HOLD_MIN * 60:
                    if sym in dca:
                        self._cancel(sym, dca[sym]["orderId"])
                    self._close(sym, p["size"])
                    self.say("🚀 %s: тримали понад %d хв, закрито по ринку" % (sym, self.HOLD_MIN))
                    continue
                if p:
                    if not o.get("dca_done") and Decimal(p["size"]) > Decimal(o["qty"]) * Decimal("1.2"):
                        how = self._protect(sym, p)                 # після добору середня ціна змінилась
                        with self.lock:
                            o.update(dca_done=True, qty=p["size"], entry=p.get("avgPrice"))
                        self._try(sym, "добір спрацював: позиція %s, середня %s; %s" % (p["size"], p.get("avgPrice"), how))
                    continue
                if sym in dca:
                    self._cancel(sym, dca[sym]["orderId"])
                rows = self.api._req("GET", "/v5/position/closed-pnl", {"category": "linear", "symbol": sym, "limit": 5}, True).get("list", [])
                pnl = sum(float(r.get("closedPnl") or 0) for r in rows if int(r.get("createdTime") or 0) >= (o["t"] - 5) * 1000)
                with self.lock:
                    self.st["open"].pop(sym, None)
                    self.st["day_pnl"] += pnl
                    self.st["trades"] = (self.st["trades"] + [{"t": int(now), "sym": sym, "pnl": round(pnl, 4)}])[-50:]
                self.say("🚀 %s: автопозицію закрито, результат %+.4f USDT (за добу %+.2f)" % (sym, pnl, self.st["day_pnl"]))
            except Exception as e:
                self.say("🚀 %s: не вдалося перевірити позицію: %s" % (sym, str(e)[:100]))

    def status(self):
        self._today()
        with self.lock:
            return {"on": self.st["on"], "size": float(self.SIZE), "lev": self.LEV, "armed": len(self.st["armed"]), "cap": self.cap,
                    "trig": float(self.TRIG_PCT), "dca": float(self.DCA_DROP), "act": float(self.ACT_PCT), "trail": float(self.TRAIL_PCT), "open": dict(self.st["open"]),
                    "day_n": self.st["day_n"], "day_pnl": round(self.st["day_pnl"], 3), "max_day": self.MAX_DAY,
                    "max_open": self.MAX_OPEN, "day_stop": self.DAY_STOP, "hold": self.HOLD_MIN,
                    "tries": list(self.st["tries"]), "trades": list(self.st["trades"][-10:])[::-1]}


class Scanner:
    def __init__(self, pub, held, path, make_buyer=None):
        self.pub, self.held, self.path = pub, held, path
        self.auto_state, self.buy = {}, None
        self.lock = threading.Lock()
        self.snaps = deque()                               # (час, {монета: ціна}) приблизно за 20 хв
        self.now, self.watch, self.hist = [], [], []
        self.t, self.checked, self.err = 0, 0, ""
        self.last_sig = {}
        try:
            with open(path) as f:
                saved = json.load(f)
            self.hist = saved.get("hist", [])[-KEEP:]
            self.auto_state = saved.get("auto") or {}
        except (OSError, ValueError, AttributeError):
            pass
        if make_buyer:
            self.buy = make_buyer(self.auto_state)
        for s in self.hist:
            self.last_sig[s["sym"]] = max(self.last_sig.get(s["sym"], 0), s["t"])

    def save(self):
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "w") as f:
                json.dump({"hist": self.hist[-KEEP:], "auto": self.auto_state}, f)
            os.replace(tmp, self.path)
        except OSError:
            pass

    def klines(self, sym):
        rows = self.pub._req("GET", "/v5/market/kline", {"category": "linear", "symbol": sym,
                                                        "interval": TF, "limit": 60}).get("list", [])
        rows.reverse()                                     # Bybit віддає нові спочатку
        return [(int(x[0]) // 1000, float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[6])) for x in rows]

    def candidates(self, tickers, now):
        px = {}
        for t in tickers:
            s = t.get("symbol", "")
            try:
                if s.endswith("USDT") and float(t.get("turnover24h") or 0) >= MIN_TURNOVER:
                    px[s] = (float(t["lastPrice"]), float(t.get("prevPrice1h") or 0))
            except (ValueError, KeyError):
                pass
        old = next((m for ts, m in self.snaps if now - ts >= 540), None)     # знімок приблизно 10 хв тому
        out = []
        for s, (last, h1) in px.items():
            g1 = last / h1 - 1 if h1 > 0 else 0
            g2 = last / old[s] - 1 if old and old.get(s) else 0
            if g1 >= PRE_HOUR or g2 >= PRE_SNAP:
                out.append((max(g1, g2 * 2), s))
        self.snaps.append((now, {s: v[0] for s, v in px.items()}))
        while self.snaps and now - self.snaps[0][0] > 1200:
            self.snaps.popleft()
        out.sort(reverse=True)
        return [s for _, s in out], {s: v[0] for s, v in px.items()}

    def scan(self):
        now = time.time()
        tickers = self.pub._req("GET", "/v5/market/tickers", {"category": "linear"}).get("list", [])
        cands, prices = self.candidates(tickers, now)
        held = set(self.held())
        sigs, watch = [], []
        for s in cands[:MAX_KLINES]:
            try:
                res, why = evaluate(self.klines(s))
            except Exception as e:                          # одна монета не має ламати прохід
                res, why = None, "помилка даних: " + str(e)[:40]
            if res:
                res.update(sym=s, held=s in held, t=int(now))
                sigs.append(res)
            else:
                watch.append({"sym": s, "why": why, "held": s in held})
        sigs.sort(key=lambda x: -x["vol_x"] * x["imp"])
        fresh = []
        with self.lock:
            for x in sigs:
                if now - self.last_sig.get(x["sym"], 0) >= COOLDOWN:
                    self.last_sig[x["sym"]] = now
                    fresh.append(x)
                    self.hist.append({"sym": x["sym"], "t": int(now), "price": x["price"], "imp": x["imp"],
                                      "vol_x": x["vol_x"], "stop": x["stop"], "max": 0.0, "min": 0.0, "r": {}})
            self.track(prices, now)
            self.hist = self.hist[-KEEP:]
            self.now, self.watch = sigs, watch[:12]
            self.t, self.checked, self.err = int(now), len(cands), ""
            self.save()
        if self.buy:                                        # тригери на біржі: окремо від сигналів, поза блокуванням статусу
            self.buy.tick(tickers, now)
            with self.lock:
                self.save()

    def track(self, prices, now):
        """Що зробила ціна після кожного сигналу: найбільший плюс і мінус, результат через 15/30/60 хв."""
        for e in self.hist:
            age = (now - e["t"]) / 60
            p = prices.get(e["sym"])
            if p is None or age > CHECKS[-1] + 3:
                continue
            ch = (p / e["price"] - 1) * 100
            e["max"], e["min"] = max(e.get("max", 0.0), ch), min(e.get("min", 0.0), ch)
            for m in CHECKS:
                if age >= m and str(m) not in e["r"]:
                    e["r"][str(m)] = round(ch, 2)

    def run(self):
        while True:
            try:
                self.scan()
            except Exception as e:
                with self.lock:
                    self.err = str(e)[:120]
            time.sleep(PERIOD)

    def stats(self):
        out = {}
        for m in CHECKS:
            v = [e["r"][str(m)] for e in self.hist if str(m) in e["r"]]
            out[str(m)] = {"n": len(v), "avg": round(mean(v), 2), "up": sum(1 for x in v if x > 0)}
        return out

    def status(self):
        with self.lock:
            return {"on": True, "t": self.t, "checked": self.checked, "err": self.err,
                    "now": self.now, "watch": self.watch, "hist": self.hist[::-1][:40],
                    "stats": self.stats(), "rules": RULES, "auto": self.buy.status() if self.buy else None, "msg": "Шукає різкий імпульс вгору з великим обсягом після тиші на 5-хв свічках. Тільки показує, ордерів не ставить."}
