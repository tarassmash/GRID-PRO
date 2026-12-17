"""Памп-сканер: шукає монети Bybit, де на 5-хвилинних свічках з'явився різкий імпульс вгору
з великим сплеском обсягу після спокійного відрізка (приклад: вертикальна зелена свічка після плоскої години).

Ордерів не ставить і торгівлі бота не зачіпає: читає тільки публічні ціни. Показує кандидатів
на ПОКУПКУ (лонг) і веде облік: що зробила ціна через 15/30/60 хв після кожного сигналу,
щоб правила можна було перевірити на реальних даних, а не на словах."""
import json
import os
import threading
import time
from collections import deque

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


class Scanner:
    def __init__(self, pub, held, path):
        self.pub, self.held, self.path = pub, held, path
        self.lock = threading.Lock()
        self.snaps = deque()                               # (час, {монета: ціна}) приблизно за 20 хв
        self.now, self.watch, self.hist = [], [], []
        self.t, self.checked, self.err = 0, 0, ""
        self.last_sig = {}
        try:
            with open(path) as f:
                self.hist = json.load(f).get("hist", [])[-KEEP:]
        except (OSError, ValueError, AttributeError):
            pass
        for s in self.hist:
            self.last_sig[s["sym"]] = max(self.last_sig.get(s["sym"], 0), s["t"])

    def save(self):
        tmp = self.path + ".tmp"
        try:
            with open(tmp, "w") as f:
                json.dump({"hist": self.hist[-KEEP:]}, f)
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
        with self.lock:
            for x in sigs:
                if now - self.last_sig.get(x["sym"], 0) >= COOLDOWN:
                    self.last_sig[x["sym"]] = now
                    self.hist.append({"sym": x["sym"], "t": int(now), "price": x["price"], "imp": x["imp"],
                                      "vol_x": x["vol_x"], "stop": x["stop"], "max": 0.0, "min": 0.0, "r": {}})
            self.track(prices, now)
            self.hist = self.hist[-KEEP:]
            self.now, self.watch = sigs, watch[:12]
            self.t, self.checked, self.err = int(now), len(cands), ""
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
                    "stats": self.stats(), "rules": RULES, "msg": "Шукає різкий імпульс вгору з великим обсягом після тиші на 5-хв свічках. Тільки показує, ордерів не ставить."}
