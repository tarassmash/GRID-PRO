"""Перевірка на історії: прогін правил шорт-бота по хвилинних свічках для різних тейків і відстаней якоря.

Тільки читає публічні ціни Bybit. Ордерів не ставить і торгівлі не зачіпає."""
import calendar
import time
from array import array
from collections import deque
from concurrent.futures import ThreadPoolExecutor

DAYS = 7
LONG_DAYS = 21                                # фільтри за часом і біткоїном порівнюємо на довшому відрізку
COINS = 150                                   # стільки ж, скільки переглядає бот
TAKES = (0.004, 0.008, 0.015, 0.02, 0.03, 0.05)
GAPS = (0.02, 0.03, 0.04, 0.05, 0.08, 0.1, 0.12, 0.2, 0.3)        # якір вище верхнього продажу
MAKER, TAKER = 0.0004, 0.0011                 # комісії цього рахунку (видно в угодах Bybit)
NAN = float("nan")
VERSION = 11                                   # змінилась модель — старий збережений результат перерахувати


def load(pub, sym, start, n):
    """Хвилинні свічки монети на спільній шкалі часу: (open, high, low, close), дірки — NaN."""
    cols = [array("d", [NAN]) * n for _ in range(4)]
    end = (start + n * 60) * 1000 - 1
    while end > start * 1000:
        rows = pub._req("GET", "/v5/market/kline", {"category": "linear", "symbol": sym, "interval": "1",
                                                    "limit": 1000, "end": end}).get("list", [])
        if not rows:
            break
        for r in rows:                         # нові спочатку
            i = (int(r[0]) // 1000 - start) // 60
            if 0 <= i < n:
                for k in range(4):
                    cols[k][i] = float(r[k + 1])
        oldest = int(rows[-1][0])
        if oldest > end:
            break
        end = oldest - 1
    return cols


def scores(cols, pump_skip, window=30, e=1):
    """Як у боті: розмах за 30 хвилин; −1, якщо монета зараз пампиться або даних мало."""
    o, h, lo, c = cols
    n = len(o)
    out = array("d", [-1.0]) * n
    highs, lows, have = deque(), deque(), 0
    for i in range(n):
        if o[i] == o[i]:                       # не NaN
            have += 1
            while highs and h[highs[-1]] <= h[i]:
                highs.pop()
            while lows and lo[lows[-1]] >= lo[i]:
                lows.pop()
            highs.append(i)
            lows.append(i)
        old = i - window
        if old >= 0 and o[old] == o[old]:
            have -= 1
        while highs and highs[0] <= old:
            highs.popleft()
        while lows and lows[0] <= old:
            lows.popleft()
        if old + 1 < 0 or have < 25 or c[i] != c[i]:
            continue
        first = o[old + 1]
        if first != first or first <= 0 or lo[lows[0]] <= 0 or e * (c[i] / first - 1) * 100 > pump_skip:
            continue
        out[i] = h[highs[0]] / lo[lows[0]] - 1
    return out


class Slot:
    __slots__ = ("e", "levels", "k", "size", "cost", "fees", "anchor", "born", "last")

    def __init__(self, price, t, gap, p, e=1):      # e: 1 — шорт-сітка над ціною, -1 — дзеркальна лонг-сітка під нею
        self.e = e
        self.levels = [price * (1 + e * (p["first"] + p["step"] * (2 ** i - 1))) for i in range(p["levels"])]
        self.anchor = self.levels[-1] * (1 + e * gap)
        self.k, self.size, self.cost, self.fees, self.born, self.last = 0, 0.0, 0.0, 0.0, t, price

    def floating(self, price):
        return self.e * (self.cost - self.size * price) - self.fees - self.size * price * MAKER if self.size else 0.0


def filters(btc, start, n):
    """[(назва, bytearray: 1 — у цю хвилину можна тримати порожні сітки і ставити нові)]. Час — мадридський (UTC+1)."""
    close = btc[3]

    def when(t):                                    # (день тижня 0=пн, хвилина доби) за Мадридом, узимку
        sec = start + (t + 1) * 60 + 3600
        return (sec // 86400 + 3) % 7, sec % 86400 // 60

    def night(t):
        return when(t)[1] < 8 * 60

    def newyork(t):
        day, minute = when(t)
        return day < 5 and 15 * 60 + 30 <= minute < 19 * 60 + 30

    def change(t, w):
        if t < w or close[t] != close[t] or close[t - w] != close[t - w]:
            return 0.0
        return close[t] / close[t - w] - 1

    rules = (("без фільтра", lambda t: False),
             ("без ночі (00:00–08:00)", night),
             ("без Нью-Йорка (15:30–19:30, будні)", newyork),
             ("без ночі і без Нью-Йорка", lambda t: night(t) or newyork(t)),
             ("біткоїн: пауза, якщо +0,5% за годину", lambda t: change(t, 60) > 0.005),
             ("біткоїн: пауза, якщо +1% за 2 години", lambda t: change(t, 120) > 0.01),
             ("біткоїн: торгувати тільки коли падає за годину", lambda t: change(t, 60) >= 0),
             ("ніч + Нью-Йорк + біткоїн 0,5%", lambda t: night(t) or newyork(t) or change(t, 60) > 0.005))
    return [(name, bytearray(0 if stop(t) else 1 for t in range(n))) for name, stop in rules]


def simulate(data, scored, n, tp, gap, p, allow=None, marks=(), e=1):
    """data: [(open, high, low, close)], scored: оцінки монет. Гроші не обмежені.

    Замок рахується як зафіксований мінус, а монета через p["lock_cool"] знову доступна — інакше за тиждень
    замкнулись би всі монети і варіанти не було б як порівняти."""
    unit = p["pos"] / p["levels"]
    idle, cooldown, lock_cool = p["idle"] // 60, p["cooldown"] // 60, p["lock_cool"] // 60
    slots, cool = {}, {}
    takes = take_sum = locks = lock_sum = 0
    mid, half = n // 2, 0.0
    at = {}
    for t in range(30, n):
        for ci in list(slots):
            o, h, lo, c = data[ci]
            if c[t] != c[t]:
                continue
            s = slots[ci]
            # шлях ціни всередині свічки: зелена йде спочатку вниз, червона спочатку вгору
            path = (o[t], lo[t], h[t], c[t]) if c[t] >= o[t] else (o[t], h[t], lo[t], c[t])
            gone = False
            for px in path:
                if e * (px - s.last) > 0:
                    while s.k < len(s.levels) and e * (px - s.levels[s.k]) > 0:
                        level = s.levels[s.k]
                        s.size += unit / s.levels[0]
                        s.cost += unit / s.levels[0] * level
                        s.fees += unit / s.levels[0] * level * MAKER
                        s.k += 1
                    if s.size and e * (px - s.anchor) >= 0:          # замок: мінус зафіксовано (з комісіями на вхід і вихід)
                        value = s.size * s.anchor
                        locks += 1
                        lock_sum += e * (value - s.cost) + s.fees + value * (TAKER + 2 * MAKER)
                        cool[ci] = t + lock_cool
                        gone = True
                elif s.size:
                    target = s.cost / s.size * (1 - e * tp)
                    if e * (target - px) > 0:
                        takes += 1
                        take_sum += e * (s.cost - s.size * target) - s.fees - s.size * target * MAKER
                        gone = True
                if gone:
                    del slots[ci]
                    break
                s.last = px
            if gone or s.size:
                continue
            if t - s.born >= idle:
                del slots[ci]
                cool[ci] = t + cooldown
            elif e * (s.levels[0] * (1 - e * (p["first"] + p["follow"])) - c[t]) > 0:
                slots[ci] = Slot(c[t], t, gap, p, e)
        if allow is not None and not allow[t]:          # пауза: порожні сітки зняти, відкриті шорти лишити
            for ci in [ci for ci, s in slots.items() if not s.size]:
                del slots[ci]
        elif len(slots) < p["slots"]:
            free = [(sc[t], ci) for ci, sc in enumerate(scored)
                    if sc[t] >= 0 and ci not in slots and cool.get(ci, 0) <= t]
            free.sort(reverse=True)
            for _, ci in free[:p["slots"] - len(slots)]:
                slots[ci] = Slot(data[ci][3][t], t, gap, p, e)
        if t == mid:
            half = take_sum - lock_sum + sum(s.floating(s.last) for s in slots.values())
        if t in marks:
            at[t] = take_sum - lock_sum + sum(s.floating(s.last) for s in slots.values())
    open_n = sum(1 for s in slots.values() if s.size)
    open_sum = sum(s.floating(s.last) for s in slots.values())
    total = take_sum - lock_sum + open_sum
    points = [0.0] + [at[m] for m in marks if m in at] + [total]
    return {"parts": [round(b - a, 2) for a, b in zip(points, points[1:])], "tp": tp, "gap": gap, "takes": takes, "take_sum": round(take_sum, 2), "locks": locks,
            "lock_sum": round(lock_sum, 2), "open_n": open_n, "open_sum": round(open_sum, 2),
            "total": round(total, 2), "first": round(half, 2), "second": round(total - half, 2)}


def sides(data, short, long_, btc, n, tp, gap, p, marks):
    """Тільки шорт, тільки лонг, обидві сторони і «напрямок за біткоїном». short/long_: оцінки монет для сторони."""
    def one(scored, e, slots=None, allow=None):
        time.sleep(0.05)
        return simulate(data, scored, n, tp, gap, dict(p, slots=slots or p["slots"]), allow, marks, e)

    def row(name, *rs):
        return {"name": name, "total": round(sum(r["total"] for r in rs), 2),
                "weeks": [round(sum(x), 2) for x in zip(*(r["parts"] for r in rs))],
                "takes": sum(r["takes"] for r in rs), "locks": sum(r["locks"] for r in rs)}

    close, half = btc[3], max(1, p["slots"] // 2)
    up = bytearray(1 if t >= 120 and close[t] == close[t] and close[t - 120] == close[t - 120]
                   and close[t] > close[t - 120] else 0 for t in range(n))
    sell, buy = one(short, 1), one(long_, -1)
    return [row("тільки шорт (як зараз)", sell), row("тільки лонг", buy),
            row(f"обидві сторони, по {half} місць", one(short, 1, half), one(long_, -1, half)),
            row(f"обидві сторони, по {p['slots']} місць (удвічі більше грошей)", sell, buy),
            row("за біткоїном: росте 2 години — лонги, інакше шорти",
                one(short, 1, allow=bytearray(1 - x for x in up)), one(long_, -1, allow=up))]


def madrid_offset(sec):
    """Секунди від UTC для Мадрида: літній час від останньої неділі березня до останньої неділі жовтня, 01:00 UTC."""
    year = time.gmtime(sec).tm_year

    def last_sunday(month):
        end = calendar.timegm((year, month, 31, 1, 0, 0))
        return end - (time.gmtime(end).tm_wday + 1) % 7 * 86400

    return 7200 if last_sunday(3) <= sec < last_sunday(10) else 3600


def btc_hours(pub, days=365, now=None):
    """Годинні свічки BTC: по кожній годині доби (Мадрид) частка падінь і середня зміна. Лише читає ціни."""
    end = (int(now or time.time()) // 3600) * 3600          # тільки закриті години
    start, last, rows = end - days * 86400, end * 1000 - 1, {}
    while last > start * 1000:
        got = pub._req("GET", "/v5/market/kline", {"category": "linear", "symbol": "BTCUSDT", "interval": "60",
                                                   "limit": 1000, "end": last}).get("list", [])
        if not got or int(got[-1][0]) > last:
            break
        for r in got:
            sec = int(r[0]) // 1000
            if start <= sec < end and float(r[1]) > 0:
                rows[sec] = (float(r[4]) / float(r[1]) - 1) * 100
        last = int(got[-1][0]) - 1

    def stat(values):
        n = len(values)
        return {"n": n, "down": round(100 * sum(v < 0 for v in values) / n, 1) if n else 0,
                "avg": round(sum(values) / n, 4) if n else 0}

    by = [[] for _ in range(24)]
    for sec, change in sorted(rows.items()):
        by[(sec + madrid_offset(sec)) % 86400 // 3600].append((sec, change))
    mid, recent = start + (end - start) // 2, end - 90 * 86400
    return {"hours": len(rows), "all": stat(list(rows.values())),
            "by": [{"hour": h, "year": stat([c for _, c in v]), "last90": stat([c for s, c in v if s >= recent]),
                    "older": stat([c for s, c in v if s < mid]), "newer": stat([c for s, c in v if s >= mid])}
                   for h, v in enumerate(by)]}


def run(pub, symbols, p, progress=lambda text: None, now=None):
    n = LONG_DAYS * 24 * 60
    start = (int(time.time()) // 60 - n) * 60       # тільки закриті хвилини
    symbols, data, done = symbols[:COINS], [], [0]

    def one(sym):
        try:
            cols = load(pub, sym, start, n)
        except Exception:                           # одна монета без історії не має зривати перевірку
            cols = None
        done[0] += 1
        progress(f"завантажую ціни: {done[0]} з {len(symbols)} монет")
        return cols

    with ThreadPoolExecutor(max_workers=4) as ex:
        data = [c for c in ex.map(one, symbols) if c]
    if len(data) < len(symbols) // 2 or not data:
        raise RuntimeError(f"Bybit віддав історію лише по {len(data)} з {len(symbols)} монет, спробуйте пізніше")
    compare, both = [], []
    if now:                                         # now = (тейк, якір) бота: порівняти фільтри на всьому відрізку
        progress("порівнюю фільтри за часом і біткоїном")
        full = [scores(c, p["pump_skip"]) for c in data]
        week = 7 * 24 * 60
        btc = load(pub, "BTCUSDT", start, n)
        for name, allow in filters(btc, start, n):
            r = simulate(data, full, n, now[0], now[1], p, allow, marks=(week, 2 * week))
            compare.append({"name": name, "total": r["total"], "weeks": r["parts"], "takes": r["takes"],
                            "locks": r["locks"], "hours": round(sum(allow) / n * 24, 1)})
            time.sleep(0.05)
        progress("порівнюю шорт, лонг і обидві сторони")
        long_ = [scores(c, p["pump_skip"], e=-1) for c in data]
        both = sides(data, full, long_, btc, n, now[0], now[1], p, (week, 2 * week))
        del full, long_
    n = DAYS * 24 * 60                              # таблиця тейків і якорів — як і раніше за останні 7 днів
    data = [tuple(col[-n:] for col in c) for c in data]
    progress("рахую оцінки монет")
    scored = [scores(c, p["pump_skip"]) for c in data]
    rows = []
    for tp in TAKES:
        for gap in GAPS:
            progress(f"прогін {len(rows) + 1} з {len(TAKES) * len(GAPS)}")
            rows.append(simulate(data, scored, n, tp, gap, p))
            time.sleep(0.05)                        # віддати час торговому потоку
    return {"v": VERSION, "t": int(time.time()), "days": DAYS, "coins": len(data), "takes": list(TAKES), "gaps": list(GAPS),
            "rows": rows, "filters": compare, "sides": both, "long_days": LONG_DAYS}
