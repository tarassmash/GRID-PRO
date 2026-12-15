"""Лабораторія: перебір параметрів шорт-сітки на свічках поточного ринку.
Користується тільки публічними даними Bybit, ордерів не ставить. Кращі параметри
можна (вручну або автоматично) віддати режиму «Авто» бота."""
import json, os, random, threading, time

ENTRY_FEE = 0.0004          # вхід лімітним тригером, частка від суми
FEE_MAKER = 0.0002          # тейк
FEE_TAKER = 0.00055         # стопи по ринку
SLIP = 0.0005               # проковзування на стопі
SLIP_EMERG = 0.002          # на аварійному стопі гірше
NCOINS = 30                 # скільки монет беремо
REFRESH = 1800              # свічки оновлюємо раз на 30 хв
TRAIN_SHARE = 0.6           # перша частина свічок — підбір, друга — перевірка на «невидимому»
STREAK_NEED = 3             # скільки поспіль свіжих вікон лідер має лишатись у плюсі, щоб віддати його на реал
APPLY_COOL = 6 * 3600       # не частіше разу на 6 годин
SAFE_EMERG = 7.5            # автозастосування: аварійний стоп не далі за 7.5% (10% лише вручну)
LIVE_ENTRIES = ("pullback", "break")     # типи входу, які бот уміє на реалі
MARGIN = 1.15               # новий має бути на 15% кращим за поточні параметри

SPACE = {
    "levels": (1, 2, 3, 4),
    "first": (0.3, 0.5, 1.0, 2.0, 3.0),
    "step": (0.3, 0.5, 1.0, 2.0, 3.0),
    "tp": (0.2, 0.3, 0.5, 0.8, 1.0, 1.5, 2.0, 3.0),
    "soft": (1.5, 2.0, 2.5, 3.0, 4.0, 5.0),
    "hold": (0, 10, 20, 35, 60),
    "emerg": (5.0, 6.0, 7.5, 10.0),
    "trail": (None, (0.5, 0.3), (0.5, 0.5), (1.0, 0.3), (1.0, 0.5), (1.0, 1.0), (1.5, 0.5)),
    "pump": (0.0, 2.0, 3.0, 5.0),
    "entry": ("pullback", "break", "both"),     # відкат: Sell-тригери ВИЩЕ ціни (ловимо відскок); пробій: Sell-стопи НИЖЧЕ ціни (входимо, коли ціна пробила вниз)
}
KEYS = tuple(SPACE)


def norm(p):
    p = dict(p)
    p.setdefault("entry", "pullback")
    p["trail"] = tuple(p["trail"]) if p.get("trail") else None
    if p["soft"] >= p["emerg"]:                        # м'який стоп має бути ближче за аварійний
        p["soft"] = max(x for x in SPACE["soft"] if x < p["emerg"])
    return p


def key(p):
    return json.dumps([p[k] for k in KEYS])


def rand_params():
    return norm({k: random.choice(SPACE[k]) for k in KEYS})


def mutate(p):
    q = dict(p)
    for k in random.sample(KEYS, random.choice((1, 1, 2, 3))):
        q[k] = random.choice(SPACE[k])
    return norm(q)


def simulate(cs, p, lo=0, hi=None):
    """cs: свічки 1хв [(ts, o, h, l, c)], старі спочатку. Повертає [(ts, pnl)] у USDT на 100 USDT сітки монети.
    Песимістично: у свічці спершу стопи, потім тейк; у свічці входу тейк не береться."""
    hi = len(cs) if hi is None else hi
    L = p["levels"]
    first, step, tp, soft, em = p["first"] / 100, p["step"] / 100, p["tp"] / 100, p["soft"] / 100, p["emerg"] / 100
    hold, trail, pump = p["hold"], p["trail"], p["pump"] / 100
    brk = p.get("entry") == "break"
    offs = [first + step * (2 ** k - 1) for k in range(L)]
    part = 100.0 / L
    out = []
    ref = cs[lo][4]
    filled = [False] * L
    nfill, qty, notional, above, lowest = 0, 0.0, 0.0, 0, 0.0
    for i in range(lo + 1, hi):
        _, _, h, l, c = cs[i]
        if nfill == 0:
            if pump and i >= 60 and c / cs[i - 60][4] - 1 >= pump:
                ref = c                                   # памп: сітку не ставимо
                continue
        newfill = False
        for k in range(L):
            if not filled[k]:
                lv = ref * (1 - offs[k]) if brk else ref * (1 + offs[k])
                if (l <= lv) if brk else (h >= lv):
                    filled[k] = True
                    nfill += 1
                    newfill = True
                    qty += part / lv
                    notional += part
        if not nfill:
            if (c > ref * 1.006) if brk else (c < ref * 0.994):     # ціна пішла від сітки — вона переставляється
                ref = c
            continue
        avg = notional / qty
        if newfill:
            lowest = c if not lowest else min(lowest, c)
        else:
            lowest = min(lowest, l)
        ex, fee = None, FEE_TAKER
        emp = avg * (1 + em)
        hh = c if (newfill and brk) else h               # у свічці входу на пробій максимум міг бути до входу
        if hh >= emp:
            ex = emp * (1 + SLIP_EMERG)
        else:
            if trail and lowest <= avg * (1 - trail[0] / 100) and h >= lowest * (1 + trail[1] / 100) and not newfill:
                ex = lowest * (1 + trail[1] / 100) * (1 + SLIP)
            if ex is None:
                if c >= avg * (1 + soft):
                    above += 1
                else:
                    above = 0
                if above and above >= max(hold, 1):
                    ex = c * (1 + SLIP)
            if ex is None and not newfill and l <= avg * (1 - tp):
                ex, fee = avg * (1 - tp), FEE_MAKER
        if ex is not None:
            out.append((cs[i][0], notional * (avg - ex) / avg - notional * (ENTRY_FEE + fee)))
            filled = [False] * L
            nfill, qty, notional, above, lowest, ref = 0, 0.0, 0.0, 0, 0.0, c
    if nfill:                                              # відкриту позицію закриваємо за останньою ціною
        avg, c = notional / qty, cs[hi - 1][4]
        out.append((cs[hi - 1][0], notional * (avg - c * (1 + SLIP)) / avg - notional * (ENTRY_FEE + FEE_TAKER)))
    return out


def metrics(trades, ncoins, hours):
    """trades: [(ts, pnl)] усіх монет разом. Результати в % від позиції на монету (середнє по монетах)."""
    trades = sorted(trades)
    tot = sum(t[1] for t in trades) / max(ncoins, 1)
    cum = peak = dd = 0.0
    for _, v in trades:
        cum += v / max(ncoins, 1)
        peak = max(peak, cum)
        dd = max(dd, peak - cum)
    n = len(trades)
    return {"pnl": round(tot, 3), "n": n, "win": round(100 * sum(1 for t in trades if t[1] > 0) / n, 1) if n else 0.0,
            "dd": round(dd, 3), "worst": round(min((t[1] for t in trades), default=0.0), 3), "h": round(hours, 1)}


_INV = {}


def inverted(cs):
    """Дзеркало серії (1/ціна): лонг на ній — це шорт на дзеркалі. Для двостороннього режиму."""
    k = (id(cs), len(cs), cs[-1][0])
    if k not in _INV:
        if len(_INV) > 300:
            _INV.clear()
        _INV[k] = [(t, 1 / o, 1 / l, 1 / h, 1 / c) for t, o, h, l, c in cs]
    return _INV[k]


def sim2(cs, p, lo, hi):
    """Для режиму both: шорт-сітка вище ціни і лонг-сітка нижче, кожна на половині позиції, свої тейки й стопи."""
    if p.get("entry") != "both":
        return simulate(cs, p, lo, hi)
    q = dict(p, entry="pullback")
    return [(t, v / 2) for t, v in simulate(cs, q, lo, hi) + simulate(inverted(cs), q, lo, hi)]


def evaluate(data, p):
    """Підбір на першій частині свічок, перевірка на останній. data: {sym: [свічки]}."""
    tr, va = [], []
    nc, h_tr, h_va = 0, 0.0, 0.0
    for cs in data.values():
        n = len(cs)
        if n < 300:
            continue
        sp = int(n * TRAIN_SHARE)
        tr += sim2(cs, p, 0, sp)
        va += sim2(cs, p, sp, n)
        nc += 1
        h_tr, h_va = max(h_tr, sp / 60), max(h_va, (n - sp) / 60)
    if not nc:
        return None
    a, b = metrics(tr, nc, h_tr), metrics(va, nc, h_va)
    if a["n"] + b["n"] < 10 * 1:
        score = -9.0
    else:
        score = min(a["pnl"] / a["h"], b["pnl"] / b["h"]) - 0.25 * max(a["dd"] / a["h"], b["dd"] / b["h"])
    return {"tr": a, "va": b, "score": round(score, 5), "coins": nc}


class Lab:
    def __init__(self, pub, path, live_params, on_apply):
        self.pub, self.path, self.live_params, self.on_apply = pub, path, live_params, on_apply
        self.lock = threading.Lock()
        self.data, self.data_t, self.coins = {}, 0, []
        self.archive = {}          # key -> {"p":..., "m":...}
        self.live_m = None
        self.rounds, self.tested = 0, 0
        self.auto = True
        self.streak, self.prev_best = 0, None
        self.last_apply = 0
        self.applied = []          # історія застосувань
        self.msg = "запуск…"
        self.say = print
        self._load()

    # ---------- збереження ----------
    def _load(self):
        try:
            with open(self.path, encoding="utf-8") as f:
                j = json.load(f)
            self.auto = j.get("auto", True)
            self.tested, self.rounds = j.get("tested", 0), j.get("rounds", 0)
            self.applied, self.last_apply = j.get("applied", []), j.get("last_apply", 0)
            for e in j.get("archive", []):
                p = norm(e["p"])
                self.archive[key(p)] = {"p": p, "m": None}
        except (OSError, ValueError, KeyError):
            pass

    def save(self):
        top = sorted((e for e in self.archive.values() if e.get("m")), key=lambda e: -e["m"]["score"])[:30]
        try:
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            with open(self.path + ".tmp", "w", encoding="utf-8") as f:
                json.dump({"auto": self.auto, "tested": self.tested, "rounds": self.rounds, "applied": self.applied[-20:],
                           "last_apply": self.last_apply, "archive": [{"p": e["p"]} for e in top]}, f)
            os.replace(self.path + ".tmp", self.path)
        except OSError:
            pass

    # ---------- дані ----------
    def refresh_data(self):
        rows = []
        for t in self.pub._req("GET", "/v5/market/tickers", {"category": "linear"}).get("list", []):
            try:
                if not t["symbol"].endswith("USDT") or float(t.get("turnover24h") or 0) < 5e6:
                    continue
                hi, lo = float(t["highPrice24h"]), float(t["lowPrice24h"])
                if lo > 0:
                    rows.append((hi / lo, t["symbol"]))
            except (KeyError, ValueError):
                continue
        coins = [s for _, s in sorted(rows, reverse=True)[:NCOINS]]
        data = {}
        for i, sym in enumerate(coins):
            self.msg = f"завантажую свічки {i + 1}/{len(coins)}"
            try:
                raw = self.pub._req("GET", "/v5/market/kline", {"category": "linear", "symbol": sym, "interval": "1", "limit": 1000}).get("list", [])
                cs = [(int(k[0]), float(k[1]), float(k[2]), float(k[3]), float(k[4])) for k in reversed(raw)]
                if len(cs) >= 300:
                    data[sym] = cs
            except Exception:
                pass
            time.sleep(0.15)
        if not data:
            raise RuntimeError("свічок не отримано")
        self.data, self.coins, self.data_t = data, list(data), time.time()

    # ---------- перебір ----------
    def score_all(self):
        for e in self.archive.values():
            e["m"] = evaluate(self.data, e["p"])
            time.sleep(0.02)
        self.live_m = evaluate(self.data, norm(self.live_params()))

    def best(self, n=1):
        return sorted((e for e in self.archive.values() if e.get("m")), key=lambda e: -e["m"]["score"])[:n]

    def safe_best(self):
        """Найкраща комбінація з аварійним стопом не далі SAFE_EMERG."""
        top = [e for e in self.best(60) if e["p"]["emerg"] <= SAFE_EMERG and e["p"]["entry"] in LIVE_ENTRIES]
        return top[0] if top else None

    def first_pick(self):
        """Один раз, коли набралось достатньо перебору: віддати режиму Авто найкращу безпечну комбінацію, якщо вона в плюсі на підборі й перевірці."""
        e = self.safe_best()
        if self.applied or self.rounds < 15 or not e:
            return
        m = e["m"]
        if m["score"] > 0 and m["tr"]["pnl"] > 0 and m["va"]["pnl"] > 0 and m["tr"]["n"] + m["va"]["n"] >= 30:
            self.apply(e["p"], "перший вибір")

    def checkpoint(self):
        """Після оновлення свічок: чи лишився попередній лідер у плюсі на свіжих даних; чи час віддати його на реал."""
        top = [e for e in self.best(60) if e["p"]["emerg"] <= SAFE_EMERG and e["p"]["entry"] in LIVE_ENTRIES][:1]     # автоматично віддаємо тільки з аварійним стопом не далі 7.5%
        if self.prev_best is not None:
            e = self.archive.get(self.prev_best)
            ok = bool(e and e.get("m") and e["m"]["score"] > 0 and e["m"]["va"]["pnl"] > 0 and e["m"]["tr"]["pnl"] > 0)
            self.streak = self.streak + 1 if ok else 0
        self.prev_best = key(top[0]["p"]) if top else None
        if not (self.auto and top and self.streak >= STREAK_NEED and time.time() - self.last_apply > APPLY_COOL):
            return
        e = top[0]
        live = self.live_m["score"] if self.live_m else -9
        m = e["m"]
        if m["tr"]["n"] + m["va"]["n"] < 30 or m["score"] <= 0 or (live > 0 and m["score"] < live * MARGIN):
            return
        if key(e["p"]) == key(norm(self.live_params())):
            return
        self.apply(e["p"], "авто")

    def apply(self, p, how):
        p = norm(p)
        if p["entry"] not in LIVE_ENTRIES:
            return self.say("🧪 лабораторія: режим «в обидва боки» поки що тільки в тестах, на реал бот його не вміє. Параметри не змінено")
        self.on_apply(p)
        self.last_apply = time.time()
        self.applied.append({"t": int(time.time()), "p": p, "how": how})
        self.save()
        self.say("🧪 лабораторія → режим Авто (" + how + "): " + describe(p))

    def search_round(self):
        top = self.best(10)
        batch = []
        for _ in range(40):
            batch.append(mutate(random.choice(top)["p"]) if top and random.random() < 0.65 else rand_params())
        for p in batch:
            k = key(p)
            if k in self.archive and self.archive[k].get("m"):
                continue
            t0 = time.time()
            m = evaluate(self.data, p)
            if m:
                self.archive[k] = {"p": p, "m": m}
                self.tested += 1
            time.sleep(min(2.0, (time.time() - t0)))      # не більше половини процесора, бот важливіший
        keep = sorted((e for e in self.archive.values() if e.get("m")), key=lambda e: -e["m"]["score"])[:80]
        self.archive = {key(e["p"]): e for e in keep}
        self.rounds += 1

    def run(self):
        time.sleep(20)
        while True:
            try:
                if time.time() - self.data_t > REFRESH:
                    self.refresh_data()
                    self.msg = "переоцінюю відомі набори на свіжих даних"
                    self.score_all()
                    self.checkpoint()
                    self.save()
                self.msg = "перебираю комбінації"
                self.search_round()
                if self.auto:
                    self.first_pick()
                if self.rounds % 10 == 0:
                    self.live_m = evaluate(self.data, norm(self.live_params()))
                    self.save()
            except Exception as e:
                self.msg = "помилка: " + str(e)[:80]
                time.sleep(60)

    def start(self):
        threading.Thread(target=self.run, daemon=True).start()

    # ---------- для сторінки ----------
    def status(self):
        rows = [{"p": e["p"], "m": e["m"]} for e in self.best(8)]
        by = {}
        for e in self.best(80):
            by.setdefault(e["p"]["entry"], e)
        by_entry = {k: {"p": v["p"], "m": v["m"]} for k, v in by.items()}
        curves = []
        if self.data:
            try:
                curves = [{"name": f"№{i + 1}", "v": curve(self.data, r["p"])} for i, r in enumerate(rows)]
                curves.append({"name": "Зараз", "v": curve(self.data, norm(self.live_params())), "live": True})
            except Exception:
                curves = []
        return {"msg": self.msg, "coins": len(self.coins), "age": int(time.time() - self.data_t) if self.data_t else None,
                "rounds": self.rounds, "tested": self.tested, "auto": self.auto, "streak": self.streak, "need": STREAK_NEED,
                "live": {"p": norm(self.live_params()), "m": self.live_m}, "top": rows, "by_entry": by_entry, "curves": curves, "split": TRAIN_SHARE, "applied": self.applied[-5:],
                "next_apply": max(0, int(APPLY_COOL - (time.time() - self.last_apply))) if self.last_apply else 0}


def curve(data, p, nb=48):
    """Крива прибутку (накопичений %, середнє по монетах) по всьому періоду свічок: підбір + перевірка."""
    tr, nc = [], 0
    t0, t1 = None, None
    for cs in data.values():
        n = len(cs)
        if n < 300:
            continue
        sp = int(n * TRAIN_SHARE)
        tr += sim2(cs, p, 0, sp) + sim2(cs, p, sp, n)
        nc += 1
        t0 = cs[0][0] if t0 is None else min(t0, cs[0][0])
        t1 = cs[-1][0] if t1 is None else max(t1, cs[-1][0])
    if not nc:
        return []
    b = [0.0] * nb
    for ts, v in tr:
        b[min(nb - 1, max(0, int((ts - t0) / max(t1 - t0, 1) * nb)))] += v / nc
    out, c = [], 0.0
    for x in b:
        c += x
        out.append(round(c, 3))
    return out


def describe(p):
    t = f"трейлінг {p['trail'][1]}% з {p['trail'][0]}%" if p.get("trail") else "без трейлінгу"
    return (({"break": "пробій (Sell-стопи нижче ціни), ", "both": "в обидва боки (шорт вище, лонг нижче), "}.get(p.get("entry"), "відкат (Sell-тригери вище ціни), ")) + f"{p['levels']} рівнів, перший +{p['first']}%, крок {p['step']}%, тейк {p['tp']}%, м'який стоп {p['soft']}% "
            f"після {p['hold']} хв, аварійний {p['emerg']}%, {t}, пауза пампу {'+' + str(p['pump']) + '%/год' if p['pump'] else 'вимкнена'}")
