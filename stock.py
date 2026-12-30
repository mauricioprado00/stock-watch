#!/usr/bin/env python3
"""stock — track stock prices live for the pages in this folder.

  stock status                          which companies are tracked right now, last price, last update
  stock add SYM [SYM...] [--no-start]   add companies (loads ~4 weeks of history) and start tracking them
  stock remove SYM [SYM...]             stop and drop from the list (stored data is kept in store/)
  stock start [SYM...] [--every SEC] [--vol-every SEC]
                                        start tracking all companies, or only the named ones; --vol-every
                                        is how often their volume is read (default 300, at least 30)
  stock stop [SYM...]                   stop tracking all companies, or only the named ones
  stock alarm SYM [ALARM...]            add alarms, e.g. '>=1095:sell' '<=1080:COST dropped below 1080'
                                        or on volume, shares traded in one minute: 'vol>=500K' 'vol>=1.2M:USAR is busy'
              [--rm PRICE] [--clear]    remove the alarm(s) at PRICE (or --rm vol500K), or all of the company's alarms
                                        (alarms on a moving average are set on the page: the bell on its label)
  stock open [SYM]                      open the page in the browser
  stock markers SYM [--rm T]           list the notes pinned on the chart (add them by clicking it)
  stock ranges [add|rm RANGE...]       the page's range buttons (and ?r= values): 2h, 90m, 3d, 2W, 3mo, Day
  stock config [--every SEC] [--days N] [--page-days N] [--budget REQ_PER_HOUR] [--extended on|off]
                                        show or change the defaults

How it works: one tracker process polls every tracked company in a single Yahoo request
(up to 20 companies per request), so adding companies doesn't multiply the request rate.
--every is the seconds between price checks; without it the default (stock config) is used.
The rate is kept under the budget (requests per hour): if a choice would exceed it, the
intervals are stretched and you are told.

When tracking starts, the gap since the last stored price is filled from Yahoo with the
finest bars it still serves for that age: 1-minute for the last 29 days, 5-minute up to
59 days back, hourly up to ~2 years, daily beyond. Live ticks are finer than any of these.

Extended hours (on by default, stock config --extended off): pre-market from 04:00 and
after hours until 20:00 New York time are stored and tracked too. Yahoo's batch request
has no extended-hours prices, so outside regular hours each company takes its own request
and the checks are spaced to stay within the budget (6 companies, 1800/hour: every 14 s).

Crypto (stock add BTC-USD, ETH-USD...) trades around the clock: it is polled day and night
(with the stocks while the market is open, alone otherwise), so while one is tracked the
tracker doesn't exit after hours. Its "day" is the New York calendar day: the open is the
first price after 00:00 New York (07:00 in Greece), the previous close the last one before.

Files: stocks.json (the list and settings), store/SYM/DAY.jsonl (all prices, per New York
trading day), and the *.js files the page reads (data-, hist-, quote-SYM.js, symbols.js,
market.js). tracker.log has the tracker's messages.

While the tracker runs, the pages can add and remove alarms through a small web service on
127.0.0.1 (port in stock config). It only accepts requests carrying the random code the
tracker writes to api.js, which only your own local pages can read.
"""
import argparse, bisect, collections, json, math, os, re, secrets, signal, subprocess, sys, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.realpath(__file__))
CFG = os.path.join(HERE, "stocks.json")
MINE = os.path.join(HERE, "mine.json")   # alarms and markers: kept out of git (they tell what you trade)
PRIVATE = ("alarms", "markers")
STORE = os.path.join(HERE, "store")
PIDF = os.path.join(HERE, "tracker.pid")
LOG = os.path.join(HERE, "tracker.log")
SAY = os.path.expanduser("~/.claude/bin/claude-done")
MAIL = os.path.expanduser("~/.local/bin/gic-bin")   # Gmail CLI; `stock config --mail ADDR` turns emails on
FAST_PCT, FAST_MIN = 2.0, 10        # falling this % within this many minutes is "falling fast"
FALL_STEP = 2.0                     # after a buy alarm, one email per further % fallen below it
NY = ZoneInfo("America/New_York")
YAHOO = "https://query1.finance.yahoo.com"
SPARK_MAX = 20                      # companies per spark request
DEFAULTS = {"every": 5, "days": 28, "page_days": 0, "budget": 1800, "port": 8765, "extended": True,
            "ranges": ["5m", "15m", "20m", "30m", "45m", "1h", "Day", "1W", "4W"]}
PRE, POST = 5.5 * 3600, 4 * 3600    # pre-market 04:00-09:30, after hours until 4 h past the close
EARLY_CLOSE = {"2026-11-27", "2026-12-24", "2027-11-26"}   # 13:00 New York (same list as the page)
CFG_LOCK = threading.Lock()
MIN_EVERY = 2
REFILL_DAYS = 7                     # on start, holes of this many days back are filled from Yahoo
VOL_EVERY = 300                     # seconds between reads of the session's volume (one request per company);
MIN_VOL_EVERY = 30                  # a company's own "vol_every" in stocks.json (stock start --vol-every) overrides it
VOL_ALARM_EVERY = 60                # a company with a volume alarm: its volume is read this often, or as often as the budget allows
VOL_QUIET = 5                       # minutes in a row under a volume alarm's level before it can go off again
VOL_LATE = 10                       # minutes: a busy minute learned of later than this is noted, not spoken
# finest bars Yahoo serves by age: (interval, reaches back N days, at most N days per request)
GRAINS = [("1m", 29, 7), ("5m", 59, 59), ("60m", 729, 729), ("1d", 36500, 3650)]


# ---------------------------------------------------------------- requests, rate limited

class Bucket:
    """Token bucket: `per_hour` requests on average, short bursts allowed (gap fills)."""
    def __init__(self, per_hour):
        self.rate, self.cap = per_hour / 3600, max(10, per_hour / 12)
        self.tokens, self.t = self.cap, time.time()

    def take(self, n=1):
        while True:
            now = time.time()
            self.tokens = min(self.cap, self.tokens + (now - self.t) * self.rate)
            self.t = now
            if self.tokens >= n:
                self.tokens -= n
                return
            time.sleep((n - self.tokens) / self.rate)


BUCKET = Bucket(DEFAULTS["budget"])


def get(path):
    BUCKET.take()
    req = urllib.request.Request(YAHOO + path, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.load(r)


def chart(sym, query):
    return get(f"/v8/finance/chart/{sym}?{query}")["chart"]["result"][0]


def spark(syms, query="range=1d&interval=1d"):
    """{SYM: {...}} for up to SPARK_MAX symbols in one request."""
    return get(f"/v8/finance/spark?symbols={','.join(syms)}&{query}")


def latest(sym):
    """(epoch ms, price) of the latest trade, extended hours included: the batch request
    leaves those out. The last 1-minute bar carries the time of the latest trade.
    Also the volume of those bars, which comes free with them."""
    now = int(time.time())
    res = chart(sym, f"interval=1m&includePrePost=true&period1={now - 1800}&period2={now + 60}")
    b = bars(res)
    return ((b[-1][0], b[-1][1]) if b else None), vol_bars(res)


def ext_every(n, every, budget):
    """Seconds between checks outside regular hours, where each company is its own request."""
    return max(every, -(-n * 3600 // int(budget * 0.9)))


def bars(res):
    return [[t * 1000, round(c, 4)] for t, c in zip(res.get("timestamp") or [],
                                                     res["indicators"]["quote"][0]["close"]) if c]


def vol_bars(res):
    """[[epoch ms, typical price (high+low+close)/3, shares]] of the bars that traded.
    Yahoo reports no volume before the open or after the close, so those bars drop out."""
    q = res["indicators"]["quote"][0]
    return [[t * 1000, round((h + l + c) / 3, 4), v]
            for t, h, l, c, v in zip(res.get("timestamp") or [], q.get("high") or [], q.get("low") or [],
                                     q.get("close") or [], q.get("volume") or [])
            if v and h and l and c]


def est_per_hour(everies, vol_everies):
    """Requests per hour when companies with these intervals are polled together
    (checks are aligned to multiples of the interval, so they coincide)."""
    if not everies:
        return 0
    n = 0
    for t in range(3600):
        due = sum(1 for e in everies if t % e == 0)
        n += -(-due // SPARK_MAX)
    return n + sum(-(-3600 // v) for v in vol_everies)     # plus each company's volume reads


def vol_everies(entries, budget):
    """Seconds between volume reads of each company. Those with a volume alarm share what the budget has left,
    so an alarm never slows the prices down."""
    base = [max(MIN_VOL_EVERY, int(e.get("vol_every") or VOL_EVERY)) for e in entries]
    alarmed = [i for i, e in enumerate(entries) if base[i] > VOL_ALARM_EVERY and any(a.get("vol") for a in e.get("alarms") or [])]
    if alarmed:
        left = budget - est_per_hour([e["every"] for e in entries], base)
        free = max(0, left) + sum(3600 // base[i] for i in alarmed)
        each = free // len(alarmed)          # reads per hour
        every = max(VOL_ALARM_EVERY, -(-3600 // each) if each else VOL_EVERY)
        for i in alarmed:
            base[i] = min(base[i], every)
    return base


def est_entries(entries, budget=0):
    """budget: count the reads for volume alarms that fit in it."""
    return est_per_hour([e["every"] for e in entries], vol_everies(entries, budget))


# ---------------------------------------------------------------- config

def load_cfg():
    if not os.path.exists(CFG):
        return {"defaults": dict(DEFAULTS), "symbols": []}
    with open(CFG) as f:
        c = json.load(f)
    c["defaults"] = {**DEFAULTS, **c.get("defaults", {})}
    try:
        with open(MINE) as f:
            mine = json.load(f)
    except (OSError, ValueError):
        mine = {}
    for e in c["symbols"]:          # stocks.json may still hold them from before mine.json existed
        for k in PRIVATE:
            e[k] = mine.get(e["symbol"], {}).get(k, e.get(k) or [])
    return c


def save_cfg(c):
    wjson(MINE, {e["symbol"]: {k: e.get(k) or [] for k in PRIVATE} for e in c["symbols"]}, indent=1)
    wjson(CFG, {**c, "symbols": [{k: v for k, v in e.items() if k not in PRIVATE} for e in c["symbols"]]}, indent=1)
    write_symbols(c)
    write_settings(c)


def cfg_mtime():
    return max(os.path.getmtime(p) for p in (CFG, MINE) if os.path.exists(p))


def write_settings(c):
    d = c["defaults"]
    wjs("settings.js", "onSettings", {"ranges": d["ranges"], "days": d["days"]})


RANGE_UNITS = {"m": ("m", 1), "min": ("m", 1), "h": ("h", 60), "hr": ("h", 60), "d": ("d", 1440),
               "day": ("d", 1440), "w": ("W", 10080), "wk": ("W", 10080), "mo": ("mo", 43200),
               "mon": ("mo", 43200), "month": ("mo", 43200),
               "minute": ("m", 1), "hour": ("h", 60), "week": ("W", 10080)}


def parse_range(spec):
    """'2h' -> ('2h', 120 minutes). 'Day' is today's whole session."""
    s = str(spec).strip()
    if s.lower() == "day":
        return "Day", 390
    m = re.fullmatch(r"(\d+)\s*([a-zA-Z]+?)s?", s)
    unit = RANGE_UNITS.get(m.group(2).lower()) if m else None
    if not unit or not 1 <= int(m.group(1)) <= 1000:
        raise ValueError(f"not a range: {spec!r} (use e.g. 90m, 2h, Day, 3d, 2W, 3mo)")
    n = int(m.group(1))
    if n * unit[1] > 24 * 43200:
        raise ValueError(f"{spec}: at most 24 months")
    return f"{n}{unit[0]}", n * unit[1]


def range_days(label):
    """Days of history a multi-day range needs (0 for intraday ranges)."""
    lab, minutes = parse_range(label)
    return 0 if minutes < 1440 or lab == "Day" else -(-minutes // 1440)


def edit_settings(add=(), remove=(), days=None):
    """Change the range list and history length; returns (settings, note)."""
    with CFG_LOCK:
        c = load_cfg()
        d = c["defaults"]
        ranges = {parse_range(r)[0]: parse_range(r)[1] for r in d["ranges"]}
        for r in remove:
            ranges.pop(parse_range(r)[0], None)
        for r in add:
            lab, minutes = parse_range(r)
            ranges[lab] = minutes
        if not ranges:
            raise ValueError("keep at least one range")
        d["ranges"] = [lab for lab, _ in sorted(ranges.items(), key=lambda x: x[1])]
        note, old_days = "", d["days"]
        if days is not None:
            if not 1 <= int(days) <= 730:
                raise ValueError("history must be 1 to 730 days")
            d["days"] = int(days)
        need = max(range_days(r) for r in d["ranges"])
        if need > d["days"]:
            note = f"history raised from {d['days']} to {need} days to fit the longest range"
            d["days"] = need
        save_cfg(c)
    if d["days"] > old_days:
        note = (note + "; " if note else "") + f"older prices back to {d['days']} days are being loaded"
    return {"ranges": d["ranges"], "days": d["days"]}, note


def entry(c, sym):
    return next((e for e in c["symbols"] if e["symbol"] == sym), None)


def wjson(path, obj, indent=None):
    with open(path + ".tmp", "w") as f:
        json.dump(obj, f, indent=indent, separators=None if indent else (",", ":"))
    os.replace(path + ".tmp", path)


def wjs(name, fn, obj):
    """A .js file the page loads with a <script> tag: works over file://, unlike fetch()."""
    path = os.path.join(HERE, name)
    with open(path + ".tmp", "w") as f:
        f.write(f"window.{fn}(" + json.dumps(obj, separators=(",", ":")) + ");\n")
    os.replace(path + ".tmp", path)


def write_symbols(c):
    lst = [{**{k: e.get(k) for k in ("symbol", "tracking", "every", "since")},
            **{k: load_meta(e["symbol"]).get(k) for k in ("name",)},     # for the page's search (/)
            "allDay": all_day(load_meta(e["symbol"]))} for e in c["symbols"]]
    with open(os.path.join(HERE, "symbols.js"), "w") as f:
        f.write("window.SYMBOLS = " + json.dumps(lst) + ";\n")


def now_ms():
    return int(time.time() * 1000)


# ---------------------------------------------------------------- store

def ny_day(ms):
    return datetime.fromtimestamp(ms / 1000, NY).strftime("%Y-%m-%d")


def all_day(meta):
    """Traded around the clock (crypto): no market hours, a 'session' is the New York calendar day."""
    return meta.get("type") == "CRYPTOCURRENCY"


def regular(day, allday=False):
    """(open, close) of a day's regular session, epoch ms; the whole day for crypto."""
    y, m, d = map(int, day.split("-"))
    if allday:
        o = datetime(y, m, d, tzinfo=NY)
        return int(o.timestamp() * 1000), int(datetime.fromordinal(o.toordinal() + 1).replace(tzinfo=NY).timestamp() * 1000)
    o = datetime(y, m, d, 9, 30, tzinfo=NY)
    c = datetime(y, m, d, 13 if day in EARLY_CLOSE else 16, 0, tzinfo=NY)
    return int(o.timestamp() * 1000), int(c.timestamp() * 1000)


def in_regular(t):
    o, c = regular(ny_day(t))
    return o <= t < c


def sdir(sym):
    p = os.path.join(STORE, sym)
    os.makedirs(p, exist_ok=True)
    return p


def day_files(sym):
    return sorted(f[:-6] for f in os.listdir(sdir(sym)) if re.fullmatch(r"\d{4}-\d\d-\d\d\.jsonl", f))


def load_day(sym, day):
    p = os.path.join(sdir(sym), day + ".jsonl")
    if not os.path.exists(p):
        return []
    with open(p) as f:
        return [json.loads(l) for l in f if l.strip()]


def append(sym, pts):
    by_day = {}
    for p in pts:
        by_day.setdefault(ny_day(p[0]), []).append(p)
    for day, ps in by_day.items():
        with open(os.path.join(sdir(sym), day + ".jsonl"), "a") as f:
            f.writelines(json.dumps(p) + "\n" for p in ps)


def merge_into(sym, pts):
    """Store prices that may be older than what a day file holds: merge and rewrite."""
    by_day = {}
    for p in pts:
        by_day.setdefault(ny_day(p[0]), []).append(p)
    for day, ps in by_day.items():
        merged = {t: v for t, v in load_day(sym, day)}
        merged.update({t: v for t, v in ps})
        path = os.path.join(sdir(sym), day + ".jsonl")
        with open(path + ".tmp", "w") as f:
            f.writelines(json.dumps([t, merged[t]]) + "\n" for t in sorted(merged))
        os.replace(path + ".tmp", path)


def load_vol(sym, day):
    """Volume bars of a day: [[epoch ms, typical price, shares]], from vol-DAY.jsonl."""
    return load_day(sym, "vol-" + day)


def merge_vol(sym, rows):
    """Store volume bars, replacing a bar of the same time: the bar of the current minute
    is still growing when first read."""
    by_day = {}
    for r in rows:
        by_day.setdefault(ny_day(r[0]), []).append(r)
    for day, rs in by_day.items():
        merged = {r[0]: r for r in load_vol(sym, day)}
        merged.update({r[0]: r for r in rs})
        path = os.path.join(sdir(sym), f"vol-{day}.jsonl")
        with open(path + ".tmp", "w") as f:
            f.writelines(json.dumps(merged[t]) + "\n" for t in sorted(merged))
        os.replace(path + ".tmp", path)


def last_vol(sym):
    """Time of the latest stored volume bar, or None."""
    for day in reversed(day_files(sym)):
        v = load_vol(sym, day)
        if v:
            return v[-1][0]
    return None


def first_point(sym):
    for day in day_files(sym):
        pts = load_day(sym, day)
        if pts:
            return pts[0]
    return None


def last_point(sym):
    days = day_files(sym)
    for day in reversed(days):
        pts = load_day(sym, day)
        if pts:
            return pts[-1]
    return None


def load_meta(sym):
    p = os.path.join(sdir(sym), "meta.json")
    if os.path.exists(p):
        with open(p) as f:
            return json.load(f)
    return {}


def save_meta(sym, m):
    wjson(os.path.join(sdir(sym), "meta.json"), m)


def load_hits(sym, day):
    p = os.path.join(sdir(sym), f"hits-{day}.json")
    if os.path.exists(p):
        with open(p) as f:
            return json.load(f)
    return {}


def ma_key(ma):
    return f"{ma['type']}-{ma['n']}-{ma['bar']}"


def akey(a):
    if a.get("ma"):              # on a moving average, or a % off it: its price moves, so it can't be the key
        return f"{a['op']}{ma_key(a['ma'])}{a['off']:+g}%"
    if a.get("vol"):
        return f"{a['op']}vol{int(a['vol'])}"
    return f"{a['op']}{float(a['price'])}"


def fill(sym, frm_ms, to_ms, log=print, ext=None):
    """Prices for (frm_ms, to_ms] from Yahoo, as fine as Yahoo serves for each age,
    with pre-market and after-hours prices when extended hours are on; and the volume
    bars of the same span (see vol_bars)."""
    now = time.time()
    if ext is None:
        ext = load_cfg()["defaults"]["extended"]
    out, vols, upper, requests = {}, {}, to_ms / 1000, 0
    for iv, reach_days, chunk_days in GRAINS:
        lower = max(frm_ms / 1000, now - reach_days * 86400)
        a = lower
        while upper - a >= 60:
            e = min(upper, a + chunk_days * 86400)
            try:
                res = chart(sym, f"interval={iv}&period1={int(a)}&period2={int(e) + 60}"
                                 + ("&includePrePost=true" if ext and iv != "1d" else ""))
                requests += 1
                for t, c in bars(res):
                    if frm_ms < t <= to_ms:
                        out[t] = c
                if iv != "1d":                        # a daily bar's volume says nothing about the minutes
                    for r in vol_bars(res):
                        if frm_ms < r[0] <= to_ms:
                            vols[r[0]] = r
            except Exception as ex:
                log(f"{sym}: no {iv} data for {ny_day(a * 1000)}..{ny_day(e * 1000)} ({ex})")
            a = e
        upper = min(upper, lower)
        if upper <= frm_ms / 1000:
            break
    return sorted([t, c] for t, c in out.items()), [vols[t] for t in sorted(vols)], requests


def refresh_daily(sym, days, log=print):
    """Official open and close of each session (Yahoo's daily bars) into meta.json.
    Crypto: Yahoo's daily bars are UTC days, so the first and last stored price of each
    New York day are used instead (the same days the page and the store use)."""
    meta = load_meta(sym)
    if all_day(meta):
        daily = {}
        for d in day_files(sym)[-(days + 6):]:
            pts = load_day(sym, d)
            if pts:
                daily[d] = [pts[0][1], pts[-1][1]]
        meta["daily"] = daily
        save_meta(sym, meta)
        return meta
    try:
        res = chart(sym, f"interval=1d&range={'3mo' if days <= 80 else '1y' if days <= 360 else '2y'}&events=split")
        q = res["indicators"]["quote"][0]
        daily = meta.get("daily", {})
        for t, o, c in zip(res.get("timestamp") or [], q["open"], q["close"]):
            if o and c:
                daily[ny_day(t * 1000)] = [round(o, 4), round(c, 4)]   # always in today's shares
        meta["daily"] = daily
        splits = {t: r for t, r in meta.get("splits", [])}
        for sp in ((res.get("events") or {}).get("splits") or {}).values():
            if sp.get("numerator") and sp.get("denominator"):
                splits[sp["date"] * 1000] = sp["numerator"] / sp["denominator"]
        meta["splits"] = sorted([t, r] for t, r in splits.items())
        save_meta(sym, meta)
    except Exception as ex:
        log(f"{sym}: could not read daily open/close ({ex})")
    return meta


def meta_from_yahoo(sym):
    m = chart(sym, "interval=1d&range=1d")["meta"]   # a longer range gives the close before the range
    meta = load_meta(sym)
    meta.update({"name": m.get("longName") or m.get("shortName"), "currency": m.get("currency"),
                 "prevClose": m.get("chartPreviousClose"), "type": m.get("instrumentType")})
    save_meta(sym, meta)
    return meta


def catch_up(sym, days, log=print):
    """Fill the gap from the last stored price (or `days` back) to now, and load older
    prices when the history should reach further back than the store does."""
    want_from = now_ms() - days * 86400000
    first, last = first_point(sym), last_point(sym)
    if first and first[0] - want_from > 86400000:
        meta = load_meta(sym)
        tried = meta.get("history_from")           # don't ask again for what Yahoo didn't have
        if tried is None or want_from < tried - 86400000:
            pts, vols, n = fill(sym, want_from, first[0] - 1, log)
            merge_into(sym, pts)
            merge_vol(sym, vols)
            meta["history_from"] = want_from
            save_meta(sym, meta)
            log(f"{sym}: loaded {len(pts)} older prices back to {ny_day(want_from)} with {n} request(s)")
    meta = load_meta(sym)
    if load_cfg()["defaults"]["extended"] and not meta.get("ext_from"):
        if first and last:   # days stored before extended hours were kept: add their pre-market and after hours
            pts, _, n = fill(sym, max(first[0], want_from) - 1, last[0], log, ext=True)
            pts = [p for p in pts if not in_regular(p[0])]
            merge_into(sym, pts)
            log(f"{sym}: added {len(pts)} pre-market and after-hours prices with {n} request(s)")
        meta["ext_from"] = want_from
        save_meta(sym, meta)
    if first and last and not meta.get("vol_from"):
        # days stored before volume was kept: Yahoo still has it for about 60 days, in coarser bars further back
        _, vols, n = fill(sym, max(first[0], want_from) - 1, last[0], log)
        merge_vol(sym, vols)
        meta["vol_from"] = want_from
        save_meta(sym, meta)
        log(f"{sym}: added {len(vols)} volume bars with {n} request(s)")
    frm = last[0] if last else want_from
    lv = last_vol(sym)
    vfrm = min(frm, lv) if lv and frm - lv < 86400000 else frm   # also the minutes since the last volume read
    pts, vols, n = fill(sym, vfrm, now_ms(), log)
    pts = [p for p in pts if p[0] > frm]
    append(sym, pts)
    merge_vol(sym, vols)
    if not first:                    # a new company: that fill brought the volume of the whole history
        meta = load_meta(sym)
        meta["vol_from"] = want_from
        save_meta(sym, meta)
    if pts:
        log(f"{sym}: filled {len(pts)} prices from {ny_day(frm)} with {n} request(s)")
    if last:
        refill(sym, max(want_from, now_ms() - REFILL_DAYS * 86400000), frm, log)
    return pts


def refill(sym, frm, to, log=print):
    """Fill the holes of the last days (the tracker was stopped, a request failed): Yahoo's
    1-minute bars, pre-market and after hours included, go in only for the minutes that
    have no stored price, so the finer prices the tracker took stay as they were."""
    pts, vols, n = fill(sym, frm, to, log)
    have = set()
    for d in sorted({ny_day(t) for t, _ in pts}):
        have |= {t // 60000 for t, _ in load_day(sym, d)}
    new = [p for p in pts if p[0] // 60000 not in have]
    merge_into(sym, new)
    merge_vol(sym, vols)
    if new:
        log(f"{sym}: filled {len(new)} missing minutes of the last {REFILL_DAYS} days with {n} request(s)")
    return new


def extend_all(c, log=print, tracks=None):
    """After the history length grew: load older prices for every company, rewrite its history."""
    for e in c["symbols"]:
        sym = e["symbol"]
        catch_up(sym, c["defaults"]["days"], log)
        if tracks and sym in tracks:
            tracks[sym].hist_version = write_hist(sym, tracks[sym].session, c["defaults"]["page_days"])
        else:
            write_static(sym, c, "stopped")


# ---------------------------------------------------------------- page outputs

def session_of(sym):
    days = day_files(sym)
    return days[-1] if days else ny_day(now_ms())


def write_hist(sym, session, days=0):
    """Days before the session, at most 1 point per minute: every stored day, or only the
    last `days` of them (stock config --page-days)."""
    since = ny_day(now_ms() - days * 86400000) if days else ""
    out = []
    for d in day_files(sym):
        if since <= d < session:
            last_min = None
            for t, p in load_day(sym, d):
                m = t // 60000
                if m == last_min:
                    out[-1] = [t, p]
                else:
                    out.append([t, p])
                last_min = m
    vol = [r for d in day_files(sym) if since <= d < session for r in load_vol(sym, d)]
    meta = load_meta(sym)
    fix = split_fix(meta)
    if fix:
        out, vol = fix(out, vol)
    version = f"{session}-{len(out)}-{out[-1][0] if out else 0}-{len(vol)}-{len(meta.get('splits') or [])}"
    wjs(f"hist-{sym}.js", "onHist", {"symbol": sym, "version": version, "bars": out, "vol": vol})
    return version


def split_fix(meta):
    """After a split, Yahoo's minute bars are unreliable: a bar before it comes in today's
    shares only when the request reaches past the split, a bar after it can come back in the
    old shares, and volume is never converted. Returns fix(pts, vol) -> (pts, vol) in today's
    shares, or None when there was no split. Each price is set to whichever reading (as is,
    or times or divided by a split ratio) lands nearest that day's official close (the daily
    bars are always in today's shares); volume before a split is multiplied by its ratio."""
    splits, daily = meta.get("splits") or [], meta.get("daily") or {}
    if not splits or not daily:
        return None
    cands = {1.0}
    for _, r in splits:
        cands |= {c * r for c in cands} | {c / r for c in cands}
    days = sorted(daily)
    ref_of, small = {}, all(abs(math.log(r)) < 0.7 for _, r in splits)   # 2:1 or finer

    def ref(day):
        if day not in ref_of:
            i = bisect.bisect_right(days, day) - 1
            ref_of[day] = daily[days[i]][1] if i >= 0 else daily[days[0]][1]
        return ref_of[day]

    def factor(t, p):
        return min(cands, key=lambda f: abs(math.log(p / f / ref(ny_day(t)))))

    def fix(pts, vol):
        f = [factor(t, p) for t, p in pts]
        if small:   # close ratios: one reading per day, by majority, so a wild minute can't flip alone
            by_day = {}
            for (t, _), x in zip(pts, f):
                by_day.setdefault(ny_day(t), []).append(x)
            pick = {d: max(set(xs), key=xs.count) for d, xs in by_day.items()}
            f = [pick[ny_day(t)] for t, _ in pts]
        out_p = [[t, round(p / x, 4)] for (t, p), x in zip(pts, f)]
        out_v = []
        for t, typ, v in vol:
            later = math.prod(r for ts, r in splits if ts > t)
            out_v.append([t, round(typ / factor(t, typ), 4), round(v * later)])
        return out_p, out_v
    return fix


def prev_close(meta, session):
    """Close of the session before `session`, from the daily bars. Yahoo's quick quote
    (chartPreviousClose) is only the fallback: it has been seen off (COST, $30 out on
    2026-11-24 while the daily bars and the minute prices agreed)."""
    daily = meta.get("daily") or {}
    before = [d for d in daily if d < session]
    return daily[max(before)][1] if before else meta.get("prevClose")


def write_data(sym, *, pts, session, meta, alarms, state, every, hist_version, err=None, days=DEFAULTS["days"], vol=None):
    vol = load_vol(sym, session) if vol is None else vol
    fix = split_fix(meta)
    if fix:
        pts, vol = fix(pts, vol)
    prices = [p for _, p in pts]
    o, c = regular(session, all_day(meta))
    reg = [p for t, p in pts if o <= t < c]      # high and low are the regular session's, as quoted
    pc = prev_close(meta, session)
    # quotePrevClose: none for crypto, whose Yahoo quote counts UTC days
    obj = {"symbol": sym, "name": meta.get("name"), "currency": meta.get("currency"),
           "prevClose": pc, "quotePrevClose": None if all_day(meta) else meta.get("prevClose"), "session": session,
           "high": max(reg) if reg else None, "low": min(reg) if reg else None, "regular": [o, c],
           "points": pts, "volume": vol, "state": state, "every": every,
           "updated": now_ms(), "error": err, "histVersion": hist_version, "allDay": all_day(meta),
           # official open/close per session, for the days the page can show
           "daily": {d: v for d, v in (meta.get("daily") or {}).items() if d >= ny_day(now_ms() - (days + 5) * 86400000)}}
    wjs(f"data-{sym}.js", "onFeed", obj)
    write_mine(sym, entry(load_cfg(), sym) or {}, {akey(a): a.get("hits", []) for a in alarms})
    last = prices[-1] if prices else None
    wjs(f"quote-{sym}.js", "onQuote", {
        "symbol": sym, "price": last, "prevClose": pc, "state": state,
        "every": every, "updated": obj["updated"],
        "alarmHit": last is not None and any(hit(a, last) for a in alarms)})


def write_mine(sym, e, hits=None):
    """mine-SYM.js, the page's alarms and markers, from the saved list (not a tracker's copy, which
    lags behind an edit until its next poll); hits by alarm key, read from the store when not given."""
    hits = load_hits(sym, session_of(sym)) if hits is None else hits
    alarms = [{**a, "price": level_of(a), "hits": hits.get(akey(a), [])} for a in e.get("alarms") or []]
    wjs(f"mine-{sym}.js", "onMine", {"symbol": sym, "alarms": alarms, "markers": [norm_marker(m) for m in e.get("markers") or []]})


def write_static(sym, c, state):
    """Outputs for a company the tracker isn't polling (stopped, just added)."""
    e = entry(c, sym)
    session = session_of(sym)
    hv = write_hist(sym, session, c["defaults"]["page_days"])
    hits = load_hits(sym, session)
    alarms = [{"price": None, **a, "armed": False, "hits": hits.get(akey(a), [])} for a in e.get("alarms", [])]
    write_data(sym, days=c["defaults"]["days"], pts=load_day(sym, session), session=session, meta=load_meta(sym), alarms=alarms,
               state=state, every=e.get("every"), hist_version=hv)


def level_of(a):
    """An alarm's price; None on a moving average (it moves) and on volume (it has none)."""
    return None if a.get("ma") or a.get("vol") else float(a["price"])


def hit(a, p):
    if a["price"] is None:       # an average without enough bars yet
        return False
    return p >= a["price"] if a["op"] == ">=" else p <= a["price"]


def rearm(a, p):
    if a["price"] is None:
        return False
    if a.get("ma"):              # back on the other side of the average by half a percent
        return p < a["price"] * 0.995 if a["op"] == ">=" else p > a["price"] * 1.005
    return p < a["price"] - 1 if a["op"] == ">=" else p > a["price"] + 1


# ---------------------------------------------------------------- moving averages, for the alarms on them

MA_BARS = {"1m": 60000, "5m": 300000, "1h": 3600000, "1d": 0}


class Average:
    """One moving average, fed a company's prices in order. The same bars and rules as the page's
    maCompute(): bars start at the open, day bars are the regular session's and end at the official close,
    and the bar being made counts with the price so far."""
    def __init__(self, ma, meta, days):
        self.n, self.ms, self.ema = ma["n"], MA_BARS[ma["bar"]], ma["type"] == "EMA"
        self.allday, self.daily = all_day(meta), meta.get("daily") or {}
        self.since = ny_day(now_ms() - (days + 5) * 86400000)      # the days the page knows official closes of
        self.last, self.e = collections.deque(maxlen=self.n), None  # the last n closes, the exponential average
        self.day = self.bar = self.price = self.kind = None
        self.coarse = False

    def close(self, v):
        if self.e is not None:
            self.e += 2 / (self.n + 1) * (v - self.e)
        self.last.append(v)
        if self.e is None and len(self.last) == self.n:
            self.e = sum(self.last) / self.n

    def official(self):
        v = self.daily.get(self.day) if self.day >= self.since else None
        return v[1] if v else self.price

    def start_day(self, day, pts):
        """pts: what is stored of the day, to see whether its prices are fine enough for the bar size."""
        if not self.ms:
            if self.day is None:         # official closes from before the first stored price
                for d in sorted(self.daily):
                    if self.since <= d < day:
                        self.close(self.daily[d][1])
            elif self.bar is not None:
                self.close(self.official())
                self.bar = None
        self.day = day
        self.o, self.c = regular(day, self.allday)
        if self.ms:
            reg = [t for t, _ in pts if self.o <= t < self.c]
            gaps = sorted(b - a for a, b in zip(reg, reg[1:]))
            self.coarse = bool(gaps) and gaps[len(gaps) // 2] > self.ms * 1.5
            if self.coarse:
                self.last.clear()
                self.e = self.bar = None

    def feed(self, t, p):
        self.kind = None if self.o <= t < self.c else "pre" if t < self.o else "post"
        if not self.ms:
            if not self.kind:
                self.bar, self.price = self.day, p
            return
        if self.coarse:
            return
        frm = {"pre": self.o - int(PRE * 1000), "post": self.c}.get(self.kind, self.o)
        b = frm + (t - frm) // self.ms * self.ms
        if self.bar is not None and b != self.bar:
            self.close(self.price)
        self.bar, self.price = b, p

    def value(self):
        """The average as it stands after the last price fed, or None without enough bars."""
        if self.coarse:
            return None
        if self.bar is None:             # day bars, before the open
            return None if len(self.last) < self.n else self.e if self.ema else sum(self.last) / self.n
        if len(self.last) < self.n - 1:
            return None
        if self.ema and self.e is not None:
            return self.e + 2 / (self.n + 1) * (self.price - self.e)
        return (sum(list(self.last)[-(self.n - 1):]) + self.price) / self.n


def average_of(sym, ma, meta, days, session, pts):
    """An Average fed with every stored price, up to the session's."""
    av, fix = Average(ma, meta, days), split_fix(meta)
    for day in [d for d in day_files(sym) if d < session] + [session]:
        ps = pts if day == session else load_day(sym, day)
        if day != session:               # one price per minute, as the page has them
            ps = list({t // 60000: [t, p] for t, p in ps}.values())
        if not ps:
            continue
        if fix:
            ps = fix(ps, [])[0]
        av.start_day(day, ps)
        for t, p in ps:
            av.feed(t, p)
    return av


# ---------------------------------------------------------------- the tracker process

def tracker_pid():
    try:
        pid = int(open(PIDF).read())
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            if b"stock.py" in f.read():
                return pid
    except (OSError, ValueError):
        pass
    return None


def log(msg):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), msg, flush=True)


MAILF = os.path.join(HERE, "mail.json")   # {"to", "account"}: kept out of git, the address is private


def load_mail():
    try:
        m = json.load(open(MAILF))
        return m if m.get("on", True) and m.get("to") else None
    except (OSError, ValueError):
        return None


def cmd_mail(a):
    m = {}
    try:
        m = json.load(open(MAILF))
    except (OSError, ValueError):
        pass
    if a.to:
        m.update(to=a.to, account=a.account or m.get("account") or 1, on=True)
    elif a.account:
        m["account"] = a.account
    if a.state:
        m["on"] = a.state == "on"
    if m:
        wjson(MAILF, m)
        os.chmod(MAILF, 0o600)
    cur = load_mail()
    print(f"emails {'on: to ' + cur['to'] + ' from gic account ' + str(cur['account']) if cur else 'off'}\n"
          f"  sent when an alarm goes off; after a buy alarm (<=) again for every {FALL_STEP:g}% it falls further;\n"
          f"  and when a company you bought (a \"bought\" marker, or a buy alarm gone off) falls {FAST_PCT:g}% within {FAST_MIN} minutes (once per 30 min)")
    if a.test and cur:
        send_mail(cur["to"], cur["account"], "stock-watch: test", "Emails from the stock tracker reach you.")
        time.sleep(15)


def send_mail(to, account, subject, body):
    """Sends in the background (3 tries, a minute apart) so a slow mail server never stalls the prices."""
    def go():
        for n in range(3):
            try:
                subprocess.run([MAIL, "-s", str(account), "send", "--to", to, "--subject", subject, "--body", body],
                               check=True, capture_output=True, timeout=90)
                log(f"mail sent: {subject}")
                return
            except Exception as ex:
                log(f"mail failed (try {n + 1}): {subject}: {getattr(ex, 'stderr', b'') or ex}")
                time.sleep(60)
    threading.Thread(target=go, daemon=True).start()


class Track:
    def __init__(self, sym, c):
        self.sym = sym
        days = c["defaults"]["days"]
        try:
            self.meta = meta_from_yahoo(sym)
        except Exception as ex:
            log(f"{sym}: could not read company info ({ex})")
            self.meta = load_meta(sym)
        catch_up(sym, days, log)
        self.session = session_of(sym)
        self.pts = load_day(sym, self.session)
        self.page_days = c["defaults"]["page_days"]
        self.hist_version = write_hist(sym, self.session, self.page_days)
        self.days = days
        self.meta = refresh_daily(sym, days, log)
        self.allday, self.state = all_day(self.meta), None
        self.err, self.next_due = None, 0
        self.falls, self.fast_at = {}, 0
        self.vol, self.vol_due = load_vol(sym, self.session), time.time() + VOL_EVERY
        self.configure(entry(c, sym))

    def configure(self, e):
        # "falling fast" emails only for what you hold: a marker labelled "bought", or a buy alarm gone off
        self.watch = any(m.get("cat") == "bought" or "bought" in m.get("label", "").lower()
                         for m in e.get("markers", [])) or bool(getattr(self, "falls", {}))
        self.every = max(MIN_EVERY, int(e.get("every") or DEFAULTS["every"]))
        self.vol_every = max(MIN_VOL_EVERY, int(e.get("vol_every") or VOL_EVERY))
        self.vol_due = min(self.vol_due, time.time() + self.vol_every)
        hits = load_hits(self.sym, self.session)
        cur = self.pts[-1][1] if self.pts else None
        old = {akey(a): a for a in getattr(self, "alarms", [])}
        self.alarms = []
        saved = [{**a, "price": level_of(a)} for a in e.get("alarms", [])]
        self.levels(saved)
        for a in saved:
            k = akey(a)
            if a.get("vol"):             # only minutes from now on; one already busy doesn't count as news
                a["since"] = old[k]["since"] if k in old else now_ms() // 60000 * 60000
                a["busy"] = old[k]["busy"] if k in old else max((t for t, _, v in self.vol if v >= a["vol"]), default=0)
            armed = not a.get("vol") and (old[k]["armed"] if k in old else (cur is None or not hit(a, cur)))
            self.alarms.append({**a, "armed": armed, "hits": hits.get(k, [])})

    def levels(self, alarms, new=None):
        """Set the price of the alarms on moving averages: where the average (or the % off it) stands now.
        new: the price just added. The averages are worked out afresh for a new session or new history."""
        sig = (self.session, self.hist_version, self.days, id(self.meta))
        if getattr(self, "avg_sig", None) != sig:
            self.avg_sig, self.avgs = sig, {}
        keys = {ma_key(a["ma"]): a["ma"] for a in alarms if a.get("ma")}
        self.avgs = {k: v for k, v in self.avgs.items() if k in keys}
        for k, ma in keys.items():
            try:
                if k not in self.avgs:
                    self.avgs[k] = average_of(self.sym, ma, self.meta, self.days, self.session, self.pts)
                elif new:
                    self.avgs[k].feed(*new)
            except Exception as ex:      # never let an average stop the prices and the other alarms
                self.avgs.pop(k, None)
                log(f"{self.sym}: could not work out {k}: {ex!r}")
        for a in alarms:
            if a.get("ma"):
                av = self.avgs.get(ma_key(a["ma"]))
                v = av.value() if av else None
                a["price"] = None if v is None else round(v * (1 + a["off"] / 100), 4)

    def tick(self, t, p, prev_close, days):
        day = ny_day(t)
        if day < self.session:           # at the open Yahoo's batch answer still carries yesterday's close
            return
        if day != self.session:          # a new trading day (crypto: midnight in New York)
            self.session, self.pts, self.vol = day, [], []
            self.hist_version = write_hist(self.sym, day, self.page_days)
            if self.allday:              # yesterday's last price becomes the previous close
                self.meta = refresh_daily(self.sym, days, log)
            for a in self.alarms:
                a["hits"] = []
        if prev_close and not self.allday and prev_close != self.meta.get("prevClose"):
            self.meta["prevClose"] = prev_close
            save_meta(self.sym, self.meta)
        if self.pts and t <= self.pts[-1][0]:
            return
        self.pts.append([t, p])
        append(self.sym, [[t, p]])
        self.levels(self.alarms, (t, p))
        fired = False
        for a in self.alarms:
            if a["armed"] and hit(a, p):
                a["armed"] = False
                a["hits"].append([t, p])
                fired = True
                subprocess.Popen([SAY, a["say"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                log(f"ALARM {self.sym} {akey(a)} at {p}" + (f" (level {a['price']})" if a.get("ma") else ""))
                self.email(f"{self.sym} {p:,.2f}: {a['say']}", t, p,
                           f"Alarm {a['op']} {a['price']:,.2f}{' (' + ma_words(a) + ')' if a.get('ma') else ''} went off.")
                if a["op"] == "<=":      # a buy: follow the price down from here
                    self.watch = True
                    self.falls[akey(a)] = {"say": a["say"], "from": a["price"],
                                           "next": min(a["price"], p) * (1 - FALL_STEP / 100)}
            elif not a["armed"] and rearm(a, p):
                a["armed"] = True
        for f in self.falls.values():
            if p <= f["next"]:
                pct = (p / f["from"] - 1) * 100
                self.email(f"{self.sym} still falling: {p:,.2f}, {pct:+.1f}% below {f['from']:,.2f}", t, p,
                           f"After the alarm \"{f['say']}\" at {f['from']:,.2f} the price kept falling.\n"
                           f"Next email if it reaches {p * (1 - FALL_STEP / 100):,.2f}.")
                f["next"] = p * (1 - FALL_STEP / 100)
        if self.watch and t / 1000 - self.fast_at > 1800:
            recent = [q for tq, q in self.pts if tq >= t - FAST_MIN * 60000]
            top = max(recent)
            if (1 - p / top) * 100 >= FAST_PCT:
                self.fast_at = t / 1000
                self.email(f"{self.sym} falling fast: {p:,.2f}, {(p / top - 1) * 100:+.1f}% in {FAST_MIN} min", t, p,
                           f"It was {top:,.2f} within the last {FAST_MIN} minutes. (At most one of these per company every 30 min.)")
        if fired:
            self.save_hits()

    def save_hits(self):
        wjson(os.path.join(sdir(self.sym), f"hits-{self.session}.json"),
              {akey(a): a["hits"] for a in self.alarms})

    def check_vol(self):
        """The alarms on volume: at least that many shares in one minute. The opening minute and the closing auction
        are left out: they are huge every day, and Yahoo's may hold the trades of before the open and after the close.
        The minute still going on counts as soon as it gets there. Again only after VOL_QUIET minutes under the level."""
        fired = False
        for a in self.alarms:
            if not a.get("vol"):
                continue
            for t, _, v in self.vol:
                if t <= a["busy"] or t < a["since"] or v < a["vol"]:
                    continue
                o, c = regular(ny_day(t), self.allday)
                if not self.allday and not o + 60000 <= t < c:
                    continue
                again, a["busy"] = t - a["busy"] <= VOL_QUIET * 60000, t
                if again:
                    continue
                fired = True
                a["hits"].append([t, v, now_ms()])
                late = now_ms() - t > (VOL_LATE + 1) * 60000
                log(f"ALARM {self.sym} {akey(a)}: {v:,} in the minute of {datetime.fromtimestamp(t / 1000):%H:%M}" + (" (learned late, not spoken)" if late else ""))
                if late:
                    continue
                subprocess.Popen([SAY, a["say"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                if self.pts:
                    self.email(f"{self.sym} volume {short(v)} in a minute: {a['say']}", now_ms(), self.pts[-1][1],
                               f"{v:,} traded in the minute of {datetime.fromtimestamp(t / 1000):%H:%M}; the alarm is at {a['vol']:,}.")
        if fired:
            self.save_hits()

    def email(self, subject, t, p, what):
        mail = load_mail()
        if not mail:
            return
        def ago(mins):
            old = [q for tq, q in self.pts if tq <= t - mins * 60000]
            return f"{old[-1]:,.2f} ({(p / old[-1] - 1) * 100:+.2f}%)" if old else "—"
        pc = self.meta.get("prevClose")
        local = datetime.fromtimestamp(t / 1000)
        body = (f"{what}\n\n{self.sym} {p:,.2f}"
                + (f", {(p / pc - 1) * 100:+.2f}% since the last close ({pc:,.2f})" if pc else "") + "\n"
                f"15 min ago: {ago(15)}\n1 hour ago: {ago(60)}\n\n"
                f"{local:%H:%M:%S} here, {local.astimezone(NY):%H:%M} New York.\n"
                f"Your orders are not visible to the tracker: check the broker's app to see whether one filled.\n")
        send_mail(mail["to"], mail["account"], subject, body)

    def add_vol(self, rows):
        if rows:
            merge_vol(self.sym, rows)
            self.vol = load_vol(self.sym, self.session)
            self.check_vol()

    def refresh_vol(self, ext):
        """The volume bars since the last one read (it may have grown since), one request."""
        now = int(time.time())
        frm = (self.vol[-1][0] // 1000 - 60) if self.vol else now - 7200
        res = chart(self.sym, f"interval=1m&period1={max(frm, now - 86400)}&period2={now + 60}"
                              + ("&includePrePost=true" if ext else ""))
        self.add_vol(vol_bars(res))
        self.vol_due = now + self.vol_every

    def show(self, state):
        """Write the page's files when the state changes (a closed company doesn't need rewriting every loop)."""
        if state != self.state:
            self.write(state)

    def write(self, state):
        self.state = state
        write_data(self.sym, days=self.days, pts=self.pts, vol=self.vol, session=self.session, meta=self.meta, alarms=self.alarms,
                   state=state, every=getattr(self, "shown_every", self.every), hist_version=self.hist_version, err=self.err)


class Api(BaseHTTPRequestHandler):
    """POST /alarm {token, symbol, op, price, say}   POST /alarm/remove {token, symbol, op, price}
    On a moving average, instead of price: ma {type, n, bar} and off, the % from it (0, -20...).
    On volume, instead of price: vol, the shares traded in one minute."""
    token = None

    def reply(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        for k, v in (("Access-Control-Allow-Origin", "*"), ("Access-Control-Allow-Methods", "POST"),
                     ("Access-Control-Allow-Headers", "Content-Type"), ("Access-Control-Allow-Private-Network", "true")):
            self.send_header(k, v)
        self.end_headers()

    def do_POST(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 4096:
                return self.reply(413, {"error": "too large"})
            req = json.loads(self.rfile.read(n) or b"{}")
            if not isinstance(req, dict) or not secrets.compare_digest(str(req.get("token", "")), Api.token):
                return self.reply(403, {"error": "bad token: reload the page"})
            sym = str(req.get("symbol", "")).upper()
            if self.path == "/alarm":
                a = (make_vol_alarm(sym, req["vol"], req.get("say")) if req.get("vol") is not None else
                     make_ma_alarm(sym, req.get("op"), req["ma"], req.get("off"), req.get("say")) if req.get("ma") else
                     make_alarm(sym, req.get("op"), req.get("price"), req.get("say")))
                alarms = edit_alarms(sym, add=[a])
                log(f"{sym}: alarm {akey(a)} \"{a['say']}\" set from the page")
            elif self.path == "/marker":
                ms = edit_markers(sym, add=req)
                return self.reply(200, {"ok": True, "markers": ms})
            elif self.path == "/marker/remove":
                ms = edit_markers(sym, remove_t=req.get("t"))
                return self.reply(200, {"ok": True, "markers": ms})
            elif self.path == "/settings":
                settings, note = edit_settings(req.get("add") or [], req.get("remove") or [], req.get("days"))
                log(f"ranges set from the page: {' '.join(settings['ranges'])}, {settings['days']} days")
                return self.reply(200, {"ok": True, **settings, "note": note})
            elif self.path == "/alarm/remove":
                key = akey(make_vol_alarm(sym, req["vol"]) if req.get("vol") is not None else
                           make_ma_alarm(sym, req.get("op"), req["ma"], req.get("off")) if req.get("ma") else
                           {"op": req.get("op"), "price": req.get("price")})
                alarms = edit_alarms(sym, remove=[key])
                log(f"{sym}: alarm {key} removed from the page")
            else:
                return self.reply(404, {"error": "unknown"})
            self.reply(200, {"ok": True, "alarms": alarms})
        except (ValueError, TypeError, KeyError) as ex:
            self.reply(400, {"error": str(ex)})

    def log_message(self, *a):
        pass


def start_api(port):
    Api.token = secrets.token_urlsafe(18)
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", port), Api)
    except OSError as ex:
        log(f"alarm editing from the page unavailable: port {port} busy ({ex})")
        return
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    with open(os.path.join(HERE, "api.js"), "w") as f:
        f.write("window.API = " + json.dumps({"url": f"http://127.0.0.1:{port}", "token": Api.token}) + ";\n")
    log(f"pages can edit alarms via 127.0.0.1:{port}")


def stop_api():
    with open(os.path.join(HERE, "api.js"), "w") as f:
        f.write("window.API = null;\n")


def market_period(sym):
    """(start, end) of the current or latest regular session, unix seconds, from Yahoo.
    Before the open Yahoo may still report yesterday's session: on a weekday before 16:00
    New York time, assume today's regular 9:30-16:00 session then."""
    d = spark([sym], "range=1d&interval=1m")[sym]
    start, end = d["start"], d["end"]
    ny = datetime.now(NY)
    if end < time.time() and ny.weekday() < 5 and ny.hour < 16:
        start = ny.replace(hour=9, minute=30, second=0, microsecond=0).timestamp()
        end = ny.replace(hour=16, minute=0, second=0, microsecond=0).timestamp()
    return start, end


def run():
    global BUCKET
    if tracker_pid():
        log("tracker already running")
        return
    with open(PIDF, "w") as f:
        f.write(str(os.getpid()))
    tracks, c, mtime = {}, None, 0

    def shutdown(state):
        stop_api()
        for tr in tracks.values():
            tr.write(state)
        try:
            os.remove(PIDF)
        except OSError:
            pass

    def on_term(*_):
        log("stopped")
        shutdown("stopped")
        sys.exit(0)
    signal.signal(signal.SIGTERM, on_term)
    signal.signal(signal.SIGINT, on_term)

    period, period_at, days_seen, was_outside = None, 0, None, False
    stocks_done = False          # after hours over: the stocks are done for the day (crypto goes on)
    log("tracker started")
    start_api(load_cfg()["defaults"]["port"])
    while True:
        if cfg_mtime() != mtime:
            with CFG_LOCK:
                mtime = cfg_mtime()
                c = load_cfg()
            BUCKET = Bucket(c["defaults"]["budget"]) if BUCKET.rate * 3600 != c["defaults"]["budget"] else BUCKET
            want = {e["symbol"]: e for e in c["symbols"] if e.get("tracking")}
            for sym in [s for s in tracks if s not in want]:
                tracks.pop(sym).write("stopped")
                log(f"{sym}: tracking stopped")
            if days_seen is not None and c["defaults"]["days"] > days_seen:
                log(f"history length now {c['defaults']['days']} days: loading older prices")
                extend_all(c, log, tracks)
            for tr in tracks.values():
                if tr.page_days != c["defaults"]["page_days"]:
                    tr.page_days = c["defaults"]["page_days"]
                    tr.hist_version = write_hist(tr.sym, tr.session, tr.page_days)
            days_seen = c["defaults"]["days"]
            for tr in tracks.values():
                tr.days = days_seen
            for sym, e in want.items():
                if sym in tracks:
                    tracks[sym].configure(e)
                else:
                    log(f"{sym}: tracking started, every {e.get('every')}s")
                    tracks[sym] = Track(sym, c)
                    tracks[sym].write("tracking")
            for sym, every in zip(want, vol_everies(list(want.values()), c["defaults"]["budget"])):
                tracks[sym].vol_every = every
                tracks[sym].vol_due = min(tracks[sym].vol_due, time.time() + every)
            if not tracks:
                log("nothing to track, tracker exiting")
                shutdown("stopped")
                return

        stocks = [tr for tr in tracks.values() if not tr.allday]
        coins = [tr for tr in tracks.values() if tr.allday]     # crypto: polled around the clock
        now = time.time()
        ext = c["defaults"]["extended"]
        stock_on, outside = False, False
        # what the crypto polls use of the budget is not there for the stocks' extended-hours requests
        sbudget = max(c["defaults"]["budget"] - est_per_hour([t.every for t in coins], [t.vol_every for t in coins]), c["defaults"]["budget"] // 4)
        if stocks:
            if not period or now - period_at > 1800:
                try:
                    period, period_at = market_period(stocks[0].sym), now
                    wjs("market.js", "onMarket", {"start": period[0], "end": period[1],
                                                  "pre": period[0] - PRE, "post": period[1] + POST,
                                                  "extended": c["defaults"]["extended"]})
                    if now > period[0] and not stocks_done:   # today's open is known once trading started
                        for tr in stocks:
                            tr.meta = refresh_daily(tr.sym, tr.days, log)
                except Exception as ex:
                    log(f"could not read market hours ({ex})")
                    period, period_at = period or (0, 1e12), now
            start, end = period
            first, last = (start - PRE, end + POST) if ext else (start, end)
            if now > last + 300:
                if not stocks_done:
                    log(f"{'after hours over' if ext else 'market closed'}"
                        + (", tracker exiting (history is filled up to now)" if not coins else
                           f": stocks wait for the next session, {' '.join(t.sym for t in coins)} tracked on"))
                    for tr in stocks:                  # keep the official close, and the last minutes' volume
                        tr.meta = refresh_daily(tr.sym, tr.days, log)
                        try:
                            tr.refresh_vol(ext)
                        except Exception as ex:
                            log(f"{tr.sym}: volume read failed: {ex}")
                    stocks_done = True
                if not coins:
                    shutdown("closed")
                    return
                for tr in stocks:
                    tr.show("closed")
            elif now < first - 60:
                for tr in stocks:
                    tr.show("waiting")
                if not coins:
                    time.sleep(min(30, first - 60 - now))
                    period = None if first - now < 120 else period
                    continue
                if first - now < 120:
                    period = None
            else:
                stock_on, stocks_done = True, False
                outside = not start <= now < end

        due = [tr for tr in coins if now >= tr.next_due]
        if stock_on:
            sdue = [tr for tr in stocks if now >= tr.next_due]
            if outside != was_outside:
                if outside:
                    log(f"{'pre-market' if now < start else 'after hours'}: one request per company, "
                        f"checks every {ext_every(len(stocks), min(t.every for t in stocks), sbudget)}s or more")
                was_outside = outside
            if outside:      # extended hours: a request per company, spaced to fit the budget
                n, budget = len(stocks), sbudget
                for tr in sdue:
                    every = ext_every(n, tr.every, budget)
                    try:
                        tp, vols = latest(tr.sym)
                        tr.add_vol(vols)
                        if tp:
                            tr.tick(tp[0], tp[1], None, c["defaults"]["days"])
                        tr.err = None
                        tr.next_due = (int(now) // every + 1) * every
                    except Exception as ex:
                        tr.err = str(ex)
                        log(f"{tr.sym}: poll failed: {ex}")
                        tr.next_due = now + 30
                    tr.shown_every = every
                    tr.write("tracking")
            else:
                due += sdue
        for i in range(0, len(due), SPARK_MAX):
            group = due[i:i + SPARK_MAX]
            try:
                res = spark([tr.sym for tr in group])
                for tr in group:
                    d = res.get(tr.sym) or {}
                    if d.get("close") and d.get("timestamp"):
                        tr.tick(d["timestamp"][-1] * 1000, round(d["close"][-1], 4),
                                d.get("chartPreviousClose"), c["defaults"]["days"])
                        tr.err = None
                    else:
                        tr.err = "no price in response"
            except Exception as ex:
                for tr in group:
                    tr.err = str(ex)
                log(f"poll failed: {ex}")
                for tr in group:                      # back off a little on errors
                    tr.next_due = now + 30
            for tr in group:
                tr.shown_every = tr.every
                tr.write("tracking")
                if tr.next_due <= now:
                    tr.next_due = (int(now) // tr.every + 1) * tr.every   # aligned, so polls coincide
        # the batch request carries no volume: read it per company, now and then
        # (the ones read most often first, so a round of all the others doesn't hold them up)
        for tr in sorted(coins + (stocks if stock_on and not outside else []), key=lambda t: t.vol_every):
            if time.time() >= tr.vol_due:
                try:
                    tr.refresh_vol(ext)
                except Exception as ex:
                    tr.vol_due = time.time() + 60
                    log(f"{tr.sym}: volume read failed: {ex}")
        active = coins + (stocks if stock_on else [])
        nxt = min(tr.next_due for tr in active) if active else time.time() + 1
        time.sleep(max(0.2, min(1.0, nxt - time.time())))


def ensure_tracker():
    pid = tracker_pid()
    if pid:
        return pid
    with open(LOG, "a") as out:
        p = subprocess.Popen([sys.executable, "-I", os.path.realpath(__file__), "_run"], cwd=HERE,
                             stdout=out, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                             start_new_session=True)
    return p.pid


def stop_tracker():
    pid = tracker_pid()
    if not pid:
        return False
    os.kill(pid, signal.SIGTERM)
    for _ in range(50):
        if not tracker_pid():
            break
        time.sleep(0.1)
    return True


# ---------------------------------------------------------------- commands

def fit_budget(c):
    """Stretch intervals of tracked companies until the estimated rate fits the budget."""
    tracked = [e for e in c["symbols"] if e.get("tracking")]
    budget = c["defaults"]["budget"]
    if not tracked:
        return
    est = est_entries(tracked)
    if est <= budget:
        return
    before = {e["symbol"]: e["every"] for e in tracked}
    while est_entries(tracked) > budget:
        for e in tracked:
            e["every"] = e["every"] + max(1, e["every"] // 4)
    print(f"! {est} requests/hour would exceed the budget of {budget}; intervals stretched:")
    for e in tracked:
        if e["every"] != before[e["symbol"]]:
            print(f"    {e['symbol']}: every {before[e['symbol']]}s -> {e['every']}s")


def resolve(c, syms):
    if not syms:
        return [e["symbol"] for e in c["symbols"]]
    known = {e["symbol"] for e in c["symbols"]}
    bad = [s for s in syms if s not in known]
    if bad:
        sys.exit(f"not in the list: {' '.join(bad)} (add with: stock add {' '.join(bad)})")
    return syms


def cmd_start(a):
    c = load_cfg()
    syms = resolve(c, [s.upper() for s in a.symbols])
    every = a.every or c["defaults"]["every"]
    if every < MIN_EVERY:
        sys.exit(f"--every must be at least {MIN_EVERY} seconds")
    if a.vol_every is not None and a.vol_every < MIN_VOL_EVERY:
        sys.exit(f"--vol-every must be at least {MIN_VOL_EVERY} seconds")
    for e in c["symbols"]:
        if e["symbol"] in syms:
            if a.vol_every is not None:
                e["vol_every"] = a.vol_every
            if not e.get("tracking"):
                e["since"] = now_ms()
            e["tracking"], e["every"] = True, every
    fit_budget(c)
    save_cfg(c)
    pid = tracker_pid()
    ensure_tracker()
    print(("tracker already running, it picks the change up now" if pid else "tracker started") +
          " — gaps are filled first, then prices every few seconds")
    time.sleep(4)
    cmd_status(a)


def cmd_stop(a):
    c = load_cfg()
    syms = resolve(c, [s.upper() for s in a.symbols])
    for e in c["symbols"]:
        if e["symbol"] in syms and e.get("tracking"):
            e["tracking"], e["since"] = False, now_ms()
    save_cfg(c)
    if not any(e.get("tracking") for e in c["symbols"]):
        stop_tracker()
    for s in syms:            # make the page show it even if the tracker isn't running
        if os.path.isdir(os.path.join(STORE, s)):
            write_static(s, c, "stopped")
    cmd_status(a)


def cmd_add(a):
    c = load_cfg()
    added = []
    for sym in [s.upper() for s in a.symbols]:
        if entry(c, sym):
            print(f"{sym}: already in the list")
            continue
        try:
            meta = meta_from_yahoo(sym)
        except Exception as ex:
            print(f"{sym}: not found on Yahoo Finance ({ex})")
            continue
        print(f"{sym}: {meta.get('name')} — loading {c['defaults']['days']} days of history...")
        catch_up(sym, c["defaults"]["days"], lambda m: print("   ", m))
        refresh_daily(sym, c["defaults"]["days"], lambda m: print("   ", m))
        c["symbols"].append({"symbol": sym, "tracking": False, "every": c["defaults"]["every"],
                             "since": now_ms(), "alarms": []})
        save_cfg(c)
        write_static(sym, c, "stopped")
        added.append(sym)
    if added and not a.no_start:
        cmd_start(argparse.Namespace(symbols=added, every=a.every, vol_every=None))
    elif added:
        cmd_status(a)


def cmd_remove(a):
    c = load_cfg()
    syms = resolve(c, [s.upper() for s in a.symbols])
    c["symbols"] = [e for e in c["symbols"] if e["symbol"] not in syms]
    save_cfg(c)
    if not any(e.get("tracking") for e in c["symbols"]):
        stop_tracker()
    for s in syms:
        for f in (f"data-{s}.js", f"hist-{s}.js", f"quote-{s}.js"):
            try:
                os.remove(os.path.join(HERE, f))
            except OSError:
                pass
    print(f"removed {' '.join(syms)} (its prices stay in store/; stock add brings it back)")


def make_alarm(sym, op, price, words=None):
    if op not in (">=", "<="):
        raise ValueError("the alarm needs >= (rises to) or <= (falls to)")
    price = round(float(price), 4)
    if not 0 < price < 1e7:
        raise ValueError("price out of range")
    words = re.sub(r"[\x00-\x1f]", " ", (words or "").strip())[:100]
    return {"op": op, "price": price,
            "say": words or f"{sym} {'reached' if op == '>=' else 'dropped below'} {price:g}"}


def short(v):
    """1234567 -> '1.23M'"""
    for n, u in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if v >= n:
            return f"{v / n:.2f}".rstrip("0").rstrip(".") + u
    return f"{v:g}"


def parse_count(s):
    """'500K', '1.2M', '250,000' -> a whole number"""
    m = re.fullmatch(r"([0-9]*\.?[0-9]+)([kmb]?)", str(s).replace(",", "").strip().lower())
    if not m:
        raise ValueError(f"not a number of shares: {s!r} (use e.g. 250000, 500K, 1.2M)")
    return round(float(m.group(1)) * {"": 1, "k": 1e3, "m": 1e6, "b": 1e9}[m.group(2)])


def make_vol_alarm(sym, vol, words=None):
    """An alarm on volume: at least `vol` shares traded in one minute."""
    vol = parse_count(vol)
    if not 1 <= vol <= 1e12:
        raise ValueError("the number of shares must be at least 1")
    words = re.sub(r"[\x00-\x1f]", " ", (words or "").strip())[:100]
    return {"op": ">=", "vol": vol, "say": words or f"{sym} volume is high"}


def ma_words(a):
    ma, off = a["ma"], a["off"]
    unit = {"1d": "day", "1h": "hour", "5m": "times 5 minute", "1m": "minute"}[ma["bar"]]
    return (f"{abs(off):g}% {'below' if off < 0 else 'above'} " if off else "") + f"its {ma['n']} {unit} average"


def make_ma_alarm(sym, op, ma, off=0, words=None):
    """An alarm on a moving average of this company, or on a line `off` % from it (-20: 20% below)."""
    if op not in (">=", "<="):
        raise ValueError("the alarm needs >= (rises to) or <= (falls to)")
    if not isinstance(ma, dict) or ma.get("type") not in ("SMA", "EMA") or ma.get("bar") not in MA_BARS \
            or type(ma.get("n")) is not int or not 2 <= ma["n"] <= 1000:
        raise ValueError("bad moving average")
    off = round(float(off or 0), 4)
    if not -100 < off <= 500:
        raise ValueError("the % from the average must be between -100 and 500")
    a = {"op": op, "ma": {k: ma[k] for k in ("type", "n", "bar")}, "off": off}
    words = re.sub(r"[\x00-\x1f]", " ", (words or "").strip())[:100]
    return {**a, "say": words or f"{sym} {'rose' if op == '>=' else 'fell'} to {ma_words(a)}"}


def edit_alarms(sym, add=(), remove=(), clear=False):
    """Add alarm dicts, remove by key (">=1095.0") or price; returns the company's alarms."""
    with CFG_LOCK:
        c = load_cfg()
        e = entry(c, sym)
        if not e:
            raise ValueError(f"{sym} is not in the list")
        if clear:
            e["alarms"] = []
        for r in remove:
            e["alarms"] = [x for x in e["alarms"] if akey(x) != r and (level_of(x) is None or str(float(x["price"])) != str(r))]
        for a in add:
            e["alarms"] = [x for x in e["alarms"] if akey(x) != akey(a)] + [a]
        e["alarms"].sort(key=lambda x: -(x.get("price") or 0))     # those on averages last
        save_cfg(c)
        write_mine(sym, e)       # the page reads it every 2 s: an edit must not wait for the next poll
    if not e.get("tracking"):
        write_static(sym, c, "stopped")
    return e["alarms"]


MARKER_CATS = ("bought", "sold", "track", "other")


def norm_marker(m):
    """A marker is {t, price, cat, label, details}. cat is bought / sold / track / other; label is the
    text shown for the category (your own words when cat is other); details is free text (shares, money).
    What the chart shows of them is the page's setting, the same for every marker.
    Older markers had only a label: their category is read from it."""
    clean = lambda v, n: re.sub(r"[\x00-\x1f]", " ", str(v or "").strip())[:n]
    label, cat = clean(m.get("label"), 80), m.get("cat")
    details = clean(m.get("details"), 200)
    if cat not in MARKER_CATS:
        mm = re.match(r"(?i)(bought|sold)\b\s*(.*)", label)
        if mm:
            cat, rest = mm.group(1).lower(), mm.group(2).strip()
            q = re.fullmatch(r"([0-9.]+)\s*(?:shares)?\s*(·\s*\$[0-9,.]+)?", rest)
            if q:   # "bought 25 · $2,218.33" from the statement import
                rest = f"{q.group(1)} shares" + (f" {q.group(2)}" if q.group(2) else "")
            details = details or rest
        else:
            cat = "other"
    if cat != "other":
        label = cat
    return {"t": int(m["t"]), "price": round(float(m["price"]), 4), "cat": cat, "label": label or "marker",
            "details": details}


def edit_markers(sym, add=None, remove_t=None):
    """Markers are notes pinned to the chart, e.g. where you bought (see norm_marker)."""
    with CFG_LOCK:
        c = load_cfg()
        e = entry(c, sym)
        if not e:
            raise ValueError(f"{sym} is not in the list")
        ms = e.setdefault("markers", [])
        if remove_t is not None:
            ms[:] = [m for m in ms if m["t"] != int(remove_t)]
        if add:
            try:
                m = norm_marker(add)
            except (KeyError, TypeError, ValueError):
                raise ValueError("bad marker")
            if not 0 < m["price"] < 1e7 or not 0 < m["t"] < 4e12:
                raise ValueError("bad marker")
            if add.get("cat") not in MARKER_CATS:
                raise ValueError("pick a category: bought, sold, track or other")
            old_t = add.get("old_t")       # the marker was moved: drop it from where it was
            ms[:] = [x for x in ms if x["t"] not in (m["t"], int(old_t) if old_t is not None else None)] + [m]
        ms[:] = [norm_marker(x) for x in ms]
        ms.sort(key=lambda m: m["t"])
        save_cfg(c)
        write_mine(sym, e)
    return ms


def cmd_markers(a):
    sym = a.symbol.upper()
    try:
        ms = edit_markers(sym, remove_t=a.rm)
    except ValueError as ex:
        sys.exit(str(ex))
    for m in ms:
        print(f"  {datetime.fromtimestamp(m['t'] / 1000).strftime('%Y-%m-%d %H:%M:%S')}  {m['price']:>10,.2f}  {m['label']:<8}"
              f"  {m['details']}"
              f"   (--rm {m['t']})")
    if not ms:
        print(f"  {sym}: no markers (click the chart to add one)")


def cmd_alarm(a):
    sym = a.symbol.upper()
    add = []
    for spec in a.alarms:
        m = re.fullmatch(r"vol\s*>=\s*([^:]+)(?::(.*))?", spec, re.I)
        if m:
            try:
                add.append(make_vol_alarm(sym, m.group(1), m.group(2)))
            except ValueError as ex:
                sys.exit(str(ex))
            continue
        m = re.fullmatch(r"(>=|<=)\s*([0-9.]+)(?::(.*))?", spec)
        if not m:
            sys.exit(f"bad alarm {spec!r}: use '>=PRICE:words', '<=PRICE:words' or 'vol>=SHARES:words'")
        add.append(make_alarm(sym, m.group(1), m.group(2), m.group(3)))
    try:
        rm = [] if a.rm is None else [f">=vol{parse_count(a.rm[3:].lstrip('>='))}"] if a.rm.lower().startswith("vol") else [float(a.rm)]
        alarms = edit_alarms(sym, add, rm, a.clear)
    except ValueError as ex:
        sys.exit(str(ex))
    e = {"alarms": alarms}
    for x in e["alarms"]:
        print(f"  {sym} {x['op']} {ma_words(x) if x.get('ma') else format(x['vol'], ',') + ' shares in a minute' if x.get('vol') else format(x['price'], 'g')}  says \"{x['say']}\"")
    if not e["alarms"]:
        print(f"  {sym}: no alarms")


def read_js(name):
    try:
        s = open(os.path.join(HERE, name)).read()
        return json.loads(s[s.index("(") + 1: s.rindex(")")])
    except (OSError, ValueError):
        return None


def ago(ms):
    s = max(0, (now_ms() - ms) / 1000)
    return f"{s:.0f}s ago" if s < 90 else f"{s / 60:.0f}m ago" if s < 5400 else f"{s / 3600:.1f}h ago" \
        if s < 172800 else f"{s / 86400:.0f}d ago"


def cmd_status(a):
    c = load_cfg()
    pid = tracker_pid()
    tracked = [e for e in c["symbols"] if e.get("tracking")]
    est = est_entries(tracked, c['defaults']['budget']) if tracked else 0
    print(f"tracker: {'running (pid ' + str(pid) + ')' if pid else 'not running'}"
          f" · {est} requests/hour of a {c['defaults']['budget']} budget")
    m = read_js("market.js")
    if m:
        now = time.time()
        hm = lambda r: f"{int(r) // 3600}h {int(r) % 3600 // 60:02d}m"
        pre, post = m.get("pre", m["start"]), m.get("post", m["end"])
        if now < pre or (now < m["start"] and not m.get("extended")):
            print(f"market: opens in {hm(m['start'] - now)}")
        elif now < m["start"]:
            print(f"market: pre-market, opens in {hm(m['start'] - now)}")
        elif now < m["end"]:
            print(f"market: open, closes in {hm(m['end'] - now)}")
        elif now < post and m.get("extended"):
            print(f"market: closed, after hours for {hm(post - now)}")
        else:
            print("market: closed")
        if tracked and c["defaults"]["extended"]:
            print(f"        outside regular hours: one request per company, every "
                  f"{ext_every(len(tracked), min(e['every'] for e in tracked), c['defaults']['budget'])}s or more")
    print(f"\n{'':2}{'SYMBOL':9}{'STATE':30}{'EVERY':>6}{'PRICE':>11}{'TODAY':>9}  {'UPDATED':12}ALARMS")
    for e in c["symbols"]:
        q = read_js(f"quote-{e['symbol']}.js") or {}
        live = pid and e.get("tracking") and q.get("state") == "tracking" and \
            now_ms() - q.get("updated", 0) < max(30000, 4000 * e["every"])
        if live:
            state, dot = "tracking", "●"
        elif e.get("tracking"):
            state, dot = {"closed": "on, market closed", "waiting": "on, waiting for the open"}.get(
                q.get("state"), "on, but tracker not running"), "◐"
        else:
            state, dot = f"stopped {ago(e.get('since') or 0)}", "○"
        p, pc = q.get("price"), q.get("prevClose")
        chg = f"{(p - pc) / pc * 100:+.2f}%" if p and pc else ""
        print(f"{dot} {e['symbol']:9}{state:30}{str(e['every']) + 's':>6}"
              f"{(f'{p:,.2f}' if p else '—'):>11}{chg:>9}  {(ago(q['updated']) if q.get('updated') else '—'):12}"
              f"{len(e.get('alarms', [])) or ''}")
    if not c["symbols"]:
        print("  (no companies yet: stock add SYMBOL)")


def cmd_open(a):
    sym = (a.symbol or "").upper()
    url = f"file://{HERE}/index.html" + (f"?s={sym}" if sym else "")
    subprocess.Popen(["xdg-open", url], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(url)


def cmd_ranges(a):
    try:
        if a.action == "add":
            settings, note = edit_settings(add=a.specs)
        elif a.action == "rm":
            settings, note = edit_settings(remove=a.specs)
        else:
            settings, note = edit_settings()
    except ValueError as ex:
        sys.exit(str(ex))
    print("ranges:", "  ".join(settings["ranges"]), f"   (history kept: {settings['days']} days)")
    if note:
        print(note)
    if "being loaded" in note and not tracker_pid():
        extend_all(load_cfg())


def cmd_config(a):
    c = load_cfg()
    old_days = c["defaults"]["days"]
    if a.page_days is not None and a.page_days < 0:
        sys.exit("--page-days must be 0 (everything stored) or more")
    for k in ("every", "budget", "port", "page_days"):
        v = getattr(a, k)
        if v is not None:
            c["defaults"][k] = v
    if a.extended is not None:
        c["defaults"]["extended"] = a.extended == "on"
    save_cfg(c)
    if a.page_days is not None and not tracker_pid():   # a running tracker picks the change up itself
        for e in c["symbols"]:
            if os.path.isdir(os.path.join(STORE, e["symbol"])):
                write_hist(e["symbol"], session_of(e["symbol"]), a.page_days)
    if a.days is not None:
        try:
            _, note = edit_settings(days=a.days)
        except ValueError as ex:
            sys.exit(str(ex))
        if note:
            print(note)
        c = load_cfg()
        if c["defaults"]["days"] > old_days and not tracker_pid():
            extend_all(c)
    d = c["defaults"]
    print(f"every  {d['every']}s   seconds between price checks when start has no --every\n"
          f"days   {d['days']}     history loaded from Yahoo for new companies (and when it grows)\n"
          f"page-days {d['page_days'] or 'all'}  days of stored prices the page can page back through (0: all)\n"
          f"budget {d['budget']}  most Yahoo requests per hour\n"
          f"port   {d['port']}  where the pages send alarm changes (127.0.0.1 only)\n"
          f"extended {'on' if d['extended'] else 'off'}  pre-market (from 04:00) and after hours (to 20:00 New York) stored and tracked")


def main():
    p = argparse.ArgumentParser(prog="stock", description=__doc__.split("\n\n")[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter,
                                epilog=__doc__.split("\n\n", 1)[1])
    sub = p.add_subparsers(dest="cmd")
    s = sub.add_parser("status"); s.set_defaults(fn=cmd_status)
    s = sub.add_parser("add"); s.add_argument("symbols", nargs="+"); s.add_argument("--no-start", action="store_true")
    s.add_argument("--every", type=int); s.set_defaults(fn=cmd_add)
    s = sub.add_parser("remove"); s.add_argument("symbols", nargs="+"); s.set_defaults(fn=cmd_remove)
    s = sub.add_parser("start"); s.add_argument("symbols", nargs="*"); s.add_argument("--every", type=int)
    s.add_argument("--vol-every", type=int)
    s.set_defaults(fn=cmd_start)
    s = sub.add_parser("stop"); s.add_argument("symbols", nargs="*"); s.set_defaults(fn=cmd_stop)
    s = sub.add_parser("alarm"); s.add_argument("symbol"); s.add_argument("alarms", nargs="*")
    s.add_argument("--rm"); s.add_argument("--clear", action="store_true"); s.set_defaults(fn=cmd_alarm)
    s = sub.add_parser("open"); s.add_argument("symbol", nargs="?"); s.set_defaults(fn=cmd_open)
    s = sub.add_parser("markers"); s.add_argument("symbol"); s.add_argument("--rm", type=int)
    s.set_defaults(fn=cmd_markers)
    s = sub.add_parser("ranges"); s.add_argument("action", nargs="?", choices=["add", "rm"])
    s.add_argument("specs", nargs="*"); s.set_defaults(fn=cmd_ranges)
    s = sub.add_parser("config"); s.add_argument("--every", type=int); s.add_argument("--days", type=int)
    s.add_argument("--page-days", type=int)
    s.add_argument("--budget", type=int); s.add_argument("--port", type=int)
    s.add_argument("--extended", choices=["on", "off"]); s.set_defaults(fn=cmd_config)
    s = sub.add_parser("mail", help="email alerts: stock mail --to ADDR [--account N]; stock mail off; --test")
    s.add_argument("state", nargs="?", choices=["on", "off"]); s.add_argument("--to"); s.add_argument("--account")
    s.add_argument("--test", action="store_true"); s.set_defaults(fn=cmd_mail)
    s = sub.add_parser("_run"); s.set_defaults(fn=lambda a: run())
    a = p.parse_args()
    if not a.cmd:
        a = p.parse_args(["status"])
    a.fn(a)


if __name__ == "__main__":
    main()
