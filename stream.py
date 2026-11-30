"""Live pump.fun bonding-curve paper bot with Telegram alerts.

Reads every pump.fun trade from the public Solana websocket (free, no key), tracks each new token from its
first second, and opens pretend positions under several rule variants. Fills use the exact bonding-curve
formula with pump.fun's 1% fee plus a flat priority tip, one second or so after the signal.

Telegram (optional): a short alert for the chosen rules, with Accept / Skip buttons. Accepting records that you
meant to take it and the bot then tells you when its exit rule fires. It never holds a key and never places an
order: you place the trade yourself.

Run:  python -I stream.py [--minutes N]      Report:  python -I stream.py --report
"""
import asyncio
import base64
import hashlib
import html
import json
import os
import pathlib
import re
import sqlite3
import struct
import sys
import time
import urllib.error
import urllib.request

import websockets

ROOT = pathlib.Path(__file__).parent
CFG = json.loads((ROOT / "stream_config.json").read_text())
DB = sqlite3.connect(os.environ.get("STREAM_LEDGER") or ROOT / "stream.db", isolation_level=None)
DB.row_factory = sqlite3.Row
PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
CHAT = str(os.environ.get("TELEGRAM_CHAT_ID", ""))
INIT_REAL_TOKENS = 793_100_000.0  # tokens on the curve at launch; progress = 1 - remaining/this

DB.executescript(
    """
CREATE TABLE IF NOT EXISTS positions(id INTEGER PRIMARY KEY, variant TEXT, mint TEXT, name TEXT, state TEXT,
  signal_ts REAL, entry_ts REAL, size_sol REAL, tokens REAL, peak_val REAL, exit_ts REAL, exit_reason TEXT,
  pnl_sol REAL, pnl_pct REAL, age REAL, buyers INTEGER, progress REAL);
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY, ts REAL, mint TEXT, name TEXT, variant TEXT,
  size_usd REAL, status TEXT, accepted_usd REAL);
CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
"""
)

for _col in ("news INTEGER", "news_kw TEXT"):
    try:
        DB.execute(f"ALTER TABLE positions ADD COLUMN {_col}")
    except sqlite3.OperationalError:
        pass

A58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def b58(b):
    n = int.from_bytes(b, "big")
    s = ""
    while n:
        n, r = divmod(n, 58)
        s = A58[r] + s
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + s


def disc(n):
    return hashlib.sha256(b"event:" + n.encode()).digest()[:8]


TRADE, CREATE = disc("TradeEvent"), disc("CreateEvent")


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def setting(k, default=None):
    r = DB.execute("SELECT v FROM settings WHERE k=?", (k,)).fetchone()
    return r["v"] if r else default


def put(k, v):
    DB.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (k, str(v)))


# ---------- curve maths (SOL and whole tokens) ----------
def buy_tokens(sol, vs, vt):
    net = sol * (1 - CFG["fee_pct"] / 100) - CFG["tip_sol"]
    if net <= 0:
        return 0.0
    return vt - vs * vt / (vs + net)


def sell_value(tokens, vs, vt):
    gross = vs - vs * vt / (vt + tokens)
    return gross * (1 - CFG["fee_pct"] / 100) - CFG["tip_sol"]


# ---------- rule variants ----------
def progress(s):
    return 1 - s["rt"] / INIT_REAL_TOKENS


FILTERS = {
    "control": lambda s, age: 30 <= age <= 300 and len(s["buyers"]) >= 8,
    "buyers": lambda s, age: 20 <= age <= 300 and len(s["buyers"]) >= 25 and s["buys"] >= 1.5 * s["sells"]
    and not s["creator_sold"] and 0.05 <= progress(s) <= 0.45,
    "early": lambda s, age: age <= 90 and len(s["buyers"]) >= 12 and s["buys"] >= 2 * s["sells"]
    and not s["creator_sold"] and progress(s) >= 0.03,
    # Stories: the coin leading a group of look-alike launches, bought after a pullback (the 'runner' idea),
    # and any coin whose name matches something trending in the news.
    "runner": lambda s, age: age <= 1800 and len(s["buyers"]) >= 20 and 0.55 <= s["price"] / s["peak_price"] <= 0.80
    and not s["creator_sold"] and s["last_buy"] and story_top(s),
    "newsrunner": lambda s, age: age <= 1800 and len(s["buyers"]) >= 15 and 0.55 <= s["price"] / s["peak_price"] <= 0.85
    and not s["creator_sold"] and s["last_buy"] and news_linked(s),
    "newsfresh": lambda s, age: age <= 600 and len(s["buyers"]) >= 10 and not s["creator_sold"] and news_linked(s),
    "pullback": lambda s, age: age <= 1800 and len(s["buyers"]) >= 15 and 0.55 <= s["price"] / s["peak_price"] <= 0.85
    and not s["creator_sold"] and s["last_buy"] and not news_linked(s),  # control for newsrunner: same shape, no news link
    # Round-two research (Nov 2026): demand at 5 min (survival study), deeper dips from a real run peak, organic volume
    "demand5": lambda s, age: 300 <= age <= 360 and len(s["buyers"]) >= 21 and not s["creator_sold"],
    "dipdeep": lambda s, age: s["peak_price"] * 1e9 * SOL_USD[0] >= 10000 and 0.50 <= s["price"] / s["peak_price"] <= 0.60
    and len(s["buyers"]) >= 15 and not s["creator_sold"] and s["last_buy"] and age <= 2400,
    "organic": lambda s, age: 30 <= age <= 600 and len(s["buyers"]) >= 12 and s["sol_in"] >= 3 and s["sol_in"] / max(1, s["buys"]) >= 0.1
    and s["buys"] >= 1.3 * s["sells"] and not s["creator_sold"],
    "dip": lambda s, age: s["peak_prog"] >= 0.20 and 0.55 <= s["price"] / s["peak_price"] <= 0.75
    and len(s["buyers"]) >= 30 and not s["creator_sold"] and s["last_buy"] and age <= 900,
}
EXITS = {
    "tp50_sl25_5m": dict(tp=50, sl=-25, trail=None, hold=300),
    "tp100_sl35_15m": dict(tp=100, sl=-35, trail=None, hold=900),
    "trail25_10m": dict(tp=None, sl=-25, trail=25, hold=600),
    "tp45_sl12_10m": dict(tp=45, sl=-12, trail=None, hold=600),
    # Selling in pieces. steps = (gain % on the coin's price, share of the ORIGINAL position to sell).
    # Every sale pays the 1% fee and the flat tip, so many small sales cost more than one big one.
    "ladder10": dict(tp=None, sl=-25, trail=None, hold=900, steps=[(10 * i, 0.1) for i in range(1, 11)]),
    "ladder3": dict(tp=None, sl=-25, trail=25, hold=900, steps=[(50, 0.34), (100, 0.33)]),
}
VARIANTS = {f"{f}|{e}": (f, e) for f in FILTERS for e in EXITS}

TS = {}          # mint -> token state
OPEN = {}        # position id -> dict
OPEN_COUNT = {}  # variant -> open positions
SOL_USD = [70.0]
ALERT_TIMES = []
PAUSED = [False]


# ---------- stories: coins that share a theme, and themes that are in the news ----------
STOP = set("the and for you not are was with from this that your coin coins token tokens meme memes sol solana pump fun new "
           "official inu finance protocol dao project launch live".split())
CLUSTERS = {}   # keyword -> mints launched with that keyword (pruned to coins still tracked)
TRENDS = set()  # keywords from Google Trends daily trending searches (US, UK, DE)


def keywords(name, sym):
    toks = re.findall(r"[a-z0-9]+", f"{name} {sym}".lower())
    return sorted({k for k in toks if len(k) >= 3 and k not in STOP and not k.isdigit()})


FEEDS = {
    "googlenews": "https://news.google.com/rss?hl=en-US&gl=US&ceid=US:en",
    "bbc": "https://feeds.bbci.co.uk/news/rss.xml",
    "guardian": "https://www.theguardian.com/world/rss",
    "nyt": "https://rss.nytimes.com/services/xml/rss/nyt/HomePage.xml",
    "aljazeera": "https://www.aljazeera.com/xml/rss/all.xml",
    "cnn": "http://rss.cnn.com/rss/edition.rss",
    "sky": "https://feeds.skynews.com/feeds/rss/home.xml",
    "tmz": "https://www.tmz.com/rss.xml",
    "verge": "https://www.theverge.com/rss/index.xml",
}
TREND_GEOS = ("US", "GB", "DE", "FR", "ES", "BR", "IN", "CA", "AU", "JP")
NEWS_STOP = set("says said after over with about from into will could would amid than this that what when where have been their "
                "more most year years news live watch video photos update report reports first last people man woman world".split())
HOT = set()  # words that appear in 2+ different headlines across the feeds (proper nouns and acronyms)


def _titles(url):
    import xml.etree.ElementTree as ET
    try:
        root = ET.fromstring(urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=15).read())
        atom = "{http://www.w3.org/2005/Atom}"
        return [(e.findtext("title") or e.findtext(atom + "title") or "") for e in list(root.iter("item")) + list(root.iter(atom + "entry"))]
    except Exception:
        return []


def fetch_news():
    """Returns (trend words, hot headline words). Trend words come from Google's trending searches in 10 countries; hot
    words are capitalised names and acronyms that show up in two or more different headlines."""
    import concurrent.futures as cf
    urls = [f"https://trends.google.com/trending/rss?geo={g}" for g in TREND_GEOS] + list(FEEDS.values())
    with cf.ThreadPoolExecutor(8) as ex:
        got = list(ex.map(_titles, urls))
    trends = set()
    for titles in got[: len(TREND_GEOS)]:
        for ti in titles:
            trends |= set(keywords(ti, ""))
    count, common = {}, set()
    for titles in got[len(TREND_GEOS):]:
        for ti in titles:
            words = set()
            for k, w in enumerate(re.findall(r"[A-Za-z][A-Za-z0-9']+", ti)):
                lw = w.lower().replace("'s", "").strip("'")
                if w[0].islower():
                    common.add(lw)  # also seen in lower case somewhere, so it is an ordinary word, not a name
                elif len(lw) >= 4 and lw not in STOP and lw not in NEWS_STOP and (k > 0 or w.isupper()):
                    words.add(lw)
            for lw in words:
                count[lw] = count.get(lw, 0) + 1
    return trends, {w for w, c in count.items() if c >= 2 and w not in common}


def story_top(s):
    """True when this coin leads (most buyers) a group of at least story_min_coins live coins sharing a keyword."""
    for kw in s["kw"]:
        mem = [m for m in CLUSTERS.get(kw, []) if m in TS]
        if len(mem) >= CFG["story_min_coins"] and max(mem, key=lambda m: len(TS[m]["buyers"])) == s["mint"]:
            return True
    return False


def news_words(s):
    return [k for k in s["kw"] if k in TRENDS or k in HOT]


def news_linked(s):
    return bool(news_words(s))


def on_create(name, sym, mint, creator):
    kws = keywords(name, sym)
    for kw in kws:
        CLUSTERS.setdefault(kw, []).append(mint)
    TS[mint] = dict(kw=kws, name=name, sym=sym, mint=mint, creator=creator, created=time.time(), buys=0, sells=0,
                    buyers=set(), creator_sold=False, vs=30.0, vt=1_073_000_000.0, rt=INIT_REAL_TOKENS,
                    price=30.0 / 1_073_000_000.0, peak_price=30.0 / 1_073_000_000.0, peak_prog=0.0,
                    last_buy=False, last_ts=time.time(), fired=set(), hist=[], sol_in=0.0)


def on_trade(mint, sol, tok, is_buy, user, vs, vt, rt, ts=None):
    s = TS.get(mint)
    if s is None:
        return
    now = time.time()
    if vs <= 0 or vt <= 0:  # emptied or finished curve: close at the last good price and stop tracking
        for p in [p for p in OPEN.values() if p["mint"] == mint and p["state"] == "open"]:
            close(p, s, "grad")
        for p in [p for p in OPEN.values() if p["mint"] == mint and p["state"] == "pending"]:
            DB.execute("DELETE FROM positions WHERE id=?", (p["id"],))
            OPEN.pop(p["id"], None)
            OPEN_COUNT[p["variant"]] -= 1
        TS.pop(mint, None)
        return
    s["vs"], s["vt"], s["rt"] = vs, vt, rt
    s["price"] = vs / vt
    s["last_ts"] = now
    s["chain_ts"] = ts if ts else now  # block time of the newest event we have seen
    s["last_buy"] = bool(is_buy)
    s["peak_price"] = max(s["peak_price"], s["price"])
    s["hist"].append((now - s["created"], s["price"]))
    if len(s["hist"]) > 800:
        s["hist"] = s["hist"][::2]
    s["peak_prog"] = max(s["peak_prog"], progress(s))
    if is_buy:
        s["buys"] += 1
        s["sol_in"] += sol
        s["buyers"].add(user)
    else:
        s["sells"] += 1
        if user == s["creator"]:
            s["creator_sold"] = True
    for p in [p for p in OPEN.values() if p["mint"] == mint and p["state"] == "open"]:
        check_exit(p, s, now)
    if rt <= 0:  # curve finished, token graduates: close what is still open at the last curve price
        for p in [p for p in OPEN.values() if p["mint"] == mint and p["state"] == "open"]:
            close(p, s, "grad")
    if is_buy and now - s["created"] <= 2400:
        age = now - s["created"]
        for v, (f, e) in VARIANTS.items():
            if v in s["fired"] or OPEN_COUNT.get(v, 0) >= CFG["max_open_per_variant"]:
                continue
            try:
                ok = FILTERS[f](s, age)
            except Exception:
                ok = False
            if ok:
                s["fired"].add(v)
                signal(v, s, age)


def signal(variant, s, age):
    now = time.time()
    DB.execute(
        "INSERT INTO positions(variant,mint,name,state,signal_ts,size_sol,age,buyers,progress) VALUES(?,?,?,?,?,?,?,?,?)",
        (variant, s["mint"], s["name"], "pending", now, CFG["size_sol"], age, len(s["buyers"]), progress(s)),
    )
    pid = DB.execute("SELECT last_insert_rowid()").fetchone()[0]
    nw = news_words(s)
    DB.execute("UPDATE positions SET news=?, news_kw=? WHERE id=?", (1 if nw else 0, ",".join(nw[:4]), pid))
    OPEN[pid] = dict(id=pid, variant=variant, mint=s["mint"], state="pending", signal_ts=now, chain_ts=s["chain_ts"], size=CFG["size_sol"], tokens=0.0,
                     peak_val=0.0, tokens0=0.0, realized=0.0, steps_done=0, entry_mark=0.0, peak_mark=0.0)
    OPEN_COUNT[variant] = OPEN_COUNT.get(variant, 0) + 1
    f, e = VARIANTS[variant]
    if f in CFG["alert_filters"] and e == CFG["alert_exit"]:
        asyncio.get_event_loop().create_task(send_alert(variant, dict(s), age))


def fill(p, s):
    toks = buy_tokens(p["size"], s["vs"], s["vt"]) if s["vs"] > 0 and s["vt"] > 0 and s["price"] > 0 else 0.0
    if toks <= 0:
        DB.execute("DELETE FROM positions WHERE id=?", (p["id"],))
        OPEN.pop(p["id"], None)
        OPEN_COUNT[p["variant"]] -= 1
        return
    p.update(state="open", tokens=toks, tokens0=toks, entry_ts=time.time(), peak_val=p["size"], entry_mark=s["price"], peak_mark=s["price"])
    DB.execute("UPDATE positions SET state='open', entry_ts=?, tokens=?, peak_val=? WHERE id=?", (p["entry_ts"], toks, p["size"], p["id"]))


def check_exit(p, s, now):
    try:
        _check_exit(p, s, now)
    except Exception as e:  # one bad position must never stop the whole bot
        log("exit error", p.get("variant"), repr(e))
        if p.get("state") == "open":
            try:
                close(p, s, "time")
            except Exception:
                OPEN.pop(p["id"], None)


def _check_exit(p, s, now):
    ex = EXITS[VARIANTS[p["variant"]][1]]
    steps = ex.get("steps")
    if steps:
        p["peak_mark"] = max(p["peak_mark"], s["price"])
        gain = 100 * (s["price"] / p["entry_mark"] - 1) if p["entry_mark"] > 0 else 0.0
        while p["steps_done"] < len(steps) and p["tokens"] > 0 and gain >= steps[p["steps_done"]][0]:
            at, frac = steps[p["steps_done"]]
            sell = min(p["tokens"], p["tokens0"] * frac)
            p["realized"] += sell_value(sell, s["vs"], s["vt"])
            p["tokens"] -= sell
            p["steps_done"] += 1
            notify_partial(p, s, at, frac)
        if p["tokens"] <= 1e-9:
            close(p, s, "tp")
            return
    val = sell_value(p["tokens"], s["vs"], s["vt"]) + p["realized"]
    p["peak_val"] = max(p["peak_val"], val)
    pnl = 100 * (val / p["size"] - 1)
    if ex["tp"] is not None and pnl >= ex["tp"]:
        close(p, s, "tp")
    elif pnl <= ex["sl"]:
        close(p, s, "sl")
    elif steps and ex["trail"] and p["steps_done"] > 0 and s["price"] <= p["peak_mark"] * (1 - ex["trail"] / 100):
        close(p, s, "trail")
    elif not steps and ex["trail"] and p["peak_val"] >= p["size"] * 1.2 and val <= p["peak_val"] * (1 - ex["trail"] / 100):
        close(p, s, "trail")
    elif now - p["entry_ts"] >= ex["hold"]:
        close(p, s, "time")


def notify_partial(p, s, at, frac):
    a = DB.execute("SELECT * FROM alerts WHERE mint=? AND variant=? AND status='accepted'", (p["mint"], p["variant"])).fetchone()
    if a:
        asyncio.get_event_loop().create_task(
            tg_send(f"<b>Sell part</b> of {html.escape(s['name'])} (alert #{a['id']}): the price is {at:+.0f}% from the entry. "
                    f"The rule sells {frac * 100:.0f}% of the amount you bought now.\n<code>{p['mint']}</code>\n{links(p['mint'])}"))


def close(p, s, reason):
    if p["state"] != "open":
        return
    val = (sell_value(p["tokens"], s["vs"], s["vt"]) if p["tokens"] > 1e-9 else 0.0) + p["realized"]
    pnl = val - p["size"]
    p["state"] = "closed"
    DB.execute(
        "UPDATE positions SET state='closed', exit_ts=?, exit_reason=?, pnl_sol=?, pnl_pct=? WHERE id=?",
        (time.time(), reason, pnl, 100 * pnl / p["size"], p["id"]),
    )
    OPEN.pop(p["id"], None)
    OPEN_COUNT[p["variant"]] -= 1
    a = DB.execute("SELECT * FROM alerts WHERE mint=? AND variant=? AND status='accepted'", (p["mint"], p["variant"])).fetchone()
    if a:
        why = {"tp": "take-profit level reached", "sl": "stop level hit", "trail": "trailing stop hit",
               "time": "time limit reached", "grad": "token graduated"}[reason]
        asyncio.get_event_loop().create_task(
            tg_send(f"<b>Exit signal</b> for {html.escape(s['name'])} (alert #{a['id']}): {why}. The rule says sell now "
                    f"(paper result {100 * pnl / p['size']:+.0f}% after fees).\n<code>{p['mint']}</code>\n{links(p['mint'])}"))


# ---------- Telegram ----------
def tg_call(method, **params):
    if not TOKEN:
        return None
    try:
        req = urllib.request.Request(f"https://api.telegram.org/bot{TOKEN}/{method}", data=json.dumps(params).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=40) as r:
            return json.loads(r.read()).get("result")
    except Exception as e:
        log("telegram error", method, type(e).__name__)
        return None


def make_chart(s, ex, sol_usd):
    """Dark price chart of the coin since launch, with the plan's target and stop levels. Returns PNG bytes or None."""
    h = s.get("hist") or []
    if len(h) < 3:
        return None
    import io
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import FuncFormatter
    bg, fg, mute, acc = "#0e1513", "#e5eeea", "#8fa39b", "#3dc7b6"
    xs = [x[0] / 60 for x in h]
    ys = [x[1] * 1e9 * sol_usd for x in h]
    cur = ys[-1]
    fig, ax = plt.subplots(figsize=(6.4, 3.5), dpi=110)
    fig.patch.set_facecolor(bg)
    ax.set_facecolor(bg)
    ax.plot(xs, ys, color=acc, lw=2)
    ax.fill_between(xs, ys, min(ys) * 0.9, color=acc, alpha=0.12)
    ax.axhline(cur, color=fg, lw=0.8, ls=":")
    levels = []
    if ex.get("steps"):
        levels = [(ex["steps"][0][0], "first sell"), (ex["steps"][-1][0], "last sell")] if len(ex["steps"]) > 1 else [(ex["steps"][0][0], "sell")]
    elif ex.get("tp"):
        levels = [(ex["tp"], "take profit")]
    for pct, label in levels:
        ax.axhline(cur * (1 + pct / 100), color="#4ade80", lw=1, ls="--")
        ax.text(xs[0], cur * (1 + pct / 100), f" {label} +{pct}%", color="#4ade80", fontsize=8, va="bottom")
    ax.axhline(cur * (1 + ex["sl"] / 100), color="#f87171", lw=1, ls="--")
    ax.text(xs[0], cur * (1 + ex["sl"] / 100), f" stop {ex['sl']}%", color="#f87171", fontsize=8, va="top")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"${v / 1000:.1f}K" if v < 1e6 else f"${v / 1e6:.2f}M"))
    ax.set_xlabel("minutes since launch", color=mute, fontsize=8)
    ax.tick_params(colors=mute, labelsize=8)
    for sp in ax.spines.values():
        sp.set_color("#26332f")
    ax.set_title(f"{s['name'][:28]}  ${s['sym'][:10]}", color=fg, loc="left", fontsize=11, fontweight="bold")
    fig.text(0.01, 0.01, f"curve {progress(s) * 100:.0f}% full   {len(s['buyers'])} buyers   now ${cur:,.0f} market cap", color=mute, fontsize=8)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    buf = io.BytesIO()
    fig.savefig(buf, format="png", facecolor=bg)
    plt.close(fig)
    return buf.getvalue()


def tg_photo(png, caption, buttons):
    if not TOKEN or not CHAT:
        return None
    boundary = "----b" + hashlib.md5(os.urandom(8)).hexdigest()
    fields = {"chat_id": CHAT, "caption": caption, "parse_mode": "HTML"}
    if buttons:
        fields["reply_markup"] = json.dumps({"inline_keyboard": buttons})
    crlf = bytes([13, 10])
    bnd = boundary.encode()
    body = b""
    for k, v in fields.items():
        body += b"--" + bnd + crlf + b'Content-Disposition: form-data; name="' + k.encode() + b'"' + crlf + crlf + str(v).encode() + crlf
    body += (b"--" + bnd + crlf + b'Content-Disposition: form-data; name="photo"; filename="chart.png"' + crlf
             + b"Content-Type: image/png" + crlf + crlf + png + crlf + b"--" + bnd + b"--" + crlf)
    try:
        req = urllib.request.Request(f"https://api.telegram.org/bot{TOKEN}/sendPhoto", data=body,
                                     headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})
        with urllib.request.urlopen(req, timeout=40) as r:
            return json.loads(r.read()).get("result")
    except Exception as e:
        log("telegram photo error", type(e).__name__)
        return None


async def tg_send(text, buttons=None):
    # The Actions log of a public repo is public: log only the title line, never sizes or capital.
    title = text.split("\n")[0]
    log("TELEGRAM:", title[:80] if text.startswith("<b>") else "reply sent")
    if not TOKEN or not CHAT:
        return
    params = dict(chat_id=CHAT, text=text, parse_mode="HTML", disable_web_page_preview=True)
    if buttons:
        params["reply_markup"] = {"inline_keyboard": buttons}
    await asyncio.get_event_loop().run_in_executor(None, lambda: tg_call("sendMessage", **params))


def links(mint):
    return f'<a href="https://axiom.trade/token/{mint}?chain=sol">Open in Axiom</a> | <a href="https://pump.fun/coin/{mint}">pump.fun</a> |<a href="https://dexscreener.com/solana/{mint}">Dexscreener</a> | <a href="https://rugcheck.xyz/tokens/{mint}">RugCheck</a>'


def record(variant):
    r = DB.execute("SELECT COUNT(*) n, AVG(pnl_pct) a FROM positions WHERE variant=? AND state='closed'", (variant,)).fetchone()
    return r["n"], r["a"]


def bar(x, n=10):
    k = max(0, min(n, round(x * n)))
    return "[" + "#" * k + "-" * (n - k) + "]"


def plan_text(ex):
    if ex.get("steps"):
        st = ex["steps"]
        sells = f"sell {st[0][1] * 100:.0f}% of the position at +{st[0][0]}%" + (
            f", again at each step up to +{st[-1][0]}%" if len(st) > 1 else "")
        tail = f", the rest trails {ex['trail']}% below the peak" if ex["trail"] else ""
        return f"{sells}{tail}; stop {ex['sl']}%; out within {ex['hold'] // 60} min"
    return (f"sell at +{ex['tp']}%" if ex["tp"] else f"trail {ex['trail']}% below the peak") + f", stop {ex['sl']}%, out within {ex['hold'] // 60} min"


async def send_alert(variant, s, age):
    now = time.time()
    ALERT_TIMES[:] = [t for t in ALERT_TIMES if now - t < 3600]
    if PAUSED[0] or len(ALERT_TIMES) >= CFG["max_alerts_per_hour"]:
        return
    ALERT_TIMES.append(now)
    f, e = VARIANTS[variant]
    ex = EXITS[e]
    n, avg = record(variant)
    proven = n >= 50 and avg is not None and avg > 0
    capital = float(setting("capital", 0) or 0)
    size_usd = round(capital * CFG["max_pct_per_trade"] / 100 * (1.0 if proven else 0.5), 2) if capital else 0
    DB.execute("INSERT INTO alerts(ts,mint,name,variant,size_usd,status) VALUES(?,?,?,?,?,'sent')", (now, s["mint"], s["name"], variant, size_usd))
    aid = DB.execute("SELECT last_insert_rowid()").fetchone()[0]
    mcap = s["price"] * 1e9 * SOL_USD[0]
    size_line = (f"Size cap: ${size_usd:.2f} ({size_usd / SOL_USD[0]:.3f} SOL), {CFG['max_pct_per_trade'] * (1 if proven else 0.5):g}% of your capital. "
                 "This is a risk limit from your settings, not a prediction." if size_usd else "Send /capital 500 (your number) to get a size cap.")
    text = (f"<b>Signal #{aid}: {html.escape(s['name'])}</b> (${html.escape(s['sym'])})\n"
            f"Rule: {f}. {age:.0f}s old, {len(s['buyers'])} buyers, curve {progress(s) * 100:.0f}% full, market cap about ${mcap:,.0f}\n"
            f"Plan: {plan_text(ex)}\n"
            f"Paper record of this rule: {n} closed trades, average {avg if avg is not None else 0:+.1f}% "
            f"({'proven' if proven else 'unproven: most rules like this lose'})\n{size_line}\n"
            f"<code>{s['mint']}</code>\n{links(s['mint'])}")
    btn = [[{"text": "Accept 100%", "callback_data": f"a|{aid}|100"}, {"text": "Accept 50%", "callback_data": f"a|{aid}|50"},
            {"text": "Skip", "callback_data": f"s|{aid}|0"}]]
    loop = asyncio.get_event_loop()
    png = None
    try:
        png = await loop.run_in_executor(None, lambda: make_chart(s, ex, SOL_USD[0]))
    except Exception as e:
        log("chart error", repr(e)[:80])
    plain = len(html.unescape(text.replace("<code>", "").replace("</code>", "")))
    if png and plain < 1000:
        log("TELEGRAM:", f"<b>Signal #{aid}: {s['name']}</b> (with chart)"[:80])
        ok = await loop.run_in_executor(None, lambda: tg_photo(png, text, btn))
        if ok:
            return
    await tg_send(text, btn)


async def telegram_loop(stop):
    if not TOKEN or not CHAT:
        log("Telegram off (no TELEGRAM_TOKEN / TELEGRAM_CHAT_ID): alerts print to the log only")
        return
    offset = 0
    loop = asyncio.get_event_loop()
    await tg_send("Stream bot started. It tracks every new pump.fun coin and will message you when an alert rule fires. "
                  "Commands: /capital 500, /took 12 20, /pause, /resume, /status. It never places trades.")
    while not stop.is_set():
        ups = await loop.run_in_executor(None, lambda: tg_call("getUpdates", offset=offset, timeout=20, allowed_updates=["message", "callback_query"]))
        for u in ups or []:
            offset = u["update_id"] + 1
            try:
                await handle_update(u)
            except Exception as e:
                log("update error", repr(e))
        if ups is None:
            await asyncio.sleep(5)


async def handle_update(u):
    loop = asyncio.get_event_loop()
    cq = u.get("callback_query")
    if cq:
        if str(cq["message"]["chat"]["id"]) != CHAT:
            return
        kind, aid, pct = cq["data"].split("|")
        a = DB.execute("SELECT * FROM alerts WHERE id=?", (int(aid),)).fetchone()
        if not a or a["status"] != "sent":
            await loop.run_in_executor(None, lambda: tg_call("answerCallbackQuery", callback_query_id=cq["id"], text="Already answered"))
            return
        if kind == "s":
            DB.execute("UPDATE alerts SET status='skipped' WHERE id=?", (a["id"],))
            await loop.run_in_executor(None, lambda: tg_call("answerCallbackQuery", callback_query_id=cq["id"], text="Skipped"))
            return
        usd = round(a["size_usd"] * int(pct) / 100, 2)
        DB.execute("UPDATE alerts SET status='accepted', accepted_usd=? WHERE id=?", (usd, a["id"]))
        await loop.run_in_executor(None, lambda: tg_call("answerCallbackQuery", callback_query_id=cq["id"], text="Noted"))
        amount = f"${usd:.2f} ({usd / SOL_USD[0]:.3f} SOL)" if usd else "the amount you choose"
        await tg_send(f"Noted for #{a['id']} {html.escape(a['name'])}: you plan {amount}. "
                      f"I do not place the trade. Buy it yourself in Axiom or pump.fun, or reply /took {a['id']} <usd> if you bought a different amount. "
                      f"I will message you when the exit rule fires.\n<code>{a['mint']}</code>\n{links(a['mint'])}")
        return
    m = u.get("message")
    if not m or str(m["chat"]["id"]) != CHAT:
        return
    parts = (m.get("text") or "").split()
    if not parts:
        return
    cmd = parts[0].split("@")[0].lower()
    if cmd == "/capital" and len(parts) > 1:
        put("capital", float(parts[1]))
        await tg_send(f"Capital set to ${float(parts[1]):,.2f}. Size caps are {CFG['max_pct_per_trade']:g}% of this (half while a rule is unproven).")
    elif cmd == "/took" and len(parts) > 2:
        DB.execute("UPDATE alerts SET status='accepted', accepted_usd=? WHERE id=?", (float(parts[2]), int(parts[1])))
        await tg_send(f"Recorded #{parts[1]}: you bought ${float(parts[2]):.2f}.")
    elif cmd == "/pause":
        PAUSED[0] = True
        await tg_send("Alerts paused. Paper trading continues.")
    elif cmd == "/resume":
        PAUSED[0] = False
        await tg_send("Alerts on.")
    elif cmd in ("/status", "/results"):
        await tg_send(f"<pre>{html.escape(report_text(12))}</pre>")
    else:
        await tg_send("Commands: /capital 500, /took 12 20, /pause, /resume, /status")


# ---------- stream ----------
async def stream(stop):
    sub = {"jsonrpc": "2.0", "id": 1, "method": "logsSubscribe", "params": [{"mentions": [PUMP]}, {"commitment": "confirmed"}]}
    events = 0
    while not stop.is_set():
        try:
            async with websockets.connect(CFG["ws_url"], open_timeout=20, max_size=None) as ws:
                await ws.send(json.dumps(sub))
                log("stream connected")
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), 30)
                    except asyncio.TimeoutError:
                        raise ConnectionError("no data for 30 s")
                    v = (json.loads(raw).get("params") or {}).get("result", {}).get("value")
                    if not v or v.get("err"):
                        continue
                    for line in v["logs"]:
                        if not line.startswith("Program data: "):
                            continue
                        buf = base64.b64decode(line[14:])
                        d8 = buf[:8]
                        if d8 == TRADE and len(buf) >= 129:
                            mint = b58(buf[8:40])
                            if mint not in TS:
                                continue
                            sol, tok = struct.unpack_from("<QQ", buf, 40)
                            vs, vt, rs, rt = struct.unpack_from("<QQQQ", buf, 97)
                            events += 1
                            on_trade(mint, sol / 1e9, tok / 1e6, buf[56], b58(buf[57:89]), vs / 1e9, vt / 1e6, rt / 1e6, struct.unpack_from("<q", buf, 89)[0])
                        elif d8 == CREATE:
                            try:
                                o = 8
                                parts = []
                                for _ in range(3):
                                    ln = struct.unpack_from("<I", buf, o)[0]
                                    parts.append(buf[o + 4:o + 4 + ln].decode(errors="replace"))
                                    o += 4 + ln
                                on_create(parts[0], parts[1], b58(buf[o:o + 32]), b58(buf[o + 64:o + 96]))
                            except Exception:
                                pass
        except Exception as e:
            log("stream error", type(e).__name__, str(e)[:80], "- reconnecting")
            await asyncio.sleep(3)


async def sweeper(stop):
    loop = asyncio.get_event_loop()
    last_stat, last_sol, last_tr, last_prune = time.time(), 0, 0, 0
    while not stop.is_set():
        await asyncio.sleep(1)
        now = time.time()
        for p in list(OPEN.values()):
            s = TS.get(p["mint"])
            if s is None:
                continue
            if p["state"] == "pending" and (s.get("chain_ts", 0) >= p["chain_ts"] + CFG["latency_s"] or now - p["signal_ts"] >= CFG["latency_s"] + 45):
                fill(p, s)
            elif p["state"] == "open":
                check_exit(p, s, now)
        for m in [m for m, s in TS.items() if now - s["last_ts"] > 1200 and not any(p["mint"] == m for p in OPEN.values())]:
            del TS[m]
        if now - last_sol > 600:
            last_sol = now
            try:
                j = await loop.run_in_executor(None, lambda: json.loads(urllib.request.urlopen(urllib.request.Request(
                    "https://api.geckoterminal.com/api/v2/simple/networks/solana/token_price/So11111111111111111111111111111111111111112",
                    headers={"User-Agent": "paper-bot/0.1"}), timeout=15).read()))
                SOL_USD[0] = float(list(j["data"]["attributes"]["token_prices"].values())[0])
            except Exception:
                pass
        if now - last_tr > CFG.get("news_refresh_s", 180):
            last_tr = now
            try:
                tr, hot = await loop.run_in_executor(None, fetch_news)
                if tr or hot:
                    TRENDS.clear()
                    TRENDS.update(tr)
                    HOT.clear()
                    HOT.update(hot)
            except Exception:
                pass
        if now - last_prune > 60:
            last_prune = now
            for kw in list(CLUSTERS):
                CLUSTERS[kw] = [m for m in CLUSTERS[kw] if m in TS]
                if not CLUSTERS[kw]:
                    del CLUSTERS[kw]
        if now - last_stat > 60:
            last_stat = now
            log(f"stories={sum(1 for v in CLUSTERS.values() if len(v) >= CFG['story_min_coins'])} trend_words={len(TRENDS)} hot_words={len(HOT)} tracking={len(TS)} open={sum(1 for p in OPEN.values() if p['state'] == 'open')} pending={sum(1 for p in OPEN.values() if p['state'] == 'pending')} SOL=${SOL_USD[0]:.0f}")


def report_text(limit=40):
    rows = DB.execute("SELECT variant, COUNT(*) n, AVG(pnl_pct) a, SUM(pnl_sol) t FROM positions WHERE state='closed' GROUP BY variant ORDER BY a DESC LIMIT ?", (limit,)).fetchall()
    out = [f"{'variant':26} {'n':>5} {'avg%':>7} {'total SOL':>9}"]
    out += [f"{r['variant']:26} {r['n']:5d} {r['a']:7.1f} {r['t']:9.2f}" for r in rows]
    try:
        for flag, label in ((1, "news-linked coins"), (0, "other coins")):
            r = DB.execute("SELECT COUNT(*) n, COUNT(DISTINCT mint) m, AVG(pnl_pct) a FROM positions WHERE state='closed' AND news=?", (flag,)).fetchone()
            if r["n"]:
                out.append(f"{label}: {r['n']} trades, {r['m']} coins, average {r['a']:+.1f}%")
    except sqlite3.OperationalError:
        pass
    sent = DB.execute("SELECT COUNT(*) FROM alerts").fetchone()[0]
    taken = DB.execute("SELECT COUNT(*) FROM alerts WHERE status='accepted'").fetchone()[0]
    out.append(f"alerts sent: {sent}, accepted: {taken}")
    return "\n".join(out)


async def main():
    stop = asyncio.Event()
    DB.execute("UPDATE positions SET state='abandoned' WHERE state IN('pending','open')")  # left over from a stopped run
    if os.environ.get("CAPITAL_USD") and setting("capital") is None:
        put("capital", float(os.environ["CAPITAL_USD"]))  # from a repo secret, so it never lands in the public ledger
    mins = float(sys.argv[sys.argv.index("--minutes") + 1]) if "--minutes" in sys.argv else None
    if mins:
        asyncio.get_event_loop().call_later(mins * 60, stop.set)
    if (ROOT / "STOP").exists():
        return
    async def guard(fn):
        while not stop.is_set():
            try:
                await fn(stop)
                return
            except Exception as e:  # restart the part that failed instead of ending the whole job
                log("restarting", fn.__name__, repr(e)[:120])
                await asyncio.sleep(2)

    await asyncio.gather(guard(stream), guard(sweeper), guard(telegram_loop))


if __name__ == "__main__":
    if "--report" in sys.argv:
        print(report_text())
    else:
        asyncio.run(main())
