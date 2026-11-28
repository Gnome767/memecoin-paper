"""Memecoin paper-trading bot. Paper only: it holds no keys, signs nothing and sends no orders.

Every cycle it
  1. pulls new and trending Solana pools (GeckoTerminal, free, no key),
  2. optionally reads buys made by wallets listed in config.json ("wallets"),
  3. opens pretend positions for every rule variant whose filter matches,
  4. prices open positions and closes them on take-profit / stop-loss / trail / time / rug,
  5. writes everything to ledger.db so report.py can rank the variants.

Costs are modelled so the paper result is not flattering: entry happens one poll after the
signal, each side pays a fee, and price impact grows with size / liquidity.
"""
import datetime as dt
import itertools
import json
import os
import pathlib
import sqlite3
import sys
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).parent
CFG = json.loads((ROOT / "config.json").read_text())
DB = sqlite3.connect(os.environ.get("LEDGER_PATH") or ROOT / "ledger.db")
DB.row_factory = sqlite3.Row
GT = "https://api.geckoterminal.com/api/v2/networks/solana"
STABLES = {
    "So11111111111111111111111111111111111111112",
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
}

DB.executescript(
    """
CREATE TABLE IF NOT EXISTS positions(
  id INTEGER PRIMARY KEY, variant TEXT, source TEXT, mint TEXT, pool TEXT, name TEXT,
  state TEXT, signal_ts REAL, signal_price REAL, entry_ts REAL, entry_price REAL,
  entry_liq REAL, size_usd REAL, tokens REAL, peak REAL, missing INTEGER DEFAULT 0,
  exit_ts REAL, exit_price REAL, exit_reason TEXT, pnl_usd REAL, pnl_pct REAL);
CREATE TABLE IF NOT EXISTS wallet_state(wallet TEXT PRIMARY KEY, last_sig TEXT);
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
"""
)


def log(*a):
    print(dt.datetime.now().strftime("%H:%M:%S"), *a, flush=True)


def http(url, body=None, tries=3):
    hdr = {"User-Agent": "paper-bot/0.1", "Accept": "application/json;version=20230302"}
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        hdr["Content-Type"] = "application/json"
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=data, headers=hdr)
            with urllib.request.urlopen(req, timeout=20) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code == 429:
                time.sleep(8 * (i + 1))
                continue
            if e.code == 404:
                return None
            time.sleep(2)
        except Exception:
            time.sleep(2)
    return None


def f(x, d=0.0):
    try:
        return float(x)
    except (TypeError, ValueError):
        return d


def parse_pool(p, source):
    a = p["attributes"]
    created = a.get("pool_created_at")
    age = 9999.0
    if created:
        t = dt.datetime.strptime(created, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        age = (dt.datetime.now(dt.timezone.utc) - t).total_seconds() / 60
    m5 = (a.get("transactions") or {}).get("m5") or {}
    pc = a.get("price_change_percentage") or {}
    vol = a.get("volume_usd") or {}
    return {
        "source": source,
        "pool": a["address"],
        "mint": p["relationships"]["base_token"]["data"]["id"].split("_", 1)[1],
        "name": a.get("name", "?"),
        "price": f(a.get("base_token_price_usd")),
        "liq": f(a.get("reserve_in_usd")),
        "age": age,
        "m5": f(pc.get("m5")),
        "h1": f(pc.get("h1")),
        "buys5": m5.get("buys", 0),
        "sells5": m5.get("sells", 0),
        "buyers5": m5.get("buyers", 0),
        "vol1h": f(vol.get("h1")),
    }


# ---------- rule variants ----------
FILTERS = {
    # control: only a liquidity/age floor, to show whether the momentum filters add anything
    "control": lambda c: c["source"] != "copy" and c["liq"] >= 10000 and 10 <= c["age"] <= 180,
    "momentum": lambda c: c["source"] != "copy" and c["liq"] >= 15000 and 10 <= c["age"] <= 180
    and 5 <= c["m5"] <= 80 and c["buys5"] >= 1.2 * c["sells5"] and c["buys5"] + c["sells5"] >= 30,
    "fresh": lambda c: c["source"] != "copy" and c["liq"] >= 10000 and c["age"] <= 30
    and c["vol1h"] >= 20000 and c["buyers5"] >= 15,
    "trend": lambda c: c["source"] == "trending" and c["liq"] >= 30000 and c["age"] >= 60
    and 10 <= c["h1"] <= 200,
    "copy": lambda c: c["source"] == "copy" and c["liq"] >= 5000,
}
EXITS = {  # take profit %, stop loss %, trail (pct off peak once +20% up), max hold minutes
    "tp50_sl20_1h": dict(tp=50, sl=-20, trail=None, hold=60),
    "tp100_sl30_2h": dict(tp=100, sl=-30, trail=None, hold=120),
    "trail20_2h": dict(tp=None, sl=-20, trail=20, hold=120),
    "tp30_sl15_30m": dict(tp=30, sl=-15, trail=None, hold=30),
}
VARIANTS = {f"{fl}|{ex}": (fl, ex) for fl, ex in itertools.product(FILTERS, EXITS)}


def impact(size, liq):
    """Price impact of trading `size` USD against a pool with `liq` USD of reserves."""
    if liq <= 0:
        return 0.95
    return min(0.95, size / (liq / 2.0))


def fee():
    return CFG["fee_pct"] / 100.0


# ---------- data ----------
def fetch_candidates():
    out = {}
    for src, path in (("new", "/new_pools"), ("trending", "/trending_pools")):
        d = http(GT + path)
        for p in (d or {}).get("data", []):
            try:
                c = parse_pool(p, src)
                out[c["pool"]] = c
            except Exception:
                pass
        time.sleep(1.2)
    return out


def fetch_pools(addrs):
    out = {}
    addrs = list(addrs)
    for i in range(0, len(addrs), 30):
        d = http(GT + "/pools/multi/" + ",".join(addrs[i : i + 30]))
        for p in (d or {}).get("data", []):
            try:
                c = parse_pool(p, "refresh")
                out[c["pool"]] = c
            except Exception:
                pass
        time.sleep(1.2)
    return out


# ---------- wallets ----------
def rpc(method, params):
    d = http(CFG["rpc_url"], {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
    return (d or {}).get("result")


def wallet_buys():
    sigs_out = []
    for w in CFG.get("wallets", []):
        addr, label = w["address"], w.get("label", w["address"][:6])
        row = DB.execute("SELECT last_sig FROM wallet_state WHERE wallet=?", (addr,)).fetchone()
        params = [addr, {"limit": 10}]
        if row:
            params[1]["until"] = row["last_sig"]
        sigs = rpc("getSignaturesForAddress", params) or []
        if not sigs:
            continue
        DB.execute("INSERT OR REPLACE INTO wallet_state VALUES(?,?)", (addr, sigs[0]["signature"]))
        if not row:  # first sight: remember the position, do not copy history
            continue
        for s in reversed(sigs):
            if s.get("err"):
                continue
            tx = rpc("getTransaction", [s["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 10}])
            if not tx:
                continue
            meta = tx["meta"]
            pre = {b["mint"]: f(b["uiTokenAmount"]["uiAmount"]) for b in meta.get("preTokenBalances", []) if b.get("owner") == addr}
            post = {b["mint"]: f(b["uiTokenAmount"]["uiAmount"]) for b in meta.get("postTokenBalances", []) if b.get("owner") == addr}
            for mint, amt in post.items():
                if mint not in STABLES and amt > pre.get(mint, 0.0):
                    sigs_out.append((label, mint))
        time.sleep(0.5)
    DB.commit()
    return sigs_out


def pool_for_mint(mint):
    d = http(f"{GT}/tokens/{mint}/pools")
    time.sleep(1.2)
    for p in (d or {}).get("data", []):
        try:
            return parse_pool(p, "copy")
        except Exception:
            continue
    return None


# ---------- engine ----------
def open_pending(c, variant, source):
    DB.execute(
        "INSERT INTO positions(variant,source,mint,pool,name,state,signal_ts,signal_price,size_usd,peak)"
        " VALUES(?,?,?,?,?,'pending',?,?,?,?)",
        (variant, source, c["mint"], c["pool"], c["name"], time.time(), c["price"], CFG["size_usd"], c["price"]),
    )


def already_traded(variant, mint):
    return DB.execute("SELECT 1 FROM positions WHERE variant=? AND mint=?", (variant, mint)).fetchone() is not None


def n_open(variant):
    return DB.execute("SELECT COUNT(*) FROM positions WHERE variant=? AND state IN('pending','open')", (variant,)).fetchone()[0]


def make_signals(cands, copy_signals):
    made = 0
    pool_list = list(cands.values())
    for label, mint in copy_signals:
        c = pool_for_mint(mint)
        if c:
            c["source"] = "copy"
            c["label"] = label
            pool_list.append(c)
    for c in pool_list:
        if c["price"] <= 0:
            continue
        for v, (fl, ex) in VARIANTS.items():
            if already_traded(v, c["mint"]) or n_open(v) >= CFG["max_open_per_variant"]:
                continue
            if FILTERS[fl](c):
                src = c["source"] if c["source"] != "copy" else "copy:" + c.get("label", "?")
                open_pending(c, v, src)
                made += 1
    DB.commit()
    return made


def close(pos, price, reason, liq):
    value = pos["tokens"] * price * (1 - impact(pos["tokens"] * price, liq)) * (1 - fee())
    if reason == "rug":
        value = 0.0
    pnl = value - pos["size_usd"]
    DB.execute(
        "UPDATE positions SET state='closed',exit_ts=?,exit_price=?,exit_reason=?,pnl_usd=?,pnl_pct=? WHERE id=?",
        (time.time(), price, reason, pnl, 100 * pnl / pos["size_usd"], pos["id"]),
    )


def update_positions():
    rows = DB.execute("SELECT * FROM positions WHERE state IN('pending','open')").fetchall()
    if not rows:
        return
    live = fetch_pools({r["pool"] for r in rows})
    now = time.time()
    for r in rows:
        c = live.get(r["pool"])
        if not c or c["price"] <= 0:
            miss = r["missing"] + 1
            DB.execute("UPDATE positions SET missing=? WHERE id=?", (miss, r["id"]))
            if miss >= 5:
                if r["state"] == "pending":
                    DB.execute("DELETE FROM positions WHERE id=?", (r["id"],))
                else:
                    close(r, 0.0, "rug", 0)
            continue
        DB.execute("UPDATE positions SET missing=0 WHERE id=?", (r["id"],))
        price, liq = c["price"], c["liq"]
        if r["state"] == "pending":
            if now - r["signal_ts"] < CFG["entry_delay_s"]:
                continue
            ent = price * (1 + impact(r["size_usd"], liq))
            tokens = r["size_usd"] * (1 - fee()) / ent
            DB.execute(
                "UPDATE positions SET state='open',entry_ts=?,entry_price=?,entry_liq=?,tokens=?,peak=? WHERE id=?",
                (now, price, liq, tokens, price, r["id"]),
            )
            continue
        ex = EXITS[VARIANTS[r["variant"]][1]]
        peak = max(r["peak"] or 0, price)
        DB.execute("UPDATE positions SET peak=? WHERE id=?", (peak, r["id"]))
        move = 100 * (price / r["entry_price"] - 1)
        r = dict(r, peak=peak)
        if liq < 0.2 * r["entry_liq"] and liq < 2000:
            close(r, price, "rug", liq)
        elif ex["tp"] is not None and move >= ex["tp"]:
            close(r, price, "tp", liq)
        elif move <= ex["sl"]:
            close(r, price, "sl", liq)
        elif ex["trail"] and peak >= r["entry_price"] * 1.2 and price <= peak * (1 - ex["trail"] / 100):
            close(r, price, "trail", liq)
        elif now - r["entry_ts"] >= ex["hold"] * 60:
            close(r, price, "time", liq)
    DB.commit()


def cycle():
    cands = fetch_candidates()
    try:
        copies = wallet_buys() if CFG.get("wallets") else []
    except Exception as e:
        log("wallet poll failed:", e)
        copies = []
    update_positions()
    made = make_signals(cands, copies)
    s = DB.execute("SELECT state, COUNT(*) n FROM positions GROUP BY state").fetchall()
    log(f"candidates={len(cands)} copy_signals={len(copies)} new_positions={made} ", {x['state']: x['n'] for x in s})


if __name__ == "__main__":
    once = "--once" in sys.argv
    # --minutes N: run cycles for N minutes then exit (used by the GitHub Actions job)
    deadline = None
    if "--minutes" in sys.argv:
        deadline = time.time() + 60 * float(sys.argv[sys.argv.index("--minutes") + 1])
    while True:
        if deadline and time.time() > deadline:
            break
        try:
            if (ROOT / "STOP").exists():
                log("STOP file found, exiting")
                break
            cycle()
        except Exception as e:
            log("cycle error:", repr(e))
        if once:
            break
        time.sleep(CFG["poll_s"])
