"""Rank the rule variants by what they would have made on paper."""
import math
import pathlib
import sqlite3
import statistics

import os

db = sqlite3.connect(os.environ.get("LEDGER_PATH") or pathlib.Path(__file__).parent / "ledger.db")
db.row_factory = sqlite3.Row
rows = db.execute("SELECT * FROM positions").fetchall()
by = {}
for r in rows:
    by.setdefault(r["variant"], []).append(r)

print(f"{'variant':34} {'closed':>6} {'open':>4} {'win%':>5} {'avg%':>7} {'med%':>7} {'total$':>8} {'worst%':>7} {'~lowbound%':>10}")
out = []
for v, rs in by.items():
    cl = [r for r in rs if r["state"] == "closed"]
    op = [r for r in rs if r["state"] in ("open", "pending")]
    if cl:
        p = [r["pnl_pct"] for r in cl]
        avg = statistics.mean(p)
        sd = statistics.pstdev(p) if len(p) > 1 else 0
        low = avg - 1.64 * sd / math.sqrt(len(p))  # rough 90% lower bound of the mean
        out.append((low, v, len(cl), len(op), 100 * sum(x > 0 for x in p) / len(p), avg, statistics.median(p), sum(r["pnl_usd"] for r in cl), min(p)))
    else:
        out.append((-999, v, 0, len(op), 0, 0, 0, 0, 0))
for low, v, n, o, w, a, m, t, wo in sorted(out, reverse=True):
    print(f"{v:34} {n:6d} {o:4d} {w:5.0f} {a:7.1f} {m:7.1f} {t:8.1f} {wo:7.1f} {low:10.1f}")

print("\nExit reasons:", dict(db.execute("SELECT exit_reason, COUNT(*) FROM positions WHERE state='closed' GROUP BY 1").fetchall()))
print("By source:")
for r in db.execute("SELECT substr(source,1,12) s, COUNT(*) n, ROUND(AVG(pnl_pct),1) a, ROUND(SUM(pnl_usd),1) t FROM positions WHERE state='closed' GROUP BY 1"):
    print(f"  {r['s']:12} n={r['n']:4d} avg%={r['a']} total$={r['t']}")
print("\nRead the lower-bound column, not the average: a variant needs a positive lower bound over 50+ closed trades,\nand a clear gap over its 'control' twin, before it means anything. Memecoin averages are driven by a few outliers.")
