"""Build dashboard.html (a self-contained snapshot page) from a ledger.
Usage: python dashboard.py [ledger.db] [out.html]
"""
import json
import math
import pathlib
import sqlite3
import statistics
import sys
import time

root = pathlib.Path(__file__).parent
ledger = sys.argv[1] if len(sys.argv) > 1 else root / "ledger.db"
out = sys.argv[2] if len(sys.argv) > 2 else root / "dashboard.html"
db = sqlite3.connect(ledger)
db.row_factory = sqlite3.Row
rows = [dict(r) for r in db.execute("SELECT * FROM positions")]

variants = {}
for r in rows:
    variants.setdefault(r["variant"], []).append(r)
table = []
for v, rs in variants.items():
    cl = [r for r in rs if r["state"] == "closed"]
    op = [r for r in rs if r["state"] == "open"]
    pe = [r for r in rs if r["state"] == "pending"]
    row = {"variant": v, "closed": len(cl), "open": len(op), "pending": len(pe), "win": None, "avg": None, "total": 0.0, "low": None}
    if cl:
        p = [r["pnl_pct"] for r in cl]
        sd = statistics.pstdev(p) if len(p) > 1 else 0
        row.update(win=100 * sum(x > 0 for x in p) / len(p), avg=statistics.mean(p), total=sum(r["pnl_usd"] for r in cl),
                   low=statistics.mean(p) - 1.64 * sd / math.sqrt(len(p)))
    table.append(row)
table.sort(key=lambda x: (x["low"] is None, -(x["low"] or 0)))

closed = sorted([r for r in rows if r["state"] == "closed"], key=lambda r: -r["exit_ts"])[:14]
recent = [
    {"name": r["name"], "variant": r["variant"], "reason": r["exit_reason"], "pct": r["pnl_pct"], "usd": r["pnl_usd"],
     "mins": (r["exit_ts"] - r["entry_ts"]) / 60 if r["entry_ts"] else 0}
    for r in closed
]
ts = [r["signal_ts"] for r in rows if r["signal_ts"]]
reasons = {}
for r in rows:
    if r["state"] == "closed":
        reasons[r["exit_reason"]] = reasons.get(r["exit_reason"], 0) + 1
data = {
    "built": time.strftime("%d %b %Y %H:%M"),
    "positions": len(rows),
    "closed": sum(r["state"] == "closed" for r in rows),
    "open": sum(r["state"] == "open" for r in rows),
    "pending": sum(r["state"] == "pending" for r in rows),
    "total_usd": sum(r["pnl_usd"] or 0 for r in rows if r["state"] == "closed"),
    "hours": (max(ts) - min(ts)) / 3600 if ts else 0,
    "variants": table,
    "recent": recent,
    "reasons": reasons,
}
html = (root / "dashboard_template.html").read_text(encoding="utf-8").replace("__DATA__", json.dumps(data))
pathlib.Path(out).write_text(html, encoding="utf-8")
print("wrote", out, "positions", len(rows))
