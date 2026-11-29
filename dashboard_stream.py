"""Build dashboard_stream.html from the stream ledger. Usage: python dashboard_stream.py [stream.db] [out.html]"""
import json
import pathlib
import sqlite3
import statistics
import sys
import time

root = pathlib.Path(__file__).parent
src = sys.argv[1] if len(sys.argv) > 1 else root / "stream.db"
out = sys.argv[2] if len(sys.argv) > 2 else root / "dashboard_stream.html"
db = sqlite3.connect(src)
db.row_factory = sqlite3.Row
rows = [dict(r) for r in db.execute("SELECT * FROM positions WHERE state='closed' ORDER BY exit_ts")]
open_n = db.execute("SELECT COUNT(*) FROM positions WHERE state IN('open','pending')").fetchone()[0]

by = {}
for r in rows:
    by.setdefault(r["variant"], []).append(r)
table = []
for v, rs in by.items():
    p = [r["pnl_pct"] for r in rs]
    table.append({"variant": v, "n": len(rs), "avg": statistics.mean(p), "med": statistics.median(p),
                  "win": 100 * sum(x > 0 for x in p) / len(p), "total": sum(r["pnl_sol"] for r in rs), "best": max(p), "worst": min(p)})
table.sort(key=lambda t: -t["avg"])

# cumulative paper P&L per filter (sum over every exit style), sampled to at most 120 points
filters = sorted({r["variant"].split("|")[0] for r in rows})
series = {}
for f in filters:
    cum, pts = 0.0, []
    for r in rows:
        if r["variant"].startswith(f + "|"):
            cum += r["pnl_sol"]
            pts.append([r["exit_ts"], round(cum, 4)])
    step = max(1, len(pts) // 120)
    series[f] = pts[::step] + ([pts[-1]] if pts and (len(pts) - 1) % step else [])

bins = {}
for r in rows:
    b = max(-100, min(300, int(r["pnl_pct"] // 20) * 20))
    bins[b] = bins.get(b, 0) + 1
hist = [[b, bins.get(b, 0)] for b in range(-100, 301, 20)]

reasons = {}
for r in rows:
    reasons[r["exit_reason"]] = reasons.get(r["exit_reason"], 0) + 1
recent = [{"name": r["name"], "mint": r["mint"], "variant": r["variant"], "reason": r["exit_reason"], "pct": r["pnl_pct"],
           "age": r["age"], "buyers": r["buyers"]} for r in rows[-16:][::-1]]
ts = [r["signal_ts"] for r in rows if r["signal_ts"]]
data = {"built": time.strftime("%d %b %Y %H:%M"), "closed": len(rows), "open": open_n,
        "total_sol": sum(r["pnl_sol"] for r in rows), "hours": (max(ts) - min(ts)) / 3600 if ts else 0,
        "mints": len({r["mint"] for r in rows}), "variants": table, "series": series, "hist": hist,
        "reasons": reasons, "recent": recent}
html = (root / "dashboard_stream_template.html").read_text(encoding="utf-8").replace("__DATA__", json.dumps(data))
pathlib.Path(out).write_text(html, encoding="utf-8")
print("wrote", out, "closed", len(rows))
