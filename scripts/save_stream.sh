#!/usr/bin/env bash
# Snapshot the stream ledger onto the "data-stream" branch. The alerts and settings tables hold the user's
# capital and accepted amounts, so they are dropped from the public copy.
set -e
python -I - <<'PY'
import sqlite3
src = sqlite3.connect("work/stream.db")
dst = sqlite3.connect("data/stream.db")
src.backup(dst)
dst.execute("DROP TABLE IF EXISTS alerts")
dst.execute("DROP TABLE IF EXISTS settings")
dst.commit()
dst.execute("VACUUM")
dst.close()
PY
cd data
git config user.name "paper-bot"
git config user.email "paper-bot@users.noreply.github.com"
git add stream.db
git commit --amend -q -m "stream ledger $(date -u +%FT%TZ)" --allow-empty
git push -q --force origin HEAD:data-stream
