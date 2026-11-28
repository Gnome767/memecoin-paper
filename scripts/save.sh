#!/usr/bin/env bash
# Snapshot the live ledger onto the "data" branch as a single rewritten commit.
set -e
python -I - <<'PY'
import sqlite3
src = sqlite3.connect("work/ledger.db")
dst = sqlite3.connect("data/ledger.db")
src.backup(dst)
dst.close()
PY
cd data
git config user.name "paper-bot"
git config user.email "paper-bot@users.noreply.github.com"
git add ledger.db
git commit --amend -q -m "ledger $(date -u +%FT%TZ)" --allow-empty
git push -q --force origin HEAD:data
