# Memecoin paper bot

Paper-trading only. Tracks new and trending Solana pools, opens pretend positions under 20 rule variants and ranks them. No keys, no orders.

- `bot.py` the engine, `report.py` the ranking, `config.json` settings and optional wallets to copy.
- Runs every 10 minutes on GitHub Actions; the ledger is on the `data` branch.
- Pause with the repo variable BOT_ENABLED=false.
