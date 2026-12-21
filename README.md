# Undertow

Live money-flow, smart-money and derivatives terminal for Hyperliquid (private beta).

- **The app** is password protected: open the website link and enter the password you were given.
- **The data log** is public on purpose. The `data` branch gets a market snapshot about every 5 minutes from [`collector/undertow-collector.mjs`](collector/undertow-collector.mjs), run by GitHub Actions. Every snapshot is a timestamped commit, so the track record shown in the app can be checked and can't be edited afterwards.

Snapshot format (one JSON line per snapshot): `{"t": time_ms, "c": {"COIN": [price, open_interest_usd, funding_pct_per_hour, volume_24h_usd, smart_long_usd, smart_short_usd, dumb_long_usd, dumb_short_usd, net_order_flow_usd]}}`

Public market data only. Not investment advice.
