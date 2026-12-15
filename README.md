# Market Observer

Stdlib-only Python collector. No paid APIs, no account access, no trading.

## Commands

```bash
python3 market_observer.py collect          # respects per-source intervals
python3 market_observer.py collect --force  # initial backfill / repair
python3 market_observer.py status
python3 market_observer.py validate
python3 market_observer.py report --out <path>
```

## Storage

SQLite `market.db`:

- `observations`: dated series values with unit, source, fetch time
- `candles`: OHLCV by symbol/timeframe/source
- `derivatives`: funding/OI/mark/index snapshots by venue
- `source_runs`: every fetch attempt, status, rows, error
- `alerts`: deduplicated threshold alerts (facts to review, not signals)

Upserts on natural keys make reruns idempotent. Per-source minimum
intervals prevent re-downloading daily/weekly files on every poll:
crypto venues ~5h, daily macro/index/FX ~20h, BLS/CFTC ~6d.

## Sources in use (tested 2026-12-15)

| Source | Data | Notes |
|---|---|---|
| CBOE daily price CSV | SPX, DJX, RUT, VIX, VIX3M, VVIX, SKEW, VXN history | Long history; some files lag a few days |
| US Treasury yield.xml | Par yield curve, current month | History accumulates from start; no archive file found |
| NY Fed | EFFR, SOFR, target range | Official API |
| Frankfurter (ECB reference) | USD/KRW, JPY, EUR, CNY, GBP, 2y | Daily reference rate, not tradable quote |
| BLS public API | CPI, core CPI, unemployment, payrolls, hourly earnings | No key, low frequency only |
| Treasury FiscalData | TGA closing balance | Balance is in `open_today_bal` field |
| Coinbase Exchange public | BTC/ETH spot daily (~3y) + hourly candles | Public market data |
| OKX public | BTC/ETH perp candles, funding, OI, L/S account ratio, OI/volume history, recent liquidations | Liquidation list can truncate in extreme moves |
| Upbit public | BTC/ETH KRW daily candles | For kimchi premium estimate |
| Deribit public | BTC/ETH options OI, put/call OI, max pain, ATM IV | Aggregated from book summary |
| Hyperliquid public info | BTC/ETH perp funding, OI, mark/oracle | Cross-venue check |
| CoinGecko free | Total crypto mcap, BTC/ETH dominance | Snapshot only, rate-limited free tier |
| DefiLlama | Stablecoin supply by asset and total | |
| mempool.space | BTC hashrate, fees | |
| Kraken public | BTC/ETH spot cross-check | |
| alternative.me | Crypto Fear & Greed | Sentiment proxy only; not independent evidence |
| CFTC TFF current-year zip | ES/NQ/BTC/JPY/UST/DXY futures OI, leveraged-fund and asset-manager net | Weekly, Tuesday as-of, Friday release |

## Sources tested and not used (2026-12-15)

- Stooq CSV: JavaScript/captcha gate for scripted access; personal-use
  licence and no redistribution. Not used unattended.
- Binance futures public API: HTTP 451 from this environment.
- Bybit public API: HTTP 403 from this environment.
- FRED fredgraph.csv: repeated read timeouts from this environment.
  Official API needs a free key/account; no credentials are included in this snapshot.
- Yahoo/Nasdaq unofficial endpoints: not used as a core source because
  terms and stability are unclear.
- SEC EDGAR: works with a proper User-Agent; reserved for the
  fundamentals phase, not yet collected.
- SaveTicker (saveticker.com, checked 2026-12-15): Korean US-stock
  realtime news/heatmap/calendar/community app. Articles are AI
  translations of GlobeNewswire/PR Newswire releases; the footer
  prohibits unauthorized reproduction/redistribution and warns the
  translation may be inaccurate. No public API found. Direct scripted
  fetch of the homepage returned HTTP 403 (Cloudflare), while indexed
  article pages are readable via web search/open. Not a core collector
  source. Auxiliary qualitative use only: Korean retail framing and
  headline flow in event/weekly analysis, always cross-checked
  against the original source for numbers.

## Known gaps

- Nasdaq-100 / QQQ / sector ETFs / single stocks / market breadth:
  no reliable free official daily source found yet. VXN and RUT/SPX/DJX
  partially cover equity volatility and size rotation.
- KOSPI/KOSDAQ, Korean investor flows: no free official API without a
  key (ECOS/KRX need registration). FX and Upbit partially cover Korea.
- Credit spreads (HY/IG OAS), Fed balance sheet, reserves, RRP:
  FRED would cover these; blocked by timeout/key for now.
- ETF flows, options positioning for US equities, earnings revisions:
  later phases (ICI, CBOE, SEC EDGAR, issuer holdings files).
- On-chain beyond hashrate/stablecoins: later phase.

## Alert philosophy

Thresholds are conservative and symmetric. An alert means "review this",
not "trade this". Deduplicated per day and rule. The original deployment uses alerts for review; deployment-specific automation is not included.


## Public snapshot and limitations

Snapshot date: 2026-12-15. This repository contains the collector and selected research documentation, not live data, private deployment configuration, complete agent prompts, or a trading engine. Research log results are historical and not independently reproduced here. The original database and raw third-party data are excluded. No automatic synchronization is configured. See [llms.txt](llms.txt) for an AI review entry point.
