# Research backlog

Deep research runs monthly, not weekly. One hypothesis at a time,
reusing collected data first. Every study must report: sample size and
independent episode count, comparison group, pre-defined regime
classification with per-regime results, overlapping-window handling,
lookahead/leakage, post-hoc threshold selection, survivorship,
overfitting, and incremental predictive value beyond existing
information. Preserve each study under `research/<date>-<slug>/` with
the data extract or query, executable code, conditions/assumptions,
and result tables so it can be re-run. Record in log.md whether the
method is kept, revised, or discarded. Note: the 2026-12-15 L/S study
predates this rule; its method and results are in log.md but its code
was not preserved, so re-derive it before building on it.

1. Funding-rate extremes (OKX/Hyperliquid) and forward BTC/ETH returns
   by horizon; check whether account L/S ratio adds anything beyond funding.
2. VIX term structure (VIX vs VIX3M) regimes and forward SPX
   return/volatility; symmetric up/down analysis.
3. BTC–SPX correlation regimes: when does the 60d correlation rise,
   and does it lead or lag volatility?
4. Stablecoin supply changes vs crypto market cap; lead/lag and
   whether it is just a price echo.
5. Kimchi premium extremes and forward BTC/KRW vs BTC/USD returns.
6. CFTC leveraged-fund net positioning extremes in ES/NQ/BTC and
   forward returns; Tuesday as-of vs Friday release timing.
7. Yield-curve level/slope changes vs equity and crypto drawdowns.
8. Deribit put/call OI, max pain distance, ATM IV vs realized vol.
9. Liquidation cascades: OI drop + liquidation size vs reversal/continuation.
10. Data-source expansion: credit spreads, Fed liquidity (WALCL/RRP/
    reserves), KOSPI and Korean flows, sector/breadth, ETF flows,
    earnings revisions — only free, terms-compliant sources.
11. Past crash case studies matched to current conditions; record
    where the analogy breaks.
12. Own past analyses vs outcomes: calibration log, error causes.
13. Leveraged ETF path dependency and volatility decay vs underlying
    trend/volatility regimes.
14. Seasonality (monthly, day-of-month, intraday) with multiple-testing
    and sample-size controls.
15. Yen carry unwind signatures: JPY, rates, credit, equity/crypto
    co-movement.
16. AI datacenter financing and semiconductor cycle indicators from
    public filings; earnings revision breadth.
17. Options GEX/IV term structure for US indices if a terms-compliant
    free source is found.

## Progress notes
- 2026-12-15: #1 partially done — L/S ratio half tested (see log.md);
  funding-history half pending until snapshots accumulate. Next
  rotation suggestion: #2 VIX term structure (long CBOE history
  already available) or #3 BTC–SPX correlation regimes.

## Improvement queue (propose before structural changes)

- Event calendar + pre-event consensus/odds archive: store consensus,
  priced probabilities, and dominant frames before CPI/PPI/PCE/FOMC so
  surprise and narrative flips can be analyzed afterward. Use releases for framing analysis, not unsupported market predictions.
- Credit spreads and Fed liquidity (HY/IG OAS, WALCL, RRP, reserves):
  FRED key would unlock; also test NY Fed direct series for RRP/reserves.
- Equity breadth/sector/semiconductor coverage: test CBOE sector index
  files and other official free sources.
- Alert outcome log: record what happened after each alert; monthly
  false-positive review before changing thresholds.
- Funding/OI history backfill where public APIs allow, instead of
  snapshots only.
- Weekly DB backup copy with integrity check.
- Korean market via ECOS/KRX only if a suitable authorized key is available.
