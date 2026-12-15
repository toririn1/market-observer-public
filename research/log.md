# Research and analysis log

## 2026-12-15 — system baseline

- Core collector built and verified. See README for sources and gaps.
- Baseline snapshot was recorded in the original environment; the data extract is not included in this public repository.
- First alert: ETH OKX long/short account ratio 3.77 (extreme by the
  >=2.5 rule). Account-count ratio, not notional; funding was only
  mildly negative, so positioning evidence is mixed, not one-sided.
- No directional judgment recorded yet: one snapshot is not a regime
  analysis. First weekly review should compare levels, changes, and
  cross-market confirmation before forming any view, and must state
  invalidation conditions for both directions.

## 2026-12-15 — first weekly review (manual verification run)

### Data check
- `collect`: all 17 sources `skipped_not_due` (initial backfill finished
  ~01:17 UTC, minutes before this run); no failures, no new alerts.
- `status`/`validate`: ok, no problems, no stale series. 62,925
  observations / 86 series, 22,706 candles, 1 alert total.
- Latest common equity date is 2026-12-11 (CBOE lag); crypto values for
  2026-12-15 are intraday UTC daily bars. Cross-asset comparisons must
  respect that date mismatch.

### Confirmed facts (from collected data only)
- Fed target range rose 3.75–4.00% → 4.00–4.25% between the 2026-12-09
  and 2026-12-10 NY Fed observations; EFFR 3.89% → 4.14%. This is a
  25bp hike, not a cut.
- SPX 7,258.07 (12-09) → 7,046.57 (12-10, -2.9%) → 7,066.17 (12-11);
  5d -3.16%, 20d -6.55%, 60d -7.64%. VIX spiked to 26.23 on 12-10,
  closed 23.25 on 12-11 vs VIX3M 24.22 same day (ratio 0.96, still
  contango, not backwardation).
- BTC $45,591 intraday 12-15: 20d -24.5%, 60d -44.1%. ETH $1,390:
  20d -17.7%, 60d -42.5%. Crypto drawdown is far larger than equities;
  60d BTC–SPX daily-return correlation 0.53 (moderate, not lockstep).
- 10Y 4.86% and 2Y 4.72% (12-14), both slightly down from 12-03 levels
  (5.08% / 4.86%) despite the hike — long yields did not confirm a
  tightening shock that week; curve 2s10s ≈ +14bp.
- Nov CPI: headline -0.08% m/m, +3.73% y/y; core +0.24% m/m, +2.93%
  y/y. Unemployment 4.0%, payroll level essentially flat in Nov
  (-6k vs Oct). No market-expectation data collected, so surprise
  vs consensus cannot be judged from our DB.
- Derivatives snapshot: ETH OKX L/S account ratio 3.77 with funding
  -7.1% annualized; BTC L/S 2.38, funding -0.3% ann. (OKX) / +0.4%
  (Hyperliquid). Fear & Greed 5. Kimchi premium est. +1.89%.

### Inference (own, symmetric, no directional call)
- Regime: risk-off with high realized vol (SPX 20d RV 27%, BTC 80%),
  but equity vol term structure is not in panic backwardation and
  long yields eased — stress is concentrated in crypto leverage/
  positioning more than in rates. That argues against treating BTC,
  SPX, VIX, and F&G as four independent bearish votes; they partly
  echo the same drawdown.
- Downside continuation case: crowded dip-buying longs (see research
  below) + negative ETH funding + hike into still-elevated core CPI
  y/y. Invalidation: L/S ratio normalizes toward <2 while price holds
  or rises (longs exit without cascade), VIX falls back under ~20 with
  SPX reclaiming the 12-09 level, funding turns neutral/positive on
  rising OI.
- Rebound case: extreme sentiment (F&G 5), -44% BTC in 60d, yields
  already easing, VIX contango. Invalidation: fresh lows on expanding
  OI and more negative funding, VIX > VIX3M (backwardation), 10Y
  breaking back above ~5.0%.
- Judgment on direction: withheld. One week of our own collection and
  no consensus/credit-spread data is not enough to time either side.

### Research: backlog #1 (partial) — OKX L/S account ratio extremes
Method: OKX daily L/S ratio 2026-06-18–2026-12-14 (180d, BTC & ETH),
Coinbase daily closes; forward returns by L/S bucket and by episode
start (first day >=2.5 after a day <2.5). Funding history is not yet
accumulated (snapshots only), so the funding half of backlog #1 and
the "does L/S add beyond funding" question remain open.

Results:
- L/S >=2.5 days: BTC +7d mean -9.8% / median -10.5% (n=28, 4% up);
  ETH +7d mean -5.2% / median -5.2% (n=46, 17% up). Unconditional
  +7d means were -0.9% (BTC) and -0.3% (ETH).
- BUT regime split destroys the simple contrarian reading: Jun–Sep
  ETH >=2.5 days had +7d mean +5.4% (n=8); Oct–Dec (bear trend)
  -7.4% (n=43, 8% up). BTC had only 1 such day Jun–Sep (+8.2%) vs
  27 in Oct–Dec (-10.4%, 0% up).
- L/S is strongly negatively correlated with the *trailing* 20d
  return (BTC -0.73, ETH -0.75): the ratio mostly rises because
  accounts buy dips / shorts take profit during declines. It is
  largely a lagging echo of the drawdown, not independent evidence.
- Episode starts (BTC 8, ETH 10 with +7d data) show the same split:
  the one Jun BTC episode gained +8.2% in 7d; all 7 Oct–Dec BTC
  episodes fell. Overlapping daily windows inflate n; effective
  independent episodes are ~8–10, in essentially one bear regime.

Limitations: 180d single-venue sample; account-count ratio, not
notional; overlapping forward windows; threshold 2.5 chosen by the
alert rule before this test (not fitted here, but regime split was
post-hoc); survivorship minimal for BTC/ETH but venue composition
can change; L/S timestamp alignment vs Coinbase close assumed, not
verified. No lookahead in bucket assignment (same-day L/S vs future
close), but intraday timing could shift results by a day.

Conclusion: keep the >=2.5 alert as a "crowded dip-buying / review"
flag, not a reversal signal. In a downtrend it has marked
continuation risk; in a range/uptrend it did not. Any future use
must condition on trend regime and funding/OI, and needs a longer,
multi-regime sample before it can support sizing or timing.
