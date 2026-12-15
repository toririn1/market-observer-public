#!/usr/bin/env python3
"""Mu-chan financial market observer.

Stdlib-only, low-frequency collector for free public data sources.
No account access, no trading, no paid APIs. Every observation records
source and fetch time; upserts make repeated runs idempotent.
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import math
import os
import sqlite3
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
DB_PATH = BASE / "market.db"
UA = "Market observer (research, low-frequency)"
KST = timezone(timedelta(hours=9))

# Minimum hours between successful fetches per source group. This avoids
# re-downloading daily/weekly files on every 6-hour hook poll.
SOURCE_INTERVAL_H = {
    "cboe": 20, "treasury_yield": 20, "nyfed": 20, "fx": 20,
    "fear_greed": 20, "fiscal_tga": 20, "bls": 24 * 6, "cftc": 24 * 6,
    "coinbase": 5, "okx": 5, "upbit": 5, "deribit": 5,
    "hyperliquid": 5, "coingecko": 5, "stablecoins": 5, "mempool": 5,
    "kraken": 5,
}


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def parse_date(s: str) -> str:
    s = s.strip()
    for fmt in ("%Y-%m-%d", "%m/%d/%Y", "%d-%b-%y", "%Y%m%d"):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            pass
    raise ValueError(f"bad date {s!r}")


def http(url: str, data: bytes | None = None, headers: dict | None = None,
         timeout: int = 25) -> bytes:
    h = {"User-Agent": UA, "Accept": "application/json,text/csv,text/plain,*/*"}
    if headers:
        h.update(headers)
    last = None
    for attempt in range(2):
        req = urllib.request.Request(url, data=data, headers=h)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            # Respect provider limits/blocks: never retry these.
            if e.code in (401, 403, 404, 418, 429, 451):
                raise
            last = e
        except Exception as e:  # timeout / transient network
            last = e
        if attempt == 0:
            time.sleep(2)
    raise last  # type: ignore[misc]


def http_json(url: str, data: bytes | None = None, headers: dict | None = None):
    return json.loads(http(url, data=data, headers=headers).decode("utf-8"))


class Store:
    def __init__(self, path: Path = DB_PATH):
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS observations(
              series_id TEXT NOT NULL, ts TEXT NOT NULL, value REAL NOT NULL,
              unit TEXT, source TEXT NOT NULL, fetched_at TEXT NOT NULL,
              quality TEXT DEFAULT 'ok',
              PRIMARY KEY(series_id, ts, source));
            CREATE TABLE IF NOT EXISTS candles(
              symbol TEXT NOT NULL, timeframe TEXT NOT NULL, ts TEXT NOT NULL,
              open REAL, high REAL, low REAL, close REAL, volume REAL,
              source TEXT NOT NULL, fetched_at TEXT NOT NULL,
              PRIMARY KEY(symbol, timeframe, ts, source));
            CREATE TABLE IF NOT EXISTS derivatives(
              ts TEXT NOT NULL, symbol TEXT NOT NULL, venue TEXT NOT NULL,
              mark_price REAL, index_price REAL, funding_rate REAL,
              open_interest REAL, open_interest_usd REAL, long_short_ratio REAL,
              liquidation_long_usd REAL, liquidation_short_usd REAL,
              fetched_at TEXT NOT NULL,
              PRIMARY KEY(ts, symbol, venue));
            CREATE TABLE IF NOT EXISTS source_runs(
              id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT NOT NULL,
              started_at TEXT NOT NULL, finished_at TEXT, status TEXT,
              rows INTEGER DEFAULT 0, error TEXT);
            CREATE TABLE IF NOT EXISTS alerts(
              id INTEGER PRIMARY KEY AUTOINCREMENT, detected_at TEXT NOT NULL,
              rule TEXT NOT NULL, severity TEXT NOT NULL, title TEXT NOT NULL,
              detail TEXT, dedupe_key TEXT NOT NULL UNIQUE);
            CREATE INDEX IF NOT EXISTS idx_obs_series_ts ON observations(series_id, ts);
            CREATE INDEX IF NOT EXISTS idx_candles ON candles(symbol, timeframe, ts);
            """
        )
        self.fetched = iso(now_utc())

    def obs(self, series, ts, value, unit, source, quality="ok"):
        if value is None:
            return 0
        try:
            v = float(value)
        except (TypeError, ValueError):
            return 0
        if not math.isfinite(v):
            return 0
        self.db.execute(
            "INSERT INTO observations VALUES(?,?,?,?,?,?,?) "
            "ON CONFLICT(series_id,ts,source) DO UPDATE SET value=excluded.value,"
            "unit=excluded.unit,fetched_at=excluded.fetched_at,quality=excluded.quality",
            (series, ts, v, unit, source, self.fetched, quality))
        return 1

    def candle(self, symbol, tf, ts, o, h, l, c, vol, source):
        self.db.execute(
            "INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(symbol,timeframe,ts,source) DO UPDATE SET open=excluded.open,"
            "high=excluded.high,low=excluded.low,close=excluded.close,"
            "volume=excluded.volume,fetched_at=excluded.fetched_at",
            (symbol, tf, ts, o, h, l, c, vol, source, self.fetched))
        return 1

    def due(self, source: str, force: bool) -> bool:
        if force:
            return True
        row = self.db.execute(
            "SELECT MAX(finished_at) f FROM source_runs WHERE source=? AND status='ok'",
            (source,)).fetchone()
        if not row or not row["f"]:
            return True
        last = datetime.fromisoformat(row["f"].replace("Z", "+00:00"))
        return now_utc() - last >= timedelta(hours=SOURCE_INTERVAL_H.get(source, 5))

    def run_source(self, source, fn, force=False):
        if not self.due(source, force):
            return {"source": source, "status": "skipped_not_due", "rows": 0}
        started = iso(now_utc())
        cur = self.db.execute(
            "INSERT INTO source_runs(source,started_at,status) VALUES(?,?,'running')",
            (source, started))
        run_id = cur.lastrowid
        self.db.commit()
        try:
            rows = fn(self) or 0
            self.db.execute(
                "UPDATE source_runs SET finished_at=?,status='ok',rows=? WHERE id=?",
                (iso(now_utc()), rows, run_id))
            self.db.commit()
            return {"source": source, "status": "ok", "rows": rows}
        except Exception as e:
            self.db.rollback()
            self.db.execute(
                "UPDATE source_runs SET finished_at=?,status='error',error=? WHERE id=?",
                (iso(now_utc()), f"{type(e).__name__}: {e}"[:500], run_id))
            self.db.commit()
            return {"source": source, "status": "error", "rows": 0,
                    "error": f"{type(e).__name__}: {e}"[:300]}


# ---------------- collectors ----------------

def collect_cboe(st: Store) -> int:
    rows = 0
    for sym in ["SPX", "DJX", "RUT", "VIX", "VIX3M", "VVIX", "SKEW", "VXN"]:
        url = f"https://cdn.cboe.com/api/global/us_indices/daily_prices/{sym}_History.csv"
        text = http(url).decode("utf-8", "replace")
        for r in csv.DictReader(io.StringIO(text)):
            try:
                d = parse_date(r["DATE"])
                close = r.get("CLOSE") or r.get(sym)
                rows += st.obs(f"IDX_{sym}", d, close, "index", "cboe")
                if r.get("OPEN"):
                    rows += st.candle(sym, "1d", d, float(r["OPEN"]), float(r["HIGH"]),
                                      float(r["LOW"]), float(r["CLOSE"]), None, "cboe")
            except Exception:
                continue
    return rows


def collect_treasury_yield(st: Store) -> int:
    root = ET.fromstring(http(
        "https://home.treasury.gov/sites/default/files/interest-rates/yield.xml"))
    rows = 0
    fields = {"BC_1MONTH": "UST_1M", "BC_3MONTH": "UST_3M", "BC_6MONTH": "UST_6M",
              "BC_1YEAR": "UST_1Y", "BC_2YEAR": "UST_2Y", "BC_3YEAR": "UST_3Y",
              "BC_5YEAR": "UST_5Y", "BC_7YEAR": "UST_7Y", "BC_10YEAR": "UST_10Y",
              "BC_20YEAR": "UST_20Y", "BC_30YEAR": "UST_30Y"}
    for node in root.iter("G_NEW_DATE"):
        d_el = node.find("BID_CURVE_DATE")
        if d_el is None or not d_el.text:
            continue
        d = parse_date(d_el.text)
        for el in node.iter():
            if el.tag in fields and el.text:
                rows += st.obs(fields[el.tag], d, el.text, "percent", "treasury")
    return rows


def collect_nyfed(st: Store) -> int:
    rows = 0
    for name, path in [("EFFR", "unsecured/effr"), ("SOFR", "secured/sofr")]:
        data = http_json(f"https://markets.newyorkfed.org/api/rates/{path}/last/90.json")
        for r in data.get("refRates", []):
            rows += st.obs(name, r["effectiveDate"], r.get("percentRate"),
                           "percent", "nyfed")
            if name == "EFFR":
                rows += st.obs("FED_TARGET_UPPER", r["effectiveDate"],
                               r.get("targetRateTo"), "percent", "nyfed")
                rows += st.obs("FED_TARGET_LOWER", r["effectiveDate"],
                               r.get("targetRateFrom"), "percent", "nyfed")
    return rows


def collect_fx(st: Store) -> int:
    start = (now_utc().date() - timedelta(days=730)).isoformat()
    end = now_utc().date().isoformat()
    data = http_json(
        f"https://api.frankfurter.app/{start}..{end}?from=USD&to=KRW,JPY,EUR,CNY,GBP")
    rows = 0
    for d, rates in sorted(data.get("rates", {}).items()):
        for ccy, v in rates.items():
            rows += st.obs(f"USD_{ccy}", d, v, f"{ccy} per USD", "frankfurter_ecb")
    return rows


def collect_bls(st: Store) -> int:
    series = {"CPI_SA": "CUSR0000SA0", "CORE_CPI_SA": "CUSR0000SA0L1E",
              "UNRATE_BLS": "LNS14000000", "PAYROLL_K": "CES0000000001",
              "AHE_USD": "CES0500000003"}
    payload = json.dumps({"seriesid": list(series.values()),
                          "startyear": str(now_utc().year - 5),
                          "endyear": str(now_utc().year)}).encode()
    data = http_json("https://api.bls.gov/publicAPI/v2/timeseries/data/",
                     data=payload, headers={"Content-Type": "application/json"})
    inv = {v: k for k, v in series.items()}
    rows = 0
    for s in data.get("Results", {}).get("series", []):
        sid = inv.get(s["seriesID"], s["seriesID"])
        for r in s.get("data", []):
            if not r["period"].startswith("M") or r["period"] == "M13":
                continue
            d = f"{r['year']}-{r['period'][1:]}-01"
            rows += st.obs(sid, d, r["value"], "index/percent/persons", "bls")
    return rows


def collect_fiscal_tga(st: Store) -> int:
    url = ("https://api.fiscaldata.treasury.gov/services/api/fiscal_service/"
           "v1/accounting/dts/operating_cash_balance?sort=-record_date&page[size]=200")
    data = http_json(url)
    rows = 0
    for r in data.get("data", []):
        if "Closing Balance" in (r.get("account_type") or ""):
            # FiscalData puts the balance in open_today_bal for every row type;
            # close_today_bal is the string "null" in this dataset.
            rows += st.obs("TGA_USD_M", r["record_date"], r.get("open_today_bal"),
                           "USD millions", "treasury_fiscaldata")
    return rows


def collect_coinbase(st: Store) -> int:
    rows = 0
    for sym, product in [("BTC", "BTC-USD"), ("ETH", "ETH-USD")]:
        # daily, paginated backwards (max 300 candles per request)
        end = now_utc()
        for _ in range(4):
            start = end - timedelta(days=299)
            q = urllib.parse.urlencode({
                "granularity": 86400, "start": iso(start), "end": iso(end)})
            data = http_json(f"https://api.exchange.coinbase.com/products/{product}/candles?{q}")
            if not data:
                break
            for ts, low, high, open_, close, vol in data:
                d = datetime.fromtimestamp(ts, timezone.utc).date().isoformat()
                rows += st.candle(sym, "1d", d, open_, high, low, close, vol, "coinbase")
                rows += st.obs(f"{sym}_USD", d, close, "USD", "coinbase")
            end = start - timedelta(days=1)
            time.sleep(0.3)
        # hourly, most recent ~12 days
        data = http_json(
            f"https://api.exchange.coinbase.com/products/{product}/candles?granularity=3600")
        for ts, low, high, open_, close, vol in data:
            t = iso(datetime.fromtimestamp(ts, timezone.utc))
            rows += st.candle(sym, "1h", t, open_, high, low, close, vol, "coinbase")
    return rows


def _okx(path: str):
    data = http_json("https://www.okx.com" + path)
    if data.get("code") != "0":
        raise RuntimeError(f"OKX {data.get('code')} {data.get('msg')}")
    return data.get("data", [])


def collect_okx(st: Store) -> int:
    rows = 0
    ts_now = iso(now_utc())
    for sym in ["BTC", "ETH"]:
        inst = f"{sym}-USDT-SWAP"
        for bar, tf in [("1D", "1d"), ("1H", "1h")]:
            for c in _okx(f"/api/v5/market/candles?instId={inst}&bar={bar}&limit=300"):
                t = datetime.fromtimestamp(int(c[0]) / 1000, timezone.utc)
                key = t.date().isoformat() if tf == "1d" else iso(t)
                rows += st.candle(f"{sym}USDT_PERP", tf, key, float(c[1]), float(c[2]),
                                  float(c[3]), float(c[4]), float(c[6]), "okx")
        funding = _okx(f"/api/v5/public/funding-rate?instId={inst}")[0]
        oi = _okx(f"/api/v5/public/open-interest?instType=SWAP&instId={inst}")[0]
        mark = _okx(f"/api/v5/public/mark-price?instType=SWAP&instId={inst}")[0]
        idx = _okx(f"/api/v5/market/index-tickers?instId={sym}-USDT")[0]
        ls = _okx(f"/api/v5/rubik/stat/contracts/long-short-account-ratio?ccy={sym}&period=1D")
        for t_ms, ratio in ls:
            d = datetime.fromtimestamp(int(t_ms) / 1000, timezone.utc).date().isoformat()
            rows += st.obs(f"{sym}_LS_RATIO_OKX", d, ratio, "ratio", "okx")
        oiv = _okx(f"/api/v5/rubik/stat/contracts/open-interest-volume?ccy={sym}&period=1D")
        for t_ms, oi_usd, vol_usd in oiv:
            d = datetime.fromtimestamp(int(t_ms) / 1000, timezone.utc).date().isoformat()
            rows += st.obs(f"{sym}_OI_USD_OKX", d, oi_usd, "USD", "okx")
            rows += st.obs(f"{sym}_PERP_VOL_USD_OKX", d, vol_usd, "USD", "okx")
        # recent liquidations (list may truncate in extreme moves)
        liq_long = liq_short = 0.0
        try:
            data = _okx(f"/api/v5/public/liquidation-orders?instType=SWAP&uly={sym}-USDT&state=filled&limit=100")
            cutoff = (now_utc() - timedelta(hours=24)).timestamp() * 1000
            for group in data:
                for d in group.get("details", []):
                    if float(d.get("ts", 0)) >= cutoff:
                        # sz is in contracts; OKX BTC/ETH swap contract = 0.01 / 0.1 coin
                        mult = 0.01 if sym == "BTC" else 0.1
                        usd = float(d["sz"]) * mult * float(d["bkPx"])
                        if d.get("posSide") == "long":
                            liq_long += usd
                        elif d.get("posSide") == "short":
                            liq_short += usd
        except Exception:
            pass
        st.db.execute(
            "INSERT INTO derivatives VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(ts,symbol,venue) DO UPDATE SET mark_price=excluded.mark_price,"
            "index_price=excluded.index_price,funding_rate=excluded.funding_rate,"
            "open_interest=excluded.open_interest,open_interest_usd=excluded.open_interest_usd,"
            "long_short_ratio=excluded.long_short_ratio,"
            "liquidation_long_usd=excluded.liquidation_long_usd,"
            "liquidation_short_usd=excluded.liquidation_short_usd,fetched_at=excluded.fetched_at",
            (ts_now, sym, "okx", float(mark["markPx"]), float(idx["idxPx"]),
             float(funding["fundingRate"]), float(oi["oiCcy"]), float(oi["oiUsd"]),
             float(ls[0][1]) if ls else None, liq_long, liq_short, st.fetched))
        rows += 1
        time.sleep(0.3)
    return rows


def collect_upbit(st: Store) -> int:
    rows = 0
    for sym in ["BTC", "ETH"]:
        data = http_json(
            f"https://api.upbit.com/v1/candles/days?market=KRW-{sym}&count=200")
        for c in data:
            d = c["candle_date_time_utc"][:10]
            rows += st.candle(f"{sym}_KRW", "1d", d, c["opening_price"], c["high_price"],
                              c["low_price"], c["trade_price"],
                              c["candle_acc_trade_volume"], "upbit")
            rows += st.obs(f"{sym}_KRW", d, c["trade_price"], "KRW", "upbit")
    return rows


def collect_deribit(st: Store) -> int:
    rows = 0
    today = now_utc().date()
    for sym in ["BTC", "ETH"]:
        data = http_json("https://www.deribit.com/api/v2/public/"
                         f"get_book_summary_by_currency?currency={sym}&kind=option")
        opts = data.get("result", [])
        if not opts:
            continue
        spot = opts[0].get("estimated_delivery_price")
        total_oi = sum(o.get("open_interest") or 0 for o in opts)
        put_oi = sum(o.get("open_interest") or 0 for o in opts
                     if o["instrument_name"].endswith("-P"))
        call_oi = total_oi - put_oi
        # nearest expiry at least 7 days out: max pain + ATM IV
        expiries = {}
        for o in opts:
            parts = o["instrument_name"].split("-")
            if len(parts) != 4:
                continue
            try:
                exp = datetime.strptime(parts[1], "%d%b%y").date()
            except ValueError:
                continue
            expiries.setdefault(exp, []).append(o)
        future = [e for e in sorted(expiries) if (e - today).days >= 7]
        max_pain = atm_iv = None
        if future and spot:
            chain = expiries[future[0]]
            strikes = sorted({float(o["instrument_name"].split("-")[2]) for o in chain})
            best = None
            for k in strikes:
                pain = 0.0
                for o in chain:
                    strike = float(o["instrument_name"].split("-")[2])
                    oi = o.get("open_interest") or 0
                    if o["instrument_name"].endswith("-C"):
                        pain += oi * max(0.0, k - strike)
                    else:
                        pain += oi * max(0.0, strike - k)
                if best is None or pain < best[1]:
                    best = (k, pain)
            max_pain = best[0] if best else None
            atm = [o for o in chain if o.get("mark_iv")]
            if atm:
                atm.sort(key=lambda o: abs(float(o["instrument_name"].split("-")[2]) - spot))
                atm_iv = statistics.mean(o["mark_iv"] for o in atm[:2])
        d = today.isoformat()
        rows += st.obs(f"{sym}_OPT_OI_DERIBIT", d, total_oi, "contracts", "deribit")
        rows += st.obs(f"{sym}_OPT_PUT_CALL_OI_DERIBIT", d,
                       put_oi / call_oi if call_oi else None, "ratio", "deribit")
        rows += st.obs(f"{sym}_OPT_MAX_PAIN_DERIBIT", d, max_pain, "USD", "deribit")
        rows += st.obs(f"{sym}_OPT_ATM_IV_DERIBIT", d, atm_iv, "percent", "deribit")
    return rows


def collect_hyperliquid(st: Store) -> int:
    data = http_json("https://api.hyperliquid.xyz/info",
                     data=b'{"type":"metaAndAssetCtxs"}',
                     headers={"Content-Type": "application/json"})
    meta, ctxs = data[0]["universe"], data[1]
    rows, ts_now = 0, iso(now_utc())
    for asset, ctx in zip(meta, ctxs):
        if asset["name"] not in ("BTC", "ETH"):
            continue
        mark = float(ctx["markPx"])
        oi_coin = float(ctx["openInterest"])
        st.db.execute(
            "INSERT INTO derivatives(ts,symbol,venue,mark_price,index_price,funding_rate,"
            "open_interest,open_interest_usd,fetched_at) VALUES(?,?,?,?,?,?,?,?,?) "
            "ON CONFLICT(ts,symbol,venue) DO UPDATE SET mark_price=excluded.mark_price,"
            "funding_rate=excluded.funding_rate,open_interest=excluded.open_interest,"
            "open_interest_usd=excluded.open_interest_usd,fetched_at=excluded.fetched_at",
            (ts_now, asset["name"], "hyperliquid", mark,
             float(ctx.get("oraclePx") or mark), float(ctx["funding"]),
             oi_coin, oi_coin * mark, st.fetched))
        rows += 1
    return rows


def collect_coingecko(st: Store) -> int:
    data = http_json("https://api.coingecko.com/api/v3/global")["data"]
    d = now_utc().date().isoformat()
    rows = 0
    rows += st.obs("CRYPTO_MCAP_USD", d, data["total_market_cap"]["usd"], "USD", "coingecko")
    rows += st.obs("BTC_DOMINANCE", d, data["market_cap_percentage"].get("btc"),
                   "percent", "coingecko")
    rows += st.obs("ETH_DOMINANCE", d, data["market_cap_percentage"].get("eth"),
                   "percent", "coingecko")
    return rows


def collect_stablecoins(st: Store) -> int:
    data = http_json("https://stablecoins.llama.fi/stablecoins?includePrices=true")
    d = now_utc().date().isoformat()
    total = 0.0
    rows = 0
    for a in data.get("peggedAssets", []):
        circ = (a.get("circulating") or {}).get("peggedUSD") or 0
        total += circ
        if a.get("symbol") in ("USDT", "USDC", "DAI", "USDS"):
            rows += st.obs(f"STABLE_{a['symbol']}_USD", d, circ, "USD", "defillama")
    rows += st.obs("STABLE_TOTAL_USD", d, total, "USD", "defillama")
    return rows


def collect_mempool(st: Store) -> int:
    rows = 0
    data = http_json("https://mempool.space/api/v1/mining/hashrate/3m")
    for h in data.get("hashrates", []):
        d = datetime.fromtimestamp(h["timestamp"], timezone.utc).date().isoformat()
        rows += st.obs("BTC_HASHRATE_EH", d, h["avgHashrate"] / 1e18, "EH/s", "mempool")
    fees = http_json("https://mempool.space/api/v1/fees/recommended")
    rows += st.obs("BTC_FEE_FAST_SATVB", now_utc().date().isoformat(),
                   fees.get("fastestFee"), "sat/vB", "mempool")
    return rows


def collect_kraken(st: Store) -> int:
    data = http_json("https://api.kraken.com/0/public/Ticker?pair=XBTUSD,ETHUSD")
    d = now_utc().date().isoformat()
    rows = 0
    for key, sym in [("XXBTZUSD", "BTC"), ("XETHZUSD", "ETH")]:
        if key in data.get("result", {}):
            rows += st.obs(f"{sym}_USD_KRAKEN", d,
                           data["result"][key]["c"][0], "USD", "kraken")
    return rows


def collect_fear_greed(st: Store) -> int:
    data = http_json("https://api.alternative.me/fng/?limit=60")
    rows = 0
    for r in data.get("data", []):
        d = datetime.fromtimestamp(int(r["timestamp"]), timezone.utc).date().isoformat()
        rows += st.obs("CRYPTO_FEAR_GREED", d, r["value"], "0-100", "alternative_me")
    return rows


COT_MARKETS = {
    "E-MINI S&P 500": "COT_ES", "NASDAQ-100": "COT_NQ", "BITCOIN": "COT_BTC",
    "JAPANESE YEN": "COT_JPY", "UST 10Y NOTE": "COT_UST10Y",
    "UST 2Y NOTE": "COT_UST2Y", "USD INDEX": "COT_DXY",
}


def collect_cftc(st: Store) -> int:
    """Traders in Financial Futures, futures-only, current-year file."""
    year = now_utc().year
    raw = http(f"https://www.cftc.gov/files/dea/history/fut_fin_txt_{year}.zip")
    rows = 0
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        name = z.namelist()[0]
        text = z.read(name).decode("utf-8", "replace")
    reader = csv.DictReader(io.StringIO(text))
    fields = {f.strip().lower(): f for f in (reader.fieldnames or [])}

    def col(*keys):
        for k in keys:
            for low, orig in fields.items():
                if k in low:
                    return orig
        return None

    c_market = col("market_and_exchange_names", "market")
    c_date = col("report_date_as_yyyy-mm-dd", "report_date")
    c_oi = col("open_interest_all")
    c_lev_long = col("lev_money_positions_long_all", "leveraged")
    c_lev_short = col("lev_money_positions_short_all")
    c_am_long = col("asset_mgr_positions_long_all")
    c_am_short = col("asset_mgr_positions_short_all")
    if not all([c_market, c_date, c_oi]):
        raise RuntimeError(f"COT header not recognised: {reader.fieldnames}")
    for r in reader:
        market = (r[c_market] or "").upper()
        tag = next((v for k, v in COT_MARKETS.items() if k in market), None)
        if not tag:
            continue
        d = parse_date(r[c_date])

        def num(c):
            try:
                return float(str(r[c]).replace(",", "")) if c else None
            except ValueError:
                return None

        rows += st.obs(f"{tag}_OI", d, num(c_oi), "contracts", "cftc_tff")
        if c_lev_long and c_lev_short:
            rows += st.obs(f"{tag}_LEV_NET", d,
                           (num(c_lev_long) or 0) - (num(c_lev_short) or 0),
                           "contracts", "cftc_tff")
        if c_am_long and c_am_short:
            rows += st.obs(f"{tag}_AM_NET", d,
                           (num(c_am_long) or 0) - (num(c_am_short) or 0),
                           "contracts", "cftc_tff")
    return rows


COLLECTORS = [
    ("cboe", collect_cboe), ("treasury_yield", collect_treasury_yield),
    ("nyfed", collect_nyfed), ("fx", collect_fx), ("bls", collect_bls),
    ("fiscal_tga", collect_fiscal_tga), ("coinbase", collect_coinbase),
    ("okx", collect_okx), ("upbit", collect_upbit),
    ("deribit", collect_deribit), ("hyperliquid", collect_hyperliquid),
    ("coingecko", collect_coingecko), ("stablecoins", collect_stablecoins),
    ("mempool", collect_mempool), ("kraken", collect_kraken),
    ("fear_greed", collect_fear_greed), ("cftc", collect_cftc),
]


# ---------------- analysis ----------------

def series(st: Store, sid: str, limit: int = 400):
    rows = st.db.execute(
        "SELECT ts,value FROM observations WHERE series_id=? ORDER BY ts DESC LIMIT ?",
        (sid, limit)).fetchall()
    return [(r["ts"], r["value"]) for r in reversed(rows)]


def latest(st: Store, sid: str):
    s = series(st, sid, 2)
    return s[-1] if s else (None, None)


def pct_change(s, n):
    if len(s) <= n or s[-1 - n][1] == 0:
        return None
    return (s[-1][1] / s[-1 - n][1] - 1) * 100


def realized_vol(s, n=20):
    vals = [v for _, v in s[-(n + 1):]]
    if len(vals) < 5:
        return None
    rets = [math.log(vals[i] / vals[i - 1]) for i in range(1, len(vals))]
    return statistics.pstdev(rets) * math.sqrt(252) * 100


def correlation(a, b, n=60):
    da, db = dict(a), dict(b)
    dates = sorted(set(da) & set(db))[-n:]
    if len(dates) < 20:
        return None
    xa = [math.log(da[dates[i]] / da[dates[i - 1]]) for i in range(1, len(dates))]
    xb = [math.log(db[dates[i]] / db[dates[i - 1]]) for i in range(1, len(dates))]
    if statistics.pstdev(xa) == 0 or statistics.pstdev(xb) == 0:
        return None
    return statistics.correlation(xa, xb)


def add_alert(st, rule, severity, title, detail):
    key = f"{now_utc().date().isoformat()}:{rule}"
    cur = st.db.execute(
        "INSERT OR IGNORE INTO alerts(detected_at,rule,severity,title,detail,dedupe_key)"
        " VALUES(?,?,?,?,?,?)",
        (iso(now_utc()), rule, severity, title, detail, key))
    st.db.commit()
    if cur.rowcount:
        return {"rule": rule, "severity": severity, "title": title, "detail": detail}
    return None


def evaluate_alerts(st: Store):
    """Conservative thresholds. Alerts are facts to review, not trade signals."""
    out = []

    def fire(rule, sev, title, detail):
        a = add_alert(st, rule, sev, title, detail)
        if a:
            out.append(a)

    spx = series(st, "IDX_SPX")
    ch = pct_change(spx, 1)
    if ch is not None and abs(ch) >= 2:
        fire("spx_1d_2pct", "high", f"S&P 500 일간 {ch:+.2f}%",
             f"최근 종가 {spx[-1][1]:,.1f} ({spx[-1][0]}). 방향과 무관하게 이례적 움직임이에요.")
    vix, vix3m = series(st, "IDX_VIX"), series(st, "IDX_VIX3M")
    if vix:
        vch = pct_change(vix, 1)
        if vix[-1][1] >= 30:
            fire("vix_30", "high", f"VIX {vix[-1][1]:.1f}",
                 "VIX가 30 이상이에요. 변동성 국면 점검이 필요해요.")
        elif vch is not None and vch >= 25:
            fire("vix_jump", "medium", f"VIX 일간 {vch:+.1f}%",
                 f"VIX {vix[-1][1]:.1f}.")
    if vix and vix3m and vix[-1][1] > vix3m[-1][1]:
        fire("vix_inversion", "medium", "VIX 기간구조 역전",
             f"VIX {vix[-1][1]:.1f} > VIX3M {vix3m[-1][1]:.1f}. 단기 변동성 프리미엄이 커졌어요.")
    for sym in ["BTC", "ETH"]:
        s = series(st, f"{sym}_USD")
        ch = pct_change(s, 1)
        if ch is not None and abs(ch) >= 7:
            fire(f"{sym.lower()}_1d_7pct", "high", f"{sym} 일간 {ch:+.2f}%",
                 f"최근 종가 ${s[-1][1]:,.0f} ({s[-1][0]}).")
        row = st.db.execute(
            "SELECT * FROM derivatives WHERE symbol=? AND venue='okx'"
            " ORDER BY ts DESC LIMIT 1", (sym,)).fetchone()
        if row:
            ann = row["funding_rate"] * 3 * 365 * 100
            if abs(ann) >= 50:
                fire(f"{sym.lower()}_funding_extreme", "medium",
                     f"{sym} 펀딩비 연환산 {ann:+.0f}%",
                     "OKX 무기한 선물 펀딩비가 극단 구간이에요. 포지션 쏠림을 확인하세요.")
            if row["long_short_ratio"] and (row["long_short_ratio"] >= 2.5
                                            or row["long_short_ratio"] <= 0.7):
                fire(f"{sym.lower()}_ls_extreme", "medium",
                     f"{sym} 롱/숏 계정비 {row['long_short_ratio']:.2f}",
                     "OKX 계정 기준 롱/숏 비율이 극단 구간이에요. 계정 수 기준이라 금액 기준과 다를 수 있어요.")
            liq = (row["liquidation_long_usd"] or 0) + (row["liquidation_short_usd"] or 0)
            if liq >= 50_000_000:
                fire(f"{sym.lower()}_liquidation", "medium",
                     f"{sym} OKX 24h 청산 약 ${liq/1e6:.0f}M",
                     f"롱 청산 ${(row['liquidation_long_usd'] or 0)/1e6:.0f}M, "
                     f"숏 청산 ${(row['liquidation_short_usd'] or 0)/1e6:.0f}M. "
                     "최근 목록 기준이라 실제보다 작을 수 있어요.")
    for sid, label in [("UST_10Y", "미국 10년물"), ("UST_2Y", "미국 2년물")]:
        s = series(st, sid)
        if len(s) >= 2 and abs(s[-1][1] - s[-2][1]) >= 0.10:
            fire(f"{sid.lower()}_10bp", "medium",
                 f"{label} 금리 일간 {(s[-1][1]-s[-2][1])*100:+.0f}bp",
                 f"최근 {s[-1][1]:.2f}% ({s[-1][0]}).")
    for sid, label in [("USD_KRW", "달러/원"), ("USD_JPY", "달러/엔")]:
        s = series(st, sid)
        ch = pct_change(s, 1)
        if ch is not None and abs(ch) >= 1.5:
            fire(f"{sid.lower()}_1d", "medium", f"{label} 일간 {ch:+.2f}%",
                 f"최근 {s[-1][1]:,.2f} ({s[-1][0]}).")
    stbl = series(st, "STABLE_TOTAL_USD")
    ch = pct_change(stbl, 7)
    if ch is not None and abs(ch) >= 1:
        fire("stablecoin_7d_1pct", "medium", f"스테이블코인 총공급 7일 {ch:+.2f}%",
             "암호화폐 유동성 proxy의 유의미한 변화예요.")
    sofr, effr = series(st, "SOFR"), series(st, "EFFR")
    if sofr and effr and sofr[-1][1] - effr[-1][1] >= 0.10:
        fire("sofr_effr_spread", "medium",
             f"SOFR-EFFR {(sofr[-1][1]-effr[-1][1])*100:.0f}bp",
             "단기 자금시장 압력 가능성을 점검하세요.")
    return out


def snapshot(st: Store) -> dict:
    out = {}
    for sid in ["IDX_SPX", "IDX_DJX", "IDX_RUT", "IDX_VIX", "IDX_VIX3M",
                "IDX_VXN", "IDX_SKEW", "BTC_USD", "ETH_USD", "UST_2Y",
                "UST_10Y", "UST_30Y", "EFFR", "SOFR", "USD_KRW", "USD_JPY",
                "BTC_DOMINANCE", "CRYPTO_FEAR_GREED", "TGA_USD_M"]:
        s = series(st, sid)
        if s:
            out[sid] = {"date": s[-1][0], "value": s[-1][1],
                        "chg_1d_pct": pct_change(s, 1),
                        "chg_5d_pct": pct_change(s, 5),
                        "chg_20d_pct": pct_change(s, 20),
                        "chg_60d_pct": pct_change(s, 60),
                        "vol20_ann_pct": realized_vol(s)}
    # kimchi premium
    btc, krw, fx = latest(st, "BTC_USD"), latest(st, "BTC_KRW"), latest(st, "USD_KRW")
    if all(v for _, v in [btc, krw, fx]):
        out["BTC_KIMCHI_PREMIUM_PCT"] = {
            "date": krw[0], "value": (krw[1] / (btc[1] * fx[1]) - 1) * 100}
    out["_corr_btc_spx_60d"] = correlation(series(st, "BTC_USD"), series(st, "IDX_SPX"))
    out["_corr_eth_btc_60d"] = correlation(series(st, "ETH_USD"), series(st, "BTC_USD"))
    return out


def fmt(v, digits=2):
    return "—" if v is None else f"{v:,.{digits}f}"


def report(st: Store) -> str:
    snap = snapshot(st)
    lines = [f"# 시장 관측 스냅샷 ({now_utc().astimezone(KST):%Y-%m-%d %H:%M} KST)",
             "", "확인된 데이터만 정리한 사실 스냅샷이에요. 방향 판단은 별도 분석에서 다뤄요. "
             "암호화폐의 오늘 값은 UTC 기준 진행 중인 일봉이라 전일 종가와 성격이 달라요.",
             "", "| 지표 | 최근값 | 기준일 | 1일 | 5일 | 20일 | 60일 | 20일 실현변동성(연) |",
             "|---|---:|---|---:|---:|---:|---:|---:|"]
    labels = {"IDX_SPX": "S&P 500", "IDX_DJX": "Dow Jones (DJX)", "IDX_RUT": "Russell 2000",
              "IDX_VIX": "VIX", "IDX_VIX3M": "VIX3M", "IDX_VXN": "VXN",
              "IDX_SKEW": "SKEW", "BTC_USD": "BTC/USD", "ETH_USD": "ETH/USD",
              "UST_2Y": "미국 2년물 %", "UST_10Y": "미국 10년물 %",
              "UST_30Y": "미국 30년물 %", "EFFR": "EFFR %", "SOFR": "SOFR %",
              "USD_KRW": "달러/원", "USD_JPY": "달러/엔",
              "BTC_DOMINANCE": "BTC 도미넌스 %", "CRYPTO_FEAR_GREED": "크립토 공포·탐욕",
              "TGA_USD_M": "TGA ($M)"}
    for sid, label in labels.items():
        r = snap.get(sid)
        if not r:
            lines.append(f"| {label} | 데이터 없음 | — | — | — | — | — | — |")
            continue
        lines.append(
            f"| {label} | {fmt(r['value'])} | {r['date']} | {fmt(r['chg_1d_pct'])}% | "
            f"{fmt(r['chg_5d_pct'])}% | {fmt(r['chg_20d_pct'])}% | "
            f"{fmt(r['chg_60d_pct'])}% | {fmt(r['vol20_ann_pct'])}% |")
    kp = snap.get("BTC_KIMCHI_PREMIUM_PCT")
    if kp:
        lines += ["", f"- BTC 김치프리미엄 추정: {kp['value']:+.2f}% ({kp['date']}, "
                      "Coinbase·Upbit 종가와 ECB 기준환율 조합이라 시점 차이가 있어요)"]
    lines += [f"- 60일 일간수익률 상관 BTC–S&P500: {fmt(snap.get('_corr_btc_spx_60d'))}",
              f"- 60일 일간수익률 상관 ETH–BTC: {fmt(snap.get('_corr_eth_btc_60d'))}", ""]
    lines.append("## 파생상품 스냅샷")
    for row in st.db.execute(
            "SELECT * FROM derivatives d WHERE ts=(SELECT MAX(ts) FROM derivatives"
            " WHERE venue=d.venue AND symbol=d.symbol) ORDER BY venue,symbol"):
        ann = row["funding_rate"] * 3 * 365 * 100 if row["funding_rate"] is not None else None
        lines.append(
            f"- {row['venue']} {row['symbol']}: mark {fmt(row['mark_price'])}, "
            f"funding 연환산 {fmt(ann)}%, OI ${fmt((row['open_interest_usd'] or 0)/1e9)}B"
            + (f", 롱/숏 계정비 {row['long_short_ratio']:.2f}"
               if row["long_short_ratio"] else ""))
    lines += ["", "## 최근 7일 알림"]
    alerts = st.db.execute(
        "SELECT * FROM alerts WHERE detected_at>=? ORDER BY detected_at DESC",
        (iso(now_utc() - timedelta(days=7)),)).fetchall()
    if alerts:
        lines += [f"- [{a['severity']}] {a['title']} — {a['detail']}" for a in alerts]
    else:
        lines.append("- 없음")
    lines += ["", "## 데이터 신선도"]
    for row in st.db.execute(
            "SELECT source,status,finished_at,rows,error FROM source_runs"
            " WHERE id IN (SELECT MAX(id) FROM source_runs GROUP BY source)"
            " ORDER BY source"):
        lines.append(f"- {row['source']}: {row['status']} {row['finished_at'] or ''} "
                     f"rows={row['rows']}" + (f" error={row['error']}" if row["error"] else ""))
    return "\n".join(lines) + "\n"


def status(st: Store) -> dict:
    q = lambda sql: st.db.execute(sql).fetchone()[0]
    return {
        "db_path": str(DB_PATH), "db_bytes": DB_PATH.stat().st_size if DB_PATH.exists() else 0,
        "observations": q("SELECT COUNT(*) FROM observations"),
        "series": q("SELECT COUNT(DISTINCT series_id) FROM observations"),
        "candles": q("SELECT COUNT(*) FROM candles"),
        "derivatives_snapshots": q("SELECT COUNT(*) FROM derivatives"),
        "alerts": q("SELECT COUNT(*) FROM alerts"),
        "obs_range": [q("SELECT MIN(ts) FROM observations"),
                      q("SELECT MAX(ts) FROM observations")],
        "last_runs": [dict(r) for r in st.db.execute(
            "SELECT source,status,finished_at,rows,error FROM source_runs"
            " WHERE id IN (SELECT MAX(id) FROM source_runs GROUP BY source) ORDER BY source")],
    }


def validate(st: Store) -> dict:
    problems = []
    checks = {
        "btc_positive": "SELECT COUNT(*) FROM observations WHERE series_id='BTC_USD' AND value<=0",
        "vix_range": "SELECT COUNT(*) FROM observations WHERE series_id='IDX_VIX' AND (value<5 OR value>150)",
        "yield_range": "SELECT COUNT(*) FROM observations WHERE series_id LIKE 'UST_%' AND (value<-1 OR value>20)",
        "null_candles": "SELECT COUNT(*) FROM candles WHERE close IS NULL",
        "bad_ohlc": "SELECT COUNT(*) FROM candles WHERE high<low",
    }
    for name, sql in checks.items():
        n = st.db.execute(sql).fetchone()[0]
        if n:
            problems.append(f"{name}: {n} rows")
    stale = []
    for row in st.db.execute(
            "SELECT series_id,MAX(ts) m FROM observations GROUP BY series_id"):
        try:
            d = datetime.fromisoformat(row["m"][:10]).date()
        except ValueError:
            continue
        age = (now_utc().date() - d).days
        if age > 45 and not row["series_id"].startswith(("CPI", "CORE", "UNRATE", "PAYROLL", "AHE")):
            stale.append(f"{row['series_id']} last={row['m']} age={age}d")
    return {"ok": not problems, "problems": problems, "stale_series": stale,
            "status": status(st)}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("collect")
    c.add_argument("--force", action="store_true", help="ignore per-source intervals")
    c.add_argument("--only", help="comma-separated source names")
    sub.add_parser("status")
    sub.add_parser("validate")
    r = sub.add_parser("report")
    r.add_argument("--out", help="write markdown report to this path")
    args = ap.parse_args()
    st = Store()
    if args.cmd == "collect":
        only = set(args.only.split(",")) if args.only else None
        results = []
        for name, fn in COLLECTORS:
            if only and name not in only:
                continue
            results.append(st.run_source(name, fn, force=args.force))
        alerts = evaluate_alerts(st)
        print(json.dumps({"results": results, "new_alerts": alerts},
                         ensure_ascii=False, indent=2))
        # machine-readable last line for the hook script
        print("ALERTS_JSON=" + json.dumps(alerts, ensure_ascii=False))
    elif args.cmd == "status":
        print(json.dumps(status(st), ensure_ascii=False, indent=2))
    elif args.cmd == "validate":
        print(json.dumps(validate(st), ensure_ascii=False, indent=2))
    elif args.cmd == "report":
        text = report(st)
        if args.out:
            Path(args.out).write_text(text, encoding="utf-8")
            print(args.out)
        else:
            print(text)


if __name__ == "__main__":
    main()
