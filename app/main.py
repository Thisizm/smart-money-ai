import os
import json
import re
import html
import sqlite3
import urllib.parse
import urllib.request
import urllib.error
import gzip
import hmac
import math
import time
import threading
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed

from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles

from .pro_analysis import advanced_analysis
from .intelligence_engine import assess_hidden_intelligence, apply_intelligence_gate
from .backtesting import run_research_backtest
from .paper_trading import init_paper_db, record_signal, monitor_open_trades, list_paper_trades, close_paper_trade
from .ai_brain import call_openrouter, validate_decision

APP_DIR = os.path.dirname(os.path.abspath(__file__))
ROOT_DIR = os.path.dirname(APP_DIR)
def _database_path():
    configured = os.getenv("DATABASE_PATH")
    if configured:
        return configured
    persistent_dir = os.getenv("PERSISTENT_DATA_DIR", "/var/data")
    if os.path.isdir(persistent_dir) and os.access(persistent_dir, os.W_OK):
        persistent_path = os.path.join(persistent_dir, "alerts.db")
        legacy_path = os.path.join(ROOT_DIR, "alerts.db")
        if not os.path.exists(persistent_path) and os.path.exists(legacy_path):
            try:
                import shutil
                shutil.copy2(legacy_path, persistent_path)
            except OSError:
                pass
        return persistent_path
    return os.path.join(ROOT_DIR, "alerts.db")


DB_PATH = _database_path()

TWELVE_DATA_API_KEY = os.getenv("TWELVE_DATA_API_KEY", "")
SIFTINGIO_API_KEY = os.getenv("SIFTINGIO_API_KEY", "")
ALLOW_METAL_FUTURES_PROXY = os.getenv("ALLOW_METAL_FUTURES_PROXY", "false").lower() in ("1", "true", "yes")
COINGECKO_API_KEY = os.getenv("COINGECKO_API_KEY", "")
COINMARKETCAP_API_KEY = os.getenv("COINMARKETCAP_API_KEY", "")
FRED_API_KEY = os.getenv("FRED_API_KEY", "")
AI_API_KEY = os.getenv("AI_API_KEY") or os.getenv("OPENAI_API_KEY", "")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
AI_MODEL = os.getenv("AI_MODEL", "gemini-2.5-flash")
WEBHOOK_TOKEN = os.getenv("WEBHOOK_TOKEN", "")

app = FastAPI(title="Smart Money AI | Crypto, Gold & Silver")
app.mount("/static", StaticFiles(directory=os.path.join(ROOT_DIR, "static")), name="static")

CRYPTO_DEFAULT = [
    "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT",
    "ADAUSDT", "DOGEUSDT", "LINKUSDT", "AVAXUSDT", "LTCUSDT",
    "TRXUSDT", "DOTUSDT", "BCHUSDT", "NEARUSDT", "UNIUSDT",
    "SUIUSDT", "TONUSDT", "ETCUSDT", "APTUSDT", "ARBUSDT"
]
CRYPTO = list(CRYPTO_DEFAULT)
METALS = {"gold": "XAUUSDT", "silver": "XAGUSDT"}
TWELVE_DATA_METAL_SYMBOLS = {"XAUUSDT": "XAU/USD", "XAGUSDT": "XAG/USD"}
TIMEFRAMES = {
    "5m": {"binance": "5m", "twelve": "5min"},
    "15m": {"binance": "15m", "twelve": "15min"},
    "1h": {"binance": "1h", "twelve": "1h"},
    "4h": {"binance": "4h", "twelve": "4h"},
    "1d": {"binance": "1d", "twelve": "1day"},
    "1w": {"binance": "1w", "twelve": "1week"},
}
NEWS_CACHE = {}
GDELT_LOCK = threading.Lock()
GDELT_LAST_REQUEST_AT = 0.0
MACRO_CACHE = {"at": 0, "data": None}
QUOTE_CACHE = {}
QUOTE_CACHE_LOCK = threading.Lock()
BINANCE_SYMBOLS_CACHE = {"at": 0.0, "symbols": list(CRYPTO_DEFAULT)}
BINANCE_SYMBOLS_LOCK = threading.Lock()
DOMINANCE_CACHE = {"at": 0.0, "data": None}
DOMINANCE_LOCK = threading.Lock()
MARGINPAD_CACHE = {}
MARGINPAD_LOCK = threading.Lock()
ECONOMIC_CALENDAR_CACHE = {"at": 0.0, "data": None}
MARGINPAD_SCREENER_CACHE = {"at": 0.0, "data": None}

# Live progress for the main technical-analysis request (in-memory, per process).
ANALYSIS_PROGRESS = {}
ANALYSIS_PROGRESS_LOCK = threading.Lock()


def _set_analysis_progress(request_id, stage, detail, done=False):
    if not request_id:
        return
    now = time.time()
    with ANALYSIS_PROGRESS_LOCK:
        previous = ANALYSIS_PROGRESS.get(request_id, {})
        timings = dict(previous.get("timings") or {})
        if previous.get("stage") and previous.get("stage_started_at"):
            timings[previous["stage"]] = round(
                (now - previous["stage_started_at"]) * 1000
            )
        ANALYSIS_PROGRESS[request_id] = {
            "request_id": request_id, "stage": stage, "detail": detail,
            "stage_started_at": now, "updated_at": now,
            "started_at": previous.get("started_at", now),
            "timings": timings, "done": bool(done)
        }
        if len(ANALYSIS_PROGRESS) > 150:
            oldest = sorted(ANALYSIS_PROGRESS.items(), key=lambda item: item[1].get("updated_at", 0))
            for old_id, _ in oldest[:len(ANALYSIS_PROGRESS) - 120]:
                ANALYSIS_PROGRESS.pop(old_id, None)


@app.get("/api/analyze-progress")
def api_analyze_progress(request_id: str):
    with ANALYSIS_PROGRESS_LOCK:
        state = ANALYSIS_PROGRESS.get(request_id)
        if not state:
            return {"available": False, "stage": "starting", "detail": "در حال آماده‌سازی درخواست…"}
        now = time.time()
        result = dict(state)
        result["timings"] = dict(state.get("timings") or {})
        result["stage_elapsed_ms"] = round((now - state.get("stage_started_at", now)) * 1000)
        result["total_elapsed_ms"] = round((now - state.get("started_at", now)) * 1000)
        return {"available": True, **result}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def db():
    con = sqlite3.connect(DB_PATH)
    con.row_factory = sqlite3.Row
    return con


def init_db():
    with db() as con:
        con.execute("""
        CREATE TABLE IF NOT EXISTS alerts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            created_at TEXT,
            symbol TEXT,
            timeframe TEXT,
            signal TEXT,
            price REAL,
            message TEXT
        )
        """)
        con.execute("""
        CREATE TABLE IF NOT EXISTS dominance_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sampled_at REAL NOT NULL,
            source TEXT,
            btc REAL,
            eth REAL,
            usdt REAL,
            total_market_cap REAL,
            usdt_market_cap REAL
        )
        """)
        columns = {row["name"] for row in con.execute("PRAGMA table_info(dominance_history)").fetchall()}
        if "source_updated_at" not in columns:
            con.execute("ALTER TABLE dominance_history ADD COLUMN source_updated_at TEXT")
        con.execute("CREATE INDEX IF NOT EXISTS idx_dominance_history_sampled_at ON dominance_history(sampled_at)")


init_db()
init_paper_db()

# Keep simulated trades monitored while the web process is awake, even when
# the browser is closed. Render may suspend free instances while idle.
_paper_monitor_stop = threading.Event()
_paper_monitor_thread = None


def _paper_monitor_loop():
    while not _paper_monitor_stop.wait(15):
        try:
            monitor_open_trades(get_live_quote)
        except Exception:
            # Monitoring must never take down the API process.
            continue


@app.on_event("startup")
def start_paper_trade_monitor():
    global _paper_monitor_thread
    if _paper_monitor_thread is None or not _paper_monitor_thread.is_alive():
        _paper_monitor_stop.clear()
        _paper_monitor_thread = threading.Thread(
            target=_paper_monitor_loop, name="paper-trade-monitor", daemon=True
        )
        _paper_monitor_thread.start()


@app.on_event("shutdown")
def stop_paper_trade_monitor():
    _paper_monitor_stop.set()


def fetch_json(url, headers=None, timeout=15):
    request_headers = {"User-Agent": "SmartMoneyAI/2.0"}
    if headers:
        request_headers.update(headers)
    req = urllib.request.Request(url, headers=request_headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "ignore")
        raise RuntimeError("Provider HTTP " + str(exc.code) + ": " + body[:180])
    except Exception as exc:
        raise RuntimeError("Provider connection error: " + str(exc)[:160])


def get_binance_spot_symbols():
    """Return all currently trading Binance Spot USDT pairs, with major pairs first."""
    now = time.time()
    with BINANCE_SYMBOLS_LOCK:
        cached = BINANCE_SYMBOLS_CACHE.get("symbols") or []
        if cached and now - BINANCE_SYMBOLS_CACHE.get("at", 0) < 3600:
            return list(cached)
        try:
            data = fetch_json(
                "https://data-api.binance.vision/api/v3/exchangeInfo?permissions=SPOT",
                timeout=15
            )
            eligible = set()
            for item in data.get("symbols", []):
                if item.get("status") != "TRADING" or item.get("quoteAsset") != "USDT":
                    continue
                if item.get("isSpotTradingAllowed") is False:
                    continue
                symbol = item.get("symbol")
                if symbol:
                    eligible.add(symbol)
            if not eligible:
                raise RuntimeError("Binance returned no active USDT spot pairs")
            preferred = [symbol for symbol in CRYPTO_DEFAULT if symbol in eligible]
            symbols = preferred + sorted(eligible.difference(preferred))
            BINANCE_SYMBOLS_CACHE.update({"at": now, "symbols": symbols})
            return list(symbols)
        except Exception:
            # Keep the app usable during a temporary Binance metadata outage.
            BINANCE_SYMBOLS_CACHE.update({
                "at": now - 3540,
                "symbols": list(CRYPTO_DEFAULT)
            })
            return list(CRYPTO_DEFAULT)



def aggregate_candles(candles, timeframe):
    """Aggregate lower-timeframe Yahoo candles into 4h or weekly bars."""
    buckets = {}
    for candle in candles:
        stamp = datetime.fromtimestamp(candle["time"] / 1000, tz=timezone.utc)
        if timeframe == "4h":
            bucket_time = int(stamp.timestamp() // 14400 * 14400)
        elif timeframe == "1w":
            monday = (stamp - __import__("datetime").timedelta(days=stamp.weekday())).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            bucket_time = int(monday.timestamp())
        else:
            bucket_time = int(stamp.timestamp())
        if bucket_time not in buckets:
            buckets[bucket_time] = {
                "time": bucket_time * 1000, "open": candle["open"],
                "high": candle["high"], "low": candle["low"],
                "close": candle["close"], "volume": candle.get("volume", 0) or 0
            }
        else:
            bar = buckets[bucket_time]
            bar["high"] = max(bar["high"], candle["high"])
            bar["low"] = min(bar["low"], candle["low"])
            bar["close"] = candle["close"]
            bar["volume"] += candle.get("volume", 0) or 0
    return [buckets[key] for key in sorted(buckets)]


def get_yahoo_metals_candles(market, timeframe):
    """No-key fallback: try spot symbols first, then exchange-traded futures."""
    spot_tickers = {"gold": ["XAUUSD=X"], "silver": ["XAGUSD=X"]}
    futures_tickers = {"gold": ["GC=F"], "silver": ["SI=F"]}
    tickers = spot_tickers.get(market)
    if not tickers:
        raise RuntimeError("Unsupported metal market")
    # Never silently substitute futures for spot. A futures proxy is opt-in
    # because it can materially diverge from XAG/USD/XAU/USD.
    if ALLOW_METAL_FUTURES_PROXY:
        tickers = tickers + futures_tickers[market]

    settings = {
        "5m": ("5m", "5d", False),
        "15m": ("15m", "1mo", False),
        "1h": ("60m", "3mo", False),
        "4h": ("60m", "6mo", True),
        "1d": ("1d", "2y", False),
        "1w": ("1d", "5y", True),
    }
    interval, period, aggregate = settings[timeframe]
    ticker_errors = []
    for ticker in tickers:
        try:
            url = (
                "https://query1.finance.yahoo.com/v8/finance/chart/"
                + urllib.parse.quote(ticker, safe="=")
                + "?" + urllib.parse.urlencode({
                    "range": period, "interval": interval, "events": "history"
                })
            )
            data = fetch_json(url, headers={
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (compatible; SmartMoneyAI/2.2)"
            }, timeout=20)
            chart = data.get("chart", {})
            if chart.get("error"):
                raise RuntimeError(str(chart["error"]))
            result = (chart.get("result") or [None])[0]
            if not result:
                raise RuntimeError("Yahoo Finance returned no chart data")
            timestamps = result.get("timestamp") or []
            quote = (result.get("indicators", {}).get("quote") or [{}])[0]
            candles = []
            for i, stamp in enumerate(timestamps):
                try:
                    op, hi, lo, cl = (
                        quote.get("open", [])[i], quote.get("high", [])[i],
                        quote.get("low", [])[i], quote.get("close", [])[i]
                    )
                    if None in (op, hi, lo, cl):
                        continue
                    vol = (quote.get("volume") or [None] * len(timestamps))[i]
                    candles.append({
                        "time": int(stamp) * 1000,
                        "open": float(op), "high": float(hi), "low": float(lo),
                        "close": float(cl), "volume": float(vol or 0)
                    })
                except (IndexError, TypeError, ValueError):
                    continue
            if aggregate:
                candles = aggregate_candles(candles, timeframe)
            if len(candles) < 60:
                raise RuntimeError(
                    "Yahoo Finance supplied only " + str(len(candles)) +
                    " usable candles for " + timeframe
                )
            for candle in candles:
                if ticker in ("GC=F", "SI=F"):
                    # Futures are a fallback proxy; their price can differ from spot.
                    candle["source"] = "Yahoo Finance futures proxy"
                else:
                    candle["source"] = "Yahoo Finance spot"
                candle["source_symbol"] = ticker
            return candles
        except Exception as exc:
            ticker_errors.append(ticker + ": " + str(exc)[:150])

    raise RuntimeError("Yahoo Finance symbols failed: " + " | ".join(ticker_errors))



def get_siftingio_silver_candles(timeframe):
    """Fetch aggregated XAGUSD commodity OHLCV bars from SiftingIO."""
    if not SIFTINGIO_API_KEY:
        raise RuntimeError("SIFTINGIO_API_KEY در تنظیمات Render ثبت نشده است")
    intervals = {"5m": "5m", "15m": "15m", "1h": "1h", "4h": "1h", "1d": "1d", "1w": "1w"}
    interval = intervals[timeframe]
    # Request a window that fits the provider's 2,000-row cap.
    # For 4h, fetch the latest 2,000 hourly bars (about 500 completed 4h bars).
    # Asking for 8,000 hours with limit=2,000 and order=asc returned only the
    # oldest page, which made the newest visible candle months out of date.
    bar_minutes = {"5m": 5, "15m": 15, "1h": 60, "4h": 60, "1d": 1440, "1w": 10080}[timeframe]
    count = 2000
    start_epoch = int(time.time()) - (bar_minutes * 60 * count)
    params = urllib.parse.urlencode({
        "start": datetime.fromtimestamp(start_epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "end": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "interval": interval, "limit": 2000, "order": "asc"
    })
    url = "https://api.sifting.io/v1/hist/commodities/XAGUSD/bars?" + params
    req = urllib.request.Request(url, headers={
        "User-Agent": "SmartMoneyAI/2.3",
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
        "X-API-Key": SIFTINGIO_API_KEY
    })
    try:
        with urllib.request.urlopen(req, timeout=25) as response:
            raw = response.read()
            if response.headers.get("Content-Encoding", "").lower() == "gzip":
                raw = gzip.decompress(raw)
            data = json.loads(raw.decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", "ignore")
        raise RuntimeError("SiftingIO HTTP " + str(exc.code) + ": " + body[:180])
    rows = data.get("data") or []
    candles = [{
        "time": int(row["t"]), "open": float(row["o"]), "high": float(row["h"]),
        "low": float(row["l"]), "close": float(row["c"]), "volume": float(row.get("v") or 0),
        "source": "SiftingIO aggregated commodity reference",
        "source_symbol": "XAGUSD"
    } for row in rows if all(row.get(k) is not None for k in ("t", "o", "h", "l", "c"))]
    if timeframe == "4h":
        candles = aggregate_candles(candles, "4h")
    # Keep the full provider response for historical structure analysis; chart display has its own limit.
    if len(candles) < 60:
        raise RuntimeError("SiftingIO returned only " + str(len(candles)) + " usable candles for " + timeframe)
    return candles


def get_twelve_data_metals_candles(symbol, timeframe):
    """Fetch spot precious-metal candles from Twelve Data as the primary metals source."""
    if not TWELVE_DATA_API_KEY:
        raise RuntimeError("TWELVE_DATA_API_KEY در تنظیمات Render ثبت نشده است")
    provider_symbol = TWELVE_DATA_METAL_SYMBOLS.get(symbol)
    if not provider_symbol:
        raise RuntimeError("Unsupported Twelve Data metal symbol")
    tf = TIMEFRAMES[timeframe]
    # Metals were previously hard-limited to 250 candles, making every gold
    # chart look like it had almost no history. Request a larger but bounded
    # window; Twelve Data may still return fewer bars according to the API plan.
    metal_history_limit = max(250, min(int(os.getenv("METAL_HISTORICAL_CANDLE_LIMIT", "5000")), 5000))
    params = urllib.parse.urlencode({
        "symbol": provider_symbol, "interval": tf["twelve"], "outputsize": metal_history_limit,
        "apikey": TWELVE_DATA_API_KEY, "format": "JSON", "timezone": "UTC"
    })
    data = fetch_json("https://api.twelvedata.com/time_series?" + params, timeout=20)
    if "values" not in data:
        message = data.get("message") or data.get("status") or "No time-series values"
        raise RuntimeError("Twelve Data " + provider_symbol + ": " + str(message)[:180])
    candles = []
    for row in reversed(data["values"]):
        stamp = row.get("datetime", "")
        parsed = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
            try:
                parsed = datetime.strptime(stamp, fmt).replace(tzinfo=timezone.utc)
                break
            except ValueError:
                pass
        if parsed is None:
            continue
        candles.append({
            "time": int(parsed.timestamp() * 1000),
            "open": float(row["open"]), "high": float(row["high"]),
            "low": float(row["low"]), "close": float(row["close"]),
            "volume": float(row.get("volume") or 0),
            "source": "Twelve Data Commodity Aggregate",
            "source_symbol": provider_symbol
        })
    if len(candles) < 50:
        raise RuntimeError("Twelve Data returned insufficient candles for " + provider_symbol)
    return candles


def get_yahoo_metals_quote(market):
    """No-key fallback: spot first, then a clearly labelled COMEX futures proxy."""
    spot_tickers = {"gold": "XAUUSD=X", "silver": "XAGUSD=X"}
    futures_tickers = {"gold": "GC=F", "silver": "SI=F"}
    if market not in spot_tickers:
        raise RuntimeError("Unsupported Yahoo Finance metal")

    tickers = [spot_tickers[market]]
    # A COMEX continuous future is not a spot quote. Only use it when explicitly enabled.
    if ALLOW_METAL_FUTURES_PROXY:
        tickers.append(futures_tickers[market])

    errors = []
    for ticker in tickers:
        try:
            url = (
                "https://query1.finance.yahoo.com/v8/finance/chart/"
                + urllib.parse.quote(ticker, safe="=")
                + "?" + urllib.parse.urlencode({"range": "1d", "interval": "1m"})
            )
            data = fetch_json(url, headers={
                "Accept": "application/json",
                "User-Agent": "Mozilla/5.0 (compatible; SmartMoneyAI/2.2)"
            }, timeout=15)
            chart = data.get("chart", {})
            if chart.get("error"):
                raise RuntimeError(str(chart["error"]))
            result = (chart.get("result") or [None])[0]
            if not result:
                raise RuntimeError("Yahoo Finance returned no quote data for " + ticker)
            meta = result.get("meta", {})
            price = meta.get("regularMarketPrice")
            stamp = meta.get("regularMarketTime")
            if price is None:
                quote = (result.get("indicators", {}).get("quote") or [{}])[0]
                closes = [value for value in (quote.get("close") or []) if value is not None]
                if closes:
                    price = closes[-1]
                    timestamps = result.get("timestamp") or []
                    stamp = timestamps[-1] if timestamps else stamp
            if price is None:
                raise RuntimeError("Yahoo Finance returned no usable price for " + ticker)

            is_proxy = ticker in futures_tickers.values()
            stamp = int(stamp or time.time())
            return {
                "available": True, "price": float(price),
                "source": "Yahoo Finance COMEX futures quote" if is_proxy else "Yahoo Finance spot quote",
                "source_symbol": ticker,
                "source_timestamp": datetime.fromtimestamp(stamp, tz=timezone.utc).isoformat(),
                "age_seconds": max(0, int(time.time() - stamp)),
                "is_proxy": is_proxy,
                "note": (
                    "هشدار: SI=F قرارداد آتی پیوسته COMEX و قیمت آن ممکن است با اسپات XAG/USD و قرارداد Binance تفاوت داشته باشد؛ داده Yahoo نیز با تأخیر است."
                    if is_proxy else
                    "قیمت مرجع اسپات از Yahoo Finance؛ ممکن است با تأخیر باشد و با فیدهای دیگر تفاوت داشته باشد."
                )
            }
        except Exception as exc:
            errors.append(ticker + ": " + str(exc)[:150])

    raise RuntimeError("Yahoo Finance quote symbols failed: " + " | ".join(errors))

def get_live_quote(market, symbol):
    """Fetch a separate live/last quote; candle analysis continues to use closed bars."""
    cache_key = market + ":" + symbol
    now = time.time()
    with QUOTE_CACHE_LOCK:
        cached = QUOTE_CACHE.get(cache_key)
        cache_ttl = 30 if market in METALS else 1
        if cached and now - cached["at"] < cache_ttl:
            cached_data = dict(cached["data"])
            source_timestamp = cached_data.get("source_timestamp")
            if source_timestamp:
                try:
                    source_epoch = datetime.fromisoformat(source_timestamp).timestamp()
                    cached_data["age_seconds"] = max(0, int(now - source_epoch))
                except (TypeError, ValueError):
                    pass
            return cached_data

    errors = []
    result = None
    if market == "crypto":
        try:
            params = urllib.parse.urlencode({"symbol": symbol})
            data = fetch_json("https://data-api.binance.vision/api/v3/ticker/price?" + params, timeout=8)
            price = float(data["price"])
            # This is the time our server observed the latest last-traded price.
            stamp_ms = int(now * 1000)
            result = {
                "available": True, "price": price, "source": "Binance Spot last-price (polling)",
                "source_symbol": symbol, "source_timestamp": datetime.fromtimestamp(stamp_ms / 1000, tz=timezone.utc).isoformat(),
                "age_seconds": max(0, int(now - stamp_ms / 1000)), "is_proxy": False,
                "note": "قیمت آخرین معامله اسپات Binance؛ با نماد یا صرافی دیگر TradingView ممکن است تفاوت داشته باشد."
            }
        except Exception as exc:
            errors.append("Binance ticker: " + str(exc)[:140])

    elif market in METALS:
        # SiftingIO is the primary silver reference quote; gold remains on Twelve Data.
        if market == "silver" and SIFTINGIO_API_KEY:
            try:
                data = fetch_json(
                    "https://api.sifting.io/v1/last/trade/commodities/XAGUSD",
                    headers={"X-API-Key": SIFTINGIO_API_KEY}, timeout=12
                )
                price = float(data["p"])
                stamp_ms = int(data.get("t") or now * 1000)
                result = {
                    "available": True, "price": price,
                    "source": "SiftingIO aggregated commodity reference",
                    "source_symbol": "XAGUSD",
                    "source_timestamp": datetime.fromtimestamp(stamp_ms / 1000, tz=timezone.utc).isoformat(),
                    "age_seconds": max(0, int(now - stamp_ms / 1000)),
                    "is_proxy": False,
                    "note": "قیمت مرجع تجمیعی نقره از SiftingIO؛ ممکن است با فید CAPITALCOM در TradingView تفاوت داشته باشد."
                }
            except Exception as exc:
                errors.append("SiftingIO trade: " + str(exc)[:140])
        # Twelve Data remains the primary quote source for gold and fallback for silver.
        if result is None and TWELVE_DATA_API_KEY:
            try:
                provider_symbol = TWELVE_DATA_METAL_SYMBOLS[symbol]
                params = urllib.parse.urlencode({
                    "symbol": provider_symbol, "apikey": TWELVE_DATA_API_KEY,
                    "format": "JSON", "timezone": "UTC"
                })
                data = fetch_json("https://api.twelvedata.com/quote?" + params, timeout=15)
                if "close" not in data:
                    raise RuntimeError(data.get("message") or "Twelve Data quote has no close price")
                price = float(data["close"])
                stamp = int(data.get("last_quote_at") or data.get("timestamp") or 0)
                result = {
                    "available": True, "price": price,
                    "source": "Twelve Data Commodity Aggregate",
                    "source_symbol": provider_symbol,
                    "source_timestamp": datetime.fromtimestamp(stamp, tz=timezone.utc).isoformat() if stamp else None,
                    "age_seconds": max(0, int(now - stamp)) if stamp else None,
                    "is_proxy": False,
                    "is_market_open": data.get("is_market_open"),
                    "note": "قیمت اسپات " + provider_symbol + " از Twelve Data؛ ممکن است با فید CAPITALCOM در TradingView اختلاف جزئی داشته باشد."
                }
            except Exception as twelve_exc:
                errors.append("Twelve Data quote: " + str(twelve_exc)[:140])

        if result is None:
            try:
                result = get_yahoo_metals_quote(market)
            except Exception as yahoo_exc:
                errors.append("Yahoo Finance spot quote: " + str(yahoo_exc)[:140])


    if result is None:
        result = {
            "available": False, "price": None, "source": None,
            "age_seconds": None, "errors": errors,
            "note": "قیمت زنده دریافت نشد؛ قیمت کندل بسته‌شده را به‌عنوان قیمت زنده فرض نکن."
        }

    with QUOTE_CACHE_LOCK:
        QUOTE_CACHE[cache_key] = {"at": now, "data": result}
    return result


def _fetch_candles_uncached(market, symbol, timeframe):
    if timeframe not in TIMEFRAMES:
        raise HTTPException(400, "تایم‌فریم نامعتبر است")
    tf = TIMEFRAMES[timeframe]

    if market == "crypto":
        if symbol not in get_binance_spot_symbols():
            raise HTTPException(400, "نماد باید یک جفت فعال USDT در Binance Spot باشد")
        # Binance limits each request to 1000 bars. Page backwards from the
        # newest bar so the analysis/backtest receives a longer contiguous history.
        # 10k bars per timeframe give the engine deeper context for historical swings.
        target = max(500, min(int(os.getenv("HISTORICAL_CANDLE_LIMIT", "10000")), 10000))
        rows, end_time = [], None
        try:
            while len(rows) < target:
                query = {"symbol": symbol, "interval": tf["binance"],
                         "limit": min(1000, target - len(rows))}
                if end_time is not None:
                    query["endTime"] = end_time
                batch = fetch_json("https://data-api.binance.vision/api/v3/klines?" + urllib.parse.urlencode(query))
                if not batch:
                    break
                rows = batch + rows
                oldest = int(batch[0][0])
                if len(batch) < query["limit"] or oldest <= 0:
                    break
                end_time = oldest - 1
            # Remove any overlap and preserve chronological order.
            unique = {int(row[0]): row for row in rows}
            rows = [unique[key] for key in sorted(unique)][-target:]
        except Exception as exc:
            raise HTTPException(502, "خطا از منبع کندل Binance Spot: " + str(exc))
        return [{
            "time": int(row[0]), "open": float(row[1]), "high": float(row[2]),
            "low": float(row[3]), "close": float(row[4]), "volume": float(row[5]),
            "source": "Binance Spot", "source_symbol": symbol
        } for row in rows]

    if market in METALS:
        if symbol != METALS[market]:
            raise HTTPException(400, "نماد فلز نامعتبر است")

        # Validate each provider before accepting its history. A provider can
        # return HTTP 200 with months-old candles; that must trigger the next
        # provider rather than reaching the chart-level stale-data rejection.
        freshness_limits = {
            "gold": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
            "silver": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
        }
        max_age = freshness_limits[market][timeframe]
        provider_errors = []

        def accept_fresh_provider(candles, provider_name):
            closed = completed_candles(candles, timeframe)
            if not closed:
                raise RuntimeError(provider_name + ": no completed candles")
            latest_ms = int(closed[-1].get("time") or 0)
            age = max(0, int(time.time() - latest_ms / 1000))
            if age > max_age:
                latest = datetime.fromtimestamp(latest_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                raise RuntimeError(provider_name + ": stale last closed candle " + latest + " (" + str(age // 3600) + "h old)")
            return candles

        if market == "silver" and SIFTINGIO_API_KEY:
            try:
                return accept_fresh_provider(get_siftingio_silver_candles(timeframe), "SiftingIO")
            except Exception as exc:
                provider_errors.append(str(exc)[:180])
        elif market == "silver":
            provider_errors.append("SiftingIO_API_KEY تنظیم نشده است")

        try:
            return accept_fresh_provider(get_twelve_data_metals_candles(symbol, timeframe), "Twelve Data")
        except Exception as exc:
            provider_errors.append(str(exc)[:180])

        try:
            return accept_fresh_provider(get_yahoo_metals_candles(market, timeframe), "Yahoo Finance")
        except Exception as exc:
            provider_errors.append(str(exc)[:180])

        raise HTTPException(
            502,
            "هیچ منبعی کندل تازه و معتبر برای " + market + " / " + timeframe +
            " نداد؛ تحلیل متوقف شد. جزئیات منابع: " + " | ".join(provider_errors)
        )

    raise HTTPException(400, "فقط کریپتو، طلا و نقره پشتیبانی می‌شوند")


# Shared short-lived candle cache: the main analysis and six-timeframe analysis
# often request the selected timeframe at the same moment. Reuse the same
# provider response instead of downloading identical historical candles twice.
CANDLE_CACHE = {}
CANDLE_CACHE_LOCK = threading.Lock()
CANDLE_FETCH_LOCKS = {}


def get_candles(market, symbol, timeframe):
    cache_key = (market, symbol, timeframe)
    ttl = 12 if market == "crypto" else 30
    now = time.time()
    with CANDLE_CACHE_LOCK:
        cached = CANDLE_CACHE.get(cache_key)
        if cached and now - cached["at"] < ttl:
            return [dict(candle) for candle in cached["data"]]
        fetch_lock = CANDLE_FETCH_LOCKS.setdefault(cache_key, threading.Lock())

    # Per-key locking also coalesces simultaneous requests from parallel
    # analysis tasks; unrelated symbols/timeframes can still fetch concurrently.
    with fetch_lock:
        now = time.time()
        with CANDLE_CACHE_LOCK:
            cached = CANDLE_CACHE.get(cache_key)
            if cached and now - cached["at"] < ttl:
                return [dict(candle) for candle in cached["data"]]

        candles = _fetch_candles_uncached(market, symbol, timeframe)
        snapshot = [dict(candle) for candle in candles]
        with CANDLE_CACHE_LOCK:
            CANDLE_CACHE[cache_key] = {"at": time.time(), "data": snapshot}
            # Bound memory for long-running instances without affecting active data.
            if len(CANDLE_CACHE) > 1200:
                oldest = sorted(CANDLE_CACHE, key=lambda key: CANDLE_CACHE[key]["at"])[:300]
                for key in oldest:
                    CANDLE_CACHE.pop(key, None)
                    CANDLE_FETCH_LOCKS.pop(key, None)
        return [dict(candle) for candle in snapshot]


def ema(values, period):
    if len(values) < period:
        return values[-1]
    k = 2 / (period + 1)
    value = sum(values[:period]) / period
    for item in values[period:]:
        value = item * k + value * (1 - k)
    return value


TIMEFRAME_MILLISECONDS = {
    "5m": 5 * 60 * 1000, "15m": 15 * 60 * 1000,
    "1h": 60 * 60 * 1000, "4h": 4 * 60 * 60 * 1000,
    "1d": 24 * 60 * 60 * 1000, "1w": 7 * 24 * 60 * 60 * 1000
}


def completed_candles(candles, timeframe):
    """Exclude the currently forming bar to reduce repainting and look-ahead errors."""
    interval = TIMEFRAME_MILLISECONDS.get(timeframe)
    if interval and len(candles) > 1:
        last_open_ms = int(candles[-1]["time"])
        if int(time.time() * 1000) < last_open_ms + interval:
            return candles[:-1]
    return candles


def analyze(candles, market, symbol, timeframe):
    candles = completed_candles(candles, timeframe)
    if len(candles) < 60:
        raise HTTPException(502, "برای تحلیل معتبرتر حداقل ۶۰ کندل بسته‌شده لازم است")

    advanced = advanced_analysis(candles, timeframe)
    closes = [c["close"] for c in candles]
    last = candles[-1]
    previous = candles[-2]
    e9, e21, e50 = ema(closes, 9), ema(closes, 21), ema(closes, 50)

    # Wilder-smoothed RSI and MACD line/signal histogram from the advanced engine.
    rsi_value = advanced["rsi_wilder_14"]
    macd_data = advanced["macd"]
    macd_bull = macd_data["line"] > 0 and macd_data["histogram"] > 0
    macd_bear = macd_data["line"] < 0 and macd_data["histogram"] < 0
    momentum_up = last["close"] > candles[-4]["close"]
    momentum_down = last["close"] < candles[-4]["close"]

    # ATR is used to filter tiny gaps and size the risk levels.
    trs = []
    for index in range(1, len(candles)):
        current, prior = candles[index], candles[index - 1]
        trs.append(max(
            current["high"] - current["low"],
            abs(current["high"] - prior["close"]),
            abs(current["low"] - prior["close"])
        ))
    atr = advanced["volatility"]["atr"]

    # Confirmed swing points: two candles on each side.
    pivot_highs, pivot_lows = [], []
    for i in range(2, len(candles) - 2):
        high = candles[i]["high"]
        low = candles[i]["low"]
        left_highs = [c["high"] for c in candles[i - 2:i]]
        right_highs = [c["high"] for c in candles[i + 1:i + 3]]
        left_lows = [c["low"] for c in candles[i - 2:i]]
        right_lows = [c["low"] for c in candles[i + 1:i + 3]]
        if high > max(left_highs) and high >= max(right_highs):
            pivot_highs.append({"index": i, "price": high})
        if low < min(left_lows) and low <= min(right_lows):
            pivot_lows.append({"index": i, "price": low})

    recent_window = candles[-30:-1]
    swing_high = pivot_highs[-1]["price"] if pivot_highs else max(c["high"] for c in recent_window)
    swing_low = pivot_lows[-1]["price"] if pivot_lows else min(c["low"] for c in recent_window)

    structure_trend = "unknown"
    if len(pivot_highs) >= 2 and len(pivot_lows) >= 2:
        higher_highs = pivot_highs[-1]["price"] > pivot_highs[-2]["price"]
        higher_lows = pivot_lows[-1]["price"] > pivot_lows[-2]["price"]
        lower_highs = pivot_highs[-1]["price"] < pivot_highs[-2]["price"]
        lower_lows = pivot_lows[-1]["price"] < pivot_lows[-2]["price"]
        if higher_highs and higher_lows:
            structure_trend = "bullish"
        elif lower_highs and lower_lows:
            structure_trend = "bearish"
        elif higher_highs and lower_lows:
            structure_trend = "expanding_range"

    # A close beyond a confirmed swing level is a break; a wick alone is not.
    broke_up = any(c["close"] > swing_high for c in candles[-3:])
    broke_down = any(c["close"] < swing_low for c in candles[-3:])
    choch_up = broke_up and structure_trend == "bearish"
    choch_down = broke_down and structure_trend == "bullish"
    bos_up = broke_up and not choch_up
    bos_down = broke_down and not choch_down

    # Search recent candles for liquidity sweeps against already-confirmed pivots.
    sweep_high_event = None
    sweep_low_event = None
    for i in range(max(2, len(candles) - 10), len(candles)):
        candle = candles[i]
        eligible_highs = [p for p in pivot_highs if p["index"] <= i - 2]
        eligible_lows = [p for p in pivot_lows if p["index"] <= i - 2]
        if eligible_highs:
            level = eligible_highs[-1]["price"]
            if candle["high"] > level and candle["close"] < level:
                sweep_high_event = {"level": level, "time": candle["time"]}
        if eligible_lows:
            level = eligible_lows[-1]["price"]
            if candle["low"] < level and candle["close"] > level:
                sweep_low_event = {"level": level, "time": candle["time"]}
    sweep_high = sweep_high_event is not None
    sweep_low = sweep_low_event is not None

    # Keep the latest unfilled, meaningful three-candle FVG.
    bullish_fvg_zone = None
    bearish_fvg_zone = None
    min_gap = max(atr * 0.05, abs(last["close"]) * 0.00005)
    for i in range(max(2, len(candles) - 30), len(candles)):
        older = candles[i - 2]
        current = candles[i]
        if current["low"] - older["high"] >= min_gap:
            zone_low, zone_high = older["high"], current["low"]
            filled = any(candles[j]["low"] <= zone_low for j in range(i + 1, len(candles)))
            if not filled:
                bullish_fvg_zone = {"low": zone_low, "high": zone_high, "time": current["time"], "formation_index": i}
        if older["low"] - current["high"] >= min_gap:
            zone_low, zone_high = current["high"], older["low"]
            filled = any(candles[j]["high"] >= zone_high for j in range(i + 1, len(candles)))
            if not filled:
                bearish_fvg_zone = {"low": zone_low, "high": zone_high, "time": current["time"], "formation_index": i}

    bullish_fvg = bullish_fvg_zone is not None
    bearish_fvg = bearish_fvg_zone is not None
    avg_volume = sum(c["volume"] for c in candles[-21:-1]) / 20
    volume_confirm = last["volume"] > avg_volume if avg_volume > 0 else False

    # Confluence scores include momentum as well as market structure.
    bull = 0
    bear = 0
    bull += 10 if e9 > e21 else 0
    bear += 10 if e9 < e21 else 0
    bull += 8 if e21 > e50 else 0
    bear += 8 if e21 < e50 else 0
    bull += 6 if last["close"] > e21 else 0
    bear += 6 if last["close"] < e21 else 0
    bull += 8 if structure_trend == "bullish" else 0
    bear += 8 if structure_trend == "bearish" else 0
    bull += 18 if bos_up else 0
    bear += 18 if bos_down else 0
    bull += 12 if choch_up else 0
    bear += 12 if choch_down else 0
    bull += 14 if sweep_low else 0
    bear += 14 if sweep_high else 0
    bull += 6 if bullish_fvg else 0
    bear += 6 if bearish_fvg else 0
    bull += 8 if rsi_value >= 52 else 0
    bear += 8 if rsi_value <= 48 else 0
    bull += 6 if macd_bull else 0
    bear += 6 if macd_bear else 0
    bull += 4 if momentum_up else 0
    bear += 4 if momentum_down else 0
    adx_data = advanced["adx"]
    bull += 4 if adx_data["value"] >= 20 and adx_data["plus_di"] > adx_data["minus_di"] else 0
    bear += 4 if adx_data["value"] >= 20 and adx_data["minus_di"] > adx_data["plus_di"] else 0
    bull += 4 if volume_confirm and last["close"] >= previous["close"] else 0
    bear += 4 if volume_confirm and last["close"] <= previous["close"] else 0
    bull = min(100, bull)
    bear = min(100, bear)

    # If a formal structure event is absent, require at least three momentum/trend checks.
    bull_structure_ok = bos_up or choch_up or sweep_low or bullish_fvg
    bear_structure_ok = bos_down or choch_down or sweep_high or bearish_fvg
    bull_momentum_checks = sum((
        e9 > e21, e21 > e50, last["close"] > e21,
        rsi_value >= 52, macd_bull, momentum_up
    ))
    bear_momentum_checks = sum((
        e9 < e21, e21 < e50, last["close"] < e21,
        rsi_value <= 48, macd_bear, momentum_down
    ))
    bull_confirmed = bull_structure_ok or bull_momentum_checks >= 3
    bear_confirmed = bear_structure_ok or bear_momentum_checks >= 3

    direction = "BUY" if bull >= 42 and bull - bear >= 8 and bull_confirmed else (
        "SELL" if bear >= 42 and bear - bull >= 8 and bear_confirmed else "WAIT"
    )
    strategy_direction = direction
    strategy_checks = []
    if direction == "BUY":
        strategy_checks = [
            ("هم‌جهتی EMAها", e9 > e21 and e21 > e50),
            ("ساختار صعودی", structure_trend == "bullish" or bos_up or choch_up),
            ("نقدینگی یا FVG صعودی", sweep_low or bullish_fvg),
            ("مومنتوم RSI", 50 <= rsi_value <= 72),
            ("تأیید MACD", macd_bull),
            ("حجم بالاتر از میانگین", volume_confirm)
        ]
    elif direction == "SELL":
        strategy_checks = [
            ("هم‌جهتی EMAها", e9 < e21 and e21 < e50),
            ("ساختار نزولی", structure_trend == "bearish" or bos_down or choch_down),
            ("نقدینگی یا FVG نزولی", sweep_high or bearish_fvg),
            ("مومنتوم RSI", 28 <= rsi_value <= 50),
            ("تأیید MACD", macd_bear),
            ("حجم بالاتر از میانگین", volume_confirm)
        ]
    strategy_score = sum(1 for _, passed in strategy_checks if passed)
    strategy_structure_ok = bool(strategy_checks and strategy_checks[1][1])
    strategy_minimum = 3 if strategy_structure_ok else 4
    strategy_gate_passed = direction == "WAIT" or strategy_score >= strategy_minimum
    strategy_plan = {
        "name": "روند + پولبک ساختاری (SMC)" if advanced["adx"]["regime"] == "trending" else "شکست/بازگشت ساختاری با تأیید مومنتوم",
        "candidate_direction": strategy_direction,
        "score": strategy_score,
        "required_score": strategy_minimum,
        "checks": [{"name": name, "passed": passed} for name, passed in strategy_checks],
        "passed": strategy_gate_passed,
        "decision": "اجازه بررسی ورود" if strategy_gate_passed and direction != "WAIT" else ("عدم ورود؛ تأییدهای کافی جمع نشده" if direction != "WAIT" else "فعلاً بدون ستاپ")
    }
    if direction != "WAIT" and not strategy_gate_passed:
        direction = "WAIT"
    bias = "صعودی" if bull - bear >= 6 else "نزولی" if bear - bull >= 6 else "خنثی"
    setup_score = min(100, max(bull, bear))
    price = last["close"]

    risk_flags = []
    risk_blocked = False
    atr_percent = advanced["volatility"]["atr_percent"]
    max_atr_percent = {"5m": 2.5, "15m": 3.5, "1h": 5.5, "4h": 8.5, "1d": 18.0, "1w": 30.0}.get(timeframe, 10.0)
    structural_event = bos_up or bos_down or choch_up or choch_down or sweep_high or sweep_low
    if atr_percent > max_atr_percent:
        risk_flags.append("BLOCK: نوسان غیرعادی نسبت به تایم‌فریم؛ ورود جدید متوقف شد")
        risk_blocked = True
    if adx_data["value"] < 12 and not structural_event:
        risk_flags.append("BLOCK: قدرت روند بسیار ضعیف و شکست ساختاری معتبر وجود ندارد")
        risk_blocked = True
    if not advanced["data_quality"]["volume_available"]:
        risk_flags.append("حجم قابل اتکا از منبع فعلی موجود نیست؛ تأیید حجم غیرفعال است")
    if direction == "BUY" and advanced["premium_discount"]["zone"] == "premium":
        risk_flags.append("خرید در نیمه Premium دامنه؛ خطر تعقیب قیمت")
    if direction == "SELL" and advanced["premium_discount"]["zone"] == "discount":
        risk_flags.append("فروش در نیمه Discount دامنه؛ خطر تعقیب قیمت")
    if risk_blocked:
        direction = "WAIT"

    if direction == "BUY":
        structural_gap = price - swing_low
        buffer = max(atr * 0.20, price * 0.0005)
        stop = swing_low - buffer if 0 < structural_gap <= 3 * atr else price - 1.5 * atr
        risk = max(price - stop, atr * 0.5)
        targets = [price + risk * r for r in (1.5, 2.5, 3.5)]
    elif direction == "SELL":
        structural_gap = swing_high - price
        buffer = max(atr * 0.20, price * 0.0005)
        stop = swing_high + buffer if 0 < structural_gap <= 3 * atr else price + 1.5 * atr
        risk = max(stop - price, atr * 0.5)
        targets = [price - risk * r for r in (1.5, 2.5, 3.5)]
    else:
        stop, targets, risk = None, [None, None, None], None

    if direction in ("BUY", "SELL") and price > 0 and risk is not None and risk / price > 0.06:
        risk_flags.append("BLOCK: فاصله حدضرر بیش از ۶٪ قیمت است؛ نسبت ریسک به سرمایه نامناسب است")
        risk_blocked = True
        direction = "WAIT"
        stop, targets, risk = None, [None, None, None], None

    if choch_up:
        choch = "صعودی"
    elif choch_down:
        choch = "نزولی"
    else:
        choch = "تأیید نشده"

    order_block = None
    search_start = max(0, len(candles) - 24)
    if bos_up or choch_up:
        for idx in range(len(candles) - 2, search_start - 1, -1):
            candidate = candles[idx]
            if candidate["close"] >= candidate["open"]:
                continue
            impulse_index = None
            for j in range(idx + 1, min(len(candles), idx + 6)):
                impulse = candles[j]
                body_size = abs(impulse["close"] - impulse["open"])
                if impulse["close"] > impulse["open"] and impulse["close"] > candidate["high"] and body_size >= 0.8 * atr:
                    impulse_index = j
                    break
            if impulse_index is not None:
                mitigated = any(
                    candles[j]["low"] <= candidate["high"] and candles[j]["high"] >= candidate["low"]
                    for j in range(impulse_index + 1, len(candles))
                )
                order_block = {
                    "type": "تقریبی صعودی", "low": candidate["low"], "high": candidate["high"],
                    "origin_time": candidate["time"], "displacement_time": candles[impulse_index]["time"],
                    "mitigated": mitigated, "validation": "opposite candle + bullish displacement close above zone"
                }
                break
    elif bos_down or choch_down:
        for idx in range(len(candles) - 2, search_start - 1, -1):
            candidate = candles[idx]
            if candidate["close"] <= candidate["open"]:
                continue
            impulse_index = None
            for j in range(idx + 1, min(len(candles), idx + 6)):
                impulse = candles[j]
                body_size = abs(impulse["close"] - impulse["open"])
                if impulse["close"] < impulse["open"] and impulse["close"] < candidate["low"] and body_size >= 0.8 * atr:
                    impulse_index = j
                    break
            if impulse_index is not None:
                mitigated = any(
                    candles[j]["high"] >= candidate["low"] and candles[j]["low"] <= candidate["high"]
                    for j in range(impulse_index + 1, len(candles))
                )
                order_block = {
                    "type": "تقریبی نزولی", "low": candidate["low"], "high": candidate["high"],
                    "origin_time": candidate["time"], "displacement_time": candles[impulse_index]["time"],
                    "mitigated": mitigated, "validation": "opposite candle + bearish displacement close below zone"
                }
                break

    order_block_adjustment = 0
    if order_block and atr > 0:
        zone_low = float(order_block["low"])
        zone_high = float(order_block["high"])
        distance = max(0.0, zone_low - price, price - zone_high)
        distance_atr = distance / atr
        order_block["distance_atr"] = round(distance_atr, 3)
        order_block["relevant"] = bool(not order_block.get("mitigated") and distance_atr <= 2.0)
        if order_block["relevant"] and direction == "BUY" and "صعودی" in order_block.get("type", ""):
            bull = min(100, bull + 2)
            order_block_adjustment = 2
        elif order_block["relevant"] and direction == "SELL" and "نزولی" in order_block.get("type", ""):
            bear = min(100, bear + 2)
            order_block_adjustment = 2
        setup_score = min(100, max(bull, bear))
        bias = "صعودی" if bull - bear >= 6 else "نزولی" if bear - bull >= 6 else "خنثی"
        order_block["score_adjustment"] = order_block_adjustment

    notes = [
        "EMA 9/21: " + ("صعودی" if e9 > e21 else "نزولی"),
        "EMA 21/50: " + ("صعودی" if e21 > e50 else "نزولی"),
        "RSI(14): " + str(round(rsi_value, 1)),
        "MACD مومنتوم: " + ("صعودی" if macd_bull else "نزولی" if macd_bear else "ضعیف/متناقض"),
        "ساختار سوئینگ: " + {
            "bullish": "سقف و کف بالاتر (صعودی)",
            "bearish": "سقف و کف پایین‌تر (نزولی)",
            "expanding_range": "دامنه در حال گسترش/متناقض",
            "unknown": "ساختار سوئینگ روشن نیست"
        }[structure_trend],
        "شکست ساختار: " + ("BOS صعودی" if bos_up else "BOS نزولی" if bos_down else "شکست تأییدشده‌ای دیده نشد"),
        "تغییر کاراکتر (CHOCH): " + choch,
        "لیکوییدیتی: " + ("سوییپ نقدینگی زیر کف در ۱۰ کندل اخیر" if sweep_low else "سوییپ نقدینگی بالای سقف در ۱۰ کندل اخیر" if sweep_high else "سوییپ تأییدشده‌ای در ۱۰ کندل اخیر پیدا نشد"),
        "FVG: " + ("ناحیه صعودی باز در کندل‌های اخیر" if bullish_fvg else "ناحیه نزولی باز در کندل‌های اخیر" if bearish_fvg else "FVG باز و معناداری پیدا نشد"),
        "Order Block: " + ("ناحیه فعال و نزدیک قیمت؛ تأیید کم‌وزن +۲ امتیاز" if order_block_adjustment else "ناحیه معتبرِ نزدیک قیمت برای تأیید سیگنال پیدا نشد"),
        "حجم: " + ("بالاتر از میانگین ۲۰ کندل" if volume_confirm else "تأیید حجمی ندارد"),
        "امتیاز خریدار/فروشنده: " + str(bull) + "/" + str(bear)
    ]

    wait_reasons = []
    if direction == "WAIT":
        wait_reasons.extend(risk_flags)
        if max(bull, bear) < 42:
            wait_reasons.append("امتیاز هم‌جهتی به حداقل ۴۲ نرسیده")
        if abs(bull - bear) < 8:
            wait_reasons.append("اختلاف امتیاز خریدار و فروشنده کمتر از ۸ است")
        if bull - bear >= 10 and not bull_confirmed:
            wait_reasons.append("تأیید کافی برای ورود خرید وجود ندارد")
        if bear - bull >= 10 and not bear_confirmed:
            wait_reasons.append("تأیید کافی برای ورود فروش وجود ندارد")
        notes.append("علت WAIT: " + "؛ ".join(wait_reasons or ["شواهد کافی برای ورود وجود ندارد"]))

    # Conditional breakout scenarios are separate from an active trade signal.
    scenario_window = candles[-21:-1] if len(candles) > 21 else candles[:-1]
    range_high = max(c["high"] for c in scenario_window) if scenario_window else swing_high
    range_low = min(c["low"] for c in scenario_window) if scenario_window else swing_low
    breakout_buffer = max(atr * 0.12, abs(price) * 0.0002)
    bullish_trigger = range_high + breakout_buffer
    bearish_trigger = max(0.0, range_low - breakout_buffer)
    bullish_risk = max(atr * 1.2, breakout_buffer * 3)
    bearish_risk = max(atr * 1.2, breakout_buffer * 3)
    bullish_stop = max(0.0, bullish_trigger - bullish_risk)
    bearish_stop = bearish_trigger + bearish_risk
    bullish_targets = [bullish_trigger + bullish_risk * r for r in (1.5, 2.5, 3.5)]
    bearish_targets = [max(0.0, bearish_trigger - bearish_risk * r) for r in (1.5, 2.5, 3.5)]
    entry_price = price if direction in ("BUY", "SELL") else None
    if price >= range_high - atr * 0.25:
        location_text = "قیمت در نزدیکی سقف محدوده اخیر و مقاومت کوتاه‌مدت قرار دارد."
    elif price <= range_low + atr * 0.25:
        location_text = "قیمت در نزدیکی کف محدوده اخیر و حمایت کوتاه‌مدت قرار دارد."
    else:
        location_text = "قیمت فعلاً داخل محدوده نوسان اخیر قرار دارد و هنوز از سقف/کف آن فاصله دارد."

    if direction == "BUY":
        signal_text = (
            "سیگنال خرید فعال است. قیمت ورود مرجع بر اساس آخرین کندل بسته‌شده محاسبه شده؛ "
            "ورود با قیمت زنده ممکن است متفاوت باشد. حد ضرر و اهداف روی نمودار مشخص شده‌اند."
        )
    elif direction == "SELL":
        signal_text = (
            "سیگنال فروش فعال است. قیمت ورود مرجع بر اساس آخرین کندل بسته‌شده محاسبه شده؛ "
            "ورود با قیمت زنده ممکن است متفاوت باشد. حد ضرر و اهداف روی نمودار مشخص شده‌اند."
        )
    else:
        signal_text = "فعلاً سیگنال ورود معتبر نداریم؛ وضعیت WAIT است و سطوح زیر فقط سناریوهای مشروط هستند."

    if price > bullish_trigger:
        bullish_text = (
            "سناریوی صعودی: آخرین کندل بسته‌شده بالای سطح شکست قرار گرفته است؛ "
            "از تعقیب قیمت خودداری کن و تثبیت/پولبک موفق به محدوده "
            + str(round(bullish_trigger, 8)) + " را برای تأیید بررسی کن."
        )
    else:
        bullish_text = (
            "سناریوی صعودی: فقط با بسته‌شدن کندل " + timeframe +
            " بالای " + str(round(bullish_trigger, 8)) +
            " و ترجیحاً افزایش حجم، شکست تأیید می‌شود؛ سپس حفظ سطح در پولبک می‌تواند ورود را معتبرتر کند."
        )
    if price < bearish_trigger:
        bearish_text = (
            "سناریوی نزولی: آخرین کندل بسته‌شده زیر سطح شکست قرار گرفته است؛ "
            "از تعقیب قیمت خودداری کن و پولبک ناموفق به محدوده "
            + str(round(bearish_trigger, 8)) + " را برای تأیید بررسی کن."
        )
    else:
        bearish_text = (
            "سناریوی نزولی: فقط با بسته‌شدن کندل " + timeframe +
            " زیر " + str(round(bearish_trigger, 8)) +
            " و ترجیحاً افزایش حجم، شکست نزولی تأیید می‌شود؛ سپس ناتوانی قیمت در بازپس‌گیری سطح را بررسی کن."
        )
    risk_text = (
        "فیلتر ریسک ورود را مسدود کرده است؛ تا رفع هشدارها هیچ‌یک از سناریوها مجوز ورود نیست."
        if risk_blocked else
        "شکست صرفاً با سایه کندل تأیید نمی‌شود؛ مبنا بسته‌شدن کندل و سپس بررسی پولبک است."
    )
    scenario_analysis = {
        "location": location_text,
        "signal": signal_text,
        "bullish": bullish_text,
        "bearish": bearish_text,
        "risk": risk_text,
        "timeframe": timeframe
    }
    trade_plan = {
        "entry": entry_price,
        "stop_loss": stop if direction in ("BUY", "SELL") else None,
        "targets": targets if direction in ("BUY", "SELL") else [],
        "risk_reward": [1.5, 2.5, 3.5] if direction in ("BUY", "SELL") else [],
        "entry_basis": "آخرین کندل بسته‌شده؛ قیمت اجرای واقعی ممکن است با قیمت زنده و اسلیپیج متفاوت باشد."
    }
    conditional_scenarios = {
        "bullish": {
            "trigger": bullish_trigger, "entry": bullish_trigger,
            "stop_loss": bullish_stop, "targets": bullish_targets,
            "confirmation": "بسته‌شدن کندل بالای سطح شکست و ترجیحاً پولبک موفق"
        },
        "bearish": {
            "trigger": bearish_trigger, "entry": bearish_trigger,
            "stop_loss": bearish_stop, "targets": bearish_targets,
            "confirmation": "بسته‌شدن کندل زیر سطح شکست و ترجیحاً پولبک ناموفق"
        }
    }

    # Smart Entry: propose a pullback zone from unmitigated OB/FVG or EMA21.
    # A zone touch alone is never enough; confirmation requires a closed candle reaction.
    ema21 = e21
    smart_candidates = {"long": [], "short": []}
    if order_block and not order_block.get("mitigated"):
        ob_low, ob_high = float(order_block["low"]), float(order_block["high"])
        if "صعودی" in order_block.get("type", "") and ob_high <= price:
            smart_candidates["long"].append(("order_block", ob_low, ob_high, candles.index(next(c for c in candles if c["time"] == order_block.get("displacement_time")))))
        elif "نزولی" in order_block.get("type", "") and ob_low >= price:
            smart_candidates["short"].append(("order_block", ob_low, ob_high, candles.index(next(c for c in candles if c["time"] == order_block.get("displacement_time")))))
    if bullish_fvg_zone and bullish_fvg_zone["high"] <= price:
        smart_candidates["long"].append(("fvg", float(bullish_fvg_zone["low"]), float(bullish_fvg_zone["high"]), int(bullish_fvg_zone["formation_index"])))
    if bearish_fvg_zone and bearish_fvg_zone["low"] >= price:
        smart_candidates["short"].append(("fvg", float(bearish_fvg_zone["low"]), float(bearish_fvg_zone["high"]), int(bearish_fvg_zone["formation_index"])))
    ema_band = max(atr * 0.12, abs(price) * 0.0002)
    if ema21 + ema_band <= price:
        smart_candidates["long"].append(("ema21", max(0.0, ema21 - ema_band), ema21 + ema_band, len(candles) - 2))
    if ema21 - ema_band >= price:
        smart_candidates["short"].append(("ema21", max(0.0, ema21 - ema_band), ema21 + ema_band, len(candles) - 2))

    def make_pullback_plan(side):
        candidates = []
        for source, low, high, formation_index in smart_candidates[side]:
            if low <= 0 or high <= low or formation_index >= len(candles) - 1:
                continue
            distance = max(0.0, low - price, price - high)
            directional_zone = (high <= price) if side == "long" else (low >= price)
            if distance <= atr * 3.0 and directional_zone:
                candidates.append((distance, source, low, high, formation_index))
        if not candidates:
            return {
                "available": False, "status": "NO_ZONE",
                "note": "ناحیه پولبک معتبر و نزدیک بر اساس OB/FVG/EMA21 پیدا نشد؛ از ساختن سطح مصنوعی خودداری شد."
            }

        _, source, zone_low, zone_high, formation_index = min(candidates, key=lambda item: item[0])
        midpoint = (zone_low + zone_high) / 2.0
        post_formation = candles[formation_index + 1:]
        retest_candle = post_formation[-1] if post_formation else None
        touched = bool(retest_candle and retest_candle["low"] <= zone_high
                       and retest_candle["high"] >= zone_low)
        retest_time = retest_candle["time"] if touched else None

        # A valid rejection must show directional body strength and close near
        # the candle extreme; a simple green/red candle inside the zone is not enough.
        candle_range = max(1e-12, retest_candle["high"] - retest_candle["low"]) if retest_candle else 1.0
        body_ratio = (abs(retest_candle["close"] - retest_candle["open"]) / candle_range) if retest_candle else 0.0
        close_location = ((retest_candle["close"] - retest_candle["low"]) / candle_range) if retest_candle else 0.5
        prior_close = post_formation[-2]["close"] if len(post_formation) >= 2 else None
        reaction = bool(
            touched and body_ratio >= 0.45 and prior_close is not None and
            ((retest_candle["close"] > retest_candle["open"]
              and retest_candle["close"] >= midpoint
              and retest_candle["close"] > prior_close
              and close_location >= 0.65)
             if side == "long" else
             (retest_candle["close"] < retest_candle["open"]
              and retest_candle["close"] <= midpoint
              and retest_candle["close"] < prior_close
              and close_location <= 0.35))
        )
        confirmed = bool(touched and reaction and not risk_blocked)
        # Before confirmation use the zone midpoint only as a reference. After
        # confirmation use the actual closed rejection candle close as trigger.
        entry = float(retest_candle["close"]) if confirmed else midpoint
        buffer = max(atr * 0.20, abs(entry) * 0.0005)
        structural_stop = swing_low - buffer if side == "long" else swing_high + buffer
        stop_price = structural_stop
        unit_risk = entry - stop_price if side == "long" else stop_price - entry

        # A structural stop must sit beyond the invalidation swing and remain
        # proportionate. If not, reject the setup rather than inventing an ATR stop.
        if unit_risk <= 0 or unit_risk > atr * 3.0:
            return {
                "available": False, "status": "NO_VALID_STRUCTURAL_STOP",
                "source": source, "zone": {"low": round(zone_low, 10), "high": round(zone_high, 10)},
                "note": "حد ضرر ساختاری معتبر و متناسب پشت سوئینگ اخیر پیدا نشد؛ این ستاپ حذف شد."
            }

        # The first target must be a real opposing swing-liquidity level with
        # at least 1.5R room. No fixed-R target is substituted when structure
        # offers insufficient space.
        minimum_target = entry + unit_risk * 1.5 if side == "long" else entry - unit_risk * 1.5
        liquidity_levels = (
            [p["price"] for p in pivot_highs if p["price"] >= minimum_target]
            if side == "long" else
            [p["price"] for p in pivot_lows if p["price"] <= minimum_target]
        )
        if not liquidity_levels:
            return {
                "available": False, "status": "NO_STRUCTURAL_TARGET",
                "source": source, "zone": {"low": round(zone_low, 10), "high": round(zone_high, 10)},
                "stop_loss": round(stop_price, 10),
                "note": "نقدینگی/سوئینگ مخالف با حداقل نسبت سود به زیان ۱.۵ پیدا نشد؛ ورود پیشنهاد نمی‌شود."
            }
        first_target = min(liquidity_levels) if side == "long" else max(liquidity_levels)
        first_r = abs(first_target - entry) / unit_risk
        second_r = max(2.5, first_r + 0.5)
        third_r = max(3.5, second_r + 0.5)
        targets_smart = (
            [first_target, entry + unit_risk * second_r, entry + unit_risk * third_r]
            if side == "long" else
            [first_target, max(0.0, entry - unit_risk * second_r), max(0.0, entry - unit_risk * third_r)]
        )
        return {
            "available": True,
            "status": "CONFIRMED_ON_CLOSED_CANDLE" if confirmed else "WAIT_FOR_PULLBACK_CONFIRMATION",
            "setup_state": "TRIGGERED" if confirmed else ("WAITING_FOR_CONFIRMATION" if touched else "WAITING_FOR_RETEST"),
            "zone": {"low": round(zone_low, 10), "high": round(zone_high, 10)},
            "entry": round(entry, 10), "entry_reference": round(midpoint, 10),
            "stop_loss": round(stop_price, 10),
            "targets": [round(value, 10) for value in targets_smart],
            "first_target_source": "opposing_confirmed_swing_liquidity",
            "first_target_r": round(first_r, 2),
            "source": source, "formation_time": candles[formation_index]["time"],
            "retest_time": retest_time,
            "touched_by_post_formation_closed_candle": bool(touched),
            "reaction_confirmed": bool(reaction), "reaction_body_ratio": round(body_ratio, 3),
            "risk_gate_passed": not risk_blocked and strategy_gate_passed,
            "invalidation_level": round(stop_price, 10),
            "confirmation": "ورود فقط پس از لمس ناحیه و کندل رد معتبر بسته‌شده با بدنه قوی و بسته‌شدن نزدیک انتهای کندل؛ ورود تریگر برابر بسته‌شدن همان کندل است.",
            "note": "حد ضرر پشت سوئینگ ساختاری است؛ هدف اول نقدینگی مخالف واقعی با حداقل ۱.۵R است. سطح انتظار، سفارش فعال نیست."
        }

    smart_long = make_pullback_plan("long")
    smart_short = make_pullback_plan("short")
    # The primary signal is authoritative; WAIT cannot become a trade from bias alone.
    preferred_side = "long" if direction == "BUY" else "short" if direction == "SELL" else "neutral"
    primary_alignment = (
        "aligned" if (direction == "BUY" and preferred_side == "long") or
                     (direction == "SELL" and preferred_side == "short") else
        "wait_or_blocked" if direction == "WAIT" else "neutral"
    )
    smart_entry = {
        "preferred_side": preferred_side,
        "primary_signal": direction,
        "primary_bias": bias,
        "primary_alignment": primary_alignment,
        "long": smart_long, "short": smart_short,
        "risk_gate_passed": not risk_blocked,
        "risk_flags": risk_flags,
        "method": "nearest unmitigated OB/FVG or EMA21 pullback strictly on the correct side of price; closed-candle reaction required",
        "direction_rule": "هم‌جهت با سیگنال اصلی؛ وقتی سیگنال اصلی WAIT است ورود هوشمند جهت مستقل و قابل معامله صادر نمی‌کند.",
        "note": "جهت ترجیحی از سیگنال نهایی و سوگیری تحلیل گرفته شده است؛ فیلتر ریسک مسدود یعنی ورود مجاز نیست. ناحیه‌ها تخمینی‌اند و امتیازها احتمال آماری موفقیت نیستند."
    }
    result = {
        "market": market, "symbol": symbol, "timeframe": timeframe,
        "signal": direction, "bias": bias,
        "setup_score": setup_score, "bull_score": bull, "bear_score": bear,
        "rsi": round(rsi_value, 2), "macd_momentum": "bullish" if macd_bull else "bearish" if macd_bear else "neutral",
        "bull_momentum_checks": bull_momentum_checks, "bear_momentum_checks": bear_momentum_checks,
        "score_note": "امتیاز تجربی هم‌جهتی شروط است و احتمال موفقیت معامله نیست.",
        "wait_reason": wait_reasons,
        "market_structure": structure_trend,
        "price": price, "atr": atr, "entry_price": entry_price, "trade_plan": trade_plan,
        "conditional_scenarios": conditional_scenarios, "scenario_analysis": scenario_analysis,
        "smart_entry": smart_entry,
        "chart_levels": {
            "support": range_low, "resistance": range_high,
            "long_trigger": bullish_trigger, "short_trigger": bearish_trigger,
            "entry": entry_price, "stop_loss": stop if direction in ("BUY", "SELL") else None,
            "targets": targets if direction in ("BUY", "SELL") else [],
            "fvg": bullish_fvg_zone or bearish_fvg_zone,
            "order_block": order_block
        },
        "price": price, "atr": atr, "stop_loss": stop,
        "take_profit_1": targets[0], "take_profit_2": targets[1], "take_profit_3": targets[2],
        "risk_per_unit": risk, "swing_high": swing_high, "swing_low": swing_low,
        "bos": "صعودی" if bos_up else "نزولی" if bos_down else "ندارد",
        "choch": choch, "liquidity_sweep": "پایین" if sweep_low else "بالا" if sweep_high else "ندارد",
        "liquidity_sweep_level": (sweep_low_event or sweep_high_event or {}).get("level"),
        "liquidity_sweep_time": (sweep_low_event or sweep_high_event or {}).get("time"),
        "fvg": "صعودی" if bullish_fvg else "نزولی" if bearish_fvg else "ندارد",
        "fvg_zone": bullish_fvg_zone or bearish_fvg_zone,
        "order_block_approx": order_block, "analysis": notes,
        "candles_count": len(candles), "last_candle_time": last["time"],
        "advanced_analysis": advanced,
        "strategy_plan": strategy_plan,
        "risk_management": {
            "risk_per_trade_percent_reference": 0.5,
            "risk_budget_per_10000_account_value": 50.0,
            "position_size_formula": "risk_budget / abs(entry - stop_loss)",
            "max_daily_loss_reference_percent": 2.0,
            "risk_gate_passed": not risk_blocked,
            "risk_flags": risk_flags,
            "max_atr_percent_by_timeframe": max_atr_percent,
            "note": "فیلترهای نوسان/قدرت روند محافظه‌کارانه و تجربی‌اند؛ مقادیر سرمایه، اندازه قرارداد، اهرم، کارمزد و اسلیپیج باید جداگانه لحاظ شوند."
        },
        "updated_at": utc_now()
    }
    base_assessment = assess_hidden_intelligence(market, result)
    apply_intelligence_gate(result, base_assessment)
    return result

@app.get("/", response_class=HTMLResponse)
def home():
    path = os.path.join(ROOT_DIR, "static", "index.html")
    with open(path, encoding="utf-8") as file:
        return file.read()


@app.get("/health")
def health():
    return {"status": "ok", "app": "Smart Money AI", "time": utc_now()}


@app.get("/api/status")
def status():
    return {
        "status": "online",
        "markets": ["crypto", "gold", "silver"],
        "forex_enabled": False,
        "providers": {
            "crypto_prices": "Binance Spot live ticker + closed OHLCV candles for all active USDT pairs",
            "crypto_derivatives": "Binance public futures funding/OI/long-short + spot order-book snapshot",
            "metals_prices": "Twelve Data spot when entitled; Yahoo spot fallback only. COMEX futures proxy is disabled unless ALLOW_METAL_FUTURES_PROXY=true.",
            "metal_instrument_note": "Spot and futures are never mixed by default. If no spot feed is available, the metal analysis returns unavailable instead of silently substituting a futures contract.",
            "crypto_dominance": "JustScreener live USDT dominance page; no silent provider fallback",
            "liquidation_heatmap": "غیرفعال؛ خوشه‌های تخمینی از امتیازدهی و رابط حذف شدند",
            "global_news": "GDELT DOC 2.0",
            "macro_indicators": "FRED " + ("configured" if FRED_API_KEY else "key_required"),
            "ai_synthesis": ("OpenAI configured" if AI_API_KEY else "Gemini free-tier " + ("configured" if GEMINI_API_KEY else "GEMINI_API_KEY required")),
            "economic_calendar": "XOOMAR public calendar API, keyless, cached 15 minutes",
            "external_crypto_confirmation": "MarginPad public screener, keyless, cached 5 minutes; validation only, not a signal source",
            "cot_positions": "CFTC public weekly disaggregated futures-only reports",
            "cross_asset_correlations": "BTC/ETH/gold/silver daily returns",
            "research_backtesting": "chronological holdout with fee/slippage stress",
            "paper_trading": "only separately armed primary-analysis or smart-entry levels create pending simulated entries; live exchange orders are disabled"
        },
        "live_trading": False,
        "supported_timeframes": list(TIMEFRAMES.keys())
    }


@app.get("/api/options")
def options():
    symbols = get_binance_spot_symbols()
    return {
        "crypto": symbols,
        "crypto_count": len(symbols),
        "crypto_source": "Binance Spot — active USDT pairs",
        "gold": [METALS["gold"]],
        "silver": [METALS["silver"]],
        "metal_source": "Twelve Data spot primary; Yahoo Finance spot/futures fallback (silver SI=F is COMEX futures proxy)",
        "timeframes": list(TIMEFRAMES.keys()),
        "forex": []
    }


DERIVATIVES_CACHE = {}
OI_SAMPLE_HISTORY = {}


def get_crypto_derivatives(symbol):
    now = time.time()
    cached = DERIVATIVES_CACHE.get(symbol)
    if cached and now - cached["at"] < 30:
        return cached["data"]

    base = urllib.parse.quote(symbol, safe="")
    urls = {
        "funding": "https://fapi.binance.com/fapi/v1/fundingRate?symbol=" + base + "&limit=1",
        "open_interest": "https://fapi.binance.com/fapi/v1/openInterest?symbol=" + base,
        "long_short": "https://fapi.binance.com/futures/data/globalLongShortAccountRatio?symbol=" + base + "&period=1h&limit=1",
        "taker_ratio": "https://fapi.binance.com/futures/data/takerlongshortRatio?symbol=" + base + "&period=1h&limit=1",
        "order_book": "https://data-api.binance.vision/api/v3/depth?symbol=" + base + "&limit=20",
        "agg_trades": "https://data-api.binance.vision/api/v3/aggTrades?symbol=" + base + "&limit=500"
    }
    values, errors = {}, []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(fetch_json, url, None, 7): key for key, url in urls.items()}
        for future in as_completed(futures):
            key = futures[future]
            try:
                values[key] = future.result()
            except Exception as exc:
                errors.append(key + ": " + str(exc)[:100])

    funding_rows = values.get("funding") or []
    long_rows = values.get("long_short") or []
    taker_rows = values.get("taker_ratio") or []
    funding_rows = funding_rows if isinstance(funding_rows, list) else []
    long_rows = long_rows if isinstance(long_rows, list) else []
    taker_rows = taker_rows if isinstance(taker_rows, list) else []
    def safe_float(value):
        try:
            return float(value) if value is not None else None
        except (TypeError, ValueError):
            return None

    funding = safe_float(funding_rows[-1].get("fundingRate")) if funding_rows else None
    oi_data = values.get("open_interest") or {}
    oi_data = oi_data if isinstance(oi_data, dict) else {}
    oi_value = safe_float(oi_data.get("openInterest"))
    oi_change_pct_5m = None
    previous_oi = OI_SAMPLE_HISTORY.get(symbol)
    if oi_value is not None and oi_value > 0:
        if previous_oi and now - previous_oi.get("at", 0) >= 300 and previous_oi.get("value"):
            oi_change_pct_5m = (oi_value / previous_oi["value"] - 1.0) * 100.0
            OI_SAMPLE_HISTORY[symbol] = {"at": now, "value": oi_value}
        elif not previous_oi:
            OI_SAMPLE_HISTORY[symbol] = {"at": now, "value": oi_value}
    depth = values.get("order_book") or {}
    depth = depth if isinstance(depth, dict) else {}
    bids, asks = depth.get("bids", []), depth.get("asks", [])
    bid_qty = sum(safe_float(row[1]) or 0.0 for row in bids if len(row) > 1) if bids else 0.0
    ask_qty = sum(safe_float(row[1]) or 0.0 for row in asks if len(row) > 1) if asks else 0.0
    total_qty = bid_qty + ask_qty
    imbalance = (bid_qty - ask_qty) / total_qty if total_qty > 0 else None
    spread_bps = None
    if bids and asks:
        bid, ask = float(bids[0][0]), float(asks[0][0])
        mid = (bid + ask) / 2.0
        spread_bps = ((ask - bid) / mid * 10000.0) if mid else None

    # Binance aggregate trades expose aggressor-side information. This is a
    # recent-sample delta proxy, not a full-session or institutional CVD feed.
    agg_rows = values.get("agg_trades") or []
    buy_quote = sell_quote = 0.0
    agg_count = 0
    for trade in (agg_rows if isinstance(agg_rows, list) else []):
        trade_price = safe_float(trade.get("p"))
        trade_qty = safe_float(trade.get("q"))
        if trade_price is None or trade_qty is None or trade_price <= 0 or trade_qty <= 0:
            continue
        notional = trade_price * trade_qty
        if trade.get("m") is True:
            sell_quote += notional
        else:
            buy_quote += notional
        agg_count += 1
    total_aggressor_quote = buy_quote + sell_quote
    cvd_delta_percent = ((buy_quote - sell_quote) / total_aggressor_quote * 100.0) if total_aggressor_quote > 0 else None
    cvd_quote_delta = buy_quote - sell_quote if total_aggressor_quote > 0 else None
    metric_status = {
        "funding": funding is not None,
        "open_interest": oi_value is not None,
        "open_interest_change_5m": oi_change_pct_5m is not None,
        "long_short": bool(long_rows),
        "taker_ratio": bool(taker_rows),
        "spot_order_book": bool(bids and asks),
        "recent_trade_delta_proxy": agg_count > 0,
    }
    result = {
        # A spot order-book response alone must not imply futures data is available.
        "available": any(metric_status[key] for key in ("funding", "open_interest", "long_short", "taker_ratio")),
        "metric_status": metric_status,
        "spot_order_book_available": metric_status["spot_order_book"],
        "source": "Binance public USD-M futures metrics + separate spot order-book snapshot",
        "funding_rate": funding,
        "funding_rate_percent": funding * 100 if funding is not None else None,
        "open_interest_contracts": oi_value,
        "open_interest_change_pct_5m": oi_change_pct_5m,
        "cvd_buy_quote": buy_quote if agg_count else None,
        "cvd_sell_quote": sell_quote if agg_count else None,
        "cvd_quote_delta": cvd_quote_delta,
        "cvd_delta_percent": cvd_delta_percent,
        "cvd_trade_count": agg_count,
        "cvd_source": "Binance Spot aggregate trades; last up to 500 aggregated trades",
        "long_short_account_ratio": safe_float(long_rows[-1].get("longShortRatio")) if long_rows else None,
        "taker_buy_sell_ratio": safe_float(taker_rows[-1].get("buySellRatio")) if taker_rows else None,
        "spot_orderbook_imbalance_top20": imbalance,
        "spot_spread_basis_points": spread_bps,
        "errors": errors,
        "note": "Funding و OI از Binance USD-M هستند؛ تغییر OI فقط پس از دو نمونه با فاصله حداقل ۵ دقیقه محاسبه می‌شود. دلتا از سمت تهاجمی آخرین حداکثر ۵۰۰ معامله تجمیعی اسپات تخمین زده شده و CVD کامل تایم‌فریم یا جریان نهادی نیست. دفتر سفارش فقط snapshot لحظه‌ای است."
    }
    DERIVATIVES_CACHE[symbol] = {"at": now, "data": result}
    return result


@app.get("/api/analyze")
def api_analyze(market: str = "crypto", symbol: str = "BTCUSDT", timeframe: str = "15m", request_id: str = ""):
    analysis_started = time.perf_counter()
    _set_analysis_progress(request_id, "candles", "دریافت کندل‌های تاریخی از Binance یا Twelve Data و بررسی تعداد/منبع داده")
    candles = get_candles(market, symbol, timeframe)
    # Never present old provider history as a current 4h/daily chart or use it
    # to create a live trade plan. Metal markets can close over weekends, so
    # their freshness windows are deliberately wider than crypto's.
    freshness_limits = {
        "crypto": {"5m": 45 * 60, "15m": 2 * 3600, "1h": 6 * 3600, "4h": 12 * 3600, "1d": 48 * 3600, "1w": 10 * 86400},
        "gold": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
        "silver": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
    }
    closed_for_freshness = completed_candles(candles, timeframe)
    if not closed_for_freshness:
        raise HTTPException(502, "کندل بسته‌شده معتبری از منبع قیمت دریافت نشد؛ تحلیل متوقف شد.")
    latest_candle_epoch = int(closed_for_freshness[-1]["time"] // 1000)
    candle_age_seconds = max(0, int(time.time() - latest_candle_epoch))
    max_candle_age = freshness_limits.get(market, {}).get(timeframe, 24 * 3600)
    if candle_age_seconds > max_candle_age:
        latest_text = datetime.fromtimestamp(latest_candle_epoch, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
        raise HTTPException(
            502,
            "داده کندل این تایم‌فریم قدیمی است و برای تحلیل/ورود قابل استفاده نیست. "
            + "آخرین کندل بسته‌شده: " + latest_text
            + " | سن داده: " + str(candle_age_seconds // 3600) + " ساعت"
            + " | منبع: " + str(closed_for_freshness[-1].get("source") or "نامشخص")
            + ". تا دریافت کندل تازه، نمودار و سیگنال جدید نمایش داده نمی‌شود."
        )
    _set_analysis_progress(request_id, "technical_core", "محاسبه ساختار بازار، BOS/CHOCH، نقدینگی، FVG، Order Block و اندیکاتورها")
    result = analyze(candles, market, symbol, timeframe)
    _set_analysis_progress(request_id, "live_quote", "گرفتن قیمت زنده و بررسی تازگی قیمت و اسپرد")
    result["analysis_price"] = result.get("price")
    result["candle_source"] = (candles[-1].get("source") if candles else None) or ("Binance Spot" if market == "crypto" else "منبع فلز نامشخص؛ نام منبع تأیید نشده")
    result["live_quote"] = get_live_quote(market, symbol)
    _set_analysis_progress(request_id, "derivatives", "دریافت Funding، Open Interest، نسبت خریدار/فروشنده و دفتر سفارش Binance (فقط کریپتو)")
    quote = result["live_quote"]
    # Compare the live quote with the most recent completed candle from the
    # exact requested market/symbol/timeframe before exposing trade levels.
    closed_for_alignment = completed_candles(candles, timeframe)
    candle_close = float(closed_for_alignment[-1]["close"]) if closed_for_alignment else None
    live_value_for_alignment = float(quote["price"]) if quote.get("available") and quote.get("price") is not None else None
    deviation_percent = (
        abs(live_value_for_alignment - candle_close) / candle_close * 100
        if live_value_for_alignment is not None and candle_close and candle_close > 0 else None
    )
    max_deviation_percent = 5.0 if market == "crypto" else 2.5
    normalize_symbol = lambda value: re.sub(r"[^A-Z0-9]", "", str(value or "").upper())
    candle_symbol = (closed_for_alignment[-1].get("source_symbol") if closed_for_alignment else None) or symbol
    quote_symbol = quote.get("source_symbol")
    symbol_match = (
        not quote_symbol or not candle_symbol
        or normalize_symbol(quote_symbol) == normalize_symbol(candle_symbol)
    )
    price_aligned = bool(
        live_value_for_alignment is not None
        and deviation_percent is not None
        and deviation_percent <= max_deviation_percent
        and symbol_match
    )
    result["price_alignment"] = {
        "aligned": price_aligned,
        "candle_close": candle_close,
        "live_price": live_value_for_alignment,
        "deviation_percent": round(deviation_percent, 3) if deviation_percent is not None else None,
        "max_deviation_percent": max_deviation_percent,
        "candle_source_symbol": candle_symbol,
        "quote_source_symbol": quote_symbol,
        "symbol_match": symbol_match,
        "note": (
            "قیمت زنده با آخرین کندل بسته‌شده هم‌خوان است."
            if price_aligned else
            "قیمت زنده با آخرین کندل یا نماد منبع هم‌خوان نیست؛ تا دریافت داده هماهنگ، ورود و سیگنال جدید مسدود است."
        )
    }
    smart = result.get("smart_entry") or {}
    for side in ("long", "short"):
        plan = smart.get(side)
        if not isinstance(plan, dict) or not plan.get("available") or plan.get("status") == "BLOCKED_BY_ECONOMIC_CALENDAR":
            continue
        # Closed-candle reaction is necessary but not sufficient: require a fresh,
        # non-proxy quote still trading inside the proposed zone before confirmation.
        quote_fresh = bool(result["price_alignment"]["aligned"]
                           and quote.get("available") and not quote.get("is_proxy")
                           and quote.get("age_seconds") is not None
                           and quote.get("age_seconds") <= (120 if market == "crypto" else 900))
        live_price = quote.get("price")
        zone = plan.get("zone") or {}
        live_value = float(live_price) if quote_fresh and live_price is not None else None
        stop_value = float(plan.get("stop_loss")) if plan.get("stop_loss") is not None else None
        invalidated = bool(live_value is not None and stop_value is not None and
                           ((side == "long" and live_value <= stop_value) or
                            (side == "short" and live_value >= stop_value)))
        in_zone = bool(live_value is not None
                       and float(zone.get("low", 0)) <= live_value <= float(zone.get("high", 0)))
        trigger_entry = float(plan.get("entry")) if plan.get("entry") is not None else None
        trigger_tolerance = max(float(result.get("atr") or 0) * 0.35, abs(trigger_entry or 0) * 0.0005)
        near_trigger = bool(live_value is not None and trigger_entry is not None
                             and abs(live_value - trigger_entry) <= trigger_tolerance)
        live_trigger_valid = bool(quote_fresh and (in_zone or (
            plan.get("reaction_confirmed") and near_trigger
        )))
        plan["live_quote_confirmed"] = live_trigger_valid
        plan["live_quote_source"] = quote.get("source") if quote_fresh else None
        plan["live_price_at_check"] = live_value
        if invalidated:
            plan["status"] = "INVALIDATED"
            plan["setup_state"] = "INVALIDATED"
            plan["live_quote_confirmed"] = False
            plan["note"] = "سناریو با عبور قیمت زنده از حد ابطال ساختاری باطل شد؛ ورود و اهداف قبلی دیگر معتبر نیستند."
        elif plan.get("status") == "CONFIRMED_ON_CLOSED_CANDLE" and not live_trigger_valid:
            plan["status"] = "WAIT_FOR_LIVE_PRICE_CONFIRMATION"
        elif plan.get("status") == "WAIT_FOR_PULLBACK_CONFIRMATION" and plan.get("reaction_confirmed") and live_trigger_valid and plan.get("risk_gate_passed"):
            plan["status"] = "CONFIRMED_ON_CLOSED_CANDLE"
        plan["note"] = (plan.get("note", "") + " قیمت زنده باید تازه و در محدوده مجاز باشد؛ در غیر این صورت ورود تأیید نمی‌شود.").strip()
    preferred_plan = smart.get(smart.get("preferred_side", ""))
    if isinstance(preferred_plan, dict) and preferred_plan.get("status") == "INVALIDATED":
        result["signal"] = "WAIT"
        result["entry_price"] = None
        result["stop_loss"] = None
        result["take_profit_1"] = result["take_profit_2"] = result["take_profit_3"] = None
        result["trade_plan"] = {"entry": None, "stop_loss": None, "targets": [],
                                "risk_reward": [], "entry_basis": "سناریوی ترجیحی با عبور قیمت زنده از حد ابطال باطل شده است."}
        result.setdefault("wait_reason", []).append("سناریوی ورود قبلی با شکست حد ابطال ساختاری باطل شد؛ تحلیل تازه لازم است.")
    result["smart_entry"] = smart
    _set_analysis_progress(request_id, "risk_calendar", "بررسی ریسک رویدادهای اقتصادی و محدودیت‌های ورود")
    if market == "crypto":
        # Skip the hard-to-read third-party heatmap fetch. Keep observable Binance
        # derivatives metrics as the source for positioning context.
        result["derivatives"] = get_crypto_derivatives(symbol)
    else:
        result["derivatives"] = {
            "available": False,
            "note": "داده مشتقات عمومی طلا/نقره در این نسخه متصل نیست."
        }

    # Execution-quality gates: stale/unavailable quote or an abnormally wide
    # observable spot spread blocks a fresh entry, without changing historical analysis.
    quote_age_limit = 60 if market == "crypto" else 900
    quote_is_fresh = bool(result["live_quote"].get("available")
                          and result["live_quote"].get("age_seconds") is not None
                          and result["live_quote"].get("age_seconds") <= quote_age_limit)
    execution_flags = []
    execution_blocked = False
    if not result["price_alignment"]["aligned"]:
        execution_flags.append(
            "BLOCK: قیمت زنده با آخرین کندل بسته‌شده یا نماد منبع اختلاف غیرعادی دارد؛ ورود تا هماهنگ‌شدن داده‌ها مسدود است"
        )
        execution_blocked = True
    if not quote_is_fresh:
        execution_flags.append("BLOCK: قیمت زنده ناموجود یا قدیمی است؛ ورود جدید مجاز نیست")
        execution_blocked = True
    spread_bps = (result.get("derivatives") or {}).get("spot_spread_basis_points")
    if market == "crypto" and spread_bps is not None:
        max_spread = float(os.getenv("MAX_ENTRY_SPREAD_BPS", "20"))
        if spread_bps > max_spread:
            execution_flags.append("BLOCK: اسپرد دفتر سفارش از آستانه مجاز بیشتر است")
            execution_blocked = True
    if execution_blocked:
        result["signal"] = "WAIT"
        result["entry_price"] = None
        result["stop_loss"] = None
        result["take_profit_1"] = result["take_profit_2"] = result["take_profit_3"] = None
        result["trade_plan"] = {"entry": None, "stop_loss": None, "targets": [],
                                "risk_reward": [], "entry_basis": "کیفیت قیمت/اجرا برای ورود کافی نیست."}
        result.setdefault("wait_reason", []).extend(execution_flags)
        risk = result.setdefault("risk_management", {})
        risk["risk_gate_passed"] = False
        risk.setdefault("risk_flags", []).extend(execution_flags)
        smart = result.get("smart_entry") or {}
        smart["risk_gate_passed"] = False
        smart["risk_flags"] = list(smart.get("risk_flags") or []) + execution_flags
        for side in ("long", "short"):
            if isinstance(smart.get(side), dict) and smart[side].get("available"):
                smart[side]["status"] = "BLOCKED_BY_EXECUTION_QUALITY"
        result["smart_entry"] = smart
    result["execution_quality"] = {
        "quote_fresh": quote_is_fresh, "quote_age_limit_seconds": quote_age_limit,
        "spread_basis_points": spread_bps,
        "max_spread_basis_points": float(os.getenv("MAX_ENTRY_SPREAD_BPS", "20")),
        "blocked": execution_blocked, "flags": execution_flags
    }
    result["liquidation_heatmap"] = {"available": False, "disabled": True, "note": "نقشه شلوغ قبلی حذف شد."}
    result["liquidation_context"] = {"available": False, "note": "برای جلوگیری از امتیازدهی به خوشه‌های تخمینی نامطمئن، از امتیاز سیگنال حذف شد."}
    result["economic_event_risk"] = economic_event_risk(market)
    event_risk = result["economic_event_risk"]
    if event_risk.get("entry_blocked_by_calendar"):
        # A high-impact release within 15 minutes blocks new entries at the API layer.
        result["signal"] = "WAIT"
        result["entry_price"] = None
        result["stop_loss"] = None
        result["take_profit_1"] = result["take_profit_2"] = result["take_profit_3"] = None
        result["trade_plan"] = {"entry": None, "stop_loss": None, "targets": [],
                                "risk_reward": [], "entry_basis": "ورود به‌دلیل رویداد اقتصادی پرریسک مسدود شد."}
        result.setdefault("wait_reason", []).append("BLOCK: رویداد اقتصادی مهم در ۱۵ دقیقه آینده")
        risk = result.setdefault("risk_management", {})
        risk["risk_gate_passed"] = False
        risk.setdefault("risk_flags", []).append("BLOCK: تقویم اقتصادی ورود جدید را متوقف کرد")
        smart = result.get("smart_entry") or {}
        smart["risk_gate_passed"] = False
        smart["risk_flags"] = list(smart.get("risk_flags") or []) + ["BLOCK: تقویم اقتصادی ورود جدید را متوقف کرد"]
        for side in ("long", "short"):
            if isinstance(smart.get(side), dict) and smart[side].get("available"):
                smart[side]["status"] = "BLOCKED_BY_ECONOMIC_CALENDAR"
        result["smart_entry"] = smart
    _set_analysis_progress(request_id, "external_screener", "دریافت تأیید مستقل اسکنر بازار؛ ممکن است منبع بیرونی کند باشد")
    if market == "crypto":
        result["external_confirmation"] = get_marginpad_screener_confirmation(symbol)
    else:
        result["external_confirmation"] = {"available": False, "source": "MarginPad", "note": "اسکنر مشتقات MarginPad فقط برای کریپتو است."}

    # Macro/news/COT and dominance are contextual risk inputs. A single headline
    # or one dominance snapshot is never converted into a directional signal.
    _set_analysis_progress(request_id, "macro_news_cot", "دریافت اخبار، داده‌های اقتصاد کلان و COT برای فلزات")
    try:
        intelligence_context = market_context(market)
    except Exception as exc:
        intelligence_context = {"available": False, "error": str(exc)[:160]}
    _set_analysis_progress(request_id, "dominance", "دریافت دامیننس رمزارزها (برای طلا و نقره کاربرد ندارد)")
    dominance_data = {"available": False, "note": "برای فلزات کاربرد ندارد."}
    if market == "crypto":
        try:
            dominance_data = dominance()
        except Exception as exc:
            dominance_data = {"available": False, "error": str(exc)[:160]}
    intelligence = assess_hidden_intelligence(
        market, result, result.get("derivatives"), dominance_data,
        intelligence_context, result.get("economic_event_risk")
    )
    apply_intelligence_gate(result, intelligence)

    _set_analysis_progress(request_id, "chart_build", "آماده‌سازی کندل‌های نمودار، RSI و علامت‌های سیگنال")
    # Keep mobile chart rendering lighter than the full analysis history.
    chart_limit = max(300, min(int(os.getenv("CHART_CANDLE_LIMIT", "3000")), 5000))
    chart_bars = completed_candles(candles, timeframe)[-chart_limit:]
    result["chart_candles"] = [{
        "time": int(c["time"] // 1000),
        "open": c["open"], "high": c["high"],
        "low": c["low"], "close": c["close"],
        "volume": c.get("volume", 0) or 0
    } for c in chart_bars]
    result["chart_source"] = result.get("candle_source")
    result["chart_source_symbol"] = (chart_bars[-1].get("source_symbol") if chart_bars else None) or (symbol if market == "crypto" else None)
    # Expose actual provider coverage; free plans may return fewer bars than requested.
    analysis_bars = completed_candles(candles, timeframe)
    result["history_info"] = {
        "timeframe": timeframe,
        "analysis_candles": len(analysis_bars),
        "chart_candles": len(chart_bars),
        "requested_analysis_candles": (
            max(500, min(int(os.getenv("HISTORICAL_CANDLE_LIMIT", "10000")), 10000))
            if market == "crypto" else
            max(250, min(int(os.getenv("METAL_HISTORICAL_CANDLE_LIMIT", "5000")), 5000))
        ),
        "first_candle_time": int(candles[0]["time"] // 1000) if candles else None,
        "last_closed_candle_time": int(analysis_bars[-1]["time"] // 1000) if analysis_bars else None,
        "note": "تمام کندل‌های دریافتی برای تحلیل ساختار تاریخی استفاده می‌شوند؛ نمودار فقط تعداد جداگانه‌ای از کندل‌ها را نمایش می‌دهد."
    }
    rsi_values = (result.get("advanced_analysis") or {}).get("rsi_series") or []
    rsi_values = rsi_values[-len(chart_bars):] if chart_bars else []
    result["rsi_chart"] = [
        {"time": int(candle["time"] // 1000), "value": value}
        for candle, value in zip(chart_bars, rsi_values) if value is not None
    ]
    marker_time = int(chart_bars[-1]["time"] // 1000) if chart_bars else None
    result["chart_markers"] = []
    if marker_time and result.get("signal") == "BUY":
        result["chart_markers"].append({
            "time": marker_time, "position": "belowBar", "color": "#28c997",
            "shape": "arrowUp", "text": "BUY"
        })
    elif marker_time and result.get("signal") == "SELL":
        result["chart_markers"].append({
            "time": marker_time, "position": "aboveBar", "color": "#ff7182",
            "shape": "arrowDown", "text": "SELL"
        })
    if result.get("liquidity_sweep_time"):
        result["chart_markers"].append({
            "time": int(result["liquidity_sweep_time"] // 1000),
            "position": "aboveBar" if result.get("liquidity_sweep") == "بالا" else "belowBar",
            "color": "#e9b95e", "shape": "circle", "text": "Liquidity sweep"
        })
    divergence_data = ((result.get("advanced_analysis") or {}).get("divergences") or {}).get("signals", [])
    chart_start_time = int(chart_bars[0]["time"] // 1000) if chart_bars else 0
    for divergence in divergence_data:
        marker_time = int(divergence.get("time", 0) // 1000)
        if marker_time < chart_start_time:
            continue
        bullish_div = divergence.get("direction") == "bullish"
        result["chart_markers"].append({
            "time": marker_time,
            "position": "belowBar" if divergence.get("pivot_kind") == "low" else "aboveBar",
            "color": "#38bdf8" if bullish_div else "#fb923c",
            "shape": "circle",
            "text": "واگرایی " + ("صعودی" if bullish_div else "نزولی")
        })
    result["paper_trade"] = {"recorded": False, "reason": "manual_activation_required"}
    result["analysis_performance_ms"] = round((time.perf_counter() - analysis_started) * 1000)
    _set_analysis_progress(request_id, "completed", "تحلیل تکنیکال کامل شد", done=True)
    return result


@app.post("/api/paper-trading/arm")
def api_arm_paper_trade(market: str = "crypto", symbol: str = "BTCUSDT",
                        timeframe: str = "15m", source: str = "primary"):
    """Arm one selected analysis entry as a pending paper order."""
    if timeframe not in TIMEFRAMES:
        raise HTTPException(400, "تایم‌فریم نامعتبر است")
    if market not in ("crypto", "gold", "silver") or source not in ("primary", "smart"):
        raise HTTPException(400, "بازار یا نوع ورود نامعتبر است")
    result = api_analyze(market=market, symbol=symbol, timeframe=timeframe)
    trade = record_signal(result, entry_mode=source)
    if not trade.get("recorded") and not trade.get("duplicate"):
        reason = trade.get("reason") or "شرایط ورود معتبر نیست"
        raise HTTPException(409, "معامله آزمایشی فعال نشد: " + str(reason))
    return {"success": True, "source": source, "paper_trade": trade, **list_paper_trades(150)}


@app.post("/api/paper-trading/disarm")
def api_disarm_paper_trade(market: str = "crypto", symbol: str = "BTCUSDT",
                           timeframe: str = "15m", source: str = "primary"):
    """Cancel only matching pending entries; an already active trade keeps its normal exits."""
    if market not in ("crypto", "gold", "silver") or source not in ("primary", "smart"):
        raise HTTPException(400, "بازار یا نوع ورود نامعتبر است")
    trades = list_paper_trades(300).get("active_trades", [])
    canceled = []
    expected_source = "PRIMARY_ANALYSIS_ENTRY" if source == "primary" else "SMART_ENTRY_STRUCTURAL_ZONE"
    for trade in trades:
        if (trade.get("market") == market and trade.get("symbol") == symbol
                and trade.get("timeframe") == timeframe and trade.get("source") == expected_source
                and trade.get("status") == "PENDING_ENTRY"):
            result = close_paper_trade(trade["id"])
            if result.get("closed"):
                canceled.append(trade["id"])
    return {"success": True, "source": source, "canceled_trade_ids": canceled, **list_paper_trades(150)}


@app.get("/api/paper-trading")
def api_paper_trading():
    return list_paper_trades(150)


@app.post("/api/paper-trading/monitor")
def api_paper_trading_monitor():
    check = monitor_open_trades(get_live_quote)
    return {"monitor": check, **list_paper_trades(150)}


@app.post("/api/paper-trading/{trade_id}/close")
def api_close_paper_trade(trade_id: int):
    current = list_paper_trades(300)
    trade = next((item for item in current.get("trades", []) if item.get("id") == trade_id), None)
    if trade is None:
        raise HTTPException(404, "معامله آزمایشی پیدا نشد")
    if trade.get("status") not in ("PENDING_ENTRY", "ACTIVE", "TP1_HIT"):
        raise HTTPException(409, "این معامله قبلاً بسته شده است")
    exit_price = None
    if trade.get("status") in ("ACTIVE", "TP1_HIT"):
        quote = get_live_quote(trade["market"], trade["symbol"])
        if not quote.get("available") or quote.get("is_proxy"):
            raise HTTPException(503, "قیمت معتبر برای بستن معامله در دسترس نیست")
        age = quote.get("age_seconds")
        if age is None or age > (60 if trade["market"] == "crypto" else 900):
            raise HTTPException(503, "قیمت دریافت‌شده قدیمی است؛ کمی بعد دوباره تلاش کن")
        exit_price = float(quote["price"])
    result = close_paper_trade(trade_id, exit_price=exit_price)
    if not result.get("closed"):
        raise HTTPException(409, result.get("message", "بستن معامله انجام نشد"))
    return {"success": True, **result, **list_paper_trades(150)}


@app.get("/api/quote")
def api_quote(market: str = "crypto", symbol: str = "BTCUSDT"):
    if market == "crypto" and symbol not in get_binance_spot_symbols():
        raise HTTPException(400, "نماد باید یک جفت فعال USDT در Binance Spot باشد")
    if market in METALS and symbol != METALS[market]:
        raise HTTPException(400, "نماد فلز نامعتبر است")
    if market not in ("crypto", "gold", "silver"):
        raise HTTPException(400, "بازار نامعتبر است")
    return {"market": market, "symbol": symbol, "quote": get_live_quote(market, symbol), "checked_at": utc_now()}


@app.get("/api/backtest")
def api_backtest(market: str = "crypto", symbol: str = "BTCUSDT", timeframe: str = "1h"):
    candles = completed_candles(get_candles(market, symbol, timeframe), timeframe)
    # Full production analysis is computationally heavier than the baseline.
    # Bound replay size to keep the public endpoint responsive; users can raise
    # this limit via BACKTEST_CANDLE_LIMIT after measuring their instance capacity.
    replay_limit = max(120, min(int(os.getenv("BACKTEST_CANDLE_LIMIT", "500")), 1000))
    candles = candles[-replay_limit:]
    engine = lambda history: analyze(history, market, symbol, timeframe)
    result = run_research_backtest(candles, timeframe, signal_engine=engine)
    result.update({
        "market": market, "symbol": symbol, "updated_at": utc_now(),
        "production_engine_replay": True,
        "history_limit": replay_limit,
        "history_note": "بازپخش موتور تحلیل تولیدی روی آخرین کندل‌های بسته‌شده؛ فیلترهای وابسته به قیمت زنده و تقویم در داده تاریخی قابل بازسازی کامل نیستند."
    })
    return result


@app.get("/api/multi-timeframe")
def multi_timeframe(market: str = "crypto", symbol: str = "BTCUSDT"):
    timeframes = ("5m", "15m", "1h", "4h", "1d", "1w")
    weights = {"5m": 1, "15m": 1, "1h": 2, "4h": 3, "1d": 4, "1w": 5}
    freshness_limits = {
        "crypto": {"5m": 45 * 60, "15m": 2 * 3600, "1h": 6 * 3600, "4h": 12 * 3600, "1d": 48 * 3600, "1w": 10 * 86400},
        "gold": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
        "silver": {"5m": 6 * 3600, "15m": 12 * 3600, "1h": 24 * 3600, "4h": 72 * 3600, "1d": 5 * 86400, "1w": 21 * 86400},
    }
    by_timeframe = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        future_map = {
            pool.submit(get_candles, market, symbol, tf): tf for tf in timeframes
        }
        for future in as_completed(future_map):
            tf = future_map[future]
            try:
                candles = future.result()
                closed = completed_candles(candles, tf)
                if not closed:
                    raise RuntimeError("کندل بسته‌شده معتبری دریافت نشد")
                latest_ms = int(closed[-1].get("time") or 0)
                age_seconds = max(0, int(time.time() - latest_ms / 1000))
                max_age = freshness_limits.get(market, {}).get(tf, 24 * 3600)
                if age_seconds > max_age:
                    latest_text = datetime.fromtimestamp(latest_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
                    by_timeframe[tf] = {
                        "timeframe": tf, "available": False, "stale": True,
                        "last_closed_candle_time": latest_text,
                        "candle_age_seconds": age_seconds, "max_age_seconds": max_age,
                        "error": "داده کهنه است؛ از محاسبه بایاس و هم‌سویی حذف شد."
                    }
                    continue
                item = analyze(candles, market, symbol, tf)
                item["available"] = True
                item["stale"] = False
                item["candle_age_seconds"] = age_seconds
                item["max_candle_age_seconds"] = max_age
                item["last_closed_candle_time"] = datetime.fromtimestamp(
                    latest_ms / 1000, tz=timezone.utc
                ).isoformat()
                by_timeframe[tf] = item
            except Exception as exc:
                detail = exc.detail if isinstance(exc, HTTPException) else str(exc)[:150]
                by_timeframe[tf] = {"timeframe": tf, "available": False, "error": detail}
    results = [by_timeframe.get(tf, {"timeframe": tf, "available": False, "error": "داده دریافت نشد"}) for tf in timeframes]
    available = [item for item in results if item.get("available") and "signal" in item]
    # Keep actionable signal consensus separate from directional bias. WAIT can
    # still carry a valid bullish/bearish bias, but never counts as an entry signal.
    signal_score = sum(
        weights[item["timeframe"]] * (1 if item["signal"] == "BUY" else -1 if item["signal"] == "SELL" else 0)
        for item in available
    )
    signal_weight = sum(weights[item["timeframe"]] for item in available)
    overall = "BUY" if signal_score >= 5 else "SELL" if signal_score <= -5 else "WAIT"
    signal_alignment = round(abs(signal_score) / signal_weight * 100, 1) if signal_weight else 0.0

    bullish_bias_weight = sum(weights[item["timeframe"]] for item in available if item.get("bias") == "صعودی")
    bearish_bias_weight = sum(weights[item["timeframe"]] for item in available if item.get("bias") == "نزولی")
    directional_weight = bullish_bias_weight + bearish_bias_weight
    bias_score = bullish_bias_weight - bearish_bias_weight
    overall_bias = "صعودی" if bias_score > 0 else "نزولی" if bias_score < 0 else "خنثی"
    bias_alignment = (
        round(max(bullish_bias_weight, bearish_bias_weight) / directional_weight * 100, 1)
        if directional_weight else 0.0
    )
    return {
        "market": market, "symbol": symbol, "overall": overall,
        "weighted_score": signal_score, "alignment_percent": bias_alignment,
        "signal_alignment_percent": signal_alignment,
        "overall_bias": overall_bias, "bias_weighted_score": bias_score,
        "bullish_bias_weight": bullish_bias_weight,
        "bearish_bias_weight": bearish_bias_weight,
        "valid_timeframes": len(available),
        "stale_timeframes": [item["timeframe"] for item in results if item.get("stale")],
        "live_quote": get_live_quote(market, symbol),
        "timeframes": results, "updated_at": utc_now(),
        "note": "هم‌سویی بایاس فقط از تایم‌فریم‌های دارای کندل تازه محاسبه می‌شود؛ WAIT همچنان می‌تواند بایاس صعودی/نزولی داشته باشد اما سیگنال ورود محسوب نمی‌شود. داده کهنه از هر دو محاسبه حذف می‌شود."
    }


CORRELATION_CACHE = {"at": 0, "data": None}


def pearson_correlation(xs, ys):
    if len(xs) != len(ys) or len(xs) < 10:
        return None
    mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
    dx = [x - mx for x in xs]
    dy = [y - my for y in ys]
    denom = (sum(x * x for x in dx) * sum(y * y for y in dy)) ** 0.5
    return sum(x * y for x, y in zip(dx, dy)) / denom if denom > 0 else None


@app.get("/api/correlations")
def correlations():
    now = time.time()
    if CORRELATION_CACHE["data"] and now - CORRELATION_CACHE["at"] < 900:
        return CORRELATION_CACHE["data"]

    instruments = {
        "BTC": ("crypto", "BTCUSDT"),
        "ETH": ("crypto", "ETHUSDT"),
        "GOLD": ("gold", METALS["gold"]),
        "SILVER": ("silver", METALS["silver"])
    }
    closes_by_asset, errors = {}, []
    with ThreadPoolExecutor(max_workers=4) as pool:
        future_map = {
            pool.submit(get_candles, market, symbol, "1d"): key
            for key, (market, symbol) in instruments.items()
        }
        for future in as_completed(future_map):
            key = future_map[future]
            try:
                candles = completed_candles(future.result(), "1d")
                closes = {}
                for candle in candles:
                    day = datetime.fromtimestamp(candle["time"] / 1000, tz=timezone.utc).date().isoformat()
                    closes[day] = candle["close"]
                closes_by_asset[key] = closes
            except Exception as exc:
                errors.append(key + ": " + str(exc)[:120])

    returns_by_asset = {}
    for key, closes in closes_by_asset.items():
        dates = sorted(closes)
        returns_by_asset[key] = {
            dates[i]: math.log(closes[dates[i]] / closes[dates[i - 1]])
            for i in range(1, len(dates))
            if closes[dates[i]] > 0 and closes[dates[i - 1]] > 0
        }

    pairs = (("BTC", "ETH"), ("BTC", "GOLD"), ("BTC", "SILVER"),
             ("ETH", "GOLD"), ("ETH", "SILVER"), ("GOLD", "SILVER"))
    results = []
    for left, right in pairs:
        common = sorted(set(returns_by_asset.get(left, {})) & set(returns_by_asset.get(right, {})))
        pair_data = {"pair": left + "/" + right, "observations": len(common)}
        for window in (30, 90):
            dates = common[-window:]
            value = pearson_correlation(
                [returns_by_asset[left][d] for d in dates],
                [returns_by_asset[right][d] for d in dates]
            )
            pair_data["correlation_" + str(window) + "d"] = round(value, 3) if value is not None else None
        results.append(pair_data)

    result = {
        "available": any(item.get("correlation_30d") is not None or item.get("correlation_90d") is not None for item in results),
        "source": "Binance daily candles + Yahoo Finance/Twelve Data metals daily candles",
        "pairs": results,
        "errors": errors,
        "updated_at": utc_now(),
        "note": "همبستگی از بازده لگاریتمی روزانه و تاریخ‌های مشترک محاسبه شده؛ رابطه ثابت یا علیت نیست و در رژیم‌های مختلف تغییر می‌کند."
    }
    CORRELATION_CACHE.update({"at": now, "data": result})
    return result


def _as_float(value):
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _dominance_timestamp(value):
    if value is None:
        return None
    try:
        if isinstance(value, (int, float)) or str(value).isdigit():
            stamp = int(float(value))
            return datetime.fromtimestamp(stamp, tz=timezone.utc)
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def _build_dominance_payload(source, raw):
    if source == "CoinGecko":
        global_data = raw.get("data", {})
        shares = global_data.get("market_cap_percentage", {})
        btc = _as_float(shares.get("btc"))
        eth = _as_float(shares.get("eth"))
        usdt = _as_float(shares.get("usdt"))
        updated = _dominance_timestamp(global_data.get("updated_at"))
        market_cap = (global_data.get("total_market_cap") or {}).get("usd")
        volume = (global_data.get("total_volume") or {}).get("usd")
    else:
        global_data = raw.get("data", {})
        quote = (global_data.get("quote") or {}).get("USD", {})
        btc = _as_float(global_data.get("btc_dominance"))
        eth = _as_float(global_data.get("eth_dominance"))
        usdt = _as_float(global_data.get("usdt_dominance"))
        updated = _dominance_timestamp(global_data.get("last_updated") or quote.get("last_updated"))
        market_cap = quote.get("total_market_cap")
        volume = quote.get("total_volume_24h")

    if btc is None or eth is None or not (0 <= btc <= 100 and 0 <= eth <= 100):
        raise RuntimeError(source + " returned incomplete or invalid market-cap dominance values")
    others = max(0.0, 100.0 - btc - eth - usdt) if usdt is not None else None
    return {
        "available": True,
        "btc": round(btc, 4),
        "eth": round(eth, 4),
        "usdt": round(usdt, 4) if usdt is not None else None,
        "others_ex_btc_eth_usdt": round(others, 4) if others is not None else None,
        "total_market_cap_usd": market_cap,
        "total_volume_24h_usd": volume,
        "updated_at": utc_now(),
        "source_updated_at": updated.isoformat() if updated else None,
        "source_age_seconds": max(0, int(time.time() - updated.timestamp())) if updated else None,
        "source": source + " market-cap data",
        "stale": False,
        "note": (
            "دامیننس بر اساس سهم ارزش بازار و عرضه در گردش است، نه حجم معاملات Binance. "
            "Binance Spot برای قیمت و حجم همان صرافی استفاده می‌شود و API عمومی آن دامیننس کل بازار را منتشر نمی‌کند. "
            "روش پوشش بازار و عرضه در گردش CoinGecko/CoinMarketCap ممکن است با TradingView CRYPTOCAP تفاوت داشته باشد. "
            "Others در این صفحه باقیمانده پس از BTC، ETH و USDT است و لزوماً با OTHERS.D برابر نیست."
        )
    }




def _build_coinmarketcap_keyless_dominance():
    """Use CoinMarketCap's own global denominator and USDT market cap."""
    base = "https://pro-api.coinmarketcap.com/public-api"
    global_raw = fetch_json(
        base + "/v1/global-metrics/quotes/latest?convert=USD", timeout=15
    )
    global_data = global_raw.get("data") or {}
    quote = (global_data.get("quote") or {}).get("USD") or {}
    total = _as_float(quote.get("total_market_cap"))
    btc = _as_float(global_data.get("btc_dominance"))
    eth = _as_float(global_data.get("eth_dominance"))
    updated = _dominance_timestamp(global_data.get("last_updated") or quote.get("last_updated"))
    if not total or total <= 0 or btc is None or eth is None:
        raise RuntimeError("CoinMarketCap global metrics missing total cap or BTC/ETH dominance")

    # CMC global metrics exposes BTC/ETH dominance, but not USDT dominance.
    # Fetch USDT's own market cap from the keyless quotes endpoint and divide
    # it by the exact same CMC global total-market-cap denominator.
    usdt_raw = fetch_json(
        base + "/v3/cryptocurrency/quotes/latest?symbol=USDT&convert=USD",
        timeout=15
    )
    usdt_data = (usdt_raw.get("data") or {}).get("USDT")
    if isinstance(usdt_data, list):
        usdt_asset = usdt_data[0] if usdt_data else {}
    elif isinstance(usdt_data, dict):
        usdt_asset = usdt_data
    else:
        usdt_asset = {}
    usdt_quote = ((usdt_asset.get("quote") or {}).get("USD") or {})
    usdt_market_cap = _as_float(usdt_quote.get("market_cap"))
    if usdt_market_cap is None or usdt_market_cap <= 0:
        raise RuntimeError("CoinMarketCap USDT quote did not include a valid market_cap")
    usdt = (usdt_market_cap / total) * 100.0
    if not (0 <= btc <= 100 and 0 <= eth <= 100 and 0 <= usdt <= 100):
        raise RuntimeError("CoinMarketCap dominance values are outside valid range")
    return {
        "available": True,
        "btc": round(btc, 4), "eth": round(eth, 4), "usdt": round(usdt, 4),
        "others_ex_btc_eth_usdt": round(max(0.0, 100.0 - btc - eth - usdt), 4),
        "total_market_cap_usd": total,
        "total_volume_24h_usd": _as_float(quote.get("total_volume_24h")),
        "usdt_market_cap_usd": usdt_market_cap,
        "updated_at": utc_now(),
        "source_updated_at": updated.isoformat() if updated else None,
        "source_age_seconds": max(0, int(time.time() - updated.timestamp())) if updated else None,
        "source": "CoinMarketCap global metrics + USDT market cap",
        "methodology": "coinmarketcap_common_denominator",
        "stale": False,
        "note": (
            "BTC.D و ETH.D از شاخص جهانی CoinMarketCap و USDT.D از ارزش بازار USDT تقسیم بر همان ارزش کل بازار محاسبه می‌شود؛ "
            "بنابراین هر سه از مخرج یکسان استفاده می‌کنند. به‌روزرسانی آمار جهانی CoinMarketCap حدود هر ۵ دقیقه است. "
            "این منبع مستقل است و عدد رسمی TradingView CRYPTOCAP نیست؛ اختلاف جزئی به‌دلیل تفاوت سبد بازار ممکن است."
        )
    }


def _build_top125_dominance_payload():
    """Estimate TradingView-style dominance from the top-125 universe.
    Circulating supply comes from CoinGecko; Binance Spot USDT prices are
    preferred wherever a matching pair exists. This is not the official
    CRYPTOCAP feed and is deliberately labelled as an approximation.
    """
    headers = {"x-cg-demo-api-key": COINGECKO_API_KEY} if COINGECKO_API_KEY else {}
    params = urllib.parse.urlencode({
        "vs_currency": "usd", "order": "market_cap_desc",
        "per_page": 125, "page": 1, "sparkline": "false"
    })
    assets = fetch_json(
        "https://api.coingecko.com/api/v3/coins/markets?" + params,
        headers=headers, timeout=18
    )
    if not isinstance(assets, list) or len(assets) < 80:
        raise RuntimeError("CoinGecko top-125 universe returned too few assets")

    tickers = fetch_json("https://data-api.binance.vision/api/v3/ticker/price", timeout=18)
    binance_prices = {}
    for item in tickers if isinstance(tickers, list) else []:
        symbol = str(item.get("symbol") or "")
        if symbol.endswith("USDT"):
            base = symbol[:-4]
            price = _as_float(item.get("price"))
            if base and price and price > 0:
                binance_prices[base] = price

    market_caps = []
    used_binance = 0
    used_coingecko_price = 0
    for asset in assets[:125]:
        symbol = str(asset.get("symbol") or "").upper()
        supply = _as_float(asset.get("circulating_supply"))
        cg_price = _as_float(asset.get("current_price"))
        if symbol == "USDT":
            price = 1.0
        elif symbol in binance_prices:
            price = binance_prices[symbol]
            used_binance += 1
        else:
            price = cg_price
            if price and price > 0:
                used_coingecko_price += 1
        if not supply or supply <= 0 or not price or price <= 0:
            continue
        market_caps.append((symbol, supply * price))

    if len(market_caps) < 70:
        raise RuntimeError("Too few top-125 assets had valid circulating supply and price data")
    total = sum(cap for _, cap in market_caps)
    if total <= 0:
        raise RuntimeError("Top-125 estimated total market cap is invalid")
    caps = {}
    for symbol, cap in market_caps:
        caps[symbol] = caps.get(symbol, 0.0) + cap
    btc_cap = caps.get("BTC", 0.0)
    eth_cap = caps.get("ETH", 0.0)
    usdt_cap = caps.get("USDT", 0.0)
    btc = btc_cap / total * 100
    eth = eth_cap / total * 100
    usdt = usdt_cap / total * 100
    now_dt = datetime.now(timezone.utc)
    return {
        "available": True,
        "btc": round(btc, 4), "eth": round(eth, 4), "usdt": round(usdt, 4),
        "others_ex_btc_eth_usdt": round(max(0.0, 100.0 - btc - eth - usdt), 4),
        "total_market_cap_usd": total,
        "total_volume_24h_usd": sum(
            (_as_float(a.get("total_volume")) or 0.0) for a in assets[:125]
        ),
        "updated_at": utc_now(),
        "source_updated_at": now_dt.isoformat(),
        "source_age_seconds": 0,
        "source": "تخمین سبد ۱۲۵ ارز برتر (عرضه CoinGecko + قیمت Binance Spot)",
        "methodology": "top125_binance_prices_coingecko_supply",
        "universe_size": len(assets[:125]),
        "assets_used": len(market_caps),
        "binance_priced_assets": used_binance,
        "coingecko_price_fallback_assets": used_coingecko_price,
        "stale": False,
        "note": (
            "این عدد تخمین نزدیک به روش سبد ۱۲۵ ارز برتر است، نه داده رسمی TradingView CRYPTOCAP. "
            "عرضه در گردش از CoinGecko گرفته می‌شود؛ قیمت جفت USDT در Binance Spot در صورت وجود اولویت دارد "
            "و برای دارایی‌های فاقد جفت، قیمت CoinGecko استفاده می‌شود. "
            "به‌دلیل تفاوت فهرست دارایی‌ها، عرضه و روش محاسبه، ممکن است با USDT.D در TradingView اختلاف داشته باشد."
        )
    }


def _record_dominance_snapshot(payload, sampled_at=None):
    """Persist real provider snapshots; history starts accumulating after deployment."""
    if not payload.get("available") or payload.get("usdt") is None:
        return
    stamp = float(sampled_at or time.time())
    total = _as_float(payload.get("total_market_cap_usd"))
    usdt_cap = total * float(payload["usdt"]) / 100.0 if total is not None else None
    source_updated_at = payload.get("source_updated_at")
    with db() as con:
        last = con.execute(
            "SELECT sampled_at, source_updated_at FROM dominance_history ORDER BY sampled_at DESC LIMIT 1"
        ).fetchone()
        # Only save a new observation when the provider itself has published
        # a newer snapshot; never manufacture a flat trend from cached values.
        if last and source_updated_at and last["source_updated_at"] == source_updated_at:
            return
        if last and stamp - float(last["sampled_at"]) < 50:
            return
        con.execute(
            """INSERT INTO dominance_history
            (sampled_at, source, btc, eth, usdt, total_market_cap, usdt_market_cap, source_updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (stamp, payload.get("source"), payload.get("btc"), payload.get("eth"),
             payload.get("usdt"), total, usdt_cap, source_updated_at)
        )
        # Keep a bounded rolling archive (about 90 days at normal polling cadence).
        con.execute("DELETE FROM dominance_history WHERE sampled_at < ?", (stamp - 90 * 86400,))


def _dominance_history_payload(current):
    now = time.time()
    with db() as con:
        rows = con.execute(
            "SELECT sampled_at, usdt, btc, eth, total_market_cap, usdt_market_cap "
            "FROM dominance_history WHERE sampled_at >= ? ORDER BY sampled_at",
            (now - 8 * 86400,)
        ).fetchall()
    points = [dict(row) for row in rows]
    windows = {"15m": 900, "1h": 3600, "4h": 14400, "1d": 86400, "1w": 604800}
    trends = {}
    for label, seconds in windows.items():
        target = now - seconds
        prior = min(points, key=lambda p: abs(float(p["sampled_at"]) - target), default=None)
        current_usdt = _as_float(current.get("usdt"))
        if prior is None or abs(float(prior["sampled_at"]) - target) > max(600, seconds * 0.20) or current_usdt is None:
            trends[label] = {"available": False, "change_pp": None, "direction": "insufficient_history"}
            continue
        delta = current_usdt - float(prior["usdt"])
        trends[label] = {
            "available": True, "change_pp": round(delta, 4),
            "from_usdt_dominance": round(float(prior["usdt"]), 4),
            "to_usdt_dominance": round(current_usdt, 4),
            "direction": "rising" if delta > 0.03 else "falling" if delta < -0.03 else "flat",
            "sample_age_seconds": round(now - float(prior["sampled_at"]))
        }
    available = [v for v in trends.values() if v.get("available")]
    short = trends.get("1h", {})
    medium = trends.get("4h", {})
    long = trends.get("1d", {})
    directions = [v.get("direction") for v in (short, medium, long) if v.get("available")]
    rising = sum(1 for d in directions if d == "rising")
    falling = sum(1 for d in directions if d == "falling")
    if len(directions) < 2:
        regime, confidence = "collecting_history", 0
    elif rising >= 2:
        regime, confidence = "defensive_pressure", round(100 * rising / len(directions))
    elif falling >= 2:
        regime, confidence = "risk_on_potential", round(100 * falling / len(directions))
    else:
        regime, confidence = "mixed_or_flat", 40
    current_total = _as_float(current.get("total_market_cap_usd"))
    current_usdt_cap = current_total * float(current["usdt"]) / 100 if current_total and current.get("usdt") is not None else None
    return {
        "history_samples": len(points), "history_started_at": (
            datetime.fromtimestamp(float(points[0]["sampled_at"]), tz=timezone.utc).isoformat() if points else None
        ),
        "timeframes": trends, "regime": regime, "confidence": confidence,
        "total_market_cap_usd": current_total, "usdt_market_cap_usd_estimate": current_usdt_cap,
        "interpretation": (
            "افزایش USDT.D می‌تواند از رشد ارزش بازار تتر یا افت کل بازار ناشی شود؛ کاهش آن نیز به‌تنهایی اثبات ورود پول نیست. "
            "برای تشخیص ریسک‌گریزی/ریسک‌پذیری، تغییر ارزش کل بازار و ارزش بازار تتر هم کنار دامیننس بررسی می‌شود."
        ),
        "note": "تاریخچه از زمان فعال‌شدن این نسخه جمع می‌شود؛ تایم‌فریم‌های فاقد نمونه کافی عمداً سیگنال نمی‌دهند."
    }


def _build_justscreener_dominance():
    """Read the published USDT.D value from JustScreener server-rendered analytics."""
    url = "https://justscreener.com/en/analytics/usdt-dominance"
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (compatible; SmartMoneyAI/2.0)", "Accept": "text/html,application/xhtml+xml"})
    try:
        with urllib.request.urlopen(req, timeout=18) as response:
            page = response.read().decode("utf-8", "ignore")
    except Exception as exc:
        raise RuntimeError("JustScreener page fetch failed: " + str(exc)[:140])
    visible = html.unescape(re.sub(r"<[^>]*>", " ", page))
    visible = re.sub(r"\s+", " ", visible)
    usdt_match = re.search(r"USDT\s+dominance\s+(\d+(?:\.\d+)?)\s*%", visible, re.I)
    btc_match = re.search(r"BTC\.D\s+(\d+(?:\.\d+)?)\s*%", visible, re.I)
    eth_match = re.search(r"ETH\.D\s+(\d+(?:\.\d+)?)\s*%", visible, re.I)
    if not usdt_match:
        raise RuntimeError("JustScreener page did not expose a readable USDT dominance value")
    usdt = float(usdt_match.group(1))
    btc = float(btc_match.group(1)) if btc_match else None
    eth = float(eth_match.group(1)) if eth_match else None
    if not (0 < usdt < 100):
        raise RuntimeError("JustScreener returned an invalid USDT dominance value")
    if btc is not None and not (0 < btc < 100): btc = None
    if eth is not None and not (0 < eth < 100): eth = None
    return {
        "available": True, "btc": round(btc, 4) if btc is not None else None,
        "eth": round(eth, 4) if eth is not None else None, "usdt": round(usdt, 4),
        "others_ex_btc_eth_usdt": round(max(0.0, 100.0 - btc - eth - usdt), 4) if btc is not None and eth is not None else None,
        "total_market_cap_usd": None, "total_volume_24h_usd": None,
        "updated_at": utc_now(), "source_updated_at": None, "source_age_seconds": None,
        "source": "JustScreener USDT dominance analytics",
        "methodology": "justscreener_published_usdt_share",
        "stale": False, "fallback_used": False,
        "note": "USDT.D مستقیماً از عدد منتشرشده در صفحه تحلیل JustScreener خوانده می‌شود؛ سایت اعلام کرده داده چند بار در ساعت به‌روزرسانی می‌شود. اختلاف جزئی با TradingView ممکن است به‌دلیل زمان به‌روزرسانی و سبد بازار باشد."
    }

@app.get("/api/dominance")
def dominance():
    now = time.time()
    with DOMINANCE_LOCK:
        cached = DOMINANCE_CACHE.get("data")
        # JustScreener states its market-share page refreshes several times per hour.
        if cached and now - DOMINANCE_CACHE.get("at", 0) < 120:
            result = dict(cached)
            result["cache_hit"] = True
            result["usdt_trend"] = _dominance_history_payload(result)
            return result

        try:
            result = _build_justscreener_dominance()
            DOMINANCE_CACHE.update({"at": now, "data": result})
            _record_dominance_snapshot(result, now)
            result["cache_hit"] = False
            result["usdt_trend"] = _dominance_history_payload(result)
            return result
        except Exception as exc:
            # Never silently replace the selected provider with a different methodology.
            if cached:
                result = dict(cached)
                result["stale"] = True
                result["cache_hit"] = True
                result["cache_age_seconds"] = max(0, int(now - DOMINANCE_CACHE.get("at", now)))
                result["warning"] = "JustScreener موقتاً پاسخ نداد؛ آخرین داده همان منبع نمایش داده می‌شود."
                result["errors"] = [str(exc)[:180]]
                result["usdt_trend"] = _dominance_history_payload(result)
                return result
            raise HTTPException(502, "داده دامیننس از JustScreener دریافت نشد: " + str(exc)[:180])


def _normalize_liquidation_side(value):
    side = str(value or "").strip().lower().replace("-", "_").replace(" ", "_")
    if "short" in side:
        return "short"
    if "long" in side:
        return "long"
    return "unknown"


def _marginpad_data_object(raw):
    if not isinstance(raw, dict):
        return {}
    nested = raw.get("data")
    return nested if isinstance(nested, dict) else raw


def _marginpad_timestamp(value):
    if value is None:
        return None
    try:
        if isinstance(value, (int, float)) or str(value).strip().replace(".", "", 1).isdigit():
            stamp = float(value)
            if stamp > 1e12:
                stamp /= 1000.0
            return datetime.fromtimestamp(stamp, tz=timezone.utc).isoformat()
        text = str(value).strip()
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def normalize_marginpad_liquidation_data(cluster_raw, event_raw, symbol):
    """Keep modelled liquidation levels separate from observed forced-close events."""
    cluster_data = _marginpad_data_object(cluster_raw)
    event_data = _marginpad_data_object(event_raw)
    raw_clusters = cluster_data.get("clusters") or []
    raw_events = event_data.get("events") or []
    parsed_clusters = []

    for item in raw_clusters[:5000] if isinstance(raw_clusters, list) else []:
        if not isinstance(item, dict):
            continue
        price = _as_float(item.get("price"))
        if price is None or price <= 0:
            continue
        est_notional = _as_float(item.get("est_notional"))
        side = _normalize_liquidation_side(item.get("side"))
        parsed_clusters.append({
            "price": price,
            "side": side,
            "est_notional": max(0.0, est_notional or 0.0),
            "intensity": max(0.0, est_notional or 0.0),
            "relative_intensity": 0.0,
            "kind": "model_estimate"
        })

    max_notional = max((item["est_notional"] for item in parsed_clusters), default=0.0)
    for item in parsed_clusters:
        item["relative_intensity"] = round(item["est_notional"] / max_notional, 4) if max_notional else 0.0
    parsed_clusters.sort(key=lambda item: item["est_notional"], reverse=True)

    parsed_events = []
    for item in raw_events[:400] if isinstance(raw_events, list) else []:
        if not isinstance(item, dict):
            continue
        price = _as_float(item.get("price"))
        if price is None or price <= 0:
            continue
        qty = _as_float(item.get("qty"))
        notional = _as_float(item.get("notional"))
        if notional is None and qty is not None:
            notional = abs(qty * price)
        raw_side = str(item.get("side") or "").strip().lower()
        side_class = _normalize_liquidation_side(raw_side)
        parsed_events.append({
            "ts": item.get("ts"),
            "timestamp": _marginpad_timestamp(item.get("ts")),
            "exchange": str(item.get("exchange") or "نامشخص")[:40],
            "symbol": str(item.get("symbol") or symbol)[:30],
            "side": raw_side or "unknown",
            "side_class": side_class,
            "price": price,
            "qty": qty,
            "notional": max(0.0, notional or 0.0),
            "kind": "observed_event"
        })

    long_events = [item for item in parsed_events if item["side_class"] == "long"]
    short_events = [item for item in parsed_events if item["side_class"] == "short"]
    long_notional = sum(item["notional"] for item in long_events)
    short_notional = sum(item["notional"] for item in short_events)
    updated_at = _marginpad_timestamp(
        cluster_data.get("updatedAt") or cluster_data.get("updated_at")
        or event_data.get("updatedAt") or event_data.get("updated_at")
    )
    if not updated_at and parsed_events:
        updated_at = parsed_events[-1].get("timestamp")
    return {
        "available": bool(parsed_clusters or parsed_events),
        "source": "MarginPad liquidation collector",
        "symbol": str(symbol).upper().replace("USDT", "").replace("USD", ""),
        "range": "Live",
        "clusters": parsed_clusters[:100],
        "model_clusters": parsed_clusters[:100],
        "events": parsed_events,
        "event_count": len(parsed_events),
        "event_summary": {
            "long_liquidated_count": len(long_events),
            "short_liquidated_count": len(short_events),
            "long_liquidated_notional": round(long_notional, 2),
            "short_liquidated_notional": round(short_notional, 2)
        },
        "updated_at": updated_at or utc_now(),
        "note": (
            "خوشه‌های قیمتی، برآورد مدل MarginPad هستند و قیمت دقیق لیکوییدیشن افراد نیستند. "
            "نقاط رویدادها، لیکوییدیشن‌های واقعیِ گزارش‌شده از فید صرافی‌ها هستند؛ پوشش همه بازار تضمین‌شده نیست."
        )
    }


def get_marginpad_liquidation_heatmap(symbol):
    base_symbol = str(symbol).upper().replace("USDT", "").replace("USD", "")
    if not base_symbol or not base_symbol.isalnum():
        return {"available": False, "source": "MarginPad", "note": "نماد برای MarginPad معتبر نیست."}

    now = time.time()
    cache_key = base_symbol
    with MARGINPAD_LOCK:
        cached = MARGINPAD_CACHE.get(cache_key)
        if cached and now - cached["at"] < 45:
            result = dict(cached["data"])
            result["cache_age_seconds"] = max(0, int(now - cached["at"]))
            return result

        params = urllib.parse.urlencode({"symbol": base_symbol})
        clusters_url = "https://marginpad.io/api/v1/clusters?" + params
        events_url = "https://marginpad.io/api/v1/liquidations/live?" + urllib.parse.urlencode({
            "symbol": base_symbol, "limit": 400
        })
        cluster_raw, event_raw = {}, {}
        errors = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            cluster_future = pool.submit(fetch_json, clusters_url, None, 9)
            event_future = pool.submit(fetch_json, events_url, None, 9)
            try:
                cluster_raw = cluster_future.result()
            except Exception as exc:
                errors.append("clusters: " + str(exc)[:120])
            try:
                event_raw = event_future.result()
            except Exception as exc:
                errors.append("events: " + str(exc)[:120])

        result = normalize_marginpad_liquidation_data(cluster_raw, event_raw, base_symbol)
        result["errors"] = errors
        result["stale"] = False
        if errors:
            result["note"] += " یکی از دو endpoint موقتاً پاسخ نداد؛ داده موجود ممکن است ناقص باشد."
        if result["available"]:
            MARGINPAD_CACHE[cache_key] = {"at": now, "data": result}
            return result

        if cached and now - cached["at"] < 900:
            stale_result = dict(cached["data"])
            stale_result["stale"] = True
            stale_result["cache_age_seconds"] = max(0, int(now - cached["at"]))
            stale_result["warning"] = "MarginPad موقتاً پاسخ نداد؛ آخرین داده معتبر به‌صورت قدیمی نمایش داده می‌شود."
            stale_result["errors"] = errors
            return stale_result

        result["note"] += " داده‌ای از MarginPad دریافت نشد."
        return result


def build_liquidation_context(result, heatmap, current_price):
    if not heatmap or not heatmap.get("available") or current_price is None:
        return {"available": False, "note": (heatmap or {}).get("note", "نقشه لیکوییدیشن در دسترس نیست.")}
    clusters = heatmap.get("model_clusters") or heatmap.get("clusters") or []
    above = [item for item in clusters if item.get("price") is not None and item["price"] > current_price]
    below = [item for item in clusters if item.get("price") is not None and item["price"] < current_price]
    nearest_above = min(above, key=lambda item: item["price"] - current_price) if above else None
    nearest_below = min(below, key=lambda item: current_price - item["price"]) if below else None
    atr = result.get("atr") or 0
    adjustment = 0
    reason = "خوشه‌ها برآورد مدل‌اند؛ رویدادهای واقعی جداگانه نمایش داده می‌شوند و این داده به‌تنهایی جهت معامله را تعیین نمی‌کند."
    if atr > 0 and result.get("signal") in ("BUY", "SELL"):
        if result["signal"] == "BUY" and nearest_above:
            distance = nearest_above["price"] - current_price
            opposing = nearest_below.get("est_notional", nearest_below.get("intensity", 0)) if nearest_below else 0
            strength = nearest_above.get("est_notional", nearest_above.get("intensity", 0))
            if distance <= atr * 3 and nearest_above.get("side") == "short" and strength >= opposing:
                adjustment = 1
                reason = "خوشه تخمینی لیکوییدیشن شورت بالای قیمت با پلن خرید هم‌جهت است؛ فقط ۱ امتیاز تأییدی کم‌وزن اضافه شد."
        elif result["signal"] == "SELL" and nearest_below:
            distance = current_price - nearest_below["price"]
            opposing = nearest_above.get("est_notional", nearest_above.get("intensity", 0)) if nearest_above else 0
            strength = nearest_below.get("est_notional", nearest_below.get("intensity", 0))
            if distance <= atr * 3 and nearest_below.get("side") == "long" and strength >= opposing:
                adjustment = 1
                reason = "خوشه تخمینی لیکوییدیشن لانگ زیر قیمت با پلن فروش هم‌جهت است؛ فقط ۱ امتیاز تأییدی کم‌وزن اضافه شد."

    if adjustment:
        if result.get("signal") == "BUY":
            result["bull_score"] = min(100, int(result.get("bull_score", 0)) + adjustment)
        elif result.get("signal") == "SELL":
            result["bear_score"] = min(100, int(result.get("bear_score", 0)) + adjustment)
        result["setup_score"] = max(int(result.get("bull_score", 0)), int(result.get("bear_score", 0)))
        bull_score = int(result.get("bull_score", 0))
        bear_score = int(result.get("bear_score", 0))
        result["bias"] = "صعودی" if bull_score - bear_score >= 6 else "نزولی" if bear_score - bull_score >= 6 else "خنثی"
        if isinstance(result.get("analysis"), list):
            result["analysis"].append(reason)

    return {
        "available": True,
        "current_price": current_price,
        "nearest_above": nearest_above,
        "nearest_below": nearest_below,
        "score_adjustment": adjustment,
        "event_count": heatmap.get("event_count", 0),
        "event_summary": heatmap.get("event_summary") or {},
        "note": reason
    }


def news_query(asset):
    if asset == "gold":
        return '("gold" OR "bullion" OR "XAU") (inflation OR "Federal Reserve" OR dollar OR yields OR war OR sanctions OR "central bank")'
    if asset == "silver":
        return '("silver" OR "XAG") (solar OR industrial OR mine OR supply OR demand OR inflation OR dollar OR yields)'
    return '(bitcoin OR ethereum OR cryptocurrency OR crypto) (ETF OR regulation OR exchange OR hack OR liquidity OR "interest rates")'


def classify_news(title, asset):
    text = title.lower()
    tags = []
    if any(word in text for word in ("war", "attack", "conflict", "sanction", "invasion", "crisis")):
        tags.append("ریسک ژئوپلیتیک")
    if any(word in text for word in ("rate cut", "cuts rates", "dovish", "lower rates")):
        tags.append("انتظارات سیاست پولی انبساطی")
    if any(word in text for word in ("rate hike", "higher rates", "hawkish", "yield rises", "yields rise")):
        tags.append("فشار احتمالی نرخ بهره/بازده")
    if any(word in text for word in ("inflation", "cpi", "pce")):
        tags.append("تورم")
    if any(word in text for word in ("dollar", "dxy", "usd")):
        tags.append("دلار آمریکا")
    if asset == "silver" and any(word in text for word in ("solar", "electronics", "industrial", "mine", "mining")):
        tags.append("عرضه یا تقاضای صنعتی نقره")
    if asset == "crypto" and any(word in text for word in ("etf", "sec", "regulation", "exchange", "hack")):
        tags.append("قانون‌گذاری/جریان سرمایه کریپتو")
    return tags or ["خبر مرتبط؛ اثر نیازمند بررسی متن کامل"]


@app.get("/api/news")
def news(asset: str = "gold"):
    global GDELT_LAST_REQUEST_AT
    if asset not in ("gold", "silver", "crypto"):
        raise HTTPException(400, "asset باید gold، silver یا crypto باشد")
    now = datetime.now(timezone.utc).timestamp()
    cached = NEWS_CACHE.get(asset)
    if cached:
        cache_ttl = 600 if cached["data"].get("available", True) else 60
        if now - cached["at"] < cache_ttl:
            return cached["data"]

    params = urllib.parse.urlencode({
        "query": news_query(asset), "mode": "ArtList", "format": "json",
        "maxrecords": 5, "timespan": "2d", "sort": "DateDesc"
    })
    url = "https://api.gdeltproject.org/api/v2/doc/doc?" + params
    try:
        # Never make the AI analysis wait for GDELT's five-second cooldown.
        # If a request was just sent, use cached headlines or mark news unavailable.
        with GDELT_LOCK:
            wait_seconds = 5.2 - (time.monotonic() - GDELT_LAST_REQUEST_AT)
            if wait_seconds > 0:
                raise RuntimeError("GDELT در فاصله محدودیت درخواست است؛ خبر برای این نوبت رد شد.")
            GDELT_LAST_REQUEST_AT = time.monotonic()
            raw = fetch_json(url, timeout=8)

        articles = []
        for item in raw.get("articles", []):
            title = item.get("title", "")
            articles.append({
                "title": title, "url": item.get("url"),
                "source": item.get("domain") or item.get("sourceCountry") or "GDELT",
                "published": item.get("seendate"),
                "tags": classify_news(title, asset)
            })
        result = {
            "asset": asset, "articles": articles, "count": len(articles),
            "available": True, "stale": False,
            "source": "GDELT DOC 2.0", "updated_at": utc_now(),
            "disclaimer": "برچسب‌ها بر اساس کلمات تیتر هستند؛ تحلیل قطعی اثر قیمت یا جایگزین مطالعه خبر نیستند."
        }
        NEWS_CACHE[asset] = {"at": now, "data": result}
        return result
    except Exception as exc:
        # Prefer clearly labelled cached headlines over breaking the whole news panel.
        if cached and cached.get("data", {}).get("articles"):
            stale_result = dict(cached["data"])
            stale_result["stale"] = True
            stale_result["warning"] = "اتصال به GDELT موقتاً محدود شده؛ این‌ها خبرهای ذخیره‌شده قبلی هستند."
            stale_result["cache_age_seconds"] = int(max(0, now - cached["at"]))
            return stale_result

        result = {
            "asset": asset, "articles": [], "count": 0,
            "available": False, "stale": False,
            "source": "GDELT DOC 2.0",
            "warning": "دریافت خبر موقتاً به‌دلیل محدودیت درخواست یا اختلال منبع ممکن نیست.",
            "error": str(exc)[:180], "updated_at": utc_now()
        }
        NEWS_CACHE[asset] = {"at": now, "data": result}
        return result

FRED_SERIES = {
    "DGS10": {"label": "بازده اوراق ۱۰ ساله آمریکا", "unit": "%"},
    "DGS2": {"label": "بازده اوراق ۲ ساله آمریکا", "unit": "%"},
    "DFII10": {"label": "بازده واقعی اوراق ۱۰ ساله آمریکا", "unit": "%"},
    "T10YIE": {"label": "انتظارات تورمی سربه‌سر ۱۰ ساله", "unit": "%"},
    "FEDFUNDS": {"label": "نرخ مؤثر فدرال رزرو", "unit": "%"},
    "CPIAUCSL": {"label": "شاخص قیمت مصرف‌کننده آمریکا", "unit": "index"},
    "PCEPI": {"label": "شاخص قیمت مخارج مصرف شخصی PCE", "unit": "index"},
    "UNRATE": {"label": "نرخ بیکاری آمریکا", "unit": "%"},
    "PAYEMS": {"label": "اشتغال غیرکشاورزی آمریکا", "unit": "thousands"},
    "DTWEXBGS": {"label": "شاخص گسترده وزنی دلار آمریکا (نه DXY)", "unit": "index"},
    "VIXCLS": {"label": "شاخص نوسان VIX", "unit": "index"},
    "WTISPLC": {"label": "قیمت نفت WTI", "unit": "USD/barrel"},
    "BAMLH0A0HYM2": {"label": "اسپرد اوراق پربازده آمریکا", "unit": "%"}
}


def fred_observation(series_id):
    params = urllib.parse.urlencode({
        "series_id": series_id, "api_key": FRED_API_KEY,
        "file_type": "json", "sort_order": "desc", "limit": 2
    })
    data = fetch_json("https://api.stlouisfed.org/fred/series/observations?" + params, timeout=8)
    values = [x for x in data.get("observations", []) if x.get("value") not in (None, ".", "")]
    if not values:
        return {"series": series_id, "available": False}
    latest = values[0]
    previous = values[1] if len(values) > 1 else None
    return {
        "series": series_id, "label": FRED_SERIES[series_id]["label"],
        "unit": FRED_SERIES[series_id]["unit"], "value": float(latest["value"]),
        "date": latest["date"],
        "previous_value": float(previous["value"]) if previous else None,
        "previous_date": previous["date"] if previous else None,
        "available": True
    }


MACRO_SCOPE_CACHE = {}

@app.get("/api/macro")
def macro(asset: str = "all"):
    if asset not in ("all", "crypto", "gold", "silver"):
        raise HTTPException(400, "asset نامعتبر است")
    if not FRED_API_KEY:
        return {
            "available": False, "source": "FRED",
            "message": "برای دریافت شاخص‌های رسمی اقتصاد آمریکا، FRED_API_KEY را در Render تنظیم کن.",
            "indicators": [],
            "not_connected": ["ICE DXY exact index", "Gold ETF flows", "Silver ETF flows", "central-bank gold purchases"]
        }
    # Crypto needs only the dollar, policy rate and Treasury yields. Metals
    # additionally use inflation and oil; slow secondary series are excluded.
    core_ids = ["DTWEXBGS", "FEDFUNDS", "DGS10", "DFII10", "T10YIE"]
    metal_ids = core_ids + ["CPIAUCSL", "WTISPLC"]
    selected_ids = list(FRED_SERIES) if asset == "all" else (core_ids if asset == "crypto" else metal_ids)
    now = datetime.now(timezone.utc).timestamp()
    cached = MACRO_SCOPE_CACHE.get(asset)
    if cached and now - cached["at"] < 3600:
        return cached["data"]
    indicators_by_id = {}
    errors = []
    with ThreadPoolExecutor(max_workers=min(7, len(selected_ids))) as pool:
        future_map = {pool.submit(fred_observation, series_id): series_id for series_id in selected_ids}
        for future in as_completed(future_map):
            series_id = future_map[future]
            try:
                indicators_by_id[series_id] = future.result()
            except Exception as exc:
                errors.append(series_id + ": " + str(exc)[:100])
    indicators = [indicators_by_id[key] for key in selected_ids if key in indicators_by_id]
    result = {
        "available": any(item.get("available") for item in indicators), "source": "Federal Reserve Economic Data (FRED)",
        "asset_scope": asset, "indicators": indicators, "errors": errors,
        "not_connected": ["ICE DXY exact index", "Gold ETF flows", "Silver ETF flows", "central-bank gold purchases"],
        "updated_at": utc_now(),
        "note": "فقط شاخص‌های مرتبط با این بازار دریافت شدند؛ تاریخ هر مشاهده کنار مقدار آمده است."
    }
    MACRO_SCOPE_CACHE[asset] = {"at": now, "data": result}
    if asset == "all":
        MACRO_CACHE.update({"at": now, "data": result})
    return result


COT_CACHE = {}


def cot_positions(asset):
    if asset not in ("gold", "silver"):
        return {"available": False, "note": "COT برای این دارایی در این اتصال پشتیبانی نمی‌شود."}
    cached = COT_CACHE.get(asset)
    cache_ttl = 21600 if cached and cached["data"].get("available") else 900
    if cached and time.time() - cached["at"] < cache_ttl:
        return cached["data"]

    commodity = "GOLD" if asset == "gold" else "SILVER"
    params = urllib.parse.urlencode({
        "$where": "commodity_name = '" + commodity + "'",
        "$order": "report_date_as_yyyy_mm_dd DESC",
        "$limit": 24
    })
    try:
        rows = fetch_json("https://publicreporting.cftc.gov/resource/72hh-3qpy.json?" + params, timeout=8)
        if not isinstance(rows, list) or not rows:
            raise RuntimeError("CFTC returned no matching rows")

        grouped = {}
        for row in rows:
            key = row.get("contract_market_name") or row.get("market_and_exchange_names") or commodity
            grouped.setdefault(key, []).append(row)
        contract, selected = max(grouped.items(), key=lambda item: len(item[1]))
        selected.sort(key=lambda row: row.get("report_date_as_yyyy_mm_dd", ""), reverse=True)

        parsed = []
        for row in selected:
            try:
                long_pos = float(row.get("m_money_positions_long_all") or 0)
                short_pos = float(row.get("m_money_positions_short_all") or 0)
                open_interest = float(row.get("open_interest_all") or 0)
                parsed.append({
                    "date": row.get("report_date_as_yyyy_mm_dd"),
                    "managed_money_long": long_pos,
                    "managed_money_short": short_pos,
                    "managed_money_net": long_pos - short_pos,
                    "open_interest": open_interest,
                    "net_percent_open_interest": ((long_pos - short_pos) / open_interest * 100) if open_interest else None
                })
            except (TypeError, ValueError):
                continue
        if not parsed:
            raise RuntimeError("CFTC rows did not contain usable positioning fields")

        current = parsed[0]
        previous = parsed[1] if len(parsed) > 1 else None
        nets = [item["managed_money_net"] for item in parsed]
        low_net, high_net = min(nets), max(nets)
        cot_index = ((current["managed_money_net"] - low_net) / (high_net - low_net) * 100) if high_net > low_net else 50.0
        result = {
            "available": True,
            "source": "CFTC Disaggregated Futures Only",
            "contract": contract,
            "report_date": current["date"],
            "managed_money_long": current["managed_money_long"],
            "managed_money_short": current["managed_money_short"],
            "managed_money_net": current["managed_money_net"],
            "net_percent_open_interest": current["net_percent_open_interest"],
            "weekly_net_change": current["managed_money_net"] - previous["managed_money_net"] if previous else None,
            "cot_index_lookback": round(cot_index, 1),
            "lookback_reports": len(parsed),
            "note": "گزارش هفتگی است؛ موقعیت‌ها مربوط به سه‌شنبه و معمولاً جمعه منتشر می‌شوند. شاخص COT فقط نسبت به نمونه دریافت‌شده محاسبه شده و سیگنال کوتاه‌مدت نیست."
        }
    except Exception as exc:
        result = {
            "available": False, "source": "CFTC Disaggregated Futures Only",
            "error": str(exc)[:180],
            "note": "داده COT فعلاً دریافت نشد؛ این بخش در امتیاز تکنیکال دخالت داده نمی‌شود."
        }
    COT_CACHE[asset] = {"at": time.time(), "data": result}
    return result


@app.get("/api/cot")
def api_cot(asset: str = "gold"):
    if asset not in ("gold", "silver"):
        raise HTTPException(400, "COT فقط برای طلا و نقره در دسترس است")
    return cot_positions(asset)



@app.get("/api/economic-calendar")
def economic_calendar():
    """Free US macro calendar sourced from agency schedules via XOOMAR."""
    now = time.time()
    cached = ECONOMIC_CALENDAR_CACHE.get("data")
    if cached and now - ECONOMIC_CALENDAR_CACHE.get("at", 0) < 900:
        result = dict(cached)
        result["cache_age_seconds"] = int(now - ECONOMIC_CALENDAR_CACHE["at"])
        return result
    try:
        data = fetch_json("https://xoomar.com/api/markets/calendar?importance=high", timeout=12)
        rows = data.get("data", []) if isinstance(data, dict) else []
        if not isinstance(rows, list):
            raise RuntimeError("Calendar response has no data array")
        now_dt = datetime.now(timezone.utc)
        events = []
        for row in rows:
            if not isinstance(row, dict) or not row.get("scheduledAt"):
                continue
            try:
                stamp = datetime.fromisoformat(str(row["scheduledAt"]).replace("Z", "+00:00"))
            except ValueError:
                continue
            minutes = int((stamp - now_dt).total_seconds() / 60)
            events.append({**row, "minutes_until": minutes, "is_upcoming": minutes >= 0})
        events.sort(key=lambda x: x.get("scheduledAt", ""))
        result = {"available": True, "source": "XOOMAR / official US agency schedules",
            "events": events, "next_release_at": data.get("nextReleaseAt"),
            "updated_at": data.get("updatedAt") or utc_now(),
            "attribution": data.get("attribution") or "Data: XOOMAR",
            "source_attribution": (data.get("meta") or {}).get("sourceAttribution"),
            "note": "تقویم زمان‌بندی انتشار رسمی است؛ پیش‌بینی اجماع بازار ندارد. زمان‌ها UTC هستند."}
        ECONOMIC_CALENDAR_CACHE.update({"at": now, "data": result})
        return result
    except Exception as exc:
        if cached:
            stale = dict(cached)
            stale.update({"stale": True, "warning": str(exc)[:160]})
            return stale
        return {"available": False, "source": "XOOMAR", "events": [], "warning": str(exc)[:180]}


def economic_event_risk(market):
    calendar = economic_calendar()
    if not calendar.get("available"):
        return {"available": False, "note": "تقویم اقتصادی در دسترس نیست؛ فیلتر خبر اعمال نشد."}
    now = datetime.now(timezone.utc)
    upcoming = []
    for event in calendar.get("events", []):
        try:
            stamp = datetime.fromisoformat(str(event.get("scheduledAt", "")).replace("Z", "+00:00"))
            minutes = int((stamp - now).total_seconds() / 60)
        except ValueError:
            continue
        if 0 <= minutes <= 24 * 60:
            upcoming.append({"name": event.get("eventName"), "scheduled_at": event.get("scheduledAt"), "minutes_until": minutes, "importance": event.get("importance"), "source": event.get("source")})
    next_event = min(upcoming, key=lambda x: x["minutes_until"]) if upcoming else None
    blocked = bool(next_event and next_event["minutes_until"] <= 15)
    return {"available": True, "source": calendar.get("source"), "next_high_event": next_event,
        "high_events_next_24h": len(upcoming), "new_entry_caution": bool(next_event and next_event["minutes_until"] <= 60),
        "entry_blocked_by_calendar": blocked,
        "note": ("خبر مهم در ۱۵ دقیقه آینده؛ از ورود جدید تا عبور خبر و آرام‌شدن نوسان خودداری کن." if blocked else "خبر مهم در یک ساعت آینده؛ ریسک خبر را در اندازه موقعیت لحاظ کن." if next_event and next_event["minutes_until"] <= 60 else "در ۲۴ ساعت آینده خبر مهمی در تقویم این منبع پیدا نشد؛ این به معنی نبود همه رویدادهای بازار نیست.")}


def get_marginpad_screener_confirmation(symbol):
    """Independent, low-weight crypto screener cross-check; never changes our core score."""
    now = time.time()
    cached = MARGINPAD_SCREENER_CACHE.get("data")
    if cached and now - MARGINPAD_SCREENER_CACHE.get("at", 0) < 300:
        data = cached
    else:
        try:
            raw = fetch_json("https://marginpad.io/api/v1/screener", timeout=12)
            envelope = raw.get("data", raw) if isinstance(raw, dict) else {}
            rows = envelope.get("rows", []) if isinstance(envelope, dict) else []
            data = rows if isinstance(rows, list) else []
            MARGINPAD_SCREENER_CACHE.update({"at": now, "data": data})
        except Exception as exc:
            return {"available": False, "source": "MarginPad screener", "note": "تأیید مستقل دریافت نشد: " + str(exc)[:120]}
    base = str(symbol).upper().replace("USDT", "").replace("USD", "")
    match = next((row for row in data if str(row.get("symbol", "")).upper().replace("USDT", "").replace("USD", "") == base), None)
    if not match:
        return {"available": False, "source": "MarginPad screener", "note": "این نماد در فهرست منتخب اسکنر MarginPad نبود؛ عدم حضور به معنی سیگنال منفی نیست."}
    return {"available": True, "source": "MarginPad independent screener",
        "score": match.get("score"), "verdict": match.get("verdict"),
        "trend": match.get("trend"), "rsi": match.get("rsi"), "setup": match.get("setup"),
        "note": "این خروجی مدل مستقل ارائه‌دهنده است؛ فقط تأیید جانبی است و در امتیاز اصلی یا ورود/خروج دخالت داده نمی‌شود."}

@app.get("/api/market-context")
def market_context(asset: str = "gold"):
    if asset not in ("gold", "silver", "crypto"):
        raise HTTPException(400, "asset نامعتبر است")
    # Macro, headlines and COT are independent sources. Fetch them together:
    # waiting for one provider should not add the latency of the others.
    context_tasks = {
        "macro": lambda: macro(asset),
        # Crypto macro context is limited to rates, USD and Treasury yields.
        # Headlines are intentionally omitted from crypto AI evidence.
        "news": (lambda: news(asset)) if asset in ("gold", "silver") else
                (lambda: {"available": False, "articles": [], "note": "برای کریپتو خبر عمومی در تحلیل AI دریافت نمی‌شود؛ نرخ بهره و دلار بررسی می‌شوند."}),
        "cot": (lambda: cot_positions(asset)) if asset in ("gold", "silver") else
               (lambda: {"available": False, "note": "COT برای کریپتو در این بخش ارائه نمی‌شود."})
    }
    context_results = {}
    with ThreadPoolExecutor(max_workers=3, thread_name_prefix="market-context") as pool:
        future_map = {pool.submit(fn): name for name, fn in context_tasks.items()}
        for future in as_completed(future_map):
            name = future_map[future]
            try:
                context_results[name] = future.result()
            except Exception as exc:
                context_results[name] = {
                    "available": False, "error": str(exc)[:180],
                    "note": "دریافت این منبع با خطا روبه‌رو شد؛ سایر منابع ادامه یافتند."
                }
    macro_data = context_results.get("macro", {"available": False, "indicators": []})
    news_data = context_results.get("news", {"available": False, "articles": []})
    cot_data = context_results.get("cot", {"available": False})
    factors = [
        {"factor": "دلار آمریکا", "status": "شاخص گسترده دلار FRED موجود است؛ جایگزین دقیق ICE DXY نیست" if any(x.get("series") == "DTWEXBGS" and x.get("available") for x in macro_data.get("indicators", [])) else "نیازمند منبع داده دلار", "impact": "دلار قوی می‌تواند بر فلزات و دارایی‌های ریسکی فشار وارد کند؛ رابطه قطعی نیست"},
        {"factor": "بازده واقعی اوراق", "status": "داده FRED موجود است" if any(x.get("series") == "DFII10" and x.get("available") for x in macro_data.get("indicators", [])) else "نیازمند FRED_API_KEY", "impact": "افزایش بازده واقعی معمولاً هزینه فرصت نگهداری طلا را بالا می‌برد"},
        {"factor": "نرخ بهره و تورم آمریکا", "status": "داده FRED موجود است" if macro_data.get("available") else "نیازمند FRED_API_KEY", "impact": "انتظارات سیاست پولی می‌تواند بر دلار و فلزات اثر بگذارد"},
        {"factor": "جنگ و تحریم‌ها", "status": "رصد تیترهای خبری فعال", "impact": "ممکن است تقاضای دارایی امن را تغییر دهد"},
    ]
    if asset in ("gold", "silver"):
        factors.append({"factor": "COT و سایر جریان‌های سرمایه", "status": "داده COT هفتگی در دسترس است؛ ETF و خرید بانک‌های مرکزی هنوز متصل نیستند" if cot_data.get("available") else "داده COT فعلاً در دسترس نیست؛ ETF و خرید بانک‌های مرکزی متصل نیستند", "impact": "موقعیت‌گیری مدیران پولی دید میان‌مدت می‌دهد اما داده هفتگی و با تأخیر است"})
    if asset == "silver":
        factors.append({"factor": "تقاضای صنعتی و معادن نقره", "status": "رصد تیترهای خبری فعال", "impact": "تقاضای صنعتی و اختلال عرضه می‌تواند بر توازن بازار اثر بگذارد"})
    return {"asset": asset, "factors": factors, "macro": macro_data, "news": news_data, "cot": cot_data, "updated_at": utc_now()}


def get_scanner_universe(limit):
    """Rank the eligible spot universe by 24h quote volume before expensive analysis."""
    symbols = get_binance_spot_symbols()
    try:
        tickers = fetch_json("https://data-api.binance.vision/api/v3/ticker/24hr", timeout=15)
        eligible = set(symbols)
        ranked = []
        for row in tickers if isinstance(tickers, list) else []:
            symbol = row.get("symbol")
            if symbol not in eligible:
                continue
            base = symbol[:-4] if symbol.endswith("USDT") else symbol
            # Exclude leveraged-token naming patterns from the candidate list.
            if any(base.endswith(suffix) for suffix in ("UP", "DOWN", "BULL", "BEAR")):
                continue
            quote_volume = _as_float(row.get("quoteVolume")) or 0.0
            if quote_volume < float(os.getenv("SCANNER_MIN_QUOTE_VOLUME_USDT", "5000000")):
                continue
            ranked.append((quote_volume, symbol))
        ranked.sort(reverse=True)
        if ranked:
            return [symbol for _, symbol in ranked[:limit]], len(symbols), len(ranked), "24h quote volume; minimum USDT 5m"
    except Exception:
        pass
    preferred = [s for s in CRYPTO_DEFAULT if s in symbols]
    return (preferred + [s for s in symbols if s not in preferred])[:limit], len(symbols), None, "major-pair fallback; volume ranking unavailable"


@app.get("/api/scanner")
def scanner(market: str = "all", timeframe: str = "15m", limit: int = 10):
    if timeframe not in TIMEFRAMES:
        raise HTTPException(400, "تایم‌فریم نامعتبر است")
    limit = max(1, min(limit, 20))
    tasks = []
    universe_count, eligible_count, ranking_method = 0, 0, None
    if market in ("all", "crypto"):
        selected, universe_count, eligible_count, ranking_method = get_scanner_universe(limit)
        tasks.extend([("crypto", symbol) for symbol in selected])
    if market in ("all", "gold"):
        tasks.append(("gold", METALS["gold"]))
    if market in ("all", "silver"):
        tasks.append(("silver", METALS["silver"]))
    if market not in ("all", "crypto", "gold", "silver"):
        raise HTTPException(400, "بازار نامعتبر است")

    results = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        future_map = {
            pool.submit(get_candles, m, s, timeframe): (m, s) for m, s in tasks
        }
        for future in as_completed(future_map):
            m, s = future_map[future]
            try:
                result = analyze(future.result(), m, s, timeframe)
                quote = get_live_quote(m, s)
                result["live_quote"] = quote
                quote_age = quote.get("age_seconds")
                quote_fresh = bool(quote.get("available") and not quote.get("is_proxy")
                                   and quote_age is not None
                                   and quote_age <= (60 if m == "crypto" else 900))
                result["execution_quality"] = {"blocked": not quote_fresh}
                result["economic_event_risk"] = economic_event_risk(m)
                # Scanner is analysis-only; paper trades require an explicit user action.
                results.append({
                    "market": m, "symbol": s, "signal": result["signal"],
                    "setup_score": result["setup_score"], "price": result["price"],
                    "analysis_price": result["price"],
                    "live_price": quote.get("price") if quote.get("available") else None,
                    "quote_source": quote.get("source"),
                    "quote_age_seconds": quote.get("age_seconds"),
                    "bias": result["bias"]
                })
            except Exception as exc:
                results.append({"market": m, "symbol": s, "signal": "ERROR", "error": str(exc)[:150]})
    results.sort(key=lambda item: item.get("setup_score", 0), reverse=True)
    return {
        "timeframe": timeframe, "results": results, "updated_at": utc_now(),
        "universe": {
            "market": market, "crypto_pairs_available": universe_count,
            "crypto_pairs_meeting_liquidity_filter": eligible_count,
            "crypto_pairs_analyzed": sum(1 for item in results if item.get("market") == "crypto"),
            "ranking_method": ranking_method,
            "note": "اسکنر همه نمادها را تحلیل هم‌زمان نمی‌کند؛ ابتدا کل فهرست را با حجم ۲۴ساعته فیلتر و سپس حداکثر limit نماد را تحلیل می‌کند."
        }
    }


@app.post("/api/ai-synthesis")
async def ai_synthesis(request: Request):
    if not AI_API_KEY and not GEMINI_API_KEY:
        raise HTTPException(503, "برای هوش مصنوعی مولد رایگان، GEMINI_API_KEY را در Render ثبت کن؛ بدون کلید فقط تحلیل الگوریتمی فعال است.")
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(400, "بدنه درخواست JSON معتبر نیست")
    technical = payload.get("technical")
    if isinstance(technical, dict):
        technical = dict(technical)
        technical.pop("chart_candles", None)
        technical.pop("rsi_chart", None)
        advanced = technical.get("advanced_analysis")
        if isinstance(advanced, dict):
            advanced = dict(advanced)
            advanced.pop("rsi_series", None)
            technical["advanced_analysis"] = advanced
        heatmap = technical.get("liquidation_heatmap")
        if isinstance(heatmap, dict):
            heatmap = dict(heatmap)
            heatmap.pop("liquidation_leverage_data", None)
            heatmap.pop("y_axis", None)
            heatmap.pop("price_candlesticks", None)
            heatmap["clusters"] = (heatmap.get("clusters") or [])[:12]
            technical["liquidation_heatmap"] = heatmap
        payload["technical"] = technical
    context = json.dumps(payload, ensure_ascii=False)[:16000]
    prompt = (
        "تو تحلیلگر محتاط بازار هستی. فقط بر اساس داده‌های ورودی تحلیل کن و هیچ عدد یا خبری نساز. "
        "بین داده زنده، داده با تأخیر، تقریب محاسباتی و داده ناموجود تفاوت بگذار. سود قطعی وعده نده. "
        "ساختار چندتایم‌فریمی را با وزن بیشتر به 4h/1d/1w بررسی کن؛ تعارض تایم‌فریم‌ها را پنهان نکن. "
        "ساختار بازار، BOS/CHOCH، sweep، FVG، نواحی Order Block معتبر، حجم، VWAP، Volume Profile، ADX/ATR، RSI/MACD، "
        "مشتقات کریپتو، تأیید مستقل MarginPad در صورت موجود بودن، ریسک تقویم اقتصادی، دفتر سفارش snapshot، COT هفتگی، داده‌های اقتصاد کلان و همبستگی‌ها را جداگانه ارزیابی کن. "
        "COT هفتگی و داده‌های کلان با تأخیرند؛ دفتر سفارش فقط snapshot است؛ Volume Profile و SMC تقریبی‌اند. "
        "ورودی، حدضرر، اهداف، R/R و شرط ابطال را فقط وقتی داده کافی است ارائه کن؛ در غیر این صورت WAIT. "
        "خروجی فارسی و ساختاریافته باشد: خلاصه، عوامل صعودی، عوامل نزولی، تعارض‌ها، رژیم بازار، سناریوی اصلی، "
        "سناریوی جایگزین، شرط ابطال، ریسک‌های رویدادی، کیفیت داده و دلایل عدم معامله. "
        "امتیازها احتمال موفقیت یا نرخ برد نیستند و هیچ احتمال عددی نساز. داده ورودی: " + context
    )
    try:
        if AI_API_KEY:
            openai_model = AI_MODEL if not AI_MODEL.startswith("gemini-") else os.getenv("OPENAI_MODEL", "gpt-4.1-mini")
            body = json.dumps({"model": openai_model, "input": prompt, "max_output_tokens": 1100}).encode("utf-8")
            req = urllib.request.Request("https://api.openai.com/v1/responses", data=body,
                headers={"Authorization": "Bearer " + AI_API_KEY, "Content-Type": "application/json"}, method="POST")
            with urllib.request.urlopen(req, timeout=45) as response:
                data = json.loads(response.read().decode("utf-8"))
            chunks = []
            for item in data.get("output", []):
                if item.get("type") == "message":
                    for part in item.get("content", []):
                        if part.get("type") == "output_text":
                            chunks.append(part.get("text", ""))
            return {"analysis": "\n".join(chunks), "model": data.get("model", openai_model), "provider": "OpenAI", "updated_at": utc_now()}
        model = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")
        gemini_body = json.dumps({"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0.2, "maxOutputTokens": 1100}}).encode("utf-8")
        gemini_url = "https://generativelanguage.googleapis.com/v1beta/models/" + urllib.parse.quote(model, safe="") + ":generateContent?key=" + urllib.parse.quote(GEMINI_API_KEY, safe="")
        req = urllib.request.Request(gemini_url, data=gemini_body, headers={"Content-Type": "application/json"}, method="POST")
        with urllib.request.urlopen(req, timeout=45) as response:
            data = json.loads(response.read().decode("utf-8"))
        chunks = []
        for candidate in data.get("candidates", []):
            for part in (candidate.get("content") or {}).get("parts", []):
                if part.get("text"):
                    chunks.append(part["text"])
        if not chunks:
            raise RuntimeError("Gemini پاسخ متنی برنگرداند")
        return {"analysis": "\n".join(chunks), "model": model, "provider": "Google Gemini", "updated_at": utc_now(), "free_tier_note": "سهمیه رایگان و محدودیت‌های Google AI Studio اعمال می‌شود."}
    except Exception as exc:
        raise HTTPException(502, "درخواست هوش مصنوعی انجام نشد؛ کلید یا سهمیه سرویس را بررسی کن. " + str(exc)[:150])




AI_BRAIN_CACHE = {}
AI_BRAIN_FAILURE_CACHE = {}
AI_BRAIN_INFLIGHT = set()
AI_BRAIN_CACHE_LOCK = threading.Lock()


def _compact_ai_evidence(value, depth=0, list_limit=6, string_limit=320, key_limit=40):
    """Keep decision-relevant evidence while excluding chart/history payloads."""
    if depth > 8:
        return "[عمق داده محدود شد]"
    if isinstance(value, dict):
        omitted = {
            "chart_candles", "rsi_chart", "rsi_series", "chart_markers",
            "liquidation_leverage_data", "price_candlesticks", "y_axis",
            "raw_candles", "candles", "ohlcv", "historical_prices",
            "full_history", "debug", "stack_trace", "html", "svg"
        }
        result = {}
        for key, item in value.items():
            key_text = str(key)
            key_lower = key_text.lower()
            if key_text in omitted:
                continue
            if any(token in key_lower for token in (
                "chart_data", "chart_series", "candle_history", "raw_response",
                "full_payload", "historical_series"
            )):
                continue
            if len(result) >= key_limit:
                break
            result[key_text] = _compact_ai_evidence(
                item, depth + 1, list_limit, string_limit, key_limit
            )
        return result
    if isinstance(value, (list, tuple)):
        items = list(value)
        if len(items) > list_limit:
            items = items[-list_limit:]
        return [
            _compact_ai_evidence(item, depth + 1, list_limit, string_limit, key_limit)
            for item in items
        ]
    if isinstance(value, str):
        return value[:string_limit]
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return str(value)[:string_limit]


@app.post("/api/ai-decision")
async def ai_decision(request: Request):
    """OpenRouter Nemotron is the primary independent analyst; evidence sources are gathered concurrently."""
    if not os.getenv("OPENROUTER_API_KEY", "").strip():
        raise HTTPException(503, "کلید OPENROUTER_API_KEY را در تنظیمات Render ثبت کن.")
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(400, "بدنه درخواست JSON معتبر نیست")
    market = str(payload.get("market", "crypto")).lower()
    symbol = str(payload.get("symbol", "BTCUSDT")).upper()
    timeframe = str(payload.get("timeframe", "15m"))
    if market not in ("crypto", "gold", "silver") or timeframe not in TIMEFRAMES:
        raise HTTPException(400, "بازار یا تایم‌فریم نامعتبر است")
    if market == "crypto" and symbol not in get_binance_spot_symbols():
        raise HTTPException(400, "نماد باید جفت فعال USDT در Binance Spot باشد")
    if market in METALS and symbol != METALS[market]:
        raise HTTPException(400, "نماد فلز نامعتبر است")

    cache_key = (market, symbol, timeframe)
    now = time.time()
    with AI_BRAIN_CACHE_LOCK:
        cached = AI_BRAIN_CACHE.get(cache_key)
        if cached and now - cached["at"] < 60:
            result = dict(cached["result"])
            result["cache_hit"] = True
            return result
        failed_until = AI_BRAIN_FAILURE_CACHE.get(cache_key)
        if failed_until and now < failed_until:
            remaining = max(1, int(failed_until - now))
            raise HTTPException(
                429,
                "درخواست قبلی مدل هوش مصنوعی به محدودیت خورد؛ برای جلوگیری از مصرف دوباره سهمیه، "
                "این نماد موقتاً متوقف شده است. " + str(remaining) + " ثانیه دیگر دوباره امتحان کن."
            )
        if cache_key in AI_BRAIN_INFLIGHT:
            raise HTTPException(409, "تحلیل همین نماد و تایم‌فریم در حال انجام است؛ درخواست را دوباره ارسال نکن.")
        AI_BRAIN_INFLIGHT.add(cache_key)

    request_started = time.perf_counter()

    def run_evidence_task(fn):
        started = time.perf_counter()
        try:
            return fn(), round((time.perf_counter() - started) * 1000)
        except Exception as exc:
            detail = exc.detail if isinstance(exc, HTTPException) else str(exc)[:180]
            return {"available": False, "error": detail}, round((time.perf_counter() - started) * 1000)

    try:
        # These evidence groups are independent. Gather them concurrently so the
        # slowest provider, rather than the sum of provider latencies, sets the wait.
        tasks = {
            "technical": lambda: api_analyze(market=market, symbol=symbol, timeframe=timeframe),
            "mtf": lambda: multi_timeframe(market=market, symbol=symbol),
            "context": lambda: market_context(market),
            "cross_asset": correlations,
            "dominance": dominance if market == "crypto" else lambda: {
                "available": False, "note": "دامیننس فقط برای زمینه بازار کریپتو کاربرد دارد."
            },
            "calendar": economic_calendar
        }
        gathered = {}
        with ThreadPoolExecutor(max_workers=6, thread_name_prefix="ai-evidence") as pool:
            future_map = {pool.submit(run_evidence_task, fn): name for name, fn in tasks.items()}
            for future in as_completed(future_map):
                gathered[future_map[future]] = future.result()

        technical, technical_ms = gathered["technical"]
        mtf, mtf_ms = gathered["mtf"]
        context, context_ms = gathered["context"]
        cross_asset, correlations_ms = gathered["cross_asset"]
        market_dominance, dominance_ms = gathered["dominance"]
        calendar, calendar_ms = gathered["calendar"]

        # The selected technical analysis and six-timeframe analysis are essential.
        if not isinstance(technical, dict) or not technical.get("signal"):
            raise RuntimeError("تحلیل تایم‌فریم انتخابی کامل نشد: " + str(technical.get("error", "داده فنی نامعتبر")))
        if not isinstance(mtf, dict) or not mtf.get("timeframes"):
            raise RuntimeError("تحلیل شش تایم‌فریم کامل نشد: " + str(mtf.get("error", "داده چندتایم‌فریمی نامعتبر")))
        if not isinstance(context, dict):
            context = {"available": False, "error": "داده زمینه بازار نامعتبر است"}
        if not isinstance(cross_asset, dict):
            cross_asset = {"available": False, "error": "داده همبستگی نامعتبر است"}
        if not isinstance(market_dominance, dict):
            market_dominance = {"available": False, "error": "داده دامیننس نامعتبر است"}
        if not isinstance(calendar, dict):
            calendar = {"available": False, "error": "داده تقویم نامعتبر است"}

        raw_evidence = {
            "market": market, "symbol": symbol, "requested_timeframe": timeframe,
            "selected_timeframe_analysis": technical,
            "all_timeframes": mtf,
            "macro_news_cot": context,
            "crypto_dominance": market_dominance,
            "cross_asset_correlations": cross_asset,
            "economic_calendar": calendar,
            "instructions": {
                "price_source": technical.get("live_quote", {}).get("source"),
                "price_timestamp": technical.get("live_quote", {}).get("source_timestamp"),
                "execution_quality": technical.get("execution_quality"),
                "live_trading_enabled": False
            }
        }
        # Compaction only removes redundant transport/chart payloads, not evidence groups.
        evidence = _compact_ai_evidence(raw_evidence)
        encoded = json.dumps(evidence, ensure_ascii=False, separators=(",", ":"), default=str)
        if len(encoded) > 30000:
            evidence = _compact_ai_evidence(
                raw_evidence, list_limit=6, string_limit=220, key_limit=30
            )
            encoded = json.dumps(evidence, ensure_ascii=False, separators=(",", ":"), default=str)
        if len(encoded) > 38000:
            compact_mtf = mtf.get("timeframes", []) if isinstance(mtf, dict) else []
            evidence = {
                "market": market, "symbol": symbol, "requested_timeframe": timeframe,
                "selected_timeframe_analysis": _compact_ai_evidence(
                    technical, list_limit=6, string_limit=180, key_limit=24
                ),
                "all_timeframes": _compact_ai_evidence(
                    compact_mtf, list_limit=6, string_limit=180, key_limit=20
                ),
                "macro_news_cot": _compact_ai_evidence(context, list_limit=3, string_limit=180, key_limit=18),
                "crypto_dominance": _compact_ai_evidence(market_dominance, list_limit=3, string_limit=180, key_limit=18),
                "cross_asset_correlations": _compact_ai_evidence(cross_asset, list_limit=6, string_limit=180, key_limit=18),
                "economic_calendar": _compact_ai_evidence(calendar, list_limit=3, string_limit=180, key_limit=18),
                "instructions": {"live_trading_enabled": False}
            }
            encoded = json.dumps(evidence, ensure_ascii=False, separators=(",", ":"), default=str)
        if len(encoded) > 38000:
            raise RuntimeError("حجم داده حتی پس از خلاصه‌سازی از حد مجاز بیشتر است؛ گزارش فشرده‌سازی لازم است.")

        ai_started = time.perf_counter()
        ai_result = call_openrouter(evidence)
        ai_ms = round((time.perf_counter() - ai_started) * 1000)
        ai_result = validate_decision(
            ai_result,
            live_quote=technical.get("live_quote"),
            execution_quality=technical.get("execution_quality")
        )
        response = {
            "market": market, "symbol": symbol, "timeframe": timeframe,
            "analysis": ai_result,
            "technical_comparison": {
                "signal": technical.get("signal"),
                "bias": technical.get("bias"),
                "setup_score": technical.get("setup_score"),
                "entry": (technical.get("trade_plan") or {}).get("entry"),
                "stop_loss": (technical.get("trade_plan") or {}).get("stop_loss"),
                "targets": (technical.get("trade_plan") or {}).get("targets", []),
                "multi_timeframe_overall": mtf.get("overall"),
                "multi_timeframe_alignment": mtf.get("alignment_percent")
            },
            "data_groups_used": {
                "selected_timeframe_technical": True,
                "six_timeframes": bool(mtf.get("timeframes")),
                "macro_news_cot": bool(context.get("macro") or context.get("news") or context.get("cot")),
                "crypto_dominance": bool(market_dominance.get("available")),
                "cross_asset_correlations": bool(cross_asset.get("available")),
                "economic_calendar": bool(calendar.get("available")),
                "derivatives": bool((technical.get("derivatives") or {}).get("available")),
                "external_screener": bool((technical.get("external_confirmation") or {}).get("available"))
            },
            "performance_ms": {
                "technical": technical_ms, "six_timeframes": mtf_ms,
                "macro_news_cot": context_ms, "correlations": correlations_ms,
                "dominance": dominance_ms, "economic_calendar": calendar_ms,
                "ai_model": ai_ms,
                "total": round((time.perf_counter() - request_started) * 1000)
            },
            "ai_engine": {"architecture": "single-call multi-role panel", "roles": ["technical", "liquidity", "macro", "scenario", "risk"], "independent_model_calls": 1, "quota_optimized": True},
            "provider": ai_result.get("provider", "OpenRouter"),
            "model": ai_result.get("model"),
            "updated_at": utc_now(),
            "free_tier_only": True,
            "paper_trade_created": False,
            "note": "هوش مصنوعی تصمیم تحلیلی مستقل می‌دهد؛ کنترل‌های عددی، کیفیت قیمت و ریسک همچنان اجباری‌اند. این خروجی معامله آزمایشی یا واقعی ایجاد نمی‌کند."
        }
        with AI_BRAIN_CACHE_LOCK:
            AI_BRAIN_CACHE[cache_key] = {"at": time.time(), "result": response}
            AI_BRAIN_FAILURE_CACHE.pop(cache_key, None)
        return response
    except HTTPException:
        raise
    except Exception as exc:
        message = str(exc)
        if "محدودیت درخواست رایگان OpenRouter" in message:
            with AI_BRAIN_CACHE_LOCK:
                AI_BRAIN_FAILURE_CACHE[cache_key] = time.time() + 20
            raise HTTPException(429, "تحلیل مدل هوش مصنوعی فعلاً به محدودیت خورده است: " + message[:600])
        raise HTTPException(502, "تحلیل هوش مصنوعی انجام نشد: " + message[:240])
    finally:
        with AI_BRAIN_CACHE_LOCK:
            AI_BRAIN_INFLIGHT.discard(cache_key)


@app.post("/webhook")
async def webhook(request: Request):
    if not WEBHOOK_TOKEN:
        raise HTTPException(503, "Webhook غیرفعال است؛ ابتدا WEBHOOK_TOKEN را در Render تنظیم کن.")
    try:
        data = await request.json()
    except Exception:
        raise HTTPException(400, "JSON نامعتبر است")
    if not hmac.compare_digest(str(data.get("token", "")), WEBHOOK_TOKEN):
        raise HTTPException(401, "Invalid webhook token")
    with db() as con:
        con.execute("""
        INSERT INTO alerts (created_at, symbol, timeframe, signal, price, message)
        VALUES (?, ?, ?, ?, ?, ?)
        """, (
            utc_now(), str(data.get("symbol", "UNKNOWN"))[:40],
            str(data.get("timeframe", ""))[:12], str(data.get("side", data.get("signal", "")))[:12],
            data.get("price"), json.dumps(data, ensure_ascii=False)[:4000]
        ))
    return {"ok": True}


@app.get("/api/alerts")
def alerts():
    with db() as con:
        rows = con.execute("SELECT * FROM alerts ORDER BY id DESC LIMIT 50").fetchall()
    return [dict(row) for row in rows]


# Background monitor: continues tracking simulated positions while this Render
# process is awake. It never submits live orders.
def _paper_monitor_loop():
    while True:
        try:
            monitor_open_trades(get_live_quote)
        except Exception:
            pass
        time.sleep(max(5, int(os.getenv("PAPER_MONITOR_INTERVAL_SECONDS", "10"))))


_paper_monitor_thread = threading.Thread(
    target=_paper_monitor_loop, name="paper-trading-monitor", daemon=True
)
_paper_monitor_thread.start()



# Dedicated dominance analysis. These candles are built only from observed
# provider snapshots; no synthetic price/volume series or Binance proxy is used.
DOMINANCE_ANALYSIS_TIMEFRAMES = {
    "5m": 300, "15m": 900, "1h": 3600, "4h": 14400, "1d": 86400
}
DOMINANCE_ANALYSIS_ASSETS = {"usdt": "usdt", "btc": "btc", "eth": "eth"}


# CoinMarketCap historical dominance backfill. Uses only published global metrics
# and Tether historical market-cap observations; it never substitutes token prices.
DOMINANCE_CMC_CACHE = {}
DOMINANCE_CMC_CACHE_LOCK = threading.Lock()
DOMINANCE_CMC_CACHE_TTL = 300
DOMINANCE_CMC_INTERVALS = {"5m": "5m", "15m": "15m", "1h": "1h", "4h": "4h", "1d": "daily"}


def _cmc_timestamp(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    except (TypeError, ValueError):
        return None


def _fetch_cmc_dominance_history(timeframe):
    """Return real historical dominance observations from CMC's published snapshots."""
    if not COINMARKETCAP_API_KEY:
        raise RuntimeError(
            "برای دریافت تاریخچه واقعی دامیننس، کلید CoinMarketCap Pro را در Render با نام "
            "COINMARKETCAP_API_KEY ثبت کن. بدون کلید، فقط snapshotهای زنده موجودند."
        )
    interval = DOMINANCE_CMC_INTERVALS.get(timeframe)
    if not interval:
        raise RuntimeError("تایم‌فریم در منبع تاریخی CoinMarketCap پشتیبانی نمی‌شود")
    now = time.time()
    with DOMINANCE_CMC_CACHE_LOCK:
        cached = DOMINANCE_CMC_CACHE.get(timeframe)
        if cached and now - cached["at"] < DOMINANCE_CMC_CACHE_TTL:
            return cached["points"]

    # Keep requests inside common CMC plan windows while obtaining >=60 bars.
    count = 120 if timeframe == "1d" else 180 if timeframe == "4h" else 500
    headers = {
        "Accept": "application/json",
        "X-CMC_PRO_API_KEY": COINMARKETCAP_API_KEY,
        "User-Agent": "SmartMoneyAI/2.4"
    }
    global_params = urllib.parse.urlencode({"count": count, "interval": interval, "convert": "USD"})
    tether_params = urllib.parse.urlencode({
        "id": 825, "count": count, "interval": interval,
        "convert": "USD", "aux": "market_cap,quote_timestamp"
    })
    global_data = fetch_json(
        "https://pro-api.coinmarketcap.com/v1/global-metrics/quotes/historical?" + global_params,
        headers=headers, timeout=25
    )
    tether_data = fetch_json(
        "https://pro-api.coinmarketcap.com/v3/cryptocurrency/quotes/historical?" + tether_params,
        headers=headers, timeout=25
    )
    global_quotes = ((global_data.get("data") or {}).get("quotes") or [])
    tether_obj = (tether_data.get("data") or {}).get("825") or {}
    tether_quotes = tether_obj.get("quotes") or []
    if not global_quotes or not tether_quotes:
        raise RuntimeError("CoinMarketCap تاریخچه کامل بازار یا ارزش بازار تتر را برنگرداند")

    tether_points = []
    for item in tether_quotes:
        stamp = _cmc_timestamp(item.get("timestamp"))
        quote = ((item.get("quote") or {}).get("USD") or {})
        market_cap = _as_float(quote.get("market_cap"))
        if stamp is not None and market_cap is not None and market_cap > 0:
            tether_points.append((stamp, market_cap))
    tether_points.sort(key=lambda item: item[0])
    if not tether_points:
        raise RuntimeError("تاریخچه market cap تتر در پاسخ CoinMarketCap موجود نبود")

    interval_seconds = DOMINANCE_ANALYSIS_TIMEFRAMES[timeframe]
    tolerance = max(90, min(240, interval_seconds * 0.40))
    points = []
    for item in global_quotes:
        stamp = _cmc_timestamp(item.get("timestamp"))
        quote = ((item.get("quote") or {}).get("USD") or {})
        total_cap = _as_float(quote.get("total_market_cap"))
        btc_dom = _as_float(item.get("btc_dominance"))
        eth_dom = _as_float(item.get("eth_dominance"))
        if stamp is None or total_cap is None or total_cap <= 0:
            continue
        nearest = min(tether_points, key=lambda pair: abs(pair[0] - stamp))
        if abs(nearest[0] - stamp) > tolerance:
            continue
        usdt_dom = nearest[1] / total_cap * 100.0
        if not (0 < usdt_dom < 100):
            continue
        points.append({
            "sampled_at": stamp,
            "btc": btc_dom if btc_dom is not None and 0 < btc_dom < 100 else None,
            "eth": eth_dom if eth_dom is not None and 0 < eth_dom < 100 else None,
            "usdt": usdt_dom,
            "total_market_cap": total_cap,
            "usdt_market_cap": nearest[1],
            "source": "CoinMarketCap historical global metrics + Tether market cap"
        })
    points.sort(key=lambda point: point["sampled_at"])
    if len(points) < 60:
        raise RuntimeError(
            "CoinMarketCap در این پلن/بازه فقط " + str(len(points)) +
            " نمونه هم‌زمان معتبر برگرداند؛ حداقل ۶۰ نمونه لازم است."
        )

    # Persist the provider's actual observations so all three indices share one
    # auditable history. Duplicate timestamps are ignored; no interpolation occurs.
    with db() as con:
        for point in points:
            exists = con.execute(
                "SELECT 1 FROM dominance_history WHERE sampled_at = ? AND source = ? LIMIT 1",
                (point["sampled_at"], point["source"])
            ).fetchone()
            if exists:
                continue
            con.execute(
                """INSERT INTO dominance_history
                (sampled_at, source, btc, eth, usdt, total_market_cap, usdt_market_cap, source_updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (point["sampled_at"], point["source"], point["btc"], point["eth"],
                 point["usdt"], point["total_market_cap"], point["usdt_market_cap"],
                 datetime.fromtimestamp(point["sampled_at"], tz=timezone.utc).isoformat())
            )
        con.execute("DELETE FROM dominance_history WHERE sampled_at < ?", (now - 90 * 86400,))

    with DOMINANCE_CMC_CACHE_LOCK:
        DOMINANCE_CMC_CACHE[timeframe] = {"at": now, "points": points}
    return points


def _dominance_candles_from_points(points, asset, interval):
    buckets = {}
    for point in points:
        value = _as_float(point.get(asset))
        if value is None or not (0 < value < 100):
            continue
        stamp = float(point["sampled_at"])
        bucket = int(stamp // interval) * interval
        candle = buckets.get(bucket)
        if candle is None:
            buckets[bucket] = {
                "time": bucket * 1000, "open": value, "high": value,
                "low": value, "close": value, "volume": 0.0
            }
        else:
            candle["high"] = max(candle["high"], value)
            candle["low"] = min(candle["low"], value)
            candle["close"] = value
    return [buckets[key] for key in sorted(buckets)]


def _dominance_candles(asset, timeframe):
    column = DOMINANCE_ANALYSIS_ASSETS.get(str(asset or "").lower())
    interval = DOMINANCE_ANALYSIS_TIMEFRAMES.get(str(timeframe or ""))
    if not column or not interval:
        raise HTTPException(400, "شاخص یا تایم‌فریم دامیننس نامعتبر است")
    if COINMARKETCAP_API_KEY:
        points = _fetch_cmc_dominance_history(timeframe)
        return _dominance_candles_from_points(points, column, interval)
    cutoff = time.time() - 90 * 86400
    with db() as con:
        rows = con.execute(
            "SELECT sampled_at, " + column + " AS value FROM dominance_history "
            "WHERE sampled_at >= ? AND " + column + " IS NOT NULL ORDER BY sampled_at",
            (cutoff,)
        ).fetchall()
    points = [
        {"sampled_at": float(row["sampled_at"]), column: _as_float(row["value"])}
        for row in rows
    ]
    return _dominance_candles_from_points(points, column, interval)


def _run_dominance_technical(asset, timeframe):
    try:
        candles = _dominance_candles(asset, timeframe)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(502, "دریافت تاریخچه واقعی دامیننس ناموفق بود: " + str(exc)[:260])
    closed = completed_candles(candles, timeframe)
    if len(closed) < 60:
        raise HTTPException(
            409,
            "برای تحلیل معتبر حداقل ۶۰ کندل بسته‌شده لازم است. "
            + "داده فعلی: " + str(len(closed)) + " کندل از " + str(len(candles))
            + (". تاریخچه دامیننس به‌تدریج از زمان فعال‌شدن جمع‌آوری می‌شود؛ "
               "برای backfill تاریخچه، COINMARKETCAP_API_KEY معتبر لازم است. "
               if not COINMARKETCAP_API_KEY else
               ". منبع تاریخی کمتر از ۶۰ نمونه هم‌زمان معتبر برگردانده است؛ "
               "پلن API یا بازهٔ درخواستی را بررسی کن. ")
            + "هیچ کندل یا حجم ساختگی جایگزین نخواهد شد."
        )
    result = analyze(candles, "crypto", asset.upper() + ".D", timeframe)
    result["instrument_type"] = "market_dominance_index"
    result["candle_source"] = (
        "CoinMarketCap historical global metrics + Tether market-cap snapshots aggregated into dominance OHLC"
        if COINMARKETCAP_API_KEY else
        "Observed JustScreener dominance snapshots aggregated into OHLC"
    )
    result["volume_note"] = "حجم معاملاتی برای دامیننس از این منبع ارائه نشده؛ حجم صفر نگه داشته شده و معیارهای حجمی سیگنال‌ساز نیستند."
    result["history_samples"] = len(candles)
    result["closed_candles"] = len(closed)
    result["history_window_days"] = 90
    return result


@app.get("/api/dominance/analysis")
def dominance_technical_analysis(asset: str = "usdt", timeframe: str = "15m"):
    # Refresh the selected provider and persist a genuine observation when due.
    current = dominance()
    result = _run_dominance_technical(asset, timeframe)
    return {
        "asset": asset.upper() + ".D", "timeframe": timeframe,
        "analysis": result, "current_dominance": current.get(asset.lower()),
        "source": current.get("source"), "updated_at": utc_now(),
        "note": "این تحلیل جهت و ساختار شاخص دامیننس را بررسی می‌کند؛ سیگنال خرید/فروش یک دارایی قابل معامله نیست."
    }


@app.get("/api/dominance/multi-timeframe")
def dominance_multi_timeframe(asset: str = "usdt"):
    if str(asset or "").lower() not in DOMINANCE_ANALYSIS_ASSETS:
        raise HTTPException(400, "شاخص دامیننس نامعتبر است")
    current = dominance()
    timeframes = ("5m", "15m", "1h", "4h", "1d")
    weights = {"5m": 1, "15m": 1, "1h": 2, "4h": 3, "1d": 4}
    results = []
    weighted = 0.0
    total_weight = 0
    for timeframe in timeframes:
        try:
            analysis = _run_dominance_technical(asset, timeframe)
            signal = analysis.get("signal", "WAIT")
            bias = analysis.get("bias", "neutral")
            score = int(analysis.get("setup_score") or 0)
            results.append({
                "timeframe": timeframe, "available": True, "signal": signal,
                "bias": bias, "setup_score": score,
                "market_structure": analysis.get("market_structure"),
                "rsi": analysis.get("rsi"), "bos": analysis.get("bos"),
                "choch": analysis.get("choch"),
                "liquidity_sweep": analysis.get("liquidity_sweep"),
                "candles": analysis.get("closed_candles")
            })
            direction = 1 if signal == "BUY" else -1 if signal == "SELL" else 0
            weighted += direction * weights[timeframe] * max(1, score)
            total_weight += weights[timeframe] * 100
        except HTTPException as exc:
            results.append({
                "timeframe": timeframe, "available": False,
                "signal": "WAIT", "reason": str(exc.detail)
            })
    score = round(weighted / total_weight * 100, 1) if total_weight else 0
    available = [item for item in results if item.get("available")]
    if not available:
        overall = "insufficient_history"
    elif score >= 12:
        overall = "bullish_dominance"
    elif score <= -12:
        overall = "bearish_dominance"
    else:
        overall = "mixed_or_neutral"
    return {
        "asset": asset.upper() + ".D", "overall": overall,
        "weighted_score": score, "available_timeframes": len(available),
        "timeframes": results, "current_dominance": current.get(asset.lower()),
        "source": current.get("source"),
        "note": "BUY یعنی افزایش دامیننس شاخص و SELL یعنی کاهش آن؛ این‌ها سیگنال معامله روی خود شاخص نیستند. تایم‌فریم فاقد ۶۰ کندل بسته‌شده عمداً حذف نمی‌شود و با علت عدم دسترسی نمایش داده می‌شود."
    }


@app.post("/api/dominance/ai-decision")
async def dominance_ai_decision(request: Request):
    if not os.getenv("OPENROUTER_API_KEY", "").strip():
        raise HTTPException(503, "کلید OPENROUTER_API_KEY برای تحلیل مستقل هوش مصنوعی در تنظیمات Render موجود نیست.")
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(400, "بدنه درخواست JSON معتبر نیست")
    asset = str(payload.get("asset", "usdt")).lower()
    timeframe = str(payload.get("timeframe", "15m"))
    if asset not in DOMINANCE_ANALYSIS_ASSETS or timeframe not in DOMINANCE_ANALYSIS_TIMEFRAMES:
        raise HTTPException(400, "شاخص یا تایم‌فریم دامیننس نامعتبر است")
    current = dominance()
    technical = _run_dominance_technical(asset, timeframe)
    mtf = dominance_multi_timeframe(asset)
    evidence = {
        "market": "crypto_market_dominance_index",
        "symbol": asset.upper() + ".D (شاخص درصد سهم ارزش بازار؛ دارایی قابل معامله نیست)",
        "requested_timeframe": timeframe,
        "selected_timeframe_analysis": technical,
        "all_timeframes": mtf,
        "crypto_dominance": current,
        "instructions": {
            "task": "تحلیل مستقل روند و ساختار شاخص دامیننس، نه ارائه معامله روی شاخص",
            "decision_semantics": "BUY یعنی احتمال افزایش دامیننس؛ SELL یعنی احتمال کاهش دامیننس؛ WAIT یعنی شواهد ناکافی یا متناقض",
            "do_not_invent": "فقط از کندل‌ها و نمونه‌های موجود استفاده کن؛ داده حجمی، مشتقات یا جریان سفارش برای شاخص موجود نیست",
            "risk": "افزایش USDT.D می‌تواند از رشد ارزش بازار تتر یا افت مخرج کل بازار ناشی شود؛ به‌تنهایی ورود پول را ثابت نمی‌کند",
            "no_trade_plan": "برای این شاخص ورود، حد ضرر، اهداف معاملاتی یا اندازه پوزیشن صادر نکن؛ جهت، ساختار، سطوح درصدی و سناریوهای شرطی را توضیح بده"
        }
    }
    try:
        result = call_openrouter(evidence)
    except Exception as exc:
        raise HTTPException(502, "تحلیل مستقل هوش مصنوعی انجام نشد: " + str(exc)[:240])
    return {
        "asset": asset.upper() + ".D", "timeframe": timeframe,
        "analysis": result,
        "technical_comparison": {
            "signal": technical.get("signal"), "bias": technical.get("bias"),
            "setup_score": technical.get("setup_score"),
            "multi_timeframe_overall": mtf.get("overall"),
            "multi_timeframe_alignment": mtf.get("weighted_score")
        },
        "data_quality": {
            "source": current.get("source"),
            "closed_candles": technical.get("closed_candles"),
            "volume_available": False,
            "note": (
                "تاریخچه از داده‌های تاریخی CoinMarketCap ساخته شده است؛ USDT.D از market cap تتر تقسیم بر کل market cap محاسبه شده و داده حجمی شاخص موجود نیست."
                if COINMARKETCAP_API_KEY else
                "تاریخچه از snapshotهای واقعی JustScreener ساخته شده است؛ برای backfill تاریخی، کلید CoinMarketCap Pro لازم است."
            )
        },
        "updated_at": utc_now(),
        "paper_trade_created": False, "live_trading": False
    }


# Dedicated high-selectivity opportunity scanner (analysis only; no trade creation).
from .opportunities import router as opportunities_router
app.include_router(opportunities_router)
