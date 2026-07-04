"""
=============================================================================
 ECONOMIC NEWS BACKEND  —  main.py
=============================================================================
Fetches economic-calendar data from external providers (Financial Modeling
Prep primary, MarketAux as a supplementary news/sentiment source), normalizes
it into one internal schema, stores it in SQLite, and exposes it as:

  1) JSON            -> for your own dashboards / apps
  2) Plain-text CSV   -> for pasting straight into the TradingView Pine Script
                         "Economic Calendar Data" input (this is the bridge,
                         since TradingView cannot pull this automatically —
                         see README_DEPLOYMENT.md for why).
  3) Optional push notifications (Telegram / Discord) for high-impact events,
                         which is the only "webhook-style" alert that can
                         genuinely be delivered automatically, since Pine
                         Script itself cannot receive webhooks.

Run locally:
    pip install -r requirements.txt
    uvicorn main:app --reload --port 8000

Environment variables (see .env.example):
    FMP_API_KEY            Financial Modeling Prep API key
    MARKETAUX_API_KEY      MarketAux API key (optional)
    TELEGRAM_BOT_TOKEN     Telegram bot token (optional)
    TELEGRAM_CHAT_ID       Telegram chat id (optional)
    DISCORD_WEBHOOK_URL    Discord webhook URL (optional)
    REFRESH_MINUTES        How often to refresh the calendar (default 15)
    DB_PATH                SQLite file path (default ./data/calendar.db)
=============================================================================
"""

import os
import time
import sqlite3
import logging
import threading
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict, Any

import httpx
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from apscheduler.schedulers.background import BackgroundScheduler
from dotenv import load_dotenv

load_dotenv()

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------
FMP_API_KEY = os.getenv("FMP_API_KEY", "")
MARKETAUX_API_KEY = os.getenv("MARKETAUX_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
DISCORD_WEBHOOK_URL = os.getenv("DISCORD_WEBHOOK_URL", "")
REFRESH_MINUTES = int(os.getenv("REFRESH_MINUTES", "15"))
DB_PATH = os.getenv("DB_PATH", "./data/calendar.db")
NOTIFY_MINUTES_BEFORE = [60, 30, 15, 5]  # backend-side notification offsets

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger("econ-news-backend")

os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)

# --------------------------------------------------------------------------
# Database
# --------------------------------------------------------------------------
def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_conn()
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS events (
            id              TEXT PRIMARY KEY,   -- stable hash of source+time+event
            event_time_ms   INTEGER NOT NULL,   -- epoch milliseconds (UTC)
            currency        TEXT NOT NULL,      -- e.g. USD, EUR, XAU, BTC
            impact          TEXT NOT NULL,      -- HIGH / MEDIUM / LOW
            title           TEXT NOT NULL,      -- e.g. "CPI y/y"
            forecast        TEXT,
            previous        TEXT,
            actual          TEXT,
            direction       TEXT,               -- Bullish / Bearish / Neutral (heuristic)
            bias            TEXT,               -- Buy Bias / Sell Bias / Wait (heuristic)
            source          TEXT,
            notified_60     INTEGER DEFAULT 0,
            notified_30     INTEGER DEFAULT 0,
            notified_15     INTEGER DEFAULT 0,
            notified_5      INTEGER DEFAULT 0,
            updated_at      INTEGER
        )
        """
    )
    conn.commit()
    conn.close()


# --------------------------------------------------------------------------
# Normalization helpers
# --------------------------------------------------------------------------
# Map country name / ISO -> currency code we use internally
COUNTRY_TO_CCY = {
    "united states": "USD", "us": "USD", "usa": "USD",
    "euro area": "EUR", "eurozone": "EUR", "european union": "EUR", "germany": "EUR",
    "france": "EUR", "italy": "EUR", "spain": "EUR",
    "united kingdom": "GBP", "uk": "GBP",
    "japan": "JPY", "australia": "AUD", "new zealand": "NZD",
    "canada": "CAD", "switzerland": "CHF", "china": "CNY",
}

HIGH_IMPACT_KEYWORDS = [
    "interest rate", "rate decision", "cpi", "nfp", "non-farm", "nonfarm",
    "gdp", "fomc", "employment change", "unemployment rate", "ppi",
]
MEDIUM_IMPACT_KEYWORDS = ["pmi", "retail sales", "trade balance", "ism", "consumer confidence"]


def normalize_impact(raw: Optional[str], title: str) -> str:
    """FMP's own 'impact' field is inconsistent across plans, so we
    cross-check it against known high/medium-impact event name keywords."""
    raw = (raw or "").strip().lower()
    t = title.lower()
    if any(k in t for k in HIGH_IMPACT_KEYWORDS):
        return "HIGH"
    if raw in ("high",):
        return "HIGH"
    if any(k in t for k in MEDIUM_IMPACT_KEYWORDS):
        return "MEDIUM"
    if raw in ("medium", "moderate"):
        return "MEDIUM"
    return "LOW"


def guess_direction_and_bias(forecast: Any, previous: Any, title: str) -> (str, str):
    """
    Pre-release heuristic only (actual real direction is unknowable before
    release). Compares forecast vs previous where both are numeric; falls
    back to Neutral/Wait. Once 'actual' is published, call
    refine_after_release() to override with a real forecast-vs-actual read.
    """
    try:
        f = float(str(forecast).replace("%", "").replace(",", ""))
        p = float(str(previous).replace("%", "").replace(",", ""))
        if f > p:
            return "Bullish", "Buy Bias"
        elif f < p:
            return "Bearish", "Sell Bias"
        else:
            return "Neutral", "Wait"
    except (TypeError, ValueError):
        return "Neutral", "Wait"


def refine_after_release(actual: Any, forecast: Any, title: str) -> (str, str):
    """Once actual data is out, a beat/miss vs forecast is a much stronger
    (though still not certain) directional read than the pre-release guess."""
    try:
        a = float(str(actual).replace("%", "").replace(",", ""))
        f = float(str(forecast).replace("%", "").replace(",", ""))
        if a > f:
            return "Bullish", "Buy Bias"
        elif a < f:
            return "Bearish", "Sell Bias"
        else:
            return "Neutral", "Wait"
    except (TypeError, ValueError):
        return "Neutral", "Wait"


def to_epoch_ms(date_str: str) -> Optional[int]:
    """FMP timestamps are typically 'YYYY-MM-DD HH:MM:SS' in UTC. Adjust the
    format string here if the API you're using differs."""
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%fZ"):
        try:
            dt = datetime.strptime(date_str, fmt).replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return None


def make_id(event_time_ms: int, currency: str, title: str) -> str:
    return f"{event_time_ms}_{currency}_{title}"[:200]


# --------------------------------------------------------------------------
# Provider: Financial Modeling Prep  (primary economic calendar source)
# --------------------------------------------------------------------------
def fetch_fmp_calendar(days_ahead: int = 10) -> List[Dict[str, Any]]:
    """
    NOTE: FMP has migrated some endpoints to a new '/stable/' namespace over
    time. This function tries the legacy v3 endpoint first and falls back
    to the stable endpoint. ALWAYS verify current field names against
    https://site.financialmodelingprep.com/developer/docs before relying on
    this in production — provider schemas change.
    """
    if not FMP_API_KEY:
        log.warning("FMP_API_KEY not set — skipping FMP fetch")
        return []

    date_from = datetime.utcnow().date().isoformat()
    date_to = (datetime.utcnow() + timedelta(days=days_ahead)).date().isoformat()

    urls = [
        f"https://financialmodelingprep.com/api/v3/economic_calendar?from={date_from}&to={date_to}&apikey={FMP_API_KEY}",
        f"https://financialmodelingprep.com/stable/economic-calendar?from={date_from}&to={date_to}&apikey={FMP_API_KEY}",
    ]

    for url in urls:
        try:
            resp = httpx.get(url, timeout=20)
            if resp.status_code != 200:
                continue
            data = resp.json()
            if isinstance(data, list) and data:
                return data
        except Exception as e:
            log.warning(f"FMP fetch failed for {url}: {e}")
            continue

    log.error("All FMP economic-calendar endpoints failed or returned empty")
    return []


def normalize_fmp_events(raw_events: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    normalized = []
    for ev in raw_events:
        # Field names are defensive-mapped since FMP has used slightly
        # different keys across API versions.
        date_str = ev.get("date") or ev.get("eventDate") or ""
        title = (ev.get("event") or ev.get("title") or "").strip()
        country = (ev.get("country") or "").strip().lower()
        currency_raw = (ev.get("currency") or "").strip().upper()
        impact_raw = ev.get("impact")
        forecast = ev.get("estimate", ev.get("forecast"))
        previous = ev.get("previous")
        actual = ev.get("actual")

        if not date_str or not title:
            continue

        event_time_ms = to_epoch_ms(date_str)
        if event_time_ms is None:
            continue

        currency = currency_raw or COUNTRY_TO_CCY.get(country, "")
        if not currency:
            continue

        impact = normalize_impact(impact_raw, title)

        if actual not in (None, ""):
            direction, bias = refine_after_release(actual, forecast, title)
        else:
            direction, bias = guess_direction_and_bias(forecast, previous, title)

        normalized.append({
            "id": make_id(event_time_ms, currency, title),
            "event_time_ms": event_time_ms,
            "currency": currency,
            "impact": impact,
            "title": title,
            "forecast": "" if forecast is None else str(forecast),
            "previous": "" if previous is None else str(previous),
            "actual": "" if actual is None else str(actual),
            "direction": direction,
            "bias": bias,
            "source": "FMP",
        })
    return normalized


# --------------------------------------------------------------------------
# Storage
# --------------------------------------------------------------------------
def upsert_events(events: List[Dict[str, Any]]):
    if not events:
        return
    conn = get_conn()
    now = int(time.time())
    for ev in events:
        conn.execute(
            """
            INSERT INTO events (id, event_time_ms, currency, impact, title,
                                 forecast, previous, actual, direction, bias,
                                 source, updated_at)
            VALUES (:id, :event_time_ms, :currency, :impact, :title,
                    :forecast, :previous, :actual, :direction, :bias,
                    :source, :updated_at)
            ON CONFLICT(id) DO UPDATE SET
                impact=excluded.impact,
                forecast=excluded.forecast,
                previous=excluded.previous,
                actual=excluded.actual,
                direction=excluded.direction,
                bias=excluded.bias,
                updated_at=excluded.updated_at
            """,
            {**ev, "updated_at": now},
        )
    conn.commit()
    conn.close()
    log.info(f"Upserted {len(events)} events")


def query_events(hours_ahead: int = 72, hours_back: int = 6,
                  currencies: Optional[List[str]] = None,
                  impacts: Optional[List[str]] = None) -> List[sqlite3.Row]:
    conn = get_conn()
    now_ms = int(time.time() * 1000)
    lo = now_ms - hours_back * 3600_000
    hi = now_ms + hours_ahead * 3600_000
    sql = "SELECT * FROM events WHERE event_time_ms BETWEEN ? AND ?"
    params: List[Any] = [lo, hi]
    if currencies:
        placeholders = ",".join("?" for _ in currencies)
        sql += f" AND currency IN ({placeholders})"
        params += currencies
    if impacts:
        placeholders = ",".join("?" for _ in impacts)
        sql += f" AND impact IN ({placeholders})"
        params += impacts
    sql += " ORDER BY event_time_ms ASC"
    rows = conn.execute(sql, params).fetchall()
    conn.close()
    return rows


# --------------------------------------------------------------------------
# Symbol -> relevant currency mapping (mirrors the Pine Script logic so the
# /calendar/pinescript endpoint can pre-filter server-side too)
# --------------------------------------------------------------------------
INDEX_CCY_MAP = {
    "US30": "USD", "US100": "USD", "NAS100": "USD", "SPX500": "USD", "US500": "USD",
    "UK100": "GBP", "DE30": "EUR", "DE40": "EUR", "GER40": "EUR",
    "JPN225": "JPY", "AUS200": "AUD", "FRA40": "EUR",
}


def relevant_currencies_for_symbol(symbol: str) -> List[str]:
    s = symbol.upper()
    if "XAU" in s or "GOLD" in s:
        return ["XAU", "USD"]
    if "XAG" in s or "SILVER" in s:
        return ["XAG", "USD"]
    for idx, ccy in INDEX_CCY_MAP.items():
        if idx in s:
            return [ccy]
    if "BTC" in s or "ETH" in s or s.endswith("USDT"):
        return [s[:3], "USD"]
    # Generic 6-letter FX pair, e.g. EURUSD -> EUR, USD
    if len(s) >= 6:
        return [s[0:3], s[3:6]]
    return ["USD"]


# --------------------------------------------------------------------------
# Backend-side push notifications (Telegram / Discord)
# This is the ONLY genuinely "live-pushed" alert path in this whole system,
# because it doesn't depend on TradingView receiving anything.
# --------------------------------------------------------------------------
def send_telegram(message: str):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return
    try:
        httpx.post(
            f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": message, "parse_mode": "HTML"},
            timeout=10,
        )
    except Exception as e:
        log.warning(f"Telegram send failed: {e}")


def send_discord(message: str):
    if not DISCORD_WEBHOOK_URL:
        return
    try:
        httpx.post(DISCORD_WEBHOOK_URL, json={"content": message}, timeout=10)
    except Exception as e:
        log.warning(f"Discord send failed: {e}")


def check_and_notify():
    """Scans upcoming HIGH/MEDIUM impact events and fires a notification
    exactly once per offset (60/30/15/5 minutes before)."""
    conn = get_conn()
    now_ms = int(time.time() * 1000)
    rows = conn.execute(
        """SELECT * FROM events
           WHERE event_time_ms > ? AND event_time_ms < ?
           AND impact IN ('HIGH','MEDIUM')""",
        (now_ms, now_ms + 65 * 60_000),
    ).fetchall()

    for row in rows:
        minutes_left = (row["event_time_ms"] - now_ms) / 60000.0
        for offset in NOTIFY_MINUTES_BEFORE:
            col = f"notified_{offset}"
            if row[col] == 0 and offset - 1 <= minutes_left <= offset:
                icon = "🔴" if row["impact"] == "HIGH" else "🟠"
                msg = (f"{icon} {row['impact']} IMPACT — {row['currency']} "
                       f"{row['title']}\n{offset} minutes remaining\n"
                       f"Forecast: {row['forecast']}  Previous: {row['previous']}")
                send_telegram(msg)
                send_discord(msg)
                conn.execute(f"UPDATE events SET {col}=1 WHERE id=?", (row["id"],))
                conn.commit()
    conn.close()


# --------------------------------------------------------------------------
# Scheduler
# --------------------------------------------------------------------------
def refresh_calendar_job():
    log.info("Refreshing economic calendar...")
    raw = fetch_fmp_calendar(days_ahead=10)
    normalized = normalize_fmp_events(raw)
    upsert_events(normalized)


def notify_job():
    check_and_notify()


scheduler = BackgroundScheduler()
scheduler.add_job(refresh_calendar_job, "interval", minutes=REFRESH_MINUTES, next_run_time=datetime.now())
scheduler.add_job(notify_job, "interval", minutes=1)

# --------------------------------------------------------------------------
# FastAPI app
# --------------------------------------------------------------------------
app = FastAPI(title="Economic News Backend", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.on_event("startup")
def startup():
    init_db()
    scheduler.start()
    log.info("Backend started, scheduler running.")


@app.get("/health")
def health():
    return {"status": "ok", "time": datetime.utcnow().isoformat()}


@app.get("/calendar")
def get_calendar(
    symbol: Optional[str] = Query(None, description="e.g. XAUUSD, EURUSD, US30, BTCUSD"),
    impact: Optional[str] = Query("HIGH,MEDIUM", description="Comma list: HIGH,MEDIUM,LOW"),
    hours_ahead: int = Query(72, ge=1, le=336),
    hours_back: int = Query(6, ge=0, le=48),
):
    impacts = [i.strip().upper() for i in impact.split(",")] if impact else None
    currencies = relevant_currencies_for_symbol(symbol) if symbol else None
    rows = query_events(hours_ahead, hours_back, currencies, impacts)
    return {"count": len(rows), "events": [dict(r) for r in rows]}


@app.get("/calendar/pinescript", response_class=None)
def get_calendar_pinescript(
    symbol: Optional[str] = Query(None, description="Chart symbol, e.g. XAUUSD"),
    impact: Optional[str] = Query("HIGH,MEDIUM"),
    hours_ahead: int = Query(72, ge=1, le=336),
    hours_back: int = Query(48, ge=0, le=336, description="How much recent history to include so past markers still show on chart"),
):
    """
    Returns a plain-text block, one event per line, in the exact format the
    Pine Script indicator expects:

        epochMillis;CCY;IMPACT;TITLE;FORECAST;PREVIOUS;DIRECTION;BIAS

    Copy the whole response body and paste it into the indicator's
    'Economic Calendar Data' input box in TradingView.
    """
    impacts = [i.strip().upper() for i in impact.split(",")] if impact else None
    currencies = relevant_currencies_for_symbol(symbol) if symbol else None
    rows = query_events(hours_ahead, hours_back, currencies, impacts)

    lines = []
    for r in rows:
        title = r["title"].replace(";", ",").replace("\n", " ")
        lines.append(
            f"{r['event_time_ms']};{r['currency']};{r['impact']};{title};"
            f"{r['forecast']};{r['previous']};{r['direction']};{r['bias']}"
        )
    from fastapi.responses import PlainTextResponse
    return PlainTextResponse("\n".join(lines) if lines else "")


@app.post("/notify/test")
def notify_test():
    send_telegram("✅ Test notification from Economic News Backend")
    send_discord("✅ Test notification from Economic News Backend")
    return {"status": "sent"}


@app.post("/refresh")
def manual_refresh():
    """Manually trigger a calendar refresh (useful right after deploy)."""
    refresh_calendar_job()
    return {"status": "refreshed"}


@app.post("/webhook/tradingview")
async def tradingview_webhook(payload: Dict[str, Any]):
    """
    Optional inbound endpoint. TradingView alerts (fired from the Pine
    Script's alert() calls) can be configured to POST their JSON message
    here. This does NOT feed data back into the indicator — TradingView
    indicators cannot receive webhooks — but it lets you log/relay
    TradingView-side alert firings to Telegram/Discord/your own systems,
    giving you a closed loop for monitoring purposes.
    """
    msg = payload.get("message") or str(payload)
    log.info(f"Received TradingView webhook: {msg}")
    send_telegram(f"📩 TradingView alert: {msg}")
    send_discord(f"📩 TradingView alert: {msg}")
    return {"status": "received"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
