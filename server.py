#!/usr/bin/env python3
"""Meridian — rank technology and biotech/pharma stocks on peer indicators.

Run: python3 server.py
Then open http://127.0.0.1:4173

Quotes come from Nasdaq. "Top 10" is the highest composite peer score
inside each curated universe, not a buy recommendation. Each pillar is a
percentile versus the other names in that universe (0 = weakest, 100 = strongest).
Missing pillars are dropped and the remaining weights are rescaled. A name needs
at least four pillars before it can lead the composite board.
"""

import http.cookiejar
import json
import os
import shutil
import socket
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.abspath(__file__))
STATIC = os.path.join(ROOT, "static")
DOCS = os.path.join(ROOT, "docs")
CACHE_PATH = os.path.join(ROOT, "cache", "board.json")
CACHE_VERSION = 5
CACHE_TTL = 15 * 60
HOST = "0.0.0.0"
PORT = 4173
WORKERS = 8
PACE_SECONDS = 0.05
PACE_LOCK = threading.Lock()
PACE_NEXT = [0.0]

UA = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    )
}

AI = [
    "NVDA", "SPCX", "ANT", "MSFT", "GOOG", "AMZN", "META",
    "AAPL", "ORCL", "AMD", "CSCO", "TSLA",
]

PHARMA = [
    "LLY", "JNJ", "ABBV", "MRK", "RHHBY", "NVS",
    "AZN", "AMGN", "GILD", "NVO", "PFE",
]

UNIVERSES = {
    "pharma": {
        "title": "Pharma",
        "kicker": "Pharma",
        "blurb": "Your pharma names, scored against each other.",
        "symbols": PHARMA,
    },
    "ai": {
        "title": "AI Tech",
        "kicker": "AI Tech",
        "blurb": "Your AI tech names, scored against each other.",
        "symbols": AI,
    },
}

WEIGHTS = {
    "momentum": 0.24,
    "trend": 0.14,
    "growth": 0.18,
    "quality": 0.16,
    "valuation": 0.16,
    "street": 0.12,
}

PILLARS = [
    {
        "id": "momentum",
        "label": "Momentum",
        "weight": WEIGHTS["momentum"],
        "summary": "Price return over one, three, six, and twelve months.",
    },
    {
        "id": "trend",
        "label": "Trend",
        "weight": WEIGHTS["trend"],
        "summary": "Distance above the 50-day and 200-day averages, and where the price sits in its 52-week range.",
    },
    {
        "id": "growth",
        "label": "Growth",
        "weight": WEIGHTS["growth"],
        "summary": "Trailing revenue growth, trailing earnings growth, and the Street's earnings growth for next year.",
    },
    {
        "id": "quality",
        "label": "Quality",
        "weight": WEIGHTS["quality"],
        "summary": "Gross margin, operating margin, profit margin, and return on equity.",
    },
    {
        "id": "valuation",
        "label": "Valuation",
        "weight": WEIGHTS["valuation"],
        "summary": "Forward P/E, PEG, and price-to-sales. Cheaper is stronger. Negative earnings do not count as cheap.",
    },
    {
        "id": "street",
        "label": "Street",
        "weight": WEIGHTS["street"],
        "summary": "Analyst rating and upside from the price to the mean target. Thin coverage is left out of the score.",
    },
]

# Scored fields. higher=False means a smaller raw number ranks as stronger.
FIELDS = [
    {"key": "ret_1m", "label": "1-month return", "format": "pct", "pillar": "momentum", "higher": True},
    {"key": "ret_3m", "label": "3-month return", "format": "pct", "pillar": "momentum", "higher": True},
    {"key": "ret_6m", "label": "6-month return", "format": "pct", "pillar": "momentum", "higher": True},
    {"key": "ret_1y", "label": "12-month return", "format": "pct", "pillar": "momentum", "higher": True},
    {"key": "above_50", "label": "Vs 50-day average", "format": "pct", "pillar": "trend", "higher": True},
    {"key": "above_200", "label": "Vs 200-day average", "format": "pct", "pillar": "trend", "higher": True},
    {"key": "range_pos", "label": "Position in 52-week range", "format": "share", "pillar": "trend", "higher": True},
    {"key": "revenue_growth", "label": "Revenue growth", "format": "pct", "pillar": "growth", "higher": True},
    {"key": "earnings_growth", "label": "Earnings growth", "format": "pct", "pillar": "growth", "higher": True},
    {"key": "fwd_earnings_growth", "label": "Next-year earnings growth", "format": "pct", "pillar": "growth", "higher": True},
    {"key": "gross_margin", "label": "Gross margin", "format": "pct", "pillar": "quality", "higher": True},
    {"key": "operating_margin", "label": "Operating margin", "format": "pct", "pillar": "quality", "higher": True},
    {"key": "profit_margin", "label": "Profit margin", "format": "pct", "pillar": "quality", "higher": True},
    {"key": "roe", "label": "Return on equity", "format": "pct", "pillar": "quality", "higher": True},
    {"key": "forward_pe", "label": "Forward P/E", "format": "multiple", "pillar": "valuation", "higher": False, "hint": "Lower is stronger"},
    {"key": "peg", "label": "PEG ratio", "format": "multiple", "pillar": "valuation", "higher": False, "hint": "Lower is stronger"},
    {"key": "price_to_sales", "label": "Price / sales", "format": "multiple", "pillar": "valuation", "higher": False, "hint": "Lower is stronger"},
    {"key": "earnings_positive", "label": "Positive forward earnings", "format": "yesno", "pillar": "valuation", "higher": True, "prescaled": True},
    {"key": "recommendation_mean", "label": "Analyst score", "format": "num", "pillar": "street", "higher": False, "hint": "1 is a strong buy, 5 is a strong sell"},
    {"key": "target_upside", "label": "Upside to mean target", "format": "pct", "pillar": "street", "higher": True},
]

CONTEXT_FIELDS = [
    {"key": "trailing_pe", "label": "Trailing P/E", "format": "multiple"},
    {"key": "beta", "label": "Beta vs S&P 500", "format": "num"},
    {"key": "rel_volume", "label": "Volume vs average", "format": "multiple"},
    {"key": "dividend_yield", "label": "Dividend yield", "format": "pct"},
    {"key": "analysts", "label": "Analysts covering", "format": "int"},
    {"key": "buy_ratio", "label": "Buy or strong buy", "format": "share"},
]

LOCK = threading.Lock()
STATE = {
    "status": "idle",
    "progress": 0,
    "total": len(AI) + len(PHARMA),
    "message": "",
    "updated_at": None,
    "error": None,
    "payload": None,
}


def raw(node, *path):
    cur = node
    for key in path:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(key)
    if isinstance(cur, dict):
        if "raw" in cur and isinstance(cur["raw"], (int, float)):
            return float(cur["raw"])
        return None
    if isinstance(cur, (int, float)) and not isinstance(cur, bool):
        return float(cur)
    return None


def clamp(value, lo, hi):
    if value is None:
        return None
    return max(lo, min(hi, value))


def ranks(pairs, higher=True):
    """Mid-rank percentile. 100 is strongest. None stays None."""
    out = {symbol: None for symbol, _ in pairs}
    valid = [(symbol, value) for symbol, value in pairs if isinstance(value, (int, float))]
    count = len(valid)
    if count == 0:
        return out
    if count == 1:
        out[valid[0][0]] = 50.0
        return out
    ordered = sorted(valid, key=lambda item: item[1])
    index = 0
    while index < count:
        end = index
        while end + 1 < count and ordered[end + 1][1] == ordered[index][1]:
            end += 1
        midpoint = (index + end) / 2
        score = midpoint / (count - 1) * 100
        if not higher:
            score = 100 - score
        for cursor in range(index, end + 1):
            out[ordered[cursor][0]] = round(score, 2)
        index = end + 1
    return out


def short_err(exc):
    text = str(exc)
    lowered = text.lower()
    if "404" in text or "not found" in lowered:
        return "quote not found"
    if "401" in text or "unauthorized" in lowered:
        return "quote blocked"
    if "timed out" in lowered or "timeout" in lowered:
        return "timed out"
    if "429" in text:
        return "rate limited"
    return "unavailable"


NASDAQ_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.nasdaq.com",
    "Referer": "https://www.nasdaq.com/",
}


class Nasdaq:
    def get(self, path):
        url = "https://api.nasdaq.com" + path
        last = None
        for attempt in range(4):
            with PACE_LOCK:
                wait = PACE_NEXT[0] - time.time()
                if wait > 0:
                    time.sleep(wait)
                PACE_NEXT[0] = time.time() + PACE_SECONDS
            request = urllib.request.Request(url, headers=NASDAQ_HEADERS)
            try:
                with urllib.request.urlopen(request, timeout=25) as response:
                    payload = json.loads(response.read().decode())
                if payload.get("data") is None:
                    message = ((payload.get("status") or {}).get("bCodeMessage")) or "empty quote"
                    raise RuntimeError(message)
                return payload["data"]
            except urllib.error.HTTPError as exc:
                exc.read()
                last = exc
                if exc.code in (429, 500, 502, 503) and attempt < 3:
                    pause = 1.2 * (attempt + 1)
                    print(f"Nasdaq {exc.code}, pausing {pause:.0f}s", flush=True)
                    time.sleep(pause)
                    continue
                raise
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as exc:
                last = exc
                if attempt < 3:
                    time.sleep(0.6 * (attempt + 1))
                    continue
                raise
        if last:
            raise last
        raise RuntimeError("request failed")


def trailing_return(closes, days):
    if len(closes) <= days:
        return None
    past = closes[-1 - days]
    now = closes[-1]
    if not past or not now:
        return None
    return now / past - 1


def downsample(values, points=42):
    if not values:
        return []
    if len(values) <= points:
        return [round(value, 2) for value in values]
    picked = []
    last_index = len(values) - 1
    for step in range(points):
        index = round(step * last_index / (points - 1))
        picked.append(round(values[index], 2))
    return picked


def parse_number(text):
    if text is None or isinstance(text, bool):
        return None
    if isinstance(text, (int, float)):
        return float(text)
    cleaned = str(text).strip()
    if cleaned in {"", "--", "N/A", "n/a", "None", "null"}:
        return None
    negative = cleaned.startswith("(") or cleaned.startswith("-")
    cleaned = (
        cleaned.replace("$", "")
        .replace(",", "")
        .replace("%", "")
        .replace("(", "")
        .replace(")", "")
        .strip()
    )
    if cleaned.startswith("+"):
        cleaned = cleaned[1:]
    if cleaned.startswith("-"):
        negative = True
        cleaned = cleaned[1:]
    if not cleaned:
        return None
    try:
        value = float(cleaned)
    except ValueError:
        return None
    if value != value or value in (float("inf"), float("-inf")):
        return None
    return -value if negative else value


def parse_percent(text):
    value = parse_number(text)
    if value is None:
        return None
    return value / 100.0


def table_rows(table):
    found = {}
    if not table:
        return found
    for row in table.get("rows") or []:
        label = row.get("value1")
        if label:
            found[label] = row
    return found


def cell(row, key):
    if not row:
        return None
    return parse_number(row.get(key))


def growth(latest, prior):
    if latest is None or prior in (None, 0):
        return None
    return (latest - prior) / abs(prior)


def parse_history(data):
    rows = ((data or {}).get("tradesTable") or {}).get("rows") or []
    series = []
    for row in reversed(rows):
        close = parse_number(row.get("close"))
        if close is None or not row.get("date"):
            continue
        series.append({
            "date": row.get("date"),
            "close": close,
            "volume": parse_number(row.get("volume")),
        })
    return series


def apply_live_price(series, price, volume, today):
    if price is None:
        return series
    point = {"date": today, "close": price, "volume": volume}
    if series and series[-1]["date"] == today:
        if point["volume"] is None:
            point["volume"] = series[-1]["volume"]
        series[-1] = point
    else:
        series.append(point)
    return series


def return_map(series):
    mapped = {}
    for prev, curr in zip(series, series[1:]):
        if prev["close"]:
            mapped[curr["date"]] = curr["close"] / prev["close"] - 1
    return mapped


def beta_vs(series, spy_map):
    if not spy_map:
        return None
    pairs = []
    for date, ret in return_map(series).items():
        if date in spy_map:
            pairs.append((ret, spy_map[date]))
    pairs = pairs[-252:]
    if len(pairs) < 60:
        return None
    stock_returns = [item[0] for item in pairs]
    market_returns = [item[1] for item in pairs]
    mean_stock = sum(stock_returns) / len(stock_returns)
    mean_market = sum(market_returns) / len(market_returns)
    cov = sum((left - mean_stock) * (right - mean_market) for left, right in pairs) / (len(pairs) - 1)
    var = sum((value - mean_market) ** 2 for value in market_returns) / (len(pairs) - 1)
    if not var:
        return None
    return cov / var


def clean_name(name, symbol):
    if not name:
        return symbol
    for token in (
        " Common Stock",
        " Capital Stock",
        " Ordinary Shares",
        " Common Shares",
        " American Depositary Shares",
        " American Depositary Share",
        " Class A",
        " Class B",
        " Class C",
    ):
        if token in name:
            name = name.split(token)[0]
    return name.strip(" ,.-") or symbol


def quote_timestamp(text):
    if not text:
        return None
    cleaned = text.replace(" ET", "").replace(" EST", "").replace(" EDT", "").strip()
    try:
        parsed = datetime.strptime(cleaned, "%b %d, %Y %I:%M %p")
    except ValueError:
        return None
    try:
        from zoneinfo import ZoneInfo
        parsed = parsed.replace(tzinfo=ZoneInfo("America/New_York"))
    except Exception:
        parsed = parsed.replace(tzinfo=timezone(timedelta(hours=-5)))
    return parsed.timestamp()


def market_state_code(text):
    lowered = (text or "").lower()
    if "pre-market" in lowered or "premarket" in lowered:
        return "PRE"
    if "after" in lowered or "post" in lowered:
        return "POST"
    if "closed" in lowered:
        return "CLOSED"
    if "trading" in lowered or "open" in lowered:
        return "REGULAR"
    return None


def rating_key(score):
    if score is None:
        return None
    if score <= 1.75:
        return "strong buy"
    if score <= 2.5:
        return "buy"
    if score <= 3.5:
        return "hold"
    if score <= 4.5:
        return "sell"
    return "strong sell"


def summary_value(summary, label):
    block = ((summary or {}).get("summaryData") or {}).get(label) or {}
    return block.get("value")


def ratio_value(ratios, label):
    return parse_percent((ratios.get(label) or {}).get("value2"))


def forward_eps(forecast):
    rows = ((forecast or {}).get("yearlyForecast") or {}).get("rows") or []
    for row in rows:
        value = parse_number(row.get("consensusEPSForecast"))
        if value is not None:
            return value
    return None


def score_inputs(indicators):
    """Values that enter the percentile. Display values stay untouched."""
    analysts = indicators.get("analysts")
    thin_street = analysts is not None and analysts < 3
    forward_pe = indicators.get("forward_pe")
    peg = indicators.get("peg")
    price_to_sales = indicators.get("price_to_sales")
    usable_pe = min(forward_pe, 150) if forward_pe is not None and forward_pe >= 3 else None
    usable_peg = min(peg, 5) if peg is not None and peg >= 0.05 else None
    usable_ps = min(price_to_sales, 80) if price_to_sales is not None and price_to_sales > 0 else None
    return {
        "ret_1m": indicators.get("ret_1m"),
        "ret_3m": indicators.get("ret_3m"),
        "ret_6m": indicators.get("ret_6m"),
        "ret_1y": indicators.get("ret_1y"),
        "above_50": clamp(indicators.get("above_50"), -0.6, 0.25),
        "above_200": clamp(indicators.get("above_200"), -0.8, 0.6),
        "range_pos": indicators.get("range_pos"),
        "revenue_growth": clamp(indicators.get("revenue_growth"), -1, 1.5),
        "earnings_growth": clamp(indicators.get("earnings_growth"), -1, 2),
        "fwd_earnings_growth": clamp(indicators.get("fwd_earnings_growth"), -1, 1.5),
        "gross_margin": clamp(indicators.get("gross_margin"), -1, 1),
        "operating_margin": clamp(indicators.get("operating_margin"), -1, 1),
        "profit_margin": clamp(indicators.get("profit_margin"), -1, 1),
        "roe": clamp(indicators.get("roe"), -0.5, 0.8),
        "forward_pe": usable_pe,
        "peg": usable_peg,
        "price_to_sales": usable_ps,
        "earnings_positive": indicators.get("earnings_positive"),
        "recommendation_mean": None if thin_street else indicators.get("recommendation_mean"),
        "target_upside": None if thin_street else clamp(indicators.get("target_upside"), -0.8, 1),
    }


def build_stock(symbol, info, summary, history, financials, target, forecast, spy_map):
    primary = (info or {}).get("primaryData") or {}
    price = parse_number(primary.get("lastSalePrice"))
    if price is None:
        raise RuntimeError("no price")
    volume = parse_number(primary.get("volume"))
    today = datetime.now().strftime("%m/%d/%Y")
    series = apply_live_price(parse_history(history), price, volume, today)
    closes = [point["close"] for point in series]
    if len(closes) < 5:
        raise RuntimeError("not enough price history")

    high, low = None, None
    week_text = summary_value(summary, "FiftTwoWeekHighLow") or ""
    if "/" in str(week_text):
        high_text, low_text = str(week_text).split("/", 1)
        high = parse_number(high_text)
        low = parse_number(low_text)
    window = closes[-252:]
    if high is None:
        high = max(window)
    if low is None:
        low = min(window)
    ma50 = sum(closes[-50:]) / 50 if len(closes) >= 50 else None
    ma200 = sum(closes[-200:]) / 200 if len(closes) >= 200 else None
    prior_volumes = [point["volume"] for point in series[-64:-1] if point.get("volume")]
    average_volume = sum(prior_volumes) / len(prior_volumes) if prior_volumes else None

    income = table_rows((financials or {}).get("incomeStatementTable"))
    ratios = table_rows((financials or {}).get("financialRatiosTable"))
    revenue = cell(income.get("Total Revenue"), "value2")
    revenue_prev = cell(income.get("Total Revenue"), "value3")
    net_income = cell(income.get("Net Income"), "value2")
    net_income_prev = cell(income.get("Net Income"), "value3")
    gross_margin = ratio_value(ratios, "Gross Margin")
    operating_margin = ratio_value(ratios, "Operating Margin")
    profit_margin = ratio_value(ratios, "Profit Margin")
    roe = ratio_value(ratios, "After Tax ROE")
    if gross_margin is None and revenue:
        gross_profit = cell(income.get("Gross Profit"), "value2")
        gross_margin = gross_profit / revenue if gross_profit is not None else None
    if operating_margin is None and revenue:
        operating_income = cell(income.get("Operating Income"), "value2")
        operating_margin = operating_income / revenue if operating_income is not None else None
    if profit_margin is None and revenue:
        profit_margin = net_income / revenue if net_income is not None else None

    market_cap = parse_number(summary_value(summary, "MarketCap"))
    trailing_eps = None
    if market_cap and price and net_income is not None:
        shares = market_cap / price
        if shares:
            trailing_eps = (net_income * 1000) / shares
    next_eps = forward_eps(forecast)
    forward_pe = price / next_eps if next_eps and next_eps > 0 else None
    trailing_pe = price / trailing_eps if trailing_eps and trailing_eps > 0 else None
    fwd_earnings_growth = None
    if next_eps is not None and trailing_eps is not None and trailing_eps > 0:
        fwd_earnings_growth = (next_eps - trailing_eps) / trailing_eps
    peg = None
    if forward_pe and fwd_earnings_growth and fwd_earnings_growth > 0:
        peg = forward_pe / (fwd_earnings_growth * 100)
    price_to_sales = None
    if market_cap and revenue and revenue > 0:
        price_to_sales = market_cap / (revenue * 1000)
    if next_eps is not None:
        earnings_positive = 100.0 if next_eps > 0 else 0.0
    elif trailing_eps is not None:
        earnings_positive = 100.0 if trailing_eps > 0 else 0.0
    else:
        earnings_positive = None

    overview = (target or {}).get("consensusOverview") or {}
    covered = [overview.get(key) for key in ("buy", "hold", "sell")]
    analysts = None
    recommendation = None
    buy_share = None
    if any(value is not None for value in covered):
        buy = overview.get("buy") or 0
        hold = overview.get("hold") or 0
        sell = overview.get("sell") or 0
        analysts = buy + hold + sell
        if analysts:
            recommendation = (buy + 3 * hold + 5 * sell) / analysts
            buy_share = buy / analysts
    target_price = parse_number(overview.get("priceTarget"))
    if target_price is None:
        target_price = parse_number(summary_value(summary, "OneYrTarget"))
    change = parse_percent(primary.get("percentageChange"))
    previous = parse_number(summary_value(summary, "PreviousClose"))
    if change is None and previous:
        change = price / previous - 1

    indicators = {
        "ret_1m": trailing_return(closes, 21),
        "ret_3m": trailing_return(closes, 63),
        "ret_6m": trailing_return(closes, 126),
        "ret_1y": trailing_return(closes, 252),
        "above_50": (price / ma50 - 1) if ma50 else None,
        "above_200": (price / ma200 - 1) if ma200 else None,
        "range_pos": ((price - low) / (high - low)) if low is not None and high is not None and high > low else None,
        "revenue_growth": growth(revenue, revenue_prev),
        "earnings_growth": growth(net_income, net_income_prev),
        "fwd_earnings_growth": fwd_earnings_growth,
        "gross_margin": gross_margin,
        "operating_margin": operating_margin,
        "profit_margin": profit_margin,
        "roe": roe,
        "forward_pe": forward_pe,
        "peg": peg,
        "price_to_sales": price_to_sales,
        "earnings_positive": earnings_positive,
        "recommendation_mean": recommendation,
        "target_upside": ((target_price - price) / price) if target_price else None,
        "trailing_pe": trailing_pe,
        "beta": beta_vs(series, spy_map),
        "rel_volume": (volume / average_volume) if volume and average_volume else None,
        "dividend_yield": parse_percent(summary_value(summary, "Yield")),
        "analysts": analysts,
        "buy_ratio": buy_share,
    }
    return {
        "symbol": symbol,
        "name": clean_name((info or {}).get("companyName"), symbol),
        "industry": summary_value(summary, "Industry") or "",
        "price": round(float(price), 4),
        "change": change,
        "market_cap": market_cap,
        "currency": "USD",
        "market_state": market_state_code((info or {}).get("marketStatus")),
        "quote_time": quote_timestamp(primary.get("lastTradeTimestamp")),
        "recommendation_key": rating_key(recommendation),
        "week_low": low,
        "week_high": high,
        "indicators": indicators,
        "spark": downsample(closes[-126:]),
        "fundamentals": financials is not None and revenue is not None,
    }


def pillar_blurb(pillars):
    labels = {item["id"]: item["label"] for item in PILLARS}
    measured = [(key, value) for key, value in pillars.items() if value is not None]
    if len(measured) < 2:
        return "Too little data to describe a profile. The rank uses only the indicators on the tape."
    measured.sort(key=lambda item: item[1], reverse=True)
    best_key, best_value = measured[0]
    worst_key, worst_value = measured[-1]
    if best_value - worst_value < 10:
        return "Even across the indicators that are available, with no wide gap inside the peer set."
    return (
        f"Strongest on {labels[best_key].lower()} ({best_value:.0f}). "
        f"Softest on {labels[worst_key].lower()} ({worst_value:.0f}) versus this universe."
    )


def score_universe(stocks):
    by_symbol = {stock["symbol"]: stock for stock in stocks}
    component_scores = {field["key"]: {} for field in FIELDS}
    for field in FIELDS:
        key = field["key"]
        if field.get("prescaled"):
            for stock in stocks:
                value = stock["inputs"].get(key)
                component_scores[key][stock["symbol"]] = None if value is None else float(value)
        else:
            pairs = [(stock["symbol"], stock["inputs"].get(key)) for stock in stocks]
            component_scores[key] = ranks(pairs, higher=field["higher"])

    for stock in stocks:
        symbol = stock["symbol"]
        scores = {field["key"]: component_scores[field["key"]].get(symbol) for field in FIELDS}
        pillars = {}
        for pillar in PILLARS:
            values = [
                scores[field["key"]]
                for field in FIELDS
                if field["pillar"] == pillar["id"] and scores[field["key"]] is not None
            ]
            pillars[pillar["id"]] = round(sum(values) / len(values), 2) if values else None
        present = [pillars[item["id"]] for item in PILLARS if pillars[item["id"]] is not None]
        numerator = 0.0
        denominator = 0.0
        for item in PILLARS:
            value = pillars[item["id"]]
            if value is None:
                continue
            numerator += value * item["weight"]
            denominator += item["weight"]
        composite = round(numerator / denominator, 2) if denominator else None
        stock["scores"] = scores
        stock["pillars"] = pillars
        stock["score"] = composite
        stock["pillar_count"] = len(present)
        stock["composite_ok"] = len(present) >= 4 and composite is not None
        stock["blurb"] = pillar_blurb(pillars)
        measured = [scores[field["key"]] is not None for field in FIELDS]
        stock["coverage"] = round(sum(1 for flag in measured if flag) / len(FIELDS), 2)
    return [by_symbol[stock["symbol"]] for stock in stocks]


def soft_get(client, path, symbol):
    try:
        return client.get(path)
    except Exception as exc:
        label = path.split("?")[0].rstrip("/").rsplit("/", 1)[-1]
        print(f"  {symbol} missing {label}: {short_err(exc)}", flush=True)
        return None


def history_window():
    today = datetime.now()
    start = (today - timedelta(days=900)).strftime("%Y-%m-%d")
    end = today.strftime("%Y-%m-%d")
    return start, end


def load_spy(client):
    start, end = history_window()
    for asset in ("etf", "stocks"):
        try:
            data = client.get(
                f"/api/quote/SPY/historical?assetclass={asset}&fromdate={start}&todate={end}&limit=900"
            )
            series = parse_history(data)
            if len(series) > 200:
                return return_map(series)
        except Exception as exc:
            print(f"SPY history via {asset} skipped: {short_err(exc)}", flush=True)
    return {}


class YahooQuote:
    """Fallback for tickers Nasdaq does not list, such as the Roche ADR."""

    def __init__(self):
        self.cookie = ""
        self.crumb = ""
        self.refresh()

    def refresh(self):
        delay = 2.0
        for attempt in range(6):
            try:
                self._refresh_once()
                return
            except urllib.error.HTTPError as exc:
                exc.read()
                if exc.code == 429 and attempt < 5:
                    print(f"Yahoo rate limit, retrying in {delay:.0f}s", flush=True)
                    time.sleep(delay)
                    delay = min(delay * 1.8, 15)
                    continue
                raise

    def _refresh_once(self):
        jar = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
        request = urllib.request.Request("https://fc.yahoo.com", headers=UA)
        try:
            opener.open(request, timeout=20).read()
        except urllib.error.HTTPError as exc:
            exc.read()
            if exc.code not in (404, 400, 429):
                raise
            if exc.code == 429:
                raise
        crumb_req = urllib.request.Request(
            "https://query1.finance.yahoo.com/v1/test/getcrumb", headers=UA
        )
        crumb = opener.open(crumb_req, timeout=20).read().decode().strip()
        if not crumb or crumb.startswith("<") or " " in crumb or len(crumb) > 40:
            raise RuntimeError("Yahoo crumb rejected")
        self.cookie = "; ".join(f"{item.name}={item.value}" for item in jar)
        self.crumb = crumb

    def get(self, url, auth=False):
        headers = dict(UA)
        target = url
        if auth:
            headers["Cookie"] = self.cookie
            joiner = "&" if "?" in target else "?"
            target = f"{target}{joiner}crumb={urllib.parse.quote(self.crumb)}"
        request = urllib.request.Request(target, headers=headers)
        with urllib.request.urlopen(request, timeout=25) as response:
            return response.read()


def mean_window(closes, window):
    if len(closes) < window:
        return None
    return sum(closes[-window:]) / window


def yahoo_buy_ratio(quote):
    trend = (quote.get("recommendationTrend") or {}).get("trend") or []
    if not trend:
        return None, None
    current = trend[0]
    counts = [current.get(key) or 0 for key in ("strongBuy", "buy", "hold", "sell", "strongSell")]
    total = sum(counts)
    if not total:
        return None, None
    return (counts[0] + counts[1]) / total, total


def yahoo_forward_growth(quote):
    for row in (quote.get("earningsTrend") or {}).get("trend") or []:
        if row.get("period") == "+1y":
            return raw(row, "growth")
    return None


def read_url(url, attempts=4):
    last = None
    for attempt in range(attempts):
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        try:
            with urllib.request.urlopen(request, timeout=25) as response:
                return response.read()
        except urllib.error.HTTPError as exc:
            exc.read()
            last = exc
            if exc.code == 429 and attempt < attempts - 1:
                pause = 3 * (attempt + 1)
                print(f"Yahoo chart rate limit, pausing {pause:.0f}s", flush=True)
                time.sleep(pause)
                continue
            raise
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            last = exc
            if attempt < attempts - 1:
                time.sleep(0.8 * (attempt + 1))
                continue
            raise
    if last:
        raise last
    raise RuntimeError("request failed")


def fetch_yahoo(symbol):
    chart_url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/"
        f"{symbol}?interval=1d&range=1y&includePrePost=false"
    )
    chart = json.loads(read_url(chart_url).decode())
    result = (chart.get("chart") or {}).get("result") or []
    if not result:
        raise RuntimeError("no chart")
    meta = result[0].get("meta") or {}
    series = ((result[0].get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    closes = [value for value in series if isinstance(value, (int, float))]
    price = meta.get("regularMarketPrice")
    if isinstance(price, (int, float)) and closes:
        closes[-1] = float(price)
    if not closes or not isinstance(price, (int, float)):
        raise RuntimeError("no price")
    price = float(price)

    quote = {}
    modules = ",".join([
        "financialData", "defaultKeyStatistics", "summaryDetail", "price",
        "recommendationTrend", "earningsTrend", "assetProfile",
    ])
    yahoo = yahoo_client()
    if yahoo is not None:
        try:
            payload = json.loads(yahoo.get(
                "https://query1.finance.yahoo.com/v10/finance/quoteSummary/"
                f"{symbol}?modules={modules}",
                auth=True,
            ))
            found = (payload.get("quoteSummary") or {}).get("result")
            if found:
                quote = found[0]
        except Exception as exc:
            print(f"  {symbol} yahoo fundamentals skipped: {short_err(exc)}", flush=True)

    financial = quote.get("financialData") or {}
    stats = quote.get("defaultKeyStatistics") or {}
    detail = quote.get("summaryDetail") or {}
    price_block = quote.get("price") or {}
    profile = quote.get("assetProfile") or {}
    previous = (
        raw(detail, "regularMarketPreviousClose")
        or raw(price_block, "regularMarketPreviousClose")
        or meta.get("chartPreviousClose")
        or meta.get("previousClose")
    )
    ma50 = raw(detail, "fiftyDayAverage") or meta.get("fiftyDayAverage") or mean_window(closes, 50)
    ma200 = raw(detail, "twoHundredDayAverage") or meta.get("twoHundredDayAverage") or mean_window(closes, 200)
    low = raw(detail, "fiftyTwoWeekLow") or meta.get("fiftyTwoWeekLow")
    high = raw(detail, "fiftyTwoWeekHigh") or meta.get("fiftyTwoWeekHigh")
    window = closes[-252:]
    if high is None:
        high = max(window)
    if low is None:
        low = min(window)
    volume = raw(detail, "regularMarketVolume") or raw(detail, "volume") or meta.get("regularMarketVolume")
    average = raw(detail, "averageVolume")
    forward_eps = raw(stats, "forwardEps")
    trailing_eps = raw(stats, "trailingEps")
    forward_pe = raw(stats, "forwardPE") or raw(detail, "forwardPE")
    if forward_eps is not None:
        earnings_positive = 100.0 if forward_eps > 0 else 0.0
    elif forward_pe is not None and forward_pe > 0:
        earnings_positive = 100.0
    elif trailing_eps is not None:
        earnings_positive = 100.0 if trailing_eps > 0 else 0.0
    else:
        earnings_positive = None
    recommendation = raw(financial, "recommendationMean")
    if recommendation is not None and not 1 <= recommendation <= 5:
        recommendation = None
    target = raw(financial, "targetMeanPrice")
    buy_share, trend_count = yahoo_buy_ratio(quote)
    analysts = raw(financial, "numberOfAnalystOpinions")
    if analysts is None:
        analysts = trend_count
    indicators = {
        "ret_1m": trailing_return(closes, 21),
        "ret_3m": trailing_return(closes, 63),
        "ret_6m": trailing_return(closes, 126),
        "ret_1y": trailing_return(closes, 252),
        "above_50": (price / ma50 - 1) if ma50 else None,
        "above_200": (price / ma200 - 1) if ma200 else None,
        "range_pos": ((price - low) / (high - low)) if low is not None and high is not None and high > low else None,
        "revenue_growth": raw(financial, "revenueGrowth"),
        "earnings_growth": raw(financial, "earningsGrowth"),
        "fwd_earnings_growth": yahoo_forward_growth(quote),
        "gross_margin": raw(financial, "grossMargins"),
        "operating_margin": raw(financial, "operatingMargins"),
        "profit_margin": raw(financial, "profitMargins"),
        "roe": raw(financial, "returnOnEquity"),
        "forward_pe": forward_pe,
        "peg": raw(stats, "pegRatio"),
        "price_to_sales": raw(detail, "priceToSalesTrailing12Months"),
        "earnings_positive": earnings_positive,
        "recommendation_mean": recommendation,
        "target_upside": ((target - price) / price) if target else None,
        "trailing_pe": raw(detail, "trailingPE") or raw(stats, "trailingPE"),
        "beta": raw(stats, "beta") or raw(detail, "beta"),
        "rel_volume": (volume / average) if volume and average else None,
        "dividend_yield": raw(detail, "dividendYield"),
        "analysts": analysts,
        "buy_ratio": buy_share,
    }
    return {
        "symbol": symbol,
        "name": clean_name(
            price_block.get("longName") or price_block.get("shortName") or meta.get("shortName") or symbol,
            symbol,
        ),
        "industry": profile.get("industry") or "",
        "price": round(price, 4),
        "change": (closes[-1] / closes[-2] - 1) if len(closes) >= 2 and closes[-2] else ((price / previous - 1) if previous else None),
        "market_cap": raw(price_block, "marketCap") or raw(detail, "marketCap"),
        "currency": price_block.get("currency") or meta.get("currency") or "USD",
        "market_state": price_block.get("marketState"),
        "quote_time": raw(price_block, "regularMarketTime") or meta.get("regularMarketTime"),
        "recommendation_key": financial.get("recommendationKey") or rating_key(recommendation),
        "week_low": low,
        "week_high": high,
        "indicators": indicators,
        "spark": downsample(closes[-126:]),
        "fundamentals": bool(financial),
        "inputs": score_inputs(indicators),
    }


def fetch_nasdaq(client, symbol, spy_map):
    info = client.get(f"/api/quote/{symbol}/info?assetclass=stocks")
    summary = client.get(f"/api/quote/{symbol}/summary?assetclass=stocks")
    start, end = history_window()
    history = client.get(
        f"/api/quote/{symbol}/historical?assetclass=stocks&fromdate={start}&todate={end}&limit=900"
    )
    financials = soft_get(client, f"/api/company/{symbol}/financials?frequency=1", symbol)
    target = soft_get(client, f"/api/analyst/{symbol}/targetprice", symbol)
    forecast = soft_get(client, f"/api/analyst/{symbol}/earnings-forecast", symbol)
    stock = build_stock(symbol, info, summary, history, financials, target, forecast, spy_map)
    stock["inputs"] = score_inputs(stock["indicators"])
    return stock


YAHOO_LOCK = threading.Lock()
YAHOO_STATE = {"client": None, "failed": False}


def yahoo_client():
    with YAHOO_LOCK:
        if YAHOO_STATE["client"] is not None or YAHOO_STATE["failed"]:
            return YAHOO_STATE["client"]
        try:
            YAHOO_STATE["client"] = YahooQuote()
        except Exception as exc:
            YAHOO_STATE["failed"] = True
            print(f"Yahoo fallback unavailable: {short_err(exc)}", flush=True)
            return None
        return YAHOO_STATE["client"]


def fetch_one(client, symbol, spy_map, _yahoo=None):
    try:
        return fetch_nasdaq(client, symbol, spy_map)
    except Exception as exc:
        text = str(exc).lower()
        missing = "not exist" in text or "empty quote" in text or "no price" in text
        if not missing:
            raise
        print(f"  {symbol} via Yahoo", flush=True)
        return fetch_yahoo(symbol)


def set_progress(done, total, message):
    with LOCK:
        STATE["progress"] = done
        STATE["total"] = total
        STATE["message"] = message


def compute():
    started = time.time()
    client = Nasdaq()
    set_progress(0, len(AI) + len(PHARMA), "Loading the market")
    spy_map = load_spy(client)
    jobs = [(key, symbol) for key, universe in UNIVERSES.items() for symbol in universe["symbols"]]
    set_progress(0, len(jobs), "Connecting")
    collected = {key: [] for key in UNIVERSES}
    failed = {key: [] for key in UNIVERSES}
    done = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {
            pool.submit(fetch_one, client, symbol, spy_map, None): (universe, symbol)
            for universe, symbol in jobs
        }
        for future in as_completed(futures):
            universe, symbol = futures[future]
            done += 1
            try:
                stock = future.result()
                stock["universe"] = universe
                collected[universe].append(stock)
                print(f"  {done:02d}/{len(jobs)} {symbol} {stock['price']}", flush=True)
            except Exception as exc:
                failed[universe].append({"symbol": symbol, "error": short_err(exc)})
                print(f"  {done:02d}/{len(jobs)} {symbol} FAILED {short_err(exc)}", flush=True)
            set_progress(done, len(jobs), symbol)

    if not any(collected.values()):
        raise RuntimeError("Nasdaq returned no quotes")

    universes = {}
    for key, meta in UNIVERSES.items():
        ranked = score_universe(collected[key])
        ranked.sort(key=lambda stock: (stock["score"] is not None, stock["score"] or 0), reverse=True)
        public = []
        for stock in ranked:
            public.append({
                "symbol": stock["symbol"],
                "name": stock["name"],
                "industry": stock["industry"],
                "price": stock["price"],
                "change": stock["change"],
                "market_cap": stock["market_cap"],
                "currency": stock["currency"],
                "market_state": stock["market_state"],
                "recommendation_key": stock["recommendation_key"],
                "week_low": stock["week_low"],
                "week_high": stock["week_high"],
                "indicators": stock["indicators"],
                "scores": stock["scores"],
                "pillars": stock["pillars"],
                "score": stock["score"],
                "pillar_count": stock["pillar_count"],
                "composite_ok": stock["composite_ok"],
                "coverage": stock["coverage"],
                "blurb": stock["blurb"],
                "spark": stock["spark"],
                "fundamentals": stock["fundamentals"],
                "quote_time": stock["quote_time"],
            })
        universes[key] = {
            "id": key,
            "title": meta["title"],
            "kicker": meta["kicker"],
            "blurb": meta["blurb"],
            "symbols": meta["symbols"],
            "scanned": len(public),
            "failed": failed[key],
            "stocks": public,
        }

    quote_times = [
        stock["quote_time"]
        for universe in universes.values()
        for stock in universe["stocks"]
        if isinstance(stock.get("quote_time"), (int, float))
    ]
    quote_as_of = None
    if quote_times:
        quote_as_of = datetime.fromtimestamp(max(quote_times), timezone.utc).isoformat()

    states = [
        stock["market_state"]
        for universe in universes.values()
        for stock in universe["stocks"]
        if stock.get("market_state")
    ]
    market_state = max(set(states), key=states.count) if states else None

    payload = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "quote_as_of": quote_as_of,
        "market_state": market_state,
        "elapsed_sec": round(time.time() - started, 1),
        "pillars": PILLARS,
        "fields": FIELDS,
        "context_fields": CONTEXT_FIELDS,
        "universes": universes,
        "disclaimer": (
            "Peer ranks inside a fixed universe of liquid names. "
            "Delayed quotes. Not a recommendation to buy or sell."
        ),
    }
    print(f"Board ready in {payload['elapsed_sec']}s", flush=True)
    return payload


def save_cache(payload):
    os.makedirs(os.path.dirname(CACHE_PATH), exist_ok=True)
    document = {"version": CACHE_VERSION, "built_at": time.time(), "payload": payload}
    temporary = CACHE_PATH + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(document, handle, separators=(",", ":"))
    os.replace(temporary, CACHE_PATH)


def load_cache():
    if not os.path.exists(CACHE_PATH):
        return None
    try:
        with open(CACHE_PATH, encoding="utf-8") as handle:
            document = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None
    if document.get("version") != CACHE_VERSION:
        return None
    if not isinstance(document.get("payload"), dict):
        return None
    document["payload"] = scrub(document["payload"])
    return document


def build():
    try:
        payload = compute()
        save_cache(payload)
        with LOCK:
            STATE["payload"] = payload
            STATE["status"] = "ready"
            STATE["updated_at"] = payload["generated_at"]
            STATE["error"] = None
            STATE["message"] = ""
    except Exception as exc:
        traceback.print_exc()
        with LOCK:
            if STATE["payload"]:
                STATE["status"] = "ready"
                STATE["error"] = "The latest refresh failed. This board is the previous one."
            else:
                STATE["status"] = "error"
                STATE["error"] = f"Could not load quotes ({short_err(exc)})."
            STATE["message"] = ""


def start_build():
    with LOCK:
        if STATE["status"] == "loading":
            return False
        STATE["status"] = "loading"
        STATE["progress"] = 0
        STATE["error"] = None
        STATE["message"] = "Starting"
    thread = threading.Thread(target=build, name="meridian-build")
    thread.start()
    return True


def scrub(value):
    """Drop NaN and infinity so the browser can parse the board."""
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return None
        return value
    if isinstance(value, dict):
        return {key: scrub(item) for key, item in value.items()}
    if isinstance(value, list):
        return [scrub(item) for item in value]
    return value


def snapshot():
    with LOCK:
        return {
            "status": STATE["status"],
            "progress": STATE["progress"],
            "total": STATE["total"],
            "message": STATE["message"],
            "updated_at": STATE["updated_at"],
            "error": STATE["error"],
            "payload": scrub(STATE["payload"]) if STATE["payload"] else None,
        }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        if args and str(args[0]).startswith("GET /api/board"):
            return
        print("%s %s" % (self.address_string(), fmt % args))

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/api/board":
            self._send(200, "application/json; charset=utf-8", json.dumps(snapshot(), separators=(",", ":")).encode())
            return
        if path in ("/", "/index.html"):
            self._file("index.html", "text/html; charset=utf-8")
            return
        if path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
            return
        self.send_error(404)

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/api/refresh":
            start_build()
            self._send(200, "application/json; charset=utf-8", json.dumps(snapshot(), separators=(",", ":")).encode())
            return
        self.send_error(404)

    def _file(self, name, content_type):
        full = os.path.join(STATIC, name)
        try:
            with open(full, "rb") as handle:
                body = handle.read()
        except OSError:
            self.send_error(404)
            return
        self._send(200, content_type, body)

    def _send(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except BrokenPipeError:
            pass


def export_site(payload):
    """Write the phone page. GitHub Pages serves the docs folder."""
    os.makedirs(DOCS, exist_ok=True)
    shutil.copyfile(os.path.join(STATIC, "index.html"), os.path.join(DOCS, "index.html"))
    open(os.path.join(DOCS, ".nojekyll"), "w", encoding="utf-8").close()
    document = {
        "status": "ready",
        "progress": len(AI) + len(PHARMA),
        "total": len(AI) + len(PHARMA),
        "message": "",
        "updated_at": payload.get("generated_at"),
        "error": None,
        "payload": scrub(payload),
    }
    path = os.path.join(DOCS, "board.json")
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as handle:
        json.dump(document, handle, separators=(",", ":"))
    os.replace(temporary, path)
    print(f"Wrote {path}", flush=True)


def publish():
    payload = compute()
    save_cache(payload)
    export_site(payload)


def lan_addresses():
    found = []
    try:
        probe = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        probe.connect(("1.1.1.1", 9))
        found.append(probe.getsockname()[0])
        probe.close()
    except OSError:
        pass
    return found


def main():
    cached = load_cache()
    if cached:
        age = time.time() - cached.get("built_at", 0)
        with LOCK:
            STATE["payload"] = cached["payload"]
            STATE["updated_at"] = cached["payload"].get("generated_at")
            STATE["status"] = "ready"
        print(f"Loaded cached board ({int(age)}s old)")
        if age > CACHE_TTL:
            start_build()
    else:
        start_build()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    print(f"Meridian is at http://127.0.0.1:{PORT}", flush=True)
    for address in lan_addresses():
        print(f"On this Wi-Fi: http://{address}:{PORT}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping")
        server.shutdown()


if __name__ == "__main__":
    if "--publish" in sys.argv:
        publish()
    elif "--export" in sys.argv:
        cached = load_cache()
        if not cached:
            raise SystemExit("No cached board to export")
        export_site(cached["payload"])
    else:
        main()
