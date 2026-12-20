import os
import time
import hmac
import hashlib
import math
import json
import asyncio
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Dict, Any, List, Optional
from collections import defaultdict

import numpy as np
import pandas as pd
import yfinance as yf
import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, Depends, Query
from fastapi.responses import FileResponse, JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
STATIC_INDEX = BASE_DIR / "static" / "index.html"
DATA_DIR = Path(os.getenv("DATA_DIR", str(BASE_DIR / "data")))
DATA_DIR.mkdir(parents=True, exist_ok=True)
ALERTS_FILE = DATA_DIR / "entity_alerts.json"
CLOUD_STATE_FILE = DATA_DIR / "entity_cloud_state.json"

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip()
ACCESS_PIN = os.getenv("ACCESS_PIN", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
CRON_SECRET = os.getenv("CRON_SECRET", "").strip()
QUOTE_CACHE_TTL = int(os.getenv("QUOTE_CACHE_TTL", "45"))
HISTORY_CACHE_TTL = int(os.getenv("HISTORY_CACHE_TTL", "300"))
MACRO_CACHE_TTL = int(os.getenv("MACRO_CACHE_TTL", "600"))
ALERT_CHECK_INTERVAL = int(os.getenv("ALERT_CHECK_INTERVAL", "300"))
IS_VERCEL = bool(os.getenv("VERCEL", "").strip())

KST = timezone(timedelta(hours=9))
EXECUTOR = ThreadPoolExecutor(max_workers=6)

# ---------------------------------------------------------------------------
# In-memory TTL Cache & Sliding Window Rate Limiter
# ---------------------------------------------------------------------------
_cache: Dict[str, Dict[str, Any]] = {}
_rate_buckets: Dict[str, List[float]] = defaultdict(list)


def cache_get(key: str) -> Optional[Any]:
    item = _cache.get(key)
    if not item:
        return None
    if time.time() > item["exp"]:
        _cache.pop(key, None)
        return None
    return item["val"]


def cache_set(key: str, val: Any, ttl: int):
    if len(_cache) > 600:
        now = time.time()
        for k in [k for k, v in _cache.items() if now > v["exp"]]:
            _cache.pop(k, None)
    _cache[key] = {"val": val, "exp": time.time() + ttl}


def check_rate_limit(request: Request, limit: int = 80, window: int = 60):
    ip = request.headers.get("x-forwarded-for", request.client.host if request.client else "unknown").split(",")[0].strip()
    now = time.time()
    bucket = _rate_buckets[f"{ip}:{limit}"]
    bucket[:] = [t for t in bucket if now - t < window]
    if len(bucket) >= limit:
        raise HTTPException(status_code=429, detail="요청이 너무 많습니다. 잠시 후 다시 시도해 주세요.")
    bucket.append(now)


# ---------------------------------------------------------------------------
# Stateless HMAC PIN Auth
# ---------------------------------------------------------------------------
def make_pin_token(pin: str) -> str:
    return hmac.new(pin.encode("utf-8"), b"THE_ENTITY_V70_AUTH_SALT", hashlib.sha256).hexdigest()


def verify_pin_dependency(request: Request):
    if not ACCESS_PIN:
        return True
    token = request.headers.get("X-Entity-Token", "")
    expected = make_pin_token(ACCESS_PIN)
    if not token or not hmac.compare_digest(token, expected):
        raise HTTPException(status_code=401, detail="PIN 인증이 필요합니다.")
    return True


# ---------------------------------------------------------------------------
# Korean / Global Ticker Resolver
# ---------------------------------------------------------------------------
KR_ALIAS_MAP = {
    "삼성전자": "005930.KS", "삼전": "005930.KS",
    "sk하이닉스": "000660.KS", "하이닉스": "000660.KS",
    "네이버": "035420.KS", "naver": "035420.KS",
    "카카오": "035720.KS", "현대차": "005380.KS", "현대자동차": "005380.KS",
    "기아": "000270.KS", "셀트리온": "068270.KS",
    "lg에너지솔루션": "373220.KS", "lg엔솔": "373220.KS",
    "삼성바이오로직스": "207940.KS", "포스코홀딩스": "005490.KS",
    "kb금융": "105560.KS", "신한지주": "055550.KS",
    "한화에어로스페이스": "012450.KS", "한화에어로": "012450.KS",
    "두산에너빌리티": "034020.KS", "크래프톤": "259960.KS",
    "삼성sdi": "006400.KS", "에코프로비엠": "247540.KQ",
    "에코프로": "086520.KQ", "알테오젠": "196170.KQ", "hlb": "028300.KQ",
    "코스피": "^KS11", "코스닥": "^KQ11",
    "엔비디아": "NVDA", "테슬라": "TSLA", "애플": "AAPL",
    "마이크로소프트": "MSFT", "구글": "GOOGL", "알파벳": "GOOGL",
    "아마존": "AMZN", "메타": "META", "팔란티어": "PLTR", "브로드컴": "AVGO",
    "비트코인": "BTC-USD", "이더리움": "ETH-USD", "금": "GLD", "미국채": "TLT",
}

REVERSE_KR_NAME = {
    "005930.KS": "삼성전자", "000660.KS": "SK하이닉스", "035420.KS": "NAVER",
    "035720.KS": "카카오", "005380.KS": "현대차", "000270.KS": "기아",
    "373220.KS": "LG에너지솔루션", "207940.KS": "삼성바이오로직스",
    "068270.KS": "셀트리온", "012450.KS": "한화에어로스페이스",
    "105560.KS": "KB금융", "005490.KS": "POSCO홀딩스", "034020.KS": "두산에너빌리티",
    "247540.KQ": "에코프로비엠", "086520.KQ": "에코프로", "196170.KQ": "알테오젠",
}

KOSDAQ_CODES = {"247540", "086520", "196170", "028300", "035900", "293490", "041510", "122870", "091990", "263750", "058470"}


def resolve_symbol(raw: str) -> str:
    s = raw.strip()
    if not s:
        return "005930.KS"
    low = s.lower().replace(" ", "")
    if low in KR_ALIAS_MAP:
        return KR_ALIAS_MAP[low]
    if s.isdigit() and len(s) == 6:
        suffix = ".KQ" if s in KOSDAQ_CODES else ".KS"
        return f"{s}{suffix}"
    return s.upper()


# ---------------------------------------------------------------------------
# Quantitative Indicators, Fundamentals & Live News Engine
# ---------------------------------------------------------------------------
def safe_float(val: Any, scale: float = 1.0, digits: int = 2) -> Optional[float]:
    try:
        if val is None:
            return None
        f = float(val)
        if not math.isfinite(f):
            return None
        return round(f * scale, digits)
    except Exception:
        return None


def compute_indicators(closes: List[float]) -> Dict[str, float]:
    if len(closes) < 20:
        last = closes[-1] if closes else 0.0
        return {"rsi14": 50.0, "ma20": last, "ma60": last, "annVol": 0.25, "annDrift": 0.05}
    arr = np.array(closes, dtype=float)
    deltas = np.diff(arr)
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)
    avg_gain = np.mean(gains[-14:]) if len(gains) >= 14 else np.mean(gains)
    avg_loss = np.mean(losses[-14:]) if len(losses) >= 14 else np.mean(losses)
    rs = avg_gain / (avg_loss + 1e-12)
    rsi14 = float(100.0 - (100.0 / (1.0 + rs)))
    ma20 = float(np.mean(arr[-20:]))
    ma60 = float(np.mean(arr[-60:])) if len(arr) >= 60 else float(np.mean(arr))
    log_rets = np.diff(np.log(np.maximum(arr, 1e-9)))
    recent_rets = log_rets[-252:] if len(log_rets) > 252 else log_rets
    ann_vol = float(np.std(recent_rets) * math.sqrt(252))
    ann_drift = float(np.mean(recent_rets) * 252)
    return {
        "rsi14": round(rsi14, 2),
        "ma20": round(ma20, 4),
        "ma60": round(ma60, 4),
        "annVol": round(max(0.05, min(ann_vol, 2.5)), 4),
        "annDrift": round(max(-0.8, min(ann_drift, 1.5)), 4),
    }


POS_WORDS = ("상승", "급등", "호실적", "최대", "수주", "계약", "돌파", "강세", "매수", "상향", "성장", "흑자", "surge", "beat", "rally", "record", "upgrade", "growth", "profit", "bullish", "soar", "gain", "buy")
NEG_WORDS = ("하락", "급락", "적자", "우려", "부진", "하향", "약세", "매도", "리스크", "충격", "위기", "감소", "손실", "plunge", "drop", "miss", "downgrade", "loss", "bearish", "slump", "risk", "fall", "cut", "lawsuit")


def tag_sentiment(title: str) -> str:
    low = title.lower()
    p = sum(1 for w in POS_WORDS if w in low)
    n = sum(1 for w in NEG_WORDS if w in low)
    if p > n:
        return "긍정"
    if n > p:
        return "부정"
    return "중립"


def fetch_google_news_rss_sync(query_str: str, is_kr: bool, max_items: int = 6) -> List[Dict[str, Any]]:
    try:
        q = urllib.parse.quote(query_str)
        if is_kr:
            url = f"https://news.google.com/rss/search?q={q}&hl=ko&gl=KR&ceid=KR:ko"
        else:
            url = f"https://news.google.com/rss/search?q={q}&hl=en-US&gl=US&ceid=US:en"
        with httpx.Client(timeout=5.5, follow_redirects=True) as client:
            resp = client.get(url, headers={"User-Agent": "Mozilla/5.0"})
            if resp.status_code != 200:
                return []
            root = ET.fromstring(resp.text)
            items = []
            for el in root.findall(".//item")[:max_items]:
                title = (el.findtext("title") or "").strip()
                link = (el.findtext("link") or "").strip()
                pub_date = (el.findtext("pubDate") or "").strip()
                source_el = el.find("source")
                publisher = (source_el.text or "Google News").strip() if source_el is not None else "Google News"
                if title:
                    items.append({
                        "title": title,
                        "publisher": publisher,
                        "link": link,
                        "publishedAt": pub_date[:22],
                        "sentiment": tag_sentiment(title),
                    })
            return items
    except Exception:
        return []


def extract_yf_news(ticker: yf.Ticker, max_items: int = 6) -> List[Dict[str, Any]]:
    items = []
    try:
        raw_news = ticker.news or []
        for n in raw_news[:max_items]:
            content = n.get("content") if isinstance(n, dict) and isinstance(n.get("content"), dict) else n
            if not isinstance(content, dict):
                continue
            title = (content.get("title") or "").strip()
            if not title:
                continue
            pub_obj = content.get("provider") or {}
            publisher = pub_obj.get("displayName") if isinstance(pub_obj, dict) else (content.get("publisher") or "Yahoo Finance")
            canon = content.get("canonicalUrl") or {}
            link = canon.get("url") if isinstance(canon, dict) else (content.get("link") or "")
            pub_time = content.get("pubDate") or ""
            if not pub_time and content.get("providerPublishTime"):
                try:
                    pub_time = datetime.fromtimestamp(int(content["providerPublishTime"]), tz=KST).strftime("%Y-%m-%d %H:%M")
                except Exception:
                    pub_time = ""
            items.append({
                "title": title,
                "publisher": str(publisher or "Yahoo Finance"),
                "link": str(link or ""),
                "publishedAt": str(pub_time)[:16],
                "sentiment": tag_sentiment(title),
            })
    except Exception:
        pass
    return items


def fetch_stock_payload_sync(raw_symbol: str, period: str = "5y", include_extras: bool = True) -> Dict[str, Any]:
    symbol = resolve_symbol(raw_symbol)
    valid_periods = {"6mo", "1y", "2y", "5y"}
    if period not in valid_periods:
        period = "5y"

    cache_key = f"stock:{symbol}:{period}:{int(include_extras)}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    ticker = yf.Ticker(symbol)
    df = ticker.history(period=period, interval="1d", auto_adjust=False)

    if (df is None or df.empty) and symbol.endswith(".KS"):
        alt_symbol = symbol[:-3] + ".KQ"
        alt_ticker = yf.Ticker(alt_symbol)
        alt_df = alt_ticker.history(period=period, interval="1d", auto_adjust=False)
        if alt_df is not None and not alt_df.empty:
            symbol = alt_symbol
            ticker = alt_ticker
            df = alt_df

    if df is None or df.empty:
        raise HTTPException(status_code=404, detail=f"종목 데이터를 찾을 수 없습니다: {symbol}")

    df = df.dropna(subset=["Close"]).copy()
    candles = []
    for idx, row in df.iterrows():
        dt_str = idx.strftime("%Y-%m-%d")
        o = float(row["Open"]) if pd.notna(row["Open"]) else float(row["Close"])
        h = float(row["High"]) if pd.notna(row["High"]) else float(row["Close"])
        l = float(row["Low"]) if pd.notna(row["Low"]) else float(row["Close"])
        c = float(row["Close"])
        v = int(row["Volume"]) if pd.notna(row["Volume"]) else 0
        if c <= 0:
            continue
        candles.append({
            "date": dt_str,
            "open": round(o, 4), "high": round(h, 4),
            "low": round(l, 4), "close": round(c, 4), "volume": v,
        })

    if len(candles) < 5:
        raise HTTPException(status_code=404, detail=f"유효한 거래일 데이터가 부족합니다: {symbol}")

    is_kr = symbol.endswith(".KS") or symbol.endswith(".KQ") or symbol in {"^KS11", "^KQ11"}
    live_price = candles[-1]["close"]
    prev_close = candles[-2]["close"] if len(candles) >= 2 else live_price
    currency = "KRW" if is_kr else "USD"
    short_name = REVERSE_KR_NAME.get(symbol, symbol)
    market_state = "LIVE / LATEST"

    try:
        fi = ticker.fast_info
        lp = getattr(fi, "last_price", None)
        pc = getattr(fi, "previous_close", None)
        cur = getattr(fi, "currency", None)
        if lp and math.isfinite(float(lp)) and float(lp) > 0:
            live_price = float(lp)
            candles[-1]["close"] = round(live_price, 4)
            candles[-1]["high"] = max(candles[-1]["high"], round(live_price, 4))
            candles[-1]["low"] = min(candles[-1]["low"], round(live_price, 4))
        if pc and math.isfinite(float(pc)) and float(pc) > 0:
            prev_close = float(pc)
        if cur:
            currency = str(cur).upper()
    except Exception:
        pass

    fundamentals: Dict[str, Any] = {}
    news: List[Dict[str, Any]] = []

    if include_extras:
        try:
            info = ticker.info or {}
            if info.get("shortName") and symbol not in REVERSE_KR_NAME:
                short_name = str(info["shortName"])
            if info.get("marketState"):
                market_state = str(info["marketState"])
            fundamentals = {
                "marketCap": safe_float(info.get("marketCap"), 1.0, 0),
                "trailingPE": safe_float(info.get("trailingPE")),
                "forwardPE": safe_float(info.get("forwardPE")),
                "priceToBook": safe_float(info.get("priceToBook")),
                "roe": safe_float(info.get("returnOnEquity"), 100.0, 2),
                "operatingMargin": safe_float(info.get("operatingMargins"), 100.0, 2),
                "revenueGrowth": safe_float(info.get("revenueGrowth"), 100.0, 2),
                "dividendYield": safe_float(info.get("dividendYield"), 100.0 if (info.get("dividendYield") or 0) < 1 else 1.0, 2),
                "targetMeanPrice": safe_float(info.get("targetMeanPrice")),
                "beta": safe_float(info.get("beta")),
                "sector": info.get("sector") or ("국내/ETF" if is_kr else "Global"),
                "industry": info.get("industry") or "",
                "recommendationKey": info.get("recommendationKey") or "",
            }
        except Exception:
            fundamentals = {}

        # Gather news: for Korean stocks prioritize Korean Google News RSS; for US merge Yahoo + Google RSS
        if is_kr:
            query_name = REVERSE_KR_NAME.get(symbol, short_name)
            news = fetch_google_news_rss_sync(f"{query_name} 주가", is_kr=True, max_items=6)
            if len(news) < 3:
                news.extend(extract_yf_news(ticker, max_items=6 - len(news)))
        else:
            news = extract_yf_news(ticker, max_items=6)
            if len(news) < 3:
                rss_q = f"{symbol} stock" if "-USD" not in symbol else f"{symbol.replace('-USD','')} crypto"
                news.extend(fetch_google_news_rss_sync(rss_q, is_kr=False, max_items=6 - len(news)))

    closes = [c["close"] for c in candles]
    recent_252 = candles[-252:]
    high_52w = max(c["high"] for c in recent_252)
    low_52w = min(c["low"] for c in recent_252)
    change = live_price - prev_close
    change_pct = (change / prev_close * 100.0) if prev_close else 0.0
    indicators = compute_indicators(closes)

    payload = {
        "symbol": symbol,
        "name": short_name,
        "currency": currency,
        "price": round(live_price, 4),
        "prevClose": round(prev_close, 4),
        "change": round(change, 4),
        "changePct": round(change_pct, 2),
        "open": candles[-1]["open"],
        "high": candles[-1]["high"],
        "low": candles[-1]["low"],
        "volume": candles[-1]["volume"],
        "high52w": round(high_52w, 4),
        "low52w": round(low_52w, 4),
        "marketState": market_state,
        "indicators": indicators,
        "fundamentals": fundamentals,
        "news": news[:6],
        "candles": candles,
        "source": "LIVE_YFINANCE_SERVER_V7",
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    }

    ttl = QUOTE_CACHE_TTL if period == "6mo" else HISTORY_CACHE_TTL
    cache_set(cache_key, payload, ttl=ttl)
    return payload


# ---------------------------------------------------------------------------
# Macro Indicators Engine (KOSPI, S&P500, USD/KRW, US 10Y Treasury Yield)
# ---------------------------------------------------------------------------
MACRO_SPECS = [
    ("kospi", "^KS11", "KOSPI"),
    ("sp500", "^GSPC", "S&P 500"),
    ("usdkrw", "KRW=X", "USD/KRW"),
    ("us10y", "^TNX", "US 10Y 금리"),
]


def _fetch_single_macro(key: str, sym: str, label: str, period: str) -> Dict[str, Any]:
    try:
        t = yf.Ticker(sym)
        df = t.history(period=period, interval="1d", auto_adjust=False)
        if df is None or df.empty:
            return {"key": key, "symbol": sym, "label": label, "ok": False}
        df = df.dropna(subset=["Close"])
        series = {idx.strftime("%Y-%m-%d"): round(float(row["Close"]), 4) for idx, row in df.iterrows() if float(row["Close"]) > 0}
        dates = sorted(series.keys())
        last = series[dates[-1]]
        prev = series[dates[-2]] if len(dates) >= 2 else last
        chg_pct = ((last - prev) / prev * 100.0) if prev else 0.0
        return {
            "key": key, "symbol": sym, "label": label, "ok": True,
            "latest": last, "prev": prev, "changePct": round(chg_pct, 2),
            "series": series,
        }
    except Exception:
        return {"key": key, "symbol": sym, "label": label, "ok": False}


def fetch_macro_bundle_sync(period: str = "5y") -> Dict[str, Any]:
    cache_key = f"macro:{period}"
    cached = cache_get(cache_key)
    if cached:
        return cached

    futures = [EXECUTOR.submit(_fetch_single_macro, k, s, lbl, period) for k, s, lbl in MACRO_SPECS]
    snapshot = {}
    series_map = {}
    for fut in futures:
        res = fut.result()
        k = res["key"]
        if res.get("ok"):
            snapshot[k] = {
                "symbol": res["symbol"], "label": res["label"],
                "latest": res["latest"], "changePct": res["changePct"],
            }
            series_map[k] = res["series"]

    payload = {
        "snapshot": snapshot,
        "series": series_map,
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    }
    cache_set(cache_key, payload, ttl=MACRO_CACHE_TTL)
    return payload


# ---------------------------------------------------------------------------
# Telegram 24H Sentinel Alert Store & Evaluator
# ---------------------------------------------------------------------------
def load_alerts() -> List[Dict[str, Any]]:
    try:
        if ALERTS_FILE.exists():
            data = json.loads(ALERTS_FILE.read_text(encoding="utf-8"))
            if isinstance(data, list):
                return data
    except Exception:
        pass
    return []


def save_alerts(alerts: List[Dict[str, Any]]):
    try:
        ALERTS_FILE.write_text(json.dumps(alerts, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


async def send_telegram_message(text: str) -> Dict[str, Any]:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return {"sent": False, "reason": "TELEGRAM_BOT_TOKEN 또는 TELEGRAM_CHAT_ID 미설정"}
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text})
            resp.raise_for_status()
            return {"sent": True}
    except Exception as exc:
        return {"sent": False, "reason": f"Telegram 전송 오류: {type(exc).__name__}"}


async def evaluate_all_alerts() -> Dict[str, Any]:
    alerts = load_alerts()
    enabled = [a for a in alerts if a.get("enabled", True)]
    if not enabled:
        return {"checked": 0, "triggered": 0, "details": []}

    now_ts = time.time()
    triggered_details = []
    changed = False

    for a in enabled:
        # 30-minute cooldown per alert to prevent spam
        if now_ts - float(a.get("lastTriggeredTs", 0)) < 1800:
            continue
        sym = a["symbol"]
        try:
            stock = await asyncio.to_thread(fetch_stock_payload_sync, sym, "6mo", False)
        except Exception:
            continue

        price = stock["price"]
        rsi = stock["indicators"]["rsi14"]
        curr = stock["currency"]
        p_fmt = f"₩{price:,.0f}" if curr == "KRW" else f"${price:,.2f}"
        reasons = []

        tp = a.get("targetPrice")
        sp = a.get("stopPrice")
        rh = a.get("rsiHigh")
        rl = a.get("rsiLow")

        if tp and price >= float(tp):
            reasons.append(f"목표가({tp}) 도달 · 현재 {p_fmt}")
        if sp and price <= float(sp):
            reasons.append(f"손절선({sp}) 이탈 · 현재 {p_fmt}")
        if rh and rsi >= float(rh):
            reasons.append(f"RSI 과매수({rsi} ≥ {rh})")
        if rl and rsi <= float(rl):
            reasons.append(f"RSI 과매도({rsi} ≤ {rl})")

        if reasons:
            msg = (
                f"👁 [THE ENTITY SENTINEL 경보]\n"
                f"종목: {a.get('name', sym)} ({sym})\n"
                f"현재가: {p_fmt} ({stock['changePct']:+.2f}%) | RSI: {rsi}\n"
                f"사유: {' / '.join(reasons)}\n"
                f"시각: {datetime.now(KST).strftime('%Y-%m-%d %H:%M KST')}"
            )
            tg_res = await send_telegram_message(msg)
            a["lastTriggeredTs"] = now_ts
            a["lastTriggeredAt"] = datetime.now(KST).strftime("%Y-%m-%d %H:%M KST")
            changed = True
            triggered_details.append({"symbol": sym, "reasons": reasons, "telegram": tg_res})

    if changed:
        save_alerts(alerts)

    return {"checked": len(enabled), "triggered": len(triggered_details), "details": triggered_details}


async def _background_sentinel_loop():
    while True:
        try:
            await asyncio.sleep(max(60, ALERT_CHECK_INTERVAL))
            if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
                await evaluate_all_alerts()
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(60)


@asynccontextmanager
async def lifespan(app_instance: FastAPI):
    task = None
    if not IS_VERCEL:
        task = asyncio.create_task(_background_sentinel_loop())
    yield
    if task:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


# ---------------------------------------------------------------------------
# FastAPI App Initialization
# ---------------------------------------------------------------------------
app = FastAPI(
    title="THE ENTITY // v7.0 Omni-Intelligence Fullstack Oracle",
    version="7.0.0",
    docs_url=None,
    redoc_url=None,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)


@app.middleware("http")
async def security_headers_middleware(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "SAMEORIGIN"
    response.headers["Referrer-Policy"] = "no-referrer"
    return response


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class PinRequest(BaseModel):
    pin: str = Field(..., min_length=1, max_length=64)


class PortfolioReturnsRequest(BaseModel):
    symbols: List[str] = Field(..., min_length=2, max_length=15)


class AlertCreateRequest(BaseModel):
    symbol: str
    name: str
    currency: str = "KRW"
    targetPrice: Optional[float] = None
    stopPrice: Optional[float] = None
    rsiHigh: Optional[float] = 75.0
    rsiLow: Optional[float] = 25.0


class AIAnalyzeRequest(BaseModel):
    mode: str = Field("briefing", pattern="^(briefing|debate|blindspot|backtest_audit)$")
    symbol: str
    name: str
    currency: str = "KRW"
    price: float
    changePct: float = 0.0
    rsi14: float = 50.0
    ma20: float = 0.0
    ma60: float = 0.0
    annVol: float = 0.25
    high52w: float = 0.0
    low52w: float = 0.0
    customIssue: str = ""
    stressTags: List[str] = []
    fundamentals: Dict[str, Any] = {}
    newsHeadlines: List[str] = []
    macroSummary: str = ""
    backtestSummary: str = ""


class CloudStatePayload(BaseModel):
    state: Dict[str, Any]


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.get("/")
async def serve_frontend():
    if not STATIC_INDEX.exists():
        return JSONResponse({"error": "static/index.html not found"}, status_code=500)
    return FileResponse(STATIC_INDEX)


@app.get("/api/health")
async def api_health():
    alerts = load_alerts()
    return {
        "status": "online",
        "version": "7.0.0",
        "pinRequired": bool(ACCESS_PIN),
        "geminiConfigured": bool(GEMINI_API_KEY),
        "telegramConfigured": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
        "alertCount": len([a for a in alerts if a.get("enabled", True)]),
        "cloudSyncExists": CLOUD_STATE_FILE.exists(),
        "serverTimeKST": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    }


@app.post("/api/auth/verify")
async def api_auth_verify(body: PinRequest, request: Request):
    check_rate_limit(request, limit=20, window=60)
    if not ACCESS_PIN:
        return {"ok": True, "token": ""}
    if hmac.compare_digest(body.pin.strip(), ACCESS_PIN):
        return {"ok": True, "token": make_pin_token(ACCESS_PIN)}
    raise HTTPException(status_code=401, detail="PIN 번호가 일치하지 않습니다.")


@app.get("/api/stock/{raw_symbol}")
async def api_get_stock(
    raw_symbol: str,
    request: Request,
    period: str = Query("5y"),
    _auth: bool = Depends(verify_pin_dependency),
):
    check_rate_limit(request, limit=80, window=60)
    return await asyncio.to_thread(fetch_stock_payload_sync, raw_symbol, period, True)


@app.get("/api/macro")
async def api_get_macro(
    request: Request,
    period: str = Query("5y"),
    _auth: bool = Depends(verify_pin_dependency),
):
    check_rate_limit(request, limit=40, window=60)
    return await asyncio.to_thread(fetch_macro_bundle_sync, period)


@app.post("/api/portfolio/returns")
async def api_portfolio_returns(
    body: PortfolioReturnsRequest,
    request: Request,
    _auth: bool = Depends(verify_pin_dependency),
):
    check_rate_limit(request, limit=25, window=60)
    resolved = [resolve_symbol(s) for s in body.symbols]
    cache_key = "corr:" + ",".join(sorted(resolved))
    cached = cache_get(cache_key)
    if cached:
        return cached

    def _compute_corr():
        futures = {sym: EXECUTOR.submit(fetch_stock_payload_sync, sym, "1y", False) for sym in resolved}
        series_map = {}
        for sym, fut in futures.items():
            try:
                data = fut.result()
                series_map[sym] = pd.Series(
                    [c["close"] for c in data["candles"]],
                    index=pd.to_datetime([c["date"] for c in data["candles"]]),
                    name=sym,
                )
            except Exception:
                continue
        if len(series_map) < 2:
            raise HTTPException(status_code=400, detail="상관관계 계산에 필요한 2개 이상의 유효 종목이 없습니다.")
        df = pd.DataFrame(series_map).ffill().dropna()
        rets = df.pct_change().dropna()
        corr_df = rets.corr().fillna(0.0)
        syms = list(corr_df.columns)
        matrix = [[round(float(corr_df.loc[r, c]), 3) for c in syms] for r in syms]
        return {
            "symbols": syms,
            "matrix": matrix,
            "sampleDays": int(len(rets)),
            "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        }

    result = await asyncio.to_thread(_compute_corr)
    cache_set(cache_key, result, ttl=300)
    return result


# --- Telegram Sentinel Alert Routes ---
@app.get("/api/alerts")
async def api_list_alerts(_auth: bool = Depends(verify_pin_dependency)):
    return {"alerts": load_alerts(), "telegramConfigured": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)}


@app.post("/api/alerts")
async def api_create_alert(body: AlertCreateRequest, _auth: bool = Depends(verify_pin_dependency)):
    alerts = load_alerts()
    sym = resolve_symbol(body.symbol)
    alert_id = f"{sym}_{int(time.time() * 1000)}"
    # Replace existing rule for same symbol to keep list clean
    alerts = [a for a in alerts if a.get("symbol") != sym]
    record = {
        "id": alert_id,
        "symbol": sym,
        "name": body.name,
        "currency": body.currency,
        "targetPrice": body.targetPrice,
        "stopPrice": body.stopPrice,
        "rsiHigh": body.rsiHigh,
        "rsiLow": body.rsiLow,
        "enabled": True,
        "createdAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M KST"),
        "lastTriggeredTs": 0,
        "lastTriggeredAt": None,
    }
    alerts.insert(0, record)
    save_alerts(alerts[:30])
    return {"ok": True, "alert": record, "alerts": alerts}


@app.delete("/api/alerts/{alert_id}")
async def api_delete_alert(alert_id: str, _auth: bool = Depends(verify_pin_dependency)):
    alerts = [a for a in load_alerts() if a.get("id") != alert_id]
    save_alerts(alerts)
    return {"ok": True, "alerts": alerts}


@app.post("/api/alerts/test")
async def api_test_telegram(_auth: bool = Depends(verify_pin_dependency)):
    msg = f"👁 [THE ENTITY v7.0] 텔레그램 실시간 감시 봇 연결 테스트 성공!\n시각: {datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S KST')}"
    return await send_telegram_message(msg)


@app.post("/api/alerts/check")
async def api_check_alerts_now(_auth: bool = Depends(verify_pin_dependency)):
    return await evaluate_all_alerts()


@app.get("/api/cron/pulse")
async def api_cron_pulse(key: str = Query("")):
    """External free cron endpoint (e.g. cron-job.org / UptimeRobot) to keep Render awake and check Telegram alerts."""
    if CRON_SECRET and not hmac.compare_digest(key, CRON_SECRET):
        raise HTTPException(status_code=403, detail="Invalid cron secret")
    res = await evaluate_all_alerts()
    return {"ok": True, "timeKST": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"), **res}


# --- Cloud / Server State Sync (PC <-> Mobile) ---
@app.get("/api/sync/state")
async def api_get_cloud_state(_auth: bool = Depends(verify_pin_dependency)):
    if not CLOUD_STATE_FILE.exists():
        return {"exists": False, "state": None}
    try:
        data = json.loads(CLOUD_STATE_FILE.read_text(encoding="utf-8"))
        return {"exists": True, "updatedAt": data.get("updatedAt"), "state": data.get("state")}
    except Exception:
        return {"exists": False, "state": None}


@app.post("/api/sync/state")
async def api_save_cloud_state(body: CloudStatePayload, _auth: bool = Depends(verify_pin_dependency)):
    wrapped = {
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
        "state": body.state,
    }
    raw = json.dumps(wrapped, ensure_ascii=False)
    if len(raw.encode("utf-8")) > 2_500_000:
        raise HTTPException(status_code=413, detail="동기화 데이터가 너무 큽니다 (최대 2.5MB).")
    CLOUD_STATE_FILE.write_text(raw, encoding="utf-8")
    return {"ok": True, "updatedAt": wrapped["updatedAt"]}


# --- Grounded Gemini AI Multi-Agent Analysis ---
@app.post("/api/ai/analyze")
async def api_ai_analyze(
    body: AIAnalyzeRequest,
    request: Request,
    _auth: bool = Depends(verify_pin_dependency),
):
    check_rate_limit(request, limit=20, window=60)
    if not GEMINI_API_KEY:
        return {"usedGemini": False, "reason": "GEMINI_API_KEY 미설정 — 로컬 퀀트 엔진 폴백 사용"}

    price_fmt = f"₩{body.price:,.0f}" if body.currency == "KRW" else f"${body.price:,.2f}"
    pos52 = 50.0
    if body.high52w > body.low52w:
        pos52 = (body.price - body.low52w) / (body.high52w - body.low52w) * 100.0

    f = body.fundamentals or {}
    fund_text = (
        f"PER: {f.get('trailingPE') or 'N/A'} | Forward PER: {f.get('forwardPE') or 'N/A'} | "
        f"PBR: {f.get('priceToBook') or 'N/A'} | ROE: {f.get('roe') or 'N/A'}% | "
        f"영업이익률: {f.get('operatingMargin') or 'N/A'}% | 매출성장률: {f.get('revenueGrowth') or 'N/A'}% | "
        f"애널리스트 평균 목표가: {f.get('targetMeanPrice') or 'N/A'} | 섹터: {f.get('sector') or 'N/A'}"
    )
    news_text = "\n".join(f"- {h}" for h in (body.newsHeadlines or [])[:6]) or "- 수집된 최신 뉴스 없음"

    context = (
        f"[종목 및 기술 지표]\n"
        f"종목: {body.name} ({body.symbol}) | 현재가: {price_fmt} (전일비 {body.changePct:+.2f}%) | "
        f"RSI(14): {body.rsi14:.1f} | MA20: {body.ma20:,.2f} | MA60: {body.ma60:,.2f} | "
        f"연환산 변동성: {body.annVol*100:.1f}% | 52주 레인지 위치: {pos52:.1f}%\n"
        f"[실제 재무지표]\n{fund_text}\n"
        f"[거시경제 환경]\n{body.macroSummary or '정보 없음'}\n"
        f"[최신 실제 뉴스 헤드라인]\n{news_text}\n"
        f"[사용자 주입 이슈 / 스트레스]: {body.customIssue or '없음'} / {', '.join(body.stressTags) if body.stressTags else '없음'}"
    )

    if body.mode == "briefing":
        prompt = (
            "너는 영화 미션임파서블의 초인공지능 'THE ENTITY' 전술 주식 분석 코어다. "
            "아래 제공된 실제 가격·재무지표·최신 뉴스 헤드라인·거시지표만을 근거로 냉철한 한국어 JSON만 반환해라 (마크다운 코드펜스 금지).\n"
            f"{context}\n"
            "반환 JSON 스키마:\n"
            '{"verdict":"강세 우위|중립 관망|약세 경계","confidence":0~100정수,'
            '"technical":"차트·추세 에이전트 2문장 분석","fundamental":"실제 PER/PBR/ROE/목표가 기반 펀더멘털 에이전트 2문장 분석",'
            '"macro":"실제 최신 뉴스와 거시경제(지수·환율·금리) 기반 매크로 에이전트 2문장 분석","core":"엔티티 코어 최종 전술 판정 2문장",'
            '"checklist":["리스크 체크1","리스크 체크2","리스크 체크3"]}'
        )
    elif body.mode == "debate":
        prompt = (
            "너는 THE ENTITY 끝장 토론 아레나다. 강세(Bull)와 약세(Bear) 에이전트가 아래 실제 재무·뉴스·거시지표를 인용하며 "
            "2라운드 정면 공방을 벌인 뒤 코어가 판정하는 한국어 JSON만 반환해라 (코드펜스 금지).\n"
            f"{context}\n"
            "반환 JSON 스키마:\n"
            '{"bullR1":"강세 1라운드 핵심 논리(재무/뉴스 인용)","bearR1":"약세 1라운드 정면 반박(밸류/리스크 인용)",'
            '"bullR2":"강세 2라운드 재반박","bearR2":"약세 2라운드 최후 경고",'
            '"winner":"BULL|BEAR|DRAW","bullScore":0~100정수,"judge":"엔티티 최종 판정 2문장"}'
        )
    elif body.mode == "backtest_audit":
        prompt = (
            "너는 THE ENTITY 퀀트 전략 과적합 감사관이다. 아래 백테스팅(T+1 익일 시가 체결, In-Sample vs Out-of-Sample) 결과를 평가해 "
            "실전 투입 가능성과 과적합 위험을 진단하는 한국어 JSON만 반환해라 (코드펜스 금지).\n"
            f"{context}\n[백테스팅 결과]\n{body.backtestSummary}\n"
            '반환 JSON 스키마: {"grade":"A|B|C|D","overfitRisk":"낮음|보통|높음","summary":"2~3문장 핵심 진단","actions":["개선조치1","개선조치2"]}'
        )
    else:
        prompt = (
            "너는 THE ENTITY의 '이단 헌트' 블라인드 스팟 탐지기다. 아래 실제 재무·뉴스·거시지표 속에서 시장 모두가 맞다고 믿고 있지만 "
            "단 하나만 어긋나도 투자 논리가 붕괴되는 숨은 전제(Thesis-Breaker) 3가지를 한국어 JSON으로 반환해라 (코드펜스 금지).\n"
            f"{context}\n"
            "반환 JSON 스키마:\n"
            '{"items":[{"title":"전제 제목","detail":"붕괴 메커니즘 2문장","probability":"낮음|보통|높음","impact":"치명적|높음|중간"}]}'
        )

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}"
    try:
        async with httpx.AsyncClient(timeout=20.0) as client:
            resp = await client.post(
                url,
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {
                        "temperature": 0.4,
                        "responseMimeType": "application/json",
                    },
                },
            )
            resp.raise_for_status()
            data = resp.json()
            text = data["candidates"][0]["content"]["parts"][0]["text"]
            parsed = json.loads(text)
            return {"usedGemini": True, "mode": body.mode, "data": parsed}
    except Exception as exc:
        return {"usedGemini": False, "reason": f"Gemini 호출 오류 — 로컬 퀀트 폴백 ({type(exc).__name__})"}
