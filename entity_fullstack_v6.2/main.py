import os
import time
import hmac
import hashlib
import math
import json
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

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip()
ACCESS_PIN = os.getenv("ACCESS_PIN", "").strip()
QUOTE_CACHE_TTL = int(os.getenv("QUOTE_CACHE_TTL", "45"))
HISTORY_CACHE_TTL = int(os.getenv("HISTORY_CACHE_TTL", "300"))

KST = timezone(timedelta(hours=9))

app = FastAPI(
    title="THE ENTITY // v6.2 Fullstack Live Oracle",
    version="6.2.0",
    docs_url=None,
    redoc_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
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
    if len(_cache) > 500:
        now = time.time()
        expired = [k for k, v in _cache.items() if now > v["exp"]]
        for k in expired:
            _cache.pop(k, None)
    _cache[key] = {"val": val, "exp": time.time() + ttl}


def check_rate_limit(request: Request, limit: int = 60, window: int = 60):
    ip = request.headers.get("x-forwarded-for", request.client.host if request.client else "unknown").split(",")[0].strip()
    now = time.time()
    bucket = _rate_buckets[f"{ip}:{limit}"]
    bucket[:] = [t for t in bucket if now - t < window]
    if len(bucket) >= limit:
        raise HTTPException(status_code=429, detail="요청이 너무 많습니다. 잠시 후 다시 시도해 주세요.")
    bucket.append(now)


# ---------------------------------------------------------------------------
# Stateless HMAC PIN Authentication (works on both Render & Serverless Vercel)
# ---------------------------------------------------------------------------
def make_pin_token(pin: str) -> str:
    return hmac.new(pin.encode("utf-8"), b"THE_ENTITY_V62_AUTH_SALT", hashlib.sha256).hexdigest()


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
    "삼성전자": "005930.KS",
    "삼전": "005930.KS",
    "sk하이닉스": "000660.KS",
    "하이닉스": "000660.KS",
    "네이버": "035420.KS",
    "naver": "035420.KS",
    "카카오": "035720.KS",
    "현대차": "005380.KS",
    "현대자동차": "005380.KS",
    "기아": "000270.KS",
    "셀트리온": "068270.KS",
    "lg에너지솔루션": "373220.KS",
    "lg엔솔": "373220.KS",
    "삼성바이오로직스": "207940.KS",
    "포스코홀딩스": "005490.KS",
    "kb금융": "105560.KS",
    "신한지주": "055550.KS",
    "한화에어로스페이스": "012450.KS",
    "한화에어로": "012450.KS",
    "두산에너빌리티": "034020.KS",
    "크래프톤": "259960.KS",
    "삼성sdi": "006400.KS",
    "에코프로비엠": "247540.KQ",
    "에코프로": "086520.KQ",
    "알테오젠": "196170.KQ",
    "hlb": "028300.KQ",
    "코스피": "^KS11",
    "코스닥": "^KQ11",
    "엔비디아": "NVDA",
    "테슬라": "TSLA",
    "애플": "AAPL",
    "마이크로소프트": "MSFT",
    "구글": "GOOGL",
    "알파벳": "GOOGL",
    "아마존": "AMZN",
    "메타": "META",
    "팔란티어": "PLTR",
    "브로드컴": "AVGO",
    "비트코인": "BTC-USD",
    "이더리움": "ETH-USD",
    "금": "GLD",
    "미국채": "TLT",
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


def fetch_stock_payload(raw_symbol: str, period: str = "5y") -> Dict[str, Any]:
    symbol = resolve_symbol(raw_symbol)
    valid_periods = {"6mo", "1y", "2y", "5y"}
    if period not in valid_periods:
        period = "5y"

    cache_key = f"stock:{symbol}:{period}"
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
            "open": round(o, 4),
            "high": round(h, 4),
            "low": round(l, 4),
            "close": round(c, 4),
            "volume": v,
        })

    if len(candles) < 5:
        raise HTTPException(status_code=404, detail=f"유효한 거래일 데이터가 부족합니다: {symbol}")

    live_price = candles[-1]["close"]
    prev_close = candles[-2]["close"] if len(candles) >= 2 else live_price
    currency = "KRW" if (symbol.endswith(".KS") or symbol.endswith(".KQ") or symbol in {"^KS11", "^KQ11"}) else "USD"
    short_name = symbol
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

    try:
        info = ticker.info or {}
        if info.get("shortName"):
            short_name = str(info["shortName"])
        if info.get("marketState"):
            market_state = str(info["marketState"])
    except Exception:
        pass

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
        "candles": candles,
        "source": "LIVE_YFINANCE_SERVER",
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    }

    ttl = QUOTE_CACHE_TTL if period == "6mo" else HISTORY_CACHE_TTL
    cache_set(cache_key, payload, ttl=ttl)
    return payload


class PinRequest(BaseModel):
    pin: str = Field(..., min_length=1, max_length=64)


class PortfolioReturnsRequest(BaseModel):
    symbols: List[str] = Field(..., min_length=2, max_length=15)


class AIAnalyzeRequest(BaseModel):
    mode: str = Field("briefing", pattern="^(briefing|debate|blindspot)$")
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


@app.get("/")
async def serve_frontend():
    if not STATIC_INDEX.exists():
        return JSONResponse({"error": "static/index.html not found"}, status_code=500)
    return FileResponse(STATIC_INDEX)


@app.get("/api/health")
async def api_health():
    return {
        "status": "online",
        "version": "6.2.0",
        "pinRequired": bool(ACCESS_PIN),
        "geminiConfigured": bool(GEMINI_API_KEY),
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
    check_rate_limit(request, limit=60, window=60)
    return fetch_stock_payload(raw_symbol, period=period)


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

    series_map = {}
    for sym in resolved:
        try:
            data = fetch_stock_payload(sym, period="1y")
            s = pd.Series(
                [c["close"] for c in data["candles"]],
                index=pd.to_datetime([c["date"] for c in data["candles"]]),
                name=sym,
            )
            series_map[sym] = s
        except Exception:
            continue

    if len(series_map) < 2:
        raise HTTPException(status_code=400, detail="상관관계 계산에 필요한 2개 이상의 유효 종목이 없습니다.")

    df = pd.DataFrame(series_map).ffill().dropna()
    rets = df.pct_change().dropna()
    corr_df = rets.corr().fillna(0.0)
    syms = list(corr_df.columns)
    matrix = [[round(float(corr_df.loc[r, c]), 3) for c in syms] for r in syms]

    result = {
        "symbols": syms,
        "matrix": matrix,
        "sampleDays": int(len(rets)),
        "updatedAt": datetime.now(KST).strftime("%Y-%m-%d %H:%M:%S KST"),
    }
    cache_set(cache_key, result, ttl=300)
    return result


@app.post("/api/ai/analyze")
async def api_ai_analyze(
    body: AIAnalyzeRequest,
    request: Request,
    _auth: bool = Depends(verify_pin_dependency),
):
    check_rate_limit(request, limit=15, window=60)
    if not GEMINI_API_KEY:
        return {"usedGemini": False, "reason": "GEMINI_API_KEY 미설정 — 로컬 퀀트 엔진 폴백 사용"}

    price_fmt = f"₩{body.price:,.0f}" if body.currency == "KRW" else f"${body.price:,.2f}"
    pos52 = 50.0
    if body.high52w > body.low52w:
        pos52 = (body.price - body.low52w) / (body.high52w - body.low52w) * 100.0

    context = (
        f"종목: {body.name} ({body.symbol}) | 현재가: {price_fmt} (전일비 {body.changePct:+.2f}%) | "
        f"RSI(14): {body.rsi14:.1f} | MA20: {body.ma20:,.2f} | MA60: {body.ma60:,.2f} | "
        f"연환산 변동성: {body.annVol*100:.1f}% | 52주 레인지 위치: {pos52:.1f}% | "
        f"스트레스 시나리오: {', '.join(body.stressTags) if body.stressTags else '없음'} | "
        f"사용자 주입 이슈: {body.customIssue or '없음'}"
    )

    if body.mode == "briefing":
        prompt = (
            "너는 영화 미션임파서블의 초인공지능 'THE ENTITY' 전술 주식 분석 코어다. "
            "아래 실제 계량 지표를 바탕으로 한국어 JSON만 반환해라 (마크다운 코드펜스 금지).\n"
            f"[데이터]\n{context}\n"
            "반환 JSON 스키마:\n"
            '{"verdict":"강세 우위|중립 관망|약세 경계","confidence":0~100정수,'
            '"technical":"차트·추세 에이전트 2문장 분석","fundamental":"밸류·위치 에이전트 2문장 분석",'
            '"macro":"매크로·시나리오 에이전트 2문장 분석","core":"엔티티 코어 최종 전술 판정 2문장",'
            '"checklist":["리스크 체크1","리스크 체크2","리스크 체크3"]}'
        )
    elif body.mode == "debate":
        prompt = (
            "너는 THE ENTITY 끝장 토론 아레나다. 강세(Bull)와 약세(Bear) 에이전트가 아래 실제 데이터로 날카롭게 2라운드 공방을 벌인 뒤 "
            "코어가 판정하는 한국어 JSON만 반환해라 (코드펜스 금지).\n"
            f"[데이터]\n{context}\n"
            "반환 JSON 스키마:\n"
            '{"bullR1":"강세 1라운드 핵심 논리","bearR1":"약세 1라운드 정면 반박",'
            '"bullR2":"강세 2라운드 재반박","bearR2":"약세 2라운드 최후 경고",'
            '"winner":"BULL|BEAR|DRAW","bullScore":0~100정수,"judge":"엔티티 최종 판정 2문장"}'
        )
    else:
        prompt = (
            "너는 THE ENTITY의 '이단 헌트' 블라인드 스팟 탐지기다. 시장 모두가 당연하게 믿고 있지만 "
            "단 하나만 어긋나도 투자 논리가 무너지는 숨은 전제(Thesis-Breaker) 3가지를 한국어 JSON으로 반환해라 (코드펜스 금지).\n"
            f"[데이터]\n{context}\n"
            "반환 JSON 스키마:\n"
            '{"items":[{"title":"전제 제목","detail":"붕괴 메커니즘 2문장","probability":"낮음|보통|높음","impact":"치명적|높음|중간"}]}'
        )

    url = f"https://generativelanguage.googleapis.com/v1beta/models/{GEMINI_MODEL}:generateContent?key={GEMINI_API_KEY}"
    try:
        async with httpx.AsyncClient(timeout=18.0) as client:
            resp = await client.post(
                url,
                json={
                    "contents": [{"parts": [{"text": prompt}]}],
                    "generationConfig": {
                        "temperature": 0.45,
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
