from __future__ import annotations

import asyncio
import datetime
import json
import math
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import urlparse

import numpy as np
import pandas as pd
import requests
import streamlit as st
import websockets

# ==============================================================================
# 1. 상수 및 기본 설정 (auto_push_scanner.py 호환 상수 포함)
# ==============================================================================
APP_TITLE = "엔벨로프 상단·하단 통합 스캐너"
APP_SUBTITLE = (
    "10분 주기 스냅샷 확인 · 영웅문 상단·하단 및 분빨파 우하향 돌파·a회귀 통합 조회"
)

IS_MOCK = False
REAL_BASE_URL = "https://api.kiwoom.com"
MOCK_BASE_URL = "https://mockapi.kiwoom.com"
HTTP_BASE_URL = MOCK_BASE_URL if IS_MOCK else REAL_BASE_URL
WS_URL = (
    "wss://mockapi.kiwoom.com:10000/api/websocket"
    if IS_MOCK
    else "wss://api.kiwoom.com:10000/api/websocket"
)

REPO_DIR = Path(__file__).resolve().parent
SNAPSHOT_FILE = REPO_DIR / "envelope_scanner_snapshot.json"
DEFAULT_SNAPSHOT_PATH = str(SNAPSHOT_FILE)
LOCAL_KEYS_FILE = REPO_DIR / "kiwoom_local_keys.json"
LOCAL_KEYS_PATH = str(LOCAL_KEYS_FILE)

DEFAULT_GITHUB_SNAPSHOT_URL = (
    "https://raw.githubusercontent.com/carreras74/kiwoom-envelope-scanner/main/"
    "envelope_scanner_snapshot.json"
)

ENVELOPE_PERIOD = 20
ENVELOPE_PERCENT = 20.0
LOOKBACK_BREAKOUT_DAYS = 5

DEFAULT_ENV_PERIOD = ENVELOPE_PERIOD
DEFAULT_ENV_PCT = ENVELOPE_PERCENT
DEFAULT_LOOKBACK_DAYS = LOOKBACK_BREAKOUT_DAYS
DEFAULT_REFRESH_SEC = 600
API_PACING_SEC = 0.25

CONDITION_NAME = "엔벨로프 상단돌파"
LOWER_CONDITION_NAME = "엔벨로프 하단돌파"
BUNPPALPA_CONDITION_NAME = "분빨파관련"

TREND_LOOKBACK_DAYS = 120       # 약 6개월(120거래일)
A_RETEST_DELAY_DAYS = 4         # a 형성일 이후 4거래일 경과 후부터 탐색
A_NEAR_TOL_PCT = 2.0            # a 저가 기준 ±2% 근접/통과 허용 범위


# ==============================================================================
# 2. 유틸리티 함수
# ==============================================================================
def today_str() -> str:
    kst = datetime.timezone(datetime.timedelta(hours=9))
    return datetime.datetime.now(kst).strftime("%Y%m%d")


def now_kst_str() -> str:
    kst = datetime.timezone(datetime.timedelta(hours=9))
    return datetime.datetime.now(kst).strftime("%Y-%m-%d %H:%M:%S")


def now_str() -> str:
    return now_kst_str()


def to_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        f = float(val)
        return None if (pd.isna(f) or math.isinf(f)) else f
    s = str(val).strip().replace(",", "").replace("+", "")
    if not s or s.lower() in {"nan", "none", "null", "-"}:
        return None
    s = re.sub(r"[^0-9.\-]", "", s)
    if not s or s in {"-", ".", "-."}:
        return None
    try:
        f = float(s)
        return None if (pd.isna(f) or math.isinf(f)) else f
    except ValueError:
        return None


def abs_price(val: Any) -> Optional[float]:
    f = to_float(val)
    return abs(f) if f is not None else None


def normalize_code(raw: Any) -> str:
    s = str(raw or "").strip()
    if "_" in s:
        s = s.split("_", 1)[0]
    if len(s) == 7 and s[0].isalpha():
        s = s[1:]
    s = re.sub(r"[^0-9A-Za-z]", "", s)
    if s.isdigit() and len(s) <= 6:
        s = s.zfill(6)
    return s.upper()


def is_valid_http_url(url: str) -> bool:
    if not url:
        return False
    try:
        parsed = urlparse(url.strip())
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)
    except Exception:
        return False


def get_base_url(env_mode: str) -> str:
    return MOCK_BASE_URL if env_mode == "mock" else REAL_BASE_URL


def get_ws_url(env_mode: str) -> str:
    return (
        "wss://mockapi.kiwoom.com:10000/api/websocket"
        if env_mode == "mock"
        else "wss://api.kiwoom.com:10000/api/websocket"
    )


def format_yyyymmdd(dt_str: str) -> str:
    s = re.sub(r"[^0-9]", "", str(dt_str or ""))
    if len(s) == 8:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return str(dt_str or "")


def is_regular_market_row(row: Dict[str, Any]) -> bool:
    """넥스트장(NXT) 및 15:30 이후 시간외 단일가/장후 레코드 배제용 판별."""
    if not isinstance(row, dict):
        return False
    # 거래소/시장 구분 필드가 있다면 정규장(KRX / K / KOSPI / KOSDAQ 등)만 허용
    mkt = str(
        row.get("stex_tp")
        or row.get("mrkt_tp")
        or row.get("exch_div_nm")
        or ""
    ).strip().upper()
    if mkt in {"N", "NXT", "NEXT", "AFTER", "OVERTIME", "시간외", "넥스트"}:
        return False

    # 시각(HHMMSS) 필드가 명시되어 있는 경우 09:00:00 ~ 15:30:00 정규장만 허용
    tm_raw = re.sub(r"[^0-9]", "", str(row.get("tm") or row.get("cntr_tm") or row.get("time") or ""))
    if len(tm_raw) >= 4:
        hhmm = int(tm_raw[:4])
        if hhmm < 900 or hhmm > 1530:
            return False

    return True


def classify_lower_break_type(
    open_p: Optional[float], close_p: Optional[float], lower_p: Optional[float]
) -> Optional[str]:
    if lower_p is None or lower_p <= 0:
        return None
    open_below = open_p is not None and open_p > 0 and open_p < lower_p
    close_below = close_p is not None and close_p > 0 and close_p < lower_p
    if open_below and close_below:
        return "시가·종가 동시"
    if open_below:
        return "시가 이탈"
    if close_below:
        return "종가 이탈"
    return None


def load_local_keys_file(path: str = LOCAL_KEYS_PATH) -> Dict[str, Any]:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def save_local_keys_file(payload: Dict[str, Any], path: str = LOCAL_KEYS_PATH) -> None:
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)


def save_json_atomic(target_path: Path | str, payload: Any) -> None:
    p = Path(target_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = p.with_suffix(p.suffix + ".tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, p)


def get_secret_or_env(key: str, default: str = "") -> str:
    try:
        if hasattr(st, "secrets") and key in st.secrets:
            val = str(st.secrets[key]).strip()
            if val:
                return val
    except Exception:
        pass
    env_val = os.getenv(key, "").strip()
    return env_val if env_val else default


def resolve_initial_config() -> Dict[str, Any]:
    local_keys = load_local_keys_file()

    env_mode_raw = get_secret_or_env(
        "KIWOOM_ENV", str(local_keys.get("env_mode", "real")).strip().lower()
    )
    env_mode = "mock" if env_mode_raw in {"mock", "모의", "모의투자"} else "real"

    app_key = get_secret_or_env("KIWOOM_APP_KEY", str(local_keys.get("app_key", "")).strip())
    secret_key = get_secret_or_env(
        "KIWOOM_SECRET_KEY", str(local_keys.get("secret_key", "")).strip()
    )
    upper_cond_name = str(
        local_keys.get("upper_cond_name", CONDITION_NAME)
    ).strip() or CONDITION_NAME
    lower_cond_name = str(
        local_keys.get("lower_cond_name", LOWER_CONDITION_NAME)
    ).strip() or LOWER_CONDITION_NAME
    bunppalpa_cond_name = str(
        local_keys.get("bunppalpa_cond_name", BUNPPALPA_CONDITION_NAME)
    ).strip() or BUNPPALPA_CONDITION_NAME

    env_period = int(
        to_float(
            get_secret_or_env("ENVELOPE_PERIOD", local_keys.get("env_period", ENVELOPE_PERIOD))
        )
        or ENVELOPE_PERIOD
    )
    env_pct = float(
        to_float(
            get_secret_or_env("ENVELOPE_PCT", local_keys.get("env_pct", ENVELOPE_PERCENT))
        )
        or ENVELOPE_PERCENT
    )
    lookback_days = int(
        to_float(
            get_secret_or_env(
                "ENVELOPE_LOOKBACK_DAYS",
                local_keys.get("lookback_days", LOOKBACK_BREAKOUT_DAYS),
            )
        )
        or LOOKBACK_BREAKOUT_DAYS
    )
    snapshot_url = get_secret_or_env(
        "SNAPSHOT_JSON_URL",
        str(local_keys.get("snapshot_url", DEFAULT_GITHUB_SNAPSHOT_URL)).strip(),
    )
    refresh_sec = int(
        to_float(
            get_secret_or_env(
                "AUTO_REFRESH_SEC", local_keys.get("refresh_sec", DEFAULT_REFRESH_SEC)
            )
        )
        or DEFAULT_REFRESH_SEC
    )

    return {
        "env_mode": env_mode,
        "app_key": app_key,
        "secret_key": secret_key,
        "upper_cond_name": upper_cond_name,
        "lower_cond_name": lower_cond_name,
        "bunppalpa_cond_name": bunppalpa_cond_name,
        "env_period": max(5, min(240, env_period)),
        "env_pct": max(1.0, min(80.0, env_pct)),
        "lookback_days": max(1, min(30, lookback_days)),
        "snapshot_url": snapshot_url,
        "refresh_sec": refresh_sec if refresh_sec in {0, 60, 180, 300, 600} else DEFAULT_REFRESH_SEC,
        "has_local_keys": bool(app_key and secret_key),
    }


# ==============================================================================
# 3. 키움 REST API + WebSocket 조건검색 클라이언트
# ==============================================================================
class KiwoomScannerClient:
    def __init__(
        self,
        app_key: str,
        secret_key: str,
        base_url: str = HTTP_BASE_URL,
        ws_url: str = WS_URL,
        env_mode: str = "real",
        pacing_sec: float = API_PACING_SEC,
        timeout: int = 15,
    ) -> None:
        self.app_key = app_key.strip()
        self.secret_key = secret_key.strip()
        self.env_mode = "mock" if env_mode == "mock" else "real"
        self.base_url = (base_url or get_base_url(self.env_mode)).rstrip("/")
        self.ws_url = ws_url or get_ws_url(self.env_mode)
        self.pacing_sec = max(0.0, float(pacing_sec))
        self.timeout = timeout
        self.session = requests.Session()
        self.access_token: Optional[str] = None
        self.token_expires_at: float = 0.0
        self._last_req_ts: float = 0.0

    def _pace(self) -> None:
        if self.pacing_sec <= 0:
            return
        elapsed = time.monotonic() - self._last_req_ts
        if elapsed < self.pacing_sec:
            time.sleep(self.pacing_sec - elapsed)
        self._last_req_ts = time.monotonic()

    def issue_token(self, force: bool = False) -> str:
        now_ts = time.time()
        if not force and self.access_token and now_ts < (self.token_expires_at - 300):
            return self.access_token

        if not self.app_key or not self.secret_key:
            raise RuntimeError("APP_KEY 또는 SECRET_KEY가 입력되지 않았습니다.")

        self._pace()
        url = f"{self.base_url}/oauth2/token"
        headers = {
            "Content-Type": "application/json;charset=UTF-8",
            "api-id": "au10001",
        }
        payload = {
            "grant_type": "client_credentials",
            "appkey": self.app_key,
            "secretkey": self.secret_key,
        }
        resp = self.session.post(url, headers=headers, json=payload, timeout=self.timeout)
        resp.raise_for_status()
        data = resp.json()
        token = data.get("token") or data.get("access_token")
        if not token:
            raise RuntimeError(f"토큰 발급 실패: {data}")
        self.access_token = str(token).replace("Bearer ", "").strip()
        self.token_expires_at = now_ts + (23 * 3600)
        return self.access_token

    def post_tr(self, endpoint: str, api_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
        token = self.issue_token()
        self._pace()
        url = f"{self.base_url}{endpoint}"
        headers = {
            "Content-Type": "application/json;charset=UTF-8",
            "authorization": f"Bearer {token}",
            "cont-yn": "N",
            "next-key": "",
            "api-id": api_id,
        }
        resp = self.session.post(url, headers=headers, json=body, timeout=self.timeout)
        resp.raise_for_status()
        data = resp.json()
        if str(data.get("return_code", "0")) not in ("0", ""):
            raise RuntimeError(f"TR({api_id}) 오류: {data}")
        return data

    async def _fetch_single_condition_isolated_ws_async(
        self,
        token: str,
        cond_name: str,
        stex_tp: str = "K",
    ) -> Optional[Tuple[str, List[Dict[str, str]]]]:
        """조건식 1개당 독립된 웹소켓 연결(LOGIN -> CNSRLST -> CNSRREQ)로 조회."""
        async with websockets.connect(self.ws_url, open_timeout=15) as ws:
            await ws.send(json.dumps({"trnm": "LOGIN", "token": token}))

            matched_seq: Optional[str] = None
            req_sent = False
            hits: List[Dict[str, str]] = []
            seen: set[str] = set()

            for _ in range(30):
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=15)
                except asyncio.TimeoutError:
                    break
                msg = json.loads(raw)
                trnm = msg.get("trnm")
                ret_code = str(msg.get("return_code", "0"))

                if trnm == "LOGIN":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"웹소켓 LOGIN 실패: {msg}")
                    await ws.send(json.dumps({"trnm": "CNSRLST"}))

                elif trnm == "CNSRLST":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"조건검색 목록(CNSRLST) 실패: {msg}")
                    cond_map: Dict[str, str] = {}
                    for item in msg.get("data") or []:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            cond_map[str(item[1]).strip()] = str(item[0]).strip()
                        elif isinstance(item, dict):
                            nm = str(item.get("name", "")).strip()
                            sq = str(item.get("seq", "")).strip()
                            if nm and sq:
                                cond_map[nm] = sq

                    matched_seq = cond_map.get(cond_name)
                    if not matched_seq:
                        for k, v in cond_map.items():
                            if cond_name in k:
                                matched_seq = v
                                break

                    if not matched_seq:
                        return None

                    if not req_sent:
                        req_sent = True
                        await ws.send(
                            json.dumps(
                                {
                                    "trnm": "CNSRREQ",
                                    "seq": str(matched_seq),
                                    "search_type": "0",
                                    "stex_tp": stex_tp,
                                    "cont_yn": "N",
                                    "next_key": "",
                                }
                            )
                        )

                elif trnm == "CNSRREQ":
                    if ret_code not in ("0", ""):
                        break
                    rows = msg.get("data") or []
                    for r in rows:
                        if isinstance(r, dict):
                            code = normalize_code(r.get("9001") or r.get("jmcode"))
                            name = str(r.get("302") or "").strip()
                        else:
                            code = normalize_code(r)
                            name = ""
                        if code and code not in seen:
                            seen.add(code)
                            hits.append({"code": code, "name": name or code})
                    break

            if matched_seq is None:
                return None
            return str(matched_seq), hits

    async def _fetch_multiple_conditions_ws_async(
        self,
        condition_names: List[str],
        stex_tp: str = "K",
    ) -> Dict[str, Tuple[str, List[Dict[str, str]]]]:
        token = self.issue_token()
        clean_targets: List[str] = []
        for c in condition_names:
            s = str(c or "").strip()
            if s and s not in clean_targets:
                clean_targets.append(s)

        results: Dict[str, Tuple[str, List[Dict[str, str]]]] = {}
        for idx, cond_name in enumerate(clean_targets):
            if idx > 0:
                await asyncio.sleep(0.5)
            res = await self._fetch_single_condition_isolated_ws_async(
                token=token,
                cond_name=cond_name,
                stex_tp=stex_tp,
            )
            if res is not None:
                results[cond_name] = res

        return results

    def get_condition_hits(
        self,
        condition_name: str = CONDITION_NAME,
        stex_tp: str = "K",
        seq_override: Optional[str] = None,
    ) -> Tuple[str, List[Dict[str, str]]]:
        res_map = asyncio.run(
            self._fetch_multiple_conditions_ws_async(
                condition_names=[condition_name],
                stex_tp=stex_tp,
            )
        )
        if condition_name not in res_map:
            raise RuntimeError(f"조건검색명 '{condition_name}'을 찾지 못했습니다.")
        return res_map[condition_name]

    def get_multi_condition_hits(
        self,
        condition_names: List[str],
        stex_tp: str = "K",
    ) -> Dict[str, Tuple[str, List[Dict[str, str]]]]:
        return asyncio.run(
            self._fetch_multiple_conditions_ws_async(
                condition_names=condition_names,
                stex_tp=stex_tp,
            )
        )

    def get_daily_chart(self, stk_cd: str, base_dt: Optional[str] = None) -> List[Dict[str, Any]]:
        data = self.post_tr(
            endpoint="/api/dostk/chart",
            api_id="ka10081",
            body={
                "stk_cd": normalize_code(stk_cd),
                "base_dt": base_dt or today_str(),
                "upd_stkpc_tp": "1",
            },
        )
        rows = data.get("stk_dt_pole_chart_qry") or []
        valid_rows = [
            r for r in rows if isinstance(r, dict) and is_regular_market_row(r)
        ]
        valid_rows.sort(key=lambda r: re.sub(r"[^0-9]", "", str(r.get("dt", ""))))
        return valid_rows

    def fetch_daily_candles(self, stk_cd: str, base_dt: Optional[str] = None) -> pd.DataFrame:
        valid_rows = self.get_daily_chart(stk_cd=stk_cd, base_dt=base_dt)
        if not valid_rows:
            return pd.DataFrame()

        records: List[Dict[str, Any]] = []
        for r in valid_rows:
            dt_digits = re.sub(r"[^0-9]", "", str(r.get("dt", "")).strip())
            open_p = abs_price(r.get("open_pric"))
            high_p = abs_price(r.get("high_pric"))
            low_p = abs_price(r.get("low_pric"))
            close_p = abs_price(r.get("cur_prc") or r.get("close_pric"))
            vol = to_float(r.get("trde_qty"))

            if dt_digits and close_p is not None and close_p > 0:
                valid_open = open_p if (open_p is not None and open_p > 0) else close_p
                valid_high = high_p if (high_p is not None and high_p > 0) else close_p
                valid_low = low_p if (low_p is not None and low_p > 0) else close_p
                # 정규장 고가/저가 정합성 보정
                max_bound = max(valid_open, valid_close := close_p, valid_high)
                min_bound = min(valid_open, valid_close, valid_low)
                records.append(
                    {
                        "date": dt_digits,
                        "open": valid_open,
                        "high": max_bound,
                        "low": min_bound,
                        "close": valid_close,
                        "volume": vol if vol is not None else 0.0,
                    }
                )

        if not records:
            return pd.DataFrame()

        df = pd.DataFrame(records)
        df = df.drop_duplicates(subset=["date"], keep="last")
        df = df.sort_values("date", ascending=True).reset_index(drop=True)
        return df


# ==============================================================================
# 4. 엔벨로프 및 '분빨파관련' 6개월 우하향 추세선 돌파 + a회귀 분석 로직
# ==============================================================================
def evaluate_envelope_signals(
    df: pd.DataFrame,
    period: int = ENVELOPE_PERIOD,
    pct: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
) -> Optional[Dict[str, Any]]:
    if df is None or df.empty:
        return None

    work = df.copy().sort_values("date", ascending=True).reset_index(drop=True)
    effective_period = min(period, len(work))
    work["ma"] = work["close"].rolling(window=effective_period, min_periods=1).mean()
    work["upper"] = work["ma"] * (1.0 + pct / 100.0)
    work["lower"] = work["ma"] * (1.0 - pct / 100.0)
    work["upper_above"] = work["close"] > work["upper"]
    work["lower_break_type"] = [
        classify_lower_break_type(o, c, l)
        for o, c, l in zip(work["open"], work["close"], work["lower"])
    ]
    work["lower_broken"] = work["lower_break_type"].notna()

    latest = work.iloc[-1]
    latest_close = float(latest["close"])
    latest_open = float(latest["open"])
    latest_low = float(latest["low"])
    latest_upper = float(latest["upper"])
    latest_lower = float(latest["lower"])
    latest_ma = float(latest["ma"])
    latest_date = str(latest["date"])

    upper_now = bool(latest["upper_above"])
    prev_slice = work.iloc[-(lookback_days + 1) : -1] if len(work) > 1 else work.iloc[0:0]
    upper_prev_days = prev_slice[prev_slice["upper_above"]]

    upper_recent_break = (not upper_now) and (not upper_prev_days.empty)
    upper_passed = upper_now or upper_recent_break

    if upper_now:
        upper_status = "상단 상회 중"
        upper_break_date = latest_date
    elif upper_recent_break:
        upper_status = f"이전 {lookback_days}일 내 돌파"
        upper_break_date = str(upper_prev_days.iloc[-1]["date"])
    else:
        upper_status = "영웅문 상단 검색"
        upper_break_date = ""

    upper_gap_pct = (
        ((latest_close - latest_upper) / latest_upper) * 100.0 if latest_upper > 0 else 0.0
    )

    lower_now_type = latest["lower_break_type"]
    lower_now = lower_now_type is not None
    lower_prev_days = prev_slice[prev_slice["lower_broken"]]

    lower_recent_break = (not lower_now) and (not lower_prev_days.empty)

    if lower_now:
        lower_status = "하단 하회 중"
        lower_break_date = latest_date
        lower_break_type = str(lower_now_type)
    elif lower_recent_break:
        lower_status = f"이전 {lookback_days}일 내 이탈"
        last_lower_row = lower_prev_days.iloc[-1]
        lower_break_date = str(last_lower_row["date"])
        lower_break_type = str(last_lower_row["lower_break_type"])
    else:
        lower_status = "영웅문 하단 검색"
        lower_break_date = ""
        lower_break_type = "-"

    lower_gap_pct = (
        ((latest_close - latest_lower) / latest_lower) * 100.0 if latest_lower > 0 else 0.0
    )

    prev_close = float(work.iloc[-2]["close"]) if len(work) >= 2 else latest_close
    change_rate = ((latest_close - prev_close) / prev_close) * 100.0 if prev_close > 0 else 0.0

    return {
        "latest_date": format_yyyymmdd(latest_date),
        "open_price": round(latest_open, 2),
        "low_price": round(latest_low, 2),
        "close_price": round(latest_close, 2),
        "change_rate": round(change_rate, 2),
        "ma20": round(latest_ma, 2),
        "upper_price": round(latest_upper, 2),
        "upper_gap_pct": round(upper_gap_pct, 2),
        "upper_status": upper_status,
        "upper_now": upper_now,
        "upper_recent_break": upper_recent_break,
        "upper_break_date": format_yyyymmdd(upper_break_date) if upper_break_date else "-",
        "upper_passed": upper_passed,
        "lower_price": round(latest_lower, 2),
        "lower_gap_pct": round(lower_gap_pct, 2),
        "lower_break_type": lower_break_type,
        "lower_status": lower_status,
        "lower_now": lower_now,
        "lower_recent_break": lower_recent_break,
        "lower_break_date": format_yyyymmdd(lower_break_date) if lower_break_date else "-",
        "lower_passed": lower_now or lower_recent_break,
        "volume": int(latest["volume"]),
    }


def evaluate_downtrend_and_a_retest(
    df: pd.DataFrame,
    trend_days: int = TREND_LOOKBACK_DAYS,
    delay_days: int = A_RETEST_DELAY_DAYS,
    tol_pct: float = A_NEAR_TOL_PCT,
) -> Dict[str, Any]:
    """
    1) 최근 약 6개월(120거래일) 정규장 고점(high) 기준 우하향 추세선 상향돌파 여부 판별
    2) ma5 > ma40 > ma20 배열이 새로 시작되는 '첫째 날' 후보 중 가장 낮은 저가(low)를 'a'로 선정
    3) 'a' 발생일 이후 4거래일이 지난 시점부터 최근 봉까지 전체 구간에서
       당일 저가 기준으로 'a'를 지나거나 'a ± 2%' 범위 안에 한 번이라도 닿았는지 판별
    """
    default_out: Dict[str, Any] = {
        "trend_breakout": False,
        "trend_line_price": 0.0,
        "trend_peak1_date": "-",
        "trend_peak2_date": "-",
        "a_price": 0.0,
        "a_date": "-",
        "a_retest_hit": False,
        "a_retest_date": "-",
        "a_gap_pct": 0.0,
        "bunppalpa_status": "미충족",
    }

    if df is None or len(df) < 42:
        return default_out

    work = df.copy().sort_values("date", ascending=True).reset_index(drop=True)
    n = len(work)
    last_idx = n - 1
    latest_close = float(work.loc[last_idx, "close"])
    latest_date = str(work.loc[last_idx, "date"])

    # --- 1. 6개월(약 120거래일) 정규장 고점 우하향 추세선 상향돌파 판별 ---
    win_start = max(0, n - max(20, int(trend_days)))
    sub = work.iloc[win_start:].copy()
    if len(sub) < 5:
        return default_out

    # 최고점(anchor1) 이후 봉들 중 우하향 직선을 그을 수 있는 고점(anchor2) 탐색
    p1_local_pos = int(np.argmax(sub["high"].to_numpy(dtype=float)))
    p1_idx = win_start + p1_local_pos
    p1_high = float(work.loc[p1_idx, "high"])

    trend_broken = False
    best_line_val_at_last: Optional[float] = None
    best_p1_date = format_yyyymmdd(str(work.loc[p1_idx, "date"]))
    best_p2_date = "-"

    if p1_idx < last_idx:
        # p1 이후 봉에서 가장 높은 고점 또는 스윙 고점을 p2로 선택
        after_p1 = work.iloc[p1_idx + 1 : last_idx]
        if not after_p1.empty:
            p2_idx = int(after_p1["high"].astype(float).idxmax())
            p2_high = float(work.loc[p2_idx, "high"])
            if p2_idx > p1_idx and p2_high < p1_high:
                slope = (p2_high - p1_high) / float(p2_idx - p1_idx)
                # slope < 0 (우하향)
                if slope < 0:
                    line_at_last = p1_high + slope * float(last_idx - p1_idx)
                    best_line_val_at_last = round(float(line_at_last), 2)
                    best_p2_date = format_yyyymmdd(str(work.loc[p2_idx, "date"]))

                    # 직전 봉까지 추세선 아래/근처에 있다가 최근 봉에서 상향돌파했는지 또는 현재 추세선 상향 돌파 상태인지 확인
                    prev_line_val = (
                        p1_high + slope * float((last_idx - 1) - p1_idx)
                        if last_idx - 1 >= p2_idx
                        else p2_high
                    )
                    prev_close = float(work.loc[last_idx - 1, "close"])
                    if line_at_last > 0 and latest_close > line_at_last and (
                        prev_close <= prev_line_val * 1.01
                    ):
                        trend_broken = True

    # --- 2. ma5 > ma40 > ma20 배열의 '첫째 날' 후보 중 최저가 기준 'a' 선정 ---
    work["ma5"] = work["close"].rolling(window=5, min_periods=5).mean()
    work["ma20"] = work["close"].rolling(window=20, min_periods=20).mean()
    work["ma40"] = work["close"].rolling(window=40, min_periods=40).mean()

    valid_ma_mask = (
        work["ma5"].notna() & work["ma20"].notna() & work["ma40"].notna()
    )
    cond_array = valid_ma_mask & (work["ma5"] > work["ma40"]) & (work["ma40"] > work["ma20"])

    # 배열이 '새로 시작되는 첫째 날' (직전 봉은 조건 불충족, 당일 봉은 조건 충족)
    start_indices: List[int] = []
    for idx in range(1, n):
        if bool(cond_array.iloc[idx]) and not bool(cond_array.iloc[idx - 1]):
            start_indices.append(idx)

    # 시작 후보가 없을 경우 이미 배열이 유지 중인 최초 유효 봉 Fallback
    if not start_indices:
        true_pos = [i for i in range(n) if bool(cond_array.iloc[i])]
        if true_pos:
            start_indices.append(true_pos[0])

    if not start_indices:
        return {
            **default_out,
            "trend_breakout": trend_broken,
            "trend_line_price": best_line_val_at_last or 0.0,
            "trend_peak1_date": best_p1_date,
            "trend_peak2_date": best_p2_date,
            "bunppalpa_status": "우하향 돌파" if trend_broken else "미충족",
        }

    # 여러 개의 'a' 후보 중 가장 낮은 저가(low)를 가진 봉 선택
    best_a_idx = min(start_indices, key=lambda i: float(work.loc[i, "low"]))
    a_price = float(work.loc[best_a_idx, "low"])
    a_date = str(work.loc[best_a_idx, "date"])

    # --- 3. 'a' 발생일 이후 4거래일이 지난 시점부터 최근 봉까지 회귀 여부 확인 ---
    check_start_idx = best_a_idx + max(1, int(delay_days)) + 1
    retest_hit = False
    retest_date = "-"

    if a_price > 0 and check_start_idx <= last_idx:
        band_low = a_price * (1.0 - tol_pct / 100.0)
        band_high = a_price * (1.0 + tol_pct / 100.0)

        for k in range(check_start_idx, n):
            day_low = float(work.loc[k, "low"])
            day_high = float(work.loc[k, "high"])
            # 당일 저가 기준 'a'를 지나거나 'a ± 2%' 구간에 닿은 경우
            if day_low <= band_high and day_high >= band_low:
                retest_hit = True
                retest_date = format_yyyymmdd(str(work.loc[k, "date"]))

    gap_to_a_pct = ((latest_close - a_price) / a_price) * 100.0 if a_price > 0 else 0.0
    matched = bool(trend_broken and retest_hit)

    if matched:
        status_label = "우하향 돌파 + a회귀 포착"
    elif trend_broken:
        status_label = "우하향 돌파 (a회귀 대기)"
    elif retest_hit:
        status_label = "a가격 회귀 (추세선 대기)"
    else:
        status_label = "관찰 중"

    return {
        "trend_breakout": trend_broken,
        "trend_line_price": best_line_val_at_last or 0.0,
        "trend_peak1_date": best_p1_date,
        "trend_peak2_date": best_p2_date,
        "a_price": round(a_price, 2),
        "a_date": format_yyyymmdd(a_date),
        "a_retest_hit": retest_hit,
        "a_retest_date": retest_date,
        "a_gap_pct": round(gap_to_a_pct, 2),
        "bunppalpa_status": status_label,
        "_bunppalpa_matched": matched,
        "_latest_date": format_yyyymmdd(latest_date),
    }


def _fallback_stock_row(
    code: str,
    name: str,
    from_u: bool,
    from_l: bool,
    from_b: bool,
    upper_cnt: int,
    lower_cnt: int,
    bunppalpa_cnt: int,
) -> Dict[str, Any]:
    return {
        "종목코드": code,
        "종목명": name,
        "상태": "영웅문 상단 검색" if from_u else ("영웅문 하단 검색" if from_l else "분빨파 검색"),
        "현재가": 0,
        "등락률(%)": 0.0,
        "상단선(20,20)": 0,
        "상단괴리(%)": 0.0,
        "최근돌파일": "-",
        "기준일": "-",
        "거래량": 0,
        "_from_upper_cond": from_u,
        "_from_lower_cond": from_l,
        "_from_bunppalpa_cond": from_b,
        "_is_now": False,
        "_is_recent": False,
        "_upper_passed": from_u,
        "_condition_count": upper_cnt,
        "_lower_condition_count": lower_cnt,
        "_bunppalpa_condition_count": bunppalpa_cnt,
        "_lower_passed": from_l,
        "_lower_status": "영웅문 하단 검색",
        "_lower_break_type": "-",
        "_lower_open": 0,
        "_lower_price": 0,
        "_lower_gap_pct": 0.0,
        "_lower_break_date": "-",
        "_lower_is_now": False,
        "_lower_is_recent": False,
        "_bunppalpa_matched": False,
        "_bunppalpa_status": "데이터 부족",
        "_trend_breakout": False,
        "_trend_line_price": 0.0,
        "_a_price": 0.0,
        "_a_date": "-",
        "_a_retest_hit": False,
        "_a_retest_date": "-",
        "_a_gap_pct": 0.0,
    }


def build_combined_row(
    base_info: Dict[str, Any],
    ev: Dict[str, Any],
    bp: Dict[str, Any],
    from_upper_cond: bool,
    from_lower_cond: bool,
    from_bunppalpa_cond: bool,
    upper_cond_count: int,
    lower_cond_count: int,
    bunppalpa_cond_count: int,
) -> Dict[str, Any]:
    return {
        "종목코드": base_info["code"],
        "종목명": base_info["name"],
        "상태": ev["upper_status"],
        "현재가": ev["close_price"],
        "등락률(%)": ev["change_rate"],
        "상단선(20,20)": ev["upper_price"],
        "상단괴리(%)": ev["upper_gap_pct"],
        "최근돌파일": ev["upper_break_date"],
        "기준일": ev["latest_date"],
        "거래량": ev["volume"],
        "_from_upper_cond": from_upper_cond,
        "_from_lower_cond": from_lower_cond,
        "_from_bunppalpa_cond": from_bunppalpa_cond,
        "_is_now": ev["upper_now"],
        "_is_recent": ev["upper_recent_break"],
        "_upper_passed": from_upper_cond or ev["upper_passed"],
        "_condition_count": upper_cond_count,
        "_lower_condition_count": lower_cond_count,
        "_bunppalpa_condition_count": bunppalpa_cond_count,
        "_lower_passed": from_lower_cond or ev["lower_passed"],
        "_lower_status": ev["lower_status"],
        "_lower_break_type": ev["lower_break_type"],
        "_lower_open": ev["open_price"],
        "_lower_price": ev["lower_price"],
        "_lower_gap_pct": ev["lower_gap_pct"],
        "_lower_break_date": ev["lower_break_date"],
        "_lower_is_now": ev["lower_now"],
        "_lower_is_recent": ev["lower_recent_break"],
        "_bunppalpa_matched": bool(bp.get("_bunppalpa_matched")),
        "_bunppalpa_status": str(bp.get("bunppalpa_status", "미충족")),
        "_trend_breakout": bool(bp.get("trend_breakout")),
        "_trend_line_price": bp.get("trend_line_price", 0.0),
        "_a_price": bp.get("a_price", 0.0),
        "_a_date": bp.get("a_date", "-"),
        "_a_retest_hit": bool(bp.get("a_retest_hit")),
        "_a_retest_date": bp.get("a_retest_date", "-"),
        "_a_gap_pct": bp.get("a_gap_pct", 0.0),
    }


def run_scan_once(
    client: KiwoomScannerClient,
    condition_name: str = CONDITION_NAME,
    lower_condition_name: str = LOWER_CONDITION_NAME,
    bunppalpa_condition_name: str = BUNPPALPA_CONDITION_NAME,
    stex_tp: str = "K",
    period: int = ENVELOPE_PERIOD,
    percent: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
    pacing_sec: float = API_PACING_SEC,
    max_items: int = 0,
    progress_bar: Any = None,
    cond_seq_override: Optional[str] = None,
    progress_callback: Optional[Callable[[int, int, str], None]] = None,
) -> Tuple[str, List[Dict[str, Any]]]:
    client.issue_token(force=False)

    target_names: List[str] = [condition_name]
    for cname in (lower_condition_name, bunppalpa_condition_name):
        if cname and cname not in target_names:
            target_names.append(cname)

    hits_map = client.get_multi_condition_hits(
        condition_names=target_names,
        stex_tp=stex_tp,
    )

    if condition_name not in hits_map:
        raise RuntimeError(f"조건검색명 '{condition_name}'을 찾지 못했습니다.")

    upper_seq, upper_stocks = hits_map[condition_name]
    lower_seq, lower_stocks = hits_map.get(lower_condition_name, ("-", []))
    bunppalpa_seq, bunppalpa_stocks = hits_map.get(bunppalpa_condition_name, ("-", []))

    if max_items and max_items > 0:
        upper_stocks = upper_stocks[:max_items]
        lower_stocks = lower_stocks[:max_items]
        bunppalpa_stocks = bunppalpa_stocks[:max_items]

    upper_codes = {item["code"] for item in upper_stocks}
    lower_codes = {item["code"] for item in lower_stocks}
    bunppalpa_codes = {item["code"] for item in bunppalpa_stocks}

    merged_stocks: List[Dict[str, str]] = []
    seen_codes: set[str] = set()
    for item in upper_stocks + lower_stocks + bunppalpa_stocks:
        c = item["code"]
        if c not in seen_codes:
            seen_codes.add(c)
            merged_stocks.append(item)

    total = len(merged_stocks)
    upper_cnt = len(upper_stocks)
    lower_cnt = len(lower_stocks)
    bunppalpa_cnt = len(bunppalpa_stocks)
    result_rows: List[Dict[str, Any]] = []

    for idx, item in enumerate(merged_stocks, start=1):
        code = item["code"]
        name = item["name"]
        from_u = code in upper_codes
        from_l = code in lower_codes
        from_b = code in bunppalpa_codes

        if progress_callback:
            progress_callback(idx, total, f"{name} ({code}) 일봉 분석 중...")
        if progress_bar is not None and total > 0:
            try:
                progress_bar.progress(min(1.0, idx / total))
            except Exception:
                pass

        try:
            df = client.fetch_daily_candles(code)
            ev = evaluate_envelope_signals(
                df, period=period, pct=percent, lookback_days=lookback_days
            )
            bp = evaluate_downtrend_and_a_retest(df)
            if ev is not None:
                result_rows.append(
                    build_combined_row(
                        {"code": code, "name": name},
                        ev,
                        bp,
                        from_upper_cond=from_u,
                        from_lower_cond=from_l,
                        from_bunppalpa_cond=from_b,
                        upper_cond_count=upper_cnt,
                        lower_cond_count=lower_cnt,
                        bunppalpa_cond_count=bunppalpa_cnt,
                    )
                )
            else:
                result_rows.append(
                    _fallback_stock_row(
                        code, name, from_u, from_l, from_b, upper_cnt, lower_cnt, bunppalpa_cnt
                    )
                )
        except Exception:
            result_rows.append(
                _fallback_stock_row(
                    code, name, from_u, from_l, from_b, upper_cnt, lower_cnt, bunppalpa_cnt
                )
            )

        delay = pacing_sec if pacing_sec > 0 else client.pacing_sec
        if delay > 0 and idx < total:
            time.sleep(delay)

    seq_label = f"상단:{upper_seq} / 하단:{lower_seq} / 분빨파:{bunppalpa_seq}"
    return seq_label, result_rows


def split_sections_rows(
    raw_rows: List[Dict[str, Any]],
) -> Tuple[
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    List[Dict[str, Any]],
    int,
    int,
    int,
]:
    upper_list: List[Dict[str, Any]] = []
    lower_list: List[Dict[str, Any]] = []
    bunppalpa_list: List[Dict[str, Any]] = []

    upper_cond_cnt = 0
    lower_cond_cnt = 0
    bunppalpa_cond_cnt = 0

    for r in raw_rows or []:
        if not isinstance(r, dict):
            continue
        upper_cond_cnt = max(upper_cond_cnt, int(to_float(r.get("_condition_count")) or 0))
        lower_cond_cnt = max(lower_cond_cnt, int(to_float(r.get("_lower_condition_count")) or 0))
        bunppalpa_cond_cnt = max(
            bunppalpa_cond_cnt, int(to_float(r.get("_bunppalpa_condition_count")) or 0)
        )

        from_u = r.get("_from_upper_cond")
        if from_u is True or (from_u is None and r.get("_upper_passed") is True):
            upper_list.append(
                {
                    "종목코드": r.get("종목코드", ""),
                    "종목명": r.get("종목명", ""),
                    "상태": r.get("상태", "영웅문 상단 검색"),
                    "현재가": r.get("현재가", 0),
                    "등락률(%)": r.get("등락률(%)", 0),
                    "상단선(20,20)": r.get("상단선(20,20)", 0),
                    "상단괴리(%)": r.get("상단괴리(%)", 0),
                    "최근돌파일": r.get("최근돌파일", "-"),
                    "기준일": r.get("기준일", "-"),
                    "거래량": r.get("거래량", 0),
                    "_is_now": bool(r.get("_is_now")),
                    "_is_recent": bool(r.get("_is_recent")),
                }
            )

        from_l = r.get("_from_lower_cond")
        if from_l is True or (from_l is None and r.get("_lower_passed") is True):
            lower_list.append(
                {
                    "종목코드": r.get("종목코드", ""),
                    "종목명": r.get("종목명", ""),
                    "상태": r.get("_lower_status", "영웅문 하단 검색"),
                    "이탈기준": r.get("_lower_break_type", "-"),
                    "시가": r.get("_lower_open", 0),
                    "현재가": r.get("현재가", 0),
                    "등락률(%)": r.get("등락률(%)", 0),
                    "하단선(20,20)": r.get("_lower_price", 0),
                    "하단괴리(%)": r.get("_lower_gap_pct", 0),
                    "최근이탈일": r.get("_lower_break_date", "-"),
                    "기준일": r.get("기준일", "-"),
                    "거래량": r.get("거래량", 0),
                    "_is_now": bool(r.get("_lower_is_now")),
                    "_is_recent": bool(r.get("_lower_is_recent")),
                }
            )

        from_b = r.get("_from_bunppalpa_cond")
        if from_b is True:
            bunppalpa_list.append(
                {
                    "종목코드": r.get("종목코드", ""),
                    "종목명": r.get("종목명", ""),
                    "상태": r.get("_bunppalpa_status", "미충족"),
                    "현재가": r.get("현재가", 0),
                    "등락률(%)": r.get("등락률(%)", 0),
                    "추세선가": r.get("_trend_line_price", 0),
                    "기준가a(저가)": r.get("_a_price", 0),
                    "a발생일": r.get("_a_date", "-"),
                    "a괴리(%)": r.get("_a_gap_pct", 0),
                    "회귀일": r.get("_a_retest_date", "-"),
                    "기준일": r.get("기준일", "-"),
                    "거래량": r.get("거래량", 0),
                    "_is_now": bool(r.get("_bunppalpa_matched")),
                    "_is_recent": bool(r.get("_trend_breakout") or r.get("_a_retest_hit")),
                }
            )

    upper_list.sort(
        key=lambda x: (
            0 if x.get("_is_now") else (1 if x.get("_is_recent") else 2),
            -(to_float(x.get("상단괴리(%)")) or -999.0),
        )
    )
    lower_list.sort(
        key=lambda x: (
            0 if x.get("_is_now") else (1 if x.get("_is_recent") else 2),
            (to_float(x.get("하단괴리(%)")) or 999.0),
        )
    )
    bunppalpa_list.sort(
        key=lambda x: (
            0 if x.get("_is_now") else (1 if x.get("_is_recent") else 2),
            abs(to_float(x.get("a괴리(%)")) or 9999.0),
        )
    )
    return upper_list, lower_list, bunppalpa_list, upper_cond_cnt, lower_cond_cnt, bunppalpa_cond_cnt


# ==============================================================================
# 5. 스냅샷 로드
# ==============================================================================
def _is_valid_snapshot(data: Any) -> bool:
    return isinstance(data, dict) and isinstance(data.get("rows"), list)


def load_snapshot_from_local(path: str = DEFAULT_SNAPSHOT_PATH) -> Optional[Dict[str, Any]]:
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if _is_valid_snapshot(data) else None
    except Exception:
        return None


def load_snapshot_from_url(url: str, timeout: int = 10) -> Optional[Dict[str, Any]]:
    if not is_valid_http_url(url):
        return None
    sep = "&" if "?" in url else "?"
    bust_url = f"{url}{sep}_t={int(time.time())}"
    resp = requests.get(bust_url, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    return data if _is_valid_snapshot(data) else None


def load_initial_snapshot(snapshot_url: str) -> Optional[Dict[str, Any]]:
    if is_valid_http_url(snapshot_url):
        try:
            remote = load_snapshot_from_url(snapshot_url)
            if remote:
                return remote
        except Exception:
            pass
    return load_snapshot_from_local(DEFAULT_SNAPSHOT_PATH)


# ==============================================================================
# 6. Streamlit UI 렌더링
# ==============================================================================
def _clean_display_df(rows: List[Dict[str, Any]], columns: List[str]) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame(columns=columns)
    df = pd.DataFrame(rows)
    keep_cols = [c for c in columns if c in df.columns]
    return df[keep_cols]


def render_signal_section(
    section_title: str,
    rows: List[Dict[str, Any]],
    condition_count: int,
    now_label: str,
    recent_label: str,
    radio_key: str,
    columns: List[str],
    empty_msg: str,
) -> None:
    st.subheader(section_title)

    now_cnt = sum(1 for r in rows if r.get("_is_now"))
    recent_cnt = sum(1 for r in rows if r.get("_is_recent"))

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("영웅문 포착", f"{condition_count}개")
    c2.metric("전체 불러오기", f"{len(rows)}개")
    c3.metric(now_label, f"{now_cnt}개")
    c4.metric(recent_label, f"{recent_cnt}개")

    filter_choice = st.radio(
        "상태 필터",
        options=["전체 보기", now_label, recent_label],
        horizontal=True,
        key=radio_key,
    )

    if filter_choice == now_label:
        filtered_rows = [r for r in rows if r.get("_is_now")]
    elif filter_choice == recent_label:
        filtered_rows = [r for r in rows if r.get("_is_recent")]
    else:
        filtered_rows = rows

    disp_df = _clean_display_df(filtered_rows, columns)
    if disp_df.empty:
        st.info(empty_msg)
    else:
        st.dataframe(disp_df, width="stretch", hide_index=True)


def render_live_board(cfg: Dict[str, Any]) -> None:
    st.set_page_config(
        page_title=APP_TITLE,
        page_icon="📈",
        layout="wide",
    )

    if "scanner_data" not in st.session_state:
        st.session_state["scanner_data"] = load_initial_snapshot(cfg["snapshot_url"])
    if "last_error" not in st.session_state:
        st.session_state["last_error"] = ""
    if "snapshot_notice" not in st.session_state:
        st.session_state["snapshot_notice"] = ""
    if "local_scan_locked" not in st.session_state:
        st.session_state["local_scan_locked"] = False

    st.title(f"📈 {APP_TITLE}")
    st.caption(APP_SUBTITLE)

    with st.expander("☁️ GitHub 스냅샷 URL 및 자동 새로고침 설정", expanded=False):
        snap_url = st.text_input(
            "GitHub Raw JSON URL (선택 · 비워두면 로컬 스냅샷만 사용)",
            value=cfg["snapshot_url"],
            placeholder="https://raw.githubusercontent.com/.../envelope_scanner_snapshot.json",
        ).strip()

        refresh_labels = {
            0: "끄기 (수동)",
            60: "1분 (60초)",
            180: "3분 (180초)",
            300: "5분 (300초)",
            600: "10분 (600초)",
        }
        refresh_options = [0, 60, 180, 300, 600]
        default_idx = (
            refresh_options.index(cfg["refresh_sec"])
            if cfg["refresh_sec"] in refresh_options
            else 4
        )
        refresh_sec = st.selectbox(
            "화면 자동 갱신 주기",
            options=refresh_options,
            index=default_idx,
            format_func=lambda x: refresh_labels.get(x, f"{x}초"),
        )

        col_u1, col_u2 = st.columns([1, 1])
        with col_u1:
            if st.button("☁️ GitHub 최신 결과 불러오기", width="stretch"):
                st.session_state["local_scan_locked"] = False
                if not is_valid_http_url(snap_url):
                    st.warning("유효한 http/https GitHub Raw JSON URL을 입력해 주세요.")
                else:
                    try:
                        remote_data = load_snapshot_from_url(snap_url)
                        if remote_data:
                            st.session_state["scanner_data"] = remote_data
                            st.session_state["last_error"] = ""
                            st.session_state["snapshot_notice"] = (
                                f"GitHub 스냅샷 반영 완료 ({remote_data.get('scanned_at', '')})"
                            )
                            st.rerun()
                        else:
                            st.warning("원격 JSON에 표시할 종목 데이터가 없습니다.")
                    except Exception as exc:
                        st.error(f"GitHub 스냅샷 불러오기 실패: {exc}")

        with col_u2:
            if st.button("🧹 화면 초기화", width="stretch"):
                st.session_state["scanner_data"] = None
                st.session_state["last_error"] = ""
                st.session_state["snapshot_notice"] = ""
                st.session_state["local_scan_locked"] = False
                st.rerun()

    with st.expander("🔑 로컬 PC 스캔용 API 키 및 조건 설정", expanded=False):
        env_label = st.selectbox(
            "접속 환경",
            options=["real", "mock"],
            index=0 if cfg["env_mode"] == "real" else 1,
            format_func=lambda x: "실전투자 (api.kiwoom.com)" if x == "real" else "모의투자 (mockapi.kiwoom.com)",
        )
        c_k1, c_k2 = st.columns(2)
        with c_k1:
            app_key_input = st.text_input(
                "KIWOOM APP KEY",
                value=cfg["app_key"],
                type="password",
            ).strip()
        with c_k2:
            secret_key_input = st.text_input(
                "KIWOOM SECRET KEY",
                value=cfg["secret_key"],
                type="password",
            ).strip()

        c_n1, c_n2, c_n3 = st.columns(3)
        with c_n1:
            upper_cond_input = st.text_input(
                "상단 조건검색식 이름", value=cfg["upper_cond_name"]
            ).strip()
        with c_n2:
            lower_cond_input = st.text_input(
                "하단 조건검색식 이름", value=cfg["lower_cond_name"]
            ).strip()
        with c_n3:
            bunppalpa_cond_input = st.text_input(
                "분빨파 조건검색식 이름", value=cfg["bunppalpa_cond_name"]
            ).strip()

        c_p1, c_p2, c_p3 = st.columns(3)
        with c_p1:
            period_input = int(
                st.number_input(
                    "이평 기간", min_value=5, max_value=240, value=cfg["env_period"], step=1
                )
            )
        with c_p2:
            pct_input = float(
                st.number_input(
                    "엔벨로프 비율(%)",
                    min_value=1.0,
                    max_value=80.0,
                    value=float(cfg["env_pct"]),
                    step=1.0,
                )
            )
        with c_p3:
            lookback_input = int(
                st.number_input(
                    "이전 돌파/이탈(거래일)",
                    min_value=1,
                    max_value=30,
                    value=cfg["lookback_days"],
                    step=1,
                )
            )

        save_local_chk = st.checkbox(
            "이 PC에 키/설정 저장 (kiwoom_local_keys.json)",
            value=True,
        )

    col_act1, col_act2 = st.columns([2, 1])
    with col_act1:
        run_clicked = st.button("🔍 지금 스캔 실행 (로컬 PC용)", type="primary", width="stretch")
    with col_act2:
        st.caption("등록된 로컬 IP에서 키움 REST API 호출")

    if run_clicked:
        st.session_state["last_error"] = ""
        st.session_state["snapshot_notice"] = ""
        prog_bar = st.progress(0)
        prog_text = st.empty()

        def _on_progress(cur: int, tot: int, msg: str) -> None:
            ratio = min(1.0, cur / tot) if tot > 0 else 0.0
            prog_bar.progress(ratio)
            prog_text.caption(f"[{cur}/{tot}] {msg}")

        try:
            if save_local_chk:
                save_local_keys_file(
                    {
                        "env_mode": env_label,
                        "app_key": app_key_input,
                        "secret_key": secret_key_input,
                        "upper_cond_name": upper_cond_input or CONDITION_NAME,
                        "lower_cond_name": lower_cond_input or LOWER_CONDITION_NAME,
                        "bunppalpa_cond_name": bunppalpa_cond_input or BUNPPALPA_CONDITION_NAME,
                        "env_period": period_input,
                        "env_pct": pct_input,
                        "lookback_days": lookback_input,
                        "snapshot_url": snap_url,
                        "refresh_sec": refresh_sec,
                    }
                )

            client = KiwoomScannerClient(
                app_key=app_key_input,
                secret_key=secret_key_input,
                base_url=get_base_url(env_label),
                ws_url=get_ws_url(env_label),
                env_mode=env_label,
                pacing_sec=API_PACING_SEC,
            )
            seq_val, result_rows = run_scan_once(
                client=client,
                condition_name=upper_cond_input or CONDITION_NAME,
                lower_condition_name=lower_cond_input or LOWER_CONDITION_NAME,
                bunppalpa_condition_name=bunppalpa_cond_input or BUNPPALPA_CONDITION_NAME,
                stex_tp="K",
                period=period_input,
                percent=pct_input,
                lookback_days=lookback_input,
                pacing_sec=API_PACING_SEC,
                max_items=0,
                progress_bar=prog_bar,
                progress_callback=_on_progress,
            )
            snap_payload = {
                "scanned_at": now_str(),
                "seq": seq_val,
                "rows": result_rows,
            }
            save_json_atomic(SNAPSHOT_FILE, snap_payload)
            st.session_state["scanner_data"] = snap_payload
            st.session_state["local_scan_locked"] = True
            st.session_state["snapshot_notice"] = (
                f"로컬 스캔 완료 및 저장 ({snap_payload['scanned_at']})"
            )
            prog_bar.progress(1.0)
            prog_text.caption("스캔 완료!")
            st.rerun()
        except Exception as exc:
            st.session_state["last_error"] = str(exc)
            prog_bar.empty()
            prog_text.empty()

    if st.session_state.get("snapshot_notice"):
        st.success(st.session_state["snapshot_notice"])

    if st.session_state.get("last_error"):
        st.error(f"실행 중 오류가 발생했습니다: {st.session_state['last_error']}")

    data = st.session_state.get("scanner_data")
    if not data:
        st.info(
            "표시할 스냅샷 데이터가 없습니다. "
            "로컬 PC에서는 **🔍 지금 스캔 실행 (로컬 PC용)**을 누르거나, "
            "**☁️ GitHub 스냅샷 URL**을 설정해 주세요."
        )
    else:
        scanned_at = data.get("scanned_at") or data.get("generated_at") or "-"
        seq_val = data.get("seq") or data.get("cond_seq") or "-"
        raw_rows = data.get("rows") or []
        (
            upper_rows,
            lower_rows,
            bunppalpa_rows,
            upper_cnt,
            lower_cnt,
            bunppalpa_cnt,
        ) = split_sections_rows(raw_rows)

        st.markdown(
            f"**마지막 실행:** `{scanned_at}` &nbsp;|&nbsp; "
            f"**조건 seq:** `{seq_val}` &nbsp;|&nbsp; "
            f"**기준:** `({cfg['env_period']}, {cfg['env_pct']:g})` / 이전 `{cfg['lookback_days']}`거래일"
        )

        # 1번째 섹션: 엔벨로프 상단돌파
        render_signal_section(
            section_title="📈 엔벨로프 상단돌파 (영웅문 검색 종목)",
            rows=upper_rows,
            condition_count=upper_cnt,
            now_label="상단 상회 중",
            recent_label=f"이전 {cfg['lookback_days']}일 내 돌파",
            radio_key="upper_filter_radio",
            columns=[
                "종목코드",
                "종목명",
                "상태",
                "현재가",
                "등락률(%)",
                "상단선(20,20)",
                "상단괴리(%)",
                "최근돌파일",
                "기준일",
                "거래량",
            ],
            empty_msg="상단 조건검색에서 포착된 종목이 없습니다.",
        )

        st.divider()

        # 2번째 섹션: 엔벨로프 하단돌파
        render_signal_section(
            section_title="📉 엔벨로프 하단돌파 (영웅문 검색 종목)",
            rows=lower_rows,
            condition_count=lower_cnt,
            now_label="하단 하회 중",
            recent_label=f"이전 {cfg['lookback_days']}일 내 이탈",
            radio_key="lower_filter_radio",
            columns=[
                "종목코드",
                "종목명",
                "상태",
                "이탈기준",
                "시가",
                "현재가",
                "등락률(%)",
                "하단선(20,20)",
                "하단괴리(%)",
                "최근이탈일",
                "기준일",
                "거래량",
            ],
            empty_msg="하단 조건검색에서 포착된 종목이 없습니다.",
        )

        st.divider()

        # 3번째 섹션: 분빨파관련 6개월 우하향 추세선 돌파 + a회귀 포착
        render_signal_section(
            section_title="🎯 분빨파 우하향 돌파 & a가격 회귀 포착",
            rows=bunppalpa_rows,
            condition_count=bunppalpa_cnt,
            now_label="우하향 돌파 + a회귀",
            recent_label="추세선/a접촉 이력",
            radio_key="bunppalpa_filter_radio",
            columns=[
                "종목코드",
                "종목명",
                "상태",
                "현재가",
                "등락률(%)",
                "추세선가",
                "기준가a(저가)",
                "a발생일",
                "a괴리(%)",
                "회귀일",
                "기준일",
                "거래량",
            ],
            empty_msg="'분빨파관련' 조건검색에서 포착된 종목이 없습니다.",
        )

        with st.expander("📋 조건검색 전체 종목 상세 보기", expanded=False):
            if raw_rows:
                df_all = pd.DataFrame(raw_rows)
                all_cols = [
                    "종목코드",
                    "종목명",
                    "상태",
                    "_lower_status",
                    "_bunppalpa_status",
                    "현재가",
                    "등락률(%)",
                    "상단괴리(%)",
                    "_lower_gap_pct",
                    "_a_price",
                    "_a_gap_pct",
                    "기준일",
                    "거래량",
                ]
                keep_all = [c for c in all_cols if c in df_all.columns]
                st.dataframe(df_all[keep_all], width="stretch", hide_index=True)
            else:
                st.write("상세 데이터가 없습니다.")

    if refresh_sec and refresh_sec > 0:
        time.sleep(refresh_sec)
        if is_valid_http_url(snap_url) and not st.session_state.get("local_scan_locked"):
            try:
                remote_data = load_snapshot_from_url(snap_url)
                if remote_data:
                    st.session_state["scanner_data"] = remote_data
            except Exception:
                pass
        st.rerun()


def main() -> None:
    cfg = resolve_initial_config()
    render_live_board(cfg)


if __name__ == "__main__":
    main()