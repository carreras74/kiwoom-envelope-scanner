from __future__ import annotations

import json
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import streamlit as st
import websocket

# ---------------------------------------------------------
# 1. 기본 설정 및 경로 (auto_push_scanner.py 연동 상수)
# ---------------------------------------------------------
st.set_page_config(
    page_title="엔벨로프(20, 20) 상단·하단 통합 스캐너",
    page_icon="📈",
    layout="wide",
)

REPO_DIR = Path(__file__).resolve().parent
LOCAL_KEYS_FILE = REPO_DIR / "kiwoom_local_keys.json"
SNAPSHOT_FILE = REPO_DIR / "envelope_scanner_snapshot.json"
DEFAULT_GITHUB_RAW_URL = (
    "https://raw.githubusercontent.com/carreras74/kiwoom-envelope-scanner/main/envelope_scanner_snapshot.json"
)

HTTP_BASE_URL = "https://api.kiwoom.com"
WS_URL = "wss://api.kiwoom.com:10000/api/websocket"

API_PACING_SEC = 0.35
CONDITION_NAME = "엔벨로프 상단돌파"
ENVELOPE_PERIOD = 20
ENVELOPE_PERCENT = 20.0
LOOKBACK_BREAKOUT_DAYS = 5


# ---------------------------------------------------------
# 2. 공통 유틸리티
# ---------------------------------------------------------
def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def save_json_atomic(target_path: Path, payload: dict[str, Any]) -> None:
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(target_path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp_path, target_path)


def load_local_keys() -> dict[str, str]:
    if LOCAL_KEYS_FILE.exists():
        try:
            data = json.loads(LOCAL_KEYS_FILE.read_text(encoding="utf-8"))
            return {
                "app_key": str(data.get("app_key", "")).strip(),
                "secret_key": str(data.get("secret_key", "")).strip(),
            }
        except Exception:
            pass
    return {"app_key": "", "secret_key": ""}


def save_local_keys(app_key: str, secret_key: str) -> None:
    save_json_atomic(
        LOCAL_KEYS_FILE,
        {"app_key": app_key.strip(), "secret_key": secret_key.strip()},
    )


def load_local_snapshot() -> dict[str, Any] | None:
    if SNAPSHOT_FILE.exists():
        try:
            return json.loads(SNAPSHOT_FILE.read_text(encoding="utf-8"))
        except Exception:
            pass
    return None


def fetch_github_snapshot(raw_url: str) -> dict[str, Any]:
    sep = "&" if "?" in raw_url else "?"
    url_with_ts = f"{raw_url}{sep}t={int(time.time())}"
    resp = requests.get(url_with_ts, timeout=10)
    resp.raise_for_status()
    return resp.json()


# ---------------------------------------------------------
# 3. 키움 REST API & 웹소켓 클라이언트
# ---------------------------------------------------------
class KiwoomScannerClient:
    def __init__(
        self,
        base_url: str = HTTP_BASE_URL,
        ws_url: str = WS_URL,
        app_key: str = "",
        secret_key: str = "",
        pacing_sec: float = API_PACING_SEC,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.ws_url = ws_url
        self.app_key = app_key.strip()
        self.secret_key = secret_key.strip()
        self.pacing_sec = float(pacing_sec)
        self.token: str | None = None

    def get_token(self) -> str:
        if self.token:
            return self.token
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
        resp = requests.post(url, headers=headers, json=payload, timeout=10)
        data = resp.json()
        token = data.get("token") or data.get("access_token")
        if resp.status_code != 200 or not token:
            raise RuntimeError(f"토큰 발급 실패: {data}")
        self.token = str(token)
        return self.token

    def _recv_until_trnm(self, ws: websocket.WebSocket, expected_trnm: str, max_frames: int = 10) -> dict[str, Any]:
        for _ in range(max_frames):
            raw = ws.recv()
            if not raw:
                continue
            parsed = json.loads(raw)
            if isinstance(parsed, dict) and parsed.get("trnm") == expected_trnm:
                return parsed
        return {}

    def get_condition_stocks(self, condition_name: str, stex_tp: str = "K") -> tuple[str, list[dict[str, str]]]:
        token = self.get_token()
        ws = websocket.create_connection(self.ws_url, timeout=15)
        try:
            ws.send(json.dumps({"trnm": "LOGIN", "token": token}))
            login_res = self._recv_until_trnm(ws, "LOGIN")
            ret_code = str(login_res.get("return_code", ""))
            if ret_code not in ("0", ""):
                raise RuntimeError(f"웹소켓 로그인 실패: {login_res}")

            ws.send(json.dumps({"trnm": "CNSRLST"}))
            list_res = self._recv_until_trnm(ws, "CNSRLST")
            cond_list = list_res.get("data", [])

            target_seq: str | None = None
            for item in cond_list:
                if isinstance(item, list) and len(item) >= 2:
                    if str(item[1]).strip() == condition_name.strip():
                        target_seq = str(item[0])
                        break
                elif isinstance(item, dict):
                    if str(item.get("cond_nm", "")).strip() == condition_name.strip():
                        target_seq = str(item.get("seq", ""))
                        break

            if target_seq is None:
                raise RuntimeError(f"조건식 '{condition_name}'을(를) 찾을 수 없습니다.")

            req_payload = {
                "trnm": "CNSRREQ",
                "seq": target_seq,
                "search_type": "0",
                "stex_tp": stex_tp,
            }
            ws.send(json.dumps(req_payload))
            search_res = self._recv_until_trnm(ws, "CNSRREQ")
            raw_stocks = search_res.get("data", [])

            stocks: list[dict[str, str]] = []
            for row in raw_stocks:
                if isinstance(row, dict):
                    code = str(row.get("stk_cd", row.get("code", ""))).replace("A", "").strip()
                    name = str(row.get("stk_nm", row.get("name", ""))).strip()
                    if code:
                        stocks.append({"code": code, "name": name})
                elif isinstance(row, list) and len(row) >= 2:
                    code = str(row[0]).replace("A", "").strip()
                    name = str(row[1]).strip()
                    if code:
                        stocks.append({"code": code, "name": name})

            return target_seq, stocks
        finally:
            ws.close()

    def fetch_daily_chart(self, stk_cd: str, base_dt: str) -> pd.DataFrame:
        token = self.get_token()
        url = f"{self.base_url}/api/dostk/chart"
        headers = {
            "Content-Type": "application/json;charset=UTF-8",
            "authorization": f"Bearer {token}",
            "api-id": "ka10081",
        }
        payload = {
            "stk_cd": stk_cd,
            "base_dt": base_dt,
            "upd_stkpc_tp": "1",
        }
        resp = requests.post(url, headers=headers, json=payload, timeout=10)
        data = resp.json()
        rows = data.get("stk_dt_pole_chart_qry", [])
        if not rows:
            return pd.DataFrame()

        parsed: list[dict[str, Any]] = []
        for r in rows:
            dt_str = str(r.get("dt", "")).strip()
            if not dt_str:
                continue
            parsed.append({
                "date": dt_str,
                "open": abs(float(r.get("open_pric", 0))),
                "high": abs(float(r.get("high_pric", 0))),
                "low": abs(float(r.get("low_pric", 0))),
                "close": abs(float(r.get("cur_prc", 0))),
                "volume": abs(int(float(r.get("trde_qty", 0)))),
            })

        df = pd.DataFrame(parsed)
        if df.empty:
            return df

        df = df.drop_duplicates(subset=["date"]).sort_values("date", ascending=True).reset_index(drop=True)
        return df


# ---------------------------------------------------------
# 4. 엔벨로프(20, 20) 상단·하단 판별 및 스캔 실행
# ---------------------------------------------------------
def evaluate_envelope_signals(
    df: pd.DataFrame,
    period: int = ENVELOPE_PERIOD,
    percent: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
) -> dict[str, Any] | None:
    if df is None or len(df) < period + lookback_days:
        return None

    work = df.copy()
    work["ma"] = work["close"].rolling(window=period).mean()
    work["upper"] = work["ma"] * (1.0 + percent / 100.0)
    work["lower"] = work["ma"] * (1.0 - percent / 100.0)

    valid = work.dropna(subset=["ma", "upper", "lower"]).reset_index(drop=True)
    if len(valid) < lookback_days + 1:
        return None

    today = valid.iloc[-1]
    prev_days = valid.iloc[-(lookback_days + 1):-1]

    t_date = str(today["date"])
    t_open = float(today["open"])
    t_high = float(today["high"])
    t_low = float(today["low"])
    t_close = float(today["close"])
    t_ma = float(today["ma"])
    t_upper = float(today["upper"])
    t_lower = float(today["lower"])

    upper_now = (t_close > 0) and (t_close > t_upper)
    upper_recent_dates: list[str] = []
    for _, row in prev_days.iterrows():
        r_close = float(row["close"])
        r_high = float(row["high"])
        r_upper = float(row["upper"])
        if (r_close > 0 and r_close > r_upper) or (r_high > 0 and r_high > r_upper):
            upper_recent_dates.append(str(row["date"]))
    upper_recent = (not upper_now) and (len(upper_recent_dates) > 0)

    # 하단 이탈: 20% 하단선(lower)보다 아래(<)일 때만 판별
    lower_open_break = (t_open > 0) and (t_open < t_lower)
    lower_close_break = (t_close > 0) and (t_close < t_lower)
    lower_now = lower_open_break or lower_close_break

    lower_recent_dates: list[str] = []
    for _, row in prev_days.iterrows():
        r_open = float(row["open"])
        r_close = float(row["close"])
        r_lower = float(row["lower"])
        if (r_open > 0 and r_open < r_lower) or (r_close > 0 and r_close < r_lower):
            lower_recent_dates.append(str(row["date"]))
    lower_recent = (not lower_now) and (len(lower_recent_dates) > 0)

    if lower_open_break and lower_close_break:
        lower_reason = "시가·종가 하단선 하회"
    elif lower_open_break:
        lower_reason = "시가 하단선 하회"
    elif lower_close_break:
        lower_reason = "종가 하단선 하회"
    elif lower_recent:
        lower_reason = f"최근 {lookback_days}일 내 하회({lower_recent_dates[-1]})"
    else:
        lower_reason = "-"

    upper_diff_pct = ((t_close - t_upper) / t_upper * 100.0) if t_upper > 0 else 0.0
    lower_diff_pct = ((t_close - t_lower) / t_lower * 100.0) if t_lower > 0 else 0.0

    return {
        "date": t_date,
        "open": int(t_open),
        "high": int(t_high),
        "low": int(t_low),
        "close": int(t_close),
        "ma": round(t_ma, 1),
        "upper": round(t_upper, 1),
        "lower": round(t_lower, 1),
        "upper_diff_pct": round(upper_diff_pct, 2),
        "lower_diff_pct": round(lower_diff_pct, 2),
        "upper_passed": upper_now or upper_recent,
        "upper_now": upper_now,
        "upper_recent": upper_recent,
        "upper_status": (
            "상단 상회 중"
            if upper_now
            else (f"{lookback_days}일 내 돌파({upper_recent_dates[-1]})" if upper_recent else "미해당")
        ),
        "lower_passed": lower_now or lower_recent,
        "lower_now": lower_now,
        "lower_recent": lower_recent,
        "lower_reason": lower_reason,
        "lower_status": (
            "하단 하회 중"
            if lower_now
            else (f"{lookback_days}일 내 이탈({lower_recent_dates[-1]})" if lower_recent else "미해당")
        ),
    }


def run_scan_once(
    client: KiwoomScannerClient,
    condition_name: str = CONDITION_NAME,
    stex_tp: str = "K",
    period: int = ENVELOPE_PERIOD,
    percent: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
    pacing_sec: float = API_PACING_SEC,
    max_items: int = 0,
    progress_bar: Any = None,
) -> tuple[str, list[dict[str, Any]]]:
    seq_val, stocks = client.get_condition_stocks(condition_name=condition_name, stex_tp=stex_tp)
    if max_items and max_items > 0:
        stocks = stocks[:max_items]

    base_dt = datetime.now().strftime("%Y%m%d")
    total = len(stocks)
    rows: list[dict[str, Any]] = []

    for idx, item in enumerate(stocks):
        code = item["code"]
        name = item["name"]
        if progress_bar is not None:
            progress_bar.progress((idx + 1) / max(total, 1), text=f"({idx + 1}/{total}) {name} ({code}) 분석 중...")

        try:
            df = client.fetch_daily_chart(stk_cd=code, base_dt=base_dt)
            sig = evaluate_envelope_signals(
                df=df,
                period=period,
                percent=percent,
                lookback_days=lookback_days,
            )
            if sig:
                rows.append({
                    "종목코드": code,
                    "종목명": name,
                    "total_captured": total,
                    **sig,
                })
        except Exception:
            pass

        if pacing_sec > 0:
            time.sleep(pacing_sec)

    if progress_bar is not None:
        progress_bar.empty()

    return seq_val, rows


# ---------------------------------------------------------
# 5. 스냅샷 정규화 (auto_push_scanner.py 형식 호환)
# ---------------------------------------------------------
def normalize_snapshot(raw: dict[str, Any] | None) -> dict[str, Any] | None:
    if not raw or not isinstance(raw, dict):
        return None

    if "rows" in raw and isinstance(raw["rows"], list):
        all_rows = raw["rows"]
        total_captured = (
            int(all_rows[0].get("total_captured", len(all_rows)))
            if all_rows and isinstance(all_rows[0], dict)
            else int(raw.get("total_captured", len(all_rows)))
        )
        upper_rows = [r for r in all_rows if r.get("upper_passed")]
        lower_rows = [r for r in all_rows if r.get("lower_passed")]
        return {
            "scanned_at": raw.get("scanned_at", "-"),
            "cond_name": raw.get("cond_name", CONDITION_NAME),
            "cond_seq": raw.get("seq", raw.get("cond_seq", "-")),
            "period": raw.get("period", ENVELOPE_PERIOD),
            "percent": raw.get("percent", ENVELOPE_PERCENT),
            "total_captured": total_captured,
            "upper_rows": upper_rows,
            "lower_rows": lower_rows,
            "all_rows": all_rows,
        }

    return {
        "scanned_at": raw.get("scanned_at", "-"),
        "cond_name": raw.get("cond_name", CONDITION_NAME),
        "cond_seq": raw.get("cond_seq", raw.get("seq", "-")),
        "period": raw.get("period", ENVELOPE_PERIOD),
        "percent": raw.get("percent", ENVELOPE_PERCENT),
        "total_captured": raw.get("total_captured", 0),
        "upper_rows": raw.get("upper_rows", []),
        "lower_rows": raw.get("lower_rows", []),
        "all_rows": raw.get("all_rows", []),
    }


# ---------------------------------------------------------
# 6. Streamlit UI
# ---------------------------------------------------------
if "snapshot" not in st.session_state:
    st.session_state["snapshot"] = normalize_snapshot(load_local_snapshot())
if "last_error" not in st.session_state:
    st.session_state["last_error"] = None

st.title("📈 엔벨로프(20, 20) 상단·하단 통합 스캐너")
st.caption("10분 주기 스냅샷 확인 · 상단선(+20%) 상회 및 하단선(-20%) 시가·종가 하회 이탈 종목 분리 조회")

col_btn1, col_btn2, col_btn3 = st.columns([1.2, 1.2, 1])

with col_btn1:
    run_local_btn = st.button("🔍 지금 스캔 실행 (로컬 PC 전용)", use_container_width=True, type="primary")
with col_btn2:
    fetch_gh_btn = st.button("☁️ GitHub 최신 결과 불러오기 (패드용)", use_container_width=True)
with col_btn3:
    clear_btn = st.button("🧹 화면·오류 초기화", use_container_width=True)

if clear_btn:
    st.session_state["last_error"] = None
    st.rerun()

with st.expander("☁️ GitHub 스냅샷 URL 및 자동 새로고침 설정", expanded=False):
    gh_url = st.text_input("GitHub Raw JSON URL", value=DEFAULT_GITHUB_RAW_URL)
    auto_refresh = st.selectbox("화면 자동 갱신 주기", ["끄기 (수동)", "1분마다", "5분마다", "10분마다"], index=0)

with st.expander("🔑 로컬 PC 스캔용 API 키 및 조건 설정 (패드에서는 건드리지 마세요)", expanded=False):
    saved_keys = load_local_keys()
    in_app_key = st.text_input("APP_KEY", value=saved_keys.get("app_key", ""), type="password")
    in_secret_key = st.text_input("SECRET_KEY", value=saved_keys.get("secret_key", ""), type="password")
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        in_cond_name = st.text_input("조건검색명", value=CONDITION_NAME)
    with c2:
        in_period = st.number_input("Period", min_value=5, max_value=120, value=ENVELOPE_PERIOD)
    with c3:
        in_percent = st.number_input("Percent (%)", min_value=1.0, max_value=50.0, value=ENVELOPE_PERCENT, step=1.0)
    with c4:
        in_sleep = st.number_input("호출간격(초)", min_value=0.1, max_value=2.0, value=API_PACING_SEC, step=0.05)

    if st.button("💾 이 PC에 API 키 저장"):
        save_local_keys(in_app_key, in_secret_key)
        st.success("kiwoom_local_keys.json에 저장되었습니다.")

if fetch_gh_btn:
    try:
        gh_raw = fetch_github_snapshot(gh_url)
        st.session_state["snapshot"] = normalize_snapshot(gh_raw)
        st.session_state["last_error"] = None
        st.toast("GitHub 최신 스냅샷을 불러왔습니다.")
    except Exception as e:
        st.session_state["last_error"] = f"GitHub 불러오기 실패: {e}"

if run_local_btn:
    if not in_app_key or not in_secret_key:
        st.session_state["last_error"] = "APP_KEY와 SECRET_KEY를 먼저 입력해 주세요. (패드에서는 'GitHub 최신 결과 불러오기'를 눌러주세요)"
    else:
        try:
            client = KiwoomScannerClient(
                base_url=HTTP_BASE_URL,
                ws_url=WS_URL,
                app_key=in_app_key,
                secret_key=in_secret_key,
                pacing_sec=float(in_sleep),
            )
            p_bar = st.progress(0, text="종목별 일봉 데이터 분석 중...")
            seq_val, result_rows = run_scan_once(
                client=client,
                condition_name=in_cond_name,
                stex_tp="K",
                period=int(in_period),
                percent=float(in_percent),
                lookback_days=LOOKBACK_BREAKOUT_DAYS,
                pacing_sec=float(in_sleep),
                max_items=0,
                progress_bar=p_bar,
            )
            snap_payload = {
                "scanned_at": now_str(),
                "seq": seq_val,
                "rows": result_rows,
            }
            save_json_atomic(SNAPSHOT_FILE, snap_payload)
            st.session_state["snapshot"] = normalize_snapshot(snap_payload)
            st.session_state["last_error"] = None
            st.toast("로컬 PC 스캔 및 스냅샷 저장이 완료되었습니다.")
        except Exception as e:
            st.session_state["last_error"] = f"스캔 실행 오류: {e}"

if st.session_state["last_error"]:
    st.error(st.session_state["last_error"])

snap = st.session_state.get("snapshot")
if not snap:
    st.info("표시할 스냅샷 데이터가 없습니다. 패드에서는 상단의 **[☁️ GitHub 최신 결과 불러오기]** 버튼을 눌러주세요.")
    st.stop()

st.info(
    f"**마지막 실행:** {snap.get('scanned_at', '-')}  |  "
    f"**조건식:** {snap.get('cond_name', '-')} (seq: {snap.get('cond_seq', '-')})  |  "
    f"**기준:** 엔벨로프({snap.get('period', 20)}, {snap.get('percent', 20)}%)"
)

total_cap = snap.get("total_captured", 0)
upper_rows = snap.get("upper_rows", [])
lower_rows = snap.get("lower_rows", [])

# ---------------------------------------------------------
# [섹션 1] 엔벨로프 상단 돌파 (+20% 위)
# ---------------------------------------------------------
st.markdown("---")
st.subheader("📈 엔벨로프 상단돌파 (+20% 상단선 상회)")

u_now_cnt = sum(1 for r in upper_rows if r.get("upper_now"))
u_rec_cnt = sum(1 for r in upper_rows if r.get("upper_recent"))

m1, m2, m3, m4 = st.columns(4)
m1.metric("조건검색 포착", f"{total_cap}개")
m2.metric("상단 최종 통과", f"{len(upper_rows)}개")
m3.metric("현재 상단 상회 중", f"{u_now_cnt}개")
m4.metric("이전 5일 내 돌파", f"{u_rec_cnt}개")

u_filter = st.radio("상단 보기 필터", ["전체 통과", "상단 상회 중", "이전 5일 내 돌파"], horizontal=True, key="u_filter")
filtered_upper = upper_rows
if u_filter == "상단 상회 중":
    filtered_upper = [r for r in upper_rows if r.get("upper_now")]
elif u_filter == "이전 5일 내 돌파":
    filtered_upper = [r for r in upper_rows if r.get("upper_recent")]

if filtered_upper:
    df_u = pd.DataFrame(filtered_upper)
    show_cols_u = ["종목코드", "종목명", "upper_status", "close", "upper", "upper_diff_pct", "ma", "date"]
    df_u_view = df_u[[c for c in show_cols_u if c in df_u.columns]].rename(columns={
        "upper_status": "상태",
        "close": "현재가(종가)",
        "upper": "상단선(+20%)",
        "upper_diff_pct": "상단대비(%)",
        "ma": "20일선",
        "date": "기준일",
    })
    st.dataframe(df_u_view, use_container_width=True, hide_index=True)
else:
    st.write("표시할 상단 돌파 종목이 없습니다.")

# ---------------------------------------------------------
# [섹션 2] 엔벨로프 하단 이탈 (-20% 하단선 아래)
# ---------------------------------------------------------
st.markdown("---")
st.subheader("📉 엔벨로프 하단돌파 (-20% 하단선 시가·종가 하회)")

l_now_cnt = sum(1 for r in lower_rows if r.get("lower_now"))
l_rec_cnt = sum(1 for r in lower_rows if r.get("lower_recent"))

lm1, lm2, lm3, lm4 = st.columns(4)
lm1.metric("조건검색 포착", f"{total_cap}개")
lm2.metric("하단 최종 통과", f"{len(lower_rows)}개")
lm3.metric("현재 하단 하회 중", f"{l_now_cnt}개")
lm4.metric("이전 5일 내 이탈", f"{l_rec_cnt}개")

l_filter = st.radio("하단 보기 필터", ["전체 통과", "하단 하회 중", "이전 5일 내 이탈"], horizontal=True, key="l_filter")
filtered_lower = lower_rows
if l_filter == "하단 하회 중":
    filtered_lower = [r for r in lower_rows if r.get("lower_now")]
elif l_filter == "이전 5일 내 이탈":
    filtered_lower = [r for r in lower_rows if r.get("lower_recent")]

if filtered_lower:
    df_l = pd.DataFrame(filtered_lower)
    show_cols_l = ["종목코드", "종목명", "lower_status", "lower_reason", "open", "close", "low", "lower", "lower_diff_pct", "ma", "date"]
    df_l_view = df_l[[c for c in show_cols_l if c in df_l.columns]].rename(columns={
        "lower_status": "상태",
        "lower_reason": "이탈기준",
        "open": "시가",
        "close": "현재가(종가)",
        "low": "저가",
        "lower": "하단선(-20%)",
        "lower_diff_pct": "하단대비(%)",
        "ma": "20일선",
        "date": "기준일",
    })
    st.dataframe(df_l_view, use_container_width=True, hide_index=True)
else:
    st.write("표시할 하단 이탈 종목이 없습니다.")

# ---------------------------------------------------------
# [섹션 3] 전체 포착 종목 원본 점검용
# ---------------------------------------------------------
with st.expander("📋 조건검색 전체 종목 상세 보기 (디버깅용)", expanded=False):
    all_rows = snap.get("all_rows", [])
    if all_rows:
        df_all = pd.DataFrame(all_rows)
        cols_all = ["종목코드", "종목명", "open", "close", "ma", "upper", "lower", "upper_status", "lower_status"]
        st.dataframe(df_all[[c for c in cols_all if c in df_all.columns]], use_container_width=True, hide_index=True)
    else:
        st.write("상세 데이터가 없습니다.")

refresh_map = {"1분마다": 60, "5분마다": 300, "10분마다": 600}
if auto_refresh in refresh_map:
    time.sleep(refresh_map[auto_refresh])
    st.rerun()