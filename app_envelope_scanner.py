from __future__ import annotations

import asyncio
import datetime
import json
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import streamlit as st
import websockets

# ==============================================================================
# 1. 기본 설정 및 전략 상수
# ==============================================================================
CONDITION_NAME = "엔벨로프 상단돌파"
IS_MOCK = False
HTTP_BASE_URL = "https://mockapi.kiwoom.com" if IS_MOCK else "https://api.kiwoom.com"
WS_URL = (
    "wss://mockapi.kiwoom.com:10000/api/websocket"
    if IS_MOCK
    else "wss://api.kiwoom.com:10000/api/websocket"
)

ENVELOPE_PERIOD = 20
ENVELOPE_PERCENT = 20.0
LOOKBACK_BREAKOUT_DAYS = 5
API_PACING_SEC = 0.35

SNAPSHOT_FILE = Path("envelope_scanner_snapshot.json")
LOCAL_KEYS_FILE = Path("kiwoom_local_keys.json")
DEFAULT_GITHUB_SNAPSHOT_URL = (
    "https://raw.githubusercontent.com/carreras74/kiwoom-envelope-scanner/main/envelope_scanner_snapshot.json"
)


# ==============================================================================
# 2. 파싱 및 저장/불러오기 유틸리티
# ==============================================================================
def today_str() -> str:
    return datetime.datetime.now().strftime("%Y%m%d")


def now_str() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize_code(raw: Any) -> str:
    s = str(raw or "").strip()
    if "_" in s:
        s = s.split("_", 1)[0]
    if len(s) == 7 and s[0].isalpha():
        s = s[1:]
    return s.zfill(6) if s.isdigit() and len(s) <= 6 else s


def parse_num(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).replace(",", "").strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_abs_num(val: Any) -> float | None:
    num = parse_num(val)
    return abs(num) if num is not None else None


def save_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    tmp_path = path.with_suffix(".tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    tmp_path.replace(path)


def load_json_safe(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def load_github_snapshot(raw_url: str) -> dict[str, Any] | None:
    url = raw_url.strip()
    if not url:
        return None
    cache_bust_url = f"{url}?t={int(time.time())}"
    resp = requests.get(cache_bust_url, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else None


def load_initial_snapshot() -> dict[str, Any]:
    try:
        gh_data = load_github_snapshot(DEFAULT_GITHUB_SNAPSHOT_URL)
        if gh_data and gh_data.get("rows"):
            return gh_data
    except Exception:
        pass
    local_data = load_json_safe(SNAPSHOT_FILE)
    if local_data and local_data.get("rows"):
        return local_data
    return local_data or {"scanned_at": "미실행", "seq": "-", "rows": []}


def load_initial_keys() -> tuple[str, str]:
    env_app = os.getenv("KIWOOM_APP_KEY", "").strip()
    env_sec = os.getenv("KIWOOM_SECRET_KEY", "").strip()
    if env_app and env_sec:
        return env_app, env_sec

    saved = load_json_safe(LOCAL_KEYS_FILE)
    if saved:
        return str(saved.get("app_key", "")).strip(), str(saved.get("secret_key", "")).strip()
    return "", ""


# ==============================================================================
# 3. 키움 REST API & WebSocket 클라이언트
# ==============================================================================
class KiwoomScannerClient:
    def __init__(
        self,
        base_url: str,
        ws_url: str,
        app_key: str,
        secret_key: str,
        pacing_sec: float = 0.35,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.ws_url = ws_url
        self.app_key = app_key.strip()
        self.secret_key = secret_key.strip()
        self.pacing_sec = pacing_sec
        self.session = requests.Session()
        self.access_token: str | None = None
        self.token_expires_at: float = 0.0
        self._last_req_ts: float = 0.0

    def _pace(self) -> None:
        elapsed = time.monotonic() - self._last_req_ts
        if elapsed < self.pacing_sec:
            time.sleep(self.pacing_sec - elapsed)
        self._last_req_ts = time.monotonic()

    def issue_token(self, force: bool = False) -> str:
        now_ts = time.time()
        if not force and self.access_token and now_ts < (self.token_expires_at - 300):
            return self.access_token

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
        resp = self.session.post(url, headers=headers, json=payload, timeout=12)
        resp.raise_for_status()
        data = resp.json()
        token = data.get("token") or data.get("access_token")
        if not token:
            raise RuntimeError(f"토큰 발급 실패: {data}")
        self.access_token = str(token)
        self.token_expires_at = now_ts + (23 * 3600)
        return self.access_token

    def post_tr(self, endpoint: str, api_id: str, body: dict[str, Any], retries: int = 1) -> dict[str, Any]:
        last_err: Exception | None = None
        for attempt in range(retries + 1):
            try:
                token = self.issue_token(force=False)
                self._pace()
                url = f"{self.base_url}{endpoint}"
                headers = {
                    "Content-Type": "application/json;charset=UTF-8",
                    "authorization": f"Bearer {token}",
                    "cont-yn": "N",
                    "next-key": "",
                    "api-id": api_id,
                }
                resp = self.session.post(url, headers=headers, json=body, timeout=12)
                resp.raise_for_status()
                data = resp.json()
                ret_code = str(data.get("return_code", "0"))
                if ret_code not in ("0", ""):
                    raise RuntimeError(f"[{ret_code}] {data.get('return_msg', '')} | {data}")
                return data
            except Exception as e:
                last_err = e
                if attempt < retries:
                    time.sleep(1.0)
        assert last_err is not None
        raise last_err

    async def _fetch_condition_hits_async(
        self,
        condition_name: str,
        stex_tp: str = "K",
    ) -> tuple[str, list[dict[str, str]]]:
        token = self.issue_token()

        async with websockets.connect(self.ws_url, open_timeout=10) as ws:
            await ws.send(json.dumps({"trnm": "LOGIN", "token": token}))

            target_seq: str | None = None
            cnsrlst_sent = False

            for _ in range(25):
                raw = await asyncio.wait_for(ws.recv(), timeout=10)
                msg = json.loads(raw)
                trnm = msg.get("trnm")
                ret_code = str(msg.get("return_code", "0"))

                if trnm == "LOGIN":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"웹소켓 LOGIN 실패: {msg}")
                    if not cnsrlst_sent:
                        cnsrlst_sent = True
                        await ws.send(json.dumps({"trnm": "CNSRLST"}))

                elif trnm == "CNSRLST":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"조건검색 목록(CNSRLST) 실패: {msg}")

                    for item in msg.get("data") or []:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            seq_val, name_val = str(item[0]).strip(), str(item[1]).strip()
                        elif isinstance(item, dict):
                            seq_val = str(item.get("seq", "")).strip()
                            name_val = str(item.get("name", "")).strip()
                        else:
                            continue
                        if name_val == condition_name:
                            target_seq = seq_val
                            break

                    if not target_seq:
                        raise RuntimeError(f"조건검색명 '{condition_name}'을 목록에서 찾지 못했습니다.")

                    await ws.send(
                        json.dumps({
                            "trnm": "CNSRREQ",
                            "seq": target_seq,
                            "search_type": "0",
                            "stex_tp": stex_tp,
                            "cont_yn": "N",
                            "next_key": "",
                        })
                    )

                elif trnm == "CNSRREQ":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"조건검색 요청(CNSRREQ) 오류: {msg}")
                    rows = msg.get("data") or []
                    hits: list[dict[str, str]] = []
                    seen: set[str] = set()
                    for r in rows:
                        if isinstance(r, dict):
                            code = normalize_code(r.get("9001") or r.get("jmcode"))
                            name = str(r.get("302") or "").strip()
                        else:
                            code = normalize_code(r)
                            name = ""
                        if code and code not in seen:
                            seen.add(code)
                            hits.append({"code": code, "name": name})
                    return target_seq or "", hits

            raise RuntimeError("웹소켓 조건검색 응답 대기 시간 초과")

    def fetch_condition_hits(
        self,
        condition_name: str,
        stex_tp: str = "K",
    ) -> tuple[str, list[dict[str, str]]]:
        return asyncio.run(self._fetch_condition_hits_async(condition_name, stex_tp))

    def get_daily_chart(self, stk_cd: str, base_dt: str | None = None) -> list[dict[str, Any]]:
        data = self.post_tr(
            endpoint="/api/dostk/chart",
            api_id="ka10081",
            body={
                "stk_cd": stk_cd,
                "base_dt": base_dt or today_str(),
                "upd_stkpc_tp": "1",
            },
            retries=1,
        )
        rows = data.get("stk_dt_pole_chart_qry") or []
        valid_rows = [r for r in rows if isinstance(r, dict)]
        valid_rows.sort(key=lambda r: str(r.get("dt", "")))
        return valid_rows


# ==============================================================================
# 4. 엔벨로프(20, 20) 상단 돌파 판별 로직
# ==============================================================================
def evaluate_hit_row(
    stk_cd: str,
    hts_name: str,
    daily_rows: list[dict[str, Any]],
    period: int = ENVELOPE_PERIOD,
    percent: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
) -> dict[str, Any]:
    dates: list[str] = []
    closes: list[float] = []
    for r in daily_rows:
        c = parse_abs_num(r.get("cur_prc"))
        if c is not None and c > 0:
            dates.append(str(r.get("dt", "")))
            closes.append(c)

    factor = 1.0 + (percent / 100.0)
    ma_series: list[float | None] = []
    upper_series: list[float | None] = []
    breakout_series: list[bool] = []

    for idx in range(len(closes)):
        if idx + 1 >= period:
            ma_val = sum(closes[idx + 1 - period : idx + 1]) / period
            upper_val = ma_val * factor
            ma_series.append(ma_val)
            upper_series.append(upper_val)
            breakout_series.append(closes[idx] > upper_val)
        else:
            ma_series.append(None)
            upper_series.append(None)
            breakout_series.append(False)

    latest_close = closes[-1] if closes else 0.0
    latest_ma20 = ma_series[-1] if ma_series and ma_series[-1] is not None else 0.0
    latest_upper = upper_series[-1] if upper_series and upper_series[-1] is not None else 0.0

    above_now = bool(breakout_series) and breakout_series[-1]
    recent_flags = breakout_series[-lookback_days:] if breakout_series else []
    recent_dates = dates[-lookback_days:] if dates else []
    recent_5d_breakout = any(recent_flags)

    last_breakout_dt = "-"
    for dt_val, flag in zip(reversed(recent_dates), reversed(recent_flags)):
        if flag:
            last_breakout_dt = dt_val
            break

    passed = bool(above_now or recent_5d_breakout)
    if above_now and recent_5d_breakout:
        status = "상단 상회 중 (최근 돌파)"
    elif above_now:
        status = "상단 상회 중"
    elif recent_5d_breakout:
        status = f"이전 {lookback_days}일 내 돌파"
    else:
        status = "미충족"

    upper_gap_pct = ((latest_close - latest_upper) / latest_upper * 100.0) if latest_upper > 0 else 0.0

    return {
        "종목코드": stk_cd,
        "종목명": hts_name or stk_cd,
        "통과": passed,
        "상태": status,
        "최근종가": int(latest_close),
        "MA20": int(round(latest_ma20)),
        "상단선(20,20)": int(round(latest_upper)),
        "상단괴리(%)": round(upper_gap_pct, 2),
        "최근돌파일": last_breakout_dt,
        "조회시각": now_str(),
    }


def run_scan_once(
    client: KiwoomScannerClient,
    condition_name: str,
    stex_tp: str,
    period: int,
    percent: float,
    lookback_days: int,
    pacing_sec: float,
    max_items: int,
    progress_bar: Any = None,
) -> tuple[str, list[dict[str, Any]]]:
    client.pacing_sec = pacing_sec
    if progress_bar is not None:
        progress_bar.progress(0.05, text="토큰 발급 및 영웅문 조건검색 조회 중...")

    client.issue_token(force=True)
    seq, hits = client.fetch_condition_hits(condition_name=condition_name, stex_tp=stex_tp)
    if max_items > 0:
        hits = hits[:max_items]

    total = max(len(hits), 1)
    rows: list[dict[str, Any]] = []

    for idx, hit in enumerate(hits, start=1):
        code = hit["code"]
        name = hit["name"]
        try:
            daily_rows = client.get_daily_chart(code)
            row = evaluate_hit_row(
                stk_cd=code,
                hts_name=name,
                daily_rows=daily_rows,
                period=period,
                percent=percent,
                lookback_days=lookback_days,
            )
            rows.append(row)
        except Exception as e:
            rows.append({
                "종목코드": code,
                "종목명": name or code,
                "통과": False,
                "상태": f"조회오류: {e}",
                "최근종가": 0,
                "MA20": 0,
                "상단선(20,20)": 0,
                "상단괴리(%)": 0.0,
                "최근돌파일": "-",
                "조회시각": now_str(),
            })

        if progress_bar is not None:
            ratio = min(0.1 + 0.9 * (idx / total), 1.0)
            progress_bar.progress(ratio, text=f"일봉 분석 중 ({idx}/{total}): {name or code}({code})")

    return seq, rows


# ==============================================================================
# 5. Streamlit 화면 구성 (10분 주기 자동 갱신 지원)
# ==============================================================================
def run_streamlit_app() -> None:
    st.set_page_config(page_title=f"{CONDITION_NAME} 스캐너", layout="wide")

    init_app_key, init_secret_key = load_initial_keys()

    if "scanner_data" not in st.session_state:
        st.session_state["scanner_data"] = load_initial_snapshot()

    st.title(f"📈 '{CONDITION_NAME}' 스캐너")
    st.caption("10분 주기 스냅샷 확인 · 엔벨로프(20, 20) 상단 상회 및 이전 5거래일 내 돌파 종목")

    snap = st.session_state["scanner_data"]

    btn1, btn2, btn3 = st.columns([1.3, 1.3, 1.4])
    scan_clicked = btn1.button("🔍 지금 스캔 실행 (로컬 PC용)", type="primary", use_container_width=True)
    gh_reload_clicked = btn2.button("☁️ GitHub 최신 결과 불러오기", use_container_width=True)
    clear_clicked = btn3.button("🧹 화면 초기화", use_container_width=True)

    with st.expander("☁️ GitHub 스냅샷 URL 및 10분 자동 새로고침 설정", expanded=False):
        gh_raw_url = st.text_input(
            "GitHub Raw JSON URL",
            value=DEFAULT_GITHUB_SNAPSHOT_URL,
        )
        refresh_options = [0, 60, 180, 300, 600]
        auto_refresh_sec = st.selectbox(
            "화면 자동 갱신 주기",
            options=refresh_options,
            format_func=lambda x: "끄기 (수동)" if x == 0 else ("10분(600초)마다 자동 갱신" if x == 600 else f"{x}초마다 자동 갱신"),
            index=refresh_options.index(600),
        )

    if gh_reload_clicked:
        try:
            gh_data = load_github_snapshot(gh_raw_url)
            if not gh_data:
                st.warning("GitHub Raw JSON URL을 먼저 입력해 주세요.")
            else:
                st.session_state["scanner_data"] = gh_data
                save_json_atomic(SNAPSHOT_FILE, gh_data)
                st.rerun()
        except Exception as e:
            st.error(f"GitHub 스냅샷 불러오기 실패: {e}")

    if clear_clicked:
        st.session_state["scanner_data"] = {"scanned_at": "초기화됨", "seq": "-", "rows": []}
        st.rerun()

    with st.expander("🔑 로컬 PC 스캔용 API 키 및 조건 설정", expanded=False):
        k1, k2 = st.columns(2)
        app_key = k1.text_input(
            "APP_KEY",
            value=init_app_key,
            type="password",
            placeholder="실전 APP_KEY를 입력하세요",
        )
        secret_key = k2.text_input(
            "SECRET_KEY",
            value=init_secret_key,
            type="password",
            placeholder="실전 SECRET_KEY를 입력하세요",
        )

        c1, c2, c3, c4, c5, c6 = st.columns([2.0, 0.9, 0.9, 1.2, 1.1, 1.1])
        cond_name = c1.text_input("조건검색명", value=CONDITION_NAME)
        stex_tp = c2.selectbox("거래소", options=["K", "A"], index=0)
        period = c3.number_input("Period", min_value=5, max_value=120, value=ENVELOPE_PERIOD, step=1)
        percent = c4.number_input("Percent (%)", min_value=1.0, max_value=100.0, value=ENVELOPE_PERCENT, step=1.0)
        pacing_sec = c5.number_input("호출간격(초)", min_value=0.25, max_value=3.0, value=API_PACING_SEC, step=0.05)
        max_items = c6.number_input("최대종목수(0=전체)", min_value=0, max_value=500, value=0, step=10)

        save_keys_chk = st.checkbox(
            "이 PC 폴더(kiwoom_local_keys.json)에 APP_KEY / SECRET_KEY 저장해 두기",
            value=bool(init_app_key and init_secret_key),
        )

    if scan_clicked:
        clean_app = app_key.strip()
        clean_sec = secret_key.strip()
        if not clean_app or not clean_sec:
            st.error("로컬 스캔을 위해 APP_KEY와 SECRET_KEY를 입력해 주세요.")
        else:
            if save_keys_chk:
                save_json_atomic(LOCAL_KEYS_FILE, {"app_key": clean_app, "secret_key": clean_sec})
            elif LOCAL_KEYS_FILE.exists():
                LOCAL_KEYS_FILE.unlink()

            prog = st.progress(0.0, text="스캔 준비 중...")
            try:
                client = KiwoomScannerClient(
                    base_url=HTTP_BASE_URL,
                    ws_url=WS_URL,
                    app_key=clean_app,
                    secret_key=clean_sec,
                    pacing_sec=float(pacing_sec),
                )
                seq_val, result_rows = run_scan_once(
                    client=client,
                    condition_name=cond_name.strip(),
                    stex_tp=stex_tp,
                    period=int(period),
                    percent=float(percent),
                    lookback_days=int(LOOKBACK_BREAKOUT_DAYS),
                    pacing_sec=float(pacing_sec),
                    max_items=int(max_items),
                    progress_bar=prog,
                )
                prog.empty()

                new_snap = {
                    "scanned_at": now_str(),
                    "seq": seq_val,
                    "rows": result_rows,
                }
                st.session_state["scanner_data"] = new_snap
                save_json_atomic(SNAPSHOT_FILE, new_snap)
                st.rerun()
            except Exception as e:
                prog.empty()
                st.error(f"실행 중 오류가 발생했습니다: {e}")

    @st.fragment(run_every=auto_refresh_sec if auto_refresh_sec > 0 else None)
    def render_live_board(raw_url: str) -> None:
        if auto_refresh_sec > 0 and raw_url.strip():
            try:
                latest = load_github_snapshot(raw_url)
                if latest and latest.get("rows"):
                    st.session_state["scanner_data"] = latest
            except Exception:
                pass

        cur_snap = st.session_state["scanner_data"]
        st.info(f"마지막 실행: **{cur_snap.get('scanned_at', '-')}** | 조건 seq: **{cur_snap.get('seq', '-')}**")

        cur_rows: list[dict[str, Any]] = cur_snap.get("rows") or []
        passed_rows = [r for r in cur_rows if r.get("통과")]
        above_rows = [r for r in passed_rows if "상단 상회 중" in str(r.get("상태", ""))]
        prev5_rows = [r for r in passed_rows if "상단 상회 중" not in str(r.get("상태", ""))]
        error_rows = [r for r in cur_rows if str(r.get("상태", "")).startswith("조회오류")]

        if error_rows:
            st.warning(f"조회오류 {len(error_rows)}건 발생 | 첫 번째 오류 내용: `{error_rows[0].get('상태')}`")

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("조건검색 포착", f"{len(cur_rows)}개", delta=f"오류 {len(error_rows)}개" if error_rows else None)
        m2.metric("최종 통과", f"{len(passed_rows)}개")
        m3.metric("상단 상회 중", f"{len(above_rows)}개")
        m4.metric(f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파", f"{len(prev5_rows)}개")

        st.subheader("✅ 최종 통과 종목 리스트")
        view_filter = st.radio(
            "보기 필터",
            options=["전체 통과", "상단 상회 중", f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파"],
            horizontal=True,
            key="view_filter_radio",
        )

        if view_filter == "상단 상회 중":
            filtered_rows = above_rows
        elif view_filter == f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파":
            filtered_rows = prev5_rows
        else:
            filtered_rows = passed_rows

        if filtered_rows:
            st.dataframe(pd.DataFrame(filtered_rows), use_container_width=True, hide_index=True)
        else:
            st.write("표시할 종목이 없습니다.")

        with st.expander("📋 조건검색 전체 종목 상세 보기", expanded=False):
            if cur_rows:
                st.dataframe(pd.DataFrame(cur_rows), use_container_width=True, hide_index=True)
            else:
                st.write("조회된 데이터가 없습니다.")

    render_live_board(gh_raw_url)


if __name__ == "__main__":
    run_streamlit_app()from __future__ import annotations

import asyncio
import datetime
import json
import os
import time
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import streamlit as st
import websockets

# ==============================================================================
# 1. 기본 설정 및 전략 상수
# ==============================================================================
CONDITION_NAME = "엔벨로프 상단돌파"
IS_MOCK = False
HTTP_BASE_URL = "https://mockapi.kiwoom.com" if IS_MOCK else "https://api.kiwoom.com"
WS_URL = (
    "wss://mockapi.kiwoom.com:10000/api/websocket"
    if IS_MOCK
    else "wss://api.kiwoom.com:10000/api/websocket"
)

ENVELOPE_PERIOD = 20
ENVELOPE_PERCENT = 20.0
LOOKBACK_BREAKOUT_DAYS = 5
API_PACING_SEC = 0.35

SNAPSHOT_FILE = Path("envelope_scanner_snapshot.json")
LOCAL_KEYS_FILE = Path("kiwoom_local_keys.json")
DEFAULT_GITHUB_SNAPSHOT_URL = (
    "https://raw.githubusercontent.com/carreras74/kiwoom-envelope-scanner/main/envelope_scanner_snapshot.json"
)


# ==============================================================================
# 2. 파싱 및 저장/불러오기 유틸리티
# ==============================================================================
def today_str() -> str:
    return datetime.datetime.now().strftime("%Y%m%d")


def now_str() -> str:
    return datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize_code(raw: Any) -> str:
    s = str(raw or "").strip()
    if "_" in s:
        s = s.split("_", 1)[0]
    if len(s) == 7 and s[0].isalpha():
        s = s[1:]
    return s.zfill(6) if s.isdigit() and len(s) <= 6 else s


def parse_num(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).replace(",", "").strip()
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def parse_abs_num(val: Any) -> float | None:
    num = parse_num(val)
    return abs(num) if num is not None else None


def save_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    tmp_path = path.with_suffix(".tmp")
    with tmp_path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    tmp_path.replace(path)


def load_json_safe(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else None
    except Exception:
        return None


def load_github_snapshot(raw_url: str) -> dict[str, Any] | None:
    url = raw_url.strip()
    if not url:
        return None
    cache_bust_url = f"{url}?t={int(time.time())}"
    resp = requests.get(cache_bust_url, timeout=10)
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else None


def load_initial_snapshot() -> dict[str, Any]:
    try:
        gh_data = load_github_snapshot(DEFAULT_GITHUB_SNAPSHOT_URL)
        if gh_data and gh_data.get("rows"):
            return gh_data
    except Exception:
        pass
    local_data = load_json_safe(SNAPSHOT_FILE)
    if local_data and local_data.get("rows"):
        return local_data
    return local_data or {"scanned_at": "미실행", "seq": "-", "rows": []}


def load_initial_keys() -> tuple[str, str]:
    env_app = os.getenv("KIWOOM_APP_KEY", "").strip()
    env_sec = os.getenv("KIWOOM_SECRET_KEY", "").strip()
    if env_app and env_sec:
        return env_app, env_sec

    saved = load_json_safe(LOCAL_KEYS_FILE)
    if saved:
        return str(saved.get("app_key", "")).strip(), str(saved.get("secret_key", "")).strip()
    return "", ""


# ==============================================================================
# 3. 키움 REST API & WebSocket 클라이언트
# ==============================================================================
class KiwoomScannerClient:
    def __init__(
        self,
        base_url: str,
        ws_url: str,
        app_key: str,
        secret_key: str,
        pacing_sec: float = 0.35,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.ws_url = ws_url
        self.app_key = app_key.strip()
        self.secret_key = secret_key.strip()
        self.pacing_sec = pacing_sec
        self.session = requests.Session()
        self.access_token: str | None = None
        self.token_expires_at: float = 0.0
        self._last_req_ts: float = 0.0

    def _pace(self) -> None:
        elapsed = time.monotonic() - self._last_req_ts
        if elapsed < self.pacing_sec:
            time.sleep(self.pacing_sec - elapsed)
        self._last_req_ts = time.monotonic()

    def issue_token(self, force: bool = False) -> str:
        now_ts = time.time()
        if not force and self.access_token and now_ts < (self.token_expires_at - 300):
            return self.access_token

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
        resp = self.session.post(url, headers=headers, json=payload, timeout=12)
        resp.raise_for_status()
        data = resp.json()
        token = data.get("token") or data.get("access_token")
        if not token:
            raise RuntimeError(f"토큰 발급 실패: {data}")
        self.access_token = str(token)
        self.token_expires_at = now_ts + (23 * 3600)
        return self.access_token

    def post_tr(self, endpoint: str, api_id: str, body: dict[str, Any], retries: int = 1) -> dict[str, Any]:
        last_err: Exception | None = None
        for attempt in range(retries + 1):
            try:
                token = self.issue_token(force=False)
                self._pace()
                url = f"{self.base_url}{endpoint}"
                headers = {
                    "Content-Type": "application/json;charset=UTF-8",
                    "authorization": f"Bearer {token}",
                    "cont-yn": "N",
                    "next-key": "",
                    "api-id": api_id,
                }
                resp = self.session.post(url, headers=headers, json=body, timeout=12)
                resp.raise_for_status()
                data = resp.json()
                ret_code = str(data.get("return_code", "0"))
                if ret_code not in ("0", ""):
                    raise RuntimeError(f"[{ret_code}] {data.get('return_msg', '')} | {data}")
                return data
            except Exception as e:
                last_err = e
                if attempt < retries:
                    time.sleep(1.0)
        assert last_err is not None
        raise last_err

    async def _fetch_condition_hits_async(
        self,
        condition_name: str,
        stex_tp: str = "K",
    ) -> tuple[str, list[dict[str, str]]]:
        token = self.issue_token()

        async with websockets.connect(self.ws_url, open_timeout=10) as ws:
            await ws.send(json.dumps({"trnm": "LOGIN", "token": token}))

            target_seq: str | None = None
            cnsrlst_sent = False

            for _ in range(25):
                raw = await asyncio.wait_for(ws.recv(), timeout=10)
                msg = json.loads(raw)
                trnm = msg.get("trnm")
                ret_code = str(msg.get("return_code", "0"))

                if trnm == "LOGIN":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"웹소켓 LOGIN 실패: {msg}")
                    if not cnsrlst_sent:
                        cnsrlst_sent = True
                        await ws.send(json.dumps({"trnm": "CNSRLST"}))

                elif trnm == "CNSRLST":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"조건검색 목록(CNSRLST) 실패: {msg}")

                    for item in msg.get("data") or []:
                        if isinstance(item, (list, tuple)) and len(item) >= 2:
                            seq_val, name_val = str(item[0]).strip(), str(item[1]).strip()
                        elif isinstance(item, dict):
                            seq_val = str(item.get("seq", "")).strip()
                            name_val = str(item.get("name", "")).strip()
                        else:
                            continue
                        if name_val == condition_name:
                            target_seq = seq_val
                            break

                    if not target_seq:
                        raise RuntimeError(f"조건검색명 '{condition_name}'을 목록에서 찾지 못했습니다.")

                    await ws.send(
                        json.dumps({
                            "trnm": "CNSRREQ",
                            "seq": target_seq,
                            "search_type": "0",
                            "stex_tp": stex_tp,
                            "cont_yn": "N",
                            "next_key": "",
                        })
                    )

                elif trnm == "CNSRREQ":
                    if ret_code not in ("0", ""):
                        raise RuntimeError(f"조건검색 요청(CNSRREQ) 오류: {msg}")
                    rows = msg.get("data") or []
                    hits: list[dict[str, str]] = []
                    seen: set[str] = set()
                    for r in rows:
                        if isinstance(r, dict):
                            code = normalize_code(r.get("9001") or r.get("jmcode"))
                            name = str(r.get("302") or "").strip()
                        else:
                            code = normalize_code(r)
                            name = ""
                        if code and code not in seen:
                            seen.add(code)
                            hits.append({"code": code, "name": name})
                    return target_seq or "", hits

            raise RuntimeError("웹소켓 조건검색 응답 대기 시간 초과")

    def fetch_condition_hits(
        self,
        condition_name: str,
        stex_tp: str = "K",
    ) -> tuple[str, list[dict[str, str]]]:
        return asyncio.run(self._fetch_condition_hits_async(condition_name, stex_tp))

    def get_daily_chart(self, stk_cd: str, base_dt: str | None = None) -> list[dict[str, Any]]:
        data = self.post_tr(
            endpoint="/api/dostk/chart",
            api_id="ka10081",
            body={
                "stk_cd": stk_cd,
                "base_dt": base_dt or today_str(),
                "upd_stkpc_tp": "1",
            },
            retries=1,
        )
        rows = data.get("stk_dt_pole_chart_qry") or []
        valid_rows = [r for r in rows if isinstance(r, dict)]
        valid_rows.sort(key=lambda r: str(r.get("dt", "")))
        return valid_rows


# ==============================================================================
# 4. 엔벨로프(20, 20) 상단 돌파 판별 로직
# ==============================================================================
def evaluate_hit_row(
    stk_cd: str,
    hts_name: str,
    daily_rows: list[dict[str, Any]],
    period: int = ENVELOPE_PERIOD,
    percent: float = ENVELOPE_PERCENT,
    lookback_days: int = LOOKBACK_BREAKOUT_DAYS,
) -> dict[str, Any]:
    dates: list[str] = []
    closes: list[float] = []
    for r in daily_rows:
        c = parse_abs_num(r.get("cur_prc"))
        if c is not None and c > 0:
            dates.append(str(r.get("dt", "")))
            closes.append(c)

    factor = 1.0 + (percent / 100.0)
    ma_series: list[float | None] = []
    upper_series: list[float | None] = []
    breakout_series: list[bool] = []

    for idx in range(len(closes)):
        if idx + 1 >= period:
            ma_val = sum(closes[idx + 1 - period : idx + 1]) / period
            upper_val = ma_val * factor
            ma_series.append(ma_val)
            upper_series.append(upper_val)
            breakout_series.append(closes[idx] > upper_val)
        else:
            ma_series.append(None)
            upper_series.append(None)
            breakout_series.append(False)

    latest_close = closes[-1] if closes else 0.0
    latest_ma20 = ma_series[-1] if ma_series and ma_series[-1] is not None else 0.0
    latest_upper = upper_series[-1] if upper_series and upper_series[-1] is not None else 0.0

    above_now = bool(breakout_series) and breakout_series[-1]
    recent_flags = breakout_series[-lookback_days:] if breakout_series else []
    recent_dates = dates[-lookback_days:] if dates else []
    recent_5d_breakout = any(recent_flags)

    last_breakout_dt = "-"
    for dt_val, flag in zip(reversed(recent_dates), reversed(recent_flags)):
        if flag:
            last_breakout_dt = dt_val
            break

    passed = bool(above_now or recent_5d_breakout)
    if above_now and recent_5d_breakout:
        status = "상단 상회 중 (최근 돌파)"
    elif above_now:
        status = "상단 상회 중"
    elif recent_5d_breakout:
        status = f"이전 {lookback_days}일 내 돌파"
    else:
        status = "미충족"

    upper_gap_pct = ((latest_close - latest_upper) / latest_upper * 100.0) if latest_upper > 0 else 0.0

    return {
        "종목코드": stk_cd,
        "종목명": hts_name or stk_cd,
        "통과": passed,
        "상태": status,
        "최근종가": int(latest_close),
        "MA20": int(round(latest_ma20)),
        "상단선(20,20)": int(round(latest_upper)),
        "상단괴리(%)": round(upper_gap_pct, 2),
        "최근돌파일": last_breakout_dt,
        "조회시각": now_str(),
    }


def run_scan_once(
    client: KiwoomScannerClient,
    condition_name: str,
    stex_tp: str,
    period: int,
    percent: float,
    lookback_days: int,
    pacing_sec: float,
    max_items: int,
    progress_bar: Any = None,
) -> tuple[str, list[dict[str, Any]]]:
    client.pacing_sec = pacing_sec
    if progress_bar is not None:
        progress_bar.progress(0.05, text="토큰 발급 및 영웅문 조건검색 조회 중...")

    client.issue_token(force=True)
    seq, hits = client.fetch_condition_hits(condition_name=condition_name, stex_tp=stex_tp)
    if max_items > 0:
        hits = hits[:max_items]

    total = max(len(hits), 1)
    rows: list[dict[str, Any]] = []

    for idx, hit in enumerate(hits, start=1):
        code = hit["code"]
        name = hit["name"]
        try:
            daily_rows = client.get_daily_chart(code)
            row = evaluate_hit_row(
                stk_cd=code,
                hts_name=name,
                daily_rows=daily_rows,
                period=period,
                percent=percent,
                lookback_days=lookback_days,
            )
            rows.append(row)
        except Exception as e:
            rows.append({
                "종목코드": code,
                "종목명": name or code,
                "통과": False,
                "상태": f"조회오류: {e}",
                "최근종가": 0,
                "MA20": 0,
                "상단선(20,20)": 0,
                "상단괴리(%)": 0.0,
                "최근돌파일": "-",
                "조회시각": now_str(),
            })

        if progress_bar is not None:
            ratio = min(0.1 + 0.9 * (idx / total), 1.0)
            progress_bar.progress(ratio, text=f"일봉 분석 중 ({idx}/{total}): {name or code}({code})")

    return seq, rows


# ==============================================================================
# 5. Streamlit 화면 구성 (10분 주기 자동 갱신 지원)
# ==============================================================================
def run_streamlit_app() -> None:
    st.set_page_config(page_title=f"{CONDITION_NAME} 스캐너", layout="wide")

    init_app_key, init_secret_key = load_initial_keys()

    if "scanner_data" not in st.session_state:
        st.session_state["scanner_data"] = load_initial_snapshot()

    st.title(f"📈 '{CONDITION_NAME}' 스캐너")
    st.caption("10분 주기 스냅샷 확인 · 엔벨로프(20, 20) 상단 상회 및 이전 5거래일 내 돌파 종목")

    snap = st.session_state["scanner_data"]

    btn1, btn2, btn3 = st.columns([1.3, 1.3, 1.4])
    scan_clicked = btn1.button("🔍 지금 스캔 실행 (로컬 PC용)", type="primary", use_container_width=True)
    gh_reload_clicked = btn2.button("☁️ GitHub 최신 결과 불러오기", use_container_width=True)
    clear_clicked = btn3.button("🧹 화면 초기화", use_container_width=True)

    with st.expander("☁️ GitHub 스냅샷 URL 및 10분 자동 새로고침 설정", expanded=False):
        gh_raw_url = st.text_input(
            "GitHub Raw JSON URL",
            value=DEFAULT_GITHUB_SNAPSHOT_URL,
        )
        refresh_options = [0, 60, 180, 300, 600]
        auto_refresh_sec = st.selectbox(
            "화면 자동 갱신 주기",
            options=refresh_options,
            format_func=lambda x: "끄기 (수동)" if x == 0 else ("10분(600초)마다 자동 갱신" if x == 600 else f"{x}초마다 자동 갱신"),
            index=refresh_options.index(600),
        )

    if gh_reload_clicked:
        try:
            gh_data = load_github_snapshot(gh_raw_url)
            if not gh_data:
                st.warning("GitHub Raw JSON URL을 먼저 입력해 주세요.")
            else:
                st.session_state["scanner_data"] = gh_data
                save_json_atomic(SNAPSHOT_FILE, gh_data)
                st.rerun()
        except Exception as e:
            st.error(f"GitHub 스냅샷 불러오기 실패: {e}")

    if clear_clicked:
        st.session_state["scanner_data"] = {"scanned_at": "초기화됨", "seq": "-", "rows": []}
        st.rerun()

    with st.expander("🔑 로컬 PC 스캔용 API 키 및 조건 설정", expanded=False):
        k1, k2 = st.columns(2)
        app_key = k1.text_input(
            "APP_KEY",
            value=init_app_key,
            type="password",
            placeholder="실전 APP_KEY를 입력하세요",
        )
        secret_key = k2.text_input(
            "SECRET_KEY",
            value=init_secret_key,
            type="password",
            placeholder="실전 SECRET_KEY를 입력하세요",
        )

        c1, c2, c3, c4, c5, c6 = st.columns([2.0, 0.9, 0.9, 1.2, 1.1, 1.1])
        cond_name = c1.text_input("조건검색명", value=CONDITION_NAME)
        stex_tp = c2.selectbox("거래소", options=["K", "A"], index=0)
        period = c3.number_input("Period", min_value=5, max_value=120, value=ENVELOPE_PERIOD, step=1)
        percent = c4.number_input("Percent (%)", min_value=1.0, max_value=100.0, value=ENVELOPE_PERCENT, step=1.0)
        pacing_sec = c5.number_input("호출간격(초)", min_value=0.25, max_value=3.0, value=API_PACING_SEC, step=0.05)
        max_items = c6.number_input("최대종목수(0=전체)", min_value=0, max_value=500, value=0, step=10)

        save_keys_chk = st.checkbox(
            "이 PC 폴더(kiwoom_local_keys.json)에 APP_KEY / SECRET_KEY 저장해 두기",
            value=bool(init_app_key and init_secret_key),
        )

    if scan_clicked:
        clean_app = app_key.strip()
        clean_sec = secret_key.strip()
        if not clean_app or not clean_sec:
            st.error("로컬 스캔을 위해 APP_KEY와 SECRET_KEY를 입력해 주세요.")
        else:
            if save_keys_chk:
                save_json_atomic(LOCAL_KEYS_FILE, {"app_key": clean_app, "secret_key": clean_sec})
            elif LOCAL_KEYS_FILE.exists():
                LOCAL_KEYS_FILE.unlink()

            prog = st.progress(0.0, text="스캔 준비 중...")
            try:
                client = KiwoomScannerClient(
                    base_url=HTTP_BASE_URL,
                    ws_url=WS_URL,
                    app_key=clean_app,
                    secret_key=clean_sec,
                    pacing_sec=float(pacing_sec),
                )
                seq_val, result_rows = run_scan_once(
                    client=client,
                    condition_name=cond_name.strip(),
                    stex_tp=stex_tp,
                    period=int(period),
                    percent=float(percent),
                    lookback_days=int(LOOKBACK_BREAKOUT_DAYS),
                    pacing_sec=float(pacing_sec),
                    max_items=int(max_items),
                    progress_bar=prog,
                )
                prog.empty()

                new_snap = {
                    "scanned_at": now_str(),
                    "seq": seq_val,
                    "rows": result_rows,
                }
                st.session_state["scanner_data"] = new_snap
                save_json_atomic(SNAPSHOT_FILE, new_snap)
                st.rerun()
            except Exception as e:
                prog.empty()
                st.error(f"실행 중 오류가 발생했습니다: {e}")

    @st.fragment(run_every=auto_refresh_sec if auto_refresh_sec > 0 else None)
    def render_live_board(raw_url: str) -> None:
        if auto_refresh_sec > 0 and raw_url.strip():
            try:
                latest = load_github_snapshot(raw_url)
                if latest and latest.get("rows"):
                    st.session_state["scanner_data"] = latest
            except Exception:
                pass

        cur_snap = st.session_state["scanner_data"]
        st.info(f"마지막 실행: **{cur_snap.get('scanned_at', '-')}** | 조건 seq: **{cur_snap.get('seq', '-')}**")

        cur_rows: list[dict[str, Any]] = cur_snap.get("rows") or []
        passed_rows = [r for r in cur_rows if r.get("통과")]
        above_rows = [r for r in passed_rows if "상단 상회 중" in str(r.get("상태", ""))]
        prev5_rows = [r for r in passed_rows if "상단 상회 중" not in str(r.get("상태", ""))]
        error_rows = [r for r in cur_rows if str(r.get("상태", "")).startswith("조회오류")]

        if error_rows:
            st.warning(f"조회오류 {len(error_rows)}건 발생 | 첫 번째 오류 내용: `{error_rows[0].get('상태')}`")

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("조건검색 포착", f"{len(cur_rows)}개", delta=f"오류 {len(error_rows)}개" if error_rows else None)
        m2.metric("최종 통과", f"{len(passed_rows)}개")
        m3.metric("상단 상회 중", f"{len(above_rows)}개")
        m4.metric(f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파", f"{len(prev5_rows)}개")

        st.subheader("✅ 최종 통과 종목 리스트")
        view_filter = st.radio(
            "보기 필터",
            options=["전체 통과", "상단 상회 중", f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파"],
            horizontal=True,
            key="view_filter_radio",
        )

        if view_filter == "상단 상회 중":
            filtered_rows = above_rows
        elif view_filter == f"이전 {LOOKBACK_BREAKOUT_DAYS}일 내 돌파":
            filtered_rows = prev5_rows
        else:
            filtered_rows = passed_rows

        if filtered_rows:
            st.dataframe(pd.DataFrame(filtered_rows), use_container_width=True, hide_index=True)
        else:
            st.write("표시할 종목이 없습니다.")

        with st.expander("📋 조건검색 전체 종목 상세 보기", expanded=False):
            if cur_rows:
                st.dataframe(pd.DataFrame(cur_rows), use_container_width=True, hide_index=True)
            else:
                st.write("조회된 데이터가 없습니다.")

    render_live_board(gh_raw_url)


if __name__ == "__main__":
    run_streamlit_app()