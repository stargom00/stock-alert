"""일봉 RSI 과매도·과매수 진입 알림 — v3.04.

사용자(2026-12-03): 트레이딩뷰에서 KODEX 코스닥150레버리지(233740) 차트가 Ultimate 전용이라
RSI 알림을 못 건다 → "얼마냐봇에 RSI 알림 추가 … 이거해줘". 선택: 일봉 · 장중 · 30/70.

RSI = 일봉 종가 Wilder RSI(14) — signal_levels.rsi_wilder(트레이딩뷰 ta.rsi와 같은 방식).
데이터 = ma_cross.fetch_daily(KR naver siseJson 일봉) + 지금가 get_stock_data(naver 실시간).

알림 두 가지:
  · 장중 진입(잠정): 어제 종가 RSI ≥ 30 이었는데 "오늘 봉을 지금가로 넣은 RSI" < 30 → 종목·방향마다 하루 1회
    (70은 반대로: 어제 ≤ 70, 지금 > 70)
  · 종가 점검(20:20 KST, ma_cross KR 마감과 같은 시각): 종가 RSI가 30 아래로 들어왔으면 "확정",
    장중 알림이 있었는데 종가 RSI가 다시 30 이상이면 "종가 복귀". 해당 없으면 안 보낸다(로그만).
대상: DATA_DIR/rsi_alert_list.json(`RSI추가`/`RSI삭제`), 없으면 DEFAULT_LIST.

v3.05 사용자(2026-12-07): "코스닥 150레버리지에 rsi30미만, 70이상 알림 … 코스닥 지수기준으로 rsi 30미만, 70 이상으로 바꿔야돼".
→ SIGNAL_SOURCE: 목록의 종목은 그대로 두고 RSI만 지수로 잰다(233740 → 코스닥 지수 KOSDAQ). 레버리지 ETF는 하루 등락이
  2배라 RSI가 지수보다 쉽게 30·70을 넘는다. 데이터 = naver siseJson symbol=KOSDAQ(일봉) + m.stock.naver.com index basic(지금 값).
"""
import os
import requests
from datetime import datetime, timedelta, timezone

from ma_cross import fetch_daily, parse_sise, UA, _read, _write, _data_dir
from signal_levels import rsi_wilder
from trendlines import market_of, market_open, session_date

KST = timezone(timedelta(hours=9))
LEN = int(os.environ.get("RSI_ALERT_LEN", "14"))
LOW = float(os.environ.get("RSI_ALERT_LOW", "30"))
HIGH = float(os.environ.get("RSI_ALERT_HIGH", "70"))
DEFAULT_LIST = ["233740"]
NAMES = {"233740": "KODEX 코스닥150레버리지"}
SIGNAL_SOURCE = {"233740": "KOSDAQ"}         # 종목 → RSI를 잴 지수(v3.05)
INDEX_NAMES = {"KOSDAQ": "코스닥 지수", "KOSPI": "코스피 지수"}


def source_of(t):
    return SIGNAL_SOURCE.get(str(t)[:6])


def fetch_index(sym):
    """naver 지수 일봉 [(date, close)]. 실패 None."""
    try:
        end = datetime.now(KST).date()
        r = requests.get("https://api.finance.naver.com/siseJson.naver",
                         params={"symbol": sym, "requestType": 1, "timeframe": "day",
                                 "startTime": (end - timedelta(days=520)).strftime("%Y%m%d"),
                                 "endTime": end.strftime("%Y%m%d")},
                         headers={**UA, "Referer": "https://finance.naver.com/"}, timeout=10)
        return parse_sise(r.text)
    except Exception as e:
        print(f"[RSI] {sym} 지수 일봉 조회 실패: {e}")
        return None


def index_price(sym):
    """naver 지수 지금 값. 실패 None."""
    try:
        j = requests.get(f"https://m.stock.naver.com/api/index/{sym}/basic", headers=UA, timeout=10).json()
        return float(str(j.get("closePrice")).replace(",", ""))
    except Exception as e:
        print(f"[RSI] {sym} 지수 지금 값 조회 실패: {e}")
        return None


# ── 순수 함수 ─────────────────────────────────────────────────────────
def rsi_last(closes, length=None):
    """closes 전체로 계산한 마지막 RSI. 계산 불가면 None."""
    r = rsi_wilder(closes, length or LEN)
    return r[-1] if r else None


def entered(prev, cur, low=None, high=None):
    """prev → cur 로 기준선을 넘어 들어갔나. 'low' | 'high' | None."""
    low = LOW if low is None else low
    high = HIGH if high is None else high
    if prev is None or cur is None:
        return None
    if prev >= low and cur < low:
        return "low"
    if prev <= high and cur > high:
        return "high"
    return None


def _label(t):
    n = NAMES.get(t[:6])
    return f"<b>{n}</b>({t[:6]})" if n else f"<b>{t}</b>"


def _px(p, market):
    return f"₩{p:,.0f}" if market == "kr" else f"${p:,.2f}"


def _who(t, src):
    """알림 제목줄 — 지수 기준이면 '코스닥 지수 기준 · 종목'."""
    return f"{INDEX_NAMES.get(src, src)} 기준 · {_label(t)}" if src else _label(t)


def _val(v, market, src):
    return f"{v:,.2f}" if src else _px(v, market)


def format_intraday(t, market, price, prev, cur, side, src=None, etf=None):
    lv = LOW if side == "low" else HIGH
    word = "과매도 진입" if side == "low" else "과매수 진입"
    arrow = "아래로" if side == "low" else "위로"
    icon = "📉" if side == "low" else "📈"
    return (f"{icon} <b>일봉 RSI {word}</b> (장중 · 잠정)\n"
            f"· {_who(t, src)} 지금 {_val(price, market, src)} — RSI {cur:.1f} (어제 종가 {prev:.1f}) · {lv:.0f} {arrow}\n"
            + (f"· {NAMES.get(t[:6], t)} 지금 {_px(etf, market)}\n" if src and etf else "")
            + f"· 장중 RSI는 잠정치 — 종가 확정 후 판단 (20:20 종가 점검)")


def format_close(rows, on):
    """rows: [(ticker, market, kind, close, prev, cur)] kind = 'low'|'high'|'fail_low'|'fail_high'."""
    out = [f"📊 <b>일봉 RSI 종가 점검</b> ({on})"]
    for t, mk, kind, close, prev, cur in rows:
        src = source_of(t)
        if kind in ("low", "high"):
            lv = LOW if kind == "low" else HIGH
            w = "과매도" if kind == "low" else "과매수"
            out.append(f"✅ {_who(t, src)} 종가 {_val(close, mk, src)} — RSI {cur:.1f} (어제 {prev:.1f}) · <b>{lv:.0f} {w} 확정</b>")
        else:
            lv = LOW if kind == "fail_low" else HIGH
            out.append(f"↩️ {_who(t, src)} 종가 {_val(close, mk, src)} — 장중 {lv:.0f} 넘었다가 <b>종가 복귀</b> (RSI {cur:.1f})")
    return "\n".join(out)


# ── 저장 ─────────────────────────────────────────────────────────────
def list_path():
    return os.path.join(_data_dir(), "rsi_alert_list.json")


def state_path():
    return os.path.join(_data_dir(), "rsi_alert_state.json")


def load_list():
    lst = _read(list_path(), None)
    return lst if isinstance(lst, list) else list(DEFAULT_LIST)


def edit_list(ticker, add):
    lst = load_list()
    t = ticker.upper()
    if add and t not in lst:
        lst.append(t)
    if not add and t in lst:
        lst.remove(t)
    _write(list_path(), lst)
    return lst


_confirmed_cache = {}


# ── 작업 ─────────────────────────────────────────────────────────────
def check_intraday(get_price, send, now_kst=None, tickers=None, state=None, fetch=fetch_daily, persist=True):
    now = now_kst or datetime.now(KST)
    st = state if state is not None else _read(state_path(), {})
    sent = 0
    for t in (tickers if tickers is not None else load_list()):
        mk = market_of(t)
        if not market_open(mk, now):
            continue
        on = str(session_date(mk, now))
        if st.get(f"{t}:low:intra") == on and st.get(f"{t}:high:intra") == on:
            continue
        src = source_of(t)
        key = (src or t, on)
        if key not in _confirmed_cache:         # 어제까지 확정 종가는 하루 동안 안 바뀐다
            bars = fetch_index(src) if src else fetch(t)
            if bars:
                _confirmed_cache[key] = [c for d, c in bars if str(d) < on]
        confirmed = _confirmed_cache.get(key)
        sig = index_price(src) if src else (get_price(t) or {}).get("price")
        if not sig or not confirmed:
            continue
        prev, cur = rsi_last(confirmed), rsi_last(confirmed + [sig])
        side = entered(prev, cur)
        if side and st.get(f"{t}:{side}:intra") != on:
            st[f"{t}:{side}:intra"] = on
            etf = (get_price(t) or {}).get("price") if src else None
            send(format_intraday(t, mk, sig, prev, cur, side, src=src, etf=etf))
            sent += 1
    if persist:
        _write(state_path(), st)
    return sent


def close_check(send, now_kst=None, tickers=None, state=None, fetch=fetch_daily, persist=True, market="kr"):
    now = now_kst or datetime.now(KST)
    on = session_date(market, now)
    tickers = [t for t in (tickers if tickers is not None else load_list()) if market_of(t) == market]
    if on.weekday() >= 5 or not tickers:
        return None
    st = state if state is not None else _read(state_path(), {})
    rows, skipped = [], []
    for t in tickers:
        if st.get(f"{t}:close") == str(on):
            continue
        src = source_of(t)
        bars = fetch_index(src) if src else fetch(t)
        if not bars or bars[-1][0] != on:       # 휴장·데이터 지연 — 오늘 봉이 없으면 판정 안 함
            skipped.append(t)
            continue
        closes = [c for _, c in bars]
        prev, cur = rsi_last(closes[:-1]), rsi_last(closes)
        side = entered(prev, cur)
        if side:
            rows.append((t, market, side, closes[-1], prev, cur))
        elif st.get(f"{t}:low:intra") == str(on) and cur is not None and cur >= LOW:
            rows.append((t, market, "fail_low", closes[-1], prev, cur))
        elif st.get(f"{t}:high:intra") == str(on) and cur is not None and cur <= HIGH:
            rows.append((t, market, "fail_high", closes[-1], prev, cur))
        st[f"{t}:close"] = str(on)
    print(f"[RSI] {market} {on} 대상 {len(tickers)}종목 중 알림 {len(rows)}건 · 오늘 봉 없음 {skipped}")
    if rows:
        send(format_close(rows, on))
    if persist:
        _write(state_path(), st)
    return rows


def status_text(get_price, now_kst=None, tickers=None, fetch=fetch_daily):
    """텔레그램 `RSI` — 대상 종목의 어제 종가 RSI와 지금가 기준 잠정 RSI."""
    now = now_kst or datetime.now(KST)
    out = [f"📊 <b>일봉 RSI 감시</b> ({LOW:.0f}/{HIGH:.0f})"]
    for t in (tickers if tickers is not None else load_list()):
        mk = market_of(t)
        on = str(session_date(mk, now))
        src = source_of(t)
        price = index_price(src) if src else (get_price(t) or {}).get("price")
        bars = fetch_index(src) if src else fetch(t)
        if not price or not bars:
            out.append(f"· {_who(t, src)} — 조회 실패")
            continue
        confirmed = [c for d, c in bars if str(d) < on]
        prev, cur = rsi_last(confirmed), rsi_last(confirmed + [price])
        if prev is None or cur is None:
            out.append(f"· {_who(t, src)} — 봉 부족")
            continue
        out.append(f"· {_who(t, src)} {_val(price, mk, src)} · RSI 지금 {cur:.1f} (잠정) · 어제 종가 {prev:.1f}")
    return "\n".join(out)


def register(sched, get_price, send):
    def safe(fn, name):
        def run():
            try:
                fn()
            except Exception as e:
                print(f"[RSI] {name} 오류: {e}")
        return run
    sched.every(2).minutes.do(safe(lambda: check_intraday(get_price, send), "장중"))
    sched.every().day.at("20:20", "Asia/Seoul").do(safe(lambda: close_check(send), "KR 종가"))
