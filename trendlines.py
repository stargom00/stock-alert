"""빗각(추세선) 추적 알림 — v2.56.

사용자 지시(2026-11-11): 빗각 600시간 공부 + 추적 종목을 정해 계속 추적, "엔비디아는 진입했는데, 문제는 또 파는자리를 모른다는거야.
그래서 추적이 필요함" → (선 근처·돌파·이탈을 봇이 대신 지켜보는 제안에) "응."

선 정의: trendlines.json (두 점 = [날짜, 가격]). 값 계산은 로그 차트 직선(두 점 사이를 달력 일수로 로그 보간·연장) — 수평선은 두 가격이 같다.
알림:
  · 접근: 장중 현재가가 선 ±NEAR_PCT 안 → 선마다 하루 1회
  · 종가 판정: 장 마감 뒤 하루 1번 요약(선 값·종가·거리) + 종가가 선 −BREAK_PCT 아래로 가면 "이탈", +BREAK_PCT 위로 가면 "돌파"
    (직전 상태와 달라졌을 때만 알림 줄에 표시). 3%는 사용자 공부 노트의 예시 규칙 — 측정 근거 없음, 바꿀 수 있다.
상태: DATA_DIR/trendline_state.json (선마다 마지막 판정 상태·알림 날짜).
"""
import json
import math
import os
from datetime import date, datetime, timedelta, timezone

import pytz

KST = timezone(timedelta(hours=9))
ET = pytz.timezone("America/New_York")
NEAR_PCT = 3.0
BREAK_PCT = 3.0
LINES_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "trendlines.json")
KIND_LABEL = {"rise": "상승 빗각", "fall": "하락 빗각", "flat": "수평선"}


# ── 순수 함수 ─────────────────────────────────────────────────────────
def _d(s):
    return s if isinstance(s, date) else date.fromisoformat(str(s)[:10])


def line_value(line, on):
    """로그 직선: p1 × (p2/p1)^((on − d1)/(d2 − d1)). 두 점 날짜가 같으면 오류."""
    (d1, p1), (d2, p2) = line["p1"], line["p2"]
    d1, d2, on = _d(d1), _d(d2), _d(on)
    span = (d2 - d1).days
    if span == 0:
        raise ValueError(f"{line.get('id')}: 두 점 날짜가 같다")
    k = (on - d1).days / span
    if line.get("scale") == "linear":                 # v2.90 일반(선형) 차트에서 그은 선 — 스캐너 v5.386 track_lines.line_value와 같은 정의
        return float(p1) + (float(p2) - float(p1)) * k
    return float(p1) * math.exp(math.log(float(p2) / float(p1)) * k)


def weekly_pct(line):
    (d1, p1), (d2, p2) = line["p1"], line["p2"]
    if line.get("scale") == "linear":                 # 선형 선은 주당 %가 일정하지 않다 → 두 점 구간의 평균(표시용)
        return (float(p2) / float(p1) - 1) * 100 / max((_d(d2) - _d(d1)).days / 7, 1e-9)
    per_day = math.log(float(p2) / float(p1)) / (_d(d2) - _d(d1)).days
    return (math.exp(per_day * 7) - 1) * 100


def dist_pct(price, value):
    return (price / value - 1) * 100


def side_of(price, value, pct=BREAK_PCT):
    """'above'(선 +3% 위) / 'below'(선 −3% 아래) / 'on'(선 ±3% 안)."""
    d = dist_pct(price, value)
    if d > pct:
        return "above"
    if d < -pct:
        return "below"
    return "on"


def close_event(prev_side, new_side):
    """종가 기준 상태 변화 → '돌파' | '이탈' | None. 처음(prev None)은 알림 없음."""
    if prev_side is None or prev_side == new_side:
        return None
    if new_side == "below":
        return "이탈"
    if new_side == "above":
        return "돌파"
    return None


def market_of(ticker):
    t = str(ticker).upper()
    return "kr" if t.endswith((".KS", ".KQ")) or (len(t) == 6 and t[:6].isdigit()) else "us"


def market_open(market, now_kst):
    if market == "kr":
        if now_kst.weekday() >= 5:
            return False
        hm = now_kst.hour * 60 + now_kst.minute
        return 9 * 60 <= hm < 15 * 60 + 30
    et = now_kst.astimezone(ET)
    if et.weekday() >= 5:
        return False
    hm = et.hour * 60 + et.minute
    return 9 * 60 + 30 <= hm < 16 * 60


def session_date(market, now_kst):
    """그 시장의 오늘 날짜(선 값 계산 기준일)."""
    return (now_kst if market == "kr" else now_kst.astimezone(ET)).date()


def _fmt(p, market):
    return f"₩{p:,.0f}" if market == "kr" else f"${p:,.2f}"


def fmt_line_row(line, price, on, market):
    v = line_value(line, on)
    d = dist_pct(price, v)
    return (f"· <b>{line.get('name') or line['ticker']}</b> {line.get('label') or KIND_LABEL.get(line.get('kind'), '선')} "
            f"{_fmt(v, market)} · 가격 {_fmt(price, market)} ({d:+.1f}%)")


def is_plan(line):
    """v3.48 스캐너 v5.530 매매 계획(/chart)의 가격 — 장부의 선이 아니라 살 자리·손절·팔 자리다."""
    return bool(line.get("plan"))


def format_near(line, price, on, market):
    v = line_value(line, on)
    if is_plan(line):
        return "\n".join([f"📋 <b>{line.get('label')}</b>에 가까워요 (장중)", fmt_line_row(line, price, on, market)]
                         + ([f"적어 둔 이유: {line['note']}"] if line.get("note") else []) + ["· 손절은 장중이 아니라 종가로 봐요"])
    lines = [f"📐 <b>빗각 접근</b> (선 ±{NEAR_PCT:g}% 안 · 장중)",
             fmt_line_row(line, price, on, market),
             f"두 점: {line['p1'][0]} {line['p1'][1]} → {line['p2'][0]} {line['p2'][1]} · 주 {weekly_pct(line):+.2f}%"]
    if line.get("note"):
        lines.append(f"메모: {line['note']}")
    lines.append("· 장중 값은 잠정 — 지킴/뚫림은 종가로 판정")
    return "\n".join(lines)


def _vol_num(v):
    a = abs(v)
    return f"{v / 1e8:.1f}억" if a >= 1e8 else (f"{round(v / 1e4):,}만" if a >= 1e4 else f"{round(v):,}")


def format_vol_note(r, on):
    """v3.01 돌파 거래량(책 규칙: 뚫는 봉 거래량 ≥ 기준봉의 절반) — 스캐너 /api/track-lines/breakout-vol 한 건 → 한 줄.
    판정은 스캐너가 한다(봇은 글만). r None = 조회 실패."""
    if r is None:
        return "   ↳ 돌파 거래량: 스캐너 조회 실패"
    if r.get("bar_date") != str(on):
        return f"   ↳ 돌파 거래량: 오늘 봉이 아직 없음(스캐너 마지막 봉 {r.get('bar_date') or '—'})"
    if r.get("reason"):
        return f"   ↳ 돌파 거래량: {r['reason']}"
    mark = "✓ 절반 이상" if r.get("ok") else "✗ 절반 미만"
    return (f"   ↳ 돌파 거래량 {r['ratio']:.2f}배 {mark} (오늘 {_vol_num(r['bar_vol'])} ÷ 기준봉 {r['ref_date']} "
            f"{_vol_num(r['ref_vol'])}) · 책 규칙 · 성패는 다음 며칠 거래량으로")


def format_close_digest(rows, market, on, vols=None):
    """rows: [(line, close, event|None)]. vols: {선 id: 스캐너 돌파 거래량 결과} — 돌파 줄에만 붙인다(없는 id = 조회 실패)."""
    mk = "국내" if market == "kr" else "미국"
    out = [f"📐 <b>빗각 종가 점검 — {mk}</b> ({on})"]
    for line, close, ev in rows:
        tag = f" ⚠️ <b>종가 {ev}</b>" if ev else ""
        out.append(fmt_line_row(line, close, on, market) + tag)
        if ev == "돌파" and vols is not None and not is_plan(line):
            out.append(format_vol_note(vols.get(line["id"]), on))
        if ev and line.get("note"):
            out.append(f"   ↳ {line['note']}")          # v2.57 상태가 바뀐 선은 설명을 같이
    out.append(f"· 이탈/돌파 = 종가가 선 ∓{BREAK_PCT:g}% 밖 (일봉 종가 · 금요일 요약 = 주봉 종가)")
    return "\n".join(out)


# ── 저장 ─────────────────────────────────────────────────────────────
def load_local(path=LINES_PATH):
    with open(path, encoding="utf-8") as f:
        lines = json.load(f)
    ids = [x["id"] for x in lines]
    assert len(ids) == len(set(ids)), "trendlines.json: id 중복"
    for x in lines:
        line_value(x, x["p2"][0])          # 날짜·가격 형식 검증(잘못이면 기동 때 바로 실패)
    return lines


# v2.90 추적 장부(스캐너 v5.386 /track) — 사용자 2026-11-19 "하이브도 내가 채널 다 그려놓고 까먹어서 매매못함" → 선 등록을 화면에서.
# 장부가 원본이다. 스캐너를 못 읽으면(배포 중·네트워크) 마지막으로 받은 장부, 그것도 없으면 이 레포의 trendlines.json(옛 19개)로 돈다.
_SRC = {"url": None, "headers": None, "get": None, "lines": None, "ts": 0.0, "from": "local"}
REMOTE_TTL = 240          # 초 — 접근 점검이 5분마다라 매번 새로 받는다(스캐너 쪽은 파일 읽기 한 번)


def configure(scanner_url, headers=None, get=None):
    _SRC.update(url=scanner_url, headers=headers, get=get)


def fetch_remote(now_ts=None):
    """스캐너 장부 → 추적 중인 선 목록, 실패면 None. 형식이 틀린 선은 건너뛰고 로그(한 줄 때문에 전체가 죽지 않게)."""
    import time as _t
    if not _SRC["url"]:
        return None
    now_ts = _t.time() if now_ts is None else now_ts
    if _SRC["lines"] is not None and now_ts - _SRC["ts"] < REMOTE_TTL:
        return _SRC["lines"]
    try:
        import requests as _rq
        p = (_SRC["get"] or _rq.get)(f"{_SRC['url']}/api/track-lines", params={"prices": 0}, timeout=30, headers=_SRC["headers"]).json()
        if not p.get("ok"):
            raise ValueError(p.get("error") or "ok 아님")
    except Exception as e:
        print(f"[빗각] 장부 읽기 실패 → {'마지막 장부' if _SRC['lines'] is not None else '레포 trendlines.json'}로 계속: {e}")
        return _SRC["lines"]
    out, bad = [], []
    for x in p.get("lines") or []:
        if x.get("status") == "종료":
            continue
        try:
            line_value(x, x["p2"][0])
            out.append(x)
        except Exception as e:
            bad.append(f"{x.get('id')}({e})")
    if bad:
        print(f"[빗각] 장부에서 형식이 틀린 선 {len(bad)}개 건너뜀: {', '.join(bad)}")
    _SRC.update(lines=out, ts=now_ts, **{"from": "scanner"})
    return out


def fetch_breakout_vol(ids):
    """v3.01 스캐너 돌파 거래량 점검 → {id: 결과}, 실패면 {}(각 줄이 "조회 실패"로 보인다). 스캐너 주소가 없으면 {}."""
    if not ids or not _SRC["url"]:
        return {}
    try:
        import requests as _rq
        p = (_SRC["get"] or _rq.get)(f"{_SRC['url']}/api/track-lines/breakout-vol", params={"ids": ",".join(ids)},
                                     timeout=60, headers=_SRC["headers"]).json()
        if not p.get("ok"):
            raise ValueError(p.get("error") or "ok 아님")
        return p.get("lines") or {}
    except Exception as e:
        print(f"[빗각] 돌파 거래량 조회 실패({len(ids)}개): {e}")
        return {}


def load_lines(path=LINES_PATH):
    remote = fetch_remote()
    return remote if remote is not None else load_local(path)


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "trendline_state.json")


def load_state(path=None):
    path = path or state_path()
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return {}


def save_state(st, path=None):
    path = path or state_path()
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(tmp, path)


# ── 작업 ─────────────────────────────────────────────────────────────
def _review_log(line, what, on, persist):
    """v2.95 토요일 주간 리뷰용 기록(review.py). persist=False(테스트·미리보기)면 적지 않는다."""
    if persist:
        import review
        review.log("line", line.get("name") or line.get("ticker"), f"{line.get('label') or '선'} {what}", on)


def check_near(get_price, send, now_kst=None, lines=None, state=None, persist=True):
    now = now_kst or datetime.now(KST)
    lines = lines if lines is not None else load_lines()
    st = state if state is not None else load_state()
    sent = 0
    for line in lines:
        mk = market_of(line["ticker"])
        if not market_open(mk, now):
            continue
        on = session_date(mk, now)
        rec = st.setdefault(line["id"], {})
        if rec.get("near_date") == str(on):
            continue
        q = get_price(line["ticker"])
        price = (q or {}).get("price")
        if not price:
            continue
        if abs(dist_pct(price, line_value(line, on))) <= NEAR_PCT:
            rec["near_date"] = str(on)
            send(format_near(line, price, on, mk))
            _review_log(line, "선 근처 접근", on, persist)
            sent += 1
    if persist:
        save_state(st)
    return sent


def close_check(market, get_price, send, now_kst=None, lines=None, state=None, persist=True, vol_fetch=None):
    """장 마감 뒤 하루 1번. 그 시장 선이 하나도 없으면 아무것도 안 보낸다(로그만)."""
    now = now_kst or datetime.now(KST)
    lines = [x for x in (lines if lines is not None else load_lines()) if market_of(x["ticker"]) == market]
    on = session_date(market, now)
    if on.weekday() >= 5 or not lines:
        print(f"[빗각] {market} 종가 점검 건너뜀 (주말 또는 선 {len(lines)}개)")
        return None
    st = state if state is not None else load_state()
    rows, missing = [], []
    for line in lines:
        q = get_price(line["ticker"])
        close = (q or {}).get("price")
        if not close:
            missing.append(line["id"])
            continue
        rec = st.setdefault(line["id"], {})
        new_side = side_of(close, line_value(line, on), 0 if is_plan(line) else BREAK_PCT)      # 계획 가격은 여유 없이 종가 그대로
        rows.append((line, close, close_event(rec.get("side"), new_side)))
        if rows[-1][2]:
            _review_log(line, f"종가 {rows[-1][2]}", on, persist)
        rec["side"], rec["side_date"] = new_side, str(on)
    brk = [ln["id"] for ln, _, ev in rows if ev == "돌파" and not is_plan(ln)]
    vols = (vol_fetch or fetch_breakout_vol)(brk) if brk else None
    msg = format_close_digest(rows, market, on, vols)
    if missing:
        msg += "\n· 가격 조회 실패: " + ", ".join(missing)
    send(msg)
    if persist:
        save_state(st)
    return msg


def status_text(get_price, now_kst=None, lines=None):
    """텔레그램 '빗각' 명령 — 지금 가격 기준 모든 선."""
    now = now_kst or datetime.now(KST)
    lines = lines if lines is not None else load_lines()
    out = [f"📐 <b>빗각 추적 중</b> · {len(lines)}개" + ("" if _SRC["from"] == "scanner" else " · ⚠ 장부를 못 읽어 옛 목록")]
    for line in lines:
        mk = market_of(line["ticker"])
        q = get_price(line["ticker"])
        p = (q or {}).get("price")
        on = session_date(mk, now)
        out.append(fmt_line_row(line, p, on, mk) if p else f"· {line.get('name')} — 가격 조회 실패")
    return "\n".join(out)


def register(sched, get_price, send, scanner_url=None, scanner_headers=None, alerts=True):
    def safe(fn, name):
        def run():
            try:
                fn()
            except Exception as e:
                print(f"[빗각] {name} 오류: {e}")
        return run
    load_local()     # 레포 파일(폴백) 형식이 틀리면 기동 때 바로 실패
    if scanner_url:
        configure(scanner_url, scanner_headers)
    if not alerts:                  # v3.09 사용자 2026-12-08 "빗각알림은 꺼줘" — 자동 알림만 끔, `빗각` 명령 조회는 그대로
        print("[빗각] 자동 알림 꺼짐(접근·종가 점검)", flush=True)
        return
    sched.every(5).minutes.do(safe(lambda: check_near(get_price, send), "접근"))
    sched.every().day.at("20:20", "Asia/Seoul").do(safe(lambda: close_check("kr", get_price, send), "KR 종가"))
    sched.every().day.at("16:30", "America/New_York").do(safe(lambda: close_check("us", get_price, send), "US 종가"))
