"""v3.13 장 마감 동시호가 알림 — 스캐너 v5.448 GET /api/close-auction.
사용자 2026-12-15 "알림봇으로받아야지. 장후에 보내줘." (책 4.5 동시호가 추종 — 평소보다 동시호가 거래가 터진 종목)
- 평일 15:32~16:30 KST에 2분마다 확인 — 오늘 기록이 생기면 하루 한 번 보낸다.
- 평소 대비 배수가 있는 날(스캐너 기록 3거래일 이상): 3배 이상 터진 종목(동시호가 10억 이상), 배수 큰 순 최대 15.
  배수가 아직 없는 날: 동시호가 50억 이상 중 그날 거래대금에서 차지한 비중 큰 순 10.
- 16:30까지 오늘 기록이 없으면 사유를 한 번 보낸다(침묵 = 성공으로 읽히지 않게).
- 판정은 전부 스캐너 close_auction.py. 3배·10억·50억 = AI 어림값. 표시·알림 전용 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("동시호가", "종가동시호가", "마감동시호가")
KST = ZoneInfo("Asia/Seoul")
START_HM, GIVE_UP_HM = (15, 32), (16, 30)
TOP_BURST, TOP_SHARE, SHARE_MIN_MIL = 15, 10, 5000
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "close_auction_alert_state.json")


def _load(path=None):
    try:
        with open(path or state_path(), encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(st, path=None):
    path = path or state_path()
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(path + ".tmp", path)


TAIL = ("<i>동시호가 = 15:20~15:30 주문을 모아 한 가격에 체결 · ▲ 정규장 마지막 가격보다 올려서 끝남 / ▼ 밀림 · "
        "비중 = 그날 거래대금 중 동시호가 몫 · 차트 자리가 먼저 · 표시·알림 전용 · 측정 전</i>")


def eok(mil):
    e = mil / 100
    return f"{e:,.0f}억" if e >= 100 else f"{e:.1f}억"


def _line(x):
    d = x["dir_pct"]
    arrow = "▲" if d > 0 else "▼" if d < 0 else "–"
    mult = f" · 평소 <b>{x['mult']:g}배</b>" if x.get("mult") is not None else ""
    share = f" · 비중 {x['share_pct']:g}%" if x.get("share_pct") is not None else ""
    return (f"• <a href=\"{stock_url(x['code'] + '.' + (x.get('market') or 'KS'))}\">{x['name']}</a> {eok(x['value_mil'])}"
            f"{mult}{share} · {arrow} {d:+.2f}%")


def pick(p):
    """보낼 줄과 머리말 종류 — ('burst'|'share', rows)."""
    rows = p.get("rows") or []
    if p.get("base_days", 0) >= p["rule"]["min_base_days"]:
        return "burst", [r for r in rows if r.get("burst")][:TOP_BURST]
    big = [r for r in rows if r["value_mil"] >= SHARE_MIN_MIL and r.get("share_pct") is not None]
    return "share", sorted(big, key=lambda r: -r["share_pct"])[:TOP_SHARE]


def text(p):
    day = p["day"]
    kind, rows = pick(p)
    if kind == "burst":
        head = f"🔔 <b>동시호가 터진 종목</b> · {day[5:]} · 평소의 {p['rule']['burst_x']:g}배 이상 {len(rows)}종목"
        if not rows:
            return f"🔔 {day[5:]} 동시호가 — 평소의 {p['rule']['burst_x']:g}배 이상 터진 종목 없음"
    else:
        head = (f"🔔 <b>동시호가 비중 큰 종목</b> · {day[5:]} · {len(rows)}종목\n"
                f"<i>평소 대비 배수는 기록 {p['rule']['min_base_days']}거래일부터(지금 {p.get('base_days', 0)}일) — 오늘은 50억 이상 중 비중 순</i>")
        if not rows:
            return f"🔔 {day[5:]} 동시호가 — 50억 이상 체결된 종목 없음"
    return "\n".join([head] + [_line(x) for x in rows] + [TAIL])


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/close-auction", timeout=60, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        p = fetch(get)
    except Exception as e:
        return f"🔔 동시호가 조회 실패: {e}"
    if not p.get("day"):
        s = p.get("state") or {}
        return f"🔔 동시호가 기록이 아직 없어 — 거래일 15:31쯤 생김 (서버 상태: {s.get('status')}{' · ' + s['detail'] if s.get('detail') else ''})"
    return text(p)


def check(send, get=requests.get, state=None, now=None):
    """반환 = 보낸 메시지 수."""
    k = (now or datetime.now(ZoneInfo("UTC"))).astimezone(KST)
    hm = (k.hour, k.minute)
    if k.weekday() >= 5 or hm < START_HM or hm > (GIVE_UP_HM[0], GIVE_UP_HM[1] + 5):
        return 0
    today = k.strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("day") == today:
        return 0
    p = fetch(get)
    if p.get("day") == today:
        send(text(p))
    elif hm >= GIVE_UP_HM:
        s = p.get("state") or {}
        if s.get("status") in (None, "대기") and s.get("day") != today:     # 휴장일 — 서버가 오늘 일하지 않았다
            print(f"[동시호가] {today} 서버 기록 없음(휴장일로 봄) — 보내지 않음", flush=True)
            st["day"] = today
            if state is None:
                _save(st)
            return 0
        send(f"🔔 {today[5:]} 동시호가 기록 없음 — 서버 상태: {s.get('status')}{' · ' + s['detail'] if s.get('detail') else ''}")
    else:
        return 0
    st["day"] = today
    if state is None:
        _save(st)
    return 1


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[동시호가] 확인 오류: {e}", flush=True)
    sched.every(2).minutes.do(run)
