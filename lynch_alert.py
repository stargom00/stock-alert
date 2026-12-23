"""v3.37(2026-12-23 사용자 "매일 기사랑 연결지은 생각을 알려줘 … 페이지를 만들어서 매일 내가 체크"): think가 있는 기사는 앞에, 연결 생각 한 줄과
반대로 읽은 한 줄을 붙인다(글 전체와 읽음 체크는 스캐너 v5.499 /lynch).
v3.29 피터린치 종목 아침 알림 — 스캐너 v5.476 GET /api/lynch(기사 → 섹터 → 종목 깔때기 기록 + 지금 위치 + D1·D5 성적).
사용자 2026-12-21 "추려진 종목을 알림봇으로 아침에 알려줘".
기록은 예약 작업(Claude)이 거래일 아침 07:47 KST쯤 커밋한다 → 보내는 창: 평일 08:05~08:59 KST, 5분마다 — 오늘 기록이 생기면 하루 한 번
(DATA_DIR/lynch_alert_state.json). 오늘 기록이 없으면 안 보낸다(휴장일·훈련 실패). 명령 `린치` = 지금 판(가장 최근 기록 날).
계산은 전부 스캐너 lynch.py — 여기는 받아서 보내기만. 기록 전용 · 매수 신호 아님.
"""
from __future__ import annotations

import html
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("린치", "피터린치", "피터린치종목", "깔때기")
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "lynch_alert_state.json")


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


def _kst(now=None):
    return (now or datetime.now(ZoneInfo("UTC"))).astimezone(ZoneInfo("Asia/Seoul"))


def window_open(now=None):
    k = _kst(now)
    return k.weekday() < 5 and (k.hour, k.minute) >= (8, 5) and k.hour < 9


def _agg(a):
    if not a or not a.get("n"):
        return None
    return f"{a['ex']:+.2f}%p · 맞힘 {a['win_pct']}% · {a['n']}건"


def _pick(p):
    pos = (p.get("pos") or {}).get("phase") or "위치 모름"
    sub = (p.get("pos") or {}).get("sub")
    down = " (내림)" if p.get("dir") == "down" else ""
    return f"   ▸ <a href=\"{stock_url(p['code'])}\">{p['name']}</a>{down} · {p.get('role')} · {pos}{' · ' + sub if sub else ''}"


def board_text(p, day, url=None):
    recs = [r for r in p.get("records") or [] if (r.get("made_at") or "")[:10] == day]
    if not recs:
        return f"🔎 피터린치 종목 — {day[5:]} 기록이 아직 없어."
    out = [f"🔎 <b>피터린치 종목</b> · {day[5:]} 기사 {len(recs)}건 → 종목 {sum(len(r['picks']) for r in recs)}개", ""]
    n = sum(1 for r in recs if r.get("think"))
    if n:
        out[0] = f"📰 <b>기사 연결</b> · {day[5:]} 읽을 생각 {n}개 (기사 {len(recs)}건, 종목 {sum(len(r['picks']) for r in recs)}개)"
        if url:
            out.insert(1, f"읽고 체크하기 {url}/lynch")
    for i, r in enumerate(sorted(recs, key=lambda x: (not x.get("think"), x["id"]))):
        a = r.get("article") or {}
        fun = r.get("funnel") or []
        out.append(f"{i + 1}. <b>{a.get('title', '')}</b> <i>{a.get('source', '')}</i>")
        t = r.get("think")
        if t:
            out += [f"   💡 {html.escape(str(t.get('one') or ''))}", f"   ↔️ {html.escape(str(t.get('counter') or ''))}"]
        else:
            out.append(f"   {' › '.join(fun[-2:])}")
        out += [_pick(x) for x in r["picks"]]
    s = p.get("summary") or {}
    d1, d5 = _agg(s.get("d1")), _agg(s.get("d5"))
    out += ["", f"📒 누적(코스닥 대비): D1 {d1 or '아직 없음'} / D5 {d5 or '아직 없음'}",
            "<i>기사에 이름이 나온 종목은 빼고 깔때기로 새로 찾은 종목만 · 위치 = 급등 파동 1 초반·2 중반·3+ 후반 · 기록 전용, 매수 신호 아님</i>"
            + (f"\n{url}/lynch" if url else "")]
    return "\n".join(out)


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/lynch", timeout=120, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        p = fetch(get)
        days = sorted({(r.get("made_at") or "")[:10] for r in p.get("records") or []})
        return board_text(p, days[-1], _cfg["url"]) if days else "🔎 피터린치 종목 기록이 아직 없어."
    except Exception as e:
        return f"🔎 피터린치 종목 조회 실패: {e}"


def check(send, get=requests.get, state=None, now=None):
    """아침 창에서 오늘 기록이 있고 아직 안 보냈으면 한 번 보낸다. 반환 = 보낸 날짜 또는 None(0건이어도 로그)."""
    if not window_open(now):
        return None
    day = _kst(now).strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("last_sent") == day:
        return None
    p = fetch(get)
    n = sum(1 for r in p.get("records") or [] if (r.get("made_at") or "")[:10] == day)
    if not n:
        print(f"[린치] {day} 기록 0건 — 안 보냄", flush=True)
        return None
    send(board_text(p, day, _cfg["url"]))
    st["last_sent"] = day
    if state is None:
        _save(st)
    return day


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[린치] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
