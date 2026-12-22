"""v3.32 내일 후보 밤 알림 — 스캐너 v5.481 GET /api/screen-daily의 tomorrow(박스 위쪽 바로 밑 · 정배열 · 230선 위, 거래량 큰 순).
사용자 2026-12-22 "내가 어려운게 신규진입할 종목을 찾는일인데, 전날 내가 해야될일이 뭔지 알려줘" → "스캐너가 매일 밤 자동으로 걸러서
'내일 후보' 목록과 봇 알림으로" → "응".
스캐너가 KR 종가 확정(20:10) 뒤 몇 분 걸려 판을 만든다 → 보내는 창: 평일 20:15~23:59 KST, 5분마다 — 오늘 판이 생기면 하루 한 번
(DATA_DIR/tomorrow_alert_state.json). 휴장일엔 오늘 판이 안 생겨 안 보낸다. 명령 `내일` = 가장 최근 판.
계산은 전부 스캐너 tomorrow_screen.py — 여기는 받아서 보내기만. 측정 전 · 매수 신호 아님.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url
from scalp_alert import tag_text

ALIASES = ("내일", "내일후보", "내일 후보")
TOP = 10
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "tomorrow_alert_state.json")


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
    return k.weekday() < 5 and (k.hour, k.minute) >= (20, 15)


def _won(v):
    return "-" if v is None else f"{round(v):,}"


def _line(h):
    star = "★ " if h.get("vol_ok") else ""
    sup = h.get("supply_pct")
    chg = h.get("chg_pct")
    sec = tag_text(h)                # v3.34 섹터
    return (f"{star}<a href=\"{stock_url(h['code'])}\">{h['name']}</a> {_won(h.get('close'))}"
            f"{'' if chg is None else f' ({chg:+.1f}%)'}{f' 🏷 {sec}' if sec else ''}\n"
            f"   띠 {_won(h.get('res_c'))}~{_won(h.get('res'))} · 거래량 {h.get('vol_x', '-')}배"
            f"{'' if sup is None else f' · 위 매물 {sup}%'}")


def board_text(j, url=None):
    rows = j.get("tomorrow")
    day = j.get("day") or ""
    if rows is None:
        return f"🌙 내일 후보 — {day[5:]} 판엔 내일 후보가 없어(스캐너 v5.481 전 기록)."
    t = ((j.get("stat") or {}).get("tomorrow")) or {}
    if not rows:
        return f"🌙 <b>내일 후보</b> · {day[5:]} 종가 — 조건에 맞는 종목이 없어."
    out = [f"🌙 <b>내일 후보</b> · {day[5:]} 종가 · 박스 위쪽 바로 밑 {t.get('ok', len(rows))}종목"
           f"(거래량 평균 이상 ★ {t.get('ok_vol', '-')}) · 거래량 큰 순 {min(TOP, len(rows))}개", ""]
    out += [_line(h) for h in rows[:TOP]]
    out += ["", "할 일: 3~5개만 남기고 돌파 가격·손절 가격·다음 저항을 내 선에 긋기",
            "<i>띠 = 앞 20봉 종가 최고~고가 최고 · 5>20>60 · 230선 위 · 숫자 어림값 · 측정 전, 매수 신호 아님</i>"
            + (f"\n{url}/screen#tmr" if url else "")]
    return "\n".join(out)


def fetch(get=requests.get):
    j = get(f"{_cfg['url']}/api/screen-daily", timeout=60, headers=_cfg["headers"]).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "응답 오류")
    return j


def on_demand(get=requests.get):
    try:
        j = fetch(get)
        return board_text(j, _cfg["url"]) if j.get("day") else "🌙 내일 후보 기록이 아직 없어."
    except Exception as e:
        return f"🌙 내일 후보 조회 실패: {e}"


def check(send, get=requests.get, state=None, now=None):
    """밤 창에서 오늘 판이 있고 아직 안 보냈으면 한 번 보낸다. 반환 = 보낸 날짜 또는 None."""
    if not window_open(now):
        return None
    day = _kst(now).strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("last_sent") == day:
        return None
    j = fetch(get)
    if j.get("day") != day or j.get("tomorrow") is None:
        return None
    send(board_text(j, _cfg["url"]))
    print(f"[내일 후보] {day} 보냄 — {len(j['tomorrow'])}종목", flush=True)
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
            print(f"[내일 후보] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
