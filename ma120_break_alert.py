"""v3.08 120일선 돌파 장대양봉 알림 — 스캐너 v5.416 GET /api/ma120-break.
사용자 2026-12-08 "120일선 돌파 장대양봉(20%이상) 일때 알림받을수잇어?".
- 평일 20:20 KST 이후(KR 종가 확정 뒤) 5분마다 확인 — 그날 판이 나오면 하루 한 번. 0종목이면 보내지 않고 로그만.
- 장중엔 보내지 않는다(장중 등락률·이평은 잠정치). 판정은 전부 스캐너 ma120_break.py. 표시·알림 전용 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("120돌파", "120일선", "120일선돌파")
KST = ZoneInfo("Asia/Seoul")
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "ma120_break_alert_state.json")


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


TAIL = "<i>종가 ≥ 전일 +20% · 양봉 · 어제 120일선 아래 → 오늘 위 · 확정 종가 · 표시·알림 전용 · 측정 전</i>"


def _line(x):
    return (f"• <a href=\"{stock_url(x['ticker'])}\">{x['name']}</a> <b>{x['chg_pct']:+.1f}%</b>"
            f" · {x['close']:,.0f}원 · 120선 {x['ma120']:,.0f} (+{x['above_ma_pct']:.1f}%)")


def text(day, rows):
    if not rows:
        return f"📈 {day[5:]} 120일선 돌파 장대양봉 — 없음"
    return "\n".join([f"📈 <b>120일선 돌파 장대양봉</b> · {day[5:]} · {len(rows)}종목"]
                     + [_line(x) for x in rows] + [TAIL])


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/ma120-break", timeout=120, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        p = fetch(get)
    except Exception as e:
        return f"📈 120일선 돌파 조회 실패: {e}"
    if not p.get("ready"):
        last = p.get("last_day")
        head = f"📈 {p.get('reason')}"
        return head + ("\n" + text(last, p.get("rows") or []) if last else "")
    return text(p["day"], p.get("rows") or [])


def check(send, get=requests.get, state=None, now=None):
    """반환 = 보낸 메시지 수."""
    k = (now or datetime.now(ZoneInfo("UTC"))).astimezone(KST)
    if k.weekday() >= 5 or (k.hour, k.minute) < (20, 20):
        return 0
    today = k.strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("day") == today:
        return 0
    p = fetch(get)
    if not p.get("ready") or p.get("day") != today:   # 휴장일 등 — 오늘 판이 아니면 보내지 않는다
        print(f"[120돌파] 오늘 판 아님({p.get('reason') or p.get('day')})", flush=True)
        return 0
    n = 0
    if p.get("rows"):
        send(text(today, p["rows"]))
        n = 1
    else:
        print(f"[120돌파] {today} 0종목(보내지 않음)", flush=True)
    st["day"] = today
    if state is None:
        _save(st)
    return n


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[120돌파] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
