"""v3.07 조용하던 종목 거래대금 폭발 알림 — 스캐너 v5.415 GET /api/quiet-burst.
사용자 2026-12-08 "조용하던 종목에 거래대금이 1000억이상 터지면 알림받을수잇어?" → 20일 평균 100억 이하 · "둘 다"(장중 + 장 마감 뒤).
- 장중: 평일 09:00~20:00 KST(애프터 포함) 5분마다 — 새로 잡힌 종목만 묶어서 한 번(종목당 하루 1회).
- 저녁: 20:20 이후 하루 1회 그날 잡힌 종목 정리(0종목이면 보내지 않고 로그만).
판정은 전부 스캐너 quiet_burst.py — 여기는 받아서 보내기만. 표시·알림 전용 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("대금폭발", "조용한대금", "거래대금폭발")
KST = ZoneInfo("Asia/Seoul")
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "quiet_burst_alert_state.json")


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
    return (now or datetime.now(ZoneInfo("UTC"))).astimezone(KST)


def _line(x):
    ratio = f" · {x['ratio']:.0f}배" if x.get("ratio") else ""
    chg = x.get("chg_pct")
    chg_s = f" · {chg:+.1f}%" if chg is not None else ""
    return (f"• <a href=\"{stock_url(x['ticker'])}\">{x['name']}</a> <b>{x['value_eok']:,}억</b>"
            f" (평소 {x['avg20_eok']:,.0f}억{ratio}){chg_s} · {x['close']:,.0f}원")


TAIL = "<i>평소 = 직전 20거래일 평균(종가×거래량 근사) · 표시·알림 전용 · 측정 전</i>"


def intraday_text(rows):
    return "\n".join(["💥 <b>조용하던 종목 거래대금 1000억↑</b>"] + [_line(x) for x in rows] + [TAIL])


def summary_text(p):
    rows = p.get("today") or []
    if not rows:
        return f"💥 {p.get('day', '')[5:]} 조용하던 종목 거래대금 1000억↑ — 없음"
    out = [f"💥 <b>오늘 조용하던 종목 거래대금 1000억↑</b> · {p['day'][5:]} · {len(rows)}종목"]
    for x in rows:
        out.append(_line(x) + f" · 처음 {str(x.get('first_seen', ''))[11:16]}")
    return "\n".join(out + [TAIL])


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/quiet-burst", timeout=90, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        return summary_text(fetch(get))
    except Exception as e:
        return f"💥 거래대금 폭발 조회 실패: {e}"


def check(send, get=requests.get, state=None, now=None):
    """장중 새 종목 알림 + 저녁 정리. 반환 = 보낸 메시지 수."""
    k = _kst(now)
    if k.weekday() >= 5 or not (9 <= k.hour < 24):
        return 0
    intraday = k.hour < 20
    evening = (k.hour, k.minute) >= (20, 20)
    if not intraday and not evening:
        return 0
    st = state if state is not None else _load()
    today = k.strftime("%Y-%m-%d")
    if evening and st.get("summary_day") == today:
        return 0
    p = fetch(get)
    if p.get("day") != today:                    # 휴장일·장 전 — 전 거래일 시세는 보내지 않는다
        print(f"[대금폭발] 오늘 시세 아님(시세 {p.get('day')} · 오늘 {today})", flush=True)
        return 0
    sent_codes = set(st.get("sent", {}).get(today, []))
    n = 0
    new = [x for x in p.get("rows") or [] if x["code"] not in sent_codes]
    if new:
        send(intraday_text(new))
        sent_codes |= {x["code"] for x in new}
        n += 1
    if evening:
        if p.get("today"):
            send(summary_text(p))
            n += 1
        else:
            print(f"[대금폭발] {today} 정리 — 0종목(보내지 않음)", flush=True)
        st["summary_day"] = today
    st["sent"] = {today: sorted(sent_codes)}
    if state is None:
        _save(st)
    return n


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[대금폭발] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
