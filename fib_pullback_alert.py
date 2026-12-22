"""v3.25 눌림 추적 알림 — 급등 뒤 눌림이 오늘 어디까지 왔는지(스캐너 v5.460 GET /api/fib-pullback).
사용자 2026-12-16 (측정 결과를 보고 낸 안 "25% 이상 되돌리면 눌림 시작 · 0.382·0.5·0.618에 종가가 닿을 때마다 한 줄 + 과거에 다시 간 비율 · 시작점을
깨면 무효"에) "만들자."

판정은 전부 스캐너가 한다(측정 docs/theme_fib_pullback.md와 같은 함수). 여기는 그날 판에서 '오늘 일이 있는 종목'만 한 번 보낸다 —
장 마감 정리(evening_digest)의 눌림 추적 칸으로 들어간다. `눌림` = 지금 판 전체.
깊이를 알려 줄 뿐 매수 신호가 아니다 — 눌림이 0.5·0.618에서 유난히 멈추지는 않았다(측정 H1 기각).
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

KST = ZoneInfo("Asia/Seoul")
SHOW = 10               # 한 번에 보이는 종목 수(내 종목 먼저)
_cfg = {"url": None, "headers": None}
ALIASES = ("눌림", "눌림추적", "돌려차기")
TAIL = "<i>급등(20일 안 +50%) 뒤 꼭지에서 25% 넘게 되돌린 종목 · 종가 기준 · (%) = 과거 1번째 눌림이 그 깊이에 닿은 뒤 전고점을 다시 넘은 비율(살아남은 종목만 · 2번째부터는 잰 적 없음) · 매수 신호 아님</i>"


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "fib_pullback_alert_state.json")


def _load():
    try:
        with open(state_path(), encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(st):
    with open(state_path() + ".tmp", "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(state_path() + ".tmp", state_path())


def ev_text(t, again):
    if t == "start":
        return "눌림 시작"
    if t == "again":
        return "✅ 전고점 돌파"
    if t == "broke":
        return "✖️ 무효(시작점 이탈)"
    a = (again or {}).get(str(t))
    return f"{t} 닿음" + (f"({a:g}%)" if a is not None else "")


def line(r, again):
    again = again if r["leg"] == 1 else None         # v3.36 비율은 첫 눌림만 잰 값(스캐너 AGAIN) — 2번째부터는 붙이지 않는다(사용자 2026-12-22 "응")
    evs = " · ".join(ev_text(t, again) for t in r.get("today") or [])
    head = f"• {'⭐ ' if r.get('mine') else ''}<a href=\"{stock_url(r['ticker'])}\">{r['name']}</a> {r['leg']}번째 눌림"
    if r.get("stage") == "눌림":
        vol = f" · 거래대금 {r['vol_keep_pct']}%" if r.get("vol_keep_pct") is not None else ""
        wave = ""
        if r.get("wave_prev_pct") is not None:       # v3.26 파동끼리 거래대금(스캐너 v5.461) — 이번 상승에서 가장 큰 날 ÷ 앞 상승의 가장 큰 날
            wave = f" · {'⚠ ' if r['wave_prev_pct'] < 100 else ''}앞 파동 거래대금의 {r['wave_prev_pct']}%"
        return f"{head} — {evs or '눌림 중'} · 깊이 {r['depth']:.2f}{vol}{wave} · 꼭지 +{r['gain_pct']:g}%"
    return f"{head} — {evs}"


def text(p, only_today=True):
    s = p.get("snapshot")
    if not s:
        return "↩️ 눌림 추적 판이 아직 없어 — 장 마감(20:10) 뒤 처음 만들어져."
    rows = [r for r in s.get("rows") or [] if (r.get("today") if only_today else r.get("stage") == "눌림" or r.get("today"))]
    rows.sort(key=lambda r: (not r.get("mine"), not r.get("today")))
    out = [f"↩️ <b>눌림 추적</b> · {s['day'][5:]} · " + (f"오늘 일 {len(rows)}종목" if only_today else f"눌림 중 {len(rows)}종목")]
    out += [line(r, p.get("again")) for r in rows[:SHOW]]
    if len(rows) > SHOW:
        out.append(f"<i>외 {len(rows) - SHOW}종목 — 스캐너 /market#pullback</i>")
    if (s.get("meta") or {}).get("universe") != "mcap1000":
        out.append("⚠ 시총 목록을 못 받아 테마 종목 전부를 봤어")
    return "\n".join(out + [TAIL])


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/fib-pullback", timeout=60, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def check(send, get=requests.get, state=None, now=None):
    """평일 20:15~21:35 KST — 오늘 판이 만들어졌고 오늘 일이 있으면 한 번 보낸다. 반환 = 보낸 수."""
    if not _cfg["url"]:
        return 0
    k = (now or datetime.now(KST)).astimezone(KST)
    if k.weekday() >= 5 or not ((20, 15) <= (k.hour, k.minute) <= (21, 35)):
        return 0
    st = state if state is not None else _load()
    today = k.strftime("%Y-%m-%d")
    if st.get("sent") == today:
        return 0
    p = fetch(get)
    s = p.get("snapshot")
    if not s or s.get("day") != today:
        return 0                                        # 아직 오늘 판이 없다 — 다음 차례에
    st["sent"] = today
    if state is None:
        _save(st)
    ev = [r for r in s.get("rows") or [] if r.get("today")]
    print(f"[눌림] {today} 판 — 눌림 {len(s.get('rows') or [])} · 오늘 일 {len(ev)}", flush=True)
    if not ev:
        return 0
    send(text(p))
    return 1


def on_demand(get=requests.get):
    if not _cfg["url"]:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    try:
        return text(fetch(get), only_today=False)
    except Exception as e:
        return f"눌림 추적을 못 받았어: {e}"


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[눌림] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
