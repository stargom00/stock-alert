"""v3.38 시작된 섹터의 눌림 알림 — 스캐너 v5.507 섹터 달력(GET /api/theme-calendar)의 pull·track.
사용자 2026-12-25 "시작된 섹터를 피보나치 눌림에서 잡을꺼야. 추적하면서 눌림이 온 구간에 표시해줘" → 텔레그램으로도 알려 줄까요? "응".

판정은 전부 스캐너가 한다(sector_pullback.py). 여기는 두 번만 말한다:
- 장중(평일 09:10~15:20, 5분마다): 0.382·0.5·0.618에 새로 닿은 종목. 같은 종목·같은 선은 하루 한 번, 더 깊은 선에 닿았을 때만 다시.
  지금 가격이라 잠정이다 — 전고점 돌파·바닥 깨짐은 종가로만 말한다.
- 저녁: 종가로 확정된 그날 일 전부를 장 마감 정리의 한 칸으로.
`섹터눌림` = 지금 눌림 구간에 있는 종목. 5분·시각은 Claude 어림값. 위치를 알려 줄 뿐 매수 신호가 아니다(측정 전)."""
from __future__ import annotations

import html
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

KST = ZoneInfo("Asia/Seoul")
SHOW = 10
LEVELS = (0.382, 0.5, 0.618)
ALIASES = ("섹터눌림", "섹터 눌림", "지금눌림", "지금 눌림")
TAIL = "\n✍️ 내 판단: <code>판단 종목이름 살만함 이유</code> (또는 아님)"      # v3.43 pull_note_cmd
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "sector_pullback_alert_state.json")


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


def _md(d):
    return f"{int(d[5:7])}/{int(d[8:10])}"


def _where(r):
    """가격 한 줄 — 지금 · 다음 선 · 바닥."""
    nxt = next(((lv, px) for lv, px in zip(LEVELS, r["levels"]) if px < r["close"]), None)
    return f"지금 {r['close']:,.0f}" + (f" · 다음 {nxt[0]} {nxt[1]:,.0f}" if nxt else "") + f" · 바닥 {r['base']:,.0f}"


def line(e, row):
    ev = {"again": "✅ 전고점 돌파", "broke": "✖️ 무효(종가가 바닥 아래)"}.get(e["ev"], f"<b>{e['ev']}</b> 닿음")
    return (f"• <a href=\"{stock_url(e['t'])}\">{html.escape(e['n'])}</a> {ev} · 🏷 {html.escape(e['sector'])}({_md(e['start'])} 시작)"
            + (f"\n   {_where(row)}" if row and e["ev"] not in ("again", "broke") else ""))


def text(evs, rows, head):
    by = {r["t"]: r for r in rows}
    out = [head] + [line(e, by.get(e["t"])) for e in evs[:SHOW]]
    if len(evs) > SHOW:
        out.append(f"외 {len(evs) - SHOW}종목 — 스캐너 섹터 달력")
    return "\n".join(out)


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/theme-calendar", timeout=90, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def check(send, get=requests.get, state=None, now=None):
    """반환 = 보낸 메시지 수. send는 저녁 창이면 장 마감 정리가 모으고, 장중엔 바로 나간다(evening_digest.wrap)."""
    k = (now or datetime.now(KST)).astimezone(KST)
    hm, today = (k.hour, k.minute), k.strftime("%Y-%m-%d")
    day, night = (9, 10) <= hm <= (15, 20), (20, 15) <= hm <= (21, 35)
    if not _cfg["url"] or k.weekday() >= 5 or not (day or night):
        return 0
    st = state if state is not None else _load()
    if st.get("day") != today:
        st.clear()
        st.update(day=today, sent={}, closed=False)
    if night and st["closed"]:
        return 0
    p = fetch(get)
    rec, trk = (p.get("days") or {}).get(today), p.get("track") or {}
    if not rec or "pull" not in rec or trk.get("day") != today or bool(rec.get("live")) != day:
        return 0                                    # 휴장 · 오늘 시세가 아직 없음 · 저녁인데 종가 기록이 아직 안 만들어짐
    if day:
        new = [e for e in rec["pull"] if isinstance(e["ev"], (int, float)) and e["ev"] > st["sent"].get(e["t"], 0)]
        for e in new:
            st["sent"][e["t"]] = e["ev"]
        head = f"📐 <b>섹터 눌림</b> {k.strftime('%H:%M')} · {len(new)}종목 · 잠정(종가로 확정)"
    else:
        new, st["closed"] = rec["pull"], True
        head = f"📐 <b>시작된 섹터 눌림</b> · 종가 확정 {len(new)}건"
        print(f"[섹터눌림] {today} 종가 — {len(new)}건 · 따라가는 종목 {len(trk.get('rows') or [])}", flush=True)
    if new:
        tail = TAIL if any(isinstance(e["ev"], (int, float)) for e in new) else ""
        send(text(new, trk.get("rows") or [], head) + tail)
    if state is None:
        _save(st)
    return int(bool(new))


def on_demand(get=requests.get):
    if not _cfg["url"]:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    try:
        t = fetch(get).get("track") or {}
    except Exception as e:
        return f"섹터 눌림을 못 받았어: {e}"
    if not t.get("day"):
        return "📐 섹터 눌림 기록이 아직 없어."
    rows = sorted([r for r in t["rows"] if r.get("zone")], key=lambda r: r["start"], reverse=True)
    evs = [{"t": r["t"], "n": r["n"], "sector": r["sector"], "start": r["start"], "ev": r["zone"]} for r in rows]
    s = text(evs, rows, f"📐 <b>지금 눌림 구간</b> · {_md(t['day'])} {'지금 시세' if t.get('live') else '종가'} · {len(rows)}종목").replace("</b> 닿음", "</b> 아래")
    return s + "\n<i>시작된 섹터 주도주의 위치 · 매수 신호 아님</i>"


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[섹터눌림] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
