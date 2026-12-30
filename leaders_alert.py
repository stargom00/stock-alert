"""v2.98 주도 섹터 · 매일 루틴 — 스캐너(v5.406 GET /api/leaders)가 장 마감 후 만든 판을 하루 한 번 보내고, `주도` = 지금 판.
사용자 2026-11-30 "지금 강한종목, 강한 섹터를 따라가는것이야" → "응 붙이고 매일루틴을 알림으로 받으면좋겠어. 웹에도 보여주고."
루틴 = 시장(지수 50일선) → 섹터(점수 상위 5 · 며칠째) → 대장(RS 순) → 자리(돌파·눌림목 탭 확인).
점수·대장·유지 일수는 전부 스캐너 leaders.py — 여기는 받아서 보내기만. 판 날짜마다 한 번(DATA_DIR/leaders_alert_state.json).
보내는 창(AI 어림값): 평일 20:40~23:59 KST, 15분마다 — 스캐너가 거래대금 순위(20:10 뒤) 다음에 판을 만든다(1~2분).
관심 신호 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests
from autolink import stock_url

ALIASES = ("주도", "주도섹터", "주도 섹터", "루틴", "매일루틴", "매일 루틴")
SHOW = 5
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "leaders_alert_state.json")


def load_state(path=None):
    try:
        with open(path or state_path(), encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(st, path=None):
    path = path or state_path()
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(tmp, path)


def window_open(now=None):
    k = (now or datetime.now(ZoneInfo("UTC"))).astimezone(ZoneInfo("Asia/Seoul"))
    return k.weekday() < 5 and (k.hour, k.minute) >= (20, 40)


def _pct(x):
    return "—" if x is None else f"{x * 100:+.1f}%"


def _link(t, name):
    return f'<a href="{stock_url(str(t)[:6])}">{name}</a>'


def board_text(p, url=None):
    s = p.get("snapshot")
    if not s:
        return "🧭 주도 섹터 판이 아직 없어 — 거래일 20:10(한국 시간) 뒤 거래대금 순위가 기록되면 처음 만들어져."
    out = [f"🧭 <b>매일 루틴</b> · {s['day'][5:]} 종가", "", f"<b>① 시장</b> {s.get('verdict') or ''}"]
    for m in s.get("market") or []:
        if m:
            out.append(f"  {m['name']} {m['close']:,.0f} · {'50일선 위' if m['above50'] else '50일선 아래'} · 5일 {_pct(m['ret5'])}")
    if p.get("today"):      # v3.53 스캐너 v5.543 섹터 한 표 — 하루와 흐름은 다른 순서라 이름을 나눠 부른다
        out += ["", "<b>② 오늘 터진 섹터</b> " + ", ".join(p["today"])] + ([f"둘 다 강한 곳: {', '.join(p['both'])}"] if p.get("both") else [])
    out += ["", f"<b>계속 강한 섹터</b> (5일·20일 흐름 상위 {SHOW})"]
    lead = [b for b in s.get("baskets") or [] if b.get("rank") and b["rank"] <= SHOW]
    for b in lead:
        days = b.get("lead_days") or 1
        pv = b.get("lead_prev")      # v3.40 쉬었다 돌아온 섹터(스캐너 v5.517) — 처음 뜬 🆕와 구분
        tag = f"다시 {days}일째(앞서 {pv['days']}일 주도, {pv['rest']}일 쉼)" if pv else "🆕" if days == 1 else f"{days}일째"
        top = f" · 대금상위 {b['top20']}" if b.get("top20") else ""
        out.append(f"{b['rank']}. <b>{b['name']}</b> {b['score']:.0f}점 · {tag} · 5일 {_pct(b['ret5'])} · 20일 {_pct(b['ret20'])}{top}")
        ls = b.get("leaders") or []
        if ls:
            out.append("   대장 " + ", ".join(f"{_link(l['ticker'], l['name'])}{'(RS ' + str(l['rs']) + ')' if l.get('rs') is not None else ''}" for l in ls[:2]))
    news = [b["name"] for b in lead if (b.get("lead_days") or 1) == 1 and not b.get("lead_prev")]
    out += ["", "<b>③ 오늘 할 일</b>",
            "• 시장이 '쉬기'면 새 매수 없이 관심 목록만" if (s.get("verdict") or "").startswith("쉬기") else "• 며칠째 상위인 섹터부터 본다",
            "• 대장이 돌파·눌림목 탭에 떴나 확인 — 안 떴으면 기다리기",
            "• 돌파는 당일이 아니라 다음 며칠 거래량으로 판정"]
    if news:
        out.append(f"• 새로 상위 {SHOW}: {', '.join(news)} — 하루짜리인지 내일 다시 보기")
    warn = []
    if not s.get("top20_known"):
        warn.append("거래대금 순위 없음")
    if not s.get("rs_known"):
        warn.append("RS 없음(대장 = 20일 수익률 순)")
    tail = f"<i>관심 신호 · 측정 전{' · ⚠ ' + ' · '.join(warn) if warn else ''}</i>"
    out += ["", tail + (f"\n{url}/sectors" if url else "")]
    return "\n".join(out)


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/leaders", timeout=60, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    try:
        t = get(f"{_cfg['url']}/api/sector-board", timeout=90, headers=_cfg["headers"]).json()
        if t.get("ok") and t.get("day") == (p.get("snapshot") or {}).get("day"):      # 날짜가 다르면 섞지 않는다
            p = {**p, "today": t["today"], "both": t["both"]}
    except Exception as e:
        print(f"[주도] 오늘 터진 섹터를 못 받음: {type(e).__name__}: {e}", flush=True)
    return p


def on_demand(get=requests.get):
    try:
        return board_text(fetch(get), _cfg["url"])
    except Exception as e:
        return f"🧭 주도 섹터 조회 실패: {e}"


def check(send, get=requests.get, state=None, now=None):
    """오늘(KST) 판이 생겼으면 한 번 보낸다. 반환 = 보낸 판 날짜 또는 None."""
    if not window_open(now):
        return None
    p = fetch(get)
    s = p.get("snapshot")
    today = (now or datetime.now(ZoneInfo("UTC"))).astimezone(ZoneInfo("Asia/Seoul")).strftime("%Y-%m-%d")
    st = state if state is not None else load_state()
    if not s or s["day"] != today or st.get("last_sent") == today:
        print(f"[주도] 보낼 것 없음(판 {s and s['day']} · 오늘 {today} · 보낸 날 {st.get('last_sent')})", flush=True)
        return None
    send(board_text(p, _cfg["url"]))
    st["last_sent"] = today
    if state is None:
        save_state(st)
    return today


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[주도] 확인 오류: {e}", flush=True)
    sched.every(15).minutes.do(run)
