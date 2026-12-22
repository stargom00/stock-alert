"""v3.30 스캘핑·단타 실시간 알림 — 스캐너 v5.473 조건검색(GET /api/scalp)에 새로 걸린 종목을 바로 보낸다.
사용자 2026-12-21 "스켈핑은 내가 즉시 확인해서 진입해야되는거잖아. 이걸 실시간으로 내가 알수있게할수있어? … 발견된 종목은 그때가 지나면
가지고 있지않아도돼. 매매가 이미 끝났을거니까."
- 평일 09:00~15:32 KST, 20초마다 조회(서버는 1분마다 전 종목을 훑는다 → 걸린 뒤 알림까지 대략 1~2분).
- 걸린 1분봉 시각이 지금보다 FRESH_MIN분 넘게 지난 건 보내지 않는다(봇 재시작·지연 때 지난 신호가 몰려오지 않게) — 지나간 신호는 쓸모없다.
- 같은 종목은 **하루 한 번만**(v3.33, 사용자 2026-12-22 "같은 종목이 여러번 알람이 와 … 한번만 받으면될거같은데"). 예전엔 10분 뒤 또 걸리면 🔁로 다시 보냈다.
- `스캘핑 끄기` / `스캘핑 켜기` / `스캘핑`(최근 10분). 숫자 전부 AI 어림값. 표시·알림 전용 — 매수 신호 판정은 사용자.
- v3.31 전용 봇(사용자 "알림봇에서 몇백개가 알림오면 너무 정신없을거같은데, 봇하나 만들까?"): Railway 변수 SCALP_TELEGRAM_TOKEN이
  있으면 알림을 그 봇으로(방 = SCALP_CHAT_ID, 없으면 TELEGRAM_CHAT_ID — 1:1 대화 방 번호는 봇이 달라도 같다). 없으면 얼마냐봇으로.
  새 봇 발송이 실패하면 버리지 않고 얼마냐봇으로 "⚠️ 스캘핑봇 발송 실패" 머리줄을 붙여 보낸다(코인봇 v2.91과 같은 규칙, 발송 함수 공유).
  명령(스캘핑·끄기·켜기)은 얼마냐봇에 둔다 — 새 봇은 보내기만 한다.
"""
from __future__ import annotations

import html
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

FRESH_MIN = 3        # 걸린 지 이 분 안의 것만 보낸다
POLL_SEC = 20
ALIASES = ("스캘핑", "스캘핑 끄기", "스캘핑 켜기", "스캘핑끄기", "스캘핑켜기", "단타")
_cfg = {"url": None, "headers": None}
_mem = {}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "scalp_alert_state.json")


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
    return k.weekday() < 5 and (9, 0) <= (k.hour, k.minute) <= (15, 32)


def _m(hhmm):
    return int(hhmm[:2]) * 60 + int(hhmm[2:4])


def tag_text(h):
    """v3.34 섹터 줄(스캐너 v5.487 tag) — "보안 · 자율주행 (IT서비스)". 스캐너가 아직 안 주면 빈 글."""
    t = h.get("tag")
    if not t:
        return ""
    th, ind = " · ".join(html.escape(x) for x in t.get("themes") or []), html.escape(t.get("industry") or "")
    return f"{th} ({ind})" if th and ind else th or ind or "분류 없음"


def _line(h):
    up = " ↗정배열" if h.get("h_ok") else ""
    g = f" · 1분 거래량 {h['g_x']:g}배" if h.get("g_x") is not None else ""
    sec = tag_text(h)
    return (f"• <a href=\"{stock_url(h.get('ticker') or h['code'])}\">{h['name']}</a>{f" 🏷 <b>{sec}</b>" if sec else ""}\n   {h['px']:,.0f}원 · 일 {h['chg_pct']:+.1f}% · "
            f"1분 {h['b_pct']:+.1f}%{g} · 대금 {h.get('value_eok', 0):,.0f}억{up}")


def pick(p, st, now=None):
    """오늘 판에서 보낼 것 고르기 → 오늘 아직 안 보낸 종목 목록. st는 그 자리에서 갱신된다."""
    k = _kst(now)
    today = k.strftime("%Y-%m-%d")
    if p.get("day") != today:
        return []
    if st.get("day") != today:
        st.clear()
        st.update(day=today, sent={}, off=st.get("off", False))
    nowm = k.hour * 60 + k.minute
    new = []
    for h in sorted(p.get("hits") or [], key=lambda x: x.get("last_at") or ""):
        at = h.get("last_at") or h.get("first_at")
        if not at or nowm - _m(at) > FRESH_MIN:
            continue
        if h["code"] in st["sent"]:
            continue
        new.append(h)
        st["sent"][h["code"]] = at
    return new


def text(new, now=None):
    k = _kst(now)
    out = [f"⚡ <b>스캘핑 걸림</b> {k.strftime('%H:%M')} · {len(new)}종목"]
    out += [_line(h) for h in new]
    out.append("<i>1분 +0.5% · 1분 거래량 2배 · 일 +3% · 거래량 앞 3일 평균 1.5배 — 진입 판단은 직접 · 끄려면 '스캘핑 끄기'</i>")
    return "\n".join(out)


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/scalp", timeout=20, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def check(send, get=requests.get, state=None, now=None):
    if not window_open(now):
        return 0
    st = state if state is not None else (_mem if _mem else _mem.update(_load()) or _mem)
    if st.get("off"):
        return 0
    new = pick(fetch(get), st, now)
    if new:
        send(text(new, now))
        if state is None:
            _save(st)
    return len(new)


def command(t, get=requests.get, state=None, now=None):
    st = state if state is not None else (_mem if _mem else _mem.update(_load()) or _mem)
    t = t.replace(" ", "")
    if t in ("스캘핑끄기",):
        st["off"] = True
        if state is None:
            _save(st)
        return "⚡ 스캘핑 실시간 알림 껐어. 다시 받으려면 '스캘핑 켜기'"
    if t in ("스캘핑켜기",):
        st["off"] = False
        if state is None:
            _save(st)
        return "⚡ 스캘핑 실시간 알림 켰어 — 평일 09:00~15:30, 걸린 지 3분 안의 것만, 종목당 하루 한 번 바로 보내."
    try:
        p = fetch(get)
    except Exception as e:
        return f"⚡ 스캘핑 조회 실패: {e}"
    k = _kst(now)
    nowm = k.hour * 60 + k.minute
    recent = [h for h in p.get("hits") or [] if p.get("day") == k.strftime("%Y-%m-%d") and nowm - _m(h.get("last_at") or "0000") <= 10]
    head = f"⚡ 스캘핑 실시간 알림 {'꺼짐' if st.get('off') else '켜짐'} · 오늘 걸림 {len(p.get('hits') or [])}"
    if not recent:
        return head + "\n최근 10분 안에 걸린 종목 없음."
    return "\n".join([head, "<b>최근 10분</b>"] + [_line(h) for h in sorted(recent, key=lambda x: x["last_at"], reverse=True)])


TOKEN_ENV = "SCALP_TELEGRAM_TOKEN"


def make_sender(send_telegram, env=None, post=None, sleep=None):
    """스캘핑 알림 발송 함수 — 전용 봇 토큰이 없으면 얼마냐봇(send_telegram) 그대로."""
    import coin_bot
    env = os.environ if env is None else env
    tok = (env.get(TOKEN_ENV) or "").strip()
    if not tok:
        return send_telegram
    chat = (env.get("SCALP_CHAT_ID") or env.get("TELEGRAM_CHAT_ID") or "").strip() or None

    def _send(msg):
        ok, why = coin_bot.send(tok, chat, msg, post=post, sleep=sleep)
        if ok:
            return
        print(f"[스캘핑봇] 발송 실패 — {why}", flush=True)
        send_telegram(f"⚠️ <b>스캘핑봇 발송 실패</b>: {html.escape(why)}\n(새 봇에서 Start를 눌렀는지, 토큰이 맞는지 확인)\n\n{msg}")
    return _send


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers
    send = make_sender(send)
    print(f"[스캘핑] 알림 → {'전용 봇' if send.__name__ == '_send' else '얼마냐봇'}", flush=True)

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[스캘핑] 확인 오류: {e}", flush=True)
    sched.every(POLL_SEC).seconds.do(run)
