"""v3.35 오늘의 원픽 알림 — 스캐너 v5.490 GET /api/one-pick.
사용자 2026-12-22 "다음날 그 종목 흐름이 어떻게 되는지 나에게 알림을 보내주고 매일 장이 끝나고 난 뒤에 1종목 골라야된다고 알림보내줘. 훈련하게."
거래일에만(스캐너가 trading으로 알려 준다), 자리마다 하루 한 번(DATA_DIR/one_pick_alert_state.json):
  09:05 어제 고른 종목 출발 · 12:00 중간 · 15:41 결과 + 오늘 원픽 고르기(이미 골랐으면 결과만) · 20:30 아직 안 골랐으면 한 번 더.
시각은 AI 판단. 창 안에 가격을 못 받으면 1분마다 다시 보고, 창이 끝날 때까지 못 받으면 못 받았다고 알린다.
명령 `원픽`. 계산은 전부 스캐너 one_pick.py. 훈련용 — 매수 신호 아님."""
from __future__ import annotations

import html
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url
from scalp_alert import tag_text

ALIASES = ("원픽", "오늘의원픽", "오늘의 원픽", "오늘원픽")
SLOTS = [("open", 545, 565), ("mid", 720, 740), ("close", 941, 970), ("night", 1230, 1260)]      # KST 분: 시작 ≤ 지금 < 끝
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "one_pick_alert_state.json")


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


def slot_of(now=None):
    k = _kst(now)
    m = k.hour * 60 + k.minute
    if k.weekday() >= 5:
        return None
    return next(((n, m == b - 1) for n, a, b in SLOTS if a <= m < b), None)       # (자리, 창의 마지막 분인가)


def _p(v):
    return "–" if v is None else f"{v:+.1f}%"


def _link(r):
    return f"<a href=\"{stock_url(r.get('ticker') or r['code'])}\">{html.escape(r['name'])}</a>"


def _why(r):
    return html.escape(r.get("why") or ", ".join(r.get("reasons") or []))


def flow_text(lv, slot):
    head = {"open": "🎯 <b>어제 원픽 출발</b>", "mid": "🎯 <b>원픽 중간 점검</b>", "close": "🎯 <b>원픽 결과</b>"}[slot]
    out = [f"{head} · {_link(lv)}"]
    if lv.get("halt"):
        return "\n".join(out + ["오늘 정규장 체결이 없어(거래정지일 수 있어)."])
    if not lv.get("ok"):
        return "\n".join(out + ["가격을 못 받았어 — 차트에서 직접 봐 줘."])
    if slot == "open":
        out.append(f"시가 {_p(lv['o'])} · 지금 <b>{_p(lv['c'])}</b> ({lv['px']:,.0f}원)")
    else:
        out.append(f"{'종가' if slot == 'close' else '지금'} <b>{_p(lv['c'])}</b> ({lv['px']:,.0f}원) · 시가 {_p(lv['o'])} · 고가 {_p(lv['h'])} · 저가 {_p(lv['l'])}")
    if lv.get("wrong_hit"):
        out.append(f"⚠️ 적어 둔 틀린 자리 {lv['wrong_px']:,.0f}원 아래로 끝났어")
    elif lv.get("wrong_touch"):                                  # v3.42 틀림은 종가로만(스캐너 v5.525, 사용자 2026-12-26 "종가로 판단해야되지않아?")
        out.append(f"틀린 자리 {lv['wrong_px']:,.0f}원에 장중에 닿았어. " + ("종가는 지켰어" if slot == "close" else "틀렸는지는 종가로 봐"))
    if _why(lv):
        out.append(f"내 근거: {_why(lv)}")
    if slot == "close":
        out.append("근거가 맞았는지 한 줄 돌아보기")
    return "\n".join(out)


def ask_text(j, again=False):
    until = ((j.get("window") or {}).get("until") or "")[5:]
    return ("🎯 <b>오늘 원픽 아직이야</b>\n" if again else "🎯 <b>오늘 원픽 고를 시간</b>\n") + \
        f"딱 한 종목 + 근거 한 줄. {until}까지 고칠 수 있어."


def message(j, slot):
    """이 자리에서 보낼 글. 보낼 게 없으면 None."""
    parts, lv, today = [], j.get("live"), j.get("current")
    if slot in ("open", "mid", "close") and lv:
        parts.append(flow_text(lv, slot))
    if slot == "close" and j.get("window") and not today:
        parts.append(ask_text(j))
    if slot == "night" and j.get("window") and not today:
        parts.append(ask_text(j, True))
    if not parts:
        return None
    return "\n\n".join(parts + ([f"{_cfg['url']}/pick"] if slot in ("close", "night") and _cfg["url"] else []))


def fetch(get=requests.get):
    j = get(f"{_cfg['url']}/api/one-pick", timeout=40, headers=_cfg["headers"]).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "응답 오류")
    return j


def check(send, get=requests.get, state=None, now=None):
    s = slot_of(now)
    if not s:
        return None
    slot, last = s
    day = _kst(now).strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("day") != day:
        st.clear()
        st.update(day=day, done=[])
    if slot in st["done"]:
        return None
    j = fetch(get)
    lv, msg = j.get("live"), None
    if j.get("trading"):
        if slot != "night" and lv and not lv.get("ok") and not last:
            return None                                          # 아직 가격이 없다 — 창 안에서 다시 본다
        msg = message(j, slot)
        if msg:
            send(msg)
    st["done"].append(slot)
    print(f"[원픽] {day} {slot} {'보냄' if msg else '보낼 것 없음'}", flush=True)
    if state is None:
        _save(st)
    return slot


def on_demand(get=requests.get):
    try:
        j = fetch(get)
    except Exception as e:
        return f"🎯 원픽 조회 실패: {e}"
    out = []
    c = j.get("current")
    if c:
        sec = tag_text(c)
        out.append(f"🎯 <b>{c['day'][5:]} 원픽</b> · {_link(c)}{f' 🏷 {sec}' if sec else ''}\n내 근거: {_why(c)}")
    elif j.get("window"):
        out.append(ask_text(j))
    if j.get("live"):
        out.append(flow_text(j["live"], "mid"))
    s = j.get("stats") or {}
    if s.get("n"):
        out.append(f"지금까지 {s['n']}번 · 다음 날 오른 게 {s['up']}번 · 평균 {_p(s['avg'])}"
                   + ("" if s.get("ready") else f"\n<i>{s['min_n']}번 전엔 실력으로 읽지 말기</i>"))
    if not out:
        out.append("🎯 아직 원픽 기록이 없어. 장 끝나고(15:30) 첫 종목을 골라 봐.")
    return "\n\n".join(out) + (f"\n{_cfg['url']}/pick" if _cfg["url"] else "")


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[원픽] 확인 오류: {e}", flush=True)
    sched.every(1).minutes.do(run)
