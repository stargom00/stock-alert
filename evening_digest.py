"""v3.23 장 마감 정리 — 저녁에 따로 오던 알림 5개를 한 메시지로.
사용자 2026-12-16 "지금 여러가지를 간단하게 받을 수 있는 방법을 모색해봐. 지금 받는 알림을 활용하면 좋겠다." → 저녁 5개를 1개로 "괜찮아".
대상: 테마 신호 확정 · 돈 들어온 종목(폭발·초반) · 120일선 돌파 장대양봉 · 거래대금 상위 10 · 주도 섹터. 각 알림의 판정·문구는 그대로 두고,
보내는 함수만 wrap()으로 감싼다 — 평일 20:15(KST) 뒤에 온 메시지는 모아 뒀다가 한 번에 보낸다. 그 밖의 시간(장중 알림)은 바로 보낸다.
보내는 때(AI 어림값): 20:42 뒤 거래대금·주도 섹터가 다 모였고 테마 정리도 왔으면 바로, 아니면 21:00에 모인 것만. 그 뒤에 늦게 온 건 따로 바로 보낸다.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
ORDER = ("theme", "money", "sectorpull", "pullback", "ma120", "macross", "rsi", "turnover", "leaders", "mine")
BUFFER_FROM, FLUSH_FROM, FLUSH_HARD = (20, 15), (20, 42), (21, 0)
MAX_LEN = 3800           # 텔레그램 한 메시지 4096자 — 넘으면 칸 경계에서 나눠 보낸다


def state_path():
    """저녁 묶음의 상태 파일(v3.23 이름 그대로). 다른 묶음은 Digest.path()가 이름만 바꿔 쓴다."""
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "evening_digest_state.json")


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


def _today_state(st, k):
    today = k.strftime("%Y-%m-%d")
    if st.get("day") != today:
        st.clear()
        st.update(day=today, buf={}, flushed=False)
    return st


def strip_tail(text):
    """설명 꼬리(<i>…</i>만 있는 줄)와 빈 줄을 뺀다."""
    return "\n".join(l for l in text.split("\n") if l.strip() and not re.fullmatch(r"\s*<i>.*</i>\s*", l))


def short_turnover(text):
    """거래대금 상위 10 → 제목 + 이름 한 줄 + 새로 들어온·빠진 줄."""
    ls = strip_tail(text).split("\n")
    names = [m.group(1) for l in ls if re.match(r"^\d+\. ", l) for m in [re.search(r"(<a [^>]+>[^<]+</a>)", l)] if m]
    return "\n".join([ls[0]] + ([" · ".join(names)] if names else []) + [l for l in ls[1:] if l.startswith(("🆕", "↘"))])


def short_leaders(text, show=3):
    """매일 루틴 → 시장 판단 한 줄 + 주도 섹터 상위 3(대장 줄 포함)."""
    ls, out, keep = text.split("\n"), [], False
    for l in ls:
        m = re.match(r"^(\d+)\. ", l)
        if l.startswith("<b>① 시장</b>"):
            out.append("🧭 <b>섹터</b> · " + l.replace("<b>① 시장</b>", "시장").strip())
        elif l.startswith("<b>② 오늘 터진 섹터</b>"):
            out.append(l.replace("② ", ""))
        elif l.startswith("<b>계속 강한 섹터</b>"):
            out.append(l)
        elif m:
            keep = int(m.group(1)) <= show
            if keep:
                out.append(l)
        elif keep and l.startswith("   대장"):
            out.append(l)
        else:
            keep = False
    return "\n".join(out) if out else strip_tail(text)


class Digest:
    """한 묶음 — 창 안에 온 메시지를 모았다가 한 번에 보낸다. v3.25: 저녁 하나에서 아침·마감 전·저녁 셋으로.
    weekdays_only = 평일만 모은다(아니면 매일). need = 이 칸들이 다 모이면 flush_from부터 바로 보낸다(아니면 flush_hard에 모인 것만)."""

    def __init__(self, name, title, order, buffer_from, flush_from, flush_hard, buffer_to=(23, 59), need=(), weekdays_only=True):
        self.name, self.title, self.order = name, title, tuple(order)
        self.buffer_from, self.buffer_to, self.flush_from, self.flush_hard = buffer_from, buffer_to, flush_from, flush_hard
        self.need, self.weekdays_only = tuple(need), weekdays_only

    def path(self):
        return state_path().replace("evening_digest_state", f"{self.name}_digest_state")

    def _state(self, state, k):
        st = state if state is not None else _load(self.path())
        return _today_state(st, k)

    def _on(self, k):
        return not (self.weekdays_only and k.weekday() >= 5)

    def wrap(self, send, key, shorten=strip_tail, state=None, clock=None):
        """send를 감싼 함수. 창 안이고 아직 정리를 안 보냈으면 모아 두고, 아니면 그대로 보낸다."""
        def f(text, *a, **kw):
            k = _kst(clock() if clock else None)
            st = self._state(state, k)
            if self._on(k) and self.buffer_from <= (k.hour, k.minute) <= self.buffer_to and not st["flushed"] and not a and not kw.get("chat_id"):
                old = st["buf"].get(key)
                st["buf"][key] = (old + "\n" if old else "") + shorten(text)      # 같은 칸에 두 번 오면 이어 붙인다(KR·US 따로 오는 알림)
                if state is None:
                    _save(st, self.path())
                print(f"[정리:{self.name}] {key} 모음({len(st['buf'])})", flush=True)
                return None
            return send(text, *a, **kw)
        return f

    def build(self, day, buf):
        """모인 칸 → 보낼 메시지 목록(길면 칸 경계에서 나눈다)."""
        parts = [buf[k] for k in self.order if buf.get(k)] + [v for k, v in buf.items() if k not in self.order and v]
        msgs, cur = [], f"{self.title} · {day[5:]}"
        for p in parts:
            if len(cur) + len(p) + 2 > MAX_LEN:
                msgs.append(cur)
                cur = p
            else:
                cur += "\n\n" + p
        return msgs + [cur]

    def flush(self, send, state=None, now=None):
        """보낼 때가 됐으면 한 번 보낸다. 반환 = 보낸 메시지 수."""
        k = _kst(now)
        st = self._state(state, k)
        hm = (k.hour, k.minute)
        if not self._on(k) or st["flushed"] or hm < self.flush_from:
            return 0
        buf = st["buf"]
        if not (self.need and all(x in buf for x in self.need)) and hm < self.flush_hard:
            return 0
        n = 0
        if buf:
            for m in self.build(st["day"], buf):
                send(m)
                n += 1
        else:
            print(f"[정리:{self.name}] {st['day']} 모인 것 없음(보내지 않음)", flush=True)
        st["flushed"] = True
        if state is None:
            _save(st, self.path())
        return n


# 저녁: 20:42 뒤 거래대금·주도 섹터·테마가 다 모이면 바로, 아니면 21:00에 모인 것만(v3.23). v3.25: 눌림 추적 · 이평선 · RSI · 내 종목 칸 추가.
EVENING = Digest("evening", "📋 <b>장 마감 정리</b>", ORDER, BUFFER_FROM, FLUSH_FROM, FLUSH_HARD, need=("turnover", "leaders", "theme"))
# 아침(v3.25, 사용자 2026-12-16 "7시로해줘"): 07:00에 오는 것들을 07:06~07:12에 한 통으로. 매일(매크로·관찰종목은 주말에도 온다).
MORNING = Digest("morning", "🌅 <b>아침 준비</b>", ("macro", "flow", "watch", "mine", "prices"), (6, 55), (7, 6), (7, 12), buffer_to=(7, 30), need=("flow",), weekdays_only=False)   # 섹터 수급이 모이면 07:06부터, 아니면(주말 등) 07:12
# 마감 전(v3.25): 종가베팅 후보(14:48)와 120·240일선 돌파 잠정(14:46)을 14:50~14:56에 한 통으로.
PRECLOSE = Digest("preclose", "🌆 <b>마감 전</b>", ("jongga", "macross"), (14, 44), (14, 50), (14, 56), buffer_to=(15, 5), need=("jongga", "macross"))
ALL = (MORNING, PRECLOSE, EVENING)


def wrap(send, key, shorten=strip_tail, state=None, clock=None, digest=None):
    return (digest or EVENING).wrap(send, key, shorten, state, clock)


def build(day, buf, digest=None):
    return (digest or EVENING).build(day, buf)


def flush(send, state=None, now=None, digest=None):
    return (digest or EVENING).flush(send, state, now)


def register(sched, send):
    def run():
        for g in ALL:
            try:
                g.flush(send)
            except Exception as e:
                print(f"[정리:{g.name}] 오류: {e}", flush=True)
    sched.every(1).minutes.do(run)
