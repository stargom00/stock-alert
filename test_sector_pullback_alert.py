"""v3.38 시작된 섹터의 눌림 알림 — 스캐너 v5.507 /api/theme-calendar 모양(test_fixtures/theme_calendar_20261224.json: 스캐너 함수가 실데이터로 만든 12-24 판)."""
import copy
import json
import os
from datetime import datetime

import evening_digest
import sector_pullback_alert as m

HERE = os.path.dirname(os.path.abspath(__file__))
P = json.load(open(os.path.join(HERE, "test_fixtures", "theme_calendar_20261224.json"), encoding="utf-8"))
at = lambda h, mi, d=24: datetime(2026, 12, d, h, mi, tzinfo=m.KST)
m._cfg.update(url="http://x", headers={})


class R:
    def __init__(self, p):
        self.p = p

    def json(self):
        return self.p


def live(pull=None):
    p = copy.deepcopy(P)
    p["days"]["2026-12-24"]["live"] = p["track"]["live"] = True
    if pull is not None:
        p["days"]["2026-12-24"]["pull"] = pull
    return p


def test_day_once_per_level_then_deeper():
    sent, st = [], {}
    f = lambda p, t: m.check(sent.append, lambda *a, **k: R(p), st, t)
    assert f(live(), at(9, 5)) == 0 and f(live(), at(9, 15)) == 1
    t = sent[0]
    assert "09:15 · 3종목 · 잠정" in t and "KRX:000910" in t and "유니온</a> <b>0.5</b> 닿음 · 🏷 희토류(12/23 시작)" in t
    assert "지금 2,840 · 다음 0.618 2,684 · 바닥 2,100" in t and "에스피소프트" in t and "바닥 4,210" in t
    assert f(live(), at(9, 20)) == 0 and len(sent) == 1                                      # 같은 선은 다시 안 보낸다
    e = next(x for x in P["days"]["2026-12-24"]["pull"] if x["n"] == "유니온")
    assert f(live([{**e, "ev": 0.382}]), at(10, 0)) == 0                                     # 도로 얕아져도 조용
    assert f(live([{**e, "ev": 0.618}, {**e, "t": "1", "n": "가", "ev": "again"}, {**e, "t": "2", "n": "나", "ev": "broke"}]), at(10, 5)) == 1
    assert "0.618" in sent[1] and "1종목" in sent[1] and "전고점" not in sent[1]                # 돌파·무효는 장중에 말하지 않는다


def test_night_waits_for_final_record_and_once():
    sent, st = [], {"day": "2026-12-24", "sent": {"000910.KS": 0.5}, "closed": False}
    f = lambda p, t: m.check(sent.append, lambda *a, **k: R(p), st, t)
    assert f(live(), at(20, 20)) == 0 and st["closed"] is False                             # 아직 잠정 판
    p = copy.deepcopy(P)
    e = p["days"]["2026-12-24"]["pull"][0]
    p["days"]["2026-12-24"]["pull"] += [{**e, "t": "2", "n": "나<", "ev": "broke"}]
    assert f(p, at(20, 30)) == 1 and "종가 확정 4건" in sent[0] and "유니온" in sent[0] and "나&lt;</a> ✖️ 무효" in sent[0]
    assert f(p, at(20, 35)) == 0 and len(sent) == 1
    assert m.check(sent.append, lambda *a, **k: R(P), {}, at(16, 0)) == 0 and m.check(sent.append, lambda *a, **k: R(P), {}, at(10, 0, 25)) == 0      # 창 밖 · 휴장(오늘 기록 없음)
    quiet = copy.deepcopy(P)
    quiet["days"]["2026-12-24"]["pull"] = []
    assert m.check(sent.append, lambda *a, **k: R(quiet), {}, at(20, 30)) == 0 and len(sent) == 1


def test_on_demand_and_wiring():
    t = m.on_demand(lambda *a, **k: R(P))
    n = sum(1 for r in P["track"]["rows"] if r["zone"])
    assert f"12/24 종가 · {n}종목" in t and "매수 신호 아님" in t and t.index("유니온") < t.index("한국정보통신") and "닿음" not in t
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    assert src.count('sector_pullback_alert.register(schedule, evening_digest.EVENING.wrap(send_telegram, "sectorpull")') == 1 and src.count("sector_pullback_alert.ALIASES") == 1
    assert "sectorpull" in evening_digest.ORDER
