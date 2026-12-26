"""v3.35 오늘의 원픽 알림 — 자리·하루 한 번·안 골랐을 때만·가격 재시도·휴장일."""
from datetime import datetime
from zoneinfo import ZoneInfo

import one_pick_alert as oa

KST = ZoneInfo("Asia/Seoul")
LIVE = {"day": "2026-12-22", "code": "093320", "ticker": "093320.KQ", "name": "케이아이<엔엑스", "why": "쉬는 동안 거래량 감소", "reasons": [], "ok": True, "halt": False,
        "o": 0.6, "h": 3.8, "l": -0.5, "c": 2.0, "px": 175500.0, "wrong_px": 165000.0, "wrong_hit": False}


def J(**k):
    return {"ok": True, "trading": True, "window": None, "current": None, "live": LIVE, "stats": {"n": 0}, **k}


def G(j):
    class R:
        def json(self):
            return j
    return lambda *a, **k: R()


def at(h, m, d=23):
    return datetime(2026, 12, d, h, m, tzinfo=KST)


W = {"day": "2026-12-23", "until": "2026-12-24 08:00"}


def test_slots_edges():
    f = lambda h, m, d=23: (oa.slot_of(at(h, m, d)) or [None])[0]      # noqa: E731
    assert [f(9, 4), f(9, 5), f(9, 24), f(9, 25), f(12, 0), f(15, 40), f(15, 41), f(20, 30), f(21, 0)] == [None, "open", "open", None, "mid", None, "close", "night", None]
    assert f(9, 5, 26) is None                                          # 토요일


def test_a_day():
    st, sent = {}, []
    for h, m, j in [(9, 5, J()), (9, 6, J()), (12, 0, J()), (15, 41, J(window=W)), (15, 42, J(window=W)), (20, 30, J(window=W))]:
        oa.check(sent.append, G(j), st, at(h, m))
    assert len(sent) == 4
    assert "출발" in sent[0] and "시가 +0.6%" in sent[0] and "케이아이&lt;엔엑스" in sent[0] and "거래량 감소" in sent[0]
    assert "결과" in sent[2] and "종가 <b>+2.0%</b>" in sent[2] and "고를 시간" in sent[2] and "12-24 08:00" in sent[2]
    assert "아직이야" in sent[3]


def test_picked_means_no_nagging():
    cur = {**LIVE, "day": "2026-12-23"}
    sent = []
    oa.check(sent.append, G(J(window=W, current=cur)), {}, at(15, 41))
    oa.check(sent.append, G(J(window=W, current=cur)), {}, at(20, 30))
    assert len(sent) == 1 and "고를 시간" not in sent[0]
    sent.clear()
    oa.check(sent.append, G(J(live=None)), {}, at(9, 5))                  # 어제 안 골랐으면 흐름 알림도 없다
    assert not sent


def test_retry_then_tell_and_holiday():
    bad, st, sent = {**LIVE, "ok": False}, {}, []
    assert oa.check(sent.append, G(J(live=bad)), st, at(9, 5)) is None and not sent
    assert oa.check(sent.append, G(J(live=bad)), st, at(9, 24)) == "open" and "못 받았어" in sent[0]
    sent.clear()
    assert oa.check(sent.append, G(J(trading=False, window=W, live=None)), {}, at(15, 41, 25)) == "close" and not sent
    assert "체결이 없어" in oa.flow_text({**LIVE, "ok": True, "halt": True}, "mid")
    assert "165,000원 아래로 끝났어" in oa.flow_text({**LIVE, "wrong_hit": True, "wrong_touch": True}, "close")
    assert "종가는 지켰어" in oa.flow_text({**LIVE, "wrong_touch": True}, "close") and "종가로 봐" in oa.flow_text({**LIVE, "wrong_touch": True}, "mid")


def test_command_and_wired():
    oa._cfg["url"] = "http://s"
    assert "아직 원픽 기록이 없어" in oa.on_demand(G(J(live=None))) and "/pick" in oa.on_demand(G(J(live=None)))
    t = oa.on_demand(G(J(stats={"n": 3, "up": 2, "avg": 1.2, "min_n": 20, "ready": False})))
    assert "3번" in t and "2번" in t and "+1.2%" in t and "20번 전" in t
    src = open("main.py", encoding="utf-8").read()
    assert src.count("one_pick_alert.register(") == 1 and src.count("one_pick_alert.on_demand(") == 1
