"""v3.32 내일 후보 밤 알림 — 창·하루 한 번·오늘 판만·문구."""
from datetime import datetime
from zoneinfo import ZoneInfo

import tomorrow_alert as ta

KST = ZoneInfo("Asia/Seoul")


def _j(day="2026-12-22", rows=None):
    rows = [{"code": "199430", "name": "케이엔알시스템", "close": 20450, "chg_pct": 13.11, "res_c": 21450, "res": 22150, "vol_x": 4.77,
             "vol_ok": True, "supply_pct": 23.2},
            {"code": "356860", "name": "TLB", "close": 47750, "chg_pct": 4.7, "res_c": 46850, "res": 49400, "vol_x": 0.85,
             "vol_ok": False, "supply_pct": None}] if rows is None else rows
    return {"ok": True, "day": day, "tomorrow": rows, "stat": {"tomorrow": {"ok": 120, "ok_vol": 40}}}


def _get(p):
    class R:
        def json(self):
            return p
    return lambda *a, **k: R()


def test_window():
    assert not ta.window_open(datetime(2026, 12, 22, 20, 14, tzinfo=KST))
    assert ta.window_open(datetime(2026, 12, 22, 20, 15, tzinfo=KST))
    assert ta.window_open(datetime(2026, 12, 22, 23, 59, tzinfo=KST))
    assert not ta.window_open(datetime(2026, 12, 26, 21, 0, tzinfo=KST))     # 토요일


def test_sends_once_today_only():
    sent, st = [], {}
    now = datetime(2026, 12, 22, 20, 30, tzinfo=KST)
    assert ta.check(sent.append, _get(_j()), st, now) == "2026-12-22"
    assert ta.check(sent.append, _get(_j()), st, now) is None and len(sent) == 1
    sent2, st2 = [], {}
    assert ta.check(sent2.append, _get(_j("2026-12-21")), st2, now) is None and not sent2        # 아직 어제 판
    assert ta.check(sent2.append, _get({**_j(), "tomorrow": None}), st2, now) is None and not sent2   # v5.481 전 판


def test_text():
    t = ta.board_text(_j(), "https://x")
    assert "★ <a" in t and "케이엔알시스템" in t and "띠 21,450~22,150" in t and "4.77배" in t and "위 매물 23.2%" in t
    assert "(+13.1%)" in t and t.count("★ <a") == 1 and "https://x/screen#tmr" in t and "120종목" in t
    assert "없어" in ta.board_text(_j(rows=[]))
    many = ta.board_text(_j(rows=[{"code": f"{i:06d}", "name": f"n{i}", "vol_x": 1} for i in range(15)]))
    assert many.count("<a href") == ta.TOP == 10
