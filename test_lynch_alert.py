"""v3.29 피터린치 종목 아침 알림 — 창·하루 한 번·오늘 기록만·문구."""
from datetime import datetime
from zoneinfo import ZoneInfo

import lynch_alert as la

KST = ZoneInfo("Asia/Seoul")


def _p(day="2026-12-22"):
    return {"ok": True, "summary": {"d1": {"n": 12, "ex": 0.84, "win_pct": 58}, "d5": {"n": 0}},
            "records": [
                {"id": f"{day}-02", "made_at": f"{day}T07:50:00+09:00", "article": {"title": "기사B", "source": "연합"},
                 "funnel": ["흐름", "섹터", "세부", "끝층"], "picks": [{"code": "058610", "name": "에스피지", "role": "부품·소재", "dir": "up",
                                                                    "pos": {"phase": "초반 · 1차 상승", "sub": "눌림"}}]},
                {"id": f"{day}-01", "made_at": f"{day}T07:49:00+09:00", "article": {"title": "기사A", "source": "뉴스1"},
                 "funnel": ["a", "b", "c"], "picks": [{"code": "083650", "name": "비에이치아이", "role": "피해", "dir": "down", "pos": None}]},
                {"id": "2026-12-21-01", "made_at": "2026-12-21T11:05:00+09:00", "article": {"title": "어제 기사"}, "funnel": ["x", "y", "z"],
                 "picks": [{"code": "000000", "name": "어제종목", "role": "직접", "pos": None}]}]}


def _get(p):
    class R:
        def json(self):
            return p
    return lambda *a, **k: R()


def test_window():
    assert not la.window_open(datetime(2026, 12, 22, 8, 4, tzinfo=KST))
    assert la.window_open(datetime(2026, 12, 22, 8, 5, tzinfo=KST))
    assert la.window_open(datetime(2026, 12, 22, 8, 59, tzinfo=KST))
    assert not la.window_open(datetime(2026, 12, 22, 9, 0, tzinfo=KST))
    assert not la.window_open(datetime(2026, 12, 26, 8, 30, tzinfo=KST))     # 토요일


def test_sends_once_today_only():
    sent, st = [], {}
    now = datetime(2026, 12, 22, 8, 10, tzinfo=KST)
    assert la.check(sent.append, _get(_p()), st, now) == "2026-12-22"
    assert la.check(sent.append, _get(_p()), st, now) is None
    assert len(sent) == 1
    t = sent[0]
    assert t.count("▸") == 2 and "어제종목" not in t                       # 오늘 기록만
    assert t.index("기사A") < t.index("기사B")                             # id 순
    assert "세부 › 끝층" in t and "(내림)" in t and "위치 모름" in t
    assert "+0.84%p · 맞힘 58% · 12건" in t and "D5 아직 없음" in t


def test_no_record_today_no_send(capsys):
    sent, st = [], {}
    assert la.check(sent.append, _get(_p("2026-12-21")), st, datetime(2026, 12, 22, 8, 10, tzinfo=KST)) is None
    assert not sent and "0건" in capsys.readouterr().out


def test_on_demand_latest_day():
    la._cfg["url"] = "https://x"
    t = la.on_demand(_get(_p()))
    assert "12-22" in t and "https://x/lynch" in t


def test_think_first_with_counter():
    p = _p()
    p["records"][0]["think"] = {"one": "다시 쓰면 <자주> 쏜다", "counter": "덜 만들 수도 있다"}
    t = la.board_text(p, "2026-12-22", "https://x")
    assert "읽을 생각 1개" in t.splitlines()[0] and "https://x/lynch" in t.splitlines()[1]
    assert t.index("기사B") < t.index("기사A")                              # 생각이 있는 기사가 앞
    assert "💡 다시 쓰면 &lt;자주&gt; 쏜다" in t and "↔️ 덜 만들 수도 있다" in t and "세부 › 끝층" not in t and "b › c" in t


def test_wired():
    src = open("main.py", encoding="utf-8").read()
    assert src.count("lynch_alert.register(") == 1 and src.count("lynch_alert.on_demand()") == 1
    assert "<code>린치</code>" in src
