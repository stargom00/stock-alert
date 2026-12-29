"""v3.47 오늘 할 일 — 스캐너 v5.529 /api/routine 모양(스캐너 test_routine.py가 같은 모양을 고정)."""
import json
from datetime import datetime

import pytz

import training as t

T = lambda i, s, done=False, **k: {"id": i, "short": s, "href": f"/{i}", "min": 5, "need": 1, "got": 0, "done": done, **k}      # noqa: E731
BL = [{"key": "pre", "title": "아침", "when": "8:00", "tasks": [T("cal", "섹터 <보기", True), T("think", "기사 하나")]},
      {"key": "study", "title": "공부", "when": "11:00", "tasks": [T("study", "오늘의 수업"), T("drill", "돌파 연습 5판", need=5, got=2)]},
      {"key": "post", "title": "장 끝나고", "when": "3:40", "tasks": [T("pick", "원픽 고르기", True), T("diary", "일지 한 줄", True)]}]
J = {"ok": True, "score": {"done": 3, "total": 6}, "blocks": BL, "course": {"n": 3, "title": "거래대금", "late": [1, 2]}}


def G(p):
    return lambda *a, **k: type("R", (), {"json": staticmethod(lambda: p)})


def at(d, h, mi):
    return t.KST.localize(datetime(2026, 12, d, h, mi)).astimezone(pytz.utc)


def setup_function(_):
    t._cfg.update(url="http://x", headers={})


def test_messages():
    pre = t.message("pre", J)
    assert pre == '🌅 <b>아침</b>  3/6\n✅ <a href="http://x/cal">섹터 &lt;보기</a>\n⬜ <a href="http://x/think">기사 하나</a>'
    st = t.message("study", J)
    assert "돌파 연습 5판</a> 2/5" in st and "📖 3. 거래대금" in st and "밀린 수업 2개" in st and "think" not in st
    assert t.message("post", J) is None                                                    # 다 한 묶음은 안 보낸다
    late = t.message("late", J)
    assert "아직 남은 것 3개" in late and "✅" not in late and "섹터" not in late
    assert t.message("late", {**J, "blocks": BL[2:]}) is None and t.message("pre", {**J, "blocks": BL[1:2]}) is None      # 쉬는 날엔 아침 묶음이 없다
    a = t.message("all", {**J, "course": None})
    assert a.count("http://x/") == 6 and "밀린" not in a


def test_slots_once_a_day_and_migration(tmp_path):
    p, sent = str(tmp_path / "tr.json"), []
    json.dump({"hm": "15:40", "tz": "Asia/Seoul", "on": True, "last": "2026-12-28", "v": 3}, open(p, "w"))      # 지금 운영에 저장된 모양
    run = lambda h, m, d=28: t.check(sent.append, at(d, h, m), p, G(J))      # noqa: E731
    assert [run(7, 59), run(8, 1), run(8, 2), run(9, 1)] == [0, 1, 0, 0]
    assert [run(11, 30), run(11, 31), run(15, 40), run(17, 30), run(17, 45), run(21, 0)] == [1, 0, 0, 1, 0, 0]
    assert ["🌅", "📚", "🔔"] == [x[0] for x in sent] and run(8, 5, 29) == 1
    bad = []
    assert t.check(bad.append, at(29, 11, 0), p, G({"ok": False})) == 1 and "못 받았어" in bad[0] and t.check(bad.append, at(29, 11, 1), p, G(J)) == 0


def test_commands(tmp_path):
    p = str(tmp_path / "tr.json")
    assert "공부 13:00" in t.handle("훈련시간 공부 13:00", p) and t.load(p)["at"]["pre"] == "08:00" and "형식" in t.handle("훈련시간 공부 25:00", p)
    assert "아침 08:00" in t.handle("훈련시간", p)
    assert "끔" in t.handle("훈련끄기", p) and t.check([].append, at(29, 8, 1), p, G(J)) == 0 and "켬" in t.handle("훈련켜기", p)
    for w in ("훈련", "할일", "할 일", "오늘 할 일"):
        assert "원픽" in t.handle(w, p, G(J)), w
    assert "못 받았어" in t.handle("할일", p, G({"ok": False}))
    assert t.handle("NVDA", p) is None and t.handle("훈련 계획", p) is None and t.handle("할일 추가", p) is None


def test_wired_in_main():
    src = open("main.py", encoding="utf-8").read()
    assert src.count("training.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)") == 1 and src.count("_tr = training.handle(text)") == 1


def test_coach_line_only_in_the_morning():
    c = {"focus": {"name": "파는 자리 <적기", "say": "최근 5번 중 4번 빠짐", "tip": "사는 날 적어요."}, "praise": {"name": "손절 자리 적기", "say": "3번 이어서 지킴", "tip": "x"}}
    j = {**J, "coach": c}
    m = t.message("pre", j)
    assert "오늘 챙길 것: <b>파는 자리 &lt;적기</b> (최근 5번 중 4번 빠짐)" in m and "사는 날 적어요." in m and "잘하는 것" in m
    assert "오늘 챙길 것" in t.message("all", j) and "챙길" not in t.message("study", j) and "챙길" not in t.message("late", j)
    assert t.message("pre", {**J, "coach": None}) == t.message("pre", J)
