"""v3.41 1월 추적 글 — 스캐너 v5.519 /api/january 응답 모양."""
import datetime

import january_alert as ja
import review

P = {"ok": True, "day": "2027-01-29", "year": 2027, "top": 2,
     "months": {"2026-12": {"rows": [{"rank": 1, "name": "X", "ret": .5}], "kospi": 0, "final": True},
                "2027-01": {"final": False, "kospi": .03, "rows": [{"rank": i + 1, "name": n, "ret": r} for i, (n, r) in enumerate([("보안", .2), ("로봇", .1), ("원전", -.02), ("조선", -.05)])]}},
     "conditions": [{"name": "미국 회사채 가산금리", "state": None, "m": None}, {"name": "미국 10년−2년 금리차", "state": "bad", "m": {"now": .1, "base_day": "2026-12-24", "bp": -9.0}}],
     "follow": None, "picks": {"base": "2026-12-24", "mid": .021, "kospi": .03}}


class R:
    def __init__(self, p): self.p = p
    def json(self): return self.p


def test_text():
    t = ja.text("http://x", None, lambda *a, **k: R(P))
    assert "1등 보안 +20.0% · 2등 로봇 +10.0% / 꼴찌 원전 -2.0% · 조선 -5.0% (코스피 +3.0%)" in t and "자료 못 받음" in t and "-9bp) ❌" in t and "가운데 값 +2.1%" in t
    assert "못 읽었어" in ja.text("http://x", None, lambda *a, **k: R({"ok": False, "error": "로그인 필요"}))
    assert "첫 기록 전" in ja.text("http://x", None, lambda *a, **k: R({"ok": True, "day": None}))
    f = dict(P, follow={"rows": [{"side": "top", "rank": 1, "name": "보안", "phases": {"feb_mar": {"ret": -.05, "x": -.02}}}]})
    assert "1월 1등 보안 → 2~3월 -5.0% (코스피 대비 -2.0%p)" in "\n".join(ja.lines(f))
    assert ja.review_block("http://x", None, lambda *a, **k: R(P), datetime.date(2027, 7, 17)) == []


def test_in_weekly_review():
    def get(url, **k):
        return R(P if url.endswith("/api/january") else {"ok": True, "lines": [], "baskets": []})
    now = datetime.datetime(2027, 1, 30, 9, 5, tzinfo=review.KST)
    t = review.weekly_text(lambda x: {}, "http://x", None, get, now, rows=[])
    assert t.count("1월 추적") == 1 and t.index("1월 추적") < t.index("이번 주에 할 일")
