"""v2.98 주도 섹터 · 매일 루틴. 실데이터: fixtures/leaders_20261127.json.gz(스캐너 v5.406 실제 판 — 거래대금 순위·RS 없는 형태).
사보타주 확인(2026-11-30, 전부 FAIL 확인 후 원복): 같은 날 두 번 보내기 / 20:40 전 보내기 / 상위 5 대신 전부 / 🆕 표시 제거 / '쉬기' 분기 뒤집기 / main 라우팅 제거."""
from __future__ import annotations

import copy
import gzip
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import leaders_alert as la

HERE = os.path.dirname(os.path.abspath(__file__))
KST = ZoneInfo("Asia/Seoul")
SNAP = json.load(gzip.open(os.path.join(HERE, "fixtures", "leaders_20261127.json.gz"), "rt", encoding="utf-8"))


def _p(day="2026-11-27", **kw):
    s = copy.deepcopy(SNAP)
    s["day"] = day
    s.update(kw)
    return {"ok": True, "snapshot": s, "days": [day]}


class Get:
    def __init__(self, p):
        self.p = p

    def __call__(self, url, **kw):
        assert url.endswith("/api/leaders")
        p = self.p

        class R:
            def json(self):
                return p
        return R()


def test_text_real():
    t = la.board_text(_p(), "https://x")
    assert "매일 루틴</b> · 11-27" in t and "쉬기" in t and "새 매수 없이 관심 목록만" in t
    assert t.count("   대장 ") == 5 and "<b>로봇</b> 100점 · 🆕" in t and "<b>원전</b>" not in t
    assert "새로 상위 5: 로봇, 화장품, 보안, 치매·아리바이오, 비만치료제" in t
    assert "거래대금 순위 없음" in t and "RS 없음" in t and "https://x/sectors" in t and "chart/?symbol=KRX:" in t
    s = copy.deepcopy(SNAP)
    for b in s["baskets"]:
        b["lead_days"] = 3
    s["verdict"] = "공격 가능 — 지수가 50일선 위"
    t2 = la.board_text({"ok": True, "snapshot": s})
    assert "3일째" in t2 and "새로 상위" not in t2 and "관심 목록만" not in t2 and "며칠째 상위인 섹터부터" in t2
    assert "아직 없어" in la.board_text({"ok": True, "snapshot": None})


def test_check_once_per_day_after_2040():
    la._cfg["url"] = "http://x"
    sent, st = [], {}
    before = datetime(2026, 11, 27, 20, 30, tzinfo=KST)
    after = datetime(2026, 11, 27, 20, 45, tzinfo=KST)
    assert la.check(sent.append, Get(_p()), st, before) is None and sent == []
    assert la.check(sent.append, Get(_p()), st, after) == "2026-11-27" and len(sent) == 1
    assert la.check(sent.append, Get(_p()), st, after) is None and len(sent) == 1
    assert la.check(sent.append, Get(_p("2026-11-26")), {}, after) is None
    assert la.check(sent.append, Get(_p("2026-11-28")), {}, datetime(2026, 11, 28, 21, 0, tzinfo=KST)) is None   # 토요일


def test_routed_in_main():
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    assert src.count("leaders_alert.on_demand()") == 1 and src.count("leaders_alert.register(") == 1
    assert "<code>주도</code>" in src


def test_comeback_is_not_new():
    """v3.40 — 쉬었다 돌아온 섹터에 🆕를 붙이지 않는다."""
    s = copy.deepcopy(SNAP)
    s["baskets"][0].update(lead_days=1, lead_prev={"days": 6, "rest": 3, "last": "2026-12-18"})
    t = la.board_text({"ok": True, "snapshot": s})
    assert "<b>로봇</b> 100점 · 다시 1일째(앞서 6일 주도, 3일 쉼)" in t and "새로 상위 5: 화장품" in t


def test_today_and_steady_are_named_apart():
    """v3.53 오늘 터진 섹터(스캐너 /api/sector-board)와 계속 강한 섹터를 나눠 부른다. 날짜가 다르거나 못 받으면 오늘 줄만 빠진다."""
    import evening_digest as ed
    R = lambda p: type("R", (), {"json": staticmethod(lambda: p)})      # noqa: E731
    get = lambda day: (lambda u, **k: R({"ok": True, "day": day, "today": ["ESS", "우주항공"], "both": ["우주항공"]}) if "sector-board" in u else R(_p()))      # noqa: E731
    la._cfg.update(url="https://x", headers={})
    t = la.board_text(la.fetch(get("2026-11-27")))
    assert "<b>② 오늘 터진 섹터</b> ESS, 우주항공\n둘 다 강한 곳: 우주항공" in t and t.index("오늘 터진") < t.index("<b>계속 강한 섹터</b>")
    s = ed.short_leaders(t)
    assert "오늘 터진 섹터</b> ESS, 우주항공" in s and s.count("대장") == 3
    assert "오늘 터진" not in la.board_text(la.fetch(get("2026-11-26")))
