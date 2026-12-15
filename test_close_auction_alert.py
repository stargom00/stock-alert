"""v3.13 장 마감 동시호가 알림 — 스캐너 v5.448 /api/close-auction 응답 형태(close_auction.board가 만드는 줄)."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

import close_auction_alert as m

KST = ZoneInfo("Asia/Seoul")
m._cfg["url"] = "http://x"
RULE = {"burst_x": 3.0, "min_base_days": 3, "base_days": 20}
DAY = "2026-12-15"


def row(code, name, val, share, d, mult=None, market="KS"):
    return {"code": code, "name": name, "market": market, "value_mil": val, "vol": 1, "pre_px": 100.0, "px": 100.0 * (1 + d / 100), "dir_pct": d,
            "share_pct": share, "base_mil": None if mult is None else val / mult, "mult": mult, "burst": bool(mult is not None and mult >= 3)}


class R:
    def __init__(self, p): self.p = p
    def json(self): return self.p


def _get(p):
    calls = []
    def g(url, **kw):
        calls.append(url)
        return R(p)
    g.calls = calls
    return g


def _at(h, mi, d=15):
    return datetime(2026, 12, d, h, mi, tzinfo=KST)


def _resp(rows, base_days, day=DAY, state=None):
    return {"ok": True, "day": day, "rows": rows, "base_days": base_days, "n_all": 2000, "rule": RULE, "state": state or {"day": day, "status": "기록", "detail": ""}}


def test_first_days_send_share_ranking_once():
    rows = [row("005930", "삼성전자", 298350, 11.2, -0.4), row("000660", "SK하이닉스", 120000, 6.0, 0.84), row("123456", "작은종목", 3000, 40.0, 1.0, market="KQ")]
    sent, st = [], {}
    g = _get(_resp(rows, 0))
    assert m.check(sent.append, g, st, _at(15, 31)) == 0 and not g.calls                    # 15:32 전
    assert m.check(sent.append, g, st, _at(15, 32)) == 1
    t = sent[0]
    assert "비중 큰 종목" in t and "지금 0일" in t and "작은종목" not in t                       # 50억 미만은 뺀다
    assert t.index("삼성전자") < t.index("SK하이닉스")                                         # 비중 큰 순
    assert "2,984억" in t and "비중 11.2%" in t and "▼ -0.40%" in t and "▲ +0.84%" in t and "symbol=KRX:005930" in t
    assert m.check(sent.append, g, st, _at(15, 40)) == 0 and len(sent) == 1 and len(g.calls) == 1   # 하루 한 번, 다시 안 부른다


def test_with_baseline_sends_only_bursts():
    rows = [row("111111", "가", 5000, 30.0, 1.5, mult=8.0, market="KQ"), row("222222", "나", 20000, 9.0, -2.0, mult=3.0), row("333333", "다", 90000, 5.0, 0.1, mult=1.2)]
    sent = []
    assert m.check(sent.append, _get(_resp(rows, 5)), {}, _at(15, 34)) == 1
    t = sent[0]
    assert "터진 종목" in t and "2종목" in t and "평소 <b>8배</b>" in t and "평소 <b>3배</b>" in t and ">다<" not in t
    sent = []
    assert m.check(sent.append, _get(_resp([rows[2]], 5)), {}, _at(15, 34)) == 1 and "터진 종목 없음" in sent[0]


def test_waits_then_reports_missing_record():
    sent, st = [], {}
    old = _resp([], 3, day="2026-12-14", state={"day": DAY, "status": "앞 스냅샷 없음", "detail": "15:20~15:30에 서버가 못 찍음 — 오늘은 기록 없음"})
    assert m.check(sent.append, _get(old), st, _at(15, 40)) == 0 and not sent and "day" not in st   # 아직 기다린다(어제 판을 오늘 것으로 보내지 않는다)
    assert m.check(sent.append, _get(old), st, _at(16, 30)) == 1
    assert "기록 없음" in sent[0] and "못 찍음" in sent[0] and st["day"] == DAY
    assert m.check(sent.append, _get(old), st, _at(16, 32)) == 0 and len(sent) == 1


def test_holiday_and_weekend_silent():
    sent, st = [], {}
    idle = _resp([], 3, day="2026-12-24", state={"day": None, "status": "대기", "detail": ""})
    assert m.check(sent.append, _get(idle), st, _at(16, 30, 25)) == 0 and not sent and st["day"] == "2026-12-25"   # 휴장일: 서버가 일하지 않음
    g = _get(_resp([], 3, day="2026-12-19"))
    assert m.check(sent.append, g, {}, _at(15, 40, 19)) == 0 and not g.calls                                    # 토요일
    g = _get(_resp([], 3))
    assert m.check(sent.append, g, {}, _at(17, 0)) == 0 and not g.calls                                         # 창 밖


def test_error_and_on_demand():
    with pytest.raises(RuntimeError):
        m.check([].append, _get({"ok": False, "error": "기록 읽기 실패"}), {}, _at(15, 40))
    assert "조회 실패" in m.on_demand(_get({"ok": False, "error": "x"}))
    none = {"ok": True, "day": None, "rows": [], "base_days": 0, "rule": RULE, "state": {"status": "대기", "detail": ""}}
    assert "아직 없어" in m.on_demand(_get(none))
    assert "비중 큰 종목" in m.on_demand(_get(_resp([row("005930", "삼성전자", 298350, 11.2, -0.4)], 1)))
    assert m.eok(298350) == "2,984억" and m.eok(5550) == "55.5억"
    src = open("main.py", encoding="utf-8").read()
    assert src.count("close_auction_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)") == 1 and src.count("close_auction_alert.on_demand()") == 1
