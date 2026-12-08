"""v3.08 120일선 돌파 알림 — 스캐너 응답 형태(v5.416 실제 호출 결과, 2026-12-08)."""
from datetime import datetime
from zoneinfo import ZoneInfo

import ma120_break_alert as m

KST = ZoneInfo("Asia/Seoul")
m._cfg["url"] = "http://x"
ROW = {"code": "304100", "ticker": "304100.KQ", "name": "솔트룩스", "close": 16840.0, "prev_close": 13280.0,
       "chg_pct": 26.81, "ma120": 13571.8, "above_ma_pct": 24.08, "volume": 1.0}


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


def _at(h, mi, d=8):
    return datetime(2026, 12, d, h, mi, tzinfo=KST)


def test_sends_once_after_2020():
    sent, st = [], {}
    g = _get({"ok": True, "ready": True, "day": "2026-12-08", "rows": [ROW]})
    assert m.check(sent.append, g, st, _at(20, 19)) == 0 and not g.calls
    assert m.check(sent.append, g, st, _at(20, 20)) == 1
    assert "솔트룩스" in sent[0] and "+26.8%" in sent[0] and "symbol=KRX:304100" in sent[0]
    assert m.check(sent.append, g, st, _at(20, 30)) == 0 and len(sent) == 1


def test_zero_rows_not_sent_but_marked():
    sent, st = [], {}
    g = _get({"ok": True, "ready": True, "day": "2026-12-08", "rows": []})
    assert m.check(sent.append, g, st, _at(21, 0)) == 0 and not sent and st["day"] == "2026-12-08"


def test_not_ready_or_other_day_not_sent():
    sent, st = [], {}
    assert m.check(sent.append, _get({"ok": True, "ready": False, "reason": "확정 전"}), st, _at(21, 0)) == 0
    assert m.check(sent.append, _get({"ok": True, "ready": True, "day": "2026-12-07", "rows": [ROW]}), st, _at(21, 0)) == 0
    assert not sent and "day" not in st


def test_weekend_skip():
    g = _get({"ok": True, "ready": True, "day": "2026-12-12", "rows": [ROW]})
    assert m.check([].append, g, {}, _at(21, 0, 12)) == 0 and not g.calls


def test_error_raises_and_on_demand():
    import pytest
    with pytest.raises(RuntimeError):
        m.check([].append, _get({"ok": False, "error": "일봉 실패 2건"}), {}, _at(21, 0))
    assert "실패" in m.on_demand(_get({"ok": False, "error": "x"}))
    t = m.on_demand(_get({"ok": True, "ready": False, "reason": "오늘 KR 종가 확정 전", "last_day": "2026-12-07", "rows": []}))
    assert "확정 전" in t and "12-07" in t
