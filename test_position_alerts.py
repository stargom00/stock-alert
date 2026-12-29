"""v3.39 보유 종목 알림·주간 리포트 — 스캐너 v5.512 응답 모양(스캐너 test_diary.py::test_put_keeps_first_stop_and_bot_reads와 같은 열쇠)."""
import ast
import os
from datetime import date

import position_alerts as m

HERE = os.path.dirname(os.path.abspath(__file__))
P = {"id": 77, "ticker": "047810", "name": "한국항공우주", "mkt": "KR", "entry": 105000, "stop": 101900, "stop0": 101900, "shares": 10}
won = lambda v: f"{v:,.0f}원"


def test_stop_once_a_day_and_again_another_day():
    fired = set()
    k, kind = m.due(P, 101900, fired, "2026-12-28"); fired.add(k)
    assert kind == "stop" and m.due(P, 100000, fired, "2026-12-28") is None          # 같은 날은 한 번
    assert m.due(P, 103000, fired, "2026-12-28") is None
    assert m.due(P, 101000, fired, "2026-12-29")[1] == "stop"                         # 회복 뒤 다른 날 또 닿으면 다시
    assert m.due({**P, "stop": 101000}, 101000, fired, "2026-12-28")[1] == "stop"     # 손절을 옮기면 새 자리
    assert m.due({**P, "stop": None, "stop0": None}, 1, set(), "x") is None


def test_r_uses_first_stop():
    q = {**P, "entry": 100, "stop": 105, "stop0": 90}                                  # 손절을 매수가 위로 올림
    assert m.r_of(q, 120) == 2 and m.due(q, 120, set(), "d") == ("2R", "2R")
    assert m.due(q, 104, set(), "d")[1] == "stop"                                      # 이익 보존 손절도 알린다
    assert m.due(q, 131, {"2R"}, "d") == ("3R", "more") and m.due(q, 131, {"2R", "3R"}, "d") is None
    assert m.r_of({**q, "stop0": None}, 120) is None and m.r_of({"entry": 100, "stop": None}, 120) is None
    assert "105원" in m.text("2R", q, 120, won) and "처음 손절 90원" in m.text("2R", q, 120, won)
    assert "종가로 팔기로" in m.text("stop", P, 101900, won) and "(-3.0% · -1.0R)" in m.text("stop", P, 101900, won)


def test_week():
    assert m.week_range(date(2026, 12, 27)) == ("2026-12-21", "2026-12-26")            # 일요일 → 그 주 월~토(두 주치가 아님)
    w = {"start": "a", "end": "b", "n": 2, "wins": 1, "losses": 1, "pnl": {"KR": 120000, "US": -35.5}, "impulse": 1, "hold": ["한국항공우주"],
         "rows": [{"name": "나", "mkt": "US", "pnl": -35.5, "pct": -3}, {"name": "가", "mkt": "KR", "pnl": 120000, "pct": 8}]}
    t = m.week_text(w, "http://x/diary")
    assert "+120,000원 · −$35.50" in t and t.index("• 가") < t.index("• 나") and "보유 1개: 한국항공우주" in t and "충동" in t
    assert "판 종목이 없어요" in m.week_text({**w, "n": 0, "rows": [], "pnl": {}, "impulse": 0, "hold": []}, "u")


def test_main_flow(monkeypatch=None):
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    fn = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "check_positions")
    from datetime import datetime, timezone, timedelta
    sent, price = [], {"v": 101000}

    class Rq:
        @staticmethod
        def get(url, **k):
            assert url.endswith("/api/watch/positions")
            return type("R", (), {"json": lambda s: {"positions": [P, {**P, "id": 78, "name": "아주IB투자", "ticker": "027360", "stop": None, "stop0": None}]}})()
    ns = dict(datetime=datetime, KST=timezone(timedelta(hours=9)), requests=Rq, SCANNER_URL="http://x", _SCANNER_HEADERS={}, _kr_code=lambda t: t,
              _kr_market_open=lambda: True, _us_market_open=lambda: True, get_stock_data=lambda t: {"price": price["v"], "currency": "KRW"}, _pos_fired={5: {"stages": set()}},
              _pos_last_price={}, _pos_last_price_time={}, _flash_fired={}, FLASH_MAX_GAP_MIN=5, FLASH_DROP_PCT=-5, FLASH_COOLDOWN_MIN=10, _save_sent_log=lambda: None,
              send_telegram=sent.append, format_price=lambda v, c: won(v), position_alerts=m)
    exec(compile(ast.Module([fn], []), "main.py", "exec"), ns)
    ns["check_positions"](); ns["check_positions"]()
    assert len(sent) == 1 and "한국항공우주" in sent[0] and set(ns["_pos_fired"]) == {77, 78}
    price["v"] = 90000
    ns["check_positions"]()
    assert len(sent) == 3 and all("급락" in t for t in sent[1:])                        # 손절을 안 적은 종목도 급락은 알린다


def test_old_journal_not_read_for_holdings():
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    tree = {n.name: ast.get_source_segment(src, n) for n in ast.parse(src).body if isinstance(n, ast.FunctionDef)}
    assert "/api/diary/week" in tree["weekly_report"] and "/api/journal" not in tree["weekly_report"]


def test_sell_price_once():
    import position_alerts as pa
    p = {"name": "가", "entry": 100, "stop": 90, "stop0": 90, "target": 115}
    k = pa.due(p, 115, set(), "2026-12-30")
    assert k == ("target:115", "target") and pa.due(p, 118, {k[0]}, "2026-12-31") is None and pa.due(p, 114, set(), "2026-12-30") is None
    assert pa.due(p, 121, {k[0]}, "2026-12-31") == ("2R", "2R") and pa.due({**p, "target": None}, 118, set(), "x") is None
    assert "파는 가격에 닿음" in pa.text("target", p, 116, lambda v: f"{v:,}원")
