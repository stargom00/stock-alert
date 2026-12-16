"""v3.25 눌림 추적 알림 — 스캐너 v5.460 /api/fib-pullback 실제 모양(test_fixtures/fib_pullback_20261215.json: 스캐너 fib_pullback.board가
실데이터 5종목으로 만든 판)."""
import json
import os
from datetime import datetime

import fib_pullback_alert as m

HERE = os.path.dirname(os.path.abspath(__file__))
P = json.load(open(os.path.join(HERE, "test_fixtures", "fib_pullback_20261215.json"), encoding="utf-8"))
at = lambda h, mi, d=15: datetime(2026, 12, d, h, mi, tzinfo=m.KST)


class R:
    def __init__(self, p):
        self.p = p

    def json(self):
        return self.p


def test_text_real_board():
    t = m.text(P)
    assert t.startswith("↩️ <b>눌림 추적</b> · 12-15 · 오늘 일 4종목")
    assert "2번째 눌림 — 눌림 시작 · 0.382 닿음(62.7%) · 깊이 0.42 · 거래대금 33% · 꼭지 +19%" in t
    assert "1번째 눌림 — 0.382 닿음(62.7%) · 깊이 0.47 · 거래대금 85% · 꼭지 +137.1%" in t
    assert "1번째 눌림 — ✅ 전고점 돌파" in t and "매수 신호 아님" in t and "⚠" not in t
    assert m.ev_text(0.5, P["again"]) == "0.5 닿음(52.8%)" and m.ev_text(0.618, P["again"]) == "0.618 닿음(41.7%)"
    assert m.ev_text("broke", {}) == "✖️ 무효(시작점 이탈)" and m.ev_text(0.5, {}) == "0.5 닿음"


def test_only_today_and_mine_first_and_cap():
    p = json.loads(json.dumps(P))
    rows = p["snapshot"]["rows"]
    rows[1]["today"] = []                                        # 오늘 일 없는 눌림은 저녁 알림에서 빠지고 `눌림` 명령에는 나온다
    rows[2]["mine"] = True
    t = m.text(p)
    assert "오늘 일 3종목" in t and "깊이 0.47" not in t
    lines = t.split("\n")
    assert lines[1].startswith("• ⭐ ") and rows[2]["name"] in lines[1]
    assert sum(l.startswith("• ") for l in lines) == 3
    full = m.text(p, only_today=False)
    assert "눌림 중 4종목" in full and "눌림 중 · 깊이 0.47" in full
    p["snapshot"]["rows"] = [dict(rows[0], name=f"종목{i}") for i in range(14)]
    assert "외 4종목" in m.text(p)
    p["snapshot"]["meta"]["universe"] = "themes_all"
    assert "⚠ 시총 목록을 못 받아" in m.text(p)
    assert "아직 없어" in m.text({"ok": True, "snapshot": None})


def test_check_once_after_board_is_built():
    m._cfg.update(url="http://x", headers={})
    sent, st, calls = [], {}, []
    get = lambda *a, **k: (calls.append(a[0]), R(P))[1]
    assert m.check(sent.append, get, st, at(20, 14)) == 0 and calls == []                      # 창 밖엔 묻지도 않는다
    assert m.check(sent.append, get, st, at(20, 20, 16)) == 0 and sent == []                   # 판 날짜가 오늘이 아니면 기다린다
    assert "sent" not in st
    assert m.check(sent.append, get, st, at(20, 30)) == 1 and sent[0].startswith("↩️")
    assert m.check(sent.append, get, st, at(20, 35)) == 0 and len(sent) == 1                   # 하루 한 번
    assert m.check(sent.append, get, {}, at(20, 30, 19)) == 0                                  # 12-19 토
    quiet = json.loads(json.dumps(P))
    for r in quiet["snapshot"]["rows"]:
        r["today"] = []
    st2, s2 = {}, []
    assert m.check(s2.append, lambda *a, **k: R(quiet), st2, at(20, 30)) == 0 and s2 == [] and st2["sent"] == "2026-12-15"   # 오늘 일이 없으면 조용히


def test_wired():
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    assert src.count('fib_pullback_alert.register(schedule, evening_digest.EVENING.wrap(send_telegram, "pullback")') == 1
    assert "fib_pullback_alert.ALIASES" in src and src.count("\nimport fib_pullback_alert\n") == 1


def test_wave_money_line_v326():
    p = json.loads(json.dumps(P))
    rows = p["snapshot"]["rows"]
    rows[0].update(wave_prev_pct=73, wave_top_eok=1088)
    rows[1].update(wave_prev_pct=140, wave_top_eok=500)
    t = m.text(p)
    assert "거래대금 33% · ⚠ 앞 파동 거래대금의 73% · 꼭지 +19%" in t and "거래대금 85% · 앞 파동 거래대금의 140% · 꼭지" in t
    assert m.text(P).count("앞 파동") == 0                                        # 값이 없는 판(첫 파동 · 옛 판)은 그대로


def test_watch_quick_shortcut_v326():
    import ast
    import re
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    tree = ast.parse(src)
    code = "\n".join(ast.get_source_segment(src, n) for n in tree.body
                     if (isinstance(n, ast.FunctionDef) and n.name == "watch_quick_text")
                     or (isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "_WATCH_QUICK"))
    ns = {"re": re}
    exec(code, ns)                                                               # main.py의 그 함수 그대로(재구현 아님)
    f = ns["watch_quick_text"]
    assert f("+에스피소프트 테마 대장") == "관찰종목 에스피소프트 테마 대장" and f("+ 443670") == "관찰종목 443670"
    assert f("＋KH바텍") == "관찰종목 KH바텍" and f("+a\n+b 메모") == "관찰종목 a\n관찰종목 b 메모"
    assert f("-에스피소프트") == "관찰종목삭제 에스피소프트" and f("-a\n-b") is None
    for no in ("+3.5", "-2%", "+", "관찰종목 a", "+a\nb", "+a\n-b", "", "수급 +a", "-3"):
        assert f(no) is None, no
    assert src.index("quick = watch_quick_text(text)") < src.index('if text.startswith(("관찰종목삭제"')
