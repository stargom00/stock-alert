"""v3.18 `수급 종목명` — 스캐너 v5.454 /api/stock-flow 실제 응답(에스엘 005850, 12-15까지)."""
import json
import os

import stock_flow_cmd as m

ROOT = os.path.dirname(os.path.abspath(__file__))
FX = json.load(open(os.path.join(ROOT, "test_fixtures", "stock_flow_sl_20261215.json"), encoding="utf-8"))
m.configure("http://x")


class R:
    def __init__(self, j): self.j = j
    def json(self): return self.j


def test_query():
    assert m.query("수급 에스엘") == "에스엘" and m.query("수급  005850 ") == "005850" and m.query("종목수급 SK하이닉스") == "SK하이닉스"
    assert m.query("수급") is None and m.query("수급 ") is None and m.query("섹터 수급") is None and m.query("수급에스엘") is None


def test_text_real():
    t = m.text(FX)
    assert t.startswith('💸 <b><a href="') and "symbol=KRX:005850" in t and "에스엘</a></b> 005850 수급 · 12-15까지" in t
    assert "<b>5일 합</b> 외 −337억 · 기 +291억 · 개 +45억" in t and "<b>20일 합</b> 외 −325억 · 기 +268억 · 개 +54억" in t
    assert "외국인 보유율" in t and "→ 14.39% (20거래일)" in t
    pre = t[t.index("<pre>") + 5:t.index("</pre>")].split("\n")
    assert len(pre) == 11 and pre[1].startswith("12-15") and "49,600" in pre[1] and pre[1].split() == ["12-15", "49,600", "−18.1", "+18.1", "−0.5"] and "(만 주)" in pre[0]
    assert pre[-1].startswith("12-02")                                   # 최근 날이 위
    assert "비슷한 이름: 에스엘에스바이오" in t and "오늘 값은 장 마감 뒤" in t
    assert "비슷한 이름" not in m.text({**FX, "candidates": []})


def test_qty_eok():
    assert [m.qty(x) for x in (180519, -180557, -4503, 0, 99999, 1234567)] == ["+18.1", "−18.1", "−0.5", "+0.0", "+10.0", "+123.5"]
    assert [m.eok(x) for x in (291.3, -337.3, None, 12345.0)] == ["+291억", "−337억", "—", "+1.2조"]


def test_on_demand_errors_and_params():
    seen = {}
    def get(url, **kw):
        seen.update(url=url, **kw)
        return R(FX)
    assert "에스엘" in m.on_demand("에스엘", get) and seen["url"] == "http://x/api/stock-flow" and seen["params"] == {"q": "에스엘"}
    assert m.on_demand("zz", lambda *a, **k: R({"ok": False, "error": "zz: 종목을 찾지 못했어"})) == "💸 zz: 종목을 찾지 못했어"
    def boom(*a, **k): raise RuntimeError("timeout")
    assert "조회 실패: timeout" in m.on_demand("x", boom)


def test_routed_before_sector_flow():
    src = open(os.path.join(ROOT, "main.py"), encoding="utf-8").read()
    a, b = src.index('if text.startswith(("수급 ", "종목수급 ")):'), src.index('if text in ("수급", "섹터수급", "섹터 수급"):')
    assert a < b and src.count("stock_flow_cmd.on_demand(q)") == 1 and "<code>수급 종목명</code>" in src


def test_surge_days_line_v319():
    assert "평소보다 크게 들어온 날" not in m.text(FX)                                   # 옛 응답(surge_days 없음)
    p = {**FX, "surge_days": [{"date": "2026-12-11", "who_ko": "기관", "eok": 106.2, "base_eok": 8.3, "mult": 12.8},
                              {"date": "2026-12-14", "who_ko": "기관", "eok": 105.1, "base_eok": 13.7, "mult": 7.7}]}
    t = m.text(p)
    assert "🔥 <b>평소보다 크게 들어온 날</b> 12-11 기관 +106억(12.8배) · 12-14 기관 +105억(7.7배)" in t
    assert t.index("평소보다 크게") < t.index("외국인 보유율")
    assert "평소보다 크게 들어온 날" not in m.text({**FX, "surge_days": []})


def test_header_lines_up_with_number_columns():
    """v3.21 머리말의 오른쪽 끝이 숫자 칸 오른쪽 끝과 반 칸 안에서 맞는다(한글 한 자 = KW칸)."""
    import json, re
    import stock_flow_cmd as m
    h = m.header().replace(" (만 주)", "")
    w = lambda s: sum(m.KW if ord(c) > 0x2E80 else 1 for c in s)
    for label, end in m.COLS:
        got = w(h[:h.index(label) + len(label)])
        assert abs(got - end) <= 0.5, (label, got, end)
    p = json.load(open("test_fixtures/stock_flow_sl_20261215.json", encoding="utf-8"))
    body = re.search(r"<pre>(.*?)</pre>", m.text(p), re.S).group(1).split("\n")
    assert body[0] == m.header()
    for line in body[1:]:                                  # 숫자 줄의 칸 끝 = COLS (서식을 바꾸면 여기서 걸린다)
        ends = [x.end() for x in re.finditer(r"\S+", line)]
        assert ends == [5] + [e for _, e in m.COLS], line


def test_streak_line_v324():
    """이어서 사거나 판 날 수(스캐너 v5.459 streak) — 2일 이상만, 6일 이상 순매수는 굵게, 20거래일 내내면 '일+'."""
    st = {"foreign": {"n": -7, "eok": -1349.9, "capped": False}, "organ": {"n": 14, "eok": 2326.7, "capped": False}}
    assert m.streak_line(st) == "🔁 외국인 7일 연속 순매도 −1,350억 · <b>기관 14일 연속 순매수 +2,327억</b>"
    assert m.streak_line({"foreign": {"n": 20, "eok": 50.0, "capped": True}, "organ": {"n": 1, "eok": 3.0, "capped": False}}) == "🔁 <b>외국인 20일+ 연속 순매수 +50억</b>"
    assert m.streak_line({"foreign": {"n": 5, "eok": 5.0}, "organ": {"n": 0, "eok": 0.0}}) == "🔁 외국인 5일 연속 순매수 +5억"
    assert m.streak_line({"foreign": {"n": 1, "eok": 1.0}, "organ": {"n": -1, "eok": -1.0}}) is None and m.streak_line(None) is None
    t = m.text({**FX, "streak": st})
    assert t.split("\n")[3].startswith("🔁 외국인 7일") and "🔁" not in m.text(FX)        # 5일 합 · 20일 합 다음 줄, 옛 스캐너 응답이면 없음
