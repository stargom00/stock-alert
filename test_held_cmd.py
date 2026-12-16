"""v3.27 보유 종목 직접 넣기 — 스캐너 v5.462 /api/held-list 응답 모양(스캐너 test_held_list.py가 같은 모양을 고정)."""
import os

import held_cmd as m

HERE = os.path.dirname(os.path.abspath(__file__))
resolve = lambda w: {"삼성전자": "005930.KS"}.get(w)
search = lambda w: {"에스피소프트": "443670", "KH바텍": "060720"}.get(w)


class R:
    def __init__(self, p):
        self.p = p

    def json(self):
        return self.p


def setup_function(_):
    m.configure("http://x/", {"X-Api-Read-Token": "t"})


def test_parse_line():
    assert m.parse_line("에스피소프트 7200") == ("에스피소프트", 7200.0) and m.parse_line("에스피소프트 7,250.5") == ("에스피소프트", 7250.5)
    assert m.parse_line("SK 하이닉스") == ("SK 하이닉스", None) and m.parse_line("443670") == ("443670", None)
    assert m.parse_line("443670 7200") == ("443670", 7200.0) and m.parse_line("PLTR 177.9") == ("PLTR", 177.9)


def test_add_posts_one_ticker_each():
    calls = []

    def post(url, json=None, headers=None, timeout=None):
        calls.append((url, json, headers))
        if json["ticker"] == "060720":
            return R({"ok": True, "created": False, "item": {"ticker": "060720", "name": "KH바텍", "avg_price": json.get("avg_price")}, "count": 2})
        return R({"ok": True, "created": True, "item": {"ticker": json["ticker"], "name": json.get("name") or json["ticker"], "avg_price": json.get("avg_price")}, "count": 1})
    t = m.add_text("보유 에스피소프트 7200\nKH바텍 15,000\n보유 PLTR\n없는종목 100", resolve, search, post)
    assert [c[1] for c in calls] == [{"ticker": "443670", "avg_price": 7200.0, "name": "에스피소프트"}, {"ticker": "060720", "avg_price": 15000.0, "name": "KH바텍"}, {"ticker": "PLTR"}]
    assert all(c[0] == "http://x/api/held-list/upsert" and c[2] == {"X-Api-Read-Token": "t"} for c in calls)
    lines = t.split("\n")
    assert lines[0].startswith("✅ 보유에 넣음") and "에스피소프트</a> · 7,200원" in lines[0]
    assert lines[1].startswith("✏️ 매수가 바꿈") and "15,000원" in lines[1]
    assert "PLTR</a> · 매수가 없음" in lines[2] and lines[3] == "✖️ 없는종목 — 종목을 못 찾았어"
    assert m.add_text("보유", resolve, search, post).startswith("형식:")
    bad = m.add_text("보유 에스피소프트 7200", resolve, search, lambda *a, **k: R({"ok": False, "error": "매수가는 0보다 커야 해"}))
    assert "✖️ 에스피소프트 — 매수가는 0보다 커야 해" in bad and "넣음" not in bad                          # 실패를 성공처럼 말하지 않는다


def test_list_and_remove():
    p = {"ok": True, "n_manual": 1, "items": [
        {"code": "005930", "name": "삼성전자", "mkt": "KR", "avg_price": 70000, "sources": ["토스", "직접"], "manual": True},
        {"code": "PLTR", "name": "PLTR", "mkt": "US", "avg_price": None, "sources": ["직접"], "manual": True},
        {"code": "AAPL", "name": "Apple", "mkt": "US", "avg_price": 201.5, "sources": ["토스"], "manual": False}]}
    t = m.list_text(lambda *a, **k: R(p))
    assert t.startswith("💼 <b>보유 종목</b> 3개") and "삼성전자</a> · 70,000원 · 토스·직접" in t and "PLTR</a> · 매수가 없음 · 직접" in t and "$201.50 · 토스" in t
    assert "보유 종목 없음" in m.list_text(lambda *a, **k: R({"ok": True, "items": []}))
    assert "못 받았어" in m.list_text(lambda *a, **k: R({"ok": False, "error": "x"}))
    calls = []
    ok = m.remove_text("보유삭제 에스피소프트", resolve, search, lambda u, json=None, **k: (calls.append((u, json)), R({"ok": True, "removed": {"name": "에스피소프트"}, "count": 0}))[1])
    assert calls == [("http://x/api/held-list/remove", {"ticker": "443670"})] and ok.startswith("🗑 보유에서 뺌 — 에스피소프트")
    no = m.remove_text("보유삭제 삼성전자", resolve, search, lambda *a, **k: R({"ok": False, "error": "직접 넣은 보유에 없음", "code": "not_found"}))
    assert no == "✖️ 삼성전자 — 직접 넣은 보유에 없음"
    assert m.remove_text("보유삭제", resolve, search).startswith("형식:")


def test_routed_in_main_order():
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    i, j, k = (src.index(x) for x in ("if text.startswith(held_cmd.DEL):", "if text in held_cmd.LIST:", 'if text.startswith(("보유 ", "보유종목 ", "보유 종목 ")):'))
    assert i < j < k                                                                                   # 삭제 → 목록 → 넣기 순(‘보유삭제 …’가 넣기로 가지 않게)
    assert src.count("held_cmd.configure(SCANNER_URL, _SCANNER_HEADERS)") == 1
    assert all(not a.startswith(d) or a in m.DEL for a in m.LIST for d in m.DEL)
