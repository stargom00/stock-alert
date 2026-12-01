"""v3.00 관찰 종목 기록. 사보타주 확인(2026-12-01, 전부 FAIL 확인 후 원복): 중복 추가 / 메모 덮기 안 함 /
번호 삭제 어긋남 / 적은 뒤 등락 부호 / 07:00 KST 예약 / main 라우팅(삭제가 추가에 먹힘)."""
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import watch_notes as w

KST = ZoneInfo("Asia/Seoul")
NOW = datetime(2026, 12, 1, 10, 50, tzinfo=KST)
NAMES = {"바이넥스": "053030", "아남전자": "008700"}


def resolve(x):
    return NAMES.get(x, x)


def search(x):
    return {"로봇주식": "123456"}.get(x)


PRICES = {"053030": {"price": 7000.0, "change_pct": 1.5}, "008700": {"price": 1300.0, "change_pct": -0.8},
          "NVDA": {"price": 180.0, "change_pct": 2.0}, "123456": {"price": 100.0, "change_pct": 0.0}}


def get(t):
    return PRICES.get(t)


def test_add_update_list_remove():
    st = {"items": []}
    r = w.add_text("관찰종목 바이넥스 20일선 눌림 대기\n관찰종목 NVDA\n관찰종목 없는종목 메모", resolve, search, get, NOW, st)
    assert "바이넥스</a> 추가: 20일선 눌림 대기" in r and "NVDA</a> 추가" in r and "없는종목 — 종목을 못 찾았어" in r
    assert [x["ticker"] for x in st["items"]] == ["053030", "NVDA"] and st["items"][0]["price_at_add"] == 7000.0
    later = datetime(2026, 12, 3, 9, 0, tzinfo=KST)
    r = w.add_text("관찰종목 바이넥스 거래량 줄면 진입", resolve, search, get, later, st)
    assert "메모 바꿈: 거래량 줄면 진입" in r and len(st["items"]) == 2
    assert st["items"][0]["added"] == "2026-12-01" and st["items"][0]["memo_at"] == "2026-12-03"
    PRICES["053030"]["price"] = 7700.0
    t = w.list_text(get, later, st)
    assert "2개" in t and "1. <a href=\"https://www.tradingview.com/chart/?symbol=KRX:053030\">바이넥스</a>" in t
    assert "전일 +1.5% · 적은 뒤 +10.0% · 12-01부터" in t and "📝 거래량 줄면 진입 <i>(12-03)</i>" in t
    assert "2. <a href=\"https://www.tradingview.com/chart/?symbol=NVDA\">NVDA</a>" in t
    PRICES["053030"]["price"] = 7000.0
    assert "NVDA</a> 뺐어 · 남은 1개" in w.remove("2", resolve, search, st)
    assert "바이넥스</a> 뺐어 · 남은 0개" in w.remove("바이넥스", resolve, search, st)
    assert "목록에 아남전자 없음" in w.remove("아남전자", resolve, search, st)
    assert "아직 없어" in w.list_text(get, later, st)


def test_korean_name_via_search_and_code_name():
    st = {"items": []}
    w.add_text("관찰종목 로봇주식 메모", resolve, search, get, NOW, st)
    w.add_text("관찰종목 008700", resolve, search, lambda t: {"price": 1300.0, "name": "아남전자"}, NOW, st)
    assert [(x["ticker"], x["name"]) for x in st["items"]] == [("123456", "로봇주식"), ("008700", "아남전자")]


def test_persist(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    w.add_text("관찰종목 바이넥스 메모", resolve, search, get, NOW)
    assert w.load_state()["items"][0]["ticker"] == "053030"


def test_schedule_0700_kst():
    calls = []

    class S:
        def every(self):
            return self

        @property
        def day(self):
            return self

        def at(self, hm, tz=None):
            calls.append((hm, tz))
            return self

        def do(self, fn):
            return fn
    w.register(S(), get, lambda m: None)
    assert calls == [("07:00", "Asia/Seoul")]


def test_routing_order():
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "main.py"), encoding="utf-8").read()
    i_del = src.index('if text.startswith(("관찰종목삭제"')
    i_list = src.index("if text in watch_notes_aliases():")
    i_add = src.index('if text.startswith(("관찰종목", "관찰 종목")):')
    assert i_del < i_list < i_add and src.count("watch_notes.register(schedule") == 1
