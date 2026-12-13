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
    assert "2개" in t and "1. <a href=\"https://www.tradingview.com/chart/0zrxNaq0/?symbol=KRX:053030\">바이넥스</a>" in t
    assert "전일 +1.5% · 적은 뒤 +10.0% · 12-01부터" in t and "📝 거래량 줄면 진입 <i>(12-03)</i>" in t
    assert "2. <a href=\"https://www.tradingview.com/chart/0zrxNaq0/?symbol=NVDA\">NVDA</a>" in t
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


# ── v3.02 스캐너 관찰 목록 하나로 ─────────────────────────────────────────────
import watch_notes as _wn


class _R:
    def __init__(self, p): self.p = p
    def json(self): return self.p


def _remote(monkeypatch, store, fail=False):
    calls = []

    def get(url, headers, timeout):
        calls.append(("GET", url, headers))
        return _R({"ok": False, "error": "401"} if fail else {"ok": True, "items": [dict(x) for x in store]})

    def post(url, json, headers, timeout):
        calls.append(("POST", url, json))
        if url.endswith("/upsert"):
            old = next((x for x in store if x["ticker"] == json["ticker"]), None)
            (old.update(json) if old else store.append(dict(json)))
        else:
            store[:] = [x for x in store if x["ticker"] != json["ticker"]]
        return _R({"ok": True})
    monkeypatch.setattr(_wn, "_REMOTE", {"url": None, "headers": {}, "get": None, "post": None})
    _wn.configure("https://scan/", {"X-Api-Read-Token": "t"}, get, post)
    return calls


def test_remote_add_memo_remove(monkeypatch):
    store = [{"ticker": "195990", "name": "에이비프로바이오", "memo": "웹에서", "added": "2026-12-03", "source": "web"}]
    calls = _remote(monkeypatch, store)
    rs = lambda w: {"바이넥스": "053030"}.get(w)
    out = _wn.add_text("관찰종목 바이넥스 20일선", rs, None, lambda t: {"price": 7000, "name": "바이넥스"})
    assert "추가" in out and [x["ticker"] for x in store] == ["195990", "053030"] and store[1]["source"] == "bot"
    assert calls[0] == ("GET", "https://scan/api/watch-list", {"X-Api-Read-Token": "t"})
    assert ("POST", "https://scan/api/watch-list/upsert") == calls[1][:2]
    lst = _wn.list_text(lambda t: {})
    assert "에이비프로바이오" in lst and "웹에서" in lst and "바이넥스" in lst and "같은 목록" in lst
    assert "뺐어" in _wn.remove("1", rs, None) and [x["ticker"] for x in store] == ["053030"]


def test_remote_read_failure_is_visible(monkeypatch):
    _remote(monkeypatch, [], fail=True)
    assert "못 읽었어" in _wn.list_text(lambda t: {})
    assert "저장 안 함" in _wn.add_text("관찰종목 005930 메모", lambda w: w, None, lambda t: {})


def test_migrate_local_once(monkeypatch, tmp_path):
    store = []
    _remote(monkeypatch, store)
    p = tmp_path / "watch_notes.json"
    p.write_text('{"items":[{"ticker":"053030","name":"바이넥스","memo":"m","added":"2026-12-01","price_at_add":7000}]}', encoding="utf-8")
    assert _wn.migrate_local(str(p)) == 1 and store[0]["added"] == "2026-12-01" and store[0]["price_at_add"] == 7000
    assert not p.exists() and (tmp_path / "watch_notes.json.migrated").exists()
    assert _wn.migrate_local(str(p)) == 0
