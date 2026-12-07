"""v3.04 일봉 RSI 30/70 진입 — 실데이터(NVDA 2025-06-02~2026-11-10 일봉) + 경계 조합."""
from datetime import date, datetime

import rsi_alert as r
from test_ma_cross import nvda, _bars_until


def test_real_entries_exact_set():
    rows = nvda()
    c = [v for _, v in rows]
    hits = []
    for i in range(r.LEN + 2, len(c) + 1):
        s = r.entered(r.rsi_last(c[:i - 1]), r.rsi_last(c[:i]))
        if s:
            hits.append((str(rows[i - 1][0]), s))
    # 사보타주 확인: entered의 >= / < / <= / > 중 하나만 바꿔도 이 집합이 바뀐다
    assert hits == [("2025-06-25", "high"), ("2025-07-02", "high"), ("2025-07-24", "high"),
                    ("2025-10-29", "high"), ("2026-04-17", "high"), ("2026-04-24", "high"),
                    ("2026-05-13", "high"), ("2026-11-05", "low"), ("2026-11-09", "low")]


def test_entered_boundaries():
    assert r.entered(30.0, 29.9) == "low"
    assert r.entered(29.9, 29.0) is None        # 이미 아래 = 새 진입 아님
    assert r.entered(30.0, 30.0) is None        # 30 정확히는 아래 아님
    assert r.entered(70.0, 70.1) == "high"
    assert r.entered(70.1, 75.0) is None
    assert r.entered(None, 20.0) is None


def _confirmed_upto(rows, on):
    return [(d, c) for d, c in rows if d < on] + [(on, 0.0)]   # 오늘 봉은 장중엔 버려져야 한다(값 0이어도 영향 없음)


def test_intraday_uses_yesterday_confirmed_plus_price_and_dedupes():
    rows = nvda()
    on = date(2026, 11, 5)                                     # 종가로 30 아래 진입한 날
    close_today = dict(rows)[on]
    now = datetime(2026, 11, 6, 1, 0, tzinfo=r.KST)            # 뉴욕 11/5 11:00 장중
    sent, st = [], {}
    r._confirmed_cache.clear()
    kw = dict(now_kst=now, tickers=["NVDA"], state=st, fetch=lambda t: _confirmed_upto(rows, on), persist=False)
    assert r.check_intraday(lambda t: {"price": close_today}, sent.append, **kw) == 1
    assert "과매도 진입" in sent[0] and "잠정" in sent[0]
    assert st["NVDA:low:intra"] == "2026-11-05"
    assert r.check_intraday(lambda t: {"price": close_today * 0.97}, sent.append, **kw) == 0   # 하루 1회
    r._confirmed_cache.clear()
    sent2 = []
    prev_close = [c for d, c in rows if d < on][-1]
    r.check_intraday(lambda t: {"price": prev_close * 1.01}, sent2.append,
                     now_kst=now, tickers=["NVDA"], state={}, fetch=lambda t: _confirmed_upto(rows, on), persist=False)
    assert sent2 == []                                         # 어제 종가보다 오르면 RSI 상승 — 안 보냄


def test_intraday_skips_closed_market():
    sent = []
    sat = datetime(2026, 11, 7, 12, 0, tzinfo=r.KST)
    assert r.check_intraday(lambda t: {"price": 1.0}, sent.append, now_kst=sat, tickers=["233740"],
                            state={}, fetch=lambda t: [], persist=False) == 0


def test_close_check_confirms_and_fail_and_missing_bar():
    rows = nvda()
    on = date(2026, 11, 5)
    now = datetime(2026, 11, 6, 7, 0, tzinfo=r.KST)            # 뉴욕 11/5 17:00
    sent, st = [], {}
    out = r.close_check(sent.append, now_kst=now, tickers=["NVDA"], state=st,
                        fetch=lambda t: _bars_until(rows, on), persist=False, market="us")
    assert [x[2] for x in out] == ["low"] and "과매도 확정" in sent[0]
    assert r.close_check(sent.append, now_kst=now, tickers=["NVDA"], state=st,
                         fetch=lambda t: _bars_until(rows, on), persist=False, market="us") == []   # 같은 날 두 번 안 보냄
    # 장중 30 아래였는데 종가는 30 위 → 종가 복귀 (11/4: 종가 RSI가 30 위인 날)
    on2 = date(2026, 11, 4)
    now2 = datetime(2026, 11, 5, 7, 0, tzinfo=r.KST)
    sent2 = []
    out2 = r.close_check(sent2.append, now_kst=now2, tickers=["NVDA"], state={"NVDA:low:intra": "2026-11-04"},
                         fetch=lambda t: _bars_until(rows, on2), persist=False, market="us")
    assert [x[2] for x in out2] == ["fail_low"] and "종가 복귀" in sent2[0]
    # 장중 진입 알림이 있었고 종가도 30 아래인데 새 진입은 아님(어제부터 아래, 11/10) → 복귀 아님, 안 보냄
    on4 = date(2026, 11, 10)
    sent4 = []
    assert r.close_check(sent4.append, now_kst=datetime(2026, 11, 11, 7, 0, tzinfo=r.KST), tickers=["NVDA"],
                         state={"NVDA:low:intra": "2026-11-10"}, fetch=lambda t: _bars_until(rows, on4),
                         persist=False, market="us") == []
    # 오늘 봉이 없으면(휴장·지연) 판정하지 않는다
    sent3 = []
    assert r.close_check(sent3.append, now_kst=now, tickers=["NVDA"], state={"NVDA:low:intra": "2026-11-05"},
                         fetch=lambda t: _bars_until(rows, on2), persist=False, market="us") == []
    assert sent3 == []
    # 70 쪽 대칭: 6/24 장중 70 위였는데 종가 RSI ≤ 70 (다음 날 6/25가 종가 진입일) → 종가 복귀
    on5 = date(2025, 6, 24)
    sent5 = []
    out5 = r.close_check(sent5.append, now_kst=datetime(2025, 6, 25, 7, 0, tzinfo=r.KST), tickers=["NVDA"],
                         state={"NVDA:high:intra": "2025-06-24"}, fetch=lambda t: _bars_until(rows, on5),
                         persist=False, market="us")
    assert [x[2] for x in out5] == ["fail_high"]
    # 6/26: 장중 70 위 알림 있었고 종가 RSI 76.8(어제부터 위) → 복귀 아님, 안 보냄
    on6 = date(2025, 6, 26)
    assert r.close_check([].append, now_kst=datetime(2025, 6, 27, 7, 0, tzinfo=r.KST), tickers=["NVDA"],
                         state={"NVDA:high:intra": "2025-06-26"}, fetch=lambda t: _bars_until(rows, on6),
                         persist=False, market="us") == []


def test_default_list_is_kodex_kosdaq150_leverage():
    assert r.DEFAULT_LIST == ["233740"] and "233740" in r.format_close(
        [("233740", "kr", "low", 10000.0, 31.0, 29.0)], date(2026, 12, 3))


def test_kosdaq150_leverage_uses_kosdaq_index(monkeypatch):
    """v3.05 — 233740은 목록엔 그대로, RSI는 코스닥 지수 일봉·지금 값으로 잰다(ETF 일봉은 안 쓴다)."""
    rows = nvda()
    on = date(2026, 11, 5)
    idx_bars = _confirmed_upto(rows, on)
    asked = []
    monkeypatch.setattr(r, "fetch_index", lambda s: (asked.append(s), idx_bars)[1])
    monkeypatch.setattr(r, "index_price", lambda s: dict(rows)[on])
    etf_fetch = lambda t: (_ for _ in ()).throw(AssertionError("ETF 일봉을 읽으면 안 된다"))
    r._confirmed_cache.clear()
    sent = []
    now = datetime(2026, 11, 5, 10, 0, tzinfo=r.KST)           # KR 목요일 장중
    n = r.check_intraday(lambda t: {"price": 9999.0}, sent.append, now_kst=now, tickers=["233740"],
                         state={}, fetch=etf_fetch, persist=False)
    assert asked == ["KOSDAQ"] and n == 1
    assert "코스닥 지수 기준" in sent[0] and "30 아래로" in sent[0] and "₩9,999" in sent[0]
    # 종가 점검도 지수 봉으로
    monkeypatch.setattr(r, "fetch_index", lambda s: [(d, c) for d, c in rows if d <= on])
    out = []
    got = r.close_check(out.append, now_kst=datetime(2026, 11, 5, 20, 30, tzinfo=r.KST), tickers=["233740"],
                        state={}, fetch=etf_fetch, persist=False)
    assert got and got[0][2] == "low" and "코스닥 지수 기준" in out[0]
    assert r.source_of("233740") == "KOSDAQ" and r.source_of("005930") is None
