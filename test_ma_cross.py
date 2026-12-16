"""v2.58 120·240일선 상향 돌파 — 실데이터(NVDA 2025-06-02~2026-11-10 일봉) + 경계 조합."""
import os
from datetime import date, datetime, timedelta

import pytest

import ma_cross as m

FIX = os.path.join(os.path.dirname(__file__), "fixtures", "nvda_daily_250602_261110.txt")


def nvda():
    rows = []
    for x in open(FIX).read().strip().split(";"):
        f = x.split(",")
        rows.append((date(2000 + int(f[0][:2]), int(f[0][2:4]), int(f[0][4:6])), int(f[4]) / 100))
    return rows


def test_real_close_crosses_exact_set():
    rows = nvda()
    c = [v for _, v in rows]
    hits = []
    for i in range(242, len(c) + 1):
        for w in m.WINDOWS:
            if m.close_cross_up(c[:i], w)[0]:
                hits.append((str(rows[i - 1][0]), w))
    # 사보타주 확인: close_cross_up의 < 를 <= 로, 혹은 >= 를 > 로 바꾸면 이 집합이 바뀐다(개수가 아니라 집합으로 고정)
    assert hits == [("2026-06-29", 120), ("2026-07-06", 120), ("2026-07-30", 240),
                    ("2026-07-31", 120), ("2026-10-19", 120), ("2026-10-26", 120)]


def test_cross_needs_prev_below_and_today_above():
    c = [10.0] * 120 + [9.0, 11.0]
    up, ma_t, ma_y = m.close_cross_up(c, 120)
    assert up and c[-2] < ma_y and c[-1] >= ma_t
    assert not m.close_cross_up(c[:-1] + [9.5], 120)[0]          # 오늘도 아래
    assert not m.close_cross_up([10.0] * 120 + [11.0, 12.0], 120)[0]   # 어제부터 위 = 이미 돌파한 상태
    assert m.close_cross_up([10.0] * 120, 120) == (False, None, None)  # 봉 w+1개 미만


def test_intraday_estimate_uses_today_price_in_average():
    conf = [10.0] * 119 + [9.0]
    hit, est = m.intraday_cross_up(conf, 10.5, 120)
    assert hit and est == pytest.approx((sum(conf[-119:]) + 10.5) / 120)
    assert not m.intraday_cross_up(conf, 9.9, 120)[0]
    assert not m.intraday_cross_up([10.0] * 119 + [11.0], 12.0, 120)[0]   # 어제 이미 위


def _bars_until(rows, upto):
    return [r for r in rows if r[0] <= upto]


def test_close_check_real_day_sends_and_dedupes():
    rows = nvda()
    on = date(2026, 7, 30)                       # 240일선 종가 돌파일
    now = datetime(2026, 7, 31, 6, 0, tzinfo=m.KST)   # 뉴욕 7/30 17:00
    sent, st = [], {}
    out = m.close_check("us", sent.append, now_kst=now, tickers=["NVDA"], state=st,
                        fetch=lambda t: _bars_until(rows, on), persist=False)
    assert [(t, w, k) for t, w, k, _, _ in out] == [("NVDA", 240, "up")]
    assert len(sent) == 1 and "240일선" in sent[0] and "상향 돌파 확정" in sent[0]
    m.close_check("us", sent.append, now_kst=now, tickers=["NVDA"], state=st,
                  fetch=lambda t: _bars_until(rows, on), persist=False)
    assert len(sent) == 1                        # 같은 날 두 번 안 보냄


def test_close_check_silent_without_event_and_skips_missing_today_bar():
    rows = nvda()
    now = datetime(2026, 11, 11, 6, 30, tzinfo=m.KST)   # 뉴욕 11/10 마감 뒤
    sent = []
    assert m.close_check("us", sent.append, now_kst=now, tickers=["NVDA"], state={},
                         fetch=lambda t: rows, persist=False) == []
    assert sent == []
    out = m.close_check("us", sent.append, now_kst=now, tickers=["NVDA"], state={},
                        fetch=lambda t: rows[:-1], persist=False)   # 오늘 봉 없음(지연·휴장)
    assert out == [] and sent == []


def test_intraday_then_close_fail_reported():
    conf_dates = [date(2026, 1, 1) + timedelta(days=i) for i in range(240)]
    closes = [10.0] * 239 + [9.0]
    on = date(2026, 11, 10)                      # 화요일
    now = datetime(2026, 11, 11, 3, 0, tzinfo=m.KST)   # 뉴욕 11/10 13:00 장중
    m._confirmed_cache.clear()
    bars = list(zip(conf_dates, closes))
    st, sent = {}, []
    n = m.check_intraday(lambda t: {"price": 10.6}, sent.append, now_kst=now, tickers=["ZZZ"],
                         state=st, fetch=lambda t: bars + [(on, 10.6)], persist=False)
    assert n == 2 and st["ZZZ:120:intra"] == str(on) and st["ZZZ:240:intra"] == str(on)
    assert m.check_intraday(lambda t: {"price": 10.6}, sent.append, now_kst=now, tickers=["ZZZ"],
                            state=st, fetch=lambda t: bars, persist=False) == 0   # 하루 1회
    close_now = datetime(2026, 11, 11, 7, 0, tzinfo=m.KST)
    out = m.close_check("us", sent.append, now_kst=close_now, tickers=["ZZZ"], state=st,
                        fetch=lambda t: bars + [(on, 9.5)], persist=False)
    assert sorted((w, k) for _, w, k, _, _ in out) == [(120, "fail"), (240, "fail")]
    assert "종가 복귀" in sent[-1]


def test_intraday_skips_closed_market():
    sent = []
    sat = datetime(2026, 11, 15, 3, 0, tzinfo=m.KST)   # 일 03:00 KST = 뉴욕 토 13:00
    assert m.check_intraday(lambda t: {"price": 1}, sent.append, now_kst=sat, tickers=["NVDA", "034020.KS"],
                            state={}, fetch=lambda t: 1 / 0, persist=False) == 0


def test_parsers():
    txt = "[['날짜','시가','고가','저가','종가','거래량','외국인소진율'],\n[\"20261110\", 1,2,1,72000,5,1.0],\n[\"20261109\",0,0,0,71000,0,1.0],\n[\"20261108\",0,0,0,0,0,1.0],\n]"
    assert m.parse_sise(txt) == [(date(2026, 11, 9), 71000.0), (date(2026, 11, 10), 72000.0)]
    j = {"chart": {"result": [{"timestamp": [1762785000, 1762871400],
                               "indicators": {"quote": [{"close": [170.0, None]}]}}]}}
    assert m.parse_yahoo(j) == [(date(2025, 11, 10), 170.0)]


def test_list_edit(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    base = m.load_list()
    assert "NVDA" in base and "034020.KS" in base
    assert "TSLA" in m.edit_list("tsla", add=True)
    assert "NVDA" not in m.edit_list("NVDA", add=False)
    assert m.load_list() == [t for t in base if t != "NVDA"] + ["TSLA"]


def test_registered_in_main():
    src = open(os.path.join(os.path.dirname(__file__), "main.py"), encoding="utf-8").read()
    assert src.count("ma_cross.register(schedule, get_stock_data, evening_digest.PRECLOSE.wrap(") == 1   # v3.25 마감 전·저녁 묶음
    assert src.count("ma_cross.status_text(get_stock_data)") == 1


def test_equality_boundaries():
    # 오늘 종가 = 오늘 이평 → 돌파로 친다(>=). 어제 종가 = 어제 이평 → "아래"가 아니므로 돌파 아님(<).
    c = [10.0] * 119 + [7.0, 10.0]           # 오늘 이평 = (118×10 + 7 + 10)/120 → 오늘 종가 10 ≥ 이평
    c_eq_today = [8.0] * 120 + [8.0 - 1.2, 0.0]
    ma_y = m.sma(c_eq_today, 120, end=-1)
    # 오늘 종가를 오늘 이평과 정확히 같게: x = (sum(마지막 119개) + x)/120 → x = sum/119
    x = sum(c_eq_today[-120:-1]) / 119
    c_eq_today[-1] = x
    up, ma_t, _ = m.close_cross_up(c_eq_today, 120)
    assert c_eq_today[-2] < ma_y and ma_t == pytest.approx(x) and up
    c_eq_prev = [10.0] * 121 + [11.0]        # 어제 종가 10 = 어제 이평 10
    assert not m.close_cross_up(c_eq_prev, 120)[0]
    assert m.close_cross_up(c, 120)[0]


# ── v2.59 KR 전체 ───────────────────────────────────────────────────
def _payload(mode="close", n240=1, n120=20, reason=None, session="2026-11-12"):
    row = {"ticker": "034020.KS", "name": "두산에너빌리티", "close": 61000.0, "change_pct": 4.2, "dist_pct": 1.3, "vol_x": 2.4,
           "value": 61000.0 * 860_000}
    p = {"ok": True, "mode": mode, "session_date": session, "elapsed_pct": 75.0, "n_checked": 1800,
         "hits": {"240": [row] * min(n240, 25), "120": [dict(row, vol_x=None)] * min(n120, 25)},
         "n_hits": {"240": n240, "120": n120}}
    if reason:
        p["reason"] = reason
    return p


def test_kr_due_slots():
    d = date(2026, 11, 12)                                   # 목
    at = lambda h, mi: datetime(d.year, d.month, d.day, h, mi, tzinfo=m.KST)
    assert m.kr_due(at(14, 45), {}) == []                    # v3.25 14:00 → 14:46(마감 전 묶음)
    assert m.kr_due(at(14, 46), {}) == [("kr-intra:2026-11-12", "intraday")]
    assert m.kr_due(at(15, 16), {}) == []
    assert m.kr_due(at(20, 25), {}) == [("kr-close:2026-11-12", "close")]
    assert m.kr_due(at(20, 25), {"kr-close:2026-11-12": True}) == []
    assert m.kr_due(datetime(2026, 11, 14, 14, 5, tzinfo=m.KST), {}) == []   # 토


def test_format_kr_counts_and_silence():
    msg = m.format_kr(_payload(n120=20))
    assert msg.count("두산에너빌리티") == 1 + m.KR_SHOW and "…외 5종목" in msg and "240일선 1종목</b>" in msg
    assert "거래량 2.4배 🔥" in msg and msg.count("거래량 ") == 2       # vol_x None 줄은 거래량 표기 없음(+ 안내 줄 1)
    assert msg.count("525억") == 1 + m.KR_SHOW                        # 거래대금 61,000원 × 86만 주 = 524.6억
    assert m.format_kr(_payload("intraday", 0, 0)) is None
    assert "120일선 0종목</b>" in m.format_kr(_payload("close", 0, 0))


def test_check_kr_dedupe_and_no_bar():
    sent, st = [], {}
    now = datetime(2026, 11, 12, 20, 21, tzinfo=m.KST)
    get = lambda *a, **k: type("R", (), {"json": lambda self: _payload()})()
    m.check_kr(sent.append, "http://x", {}, now_kst=now, state=st, get=get, persist=False)
    m.check_kr(sent.append, "http://x", {}, now_kst=now, state=st, get=get, persist=False)
    assert len(sent) == 1 and st["kr-close-session:2026-11-12"]
    st2, sent2 = {}, []
    nobar = lambda *a, **k: type("R", (), {"json": lambda self: _payload(reason="no_session_bar")})()
    m.check_kr(sent2.append, "http://x", {}, now_kst=now, state=st2, get=nobar, persist=False)
    assert sent2 == [] and st2 == {"kr-close:2026-11-12": True}
    st3, sent3 = {}, []
    boom = lambda *a, **k: (_ for _ in ()).throw(OSError("down"))
    m.check_kr(sent3.append, "http://x", {}, now_kst=now, state=st3, get=boom, persist=False)
    assert st3 == {}                                         # 실패는 표시 안 함 → 다음 폴링 재시도


def test_digest_text():
    assert m.digest_text({"digest_days": 3.6, "digest_days_today": 1.2}) == "매물 4일"
    assert m.digest_text({"digest_days": 0.2, "digest_days_today": 0.1}) == "매물 거의 없음"
    assert m.digest_text({}) == ""
    p = _payload()
    p["hits"]["240"][0] = dict(p["hits"]["240"][0], digest_days=12.0, digest_days_today=5.0)
    assert "매물 12일" in m.format_kr(p) and "오늘 속도" not in m.format_kr(p)


def test_value_text_and_row():
    assert m.value_text(52.4e8) == "52억" and m.value_text(0.43e8) == "0.4억" and m.value_text(1.23e12) == "1.2조"
    assert m.value_text(None) == ""
    r = {"ticker": "437730.KQ", "name": "삼현", "close": 52900.0, "change_pct": 12.7, "dist_pct": 11.4, "vol_x": 1.9,
         "value": 52.4e8, "digest_days": 56.2}
    l1, l2 = m.kr_row(r).split("\n")
    assert "삼현" in l1 and "+12.7%" in l1
    assert l2.strip() == "└ 52억 · 거래량 1.9배 · 선+11% · 매물 56일"      # 2배 미만은 🔥 없음
    assert "🔥" in m.kr_row(dict(r, vol_x=2.0))


def test_on_demand():
    ok = lambda *a, **k: type("R", (), {"json": lambda self: _payload()})()
    assert "일선 돌파</b> · 마감" in m.on_demand("http://x", {}, get=ok)
    nob = lambda *a, **k: type("R", (), {"json": lambda self: _payload(reason="no_session_bar")})()
    assert "확정 봉이 없어" in m.on_demand("http://x", {}, get=nob)
    boom = lambda *a, **k: (_ for _ in ()).throw(OSError("down"))
    assert "조회 실패" in m.on_demand("http://x", {}, get=boom)
    src = open("main.py", encoding="utf-8").read()
    assert src.count("ma_cross.on_demand(SCANNER_URL, _SCANNER_HEADERS") == 1
