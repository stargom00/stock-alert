"""v3.07 조용하던 종목 거래대금 폭발 알림 — 실데이터(스캐너 v5.415 응답 2026-12-08 19시, 이글루 1,217억)."""
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import quiet_burst_alert as q

ROOT = os.path.dirname(os.path.abspath(__file__))
FX = json.load(open(os.path.join(ROOT, "test_fixtures", "quiet_burst_api_20261208.json"), encoding="utf-8"))
KST = ZoneInfo("Asia/Seoul")


class R:
    def __init__(self, j):
        self.j = j

    def json(self):
        return self.j


def at(h, m=0, d=8):
    return datetime(2026, 12, d, h, m, tzinfo=KST)


def test_text_real():
    t = q.intraday_text(FX["rows"])
    assert t.startswith("💥 <b>조용하던 종목 거래대금 1000억↑</b>\n• <a href=")
    assert "chart/0zrxNaq0/?symbol=KRX:067920\">이글루</a> <b>1,217억</b> (평소 56억 · 22배) · +29.6% · 12,550원" in t
    s = q.summary_text(FX)
    assert "· 12-08 · 1종목" in s and "· 처음 19:" in s
    assert q.summary_text({**FX, "today": []}).endswith("— 없음")


def test_check_intraday_once_and_evening():
    q._cfg["url"] = "https://x"
    get = lambda *a, **k: R(FX)
    sent, st = [], {}
    assert q.check(sent.append, get, st, now=at(8, 59)) == 0          # 장 전
    assert q.check(sent.append, get, st, now=at(10)) == 1 and "이글루" in sent[-1]
    assert q.check(sent.append, get, st, now=at(10, 5)) == 0          # 같은 종목 하루 1회
    assert q.check(sent.append, get, st, now=at(20, 10)) == 0         # 20:00~20:20 사이 쉼
    assert q.check(sent.append, get, st, now=at(20, 20)) == 1 and "오늘 조용하던" in sent[-1]
    assert q.check(sent.append, get, st, now=at(21)) == 0             # 정리 하루 1회
    assert q.check(sent.append, get, {}, now=at(10, d=9)) == 0        # 시세 날짜(12-08) ≠ 오늘(12-09) → 보내지 않음
    assert q.check(sent.append, get, {}, now=at(10, d=12)) == 0       # 토요일


def test_routed_in_main():
    src = open(os.path.join(ROOT, "main.py"), encoding="utf-8").read()
    assert 'if text in ("대금폭발", "조용한대금", "거래대금폭발"):' in src
    assert src.count("quiet_burst_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)") == 1
