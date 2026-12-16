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
    assert "chart/?symbol=KRX:067920\">이글루</a> <b>1,217억</b> (평소 56억 · 22배) · +29.6% · 12,550원" in t
    s = q.summary_text(FX)
    assert "· 12-08 · 폭발 1 · 초반 0" in s and "· 처음 19:" in s and "💥 <a href=" in s
    assert q.summary_text({**FX, "today": []}).endswith("— 없음")


def test_check_intraday_once_and_evening():
    q._cfg["url"] = "https://x"
    get = lambda *a, **k: R(FX)
    sent, st = [], {}
    assert q.check(sent.append, get, st, now=at(8, 59)) == 0          # 장 전
    assert q.check(sent.append, get, st, now=at(10)) == 1 and "이글루" in sent[-1]
    assert q.check(sent.append, get, st, now=at(10, 5)) == 0          # 같은 종목 하루 1회
    assert q.check(sent.append, get, st, now=at(20, 10)) == 0         # 20:00~20:20 사이 쉼
    assert q.check(sent.append, get, st, now=at(20, 20)) == 1 and "돈 들어온 종목" in sent[-1]
    assert q.check(sent.append, get, st, now=at(21)) == 0             # 정리 하루 1회
    assert q.check(sent.append, get, {}, now=at(10, d=9)) == 0        # 시세 날짜(12-08) ≠ 오늘(12-09) → 보내지 않음
    assert q.check(sent.append, get, {}, now=at(10, d=12)) == 0       # 토요일


def test_routed_in_main():
    src = open(os.path.join(ROOT, "main.py"), encoding="utf-8").read()
    assert 'if text in ("대금폭발", "조용한대금", "거래대금폭발"):' in src
    assert src.count('quiet_burst_alert.register(schedule, evening_digest.wrap(send_telegram, "money"), SCANNER_URL, _SCANNER_HEADERS)') == 1


# ── v3.23 초반(스캐너 v5.458 early — 2026-11-30 실측 숫자) ──
def _e(code, name, v, a, ratio, chg, nth=1, themes=(), mine=False):
    return {"code": code, "ticker": code + ".KQ", "name": name, "value_eok": v, "avg20_eok": a, "ratio": ratio, "chg_pct": chg, "close": 1000,
            "nth": nth, "themes": list(themes), "mine": mine}


EARLY = [_e("158430", "아톤", 759, 41.7, 18.2, 30.0, 2, ["양자암호/양자컴퓨팅", "보안주(정보)"]),
         _e("203650", "드림시큐리티", 770, 34.4, 22.4, 25.1, 1, ["양자암호/양자컴퓨팅", "보안주(정보)"]),
         _e("053300", "한국정보인증", 80, 10.8, 7.4, 8.0, 1, ["양자암호/양자컴퓨팅", "보안주(정보)"], True),
         _e("111111", "혼자", 90, 5.0, 18.0, 3.0), _e("222222", "내것", 85, 10.0, 8.5, 2.0, mine=True),
         _e("333333", "셋째", 100, 10.0, 10.0, 2.0), _e("444444", "넷째", 100, 12.0, 8.3, 2.0)]


def test_early_line_pick_and_cap():
    l = q.early_line(EARLY[2])
    assert "한국정보인증</a> <b>80억</b> (평소 11억 · 7.4배) · +8.0% · 첫날 · 🌡 양자암호/양자컴퓨팅 · 보안주(정보)" in l
    assert "· 2번째 ·" in q.early_line(EARLY[0]) and "🌡" not in q.early_line(EARLY[3])
    p = q.early_pick(EARLY, set())
    assert [x["name"] for x in p] == ["한국정보인증", "드림시큐리티", "아톤", "내것", "혼자"]          # 예열(그 안에선 내 종목 먼저) → 내 종목 → 배수
    assert [x["name"] for x in q.early_pick(EARLY, {x["code"] for x in p})] == []                     # 하루 5건
    assert [x["name"] for x in q.early_pick(EARLY, {"053300", "203650", "158430", "222222"})] == ["혼자"]


def test_check_early_intraday_cap_and_summary():
    q._cfg["url"] = "https://x"
    day = "2026-12-16"
    p = {"ok": True, "day": day, "rows": [], "today": [], "early": EARLY, "early_today": EARLY, "warm": [{"name": "양자암호/양자컴퓨팅", "n": 3}]}
    get = lambda *a, **k: R(p)
    sent, st = [], {}
    assert q.check(sent.append, get, st, now=at(10, d=16)) == 1 and sent[-1].startswith("💰 <b>초반") and sent[-1].count("</a>") == 5
    assert q.check(sent.append, get, st, now=at(10, 5, d=16)) == 0                                    # 남은 2종목은 자리가 없어 저녁에만
    assert q.check(sent.append, get, {}, now=at(17, d=16)) == 0                                       # 애프터마켓엔 초반 알림을 안 보낸다
    assert q.check(sent.append, get, st, now=at(20, 20, d=16)) == 1
    s = sent[-1]
    assert "· 폭발 0 · 초반 7" in s and s.count("</a>") == 7 and "🌡 예열 테마: 양자암호/양자컴퓨팅(3)" in s
    burst = {**EARLY[0], "value_eok": 1285, "first_seen": "2026-12-16T10:01:00+09:00"}
    assert q.check(sent.append, lambda *a, **k: R({**p, "rows": [burst], "early": EARLY[:1]}), {}, now=at(10, d=16)) == 1 and "초반" not in sent[-1]   # 폭발로 보낸 종목은 초반으로 또 안 보낸다
    s = q.summary_text({**p, "today": [burst], "early_today": EARLY[1:2]})
    assert "💥 <a href=" in s and "처음 10:01 · 🌡 양자암호" in s and "· 폭발 1 · 초반 1" in s
