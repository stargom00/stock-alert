"""v3.14 새로 뜬 테마 알림 — 스캐너 v5.451 /api/theme-money 응답 형태(theme_money.ignite가 만드는 줄)."""
from datetime import datetime
from zoneinfo import ZoneInfo

import theme_ignite_alert as m

KST = ZoneInfo("Asia/Seoul")
m._cfg["url"] = "http://x"
RULE = {"ign_mult": 3.0, "ign_chg": 3.0, "ign_quiet": 10, "ign_min_eok": 300.0}
DAY = "2026-12-16"          # 수요일
# 스캐너가 실제로 만든 줄(2026-12-03 네이버 테마 지역화폐 — 로컬 실행 결과)
LOCAL = {"nth": 1, "since": None, "nth_open": False, "id": "nv_575", "name": "지역화폐", "value_eok": 316.5, "avg_eok": 30.4, "mult": 10.42, "chg_med": 12.03, "n": 5, "n_up10": 3, "n_limit": 0, "also": [],
         "top": [{"ticker": "294570.KQ", "name": "쿠콘", "value_eok": 120.0, "chg": 14.6}, {"ticker": "094480.KQ", "name": "갤럭시아머니트리", "value_eok": 90.0, "chg": 9.3},
                 {"ticker": "053580.KQ", "name": "웹케시", "value_eok": 50.0, "chg": 6.8}]}


def it(i, name, mult=4.0, also=()):
    return {**LOCAL, "id": i, "name": name, "mult": mult, "also": list(also)}


class R:
    def __init__(self, p): self.p = p
    def json(self): return self.p


def _get(p):
    def g(url, **kw):
        g.calls.append(url)
        return R(p)
    g.calls = []
    return g


def _at(h, mi, d=16):
    return datetime(2026, 12, d, h, mi, tzinfo=KST)


def resp(now_ignite=(), now_date=DAY, recent=(), own_last=DAY, wide_last=DAY, error=None, running=False):
    return {"ok": True, "day": own_last, "days": ["2026-12-14", own_last] if own_last else [], "rule": RULE,
            "now": {"date": now_date, "ignite": list(now_ignite), "rows": []},
            "wide": {"last": wide_last, "n_days": 30, "error": error, "running": running},
            "ignite": {"day": [], "recent": [{"day": d, "items": items} for d, items in recent]}}


def test_live_text_and_links():
    t = m.live_text(DAY, [{**LOCAL, "also": ["가", "나", "다", "라"]}], RULE)
    assert "테마 신호</b> · 12-16 장중(잠정)" in t and "🥇 <b>첫 신호</b> — <b>지역화폐</b> 10.4배 · 316억 · 가운데 +12.0%" in t and "(같이: 가, 나, 다 외 1)" in t
    assert "symbol=KRX:294570" in t and "쿠콘</a> +14.6%" in t and "3배↑" in t and "첫 신호 = 10거래일 만에 처음" in t and "측정 전" in t
    assert m.eok(15876) == "1.6조" and m.eok(316.5) == "316억"


def test_live_sends_new_only_and_caps():
    sent, st = [], {}
    g = _get(resp(now_ignite=[LOCAL], wide_last="2026-12-15", own_last="2026-12-15"))
    assert m.check(sent.append, g, st, _at(9, 5)) == 0 and not g.calls                    # 09:10 전
    assert m.check(sent.append, g, st, _at(10, 0)) == 1 and "지역화폐" in sent[0]
    assert m.check(sent.append, g, st, _at(10, 5)) == 0 and len(sent) == 1                # 같은 테마 다시 안 보냄
    g = _get(resp(now_ignite=[LOCAL, it("a", "A", 9), it("b", "B", 8), it("c", "C", 7)]))
    assert m.check(sent.append, g, st, _at(11, 0)) == 1 and "<b>A</b>" in sent[1] and "<b>B</b>" in sent[1] and "<b>C</b>" not in sent[1]   # 하루 3개
    assert m.check(sent.append, g, st, _at(11, 5)) == 0 and len(g.calls) == 2 and len(sent) == 2   # 첫 신호는 찼다 — 이어지는 신호 자리가 남아 조회는 한다(v3.15)
    assert list(st["sent"]) == ["nv_575", "a", "b"]


def test_live_skips_holiday_weekend_and_stale_quote():
    sent = []
    assert m.check(sent.append, _get(resp(now_ignite=[LOCAL], now_date="2026-12-15")), {}, _at(10, 0)) == 0       # 시세 날짜가 오늘이 아님
    g = _get(resp(now_ignite=[LOCAL]))
    assert m.check(sent.append, g, {}, _at(10, 0, d=19)) == 0 and not g.calls and not sent                         # 토요일
    assert m.check(sent.append, g, {}, _at(16, 0)) == 0 and not g.calls                                            # 장 끝 ~ 20:20 사이


def test_summary_confirmed_dropped_and_once():
    sent = []
    st = {"day": DAY, "sent": {"nv_575": "지역화폐", "a": "A", "x": "X"}, "summary": False}
    g = _get(resp(recent=[(DAY, [it("nv_575", "지역화폐", 10.4, also=["A"])] + [it(f"k{i}", f"K{i}") for i in range(9)]), ("2026-12-10", [it("z", "Z")])]))
    assert m.check(sent.append, g, st, _at(20, 25)) == 1
    t = sent[0]
    assert "종가 확정</b> · 12-16 · 첫 신호 10개 · 이어지는 신호 0개" in t and "<b>지역화폐</b>" in t and "외 2개" in t and "<b>K7</b>" not in t and "<b>Z</b>" not in t
    assert "장중에 떴다가 종가엔 빠짐: X" in t and "빠짐: X, " not in t                                              # A는 '같이'로 확정에 들어 있다
    assert m.check(sent.append, g, st, _at(20, 30)) == 0 and len(g.calls) == 1                                     # 하루 한 번


def test_summary_none_is_silent_and_waits_for_record():
    sent, st = [], {}
    g = _get(resp(wide_last="2026-12-15"))                                                                         # 네이버 테마 기록이 아직 어제까지
    assert m.check(sent.append, g, st, _at(20, 25)) == 0 and not st["summary"]
    g = _get(resp(own_last="2026-12-15"))                                                                          # 내 바구니 기록이 아직 어제까지
    assert m.check(sent.append, g, st, _at(20, 40)) == 0 and not st["summary"]
    g = _get(resp(recent=[("2026-12-10", [it("z", "Z")])]))                                                        # 오늘 기록은 있고 새로 뜬 건 없음
    assert m.check(sent.append, g, st, _at(20, 45)) == 0 and st["summary"] and not sent


def test_summary_give_up_reason_and_holiday():
    sent = []
    g = _get(resp(wide_last="2026-12-15", error="RuntimeError: 일봉 실패 300/2387"))
    assert m.check(sent.append, g, {}, _at(21, 30)) == 1 and "종가 기록이 아직 없어" in sent[0] and "일봉 실패 300/2387" in sent[0] and "2026-12-15" in sent[0]
    st = {}
    g = _get(resp(wide_last="2026-12-15", own_last="2026-12-15", now_date="2026-12-15"))                           # 휴장일 — 시세 날짜가 어제
    assert m.check(sent.append, g, st, _at(21, 31)) == 0 and st["summary"] and len(sent) == 1
    assert m.check(sent.append, g, {}, _at(21, 40)) == 0 and len(g.calls) == 1                                      # 21:35 넘으면 조회 안 함


def test_state_resets_next_day_and_on_demand():
    st = {"day": "2026-12-15", "sent": {"a": "A", "b": "B", "c": "C"}, "summary": True}
    sent = []
    assert m.check(sent.append, _get(resp(now_ignite=[LOCAL], wide_last="2026-12-15", own_last="2026-12-15")), st, _at(10, 0)) == 1
    assert st["day"] == DAY and list(st["sent"]) == ["nv_575"] and st["summary"] is False
    t = m.on_demand(_get(resp(now_ignite=[LOCAL], wide_last="2026-12-15", recent=[("2026-12-10", [it("z", "Z", 5.28)])])))
    assert "장중(잠정)" in t and "<b>12-10</b> Z 5.3배(첫)" in t
    t = m.on_demand(_get(resp(now_ignite=[LOCAL], recent=[(DAY, [LOCAL])])))                                       # 오늘 기록이 쌓인 뒤엔 잠정 줄을 따로 안 보인다
    assert "잠정" not in t and "<b>12-16</b> 지역화폐 10.4배(첫)" in t
    assert "새로 뜬 테마 없음" in m.on_demand(_get(resp()))
    assert "조회 실패" in m.on_demand(_get({"ok": False, "error": "x"}))


def test_registered_in_main():
    src = open("main.py", encoding="utf-8").read()
    assert src.count('theme_ignite_alert.register(schedule, evening_digest.wrap(send_telegram, "theme"), SCANNER_URL, _SCANNER_HEADERS)') == 1
    assert src.count("theme_ignite_alert.on_demand()") == 1 and "<code>새테마</code>" in src
    assert not set(m.ALIASES) & {"테마", "테마점화", "테마 점화", "바구니"}                                           # 기존 테마 바구니 명령과 안 겹친다


def test_nth_tags_and_followups_have_own_cap():
    assert m.nth_tag({"nth": 1}) == "🥇 <b>첫 신호</b>" and m.nth_tag({}) == "🥇 <b>첫 신호</b>"
    assert m.nth_tag({"nth": 3, "since": "2026-12-03"}) == "🔁 <b>3번째 신호</b> · 첫 신호 12-03"
    assert m.nth_tag({"nth": 2, "nth_open": True, "since": "2026-12-03"}) == "🔁 <b>2번째 이상 신호</b> · 첫 신호 12-03"
    f = lambda i, n: {**it(i, i.upper()), "nth": n, "since": None if n == 1 else "2026-12-03"}
    sent, st = [], {}
    g = _get(resp(now_ignite=[f("a", 1), f("b", 1), f("c", 1), f("d", 1), f("p", 2), f("q", 3), f("r", 2), f("s", 4)], wide_last="2026-12-15", own_last="2026-12-15"))
    assert m.check(sent.append, g, st, _at(10, 0)) == 1
    t = sent[0]
    assert t.count("🥇") == 3 and t.count("🔁") == 3 and "<b>D</b>" not in t and "<b>S</b>" not in t and "3번째 신호</b> · 첫 신호 12-03 — <b>Q</b>" in t
    assert list(st["sent"]) == ["a", "b", "c"] and list(st["more"]) == ["p", "q", "r"]
    assert m.check(sent.append, g, st, _at(10, 5)) == 0 and len(g.calls) == 1                      # 둘 다 찼으면 조회도 안 함
    # 첫 신호가 찼어도 이어지는 신호 자리는 남아 있으면 보낸다
    st2 = {"day": DAY, "sent": {"a": "A", "b": "B", "c": "C"}, "more": {}, "summary": False}
    assert m.check(sent.append, _get(resp(now_ignite=[f("d", 1), f("p", 2)], wide_last="2026-12-15", own_last="2026-12-15")), st2, _at(11, 0)) == 1
    assert "<b>P</b>" in sent[-1] and "<b>D</b>" not in sent[-1]
    # 확정 정리: 장중에 보낸 이어지는 신호가 종가에 빠졌으면 같이 알린다
    st3 = {"day": DAY, "sent": {"a": "A"}, "more": {"p": "P", "q": "Q"}, "summary": False}
    assert m.check(sent.append, _get(resp(recent=[(DAY, [f("a", 1), f("p", 2)])])), st3, _at(20, 30)) == 1
    assert "첫 신호 1개 · 이어지는 신호 1개" in sent[-1] and "빠짐: Q" in sent[-1]


def test_basket_updates_ride_on_summary():
    """v3.22 바구니 자동 갱신(스캐너 v5.457 basket_updates) — 그날 것만, 신호가 없어도 정리 메시지에 실려 간다."""
    ups = [{"date": DAY, "id": "tb2_localpay", "name": "지역화폐·결제", "added": [{"ticker": "999990.KQ", "name": "새결제", "theme": "전자결제(전자화폐)"}]},
           {"date": DAY, "id": "tb2_battery", "name": "2차전지", "added": [], "skipped": "자리 없음(상한 60개)", "wanted": [{"ticker": "1.KQ", "name": "못넣은"}]},
           {"date": "2026-12-15", "id": "tb2_food", "name": "음식료", "added": [{"ticker": "888880.KQ", "name": "어제것", "theme": "음식료"}]}]
    sent, st = [], {}
    assert m.check(sent.append, _get({**resp(), "basket_updates": ups}), st, _at(20, 25)) == 1 and st["summary"]
    t = sent[0]
    assert "🆕 <b>지역화폐·결제</b> 바구니에 추가" in t and "새결제</a> <i>(전자결제(전자화폐))</i>" in t and "999990" in t
    assert "⚠️ <b>2차전지</b> 바구니에 못 넣음 — 자리 없음(상한 60개): 못넣은" in t and "어제것" not in t
    sent2, st2 = [], {}
    assert m.check(sent2.append, _get({**resp(), "basket_updates": ups[2:]}), st2, _at(20, 25)) == 0 and not sent2   # 오늘 갱신이 없으면 조용히
    assert m.update_lines(None) == [] and len(m.summary_text(DAY, [it("a", "A")], [], RULE).split("\n")) == 4


def test_money_line():
    """v3.23 들어온 돈(스캐너 v5.458 money 필드)."""
    first = {**LOCAL, "excess_eok": 286.1, "top1_pct": 38, "keep_pct": None, "cum_excess_eok": None, "leader_changed": None}
    assert m.money_line(first) == ["   💵 들어온 돈 +286억 · 1위 종목 38%"]
    more = {**LOCAL, "nth": 2, "since": "2026-12-03", "excess_eok": 12000.0, "top1_pct": 50, "first_eok": 316.5, "keep_pct": 60, "cum_excess_eok": 1350.0,
            "first_leader": "쿠콘", "leader_changed": True}
    assert m.money_line(more) == ["   💵 들어온 돈 +1.2조 · 1위 종목 50% · 첫날의 60% · 누적 +1,350억 · 대장 바뀜(쿠콘 →)"]
    assert m.money_line(LOCAL) == [] and len(m.item_lines(first)) == 3 and "💵" in m.item_lines(first)[1]


def test_leader_fade_v324():
    more = {**LOCAL, "nth": 2, "excess_eok": 100.0, "top1_pct": 40, "keep_pct": 80, "cum_excess_eok": 500.0, "leader_keep_pct": 31, "leader_fade": True, "leader_changed": False}
    assert m.money_line(more) == ["   💵 들어온 돈 +100억 · 1위 종목 40% · 첫날의 80% · 누적 +500억 · ⚠ 대장 거래대금 최고의 31%"]
    assert "⚠" not in m.money_line({**more, "leader_fade": False})[0]
