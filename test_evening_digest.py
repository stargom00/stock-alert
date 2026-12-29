"""v3.23 장 마감 정리 — 저녁 알림 5개를 한 메시지로. 각 알림이 실제로 만드는 문구(모듈의 text 함수)로 검증한다."""
from datetime import datetime
from zoneinfo import ZoneInfo

import evening_digest as d
import leaders_alert
import ma120_break_alert
import quiet_burst_alert as qba
import turnover_alert

KST = ZoneInfo("Asia/Seoul")


def at(h, m, day=16):
    return datetime(2026, 12, day, h, m, tzinfo=KST)        # 12-16 = 수요일


TURN = {"analysis": {"day": "2026-12-16", "n_days": 15, "dropped": [{"name": "빠진것", "prev_rank": 7, "rank": None}],
                     "top": [{"rank": i, "ticker": f"00{i:04d}.KS", "name": f"종목{i}", "chg_pct": 1.5, "value_mil": 500000, "new": i == 3, "move": 0, "streak": 2}
                             for i in range(1, 11)]}}
LEAD = {"snapshot": {"day": "2026-12-16", "verdict": "가도 됨", "top20_known": True, "rs_known": True,
                     "market": [{"name": "코스피", "close": 5000, "above50": True, "ret5": 0.01}],
                     "baskets": [{"rank": i, "name": f"섹터{i}", "score": 90 - i, "lead_days": i, "ret5": 0.05, "ret20": 0.1, "top20": 2,
                                  "leaders": [{"ticker": f"10{i:04d}.KQ", "name": f"대장{i}", "rs": 95}]} for i in range(1, 6)]}}
MONEY = {"day": "2026-12-16", "today": [], "warm": [{"name": "양자암호/양자컴퓨팅", "n": 4}],
         "early_today": [{"code": "053300", "ticker": "053300.KQ", "name": "한국정보인증", "value_eok": 80, "avg20_eok": 10.8, "ratio": 7.4,
                          "chg_pct": 8.0, "close": 6200, "nth": 1, "themes": ["양자암호/양자컴퓨팅", "보안주(정보)"]}]}


def test_shorteners_on_real_texts():
    t = d.short_turnover(turnover_alert.rank_text(TURN))
    ls = t.split("\n")
    assert ls[0].startswith("💰 <b>거래대금 상위 10</b>") and ls[1].count("</a>") == 10 and "종목10</a>" in ls[1]
    assert ls[2].startswith("🆕 새로 10위 안: 종목3") and ls[3].startswith("↘ 빠짐: 빠진것") and len(ls) == 4 and "<i>" not in t
    t = d.short_leaders(leaders_alert.board_text(LEAD, "http://x"))
    ls = t.split("\n")
    assert ls[0] == "🧭 <b>섹터</b> · 시장 가도 됨" and [l[:2] for l in ls[-6::2]] == ["1.", "2.", "3."] and all(l.startswith("   대장") for l in ls[-5::2])
    assert "섹터4" not in t and "오늘 할 일" not in t and len(ls) == 8
    assert d.strip_tail("a\n\n<i>꼬리</i>\nb <i>안쪽</i>") == "a\nb <i>안쪽</i>"


def test_buffers_in_evening_and_flushes_once():
    st, sent, now = {}, [], [at(14, 0)]
    w = lambda key, sh=d.strip_tail: d.wrap(sent.append, key, sh, state=st, clock=lambda: now[0])
    w("money")("장중 알림")
    assert sent == ["장중 알림"]                                                          # 장중엔 그대로
    now[0] = at(20, 21)
    w("money")(qba.summary_text(MONEY))
    w("ma120")(ma120_break_alert.text("2026-12-16", [{"ticker": "000001.KS", "name": "장대", "chg_pct": 25.0, "close": 1000, "ma120": 900, "above_ma_pct": 11.1}]))
    now[0] = at(20, 27)
    w("turnover", d.short_turnover)(turnover_alert.rank_text(TURN))
    assert len(sent) == 1 and d.flush(sent.append, st, at(20, 41)) == 0
    assert d.flush(sent.append, st, at(20, 45)) == 0                                     # 주도 섹터·테마가 아직
    now[0] = at(20, 50)
    w("leaders", d.short_leaders)(leaders_alert.board_text(LEAD, "http://x"))
    assert d.flush(sent.append, st, at(20, 55)) == 0                                     # 테마 정리를 21:00까지 기다린다
    assert d.flush(sent.append, st, at(21, 0)) == 1 and d.flush(sent.append, st, at(21, 1)) == 0
    m = sent[1]
    assert m.startswith("📋 <b>장 마감 정리</b> · 12-16")
    order = [m.index(x) for x in ("돈 들어온 종목", "120일선 돌파 장대양봉", "거래대금 상위 10", "🧭 <b>섹터</b>")]
    assert order == sorted(order) and "한국정보인증" in m and "🌡 예열 테마: 양자암호/양자컴퓨팅(4)" in m and "<i>" not in m
    now[0] = at(21, 20)
    w("theme")("늦게 온 테마 정리")
    assert sent[-1] == "늦게 온 테마 정리"                                                # 정리를 보낸 뒤 늦게 온 건 바로


def test_flush_early_when_all_three_and_weekend_and_split():
    st, sent, now = {}, [], [at(20, 30)]
    for k in ("theme", "turnover", "leaders"):
        d.wrap(sent.append, k, state=st, clock=lambda: now[0])(k + " 본문")
    assert d.flush(sent.append, st, at(20, 41)) == 0 and d.flush(sent.append, st, at(20, 42)) == 1
    assert sent[0].index("theme 본문") < sent[0].index("turnover 본문") < sent[0].index("leaders 본문")
    st2, sent2 = {}, []
    d.wrap(sent2.append, "money", state=st2, clock=lambda: at(20, 30, 19))("토요일")      # 주말엔 모으지 않는다
    assert sent2 == ["토요일"] and d.flush(sent2.append, st2, at(21, 0, 19)) == 0
    assert d.flush([].append, {}, at(21, 0)) == 0                                        # 모인 게 없으면 안 보낸다
    msgs = d.build("2026-12-16", {"theme": "가" * 3000, "money": "나" * 3000})
    assert len(msgs) == 2 and msgs[0].startswith("📋") and msgs[1] == "나" * 3000
    st3, sent3 = {}, []
    d.wrap(sent3.append, "money", state=st3, clock=lambda: at(20, 30))("어제 것")
    assert d.flush(sent3.append, st3, at(21, 0, 17)) == 0 and st3["buf"] == {}           # 날이 바뀌면 버린다


def test_wired_in_main():
    src = open("main.py", encoding="utf-8").read()
    assert src.count("evening_digest.register(schedule, _send_telegram_raw)") == 1          # 묶음을 내보내는 쪽은 훅을 타지 않는 원래 전송
    for k in ("theme", "money", "ma120", "turnover", "leaders"):
        assert src.count(f'evening_digest.wrap(send_telegram, "{k}"') == 1, k
    for k in ("pullback", "macross", "rsi", "mine"):                                        # v3.25 저녁 칸 추가
        assert src.count(f'evening_digest.EVENING.wrap(send_telegram, "{k}"') == 1, k
    for k in ("flow", "watch"):
        assert src.count(f'evening_digest.MORNING.wrap(send_telegram, "{k}"') == 1, k
    for fn, g, k in (("macro_report", "MORNING", "macro"), ("morning_summary", "MORNING", "prices"), ("watch_digest", "MORNING", "mine"),
                     ("check_recheck_events", "MORNING", "mine"), ("held_floor_digest", "MORNING", "mine"), ("check_jongga", "PRECLOSE", "jongga")):
        assert src.count(f'_bundled({fn}, evening_digest.{g}, "{k}")') == 1, fn
    assert 'evening_digest.PRECLOSE.wrap(evening_digest.EVENING.wrap(send_telegram, "macross"), "macross")' in src
    assert "_SCANNER_HEADERS, alerts=False)   # v3.25 알림 꺼짐" in src                      # 옛 바구니 테마 점화 알림(새로 뜬 테마와 겹침)
    assert "\nschedule.every().day.at(\"16:00\", \"Asia/Seoul\").do(scheduled_trading_value_report)" not in src
    assert set(d.EVENING.order) >= {"theme", "money", "pullback", "ma120", "macross", "rsi", "turnover", "leaders", "mine"}


def test_morning_and_preclose_bundles():
    """v3.25 아침 준비(매일 · 섹터 수급이 오면 07:06, 아니면 07:12) · 마감 전(평일 · 둘 다 오면 14:50, 아니면 14:56)."""
    g, st, sent, now = d.MORNING, {}, [], [at(7, 0)]
    w = lambda k: g.wrap(sent.append, k, state=st, clock=lambda: now[0])
    w("macro")("매크로"); w("mine")("일정"); w("mine")("대기 종목"); w("watch")("관찰")
    assert sent == [] and st["buf"]["mine"] == "일정\n대기 종목"                            # 같은 칸에 두 번 오면 이어 붙는다
    assert g.flush(sent.append, st, at(7, 6)) == 0                                          # 섹터 수급이 아직 — 기다린다
    now[0] = at(7, 7); w("flow")("수급")
    assert g.flush(sent.append, st, at(7, 8)) == 1 and sent[0].startswith("🌅 <b>아침 준비</b> · 12-16")
    assert [sent[0].index(x) for x in ("매크로", "수급", "관찰", "일정")] == sorted(sent[0].index(x) for x in ("매크로", "수급", "관찰", "일정"))
    now[0] = at(7, 20); w("flow")("늦은 수급")
    assert sent[-1] == "늦은 수급"                                                          # 보낸 뒤엔 바로
    st2, s2 = {}, []
    g.wrap(s2.append, "macro", state=st2, clock=lambda: at(7, 0, 19))("토요일 매크로")       # 아침 묶음은 주말에도
    assert s2 == [] and g.flush(s2.append, st2, at(7, 11, 19)) == 0 and g.flush(s2.append, st2, at(7, 12, 19)) == 1
    s3 = []
    g.wrap(s3.append, "macro", state={}, clock=lambda: at(9, 0))("창 밖")
    g.wrap(s3.append, "macro", state={}, clock=lambda: at(7, 0))("개인 답장", chat_id=5) if False else None
    assert s3 == ["창 밖"]
    p, st4, s4 = d.PRECLOSE, {}, []
    p.wrap(s4.append, "macross", state=st4, clock=lambda: at(14, 47))("이평")
    assert p.flush(s4.append, st4, at(14, 55)) == 0 and p.flush(s4.append, st4, at(14, 56)) == 1 and s4[0].startswith("🌆 <b>마감 전</b>")
    st5, s5 = {}, []
    for k in ("macross", "jongga"):
        p.wrap(s5.append, k, state=st5, clock=lambda: at(14, 48))(k)
    assert p.flush(s5.append, st5, at(14, 49)) == 0 and p.flush(s5.append, st5, at(14, 50)) == 1 and s5[0].index("jongga") < s5[0].index("macross")
    s6 = []
    p.wrap(d.EVENING.wrap(s6.append, "macross", state={}, clock=lambda: at(14, 47, 19)), "macross", state={}, clock=lambda: at(14, 47, 19))("토요일")
    assert s6 == ["토요일"]
    assert len({g.path() for g in d.ALL}) == 3 and d.EVENING.path() == d.state_path()         # 상태 파일이 서로 다르다 · 저녁은 v3.23 이름 그대로


def test_bundled_hook_in_main_source():
    src = open("main.py", encoding="utf-8").read()
    i = src.index("def send_telegram(message, chat_id=None):")
    body = src[i:src.index("def _send_telegram_raw", i)]
    assert 'if hook is not None and chat_id is None:' in body and "_SEND_HOOK.fn = None" in body and "finally:" in body
