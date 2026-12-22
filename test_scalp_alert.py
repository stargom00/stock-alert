"""v3.30 스캘핑 실시간 알림 — 지난 신호 안 보냄 · 종목당 하루 한 번 · 끄기."""
from datetime import datetime
from zoneinfo import ZoneInfo

import scalp_alert as sa

KST = ZoneInfo("Asia/Seoul")


def H(code, name, first, last=None, count=1, h_ok=False):
    return {"code": code, "ticker": f"{code}.KQ", "name": name, "first_at": first, "last_at": last or first, "count": count,
            "px": 12340.0, "chg_pct": 5.2, "b_pct": 0.8, "g_x": 3.1, "value_eok": 85.0, "h_ok": h_ok}


def P(hits, day="2026-12-22"):
    return {"ok": True, "day": day, "hits": hits}


def get_of(p):
    class R:
        def json(self):
            return p
    return lambda *a, **k: R()


def at(h, m):
    return datetime(2026, 12, 22, h, m, 30, tzinfo=KST)


def test_fresh_only_and_once():
    st, sent = {}, []
    p = P([H("1", "새것", "0918"), H("2", "지난것", "0910")])
    assert sa.check(sent.append, get_of(p), st, at(9, 19)) == 1
    assert "새것" in sent[0] and "지난것" not in sent[0]
    assert sa.check(sent.append, get_of(p), st, at(9, 19)) == 0       # 같은 판 다시 → 안 보냄
    assert len(sent) == 1


def test_once_per_day_even_if_hit_again():
    """v3.33 사용자 "한번만 받으면될거같은데" — 한참 뒤 또 걸려도 안 보내고, 다음 날엔 다시 보낸다."""
    st, sent = {}, []
    sa.check(sent.append, get_of(P([H("1", "가", "0918")])), st, at(9, 18))
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918", "0925", 2)])), st, at(9, 25)) == 0   # 7분 → 안 보냄
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918", "1328", 9)])), st, at(13, 28)) == 0
    assert len(sent) == 1
    nxt = datetime(2026, 12, 23, 9, 18, 30, tzinfo=KST)
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918")], "2026-12-23")), st, nxt) == 1


def test_other_day_window_and_off():
    st, sent = {}, []
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918")], "2026-12-21")), st, at(9, 18)) == 0   # 어제 판
    assert sa.check(sent.append, get_of(P([H("1", "가", "0840")])), st, at(8, 40)) == 0                # 장 전
    st2 = {"off": True}
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918")])), st2, at(9, 18)) == 0
    assert "켰어" in sa.command("스캘핑 켜기", state=st2) and st2["off"] is False
    assert sa.check(sent.append, get_of(P([H("1", "가", "0918")])), st2, at(9, 18)) == 1
    assert not sent[:-1]


def test_line_text():
    t = sa.text([H("1", "가", "0918", h_ok=True)], at(9, 18))
    assert "12,340원" in t and "일 +5.2%" in t and "1분 +0.8%" in t and "3.1배" in t and "↗정배열" in t and "85억" in t


def test_wired():
    src = open("main.py", encoding="utf-8").read()
    assert src.count("scalp_alert.register(") == 1 and src.count("scalp_alert.command(") == 1


def test_dedicated_bot_and_fallback():
    main = []
    m = main.append
    assert sa.make_sender(m, env={}) is m                                      # 토큰 없으면 얼마냐봇 그대로

    class R:
        def __init__(self, ok):
            self.ok = ok

        def json(self):
            return {"ok": self.ok, "description": "Forbidden: bot can't initiate conversation"}
    calls = []

    def post_ok(url, **kw):
        calls.append((url, kw["json"]["chat_id"]))
        return R(True)
    s = sa.make_sender(main.append, env={"SCALP_TELEGRAM_TOKEN": "T1", "TELEGRAM_CHAT_ID": "42"}, post=post_ok)
    s("hi")
    assert calls == [("https://api.telegram.org/botT1/sendMessage", "42")] and not main
    s2 = sa.make_sender(main.append, env={"SCALP_TELEGRAM_TOKEN": "T1", "SCALP_CHAT_ID": "7"}, post=lambda url, **kw: R(False))
    s2("hi")
    assert len(main) == 1 and "스캘핑봇 발송 실패" in main[0] and main[0].endswith("hi")


def test_dedicated_bot_has_no_link_preview():
    """2026-12-22 스캘핑봇 화면 — 종목 링크마다 TradingView 큰 그림이 붙어 알림이 묻혔다."""
    import coin_bot
    seen = []

    class R:
        status_code = 200

        def json(self):
            return {"ok": True}

    def post(url, **kw):
        seen.append(kw["json"])
        return R()
    assert coin_bot.send("t", "1", "x", post=post, sleep=lambda s: None) == (True, "")
    assert seen[0]["link_preview_options"] == {"is_disabled": True}


def test_sector_tag_in_both_alerts():
    """v3.34 섹터 — 테마 (업종) / 하나만 / 분류 없음 / 옛 스캐너(없음)."""
    import tomorrow_alert as ta
    h = H("1", "가", "0918")
    assert "🏷" not in sa._line(h)
    h["tag"] = {"themes": ["보안", "AI<봇"], "industry": "IT서비스"}
    assert "🏷 <b>보안 · AI&lt;봇 (IT서비스)</b>" in sa._line(h)
    assert sa.tag_text({"tag": {"themes": [], "industry": "화장품"}}) == "화장품"
    assert sa.tag_text({"tag": {"themes": [], "industry": None}}) == "분류 없음"
    assert "🏷 로봇" in ta._line({"code": "1", "name": "가", "close": 100, "tag": {"themes": ["로봇"], "industry": None}})
