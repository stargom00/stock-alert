"""v3.43 눌림 판단 — 스캐너 v5.526 /api/pull-notes 모양(스캐너 test_pull_note.py가 같은 모양을 고정)."""
import os

import pull_note_cmd as m

HERE = os.path.dirname(os.path.abspath(__file__))


class R:
    def __init__(self, p):
        self.p = p

    def json(self):
        return self.p


def test_parse():
    p = m.parse_line
    assert p("유니온 살만함 거래량 줄면서 눌림") == ("유니온", "buy", "거래량 줄면서 눌림") and p("유니온 살만함, 거래량") == ("유니온", "buy", "거래량")
    assert p("카카오페이 아님 너무 깊게 빠짐") == ("카카오페이", "no", "너무 깊게 빠짐") and p("SK 하이닉스 살 만함") == ("SK 하이닉스", "buy", "")
    assert p("유니온 안 살래 살만함 아닌듯")[1] == "no" and p("유니온 안산다")[1] == "no" and p("유니온 살만함 근데 별로일수도")[1] == "buy"
    assert p("유니온 거래량 줄었다") is None and p("살만함") is None and p("유니온 살만하지") is None


def test_add():
    calls = []

    def post(url, json=None, headers=None, timeout=None):
        calls.append((url, json, headers))
        if json["q"] not in ("유니온", "한싹", "삼성전자"):
            return R({"ok": False, "error": f"{json['q']}: 종목을 찾지 못했어"})
        n = {"n": json["q"], "verdict": json["verdict"], "why": json["why"]}
        ev = {"day": "2026-12-28", "lv": 0.5}
        return R({"ok": True, "note": n, "first": "2026-12-28", **{"유니온": {"event": ev, "counted": True}, "한싹": {"event": {**ev, "day": "2026-12-24"}, "counted": False}}.get(json["q"], {"event": None, "counted": False})})
    h = lambda t: m.handle(t, "http://x", {"k": "v"}, post)
    t = h("판단 유니온 살만함 거래량 <줄면서")
    assert calls == [("http://x/api/pull-notes/add", {"q": "유니온", "verdict": "buy", "why": "거래량 <줄면서", "src": "bot"}, {"k": "v"})]
    assert t.startswith("✅ <b>유니온</b> 살 만함 · 거래량 &lt;줄면서") and "12/28 0.5 닿음 · 5거래일째" in t
    assert "연습이야. 12/28" in h("판단 한싹 아님") and "비교에는 안 들어가" in h("판단 삼성전자 아님 비싸다")
    assert "유니온</b> 살 만함 · 거래량 줄어서" in h("판단 유니온 거래량 줄어서 살만함")                   # 이유를 앞에 써도
    calls.clear()
    t = h("판단 유니온 좋아보임\n한싹 아님 별로")
    assert "저장 안 했어" in t.split("\n")[0] and len(calls) == 1 and calls[0][1]["q"] == "한싹"
    assert "저장 안 됨" in h("판단 없는종목 아님") and "✅" not in h("판단 없는종목 아님") and h("판단 ").startswith("📝") is False

    def boom(*a, **k):
        raise TimeoutError
    assert "확인 못 했어" in m.handle("판단 유니온 아님", "http://x", {}, boom)


def test_status_and_wiring():
    z = {"n": 0, "ret": None, "ex": None, "up": 0}
    j = {"ok": True, "now": "2026-12-28T21:00:00", "first": "2026-12-28", "stats": {"events": 4, "judged": 1, "need": 100, "d5": {"all": {"n": 2, "ret": 1.25, "ex": -0.5, "up": 1}, "buy": {"n": 1, "ret": 3, "ex": 2, "up": 1}, "no": z}, "d20": {"all": z, "buy": z, "no": z}},
         "today": {"day": "2026-12-28", "until": "2026-12-29T09:00", "rows": [{"n": "유니온", "lv": 0.5, "sector": "희토류", "note": {"verdict": "no", "why": "a<b"}}, {"n": "한싹", "lv": 0.382, "sector": "보안", "note": None}]}}
    t = m.handle("판단", "http://x", {}, get=lambda *a, **k: R(j))
    assert "12/28 새로 닿은 2종목 · 12/29 09:00까지 적기" in t and "<b>아님</b> a&lt;b" in t and "한싹 0.382 · 🏷 보안 · 안 적음" in t
    assert "5일째 전부 2건 평균 +1.2% (KODEX 200 대비 -0.5%p)" in t and "살 만함 1건" in t and "0/100건" in t and "20일째 전부 아직 없음" in t
    assert "못 받았어" in m.handle("판단", "http://x", {}, get=lambda *a, **k: R({"ok": False, "error": "x"}))
    assert m.is_command("판단") and m.is_command("판단 유니온 아님") and not m.is_command("판단력") and not m.is_command("유니온")
    src = open(os.path.join(HERE, "main.py"), encoding="utf-8").read()
    assert src.count("if pull_note_cmd.is_command(text):") == 1 and src.count("pull_note_cmd.handle(text, SCANNER_URL, _SCANNER_HEADERS)") == 1
    import sector_pullback_alert as sp
    assert "판단 종목이름 살만함" in sp.TAIL and open(os.path.join(HERE, "sector_pullback_alert.py"), encoding="utf-8").read().count("+ tail)") == 1
