"""v3.06 섹터 수급 아침 알림 — 실데이터(스캐너 v5.413 판 2026-12-04, 테마 바구니 18개)."""
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import sector_flow_alert as a

ROOT = os.path.dirname(os.path.abspath(__file__))
FX = json.load(open(os.path.join(ROOT, "test_fixtures", "sector_flow_20261204.json"), encoding="utf-8"))
KST = ZoneInfo("Asia/Seoul")


class R:
    def __init__(self, j):
        self.j = j

    def json(self):
        return self.j


def test_text_real():
    t = a.board_text(FX, "https://x")
    assert t.startswith("📊 <b>섹터 수급</b> · 12-04")
    assert "✅ 양호(5·20일 둘 다 +) 9개: 로봇, 우주항공, 방산, 전력, 원전, 보안, 2차전지, 광통신, 조선" in t
    assert "1. <b>반도체</b> +2.9조\n   외 +3.8조 · 기 −9,631억 · 20일 −1.2조 · 둘 다 순매수 17/40종목" in t
    assert "2. <b>로봇</b> +2.5조 ✅" in t                       # 양호 표시는 5·20일 둘 다 +인 섹터만
    assert "18. <b>면세·카지노·여행</b> −1,005억" in t and "16. <b>치매·아리바이오</b>" in t
    assert t.count(" ✅") == sum(1 for b in FX["snapshot"]["baskets"][:5] + FX["snapshot"]["baskets"][-3:] if b["good"])
    assert "https://x/leaders" in t and "못 받은 섹터" not in t


def test_eok():
    assert a.eok(28806.0) == "+2.9조" and a.eok(-9630.6) == "−9,631억" and a.eok(0) == "0억" and a.eok(None) == "—"


def test_check_window_and_once_per_board():
    a._cfg["url"] = "https://x"
    get = lambda *x, **k: R(FX)
    sent, st = [], {}
    mon_6 = datetime(2026, 12, 7, 6, 55, tzinfo=KST)
    mon_7 = datetime(2026, 12, 7, 7, 0, tzinfo=KST)
    sat_8 = datetime(2026, 12, 5, 8, 0, tzinfo=KST)
    assert a.check(sent.append, get, st, now=mon_6) is None and a.check(sent.append, get, st, now=sat_8) is None
    assert a.check(sent.append, get, st, now=mon_7) == "2026-12-04" and len(sent) == 1
    assert a.check(sent.append, get, st, now=datetime(2026, 12, 7, 7, 5, tzinfo=KST)) is None and len(sent) == 1
    # v3.17 장 시작 뒤엔 안 보낸다 — 08:59까지는 열려 있고 09:00부터 닫힌다
    assert a.check(sent.append, get, {}, now=datetime(2026, 12, 7, 8, 59, tzinfo=KST)) == "2026-12-04"
    assert a.check(sent.append, get, {}, now=datetime(2026, 12, 7, 9, 0, tzinfo=KST)) is None


def test_routed_in_main():
    src = open(os.path.join(ROOT, "main.py"), encoding="utf-8").read()
    assert 'if text in ("수급", "섹터수급", "섹터 수급"):' in src
    assert src.count('sector_flow_alert.register(schedule, evening_digest.MORNING.wrap(send_telegram, "flow"), SCANNER_URL, _SCANNER_HEADERS)') == 1


def test_stock_lines_v316():
    """v3.16 대표 종목 — 들어오는 섹터는 ▲ 사는 종목, 빠지는 섹터는 ▼ 파는 종목. 옛 판(대표 종목 없음)은 줄을 안 붙인다."""
    assert "▲ " not in a.board_text(FX).split("<i>")[0] and "▼ " not in a.board_text(FX).split("<i>")[0]      # 옛 판 — 본문엔 없음(꼬리 설명에만)
    p = json.loads(json.dumps(FX))
    bs = p["snapshot"]["baskets"]
    bs[0]["buy"] = [{"ticker": "005930.KS", "name": "삼성전자", "fo5": 21000.0, "f5": 25000.0, "o5": -4000.0, "both": False},
                    {"ticker": "000660.KS", "name": "SK하이닉스", "fo5": 5200.0, "f5": 3000.0, "o5": 2200.0, "both": True}]
    bs[0]["sell"] = [{"ticker": "042700.KS", "name": "한미반도체", "fo5": -900.0, "f5": -500.0, "o5": -400.0, "both": False}]
    bs[-1]["buy"] = [{"ticker": "034230.KS", "name": "파라다이스", "fo5": 30.0, "f5": 20.0, "o5": 10.0, "both": True}]
    bs[-1]["sell"] = [{"ticker": "008770.KS", "name": "호텔신라", "fo5": -700.0, "f5": -300.0, "o5": -400.0, "both": False}]
    t = a.board_text(p)
    top = t[t.index("1. <b>반도체</b>"):t.index("2. <b>")]
    assert '\n   ▲ <a href="' in top and "symbol=KRX:005930" in top and "삼성전자</a> +2.1조 · " in top and "SK하이닉스</a> +5,200억🤝" in top
    assert "한미반도체" not in top and top.count("🤝") == 1                       # 들어오는 섹터엔 파는 종목을 안 붙인다
    last = t[t.index("18. <b>면세·카지노·여행</b>"):t.index("<i>")]
    assert "▼ " in last and "호텔신라</a> −700억" in last and "파라다이스" not in last  # 빠지는 섹터엔 파는 종목만
    assert "▲ 그 섹터에서" in t and "🤝 둘 다 순매수" in t


def test_surge_section_v319():
    """v3.19 수급 터진 종목 — 스캐너 v5.455가 로컬에서 실제로 만든 12-15 판(바구니 종목 범위)."""
    p = json.load(open(os.path.join(ROOT, "test_fixtures", "sector_flow_20261215_v3.json"), encoding="utf-8"))
    t = a.board_text(p)
    assert t.startswith("🔥 <b>수급 터진 종목</b> · 평소의 7배↑ · 30억↑ · ⚠ 바구니 종목만\n<b>첫날 4</b>\n• <a href=")
    assert "쿠콘</a> 기관 +46억 (평소의 62.4배)" in t and "symbol=KRX:294570" in t
    assert "<b>이어짐 1</b>\n• " in t and "코나아이</a> 기관 +74억 (평소의 10.4배) · 2번째" in t
    assert t.index("🔥 <b>수급 터진 종목") < t.index("📊 <b>섹터 수급</b> · 12-15") and "▲ <a href=" in t     # 대표 종목 줄도 같이
    assert a.surge_lines(FX["snapshot"]) == []                                                        # 옛 판 — 칸이 안 나온다
    assert a.surge_lines({**p["snapshot"], "surge": []}) == []                                        # 터진 게 없는 날도 안 나온다
    s = json.loads(json.dumps(p["snapshot"]))
    s["surge_meta"]["universe"] = "mcap1000"
    one = s["surge"][0]
    s["surge"] = [{**one, "ticker": f"{i:06d}.KS", "name": f"첫{i}", "nth": 1, "mult": 150.0} for i in range(12)] + \
                 [{**one, "ticker": f"9{i:05d}.KS", "name": f"이{i}", "nth": 3, "both": True, "other": {"who_ko": "외국인", "eok": 40.0, "mult": 8.0}} for i in range(7)]
    ls = a.surge_lines(s)
    assert "시총 1,000억↑" in ls[0] and ls[1] == "<b>첫날 12</b>" and sum(x.startswith("• ") and "첫" in x for x in ls) == 10 and "외 2종목" in "\n".join(ls)
    assert "(평소의 100+배)" in ls[2] and sum("3번째" in x for x in ls) == 5 and "외 2종목</i>" in ls[-2] and "외국인도 +40억" in "\n".join(ls) and ls[-1] == ""


def test_expiry_and_track_v320():
    p = json.load(open(os.path.join(ROOT, "test_fixtures", "sector_flow_20261215_v3.json"), encoding="utf-8"))
    base = a.board_text(p)
    assert "📅" not in base and "만기" not in base.split("<i>")[0] and "📒" not in base                # 옛 응답 — 줄이 안 붙는다
    # 오늘이 만기일 — 맨 위 한 줄
    t = a.board_text({**p, "today": "2027-03-11", "expiry_today": "선물옵션 동시만기일"})
    assert t.startswith("📅 <b>오늘(03-11)은 선물옵션 동시만기일</b>") and t.index("📅") < t.index("🔥")
    assert a.expiry_line({"expiry_today": None, "today": "2026-12-16"}) == []
    # 만기일 판 — 칸 안에 경고
    s = json.loads(json.dumps(p["snapshot"]))
    s["surge_meta"]["expiry"] = "옵션 만기일"
    ls = a.surge_lines(s)
    assert ls[1] == "⚠️ <b>12-15은 옵션 만기일</b> — 아래는 수급이 아니라 만기 청산·차익거래일 수 있어" and ls[2].startswith("<b>첫날")
    # 추적 줄 — 스캐너 flow_surge_track.summary 모양
    st = lambda n, x=None, pos=None: {"n": n, "x_med": x, "d_med": x, "x_pos_pct": pos}
    s["surge_track"] = {"first_fwd": {"events": 12, "5": st(7, -1.25, 42.9), "10": st(0)}, "first": {"events": 92, "5": st(35, -4.66, 28.6), "10": st(0)},
                        "review_min": 100, "ready": False, "registered_on": "2026-12-15"}
    ls = a.surge_lines(s)
    assert ls[-2] == "<i>📒 추적(첫날 12건): 5일 뒤 7건 시장 대비 -1.25%p · 플러스 42.9% / 10일 뒤 아직 0건 · 100건 전엔 결론 없음</i>" and ls[-1] == ""
    s["surge_track"]["ready"] = True
    s["surge_track"]["first_fwd"]["10"] = st(100, 2.5, 61.0)
    assert "10일 뒤 100건 시장 대비 +2.5%p · 플러스 61%</i>" in a.surge_lines(s)[-2] and "결론 없음" not in a.surge_lines(s)[-2]
    assert a.track_lines({}) == []


def test_steady_section_v324():
    """꾸준히 사는 종목(스캐너 v5.459 steady — 2026-12-15 실측 숫자)."""
    steady = [{"ticker": "226320.KQ", "name": "잇츠한불", "both": True, "eok": 16.5, "foreign": {"n": 16, "eok": 14.7, "capped": False}, "organ": {"n": 6, "eok": 1.8, "capped": False}},
              {"ticker": "034730.KS", "name": "SK", "both": False, "eok": 2326.7, "foreign": {"n": -7, "eok": -1349.9, "capped": False}, "organ": {"n": 14, "eok": 2326.7, "capped": False}},
              {"ticker": "000810.KS", "name": "삼성화재", "both": False, "eok": 1270.5, "foreign": {"n": 20, "eok": 1270.5, "capped": True}, "organ": {"n": 1, "eok": 3.0, "capped": False}}]
    s = {"steady": steady + [dict(steady[1], name=f"더{i}") for i in range(6)], "steady_meta": {"foreign": 45, "organ": 93, "both": 2, "days": 6, "shown": 9}}
    ls = a.steady_lines(s)
    assert ls[0] == "🔁 <b>꾸준히 사는 종목</b> (6일 이상 연속) · 외국인 45 · 기관 93 · 둘 다 2" and len(ls) == 1 + a.STEADY_SHOW + 1 and ls[-1] == ""
    assert ls[1].startswith("• ★ <a href=") and "잇츠한불</a> 외 16일 +15억 · 기 6일 +2억" in ls[1]
    assert "SK</a> 외 7일째 순매도 · 기 14일 +2,327억" in ls[2] and "★" not in ls[2]
    assert "삼성화재</a> 외 20일+ +1,270억" in ls[3] and "기 " not in ls[3].split("</a>")[1]
    assert a.steady_lines({}) == [] and a.steady_lines({"steady": []}) == []
    full = a.board_text({"ok": True, "snapshot": {**FX["snapshot"], **s}})
    assert full.index("꾸준히 사는 종목") < full.index("섹터 수급</b>") and "꾸준히" not in a.board_text(FX)
