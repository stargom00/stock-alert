"""v2.99 종목 이름 자동 링크. 실제 메시지 모양(main.py 장초반 급증 2255행 · 종목: <b>이름</b> (티커) · buy_track 187행 · 현재가 834행)으로 고정.
사보타주 확인(2026-12-01, 전부 FAIL 확인 후 원복): 굵은 이름 링크 제거 / 통화 제외 목록 비우기 / 이미 링크 건너뛰기 제거 /
이름 뒤 티커 중복 링크 방지 제거 / send_telegram 연결 제거."""
import os

import autolink as a

TV = "https://www.tradingview.com/chart/?symbol="
CO = "https://www.tradingview.com/chart/?symbol=KRX:"
SURGE = ("💸 <b>장 시작 10분 — 돈 유입 급증 종목</b>\n\n"
         "· <b>범한퓨얼셀</b> (382900.KQ) +10.8% · 평소대비 <b>128.0배</b> · 거래대금 70억\n"
         "· <b>덕양에너젠</b> (0001A0.KQ) +19.1% · 평소대비 <b>99.4배</b> · 거래대금 8억\n"
         "시각: 09:10 KST (13:10 NZDT)")


def test_surge_message():
    out = a.autolink(SURGE)
    assert out.count("<a href=") == 2
    assert f'<b><a href="{CO}382900">범한퓨얼셀</a></b> (382900.KQ)' in out
    assert f'<b><a href="{CO}0001A0">덕양에너젠</a></b> (0001A0.KQ)' in out
    assert "(13:10 NZDT)" in out and "<b>128.0배</b>" in out


def test_shapes():
    assert a.autolink("종목: <b>NVIDIA</b> (NVDA)") == f'종목: <b><a href="{TV}NVDA">NVIDIA</a></b> (NVDA)'
    assert a.autolink("<b>123.45</b> (USD)") == "<b>123.45</b> (USD)"
    assert a.autolink("⚠ 바이넥스(053030.KQ) — 가격") == f'⚠ <a href="{CO}053030">바이넥스</a>(053030.KQ) — 가격'
    assert a.autolink("📈 <b>005930.KS</b> 현재가") == f'📈 <b><a href="{CO}005930">005930.KS</a></b> 현재가'
    already = f'1. <a href="{CO}009150">삼성전기</a> (009150.KS)'
    assert a.autolink(already) == already
    assert a.autolink("NVDA 그냥 글자") == "NVDA 그냥 글자"          # 굵게·괄호 없는 US는 건드리지 않는다
    assert a.autolink(a.autolink(SURGE)) == a.autolink(SURGE)       # 두 번 거쳐도 같다
    assert a.autolink("") == "" and a.autolink(None) is None


def test_wired_into_send_telegram():
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "main.py"), encoding="utf-8").read()
    body = src[src.index("def send_telegram("):src.index("def format_alert_problems_message")]
    assert body.count('text = autolink.autolink(message)') == 1 and '"text": text' in body and '"is_disabled": True' in body


def test_stock_url_one_place():
    """v3.10 — KR·US 모두 트레이딩뷰. 봇 소스 어디에도 KRX 링크·스캐너 종목 페이지 링크를 직접 만들지 않는다(전부 stock_url)."""
    import glob
    import os
    assert a.stock_url("005930.KS") == CO + "005930"
    assert a.stock_url("0013v0") == CO + "0013V0"
    assert a.stock_url("NVDA") == TV + "NVDA"
    assert a.stock_url("BRK-B") == TV + "BRKB"
    root = os.path.dirname(os.path.abspath(__file__))
    bad = [p for p in glob.glob(os.path.join(root, "*.py"))
           if not os.path.basename(p).startswith("test_") and os.path.basename(p) != "autolink.py"
           and any(k in open(p, encoding="utf-8").read() for k in ("symbol=KRX", "/company?q="))]
    assert bad == []


def test_symbols_in_and_board_payload():
    """v3.11 링크 → 종목판 기록. 실제 급증 메시지 모양."""
    out = a.autolink(SURGE + "\n종목: <b>NVIDIA</b> (NVDA)")
    assert a.symbols_in(out) == [{"sym": "382900", "name": "범한퓨얼셀"}, {"sym": "0001A0", "name": "덕양에너젠"},
                                 {"sym": "NVDA", "name": "NVIDIA"}]
    assert a.board_payload(a.autolink(SURGE)) == {"items": [{"sym": "382900", "name": "범한퓨얼셀"}, {"sym": "0001A0", "name": "덕양에너젠"}],
                                                  "label": "장 시작 10분 — 돈 유입 급증 종목"}
    assert a.board_payload("링크 없음") is None


def test_send_telegram_logs_board():
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "main.py"), encoding="utf-8").read()
    body = src[src.index("def send_telegram"):src.index("def log_board_symbols")]
    assert body.count("log_board_symbols(text)") == 1 and "autolink.autolink(message)" in body
    lb = src[src.index("def log_board_symbols"):src.index("def format_alert_problems_message")]
    assert "/api/alert-board/log" in lb and "threading.Thread" in lb and "timeout=8" in lb


def test_default_link_has_no_layout_and_symbols_in_reads_both():
    """v3.12 기본 링크는 로그인 없이 열리는 주소. 레이아웃이 붙은 옛 링크도 종목판 기록은 읽는다."""
    assert a.TV_LAYOUT_ID == "" and a.stock_url("294570.KQ") == "https://www.tradingview.com/chart/?symbol=KRX:294570"
    old = '<a href="https://www.tradingview.com/chart/0zrxNaq0/?symbol=KRX:294570">쿠콘</a>'
    assert a.symbols_in(old) == [{"sym": "294570", "name": "쿠콘"}]
