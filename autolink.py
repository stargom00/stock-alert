"""v2.99 종목 이름 자동 링크 — send_telegram 하나에서 모든 메시지를 거친다.
사용자 2026-12-01 "얼마냐봇에오는 내용 종목 이름에 모두 다 링크 붙일수잇어? 어떤건 붙고 어떤건 안붙어잇어".

규칙(이미 <a>…</a> 안이면 건드리지 않는다):
- `<b>이름</b> (티커)` / `<b>이름</b>(티커)` → 이름을 트레이딩뷰 차트 링크로. 티커 = KR 6자리.KS/.KQ 또는 US 1~5자 대문자(+ .A/-B 꼴).
- 굵게 없는 `이름 (KR티커)` / `이름(KR티커)`도 이름에 링크. US는 굵게 감싼 경우만(괄호 속 대문자가 통화·시간대일 수 있어서).
- 이름 없이 KR 티커만 있으면 그 티커에 링크.
- 통화·시간대 같은 대문자 약어(NOT_TICKERS)는 티커로 보지 않는다.
이름이 메시지에 티커 없이만 나오면(예: "삼성전자 +3%") 어떤 종목인지 알 수 없어 링크하지 않는다 — 그런 메시지는 만드는 쪽에서 링크를 붙인다.
"""
from __future__ import annotations

import os
import re

# v3.03 사용자 2026-12-03 "봇 알림의 종목 링크는 아직 트레이딩뷰로 가" → "바꿔줘": KR 종목은 스캐너 종목 페이지로.
SCANNER_URL = os.environ.get("SCANNER_URL", "https://pullback2-production.up.railway.app").rstrip("/")
_KR_CODE = re.compile(r"[0-9][0-9A-Z]{5}")
# v3.11 사용자 2026-12-13 종목판 기획 답 "내 레이아웃으로": 링크를 사용자 트레이딩뷰 레이아웃으로(스캐너 TV_LAYOUT_ID와 같은 값).
# v3.12: 기본은 레이아웃 없이. 레이아웃 주소(chart/<id>/)는 그 계정으로 로그인한 브라우저에서만 열린다 — 텔레그램 앱 안 브라우저처럼
# 로그인이 안 된 곳에선 "Chart Not Found"가 뜬다(사용자 2026-12-14 아이폰 캡처). 레이아웃 링크는 스캐너 종목판(로그인된 PC 브라우저)에서만 쓴다.
TV_LAYOUT_ID = os.environ.get("TV_LAYOUT_ID", "")
TV_CHART = f"https://www.tradingview.com/chart/{TV_LAYOUT_ID}/" if TV_LAYOUT_ID else "https://www.tradingview.com/chart/"

NOT_TICKERS = {"USD", "KRW", "NZD", "KST", "NZST", "NZDT", "UTC", "ET", "EST", "EDT", "PST", "AM", "PM", "RSI", "ATR", "MA",
               "ETF", "ETN", "KR", "US", "OK", "NO", "R", "TP", "SL"}
KR = r"[0-9][0-9A-Z]{5}\.K[SQ]"
US = r"[A-Z]{1,5}(?:[.-][A-Z])?"
_A = re.compile(r"<a\b[^>]*>.*?</a>", re.S)
_BOLD = re.compile(rf"<b>([^<>\n]{{1,40}})</b>(\s?)\(({KR}|{US})\)")
_PLAIN = re.compile(rf"(^|[\s·:>]|\d\.)([^\s<>()·:,]{{1,30}})(\s?)\(({KR})\)", re.M)
_CODE = re.compile(rf"(<a\b[^>]*>.*?</a>)|(?<![\w/:=.])({KR})(?![\w])", re.S)
_AFTER_LINK = re.compile(r"</a>(?:</b>)?\s?\($")


def stock_url(ticker) -> str:
    """봇의 모든 종목 링크가 거치는 한 곳 — 전부 트레이딩뷰 차트(v3.11부터 사용자 레이아웃). KR(6자리, .KS/.KQ 있든 없든) = KRX:코드.
    v3.10 사용자 2026-12-09 "종목이름누르면 그냥 트뷰 차트로 연결되게햐줘" (v3.03의 스캐너 종목 페이지 연결을 되돌림)."""
    t = str(ticker or "").upper().strip()
    code = t[:-3] if t.endswith((".KS", ".KQ")) else t
    if _KR_CODE.fullmatch(code):
        return f"{TV_CHART}?symbol=KRX:{code}"
    return f"{TV_CHART}?symbol={t.replace('.', '').replace('-', '')}"


_TV_HREF = re.compile(r'<a href="https://www\.tradingview\.com/chart/(?:[A-Za-z0-9]+/)?\?symbol=(?:KRX:)?([A-Z0-9]{1,10})"[^>]*>(.*?)</a>', re.S)


def symbols_in(text: str) -> list:
    """v3.11 링크가 붙은 메시지 → [{sym, name}](순서 유지, 중복 제거). 종목판 기록용 — 링크가 곧 '이 메시지가 가리킨 종목'."""
    out, seen = [], set()
    for sym, name in _TV_HREF.findall(text or ""):
        if sym in seen:
            continue
        seen.add(sym)
        out.append({"sym": sym, "name": re.sub(r"<[^>]+>", "", name).strip()[:40]})
    return out


def board_payload(text: str):
    """종목판 기록 body {items, label} — 링크 종목이 없으면 None. label = 첫 줄(태그·앞 기호 제거, 30자;
    스캐너 alert_board.label_of와 같은 규칙)."""
    items = symbols_in(text)
    if not items:
        return None
    first = (text or "").strip().splitlines()[0]
    first = re.sub(r"^[^\w가-힣]+", "", re.sub(r"<[^>]+>", "", first)).strip()
    return {"items": items, "label": first[:30] or "알림"}


def _link(text: str, ticker: str) -> str:
    return f'<a href="{stock_url(ticker)}">{text}</a>'


def _each_outside(seg: str, fn) -> str:
    """seg 안의 <a>…</a>는 그대로, 나머지 조각에만 fn."""
    parts, anchors = _A.split(seg), _A.findall(seg)
    return "".join(fn(p) + (anchors[k] if k < len(anchors) else "") for k, p in enumerate(parts))


def _bold(p: str) -> str:
    def rep(m):
        name, sp, tk = m.groups()
        return m.group(0) if tk in NOT_TICKERS else f"<b>{_link(name, tk)}</b>{sp}({tk})"
    return _BOLD.sub(rep, p)


def _plain(p: str) -> str:
    return _PLAIN.sub(lambda m: f"{m.group(1)}{_link(m.group(2), m.group(4))}{m.group(3)}({m.group(4)})", p)


def _code(msg: str) -> str:
    """이름 없이 나온 KR 티커에 링크 — 바로 앞이 이미 링크된 이름의 "(…)"면 건너뛴다(같은 종목 링크 두 번 방지)."""
    def rep(m):
        if m.group(1):
            return m.group(1)
        if _AFTER_LINK.search(msg[max(0, m.start() - 12):m.start()]):
            return m.group(2)
        return _link(m.group(2), m.group(2))
    return _CODE.sub(rep, msg)


def autolink(msg: str) -> str:
    """이미 있는 <a>…</a>는 그대로 두고, 나머지 구간에서 종목을 링크한다(굵은 이름 → 굵지 않은 이름 → 티커만 순서)."""
    if not msg:
        return msg
    for fn in (_bold, _plain):
        msg = _each_outside(msg, fn)
    return _code(msg)
