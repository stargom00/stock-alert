"""v3.50 텔레그램 소식 검색 — `소식 노타`. 스캐너 v5.536 GET /api/tele-search(공개 투자 채널 29곳).
사용자 2026-12-29 kyu.line "나만의 종목정보 검색창" 캡처 → "이거할거야. 그동안 만든거랑 너랑 연결시켜서 활용이 많을것임."
찾기·묶기는 전부 스캐너 — 여기는 받아서 보내기만. 표시 전용. 남의 글이라 전부 escape.
"""
from __future__ import annotations

import html

import requests

PREFIXES = ("소식 ", "뉴스 ")
SHOW, CUT = 8, 110        # 한 통에 보일 글 수 · 한 글에서 보일 글자 수(어림값)
_cfg = {"url": None, "headers": None}


def configure(scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers


def query(text: str) -> "str | None":
    for p in PREFIXES:
        if text.startswith(p) and text[len(p):].strip():
            return text[len(p):].strip()
    return None


def text(p: dict) -> str:
    e = html.escape
    out = [f"📨 <b>{e(p['q'])} 소식</b> · 글 {p['n']}개, 최근 7일 {p['n7']}개"]
    for r in p["items"][:SHOW]:
        t = " ".join(r["text"].split())
        also = f" 외 {len(r['also'])}곳" if r["also"] else ""
        out.append(f"\n<b>{r['at'][5:10]}</b> <a href=\"{e(r['url'])}\">{e(r['channel'])}</a>{also}{' ⚠️ 확인 안 된 말' if r['unsure'] else ''}\n{e(t[:CUT])}{'…' if len(t) > CUT else ''}")
    if not p["items"]:
        out.append("찾은 글이 없어. 줄인 이름이나 티커로도 찾아 봐.")
    return "\n".join(out + [f"\n<i>채널 {p['n_channels']}곳 중 {p['n_read']}곳을 읽음 · 남의 글이니 공시·기사로 다시 확인</i>"])


def on_demand(q, get=requests.get):
    try:
        p = get(f"{_cfg['url']}/api/tele-search", params={"q": q}, timeout=60, headers=_cfg["headers"]).json()
    except Exception as e:
        return f"📨 소식 조회 실패: {html.escape(str(e))}"
    return text(p) if p.get("ok") else f"📨 {html.escape(p.get('error') or '응답 오류')}"
