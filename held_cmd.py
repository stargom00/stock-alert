"""v3.27 보유 종목 직접 넣기 — 사용자 2026-12-16 "아니 내가 보유하고잇는 종목 추가어디서해" → (봇 한 줄로 넣는 안에) "응"
스캐너 v5.462 /api/held-list(보유 = 토스 동기화 + 저점 매매 기록 + 직접 넣은 것). 저장은 스캐너 쪽 — 여기는 명령만.

  보유                       목록(출처 · 매수가)
  보유 에스피소프트 7200      넣기(매수가는 안 써도 됨 · 이미 있으면 매수가만 바뀜) · 여러 줄이면 줄마다
  보유삭제 에스피소프트        직접 넣은 것만 뺀다(토스·저점 기록에서 온 종목은 거기서)
"""
from __future__ import annotations

import html
import re

import requests

from autolink import stock_url
from watch_notes import to_ticker

ADD = ("보유종목", "보유 종목", "보유")
DEL = ("보유종목삭제", "보유 종목 삭제", "보유삭제", "보유 삭제")
LIST = ("보유", "보유종목", "보유 종목", "보유목록", "내보유")
_cfg = {"url": None, "headers": None}
_NUM = re.compile(r"^[\d,]+(\.\d+)?$")


def configure(url, headers=None):
    _cfg["url"], _cfg["headers"] = (url or "").rstrip("/") or None, headers or {}


def _strip(line, aliases):
    for a in sorted(aliases, key=len, reverse=True):
        if line.startswith(a):
            return line[len(a):].strip()
    return line


def parse_line(line):
    """'에스피소프트 7200' → ('에스피소프트', 7200.0) · 'SK 하이닉스' → ('SK 하이닉스', None). 마지막 낱말이 숫자면 매수가.
    낱말이 하나뿐이면 숫자여도 종목(6자리 코드)으로 본다."""
    w = line.split()
    if len(w) >= 2 and _NUM.match(w[-1]):
        return " ".join(w[:-1]), float(w[-1].replace(",", ""))
    return " ".join(w), None


def _price(p, us):
    if p is None:
        return "매수가 없음"
    return f"${p:,.2f}" if us else f"{p:,.0f}원"


def _get(get=requests.get):
    j = get(f"{_cfg['url']}/api/held-list", headers=_cfg["headers"], timeout=20).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "응답 오류")
    return j


def _post(op, body, post=requests.post):
    return post(f"{_cfg['url']}/api/held-list/{op}", json=body, headers=_cfg["headers"], timeout=20).json()


def list_text(get=requests.get):
    if not _cfg["url"]:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    try:
        j = _get(get)
    except Exception as e:
        return f"보유 목록을 못 받았어: {html.escape(str(e))}"
    items = j["items"]
    if not items:
        return "💼 보유 종목 없음\n넣기: <code>보유 종목이름 매수가</code>"
    out = [f"💼 <b>보유 종목</b> {len(items)}개"]
    for it in items:
        out.append(f'• <a href="{stock_url(it["code"])}">{html.escape(it["name"])}</a> · {_price(it.get("avg_price"), it.get("mkt") == "US")}'
                   f' · {"·".join(it.get("sources") or [])}')
    out.append("<i>넣기 <code>보유 이름 매수가</code> · 빼기 <code>보유삭제 이름</code>(직접 넣은 것만)</i>")
    return "\n".join(out)


def add_text(text, resolve, name_search, post=requests.post):
    if not _cfg["url"]:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    out = []
    for raw in text.splitlines():
        line = _strip(raw.strip(), ADD)
        if not line:
            continue
        word, px = parse_line(line)
        tk = to_ticker(word, resolve, name_search)
        if not tk:
            out.append(f"✖️ {html.escape(word)} — 종목을 못 찾았어")
            continue
        body = {"ticker": tk}
        if px is not None:
            body["avg_price"] = px
        if re.search(r"[가-힣]", word):
            body["name"] = word[:40]
        try:
            j = _post("upsert", body, post)
        except Exception as e:
            out.append(f"✖️ {html.escape(word)} — 저장 실패: {html.escape(str(e))}")
            continue
        if not j.get("ok"):
            out.append(f"✖️ {html.escape(word)} — {html.escape(str(j.get('error') or '저장 실패'))}")
            continue
        it = j["item"]
        us = not it["ticker"][:1].isdigit()
        out.append(f'{"✅ 보유에 넣음" if j.get("created") else "✏️ 매수가 바꿈"} — <a href="{stock_url(it["ticker"])}">{html.escape(it["name"])}</a> · {_price(it.get("avg_price"), us)}')
    if not out:
        return "형식: <code>보유 종목이름 매수가</code> (매수가는 안 써도 돼)"
    return "\n".join(out + ["<i>보유 바닥선 · ⭐ 내 종목 알림에 들어가(바닥선은 다음 07:00 작업부터)</i>"])


def remove_text(text, resolve, name_search, post=requests.post):
    if not _cfg["url"]:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    word = _strip(text.strip(), DEL)
    if not word:
        return "형식: <code>보유삭제 종목이름</code>"
    tk = to_ticker(word, resolve, name_search)
    if not tk:
        return f"✖️ {html.escape(word)} — 종목을 못 찾았어"
    try:
        j = _post("remove", {"ticker": tk}, post)
    except Exception as e:
        return f"✖️ 삭제 실패: {html.escape(str(e))}"
    if not j.get("ok"):
        return f"✖️ {html.escape(word)} — {html.escape(str(j.get('error') or '삭제 실패'))}"
    return f"🗑 보유에서 뺌 — {html.escape(j['removed'].get('name') or tk)} · 직접 넣은 보유 {j.get('count')}개 남음"
