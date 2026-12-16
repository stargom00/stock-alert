"""v3.18 한 종목 수급 — `수급 종목명`(또는 6자리 코드). 스캐너 v5.454 GET /api/stock-flow.
사용자 2026-12-16 "내가 어떤 종목의 수급을 알고싶으면 알려주는것도 가능해?" → "응 그거해줘. 봇에 수급 종목명(이나 티커)"
최근 10거래일 외국인·기관·개인 순매수(주) + 5·20일 합(억) + 외국인 보유율. 계산은 전부 스캐너 — 여기는 받아서 보내기만. 표시 전용.
"""
from __future__ import annotations

import requests

from autolink import stock_url

PREFIXES = ("수급 ", "종목수급 ")
_cfg = {"url": None, "headers": None}


def configure(scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers


def query(text: str) -> "str | None":
    """'수급 에스엘' → '에스엘'. 종목이 안 붙은 '수급'(섹터 수급)은 None."""
    for p in PREFIXES:
        if text.startswith(p) and text[len(p):].strip():
            return text[len(p):].strip()
    return None


def eok(x):
    if x is None:
        return "—"
    sign = "+" if x > 0 else "−" if x < 0 else ""
    a = abs(x)
    return f"{sign}{a / 1e4:.1f}조" if a >= 1e4 else f"{sign}{a:,.0f}억"


def qty(n):
    """주 → 만 주 한 자리(+18.1 / −0.5). 표의 칸 너비가 맞도록 숫자·부호만 쓴다(단위는 머리말에)."""
    return f"{n / 1e4:+.1f}".replace("-", "−")


KW = 1.4   # 텔레그램 고정폭 글꼴에서 한글 한 자 너비 ÷ 숫자 한 자 너비 — 2026-12-16 사용자 맥 캡처 실측 1.35~1.42(2가 아니다)
COLS = (("종가", 14), ("외국인", 22), ("기관", 29), ("개인", 36))   # (머리말, 그 칸 숫자의 오른쪽 끝 자리) — 아래 줄 서식과 같이 바꿀 것


def header():
    """머리말을 숫자 칸 오른쪽 끝에 맞춘다 — 한글을 2칸으로 세면 왼쪽으로 밀린다(빈칸은 정수라 오차 반 칸 이내)."""
    s, w = "날짜", 2 * KW
    for label, end in COLS:
        n = max(1, round(end - len(label) * KW - w))
        s, w = s + " " * n + label, w + n + len(label) * KW
    return s + " (만 주)"


STEADY = 6        # 강의(플스포 18강) "6~7일 정도 꾸준히" — 이 날 수부터 굵게


def _streak(who, x):
    n = x.get("n") or 0
    if abs(n) < 2:
        return None
    t = f"{who} {abs(n)}{'일+' if x.get('capped') else '일'} 연속 {'순매수' if n > 0 else '순매도'} {eok(x['eok'])}"
    return f"<b>{t}</b>" if n >= STEADY else t


def streak_line(st):
    """v3.24 이어서 사거나 판 날 수(스캐너 v5.459 streak) — 2일 이상만. 6일 이상 순매수는 굵게."""
    if not st:
        return None
    parts = [x for x in (_streak("외국인", st.get("foreign") or {}), _streak("기관", st.get("organ") or {})) if x]
    return "🔁 " + " · ".join(parts) if parts else None


def text(p):
    out = [f"💸 <b><a href=\"{stock_url(p['ticker'])}\">{p['name']}</a></b> {p['ticker'].split('.')[0]} 수급 · {p['to'][5:]}까지"]
    for w in ("5", "20"):
        s = p["sums"][w]
        out.append(f"<b>{s['n']}일 합</b> 외 {eok(s['foreign'])} · 기 {eok(s['organ'])} · 개 {eok(s['individual'])}")
    st = streak_line(p.get("streak"))
    if st:
        out.append(st)
    sd = p.get("surge_days") or []
    if sd:                                                   # v3.19 평소보다 크게 들어온 날(스캐너 v5.455) — 있을 때만
        out.append("🔥 <b>평소보다 크게 들어온 날</b> " + " · ".join(
            f"{d['date'][5:]} {d['who_ko']} {eok(d['eok'])}({'100+' if d['mult'] >= 100 else format(d['mult'], 'g')}배)" for d in sd))
    h = p.get("foreign_hold")
    if h:
        out.append(f"외국인 보유율 {h['first']:g}% → {h['last']:g}% ({p['days']}거래일)")
    rows = [header()]
    for r in reversed(p["rows"]):
        rows.append(f"{r['date'][5:]} {r['close']:>8,.0f} {qty(r['foreign']):>7} {qty(r['organ']):>6} {qty(r['individual']):>6}")
    out.append("<pre>" + "\n".join(rows) + "</pre>")
    tail = "<i>표는 만 주 · 합계는 수량×그날 종가(근사) · 오늘 값은 장 마감 뒤에 생겨 · 기관 세부(연기금·투신)는 없어 · 표시 전용"
    if p.get("candidates"):
        tail += f" · 비슷한 이름: {', '.join(p['candidates'][:3])}"
    return "\n".join(out + [tail + "</i>"])


def on_demand(q, get=requests.get):
    try:
        p = get(f"{_cfg['url']}/api/stock-flow", params={"q": q}, timeout=60, headers=_cfg["headers"]).json()
    except Exception as e:
        return f"💸 수급 조회 실패: {e}"
    if not p.get("ok"):
        return f"💸 {p.get('error') or '응답 오류'}"
    return text(p)
