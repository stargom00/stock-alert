"""v3.41 1월 추적 — 스캐너(v5.519 GET /api/january)를 읽어 `1월` 명령과 토요일 주간 리뷰 끝에 붙인다.
사용자 2026-12-26 "우리 시스템이랑 연결해서 추적할수있는건 해서 계속 업데이트해봐." 계산·정의는 전부 스캐너(january.py · docs/january_track.md).
따로 울리는 알림은 만들지 않는다(알림 반복을 싫어함). 기록용 · 측정 전."""
from __future__ import annotations

import requests

ALIASES = ("1월", "1월추적", "1월 추적")
_ST = {"good": "✅ 맞는 쪽", "bad": "❌ 반대쪽", "flat": "➖ 그대로", "mixed": "➖ 이유가 달라"}


def _p(x, u="%"):
    return "-" if x is None else f"{x * 100:+.1f}{u}"


def lines(p) -> list:
    if not p.get("day"):
        return ["· 아직 첫 기록 전이야"]
    out = []
    for c in p.get("conditions") or []:
        m = c.get("m")
        out.append(f"· {c['name']} {m['now']:.2f}%p ({m['base_day'][5:]}보다 {m['bp']:+.0f}bp) {_ST.get(c['state'], '')}" if m else f"· {c['name']} — 자료 못 받음")
    ms = p.get("months") or {}
    k = f"{p.get('year')}-01"
    k = k if k in ms else max(ms, default=None)
    if k and ms[k]["rows"]:
        rows, top = ms[k]["rows"], p.get("top") or 2
        f = lambda r: f"{r['name']} {_p(r['ret'])}"
        out.append(f"· {int(k[5:])}월 섹터{' 확정' if ms[k]['final'] else ' 지금'}: " + " · ".join(f"{r['rank']}등 {f(r)}" for r in rows[:top])
                   + " / 꼴찌 " + " · ".join(f(r) for r in rows[-top:]) + f" (코스피 {_p(ms[k]['kospi'])})")
    for r in (p.get("follow") or {}).get("rows") or []:
        ph = r["phases"].get("apr_jun") or r["phases"].get("feb_mar")
        if r["side"] == "top" and ph:
            out.append(f"· 1월 {r['rank']}등 {r['name']} → {'4~6월' if 'apr_jun' in r['phases'] else '2~3월'} {_p(ph['ret'])} (코스피 대비 {_p(ph['x'], '%p')})")
    pk = p.get("picks")
    if pk:
        out.append(f"· 리포트 10종목 {pk['base'][5:]}부터 가운데 값 {_p(pk['mid'])} (코스피 {_p(pk['kospi'])})")
    return out


def fetch(url, headers, get=requests.get):
    p = get(f"{url}/api/january", timeout=60, headers=headers).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def text(url, headers, get=requests.get):
    try:
        p = fetch(url, headers, get)
    except Exception as e:
        return f"📅 1월 추적을 못 읽었어: {e}"
    return "\n".join([f"📅 <b>1월 추적</b> · {(p.get('day') or '')[5:]} 종가", ""] + lines(p) + ["", "<i>기록용 · 한 해는 표본 하나라 결론 아님</i>", f"{url}/january"])


def review_block(url, headers, get=requests.get, today=None) -> list:
    """주간 리뷰에 붙일 줄. 2027-07-15가 지나면 비운다(스캐너도 그날 멈춘다)."""
    if today is not None and str(today) > "2027-07-15":
        return []
    return ["", "📅 <b>1월 추적</b>"] + lines(fetch(url, headers, get))
