"""v3.06 섹터 수급 아침 알림 — 스캐너 v5.413 GET /api/sector-flow(테마 바구니 18개 외국인·기관 순매수 금액 5·20일).
사용자 2026-12-07 "업종별, 섹터별, 테마 흐름이 양호한지 수급을 체크하고싶어. 국장" → 받는 시각 "다음 날 아침 08:00"(선택지 답).
v3.17 사용자 2026-12-16 "시간을 7시로 옮겨줘"(어제 종가까지의 수급이라 9시 넘어 오면 안 된다는 걱정) → 창 07:00~08:59.
보내는 창: 평일 07:00~08:59 KST, 5분마다 — 판 날짜마다 한 번(DATA_DIR/sector_flow_alert_state.json). 휴장일 아침엔 새 판이 없어 안 보낸다.
`수급` = 지금 판. 계산은 전부 스캐너 sector_flow.py — 여기는 받아서 보내기만. 표시 전용 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("수급", "섹터수급", "섹터 수급")
TOP, BOTTOM = 5, 3
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "sector_flow_alert_state.json")


def _load(path=None):
    try:
        with open(path or state_path(), encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) else {}
    except (OSError, ValueError):
        return {}


def _save(st, path=None):
    path = path or state_path()
    with open(path + ".tmp", "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(path + ".tmp", path)


def window_open(now=None):
    k = (now or datetime.now(ZoneInfo("UTC"))).astimezone(ZoneInfo("Asia/Seoul"))
    return k.weekday() < 5 and 7 <= k.hour < 9      # v3.17 07:00~08:59 — 장 시작(09:00) 뒤엔 보내지 않는다


def eok(x):
    """억 원 → '+2.9조' / '−9,631억'."""
    if x is None:
        return "—"
    sign = "+" if x > 0 else "−" if x < 0 else ""
    a = abs(x)
    return f"{sign}{a / 1e4:.1f}조" if a >= 1e4 else f"{sign}{a:,.0f}억"


def _stocks(ms):
    return " · ".join(f"<a href=\"{stock_url(m['ticker'])}\">{m['name']}</a> {eok(m['fo5'])}{'🤝' if m.get('both') else ''}" for m in ms)


def _line(i, b, side="buy"):
    """side = 그 섹터에서 보여 줄 대표 종목 쪽 — 들어오는 섹터는 사는 종목(buy), 빠지는 섹터는 파는 종목(sell). v3.16(스캐너 v5.453)"""
    good = " ✅" if b.get("good") else ""
    out = (f"{i}. <b>{b['name']}</b> {eok(b['fo5'])}{good}\n"
           f"   외 {eok(b['f5'])} · 기 {eok(b['o5'])} · 20일 {eok(b['fo20'])} · 둘 다 순매수 {b['both5']}/{b['n_ok']}종목")
    ms = b.get(side) or []
    return out + (f"\n   {'▲' if side == 'buy' else '▼'} {_stocks(ms)}" if ms else "")


SURGE_FIRST, SURGE_MORE = 10, 5


def _surge_item(x):
    mult = "100+" if x["mult"] >= 100 else f"{x['mult']:g}"
    both = f" · {x['other']['who_ko']}도 {eok(x['other']['eok'])}" if x.get("both") and x.get("other") else ""
    return f"<a href=\"{stock_url(x['ticker'])}\">{x['name']}</a> {x['who_ko']} {eok(x['eok'])} (평소의 {mult}배{both})"


def surge_lines(s):
    """v3.19 수급 터진 종목(스캐너 v5.455 surge) — 없거나 옛 판이면 []. 첫날 최대 SURGE_FIRST, 이어짐 최대 SURGE_MORE."""
    meta, lst = s.get("surge_meta"), s.get("surge") or []
    if not meta or not lst:
        return []
    r = meta["rule"]
    scope = "시총 1,000억↑" if meta.get("universe") == "mcap1000" else "⚠ 바구니 종목만"
    exp = [f"⚠️ <b>{s['day'][5:]}은 {meta['expiry']}</b> — 아래는 수급이 아니라 만기 청산·차익거래일 수 있어"] if meta.get("expiry") else []
    first, more = [x for x in lst if x["nth"] == 1], [x for x in lst if x["nth"] > 1]
    out = [f"🔥 <b>수급 터진 종목</b> · 평소의 {r['mult']:g}배↑ · {r['min_eok']:g}억↑ · {scope}"] + exp
    if first:
        out.append(f"<b>첫날 {len(first)}</b>")
        out += [f"• {_surge_item(x)}" for x in first[:SURGE_FIRST]]
        if len(first) > SURGE_FIRST:
            out.append(f"  <i>외 {len(first) - SURGE_FIRST}종목 — 스캐너 주도 섹터</i>")
    if more:
        out.append(f"<b>이어짐 {len(more)}</b>")
        out += [f"• {_surge_item(x)} · {x['nth']}번째" for x in more[:SURGE_MORE]]
        if len(more) > SURGE_MORE:
            out.append(f"  <i>외 {len(more) - SURGE_MORE}종목</i>")
    return out + track_lines(s) + [""]


def track_lines(s):
    """v3.20 터진 뒤 추적 한 줄(스캐너 v5.456 surge_track) — 없으면 []. 판정 묶음 = 등록 뒤 첫날 사건(만기일 제외)."""
    t = s.get("surge_track")
    if not t:
        return []
    g = t["first_fwd"]

    def one(lbl, st):
        return f"{lbl} {st['n']}건 시장 대비 {st['x_med']:+g}%p · 플러스 {st['x_pos_pct']:g}%" if st["n"] else f"{lbl} 아직 0건"
    tail = "" if t.get("ready") else f" · {t['review_min']}건 전엔 결론 없음"
    return [f"<i>📒 추적(첫날 {g['events']}건): {one('5일 뒤', g['5'])} / {one('10일 뒤', g['10'])}{tail}</i>"]


def expiry_line(p):
    """v3.20 오늘이 옵션 만기일이면 아침 메시지 맨 위에 한 줄(스캐너 /api/sector-flow expiry_today)."""
    k = p.get("expiry_today")
    return [f"📅 <b>오늘({(p.get('today') or '')[5:]})은 {k}</b> — 장 막판 수급·거래량이 튈 수 있어. 내일 아침 '수급 터진 종목'은 걸러서 봐", ""] if k else []


STEADY_SHOW = 6      # 아침 알림에 보이는 꾸준히 사는 종목 수


def _who(tag, x, days):
    n = x.get("n") or 0
    if n >= days:
        return f"{tag} {n}{'일+' if x.get('capped') else '일'} {eok(x['eok'])}"
    return f"{tag} {abs(n)}일째 순매도" if n <= -2 else None


def steady_lines(s):
    """v3.24 외국인·기관이 6일 이상 이어서 산 종목(스캐너 v5.459 steady) — 둘 다 이어 산 종목이 앞, 금액 큰 순. 반대쪽이 파는 중이면 같이 적는다."""
    rows, m = s.get("steady") or [], s.get("steady_meta") or {}
    if not rows:
        return []
    d = m.get("days", 6)
    out = [f"🔁 <b>꾸준히 사는 종목</b> ({d}일 이상 연속) · 외국인 {m.get('foreign', 0)} · 기관 {m.get('organ', 0)} · 둘 다 {m.get('both', 0)}"]
    for x in rows[:STEADY_SHOW]:
        parts = [y for y in (_who("외", x["foreign"], d), _who("기", x["organ"], d)) if y]
        out.append(f"• {'★ ' if x.get('both') else ''}<a href=\"{stock_url(x['ticker'])}\">{x['name']}</a> " + " · ".join(parts))
    return out + [""]


def board_text(p, url=None):
    s = p.get("snapshot")
    if not s:
        return "📊 섹터 수급 판이 아직 없어 — 거래일 장 마감 뒤 외국인·기관 값이 나오면 처음 만들어져."
    bs = [b for b in s.get("baskets") or [] if b.get("n_ok")]
    good = [b["name"] for b in bs if b.get("good")]
    out = expiry_line(p) + surge_lines(s) + steady_lines(s) + [f"📊 <b>섹터 수급</b> · {s['day'][5:]} 종가까지 (외국인+기관 순매수, 5일)", "",
           f"✅ 양호(5·20일 둘 다 +) {len(good)}개: {', '.join(good) if good else '없음'}", "",
           f"<b>들어오는 쪽</b> 상위 {TOP}"]
    out += [_line(i + 1, b) for i, b in enumerate(bs[:TOP])]
    out += ["", f"<b>빠지는 쪽</b> 하위 {BOTTOM}"]
    out += [_line(len(bs) - BOTTOM + i + 1, b, "sell") for i, b in enumerate(bs[-BOTTOM:])]
    miss = [b["name"] for b in s.get("baskets") or [] if not b.get("n_ok")]
    tail = "<i>🔥 = 외국인·기관 순매수가 그 종목 평소(앞 거래일 평균)보다 크게 들어온 날, 첫날 = 최근 10거래일 안 처음 · ▲ 그 섹터에서 외국인+기관이 5일간 가장 많이 산 종목 · ▼ 가장 많이 판 종목 · 🤝 둘 다 순매수 · 여러 섹터에 걸친 종목은 본업 섹터에 한 번만 셈 · 표시 전용 · 측정 전 · 합계는 시총 큰 종목이 좌우해"
    tail += f" · ⚠ 못 받은 섹터: {', '.join(miss)}" if miss else ""
    out += ["", tail + "</i>" + (f"\n{url}/leaders" if url else "")]
    return "\n".join(out)


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/sector-flow", timeout=60, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        return board_text(fetch(get), _cfg["url"])
    except Exception as e:
        return f"📊 섹터 수급 조회 실패: {e}"


def check(send, get=requests.get, state=None, now=None):
    """아침 창에서, 아직 안 보낸 판이면 한 번 보낸다. 반환 = 보낸 판 날짜 또는 None."""
    if not window_open(now):
        return None
    p = fetch(get)
    s = p.get("snapshot")
    st = state if state is not None else _load()
    if not s or st.get("last_sent") == s["day"]:
        print(f"[수급] 보낼 것 없음(판 {s and s['day']} · 보낸 판 {st.get('last_sent')})", flush=True)
        return None
    send(board_text(p, _cfg["url"]))
    st["last_sent"] = s["day"]
    if state is None:
        _save(st)
    return s["day"]


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[수급] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
