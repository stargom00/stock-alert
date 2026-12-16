"""v3.14 새로 뜬 테마 알림 — 스캐너 v5.451 GET /api/theme-money 의 ignite.
v3.15 몇 번째 신호인지(스캐너 v5.452 nth) — 사용자 2026-12-15 "첫 신호는 첫신호라고 알려줘 … 각 몇번째인지알려주면 좋을듯":
  줄마다 🥇 첫 신호 / n번째 신호(첫 신호 날짜)를 붙이고, 이어지는 신호(2번째 이상)도 장중에 하루 최대 MORE_CAP개 알린다.
사용자 2026-12-15 "초반에 12월 3일 이때 내가 알아야돼. 방법찾아봐" → "응. 알림은 봇으로도 보내주고, 홈에 만든 테마 페이지에서도 확인할 수 잇게해줘"
- 장중(평일 09:10~15:30 KST, 5분마다): 그 시각까지 쌓인 거래대금으로 새로 뜬 테마가 생기면 바로 보낸다(잠정). 하루 최대 DAY_CAP개, 테마당 한 번.
- 장 마감 뒤(20:20~21:30): 스캐너의 오늘 기록이 생기면 확정 정리를 한 번 — 종가로 확정된 테마 + 장중에 떴다가 빠진 테마.
  둘 다 없으면 보내지 않는다(로그만). 21:30까지 오늘 기록이 없으면 사유를 한 번 보낸다(침묵 = 성공으로 읽히지 않게).
- 판정은 전부 스캐너 theme_money.ignite(쏠림 3배 · 가운데 +3% · 300억 · 10거래일 만에 처음 = AI 어림값). 표시·알림 전용 · 측정 전.
"""
from __future__ import annotations

import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

from autolink import stock_url

ALIASES = ("새테마", "새로뜬테마", "새로 뜬 테마", "테마돈", "테마 돈")
KST = ZoneInfo("Asia/Seoul")
LIVE_FROM, LIVE_TO = (9, 10), (15, 30)
SUM_FROM, SUM_GIVE_UP = (20, 20), (21, 30)
DAY_CAP, MORE_CAP, SUM_CAP = 3, 3, 8
_cfg = {"url": None, "headers": None}


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "theme_ignite_alert_state.json")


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


def eok(v):
    return f"{v / 10000:.1f}조" if v >= 10000 else f"{v:,.0f}억"


def tail(rule):
    return (f"<i>신호 = 쏠림(그날 거래대금 ÷ 20일 평균) {rule['ign_mult']:g}배↑ · 구성 종목 가운데 등락 +{rule['ign_chg']:g}%↑ · "
            f"{rule['ign_min_eok']:g}억↑인 날 · 첫 신호 = {rule['ign_quiet']}거래일 만에 처음, n번째 = 그 뒤로 안 끊기고 이어진 강한 날 · 거래량은 관심의 크기만 — 방향은 종가와 캔들 위치 · "
            f"임시로 정한 값 · 측정 전</i>")


def nth_tag(i):
    n = i.get("nth") or 1
    if n == 1:
        return "🥇 <b>첫 신호</b>"
    since = f" · 첫 신호 {i['since'][5:]}" if i.get("since") else ""
    return f"🔁 <b>{n}번째{' 이상' if i.get('nth_open') else ''} 신호</b>{since}"


def item_lines(i):
    also = f" <i>(같이: {', '.join(i['also'][:3])}{' 외 ' + str(len(i['also']) - 3) if len(i['also']) > 3 else ''})</i>" if i.get("also") else ""
    top = " · ".join(f"<a href=\"{stock_url(t['ticker'])}\">{t['name']}</a>{'' if t.get('chg') is None else f' {t['chg']:+.1f}%'}" for t in i.get("top") or [])
    return [f"{nth_tag(i)} — <b>{i['name']}</b> {i['mult']:.1f}배 · {eok(i['value_eok'])} · 가운데 {i['chg_med']:+.1f}%{also}"] + money_line(i) + ([f"   {top}"] if top else [])


def money_line(i):
    """v3.23 들어온 돈(스캐너 v5.458) — 첫 신호: 평소보다 더 들어온 돈 · 1위 종목 비중. 이어지는 신호: 첫날 대비 유지 · 누적 · 대장 바뀜."""
    if i.get("excess_eok") is None:
        return []
    parts = [f"들어온 돈 +{eok(i['excess_eok'])}"]
    if i.get("top1_pct") is not None:
        parts.append(f"1위 종목 {i['top1_pct']}%")
    if i.get("keep_pct") is not None:
        parts.append(f"첫날의 {i['keep_pct']}%")
    if i.get("cum_excess_eok") is not None:
        parts.append(f"누적 +{eok(i['cum_excess_eok'])}")
    if i.get("leader_fade"):                              # v3.24 대장이 오르는데 거래대금은 이 흐름 최고의 절반 아래(스캐너 v5.459)
        parts.append(f"⚠ 대장 거래대금 최고의 {i['leader_keep_pct']}%")
    if i.get("leader_changed"):
        parts.append(f"대장 바뀜({i.get('first_leader')} →)")
    return ["   💵 " + " · ".join(parts)]


def live_text(day, items, rule):
    out = [f"🔥 <b>테마 신호</b> · {day[5:]} 장중(잠정)"]
    for i in items:
        out += item_lines(i)
    return "\n".join(out + [tail(rule)])


def update_lines(ups):
    """v3.22 내 바구니에 자동으로 넣은 종목(스캐너 v5.457 basket_updates) — 그날 것만."""
    out = []
    for u in ups or []:
        if u.get("added"):
            out.append(f"🆕 <b>{u['name']}</b> 바구니에 추가: " + " · ".join(
                f"<a href=\"{stock_url(m['ticker'])}\">{m['name']}</a> <i>({m['theme']})</i>" for m in u["added"]))
        elif u.get("skipped"):
            out.append(f"⚠️ <b>{u['name']}</b> 바구니에 못 넣음 — {u['skipped']}: {', '.join(m['name'] for m in u.get('wanted') or [])}")
    return out


def summary_text(day, items, dropped, rule, ups=None):
    n1 = sum(1 for i in items if (i.get("nth") or 1) == 1)
    out = [f"🔥 <b>테마 신호 — 종가 확정</b> · {day[5:]} · 첫 신호 {n1}개 · 이어지는 신호 {len(items) - n1}개"]
    for i in items[:SUM_CAP]:
        out += item_lines(i)
    if len(items) > SUM_CAP:
        out.append(f"<i>외 {len(items) - SUM_CAP}개 — 스캐너 💸 테마 돈</i>")
    if dropped:
        out.append(f"✖️ 장중에 떴다가 종가엔 빠짐: {', '.join(dropped)}")
    return "\n".join(out + update_lines(ups) + [tail(rule)])


def fetch(get=requests.get):
    p = get(f"{_cfg['url']}/api/theme-money", timeout=90, headers=_cfg["headers"]).json()
    if not p.get("ok"):
        raise RuntimeError(p.get("error") or "응답 오류")
    return p


def on_demand(get=requests.get):
    try:
        p = fetch(get)
    except Exception as e:
        return f"🔥 새로 뜬 테마 조회 실패: {e}"
    out = []
    now = p.get("now") or {}
    if now.get("ignite") and now.get("date") and now["date"] != (p.get("wide") or {}).get("last"):
        out.append(live_text(now["date"], now["ignite"], p["rule"]))
    rec = (p.get("ignite") or {}).get("recent") or []
    if rec:
        lines = ["🔥 <b>테마 신호 — 최근</b>"]
        for d in rec[:5]:
            lines.append(f"<b>{d['day'][5:]}</b> " + " · ".join(f"{i['name']} {i['mult']:.1f}배({'첫' if (i.get('nth') or 1) == 1 else str(i['nth']) + '번째'})" for i in d["items"][:6]) + (f" 외 {len(d['items']) - 6}" if len(d["items"]) > 6 else ""))
        out.append("\n".join(lines))
    if not out:
        w = p.get("wide") or {}
        return f"🔥 최근 20일 안에 새로 뜬 테마 없음 (네이버 테마 기록 {w.get('n_days', 0)}일{' · 실패: ' + w['error'] if w.get('error') else ''})"
    return "\n\n".join(out)


def check(send, get=requests.get, state=None, now=None):
    """반환 = 보낸 메시지 수."""
    k = (now or datetime.now(ZoneInfo("UTC"))).astimezone(KST)
    hm = (k.hour, k.minute)
    live = LIVE_FROM <= hm <= LIVE_TO
    summ = SUM_FROM <= hm <= (SUM_GIVE_UP[0], SUM_GIVE_UP[1] + 5)
    if k.weekday() >= 5 or not (live or summ):
        return 0
    today = k.strftime("%Y-%m-%d")
    st = state if state is not None else _load()
    if st.get("day") != today:
        st.clear()
        st.update(day=today, sent={}, more={}, summary=False)
    if summ and st.get("summary"):
        return 0
    st.setdefault("more", {})
    if live and len(st["sent"]) >= DAY_CAP and len(st["more"]) >= MORE_CAP:
        return 0
    p = fetch(get)
    n = 0
    if live:
        nw = p.get("now") or {}
        if nw.get("date") != today:                    # 휴장일이거나 시세가 아직 어제 것
            return 0
        sig = [i for i in nw.get("ignite") or [] if i["id"] not in st["sent"] and i["id"] not in st["more"]]
        new = [i for i in sig if (i.get("nth") or 1) == 1][:max(0, DAY_CAP - len(st["sent"]))]
        more = [i for i in sig if (i.get("nth") or 1) > 1][:max(0, MORE_CAP - len(st["more"]))]
        if new or more:
            send(live_text(today, new + more, p["rule"]))
            for i in new:
                st["sent"][i["id"]] = i["name"]
            for i in more:
                st["more"][i["id"]] = i["name"]
            n = 1
    else:
        w = p.get("wide") or {}
        if w.get("last") == today and p.get("days") and p["days"][-1] == today:
            items = next((d["items"] for d in (p.get("ignite") or {}).get("recent") or [] if d["day"] == today), [])
            ok = {i["id"] for i in items} | {x for i in items for x in i.get("also") or []}
            dropped = [name for tid, name in {**st["sent"], **st["more"]}.items() if tid not in ok and name not in ok]
            ups = [u for u in p.get("basket_updates") or [] if u.get("date") == today]
            if items or dropped or ups:
                send(summary_text(today, items, dropped, p["rule"], ups))
                n = 1
            else:
                print(f"[새테마] {today} 종가 확정 — 새로 뜬 테마 0개(보내지 않음)", flush=True)
            st["summary"] = True
        elif hm >= SUM_GIVE_UP:
            nw = p.get("now") or {}
            if nw.get("date") == today:                # 오늘 장이 열렸는데 기록이 없다
                send(f"🔥 {today[5:]} 새로 뜬 테마 — 종가 기록이 아직 없어 (네이버 테마 마지막 {w.get('last')} · 내 바구니 마지막 {(p.get('days') or [None])[-1]}"
                     f"{' · ' + w['error'] if w.get('error') else ''}{' · 만드는 중' if w.get('running') else ''})")
                n = 1
            else:
                print(f"[새테마] {today} 시세 날짜 {nw.get('date')} — 휴장일로 봄(보내지 않음)", flush=True)
            st["summary"] = True
        else:
            return 0
    if state is None:
        _save(st)
    return n


def register(sched, send, scanner_url, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = scanner_url, scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[새테마] 확인 오류: {e}", flush=True)
    sched.every(5).minutes.do(run)
