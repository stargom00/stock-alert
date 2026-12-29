"""v3.39 보유 종목 손절·R 알림의 판정과 문구 + 주간 리포트 문구(순수 함수).
보유 = 스캐너 v5.512 GET /api/watch/positions(매매일지 /diary의 아직 안 판 기록) — 사용자 2026-12-25 "응. 예전 추추일지는 이제 안써."
- 손절: 장중에 손절가 이하. 같은 손절가는 하루 한 번(사용자는 종가로 판단 — 닿았다가 회복한 뒤 다른 날 또 닿으면 다시 알려야 한다).
- R: 처음 적은 손절(stop0)과 평균 매수가의 차이가 1R. 손절을 올려도 기준이 안 바뀐다. stop0이 매수가 위거나 없으면 R은 안 센다."""


def r_of(p, price):
    e, s = p.get("entry"), p.get("stop0") or p.get("stop")
    return (price - e) / (e - s) if e and s and s < e else None


def due(p, price, fired, today):
    """지금 보낼 알림 한 가지 (기록 열쇠, 종류) 또는 None. fired = 이미 보낸 열쇠 집합."""
    stop, r = p.get("stop"), r_of(p, price)
    if stop and price <= stop:
        k = f"stop:{stop:g}:{today}"
        return None if k in fired else (k, "stop")
    t = p.get("target")                       # v3.52 일지(스캐너 v5.542)에 적은 파는 가격 — 한 가격에 한 번
    if t and price >= t and f"target:{t:g}" not in fired:
        return f"target:{t:g}", "target"
    if r is None or r < 2:
        return None
    if "2R" not in fired:
        return "2R", "2R"
    k = f"{int(r)}R"
    return (k, "more") if r >= 3 and k not in fired else None


def text(kind, p, price, fmt):
    e, r = p["entry"], r_of(p, price)
    pct = f"{(price / e - 1) * 100:+.1f}%"
    rt = f" · {r:+.1f}R" if r is not None else ""
    head = f"종목: <b>{p['name']}</b>\n지금 <b>{fmt(price)}</b> · 평균 매수가 {fmt(e)} ({pct}{rt})"
    if kind == "stop":
        return (f"🛑 <b>손절 자리에 닿음</b>\n\n{head}\n일지에 적은 손절 {fmt(p['stop'])}\n\n"
                "종가로 팔기로 했다면 장 마감 때 이 가격 아래인지 한 번 더 보기.\n팔았으면 일지에 적기 — 그러면 알림이 멈춰요.")
    if kind == "target":
        return (f"🎯 <b>파는 가격에 닿음</b>\n\n{head}\n일지에 적은 파는 가격 {fmt(p['target'])}\n\n"
                "① 절반 팔기 ② 남은 물량 손절 올리기\n팔았으면 일지에 적기.")
    first = p.get("stop0") or p.get("stop")
    if kind == "2R":
        return (f"💰 <b>+2R 도달</b> — 처음 잡은 손절폭의 2배\n\n{head}\n처음 손절 {fmt(first)} · 지금 손절 {fmt(p['stop']) if p.get('stop') else '없음'}\n\n"
                "① 절반 팔기 ② 남은 물량 손절을 매수가로 올리기\n팔거나 손절을 옮겼으면 일지에 적기.")
    return f"🏔 <b>+{int(r)}R</b> — 계속 가는 중\n\n{head}\n지금 손절 {fmt(p['stop']) if p.get('stop') else '없음'}"


def week_range(today):
    """일요일에 부르면 바로 앞 월요일~토요일. (v3.38까지는 한 주 더 앞 월요일부터라 두 주치를 셌다.)"""
    from datetime import timedelta
    mon = today - timedelta(days=today.weekday())
    return mon.strftime("%Y-%m-%d"), (mon + timedelta(days=5)).strftime("%Y-%m-%d")


def _money(v, mkt):
    s = "+" if v > 0 else "−" if v < 0 else ""
    return f"{s}{abs(v):,.0f}원" if mkt == "KR" else f"{s}${abs(v):,.2f}"


def week_text(w, diary_url):
    out = ["📊 <b>주간 리포트</b>", f"{w['start']} ~ {w['end']}", ""]
    if w["n"]:
        out += [f"판 종목 {w['n']}개 (번 것 {w['wins']} · 잃은 것 {w['losses']})",
                "번 돈 <b>" + " · ".join(_money(w["pnl"][m], m) for m in ("KR", "US") if m in w["pnl"]) + "</b>"]
        out += [f"• {r['name']} {_money(r['pnl'], r['mkt'])} ({r['pct']:+.1f}%)" for r in sorted(w["rows"], key=lambda r: -r["pct"])[:10]]
    else:
        out.append("이번 주에 판 종목이 없어요.")
    if w["impulse"]:
        out.append(f"⚠️ '충동'으로 산 것 {w['impulse']}번")
    h = w["hold"]
    out += ["", f"지금 보유 {len(h)}개" + (f": {', '.join(h[:8])}" if h else ""), f'<a href="{diary_url}">일지 열기</a> · 수수료·세금은 안 뺀 금액']
    return "\n".join(out)
