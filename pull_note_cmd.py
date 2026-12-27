"""v3.43 눌림 판단 적기 — 사용자 2026-12-27 "내가 한줄은 어디서써?" → 텔레그램에서 바로 쓰는 안에 "응".
📐 섹터 눌림 알림을 보고 봇에 한 줄 보내면 스캐너 v5.526 /pulls에 저장된다. 저장·결과 계산은 전부 스캐너 — 여기는 명령만.

  판단 유니온 살만함 거래량 줄면서 눌림     적기(이유는 안 써도 됨) · 여러 줄이면 줄마다
  판단                                    지금 적을 종목 · 지금까지 결과
다시 적으면 새 것이 쓰인다(앞의 것도 기록에 남는다)."""
from __future__ import annotations

import html
import re

import requests

ALIASES = ("판단", "눌림판단", "눌림 판단")
FORMAT = "<code>판단 유니온 살만함 이유</code> 또는 <code>판단 유니온 아님 이유</code>"
NAMES = {"buy": "살 만함", "no": "아님"}
# 종목 이름에 빈칸이 있을 수 있어 처음 나오는 판단 낱말에서 자른다. "안 살래"가 "살래"로 읽히지 않게 아님 쪽을 먼저 본다.
_WORD = re.compile(r"\s(?:(?P<no>아님|아니다|아니야|안\s?살래|안\s?산다|안\s?사|패스|별로)|(?P<buy>살\s?만\s?함|살\s?만\s?해|살\s?만|살래|산다))(?=[\s,.]|$)[\s,.]*")


def is_command(text):
    return text in ALIASES or text.startswith(("판단 ", "눌림판단 ", "눌림 판단 ", "판단\n"))


def _strip(line):
    for a in sorted(ALIASES, key=len, reverse=True):
        if line == a or line.startswith(a + " "):
            return line[len(a):].strip()
    return line


def parse_line(line):
    """'유니온 살만함 거래량 줄면서' → ('유니온', 'buy', '거래량 줄면서') · 판단 낱말이 없으면 None."""
    m = _WORD.search(line)
    if not m or not line[:m.start()].strip():
        return None
    return line[:m.start()].strip(" ,"), "no" if m["no"] else "buy", line[m.end():].strip()


def _md(d):
    return f"{int(d[5:7])}/{int(d[8:10])}"


def add_text(text, url, headers, post=requests.post):
    out = []
    for raw in text.splitlines():
        line = _strip(raw.strip())
        if not line:
            continue
        g = parse_line(line)
        if not g:
            out.append(f"✖️ {html.escape(line)} — 저장 안 했어. 살만함인지 아님인지 넣어 줘\n   {FORMAT}")
            continue
        q, v, why = g
        try:
            send = lambda name, w: post(f"{url}/api/pull-notes/add", json={"q": name, "verdict": v, "why": w, "src": "bot"}, headers=headers, timeout=60).json()
            j = send(q, why)
            if not j.get("ok") and " " in q and "찾지 못했어" in str(j.get("error")):      # "유니온 거래량 줄어서 살만함" — 이유를 앞에 쓴 것
                first, rest = q.split(" ", 1)
                j = send(first, f"{rest} {why}".strip())
        except Exception as e:
            out.append(f"✖️ {html.escape(q)} — 저장됐는지 확인 못 했어: {html.escape(type(e).__name__)}. <code>판단</code>으로 봐 줘")
            continue
        if not j.get("ok"):
            out.append(f"✖️ {html.escape(q)} — 저장 안 됨: {html.escape(str(j.get('error') or '응답 오류'))}")
            continue
        n, e = j["note"], j.get("event")
        s = f"✅ <b>{html.escape(n['n'])}</b> {NAMES[n['verdict']]}" + (f" · {html.escape(n['why'])}" if n["why"] else " · 이유 없음")
        if j.get("counted"):
            s += f"\n   {_md(e['day'])} {e['lv']} 닿음 · 5거래일째와 20거래일째에 결과를 볼게"
        elif e:
            s += f"\n   {_md(e['day'])} {e['lv']} 닿음 · 연습이야. {_md(j['first'])} 종목부터 결과를 세"
        else:
            s += "\n   적어 뒀어. 지금 새로 닿은 종목이 아니라 결과 비교에는 안 들어가"
        out.append(s)
    return "\n".join(out) if out else f"형식: {FORMAT}"


def _res(x):
    return "아직 없음" if not x["n"] else f"{x['n']}건 평균 {x['ret']:+.1f}% (KODEX 200 대비 {x['ex']:+.1f}%p)"


def status_text(url, headers, get=requests.get):
    if not url:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    try:
        j = get(f"{url}/api/pull-notes", headers=headers, timeout=90).json()
        if not j.get("ok"):
            raise RuntimeError(j.get("error") or "응답 오류")
    except Exception as e:
        return f"눌림 판단을 못 받았어: {html.escape(str(e))}"
    t, s = j["today"], j["stats"]
    out = ["📝 <b>눌림 판단</b>"]
    if t.get("day"):
        op = j["now"][:16] < t["until"]
        out.append(f"{_md(t['day'])} 새로 닿은 {len(t['rows'])}종목" + (f" · {_md(t['until'])} 09:00까지 적기" if op else " · 마감"))
        for r in t["rows"][:15]:
            n = r.get("note")
            out.append(f"• {html.escape(r['n'])} {r['lv']} · 🏷 {html.escape(r['sector'])} · " + (f"<b>{NAMES[n['verdict']]}</b> {html.escape(n['why'])}" if n else "안 적음"))
    out.append(f"\n<b>지금까지</b> {s['events']}종목 · 판단 {s['judged']}건")
    if s["events"]:
        for k, lab in (("d5", "5일째"), ("d20", "20일째")):
            out.append(f"{lab} 전부 {_res(s[k]['all'])}")
            for v in ("buy", "no"):
                if s[k][v]["n"]:
                    out.append(f"   {NAMES[v]} {_res(s[k][v])}")
        if s["d20"]["all"]["n"] < s["need"]:
            out.append(f"<i>20일째 결과 {s['d20']['all']['n']}/{s['need']}건 · 아직 결론 없음</i>")
    out.append(f"적기 {FORMAT}\n<a href=\"{url}/pulls\">페이지에서 보기</a>")
    return "\n".join(out)


def handle(text, url, headers, post=requests.post, get=requests.get):
    if not url:
        return "스캐너 주소(SCANNER_URL)가 설정되지 않았어."
    return status_text(url, headers, get) if text.strip() in ALIASES else add_text(text, url, headers, post)
