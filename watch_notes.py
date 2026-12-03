"""v3.00 관찰 종목 기록 — 종목명 + 메모를 텔레그램으로 적어 두고, 매일 07:00 KST에 목록을 받는다.
사용자 2026-12-01 "내가 매일 관찰종목을 기록하고싶어. 매일 아침(한국시간으로) 7시에 관찰종목을 알림으로 보내줘. 종목명이랑 메모를 기록할 수있게".

명령(여러 줄 가능):
- `관찰종목 바이넥스 20일선 눌림 대기` — 추가. 이미 있으면 메모를 바꾼다(처음 적은 날·그날 가격은 그대로).
- `관찰종목` 또는 `관찰목록` — 지금 목록.
- `관찰종목삭제 바이넥스` 또는 `관찰종목삭제 2` — 이름·코드·목록 번호로 지운다.
첫 단어 = 종목(한글 이름·6자리 코드·US 티커), 나머지 = 메모(없어도 됨).
"관찰"만 쓰는 이름은 스캐너 일지의 관찰 분류와 헷갈려서 "관찰종목"으로 했다.
매일 아침 목록: 종목마다 전 거래일 등락 · 적은 날 이후 등락 · 메모. 비어 있으면 적는 법만 짧게.
상태: DATA_DIR/watch_notes.json. 표시 전용 — 매매 신호 아님.
v3.02(2026-12-03 사용자 "서로 연결되는게 있는지 보고 연결할 수 있는 방법도 찾아봐" → "한꺼번에 다 바꿔"): 목록 저장을 스캐너
/api/watch-list 하나로 옮겼다 — 스캐너 종목 페이지 "+ 관찰"과 같은 목록. configure()가 불리면 원격, 아니면(테스트) 로컬 파일.
처음 원격으로 켜질 때 로컬 파일에 남은 항목을 한 번 올리고 파일을 .migrated로 바꾼다. 원격을 못 읽으면 조용히 빈 목록이 아니라 오류를 보여 준다.
"""
from __future__ import annotations

import html
import json
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
LIST_ALIASES = ("관찰종목", "관찰목록", "관찰 종목", "관찰 목록")
ADD = ("관찰종목", "관찰 종목")
DEL = ("관찰종목삭제", "관찰종목 삭제", "관찰 종목 삭제")
SEND_AT = "07:00"
_CODE = re.compile(r"^(\d[0-9A-Z]{5})(\.K[SQ])?$")
_US = re.compile(r"^[A-Z][A-Z.\-]{0,6}$")


_REMOTE = {"url": None, "headers": {}, "get": None, "post": None}


def configure(url, headers=None, get=None, post=None):
    """스캐너 관찰 목록을 저장소로 쓴다(main.py가 부름). url 없으면 로컬 파일 그대로."""
    _REMOTE.update(url=(url or "").rstrip("/") or None, headers=headers or {}, get=get, post=post)


def _rq():
    import requests
    return _REMOTE["get"] or requests.get, _REMOTE["post"] or requests.post


def _remote_items():
    g, _ = _rq()
    j = g(f"{_REMOTE['url']}/api/watch-list", headers=_REMOTE["headers"], timeout=20).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "ok 아님")
    return j["items"]


def _remote_post(op, body):
    _, p = _rq()
    j = p(f"{_REMOTE['url']}/api/watch-list/{op}", json=body, headers=_REMOTE["headers"], timeout=20).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "ok 아님")
    return j


def migrate_local(path=None):
    """원격이 켜졌는데 로컬 파일에 항목이 남아 있으면 한 번 올리고 파일 이름을 바꾼다. 올린 수를 돌려준다."""
    path = path or state_path()
    if not _REMOTE["url"] or not os.path.exists(path):
        return 0
    items = load_state(path)["items"]
    for it in items:
        _remote_post("upsert", {k: it.get(k) for k in ("ticker", "name", "memo", "added", "price_at_add")} | {"source": "bot"})
    os.replace(path, path + ".migrated")
    print(f"[관찰종목] 로컬 {len(items)}개를 스캐너 목록으로 옮김", flush=True)
    return len(items)


def state_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "watch_notes.json")


def load_state(path=None):
    if path is None and _REMOTE["url"]:
        try:
            return {"items": _remote_items()}
        except Exception as e:
            print(f"[관찰종목] 스캐너 목록 읽기 실패: {e}", flush=True)
            return {"items": [], "error": f"스캐너 관찰 목록을 못 읽었어: {e}"}
    try:
        with open(path or state_path(), encoding="utf-8") as f:
            st = json.load(f)
        return st if isinstance(st, dict) and isinstance(st.get("items"), list) else {"items": []}
    except (OSError, ValueError):
        return {"items": []}


def save_state(st, path=None):
    path = path or state_path()
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False)
    os.replace(tmp, path)


def to_ticker(word, resolve, name_search=None):
    """종목 단어 → 티커(KR 6자리 / US 대문자) 또는 None."""
    t = (resolve(word) or word).strip().upper()
    m = _CODE.match(t)
    if m:
        return m.group(1)
    if re.search(r"[가-힣]", word) and name_search:
        code = (name_search(word) or "").upper()
        m = _CODE.match(code)
        return m.group(1) if m else None
    return t if _US.match(t) else None


def _link(it):
    t = it["ticker"]
    sym = "KRX:" + t if t[0].isdigit() else t
    return f'<a href="https://www.tradingview.com/chart/?symbol={sym}">{html.escape(it["name"])}</a>'


def _strip(line, aliases):
    for a in sorted(aliases, key=len, reverse=True):
        if line.startswith(a):
            return line[len(a):].strip()
    return line


def add_text(text, resolve, name_search, get_price, now=None, state=None, persist=True):
    now = now or datetime.now(KST)
    st = state if state is not None else load_state()
    if st.get("error"):
        return "⚠ " + html.escape(st["error"]) + " — 저장 안 함"
    out, changed = [], []
    for raw in text.splitlines():
        line = _strip(raw.strip(), ADD)
        if not line:
            continue
        word, _, memo = line.partition(" ")
        tk = to_ticker(word, resolve, name_search)
        if not tk:
            out.append(f"⚠ {html.escape(word)} — 종목을 못 찾았어. 이름이나 코드를 확인해 줘")
            continue
        memo = memo.strip()
        old = next((x for x in st["items"] if x["ticker"] == tk), None)
        if old:
            old["memo"], old["memo_at"] = memo, now.strftime("%Y-%m-%d")
            changed.append(old)
            out.append(f"✏️ {_link(old)} 메모 바꿈" + (f": {html.escape(memo)}" if memo else " (메모 비움)"))
            continue
        q = get_price(tk) or {}
        it = {"ticker": tk, "name": word if not _CODE.match(word.upper()) else (q.get("name") or tk), "memo": memo,
              "added": now.strftime("%Y-%m-%d"), "memo_at": now.strftime("%Y-%m-%d"), "price_at_add": q.get("price")}
        st["items"].append(it)
        changed.append(it)
        out.append(f"👀 {_link(it)} 추가" + (f": {html.escape(memo)}" if memo else ""))
    if persist and state is None:
        if _REMOTE["url"]:
            try:
                for it in changed:
                    _remote_post("upsert", {k: it.get(k) for k in ("ticker", "name", "memo", "price_at_add")} | {"source": "bot"})
            except Exception as e:
                return "⚠ 스캐너 목록에 저장 못 했어: " + html.escape(str(e))
        else:
            save_state(st)
    return "\n".join(out) or "형식: <code>관찰종목 이름 메모</code>"


def remove(arg, resolve, name_search, state=None, persist=True):
    st = state if state is not None else load_state()
    if st.get("error"):
        return "⚠ " + html.escape(st["error"])
    arg = arg.strip()
    if not arg:
        return "형식: <code>관찰종목삭제 이름</code> 또는 <code>관찰종목삭제 번호</code>"
    hit = None
    if arg.isdigit() and len(arg) < 4 and 1 <= int(arg) <= len(st["items"]):
        hit = st["items"][int(arg) - 1]
    else:
        tk = to_ticker(arg, resolve, name_search)
        hit = next((x for x in st["items"] if x["ticker"] == tk or x["name"] == arg), None)
    if not hit:
        return f"⚠ 목록에 {html.escape(arg)} 없음"
    st["items"].remove(hit)
    if persist and state is None:
        if _REMOTE["url"]:
            try:
                _remote_post("remove", {"ticker": hit["ticker"]})
            except Exception as e:
                return "⚠ 스캐너 목록에서 못 뺐어: " + html.escape(str(e))
        else:
            save_state(st)
    return f"🗑 {_link(hit)} 뺐어 · 남은 {len(st['items'])}개"


def _pct(x):
    return f"{x:+.1f}%"


def list_text(get_price, now=None, state=None, title="👀 <b>관찰 종목</b>"):
    now = now or datetime.now(KST)
    st = state if state is not None else load_state()
    if st.get("error"):
        return f"{title}\n⚠ " + html.escape(st["error"])
    items = st["items"]
    if not items:
        return (f"{title}\n아직 없어. 이렇게 적어 줘:\n<code>관찰종목 바이넥스 20일선 눌림 대기</code>\n"
                "지울 땐 <code>관찰종목삭제 바이넥스</code>")
    out = [f"{title} · {now.strftime('%m-%d')} · {len(items)}개", ""]
    for i, it in enumerate(items, 1):
        q = get_price(it["ticker"]) or {}
        px, chg = q.get("price"), q.get("change_pct")
        bits = []
        if chg is not None:
            bits.append(f"전일 {_pct(chg)}")
        if px and it.get("price_at_add"):
            bits.append(f"적은 뒤 {_pct((px / it['price_at_add'] - 1) * 100)}")
        bits.append(f"{(it.get('added') or '')[5:]}부터")
        out.append(f"{i}. {_link(it)} · " + " · ".join(bits))
        if it.get("memo"):
            out.append(f"   📝 {html.escape(it['memo'])}" + (f" <i>({it['memo_at'][5:]})</i>" if it.get("memo_at") and it["memo_at"] != it["added"] else ""))
    out += ["", "<i>추가·메모 바꾸기: 관찰종목 이름 메모 · 빼기: 관찰종목삭제 번호 · 스캐너 종목 페이지 + 관찰도 같은 목록</i>"]
    return "\n".join(out)


def register(sched, get_price, send):
    if _REMOTE["url"]:
        try:
            migrate_local()
        except Exception as e:
            print(f"[관찰종목] 로컬 목록 옮기기 실패(다음 시작 때 다시): {e}", flush=True)

    def run():
        try:
            send(list_text(get_price))
        except Exception as e:
            print(f"[관찰종목] 아침 목록 오류: {e}", flush=True)
    sched.every().day.at(SEND_AT, "Asia/Seoul").do(run)
