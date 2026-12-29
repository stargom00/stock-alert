"""오늘 할 일 알림 — v2.60 매일 훈련 알림, v3.44부터 스캐너 홈과 같은 목록(스캐너 routine.py, GET /api/routine). 여기는 보내기만 한다.

사용자 2026-12-27 "내가 해야할일들을 정리가 안되서 자꾸 놓치는거야 … 공부도 넣었어? … 체크리스트처럼 내가 꾸준히 할수잇는 시스템을 만들어야돼".
v3.47: 하루 한 번 긴 목록 대신, 그때 할 묶음만 그 시각에 보낸다 — 아침 08:00 · 공부 11:00 · 장 끝나고 15:40 · 17:30엔 남은 것이 있을 때만.
다 한 묶음과 없는 묶음(쉬는 날의 아침·장 끝나고)은 안 보낸다. 시각은 전부 한국 시간.
텔레그램: `할일` 지금 전체 목록 · `훈련시간` 시각 보기 · `훈련시간 공부 13:00` 바꾸기 · `훈련끄기`/`훈련켜기`.
상태: DATA_DIR/training.json {v, on, at: {묶음: 시각}, last: {묶음: 날짜}}.
"""
import html
import json
import os
from datetime import datetime

import pytz
import requests

KST = pytz.timezone("Asia/Seoul")
SLOTS = {"pre": ("아침", "08:00"), "study": ("공부", "11:00"), "post": ("마감", "15:40"), "late": ("남은것", "17:30")}
V = 4                    # 그 전 판(하루 한 번 hm/tz)은 on만 이어받는다
WINDOW_MIN = 60          # 봇이 잠깐 꺼져 있어도 이 시간 안이면 보낸다
_cfg = {"url": None, "headers": None}


def _path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "training.json")


def load(path=None):
    try:
        with open(path or _path(), encoding="utf-8") as f:
            c = json.load(f)
    except (OSError, ValueError):
        c = {}
    old = c if c.get("v") == V else {}
    return {"v": V, "on": c.get("on", True), "at": {k: (old.get("at") or {}).get(k, hm) for k, (_, hm) in SLOTS.items()}, "last": dict(old.get("last") or {})}


def save(cfg, path=None):
    p = path or _path()
    with open(p + ".tmp", "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False)
    os.replace(p + ".tmp", p)


def fetch(get=None):
    j = (get or requests.get)(f"{_cfg['url']}/api/routine", headers=_cfg["headers"] or {}, timeout=30).json()
    if not j.get("ok"):
        raise RuntimeError(j.get("error") or "응답 오류")
    return j


def _row(t):
    mark = "✅" if t["done"] else "⬜"
    n = f" {t.get('got') or 0}/{t['need']}" if t.get("need", 1) > 1 and not t["done"] else ""
    return f"{mark} <a href=\"{_cfg['url']}{html.escape(t['href'])}\">{html.escape(t['short'])}</a>{n}"


def _course(j):
    c = j.get("course")
    if not c:
        return []
    out = [f"📖 {c['n']}. {html.escape(c['title'])}"] if c.get("n") else []
    return out + ([f"⚠️ 밀린 수업 {len(c['late'])}개"] if c.get("late") else [])


def _coach(j):
    """v3.51 스캐너 v5.541 코치 한 줄 — 아침 묶음과 `할일`에만(하루 한 번)."""
    c = j.get("coach") or {}
    out = [f"{icon} {name}: <b>{html.escape(x['name'])}</b> ({html.escape(x['say'])})" for icon, name, x in (("🔁", "오늘 챙길 것", c.get("focus")), ("👏", "잘하는 것", c.get("praise"))) if x]
    if c.get("focus"):
        out.insert(1, f"   {html.escape(c['focus']['tip'])}")
    return [""] + out if out else []


def message(slot, j):
    """그 시각에 보낼 글, 보낼 것이 없으면 None. slot = pre|study|post|late|all. 순수 함수."""
    s = j["score"]
    head = lambda icon, t: f"{icon} <b>{t}</b>  {s['done']}/{s['total']}"      # noqa: E731
    if slot == "all":
        out = [head("📚", "오늘 할 일")]
        for b in j["blocks"]:
            out += [f"\n<b>{html.escape(b['title'])}</b> {b['when']}"] + [_row(t) for t in b["tasks"]]
        return "\n".join(out + [""] + _course(j) + _coach(j)).rstrip()
    if slot == "late":
        left = [t for b in j["blocks"] for t in b["tasks"] if not t["done"]]
        return "\n".join([head("🔔", f"아직 남은 것 {len(left)}개")] + [_row(t) for t in left]) if left else None
    b = next((b for b in j["blocks"] if b["key"] == slot), None)
    if not b or all(t["done"] for t in b["tasks"]):
        return None
    out = [head({"pre": "🌅", "study": "📚", "post": "🌇"}[slot], html.escape(b["title"]))] + [_row(t) for t in b["tasks"]]
    return "\n".join(out + (_course(j) if slot == "study" else _coach(j) if slot == "pre" else []))


def due(now_utc, cfg):
    """지금 보낼 묶음들. 순수 함수."""
    if not cfg["on"]:
        return []
    k = now_utc.astimezone(KST)
    cur, out = k.hour * 60 + k.minute, []
    for slot, hm in cfg["at"].items():
        h, m = map(int, hm.split(":"))
        if h * 60 + m <= cur < h * 60 + m + WINDOW_MIN and cfg["last"].get(slot) != str(k.date()):
            out.append(slot)
    return out


def check(send, now_utc=None, path=None, get=None):
    now = now_utc or datetime.now(pytz.utc)
    cfg = load(path)
    slots, n = due(now, cfg), 0
    if not slots:
        return 0
    for x in slots:
        cfg["last"][x] = str(now.astimezone(KST).date())
    save(cfg, path)                      # 먼저 기록 — 발송 예외로 같은 날 반복 발송되지 않게
    try:
        j = fetch(get)
    except Exception as e:
        print(f"[훈련] 할 일 못 받음: {type(e).__name__}: {e}", flush=True)
        send(f"📚 오늘 할 일을 못 받았어. 홈에서 봐 줘: {_cfg['url']}/hub")
        return 1
    for x in slots:
        m = message(x, j)
        print(f"[훈련] {x} {'발송' if m else '보낼 것 없음'}", flush=True)
        if m:
            send(m)
            n += 1
    return n


def handle(text, path=None, get=None):
    """텔레그램 명령 → 답장 문자열, 해당 없으면 None."""
    parts = text.split()
    if not parts:
        return None
    if parts[0] in ("훈련", "할일") and len(parts) == 1 or text.strip() in ("할 일", "오늘 할 일"):
        try:
            return message("all", fetch(get))
        except Exception as e:
            print(f"[훈련] 할 일 못 받음: {type(e).__name__}: {e}", flush=True)
            return f"📚 오늘 할 일을 못 받았어. 홈에서 봐 줘: {_cfg['url']}/hub"
    cfg = load(path)
    if parts[0] in ("훈련끄기", "훈련켜기") and len(parts) == 1:
        cfg["on"] = parts[0] == "훈련켜기"
        save(cfg, path)
        return f"📚 오늘 할 일 알림 {'켬' if cfg['on'] else '끔'}"
    if parts[0] == "훈련시간":
        names = {nm: k for k, (nm, _) in SLOTS.items()}
        if len(parts) == 3 and parts[1] in names:
            try:
                h, m = map(int, parts[2].split(":"))
                assert 0 <= h < 24 and 0 <= m < 60
            except (ValueError, AssertionError):
                return "형식: <code>훈련시간 공부 13:00</code> (한국 시간)"
            k = names[parts[1]]
            cfg["at"][k] = f"{h:02d}:{m:02d}"
            cfg["last"].pop(k, None)     # 바꾼 시각이 오늘 아직 안 지났으면 오늘도 받는다
            save(cfg, path)
        return ("📚 할 일 알림 " + ("켜짐" if cfg["on"] else "꺼짐") + " (한국 시간)\n" + "\n".join(f"{nm} {cfg['at'][k]}" for nm, k in names.items())
                + "\n바꾸기: <code>훈련시간 공부 13:00</code>")
    return None


def register(sched, send, scanner_url=None, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = (scanner_url or "").rstrip("/"), scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[훈련] 오류: {e}")
    sched.every(1).minutes.do(run)
