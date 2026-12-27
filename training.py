"""오늘 할 일 알림 — v2.60 매일 훈련 알림, v3.44부터 스캐너 홈과 같은 목록.

사용자 2026-11-13 "니가 나에게 알림을 보내고 내가 흩어져잇는걸 꺼내서 사용할수있는 시스템으로 바꿔줘" · 2026-12-27 "매일 스케쥴로 내가 뭘해야하는지
테스크를 만들어봐. 만들어놓은게 많아서 헷갈리고있어". 목록은 스캐너 v5.527 routine.py 한 곳(GET /api/routine) — 여기는 보내기만 한다.
시각은 한국 08:00이 기본(최근 7일 접속이 07~17시였다. 옛 기본 오클랜드 09:30은 한국 05:30이라 v3.44에서 한 번 옮긴다).
텔레그램: `훈련`·`할일` 다시 받기 · `훈련시간 08:00 한국` 시각 변경 · `훈련끄기`/`훈련켜기`.
상태: DATA_DIR/training.json {hm, tz, on, last, v}.
"""
import html
import json
import os
from datetime import datetime

import pytz
import requests

TZ_ALIAS = {"한국": "Asia/Seoul", "서울": "Asia/Seoul", "뉴질랜드": "Pacific/Auckland", "오클랜드": "Pacific/Auckland"}
DEFAULT = {"hm": "08:00", "tz": "Asia/Seoul", "on": True, "last": "", "v": 2}
OLD_DEFAULT = ("09:30", "Pacific/Auckland")
WINDOW_MIN = 60          # 봇이 잠깐 꺼져 있어도 이 시간 안이면 보낸다
WD = "월화수목금토일"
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
        if c.get("v") != 2 and (c.get("hm", OLD_DEFAULT[0]), c.get("tz", OLD_DEFAULT[1])) == OLD_DEFAULT:      # 직접 바꾼 시각은 그대로 둔다
            c = {**c, "hm": DEFAULT["hm"], "tz": DEFAULT["tz"]}
        return {**DEFAULT, **c, "v": 2}
    except (OSError, ValueError):
        return dict(DEFAULT)


def save(cfg, path=None):
    p = path or _path()
    with open(p + ".tmp", "w", encoding="utf-8") as f:
        json.dump(cfg, f, ensure_ascii=False)
    os.replace(p + ".tmp", p)


def message(local_dt, get=requests.get):
    """스캐너의 오늘 할 일 → 메시지. 못 받으면 그렇다고 말하고 홈 링크만."""
    url = _cfg["url"]
    head = f"📚 <b>오늘 할 일 · {WD[local_dt.weekday()]}요일</b>"
    try:
        j = get(f"{url}/api/routine", headers=_cfg["headers"] or {}, timeout=30).json()
        if not j.get("ok"):
            raise RuntimeError(j.get("error") or "응답 오류")
    except Exception as e:
        print(f"[훈련] 할 일 못 받음: {type(e).__name__}: {e}", flush=True)
        return f"{head}\n목록을 못 받았어. 홈에서 봐 줘: {url}/hub"
    s, out = j["score"], [head]
    out.append(f"{s['total'] - s['done']}개 · {s['min_left']}분" + (f" · 바쁘면 ⭐ {s['core']}개만" if s["core"] > 1 else "") if s["done"] < s["total"] else "다 했어 👏")
    for b in j["blocks"]:
        out.append(f"\n<b>{html.escape(b['title'])}</b> {html.escape(b['when'])}")
        for t in b["tasks"]:
            out.append(f"{'✅' if t['done'] else '⭐' if t['core'] else '▫️'} <a href=\"{url}{html.escape(t['href'])}\">{html.escape(t['title'])}</a> {t['min']}분")
    return "\n".join(out) + f"\n\n<a href=\"{url}/hub\">홈에서 체크하기</a> (적으면 저절로 체크돼)"


def due(now_utc, cfg):
    """보낼 때면 그 시간대의 현지 datetime, 아니면 None. 순수 함수."""
    if not cfg.get("on", True):
        return None
    local = now_utc.astimezone(pytz.timezone(cfg["tz"]))
    h, m = map(int, cfg["hm"].split(":"))
    cur, start = local.hour * 60 + local.minute, h * 60 + m
    if not (start <= cur < start + WINDOW_MIN) or cfg.get("last") == str(local.date()):
        return None
    return local


def check(send, now_utc=None, path=None):
    cfg = load(path)
    local = due(now_utc or datetime.now(pytz.utc), cfg)
    if local is None:
        return False
    cfg["last"] = str(local.date())
    save(cfg, path)                      # 먼저 기록 — 발송 예외로 같은 날 반복 발송되지 않게
    send(message(local))
    print(f"[훈련] {local.date()} {WD[local.weekday()]} 발송")
    return True


def handle(text, path=None, now_utc=None):
    """텔레그램 명령 → 답장 문자열, 해당 없으면 None."""
    parts = text.split()
    if not parts:
        return None
    cfg = load(path)
    if parts[0] in ("훈련", "할일") and len(parts) == 1 or text.strip() in ("할 일", "오늘 할 일"):
        return message((now_utc or datetime.now(pytz.utc)).astimezone(pytz.timezone(cfg["tz"])))
    if parts[0] in ("훈련끄기", "훈련켜기") and len(parts) == 1:
        cfg["on"] = parts[0] == "훈련켜기"
        save(cfg, path)
        return f"📚 매일 할 일 알림 {'켬' if cfg['on'] else '끔'} ({cfg['hm']} {cfg['tz']})"
    if parts[0] == "훈련시간":
        if len(parts) == 1:
            return f"📚 지금 설정: 매일 {cfg['hm']} ({cfg['tz']}) · {'켜짐' if cfg['on'] else '꺼짐'}\n바꾸기: <code>훈련시간 08:30</code> 또는 <code>훈련시간 10:00 뉴질랜드</code>"
        hm = parts[1].replace("시", ":00") if parts[1].endswith("시") else parts[1]
        try:
            h, m = map(int, hm.split(":"))
            assert 0 <= h < 24 and 0 <= m < 60
        except (ValueError, AssertionError):
            return "형식: <code>훈련시간 09:30</code> (뒤에 한국/뉴질랜드를 붙이면 시간대도 바뀜)"
        cfg["hm"] = f"{h:02d}:{m:02d}"
        if len(parts) >= 3:
            if parts[2] not in TZ_ALIAS:
                return "시간대는 한국 또는 뉴질랜드"
            cfg["tz"] = TZ_ALIAS[parts[2]]
        cfg["last"] = ""                 # 바꾼 시각이 오늘 아직 안 지났으면 오늘도 받는다
        save(cfg, path)
        return f"📚 매일 {cfg['hm']} ({cfg['tz']})에 오늘 할 일을 보낼게"
    return None


def register(sched, send, scanner_url=None, scanner_headers=None):
    _cfg["url"], _cfg["headers"] = (scanner_url or "").rstrip("/"), scanner_headers

    def run():
        try:
            check(send)
        except Exception as e:
            print(f"[훈련] 오류: {e}")
    sched.every(1).minutes.do(run)
