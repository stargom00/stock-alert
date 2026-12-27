"""v3.44 오늘 할 일 — 스캐너 v5.527 /api/routine 모양(스캐너 test_routine.py가 같은 모양을 고정)."""
import json
from datetime import datetime

import pytz

import training as t

KST = pytz.timezone("Asia/Seoul")
T = lambda i, title, core=False, done=False: {"id": i, "title": title, "short": title[:3], "href": f"/{i}", "min": 5, "core": core, "done": done}      # noqa: E731
J = {"ok": True, "score": {"done": 1, "total": 3, "core": 2, "core_done": 0, "min_left": 10},
     "blocks": [{"title": "장 시작 전", "when": "8:00~9:00", "tasks": [T("cal", "섹터 <보기", done=True)]}, {"title": "장 끝나고", "when": "15:40~17:00", "tasks": [T("pick", "원픽", True), T("diary", "일지", True)]}]}


class R:
    def __init__(self, p):
        self.p = p

    def json(self):
        return self.p


def at(d, h, mi, tz=KST, mo=12):
    return tz.localize(datetime(2026, mo, d, h, mi)).astimezone(pytz.utc)


def setup_function(_):
    t._cfg.update(url="http://x", headers={})
    t.requests = type("Q", (), {"get": staticmethod(lambda *a, **k: R(J))})


def test_message_and_failure():
    k = at(28, 8, 0).astimezone(KST)
    m = t.message(k, lambda *a, **k: R(J))
    assert m.startswith("📚 <b>오늘 할 일 · 월요일</b>\n2개, 10분이면 끝\n") and "cal" not in m and m.endswith('1️⃣ <a href="http://x/pick">원픽</a>\n2️⃣ <a href="http://x/diary">일지</a>')
    assert "다 했어" in t.message(k, lambda *a, **k: R({**J, "blocks": [{"tasks": [T("pick", "원픽", True, True), T("cal", "섹터")]}]}))
    bad = t.message(k, lambda *a, **k: R({"ok": False, "error": "x"}))
    assert "못 받았어" in bad and "http://x/hub" in bad and "✅" not in bad


def test_due_window_and_migration(tmp_path, monkeypatch):
    monkeypatch.setattr(t.message, "__defaults__", (lambda *a, **k: R(J),))
    p, sent = str(tmp_path / "tr.json"), []
    json.dump({"hm": "09:30", "tz": "Pacific/Auckland", "on": True, "last": "2026-12-27"}, open(p, "w"))      # 지금 운영에 저장된 모양
    assert not t.check(sent.append, at(28, 5, 31), p) and not t.check(sent.append, at(28, 8, 1), p)          # 옛 시각(한국 05:30)엔 안 간다
    assert t.check(sent.append, at(28, 15, 41), p) and not t.check(sent.append, at(28, 15, 50), p) and len(sent) == 1
    assert json.load(open(p))["tz"] == "Asia/Seoul" and not t.check(sent.append, at(29, 16, 41), p)
    json.dump({"hm": "08:00", "tz": "Asia/Seoul", "on": True, "last": "", "v": 2}, open(p, "w"))
    assert t.load(p)["hm"] == "15:40"
    t.handle("훈련시간 08:00", p)
    assert t.load(p)["hm"] == "08:00"                                                                         # 새로 고른 08:00은 그대로
    json.dump({"hm": "10:00", "tz": "Asia/Seoul", "on": False}, open(p, "w"))
    assert t.load(p)["hm"] == "10:00" and t.load(p)["on"] is False                                            # 직접 바꾼 것은 그대로
    t.handle("훈련시간 09:30 뉴질랜드", p)
    assert t.load(p)["tz"] == "Pacific/Auckland"                                                              # 새로 고른 09:30 뉴질랜드는 안 옮긴다


def test_commands(tmp_path, monkeypatch):
    monkeypatch.setattr(t.message, "__defaults__", (lambda *a, **k: R(J),))
    p = str(tmp_path / "tr.json")
    assert "08:30 (Asia/Seoul)" in t.handle("훈련시간 08:30", p) and "형식" in t.handle("훈련시간 25:00", p)
    assert "끔" in t.handle("훈련끄기", p) and not t.check([].append, at(29, 8, 35), p) and "켬" in t.handle("훈련켜기", p)
    for w in ("훈련", "할일", "할 일", "오늘 할 일"):
        assert "원픽" in t.handle(w, p), w
    assert t.handle("NVDA", p) is None and t.handle("훈련 계획", p) is None and t.handle("할일 추가", p) is None


def test_wired_in_main():
    src = open("main.py", encoding="utf-8").read()
    assert src.count("training.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)") == 1 and src.count("_tr = training.handle(text)") == 1
