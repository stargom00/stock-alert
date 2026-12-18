"""v2.91 코인 전용 봇 — 토큰 유무에 따른 발송 경로, 실패 시 얼마냐봇 경고, 명령 처리."""
import re

import coin_bot
import signal_tracker


class Resp:
    def __init__(self, body, code=200):
        self.body, self.status_code = body, code

    def json(self):
        return self.body


class FakePost:
    def __init__(self, body=None):
        self.calls = []
        self.body = body if body is not None else {"ok": True}

    def __call__(self, url, json=None, timeout=None):
        self.calls.append((url, json))
        return Resp(self.body)


def _old():
    sent = []

    def send_telegram(msg, chat_id=None):
        sent.append((msg, chat_id))
    return sent, send_telegram


def test_no_token_keeps_old_bot_path():
    sent, st = _old()
    send, _ = signal_tracker.senders(st, env={"COIN_CHAT_ID": "-100"})
    send("hi")
    assert sent == [("hi", "-100")]


def test_token_sends_via_new_bot_to_coin_chat(monkeypatch):
    post = FakePost()
    monkeypatch.setattr(coin_bot.requests, "post", post)
    sent, st = _old()
    send, sig = signal_tracker.senders(st, env={"COIN_TELEGRAM_TOKEN": "NEWTOK", "COIN_CHAT_ID": "777",
                                                "TELEGRAM_CHAT_ID": "111"})
    send("a")
    sig("b")
    assert sent == []
    assert [(u, j["chat_id"], j["text"]) for u, j in post.calls] == [
        ("https://api.telegram.org/botNEWTOK/sendMessage", "777", "a"),
        ("https://api.telegram.org/botNEWTOK/sendMessage", "777", "b")]


def test_token_without_coin_chat_uses_personal_chat(monkeypatch):
    post = FakePost()
    monkeypatch.setattr(coin_bot.requests, "post", post)
    sent, st = _old()
    send, _ = signal_tracker.senders(st, env={"COIN_TELEGRAM_TOKEN": "T", "TELEGRAM_CHAT_ID": "111"})
    send("a")
    assert post.calls[0][1]["chat_id"] == "111" and sent == []


def test_new_bot_failure_falls_back_with_warning(monkeypatch):
    post = FakePost({"ok": False, "description": "Forbidden: bot can't initiate conversation with a user"})
    monkeypatch.setattr(coin_bot.requests, "post", post)
    sent, st = _old()
    send, _ = signal_tracker.senders(st, env={"COIN_TELEGRAM_TOKEN": "T", "COIN_CHAT_ID": "777"})
    send("본문<b>x</b>")
    assert len(sent) == 1
    msg, cid = sent[0]
    assert cid is None                                    # 얼마냐봇 기본 방
    assert msg.startswith("⚠️ <b>새 코인봇 발송 실패</b>: Forbidden: bot can&#x27;t initiate")
    assert msg.endswith("본문<b>x</b>")


def test_network_error_also_falls_back(monkeypatch):
    def boom(*a, **k):
        raise ConnectionError("down")
    monkeypatch.setattr(coin_bot.requests, "post", boom)
    sent, st = _old()
    send, _ = signal_tracker.senders(st, env={"COIN_TELEGRAM_TOKEN": "T", "COIN_CHAT_ID": "7"})
    send("m")
    assert len(sent) == 1 and "ConnectionError" in sent[0][0]


def test_reply_routing():
    b = lambda: "BOARD"
    d = lambda: "DETAIL"
    r = lambda t: coin_bot.reply_for(t, "555", board=b, detail=d)
    assert r("상황") == "BOARD" and r(" 비트상황 ") == "BOARD"
    assert r("요약 자세히") == "DETAIL" and r("자세히") == "DETAIL"
    assert "<code>555</code>" in r("아이디")
    s = r("/start")
    assert s.startswith(coin_bot.MENU_MESSAGE) and "<code>555</code>" in s
    assert r("/start@seulki_coin_bot") == s
    assert r("아무말") == coin_bot.MENU_MESSAGE
    assert r("메뉴") == coin_bot.MENU_MESSAGE


def test_every_command_in_menu_is_handled():
    """메뉴에 적힌 명령이 실제로 처리되는지(없는 명령을 메뉴에 넣으면 FAIL)."""
    cmds = re.findall(r"<code>(.+?)</code>", coin_bot.MENU_MESSAGE)
    assert len(cmds) == 3
    handled = coin_bot.BOARD_CMDS + coin_bot.DETAIL_CMDS + coin_bot.ID_CMDS
    for c in cmds:
        assert c in handled, c


def test_poller_replies_and_advances_offset():
    urls = []
    batches = [{"result": [
        {"update_id": 10, "message": {"text": "/start", "chat": {"id": 555}}},
        {"update_id": 11, "message": {"chat": {"id": 555}}},               # 사진 등 글 없는 메시지
        {"update_id": 12, "message": {"text": "상황", "chat": {"id": 555}}}]},
        {"result": []}]

    def get(url, timeout=None):
        urls.append(url)
        return Resp(batches.pop(0))
    post = FakePost()
    p = coin_bot.Poller("TOK", get=get, post=post)
    assert p.poll(reply=lambda t, c: f"{t}->{c}") == 2
    assert [j["text"] for _, j in post.calls] == ["/start->555", "상황->555"]
    assert all(j["chat_id"] == "555" for _, j in post.calls)
    p.poll()
    assert urls[0].endswith("getUpdates?timeout=0") and urls[1].endswith("&offset=13")


def test_poller_reply_error_is_reported_not_raised():
    def get(url, timeout=None):
        return Resp({"result": [{"update_id": 1, "message": {"text": "상황", "chat": {"id": 9}}}]})

    def bad(t, c):
        raise RuntimeError("klines down")
    post = FakePost()
    coin_bot.Poller("T", get=get, post=post).poll(reply=bad)
    assert post.calls[0][1]["text"].startswith("⚠️ 처리 중 오류: klines down")


# ── v3.28 연결 끊김 재시도 ──────────────────────────────
import requests as _rq


def _reset():
    return _rq.exceptions.ConnectionError("('Connection aborted.', ConnectionResetError(104, 'Connection reset by peer'))")


class FlakyPost:
    """처음 n번은 연결 끊김, 그 뒤엔 정상 응답."""
    def __init__(self, fails, body=None):
        self.fails, self.calls = fails, 0
        self.body = body if body is not None else {"ok": True}

    def __call__(self, url, json=None, timeout=None):
        self.calls += 1
        if self.calls <= self.fails:
            raise _reset()
        return Resp(self.body)


def test_reset_then_success_is_retried_without_warning():
    waits = []
    post = FlakyPost(2)
    sent, st = _old()
    send = coin_bot.make_sender(st, env={"COIN_TELEGRAM_TOKEN": "T", "COIN_CHAT_ID": "7"}, post=post,
                                sleep=waits.append)
    send("m")
    assert post.calls == 3 and sent == [] and waits == list(coin_bot.RETRY_WAITS)


def test_reset_every_time_falls_back_with_network_hint():
    post = FlakyPost(99)
    sent, st = _old()
    send = coin_bot.make_sender(st, env={"COIN_TELEGRAM_TOKEN": "T", "COIN_CHAT_ID": "7"}, post=post,
                                sleep=lambda s: None)
    send("m")
    assert post.calls == len(coin_bot.RETRY_WAITS) + 1
    msg = sent[0][0]
    assert "설정 문제 아님" in msg and "시작을 눌렀는지" not in msg and msg.endswith("m")


def test_telegram_refusal_is_not_retried():
    post = FakePost({"ok": False, "description": "Bad Request: chat not found"})
    sent, st = _old()
    send = coin_bot.make_sender(st, env={"COIN_TELEGRAM_TOKEN": "T", "COIN_CHAT_ID": "7"}, post=post,
                                sleep=lambda s: None)
    send("m")
    assert len(post.calls) == 1 and "시작을 눌렀는지" in sent[0][0]


def test_error_text_hides_token():
    e = _rq.exceptions.ConnectionError("HTTPSConnectionPool: /bot123:SECRET/getUpdates?timeout=0")
    out = coin_bot.short_err(e, "123:SECRET")
    assert "SECRET" not in out and "/bot***/getUpdates" in out


def test_poller_failure_log_hides_token(capsys):
    def get(url, timeout=None):
        raise _rq.exceptions.ConnectionError(f"failed {url}")
    coin_bot.Poller("999:TOPSECRET", get=get).poll()
    assert "TOPSECRET" not in capsys.readouterr().out


def test_main_send_uses_retry():
    src = open("main.py", encoding="utf-8").read()
    body = src.split("def _send_telegram_raw", 1)[1].split("\ndef ", 1)[0]
    assert "coin_bot.post_retry(requests.post, url" in body and "requests.post(url" not in body
    assert "coin_bot.short_err(e)" in body


def test_send_failure_reason_hides_token():
    def post(url, json=None, timeout=None):
        raise _rq.exceptions.ConnectionError(f"Max retries exceeded with url: {url}")
    ok, why = coin_bot.send("555:SENDSECRET", "7", "m", post=post, sleep=lambda s: None)
    assert not ok and "SENDSECRET" not in why and "/bot***/sendMessage" in why
