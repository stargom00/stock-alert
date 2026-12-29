"""v3.50 `소식 종목명`."""
import os

import tele_news_cmd as m

IT = dict(kind="개인", channel="방<1>", at="2026-12-29T10:00+09:00", text="노타 <b>인수</b>설\n" + "가" * 200, url="https://t.me/a/1", also=["둘째"], unsure=True)
P = dict(ok=True, q="노타", n=10, n7=3, n_channels=29, n_read=27, items=[IT] * 10)


def test_all():
    assert m.query("소식 노타") == "노타" and m.query("뉴스 IONQ") == "IONQ" and m.query("소식") is None and m.query("소식통 a") is None
    t = m.text(P)
    assert "방&lt;1&gt;" in t and "&lt;b&gt;인수" in t and t.count("t.me/a/1") == 8 and "외 1곳" in t and "확인 안 된 말" in t and len(t) < 4000
    assert "찾은 글이 없어" in m.text({**P, "items": [], "n": 0})
    m.configure("http://x")

    class R:
        def json(self): return {"ok": False, "error": "<x>"}
    assert m.on_demand("노타", get=lambda *a, **k: R()) == "📨 &lt;x&gt;"
    assert m.on_demand("노타", get=lambda *a, **k: 1 / 0).startswith("📨 소식 조회 실패")
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "main.py"), encoding="utf-8").read()
    assert "tele_news_cmd.on_demand(q)" in src and "<code>소식 종목명</code>" in src
