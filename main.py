import os
from names import resolve_ticker
import time
import re
import json
import html
import unicodedata
import secrets
from autolink import stock_url  # v3.03 종목 링크 한 곳(KR → 스캐너 종목 페이지)
import requests
import schedule
import pytz
from datetime import datetime, timezone, timedelta

# v2.28(사용자 지시 [2]): 컨테이너 중복 실행 진단용 인스턴스 식별자.
# 2026-09-09 사고(오늘만 4회 재시작으로 +2R/+10R 중복 발송)를 조사하며
# "얼마냐봇 시작!" 메시지가 실제로 중복인지 확인하는 게 관건이었는데,
# PID만으로는 서로 다른 컨테이너가 같은 값(예: 1)을 우연히 쓸 수 있어
# (각자 별도 리눅스 네임스페이스) 식별력이 약함 — 짧은 랜덤 태그를
# 같이 찍어 두 컨테이너가 동시에 뜨면 "시작!" 메시지의 태그가 서로
# 달라 바로 구분된다.
INSTANCE_ID = f"pid{os.getpid()}-{secrets.token_hex(3)}"

KST = timezone(timedelta(hours=9))
# v2.15: US 장시간 판정용 — 서머타임 자동 반영(고정 오프셋이 아니라
# 실제 타임존이라 EST/EDT 전환을 pytz가 알아서 처리). NZ는 사용자 표시용
# 시간 병기에만 씀(NZST/NZDT 자동 전환).
ET = pytz.timezone("America/New_York")
NZ_TZ = pytz.timezone("Pacific/Auckland")

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
ALERTS_RAW = os.environ.get("ALERTS", "")
MORNING_TICKERS = os.environ.get("MORNING_TICKERS", "")  # 아침 요약 종목 (예: AAPL;TSLA;005930.KS)
SURGE_THRESHOLD = float(os.environ.get("SURGE_THRESHOLD", "5"))  # 급등락 기준 % (기본 5%)
# 눌림목 스캐너 대기종목 API (피벗 돌파 감시용)
SCANNER_URL = os.environ.get("SCANNER_URL", "https://pullback2-production.up.railway.app")
# v2.21: pullback이 APP_PASSWORD로 비공개 전환되면(v5.105) 이 봇이 폴링하는
# 읽기 전용 API들은 세션 쿠키 대신 이 헤더로 통과한다(pullback의
# _is_bot_read_path 허용목록과 정확히 일치해야 함). pullback이 아직 공개
# 상태(APP_PASSWORD 미설정)면 이 토큰도 안 넣어도 되지만, 넣어놔도 무해
# (그 앱은 토큰 검사 자체를 안 함) — 그래서 미설정(빈 값)도 그냥 허용.
API_READ_TOKEN = os.environ.get("API_READ_TOKEN", "")
_SCANNER_HEADERS = {"X-Api-Read-Token": API_READ_TOKEN} if API_READ_TOKEN else {}


def _kr_market_open(now_kst=None):
    """지금 국장이 정규장(평일 09:00~15:30 KST)인지. v2.15."""
    now = now_kst or datetime.now(KST)
    if now.weekday() >= 5:   # 5=토, 6=일
        return False
    hm = now.hour * 60 + now.minute
    return 9 * 60 <= hm < 15 * 60 + 30


def _us_market_open(now_kst=None):
    """지금 미장이 정규장(평일 09:30~16:00 ET)인지 — ET로 변환 후 판정해서
    서머타임과 요일 경계(KST 기준 토요일이어도 ET로는 아직 금요일 낮일 수
    있음)를 동시에 정확히 처리. v2.15."""
    now_et = (now_kst or datetime.now(KST)).astimezone(ET)
    if now_et.weekday() >= 5:
        return False
    hm = now_et.hour * 60 + now_et.minute
    return 9 * 60 + 30 <= hm < 16 * 60


def _fmt_time_dual(now_kst=None, with_date=False, with_seconds=False):
    """메시지에 넣는 시각 — KST와 NZT(자동 서머타임 반영) 병기. v2.15
    (사용자가 뉴질랜드 거주, 기존엔 KST 단독 표기라 시차 계산이 매번 필요했음)."""
    now_kst = now_kst or datetime.now(KST)
    now_nz = now_kst.astimezone(NZ_TZ)
    if with_seconds:
        fmt_full = "%Y-%m-%d %H:%M:%S" if with_date else "%H:%M:%S"
    else:
        fmt_full = "%Y-%m-%d %H:%M" if with_date else "%H:%M"
    return f"{now_kst.strftime(fmt_full)} KST ({now_nz.strftime(fmt_full)} {now_nz.tzname()})"


# v2.15: 옛 _pivot_fired({종목id: "YYYY-MM-DD"} 날짜 키, 하루 1회 방식)는 폐기.
# 자정에 날짜 문자열이 바뀌면 그 전날 이미 피벗 위였던 종목 전원이 "아직 오늘자
# 기록 없음"으로 보여 재알림되는 버그(2026-08-09 00:00 KST CXW/RCUS/TWLO/340570
# 동시 알림 사고)가 있었음. 아래 _pivot_above 상태전환 방식으로 교체.
_pivot_above = {}      # v2.15: {종목id: bool} — 마지막으로 확인했을 때 피벗 위였는지.
                       # 위→아래→위로 "다시 올라올 때만" 알림(날짜 무관, 진짜 재돌파만 포착).
                       # 종목을 처음 보는 시점(감시 시작 or 봇 재시작 직후)은 상태만 기록하고
                       # 알림은 안 보냄 — 재시작 직후 이미 피벗 위인 종목 전체가 "신규 돌파"로
                       # 오인되는 걸 방지(이전 _pivot_fired 방식은 이 문제도 있었음: 재시작하면
                       # dict가 비어서 다음 폴링에 전원 재알림).
# v2.24: 피벗가 정확히 그 값에서 호가 단위로 진동(5700/5700/5705/5710처럼
# pivot 경계 위아래를 오가는 틱)하면, 단일 임계값(price >= pivot)만으로는
# 매 폴링(1분)마다 위→아래→위 "전이"가 반복 발생해 같은 돌파가 몇 분 간격
# (예: 14:00/14:03/14:16)으로 계속 재알림됨 — 글로벌텍스프리(204620.KQ)
# 피벗 5,700 사고. 돌파 인정과 해제 인정에 서로 다른 임계값(밴드)을 둬서
# 그 사이 구간에서는 이전 상태를 유지 — 경계 노이즈로는 전이가 안 일어나게.
PIVOT_BREAK_UP_MULT = 1.003    # 아래→위 전이(진짜 돌파로 인정) — 피벗 대비 +0.3%
PIVOT_BREAK_DOWN_MULT = 0.995  # 위→아래 전이(돌파 해제로 인정) — 피벗 대비 -0.5%
                                # 시작값. 실제 알림 빈도 보고 조정.
_pivot_state = {}      # v2.8: {종목id: {"pivot": float, "fired": "date", "retest_fired": bool}}
                       # 돌파 알림 후 리테스트(피벗 되돌림) 감시용.
                       # ⚠️ 메모리 저장 — 봇 재배포 시 리셋됨 (봇에 영구볼륨 없음, 선언된 한계)
_target_fired = set()  # 하향 목표가 도달 알림 보낸 종목 id (v2.6)

# v2.16: 예전엔 파싱 실패한 줄을 조용히 건너뛰어서(파트 부족/숫자 변환
# 실패) 오타 하나로 알림이 사라져도 알 방법이 없었고, condition 오타는
# 검증 자체가 없어 파싱은 통과하지만 above/below 어느 쪽에도 안 걸려
# 영원히 발동 안 하는 식으로 조용히 죽어 있었음. 무시/무효 처리된 항목을
# 전부 problems로 모아서 반환 — 발동 로직(check_alerts의 above/below
# 비교)은 그대로, 파싱 단계 검증과 시작 시 경고만 추가.
KR_TICKER_NO_SUFFIX_RE = re.compile(r"^\d{6}$")


def parse_alerts():
    """ALERTS 환경변수(세미콜론 구분)를 파싱. 반환: (alerts, problems).
    problems 항목: {"index": ALERTS_RAW 내 세미콜론 기준 순번(1부터),
    "raw": 원문, "reason": 사유}. 접미사 누락(KR_TICKER_NO_SUFFIX_RE)은
    파싱 자체는 통과시켜 alerts에 그대로 넣는다(형식상 유효 — 발동 로직
    변경 없음) — 다만 problems에도 같이 실어서 경고에 포함."""
    alerts = []
    problems = []
    for idx, item in enumerate(ALERTS_RAW.split(";"), start=1):
        raw = item.strip()
        if not raw:
            continue
        parts = raw.split(",")
        if len(parts) != 3:
            problems.append({"index": idx, "raw": raw, "reason": "파트 부족 또는 형식 오류"})
            continue
        ticker = parts[0].strip().upper()
        condition = parts[1].strip().lower()
        target_raw = parts[2].strip()
        if condition not in ("above", "below"):
            problems.append({"index": idx, "raw": raw, "reason": "조건 오류"})
            continue
        try:
            target = float(target_raw)
        except ValueError:
            problems.append({"index": idx, "raw": raw, "reason": "목표가 숫자 변환 실패"})
            continue
        if KR_TICKER_NO_SUFFIX_RE.match(ticker):
            problems.append({"index": idx, "raw": raw, "reason": "접미사 누락 — .KS 또는 .KQ 필요"})
        alerts.append({"ticker": ticker, "condition": condition, "target": target, "triggered": False})
    return alerts, problems


alerts, _alert_problems = parse_alerts()
prev_prices = {}
print(f"[시작] 인스턴스 {INSTANCE_ID} · 총 {len(alerts)}개 알림 설정됨")
if _alert_problems:
    print(f"[시작 경고] ALERTS 무시/의심 항목 {len(_alert_problems)}개 — 텔레그램으로 별도 발송 예정")

import time as _time

def _pick_prev_close(result, price):
    """일봉 종가 배열에서 '어제 종가'를 안전하게 선택.
    마지막 봉이 오늘(거래소 시간 기준)이면 그 앞 봉, 아니면 마지막 봉."""
    try:
        closes = [c for c in result["indicators"]["quote"][0]["close"] if c is not None]
        ts = result.get("timestamp") or []
        if not closes:
            return None
        gmtoff = result["meta"].get("gmtoffset", 0)
        if ts:
            last_day = _time.gmtime(ts[-1] + gmtoff)[:3]   # (년,월,일)
            today = _time.gmtime(_time.time() + gmtoff)[:3]
            if last_day == today:
                return float(closes[-2]) if len(closes) >= 2 else None
            return float(closes[-1])
        # 타임스탬프가 없으면: 마지막 값이 현재가와 사실상 같으면 오늘 봉으로 간주
        if abs(closes[-1] - price) / price < 0.001 and len(closes) >= 2:
            return float(closes[-2])
        return float(closes[-1])
    except Exception:
        return None


import re as _re

def _kr_code(ticker):
    """한국 종목이면 6자리 코드 반환, 아니면 None. 접미사(.KS/.KQ)는 무시 —
    사용자가 잘못 붙여도(코스닥 종목에 .ks 등) 정확히 조회되게."""
    m = _re.match(r"^(\d[0-9A-Z]{5})(\.(KS|KQ))?$", ticker.strip().upper())   # v2.94 알파벳이 섞인 새 코드(0035S0)도 KR
    return m.group(1) if m else None


def get_kr_quote_naver(code6):
    """네이버 실시간 시세 — 한국 종목의 정확한 소스 (v2.x 수정).
    배경: 야후에 잘못된 접미사(예: 코스닥 종목의 .KS)로 유령 데이터가 존재해
    몇 달 전 가격이 현재가로 나오는 사고 발생 (094840 → -43.82% 오표시).
    네이버는 6자리 코드만 쓰므로 접미사 문제 자체가 없음."""
    try:
        url = f"https://polling.finance.naver.com/api/realtime?query=SERVICE_ITEM:{code6}"
        res = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=8)
        j = res.json()
        datas = j.get("result", {}).get("areas", [{}])[0].get("datas", [])
        if not datas:
            return None
        d = datas[0]
        price = float(d.get("nv") or 0)            # 현재가
        prev = float(d.get("sv") or 0)             # 기준가(전일종가)
        if price <= 0 or prev <= 0:
            return None
        change = round(price - prev, 2)
        return {
            "price": price,
            "prev_close": prev,
            "currency": "KRW",
            "change": change,
            "change_pct": round(change / prev * 100, 2),
            "week52_high": float(d.get("hv52") or 0) or 0.0,
            "week52_low": float(d.get("lv52") or 0) or 0.0,
            "volume": float(d.get("aq") or 0),   # 당일 누적 거래량 (v2.3)
        }
    except Exception as e:
        print(f"[네이버] {code6} 조회 실패: {e}")
        return None


def _find_code_candidates(obj, out):
    """JSON 어디에 있든 6자리 숫자 코드를 수집 (응답 구조 무관 방어적 탐색).
    dict이면 code/cd/itemCode 키 우선, 아니면 모든 값 재귀."""
    if isinstance(obj, dict):
        for key in ("code", "cd", "itemCode", "cmp_cd", "symbolCode"):
            v = obj.get(key)
            if isinstance(v, str) and _re.match(r"^\d{6}$", v):
                name = obj.get("name") or obj.get("nm") or obj.get("itemName") or ""
                out.append((v, str(name)))
        for v in obj.values():
            _find_code_candidates(v, out)
    elif isinstance(obj, list):
        for v in obj:
            _find_code_candidates(v, out)
    elif isinstance(obj, str):
        if _re.match(r"^\d{6}$", obj):
            out.append((obj, ""))


def naver_name_search(text):
    """한글 종목명 → 6자리 코드. 네이버 자동완성 엔드포인트 3종을 순서대로 시도,
    응답 구조가 달라도 6자리 코드를 재귀 탐색으로 추출 (v2 — 구조 추정 실패 대응)."""
    q = text.strip()
    headers = {"User-Agent": "Mozilla/5.0",
               "Referer": "https://finance.naver.com/"}
    endpoints = [
        # 1) 모바일 프론트 API
        ("https://m.stock.naver.com/front-api/search/autoComplete",
         {"query": q, "target": "stock"}),
        # 2) 주식 자동완성
        ("https://ac.stock.naver.com/ac",
         {"q": q, "target": "stock,index,marketindicator"}),
        # 3) 구형 금융 자동완성 (EUC-KR)
        ("https://ac.finance.naver.com/ac",
         {"q": q, "q_enc": "euc-kr", "st": "111", "frm": "stock",
          "r_format": "json", "r_enc": "utf-8", "r_unicode": "0", "t_koreng": "1"}),
    ]
    for url, params in endpoints:
        try:
            res = requests.get(url, params=params, headers=headers, timeout=8)
            if res.status_code != 200:
                continue
            j = res.json()
            cands = []
            _find_code_candidates(j, cands)
            if not cands:
                continue
            # 이름이 질의와 겹치는 후보 우선, 없으면 첫 후보
            qn = q.replace(" ", "")
            for code, name in cands:
                nn = name.replace(" ", "")
                if nn and (qn in nn or nn in qn):
                    return code
            return cands[0][0]
        except Exception as e:
            print(f"[자동완성] {url} 실패: {e}")
            continue
    return None


def get_stock_data(ticker):
    # ── 한국 종목: 네이버 우선, 실패 시 야후 폴백(.KQ→.KS, ±31% 새너티) ──
    code6 = _kr_code(ticker)
    if code6:
        q = get_kr_quote_naver(code6)
        if q:
            return q
        # 네이버 실패 → 야후 폴백: 두 접미사 모두 시도, 상하한(±30%) 위반 데이터 거부
        for sfx in (".KQ", ".KS"):
            q = _get_stock_data_yahoo(code6 + sfx)
            if q and abs(q.get("change_pct", 0)) <= 31:
                return q
        return None
    return _get_stock_data_yahoo(ticker)


def _get_stock_data_yahoo(ticker):
    try:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=1d&range=10d"
        headers = {"User-Agent": "Mozilla/5.0"}
        res = requests.get(url, headers=headers, timeout=10)
        data = res.json()
        meta = data["chart"]["result"][0]["meta"]
        price = float(meta["regularMarketPrice"])
        currency = meta.get("currency", "USD")
        week52_high = float(meta.get("fiftyTwoWeekHigh", 0))
        week52_low = float(meta.get("fiftyTwoWeekLow", 0))

        # ✅ 수정2: 일봉 종가 배열에서 직접 전일 종가 추출
        # (meta의 previousClose는 종종 누락되고, chartPreviousClose는
        #  "차트 범위 시작 전 종가"라 며칠 전 가격이 잡히는 버그가 있었음)
        prev_close = _pick_prev_close(data["chart"]["result"][0], price)
        if prev_close is None:
            prev_close = float(meta.get("previousClose") or price)
        change = round(price - prev_close, 2)
        change_pct = round((change / prev_close) * 100, 2) if prev_close else 0.0

        return {
            "price": price,
            "prev_close": round(prev_close, 2),
            "currency": currency,
            "change": change,
            "change_pct": change_pct,
            "week52_high": week52_high,
            "week52_low": week52_low,
            "volume": float(meta.get("regularMarketVolume") or 0),  # 당일 누적 거래량 (v2.9)
        }
    except Exception as e:
        print(f"[오류] {ticker} 조회 실패: {e}")
        return None

def get_crypto_data(ticker):
    try:
        symbol_map = {
            "BTC": "bitcoin", "ETH": "ethereum", "XRP": "ripple",
            "SOL": "solana", "DOGE": "dogecoin", "ADA": "cardano",
            "LINK": "chainlink", "ONDO": "ondo-finance"
        }
        coin_id = symbol_map.get(ticker.upper())
        if not coin_id:
            return None
        url = f"https://api.coingecko.com/api/v3/simple/price?ids={coin_id}&vs_currencies=usd&include_24hr_change=true"
        res = requests.get(url, timeout=10)
        data = res.json()
        price = data[coin_id]["usd"]
        change_pct = data[coin_id].get("usd_24h_change", 0)
        return {"price": price, "currency": "USD", "change_pct": change_pct}
    except:
        return None


# ══════════════════════════════════════════════════════════════
# 코스피/코스닥 거래대금 — 네이버 금융 버전
# (pykrx가 KRX 로그인 요구로 막혀서 교체. 스캐너와 동일한 네이버 패턴)
# ══════════════════════════════════════════════════════════════
_NAVER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    ),
    "Referer": "https://m.stock.naver.com/",
}

# 거래대금이 들어있을 법한 키 후보 (네이버가 쓰는 이름들)
_VALUE_KEYS = [
    "accumulatedTradingValue",   # 누적 거래대금
    "tradingValue",
    "accTradePrice",
    "tradeAmount",
    "amount",
]


def _to_won(raw):
    """'12,345' / 12345 / '12345.6' 등 → float. 실패 시 None.
    단위(원/백만원) 보정은 호출부에서."""
    if raw is None:
        return None
    try:
        if isinstance(raw, (int, float)):
            return float(raw)
        s = str(raw).replace(",", "").strip()
        m = re.search(r"-?\d+(\.\d+)?", s)
        if not m:
            return None
        return float(m.group())
    except Exception:
        return None


def _naver_index_trading_value(symbol):
    """네이버에서 지수(KOSPI/KOSDAQ)의 당일 거래대금을 가져온다.
    여러 엔드포인트를 순서대로 시도(하나 막혀도 다른 게 동작). 실패 시 None."""
    endpoints = [
        f"https://m.stock.naver.com/api/index/{symbol}/basic",
        f"https://m.stock.naver.com/api/index/{symbol}/integration",
        f"https://api.stock.naver.com/index/{symbol}/basic",
    ]
    for url in endpoints:
        try:
            res = requests.get(url, headers=_NAVER_HEADERS, timeout=10)
            if res.status_code != 200:
                continue
            data = res.json()

            # 탐색 대상 dict들을 모음 (응답 구조가 엔드포인트마다 다름)
            candidates = []
            if isinstance(data, dict):
                candidates.append(data)
                for k in ("result", "stockInfo", "indexInfo"):
                    v = data.get(k)
                    if isinstance(v, dict):
                        candidates.append(v)
                    elif isinstance(v, list):
                        candidates.extend([x for x in v if isinstance(x, dict)])

            # 1) 직접 키로 탐색
            for obj in candidates:
                for key in _VALUE_KEYS:
                    if key in obj and obj[key] not in (None, ""):
                        return _to_won(obj[key])

            # 2) totalInfos 형태: [{"code":"accumulatedTradingValue","value":"12,345"}...]
            for src in [data] + candidates:
                tis = src.get("totalInfos") if isinstance(src, dict) else None
                if isinstance(tis, list):
                    for it in tis:
                        if isinstance(it, dict) and it.get("code") in _VALUE_KEYS:
                            return _to_won(it.get("value"))
        except Exception as e:
            print(f"[네이버 지수 조회 오류] {symbol} {url}: {e}")
            continue
    return None


def _naver_index_base_date(symbol):
    """v2.30 — 네이버 지수 basic의 localTradedAt(지수 마지막 체결 시각)에서
    데이터 기준일 'YYYY-MM-DD'를 꺼낸다. 실패 시 None.
    배경: 휴장일(2026-09-24·25 추석)에도 네이버는 직전 거래일(09-23) 누적
    거래대금을 그대로 주는데, 리포트 제목에 발송일을 찍어 "오늘 거래대금"
    처럼 보냈다. 휴장일 목록을 따로 두지 않고 데이터 자체의 날짜로 판정."""
    try:
        res = requests.get(f"https://m.stock.naver.com/api/index/{symbol}/basic",
                           headers=_NAVER_HEADERS, timeout=10)
        if res.status_code != 200:
            return None
        ts = str(res.json().get("localTradedAt") or "")
        return ts[:10] if re.match(r"^\d{4}-\d{2}-\d{2}", ts) else None
    except Exception as e:
        print(f"[네이버 지수 기준일 조회 오류] {symbol}: {e}")
        return None


def get_market_trading_value():
    """코스피/코스닥 거래대금 — 네이버 금융에서 조회.
    반환: {"date","kospi_value","kosdaq_value"} (원 단위) 또는 None.

    ⚠️ 단위 주의: 네이버 거래대금 필드 단위가 '백만원'일 수 있음.
       Railway 로그의 [네이버 거래대금 원시값] 을 보고 자릿수가 안 맞으면
       _UNIT_MULTIPLIER 를 조정:
       - 결과가 너무 작게(예 0.0x조) 나오면 → 백만원 단위 → 1_000_000
       - 결과가 정상이면 → 1
    """
    _UNIT_MULTIPLIER = 1_000_000   # 네이버가 '백만원' 단위로 줄 때. 안 맞으면 1로.

    kospi_raw = _naver_index_trading_value("KOSPI")
    kosdaq_raw = _naver_index_trading_value("KOSDAQ")

    # 진단용 출력 (Railway 로그에서 실제 원시값 확인 → 단위/엔드포인트 검증)
    print(f"[네이버 거래대금 원시값] KOSPI={kospi_raw}, KOSDAQ={kosdaq_raw}")

    if kospi_raw is None or kosdaq_raw is None:
        return None

    # v2.30: 발송일이 아니라 네이버 데이터 기준일(YYYY-MM-DD). 못 얻으면 None.
    base_date = _naver_index_base_date("KOSPI") or _naver_index_base_date("KOSDAQ")
    print(f"[네이버 거래대금 기준일] {base_date}")

    return {
        "date": base_date,
        "kospi_value": int(kospi_raw * _UNIT_MULTIPLIER),
        "kosdaq_value": int(kosdaq_raw * _UNIT_MULTIPLIER),
    }


def get_upbit_trading_value():
    """업비트 원화마켓 24시간 누적 거래대금(KRW) 합계."""
    try:
        # 원화마켓 전체 티커
        mk = requests.get("https://api.upbit.com/v1/market/all", timeout=10).json()
        krw_markets = [m["market"] for m in mk if m["market"].startswith("KRW-")]
        total = 0.0
        # 티커를 100개씩 묶어 조회
        for i in range(0, len(krw_markets), 100):
            chunk = krw_markets[i:i+100]
            params = {"markets": ",".join(chunk)}
            r = requests.get("https://api.upbit.com/v1/ticker", params=params, timeout=10).json()
            for t in r:
                total += t.get("acc_trade_price_24h", 0)
        return total
    except Exception as e:
        print(f"[업비트 거래대금 실패] {e}")
        return None


def format_trillion(won):
    """원 단위 → '조/억' 읽기 쉽게."""
    jo = won / 1_0000_0000_0000   # 1조
    if jo >= 1:
        return f"{jo:,.1f}조원"
    eok = won / 1_0000_0000       # 1억
    return f"{eok:,.0f}억원"


def trading_value_report(scheduled=False):
    """코스피/코스닥/업비트 거래대금 리포트 발송.
    v2.30: 제목 날짜 = 네이버 데이터 기준일. 스케줄 발송(scheduled=True)은
    기준일이 오늘이 아니면(휴장) 발송 안 함. 수동 조회는 보내되 "휴장 —
    최근 거래일" 표기. 기준일을 못 얻으면 발송은 하고 그 사실을 표기
    (날짜 조회 실패로 거래일 리포트까지 조용히 사라지는 걸 막음)."""
    today = datetime.now(KST).strftime("%Y-%m-%d")
    mv = get_market_trading_value()
    base_date = mv.get("date") if mv else None
    if scheduled and base_date and base_date != today:
        print(f"[거래대금 스케줄] 네이버 기준일 {base_date} ≠ 오늘 {today} — 휴장, 발송 안 함")
        return
    msg = f"💰 <b>일일 거래대금</b> ({base_date or today})\n"
    msg += "<i>KRX 기준 (NXT 미포함)</i>\n"
    if mv and base_date and base_date != today:
        msg += f"<i>휴장 — 최근 거래일 {base_date} 기준</i>\n"
    elif mv and not base_date:
        msg += "<i>기준일 확인 불가 — 네이버 데이터 날짜 조회 실패</i>\n"
    msg += "\n"
    if mv:
        total = mv["kospi_value"] + mv["kosdaq_value"]
        msg += f"📊 <b>코스피</b>: {format_trillion(mv['kospi_value'])}\n"
        msg += f"📈 <b>코스닥</b>: {format_trillion(mv['kosdaq_value'])}\n"
        msg += f"🔢 <b>합계</b>: {format_trillion(total)}\n"
    else:
        msg += "📊 코스피/코스닥: 조회 실패 (휴장 또는 일시 차단)\n"
    up = get_upbit_trading_value()
    if up:
        msg += f"\n🪙 <b>업비트(원화)</b>: {format_trillion(up)}\n"
    send_telegram(msg)

def scheduled_trading_value_report():
    """스케줄(매일 16:00)용 거래대금 리포트. 주말(토/일)엔 자동 발송 안 함.
    수동 '거래대금' 검색은 trading_value_report()를 직접 부르므로 영향 없음."""
    if datetime.now(KST).weekday() >= 5:   # 5=토, 6=일
        print(f"[거래대금 스케줄] 주말이라 건너뜀")
        return
    trading_value_report(scheduled=True)   # v2.30: 평일 휴장은 데이터 기준일로 판정

def watch_notes_aliases():
    import watch_notes
    return watch_notes.LIST_ALIASES


import threading as _threading
_SEND_HOOK = _threading.local()      # v3.25 (스레드별 — 명령 답장 스레드가 묶음에 섞이지 않게) 묶음 알림 — _bundled()가 잠깐 걸어 두면, 그동안 나가는 메시지가 텔레그램 대신 묶음으로 들어간다


def send_telegram(message, chat_id=None):
    hook = getattr(_SEND_HOOK, "fn", None)
    if hook is not None and chat_id is None:
        return hook(message)
    return _send_telegram_raw(message, chat_id)


def _bundled(fn, digest, key, shorten=None):
    """예약 함수 fn을 감싼다 — fn이 도는 동안 보내는 메시지를 digest(아침·마감 전·저녁 묶음)의 key 칸으로 모은다.
    묶음 창 밖이거나 이미 묶음을 보낸 뒤면 예전처럼 바로 나간다(evening_digest.Digest.wrap)."""
    import evening_digest
    w = digest.wrap(_send_telegram_raw, key, shorten or evening_digest.strip_tail)

    def run(*a, **kw):
        _SEND_HOOK.fn = w
        try:
            return fn(*a, **kw)
        finally:
            _SEND_HOOK.fn = None
    return run


def _send_telegram_raw(message, chat_id=None):
    if not TELEGRAM_TOKEN:
        return
    cid = chat_id or TELEGRAM_CHAT_ID
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    import autolink   # v2.99 종목 이름 자동 링크(모든 메시지) · 링크 미리보기 끔(링크가 많아져 카드가 메시지를 덮지 않게)
    text = autolink.autolink(message)
    payload = {"chat_id": cid, "text": text, "parse_mode": "HTML",
               "link_preview_options": {"is_disabled": True}}
    import coin_bot   # v3.28 연결이 끊기면 다시 보냄(코인봇과 같은 규칙) · 로그에서 토큰 가림
    try:
        coin_bot.post_retry(requests.post, url, json=payload, timeout=10)
    except Exception as e:
        print(f"[텔레그램 오류] {coin_bot.short_err(e)}")
    log_board_symbols(text)


def log_board_symbols(text):
    """v3.11 보낸 메시지 속 종목(트레이딩뷰 링크)을 스캐너 알림 종목판(v5.422 POST /api/alert-board/log)에 기록.
    사용자 2026-12-13 "알림봇에서 오는 모든 종목을 트레이딩뷰에서 모아서 보고싶어". 백그라운드 스레드 · 실패는 로그만(알림 발송과 무관)."""
    import autolink
    body = autolink.board_payload(text)
    if not body or not _SCANNER_HEADERS:
        return

    def _go():
        try:
            r = requests.post(f"{SCANNER_URL.rstrip('/')}/api/alert-board/log", json=body, headers=_SCANNER_HEADERS, timeout=8)
            if r.status_code != 200:
                print(f"[종목판] 기록 실패 HTTP {r.status_code}: {r.text[:120]}")
        except Exception as e:
            print(f"[종목판] 기록 실패: {e}")
    import threading
    threading.Thread(target=_go, daemon=True).start()


def format_alert_problems_message(problems):
    """v2.16 — parse_alerts()가 모은 무시/의심 항목을 텔레그램 메시지로.
    테스트에서 문자열만 검증할 수 있게 send_telegram 호출과 분리."""
    lines = [f"⚠️ ALERTS 무시된 항목 {len(problems)}개:"]
    for p in problems:
        lines.append(f"{p['index']}번: {p['raw']} ({p['reason']})")
    return "\n".join(lines)


def notify_alert_parse_problems(problems):
    """v2.16 — 봇 시작 시 parse_alerts()의 problems가 1개 이상이면 텔레그램
    경고. send_telegram이 이 시점에야 정의돼서(모듈 상단의 parse_alerts()
    호출 시점엔 아직 없음) 여기서 호출 — 무시된 항목이 없으면 조용히
    아무것도 안 보냄(기존 [시작] print만 남는 정상 케이스)."""
    if not problems:
        return
    send_telegram(format_alert_problems_message(problems))


notify_alert_parse_problems(_alert_problems)


def get_updates(offset=None):
    # v2.61 my_chat_member 포함 — 기본 allowed_updates에 없어서 명시해야 받는다.
    # 봇을 새 방에 넣었을 때 그 방의 chat id를 바로 알려주려는 용도(COIN_CHAT_ID 설정용).
    url = (f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates?timeout=1"
           '&allowed_updates=["message","my_chat_member"]')
    if offset:
        url += f"&offset={offset}"
    try:
        res = requests.get(url, timeout=5)
        return res.json().get("result", [])
    except:
        return []


def chat_id_notice(chat_id, title=""):
    """새 방에 들어갔을 때 보낼 안내. chat id를 그대로 복사할 수 있게."""
    where = f" <b>{title}</b>" if title else ""
    return ("\n".join([
        f"👋 이 방{where}에 들어왔어요.",
        f"chat id: <code>{chat_id}</code>",
        "",
        "코인 신호만 이 방으로 받으려면 Railway Variables에",
        "<code>COIN_CHAT_ID</code> = 위 값 을 넣고 재배포하세요.",
        "주식 알림은 기존 방에 그대로 갑니다.",
    ]))

def format_price(price, currency):
    symbol = "₩" if currency == "KRW" else "$"
    if currency == "KRW":
        return f"{symbol}{price:,.0f}"
    return f"{symbol}{price:,.2f}"

HELP_MESSAGE = (
    "💬 <b>얼마냐봇 사용방법</b>\n\n"
    "📈 <b>주식 조회</b>\n"
    "• <code>삼성전자</code> 또는 <code>네이버</code> → 이름으로 검색\n"
    "• <code>AAPL</code> 또는 <code>애플</code> → 현재가\n"
    "• <code>AAPL 등락</code> → 오늘 등락률\n"
    "• <code>AAPL 52주</code> → 52주 최고/최저\n"
    "• 한국 주식은 코드 뒤에 .KS(코스피)/.KQ(코스닥)\n"
    "  예: <code>005930.KS</code> (삼성전자)\n\n"
    "🪙 <b>코인 조회</b>\n"
    "• <code>BTC</code> → 비트코인 현재가\n"
    "• <code>거래대금</code> → 코스피/코스닥/업비트 거래대금\n"
    "• 지원: BTC, ETH, SOL, XRP, DOGE, ADA, LINK, ONDO\n"
    "• <code>상황</code> → BTC 1h·2h·4h·일봉 스토캐스틱·구름·20/99선 한 화면 (v2.81)\n"
    "• <code>요약 자세히</code> → 코인 요약 전체 숫자 (아침엔 짧은 요약만, v2.82)\n\n"
    "🔔 <b>자동 알림</b>\n"
    "• 목표가 도달 알림 (30초마다 확인)\n"
    "• 급등락 알림 (5분마다 확인)\n"
    "• 🚀 일지 대기종목 피벗 돌파 알림 (1분마다 확인)\n"
    "• 📌 내 추적 트리거 도달 알림 (장중 2분마다 확인, v2.26)\n"
    "• 📐 빗각 자동 알림 꺼짐(v3.09) — <code>빗각</code>으로 현황만\n"
    "• 📈 120·240일선 상향 돌파(장중 시도 · 종가 확정) — <code>이평</code> 현황 · <code>이평추가 티커</code> · <code>이평삭제 티커</code> (v2.58)\n"
    "• 📊 일봉 RSI 30 아래·70 위 진입(장중 잠정 · 20:20 종가 점검) — <code>RSI</code> 현황 · <code>RSI추가 티커</code> · <code>RSI삭제 티커</code> (v3.04)\n"
    "• 📈 국내 전체 120·240일선 돌파 — 14:46 장중(잠정) · 20:20 마감 (v2.59) · 지금 받기 <code>이평전체</code> / <code>이평장중</code> (v2.64)\n"
    "• 📚 매일 훈련 알림(오늘 할 일 + 훈련 홈) — <code>훈련</code> · <code>훈련시간 09:30</code> · <code>훈련시간 10:00 한국</code> · <code>훈련끄기</code> (v2.60)\n"
    "• 📐 시작된 섹터의 눌림 — 장중 0.382·0.5·0.618에 닿으면 바로(잠정) · 저녁 정리에 종가 확정 — <code>섹터눌림</code> (v3.38)\n"
    "• 🌅 아침 준비 07:06 한 통(매크로·섹터 수급·관찰 종목·일정·시세) · 🌆 마감 전 14:51 · 📋 장 마감 정리 20:42~21:00 (v3.25)\n"
    "※ 알림 종목 변경은 Railway의 Variables에서\n"
    "  (ALERTS, MORNING_TICKERS)\n\n"
    "❓ 이 메시지 다시 보기: <code>알려줘</code> · 짧은 명령어 표: <code>메뉴</code>"
)

# v2.87 사용자 "명령어를 조회할수있게해줘. 이평마감이었나?" — 짧은 명령어 표. `메뉴`·`명령어`·`/메뉴`·`/start` 등.
MENU_ALIASES = ("메뉴", "명령어", "명령", "목록", "/메뉴", "/명령어", "/start", "/help", "/menu", "menu")
MENU_MESSAGE = (
    "📋 <b>명령어</b>\n\n"
    "<b>📈 국내 전체 이평 돌파</b>\n"
    "<code>이평마감</code> 마감 확정 (=<code>이평전체</code>)\n"
    "<code>이평장중</code> 오늘 장중 잠정\n\n"
    "<b>👀 내 감시</b>\n"
    "<code>이평</code> 120·240일선 거리\n"
    "<code>이평추가 티커</code> · <code>이평삭제 티커</code>\n"
    "<code>RSI</code> 일봉 RSI 현황\n"
    "<code>RSI추가 티커</code> · <code>RSI삭제 티커</code>\n"
    "<code>빗각</code> 빗각 현황\n\n"
    "<b>🔎 조회</b>\n"
    "<code>삼성전자</code> · <code>AAPL</code> 현재가\n"
    "<code>AAPL 등락</code> · <code>AAPL 52주</code>\n"
    "<code>거래대금</code> 시장 거래대금\n"
    "<code>섹터눌림</code> 시작된 섹터에서 지금 눌린 종목\n"
    "<code>덜빠진</code> 지수 하락 때 덜 빠진 종목\n"
    "<code>테마</code> 테마 바구니 점화 현황\n"
    "<code>거래대금</code> 거래대금 상위 10 · 순위 변화\n"
    "<code>주도</code> 주도 섹터 · 매일 루틴(시장→섹터→대장)\n"
    "<code>수급 종목명</code> 그 종목의 외국인·기관·개인 순매수 10일 + 5·20일 합 (코드도 됨)\n"
    "<code>수급</code> 섹터 수급(외국인+기관 순매수 5·20일) · 평일 아침 07:00 자동\n"
    "<code>스캘핑</code> 최근 10분 걸린 종목 · <code>스캘핑 끄기</code> · <code>스캘핑 켜기</code> — 평일 장중 걸리면 바로 알림\n"
    "<code>내일</code> 내일 후보(박스 위쪽 바로 밑 · 정배열 · 230선 위, 거래량 큰 순 10) · 평일 밤 20:15쯤 자동\n"
    "<code>원픽</code> 오늘 고른 한 종목 · 어제 고른 종목 흐름 · 성적 — 거래일 09:05 · 12:00 · 15:41 자동\n"
    "<code>린치</code> 피터린치 종목(기사 → 섹터 → 종목 깔때기 · 지금 위치 · 누적 성적) · 거래일 아침 08:05쯤 자동\n"
    "<code>새테마</code> 조용하던 테마에 돈이 처음 몰린 날 · 장중 잠정 알림 + 20:20 이후 확정 정리\n"
    "<code>동시호가</code> 장 마감 동시호가가 평소보다 터진 종목 · 평일 15:32 이후 자동\n"
    "<code>대금폭발</code> 조용하던 종목(20일 평균 100억↓) 오늘 거래대금 1000억↑ · 장중 자동 + 20:20 정리\n"
    "<code>관찰종목 이름 메모</code> 관찰 종목 기록(매일 07:00 목록) · <code>관찰종목</code> 목록 · <code>관찰종목삭제 번호</code> · 단축 <code>+이름 메모</code> / <code>-이름</code> (v3.26)\n"
    "<code>보유 이름 매수가</code> 보유 종목 직접 넣기(토스에 없는 계좌) · <code>보유</code> 목록 · <code>보유삭제 이름</code> (v3.27)\n"
    "<code>매수추적</code> 내 매수 종목 6개월 추적 현황\n"
    "<code>매수추적 이름 티커 매수가</code> · <code>매수추적삭제 티커</code>\n"
    "<code>주간리뷰</code> 이번 주 선·테마·매수 추적 정리\n"
    "<code>ATR 바이넥스 6861 6600</code> 하루 흔들림·손절 점검\n\n"
    "<b>🪙 코인</b>\n"
    "<code>BTC</code> 현재가 · <code>상황</code> 상황판\n"
    "<code>요약 자세히</code> 코인 요약 전체\n\n"
    "<b>📚 훈련</b>\n"
    "<code>훈련</code> 오늘 할 일\n"
    "<code>훈련시간 09:30</code> · <code>훈련끄기</code>\n\n"
    "<code>알려줘</code> 자세한 설명 · <code>아이디</code> 방 id"
)

_WATCH_QUICK = re.compile(r"^([+＋\-－])\s*(\S.*)$")


def watch_quick_text(text):
    """v3.26 사용자 2026-12-16 "내종목 추가 단축키도잇나?" — `+에스피소프트 메모` → `관찰종목 에스피소프트 메모`, `-에스피소프트` → `관찰종목삭제 에스피소프트`.
    여러 줄이면 줄마다 +가 붙은 것만(첫 줄 기준으로 추가/삭제를 정한다). 숫자로만 시작하는 `+3.5` `-2%` 같은 말은 종목이 아니라서 건드리지 않는다
    (6자리 종목 코드는 허용). 해당 없으면 None."""
    lines = [l.strip() for l in str(text or "").splitlines() if l.strip()]
    if not lines:
        return None
    m0 = _WATCH_QUICK.match(lines[0])
    if not m0:
        return None
    add = m0.group(1) in "+＋"
    if not add and len(lines) > 1:
        return None                               # 삭제는 한 번에 한 종목(관찰종목삭제가 한 줄만 받는다)
    out = []
    for l in lines:
        m = _WATCH_QUICK.match(l)
        if not m or (m.group(1) in "+＋") != add:
            return None
        body = m.group(2).strip()
        word = body.split()[0]
        if re.match(r"^[\d.,%]+$", word) and not re.match(r"^\d{6}$", word):
            return None
        out.append(("관찰종목 " if add else "관찰종목삭제 ") + body)
    return "\n".join(out)


def handle_message(text, chat_id):
    text = text.strip()
    if text.startswith("/"):
        text = text.split("@")[0].strip()          # /start@봇이름 → /start

    if text in MENU_ALIASES:
        send_telegram(MENU_MESSAGE, chat_id)
        return
    quick = watch_quick_text(text)          # v3.26 단축: `+종목 [메모]` = 관찰종목 추가 · `-종목` = 관찰종목 삭제
    if quick:
        text = quick

    # 도움말 요청
    if text in ("알려줘", "사용방법", "사용법", "도움말", "도움", "help", "HELP", "?"):
        send_telegram(HELP_MESSAGE, chat_id)
        return

    # v2.61 이 방의 chat id (COIN_CHAT_ID 설정용). 그룹에서 봇이 이 말을 못 보면
    # BotFather의 /setprivacy를 Disable로 바꿔야 한다.
    if text in ("아이디", "방아이디", "chatid", "chat id"):
        send_telegram(chat_id_notice(chat_id), chat_id)
        return

    # v2.82 예전 전체 코인 요약(매일 아침엔 짧은 요약만 감)
    if text in ("요약 자세히", "요약자세히", "자세히"):
        import signal_tracker
        send_telegram(signal_tracker.detail_text(), chat_id)
        return

    # v2.81 BTC 상황판(스토캐스틱·구름·20/99선, 알림 없이 물으면 답함)
    if text in ("상황", "상황판", "코인상황", "비트상황"):
        import coin_board
        send_telegram(coin_board.board(), chat_id)
        return

    # v2.60 매일 훈련 알림 명령(훈련 · 훈련시간 · 훈련끄기/켜기)
    import training
    _tr = training.handle(text)
    if _tr:
        send_telegram(_tr, chat_id)
        return

    # v2.56 빗각 추적 현황
    # v2.58 120·240일선 상향 돌파 감시
    if text in ("이평", "이평돌파", "이평현황"):
        import ma_cross
        send_telegram(ma_cross.status_text(get_stock_data), chat_id)
        return
    if text.upper() in ("RSI", "RSI현황"):   # v3.04 일봉 RSI 감시 현황
        import rsi_alert
        send_telegram(rsi_alert.status_text(get_stock_data), chat_id)
        return
    if text in ("이평전체", "이평 전체", "이평장중", "이평마감", "이평 마감"):   # v2.87 이평마감 = 이평전체   # v2.64 국내 전체 120·240 돌파 지금 다시 받기
        import ma_cross
        send_telegram(ma_cross.on_demand(SCANNER_URL, _SCANNER_HEADERS, "intraday" if text == "이평장중" else "close"), chat_id)
        return
    if text in ("주간리뷰", "주간 리뷰", "토요리뷰", "리뷰"):   # v2.95 토요일 주간 리뷰를 지금 다시
        import review
        send_telegram(review.weekly_text(get_stock_data, SCANNER_URL, _SCANNER_HEADERS), chat_id)
        return
    if text.startswith(held_cmd.DEL):         # v3.27 보유 종목 직접 넣기(스캐너 v5.462)
        send_telegram(held_cmd.remove_text(text, resolve_ticker, naver_name_search), chat_id)
        return
    if text in held_cmd.LIST:
        send_telegram(held_cmd.list_text(), chat_id)
        return
    if text.startswith(("보유 ", "보유종목 ", "보유 종목 ")):
        send_telegram(held_cmd.add_text(text, resolve_ticker, naver_name_search), chat_id)
        return
    if text.startswith(("관찰종목삭제", "관찰종목 삭제", "관찰 종목 삭제")):   # v3.00 관찰 종목 기록(매일 07:00 KST 목록)
        import watch_notes
        send_telegram(watch_notes.remove(watch_notes._strip(text, watch_notes.DEL), resolve_ticker, naver_name_search), chat_id)
        return
    if text in watch_notes_aliases():
        import watch_notes
        send_telegram(watch_notes.list_text(get_stock_data), chat_id)
        return
    if text.startswith(("관찰종목", "관찰 종목")):
        import watch_notes
        send_telegram(watch_notes.add_text(text, resolve_ticker, naver_name_search, get_stock_data), chat_id)
        return
    if text.startswith(("매수추적삭제", "매수추적 삭제")):   # v2.94 매수 종목 6개월 추적
        import buy_track
        send_telegram(buy_track.remove(text.replace("매수추적 삭제", "", 1).replace("매수추적삭제", "", 1)), chat_id)
        return
    if text.startswith(("매수추적", "매수 추적")) or text in ("매수추적목록", "내매수"):
        import buy_track
        send_telegram(buy_track.register_text(text, get_stock_data), chat_id)
        return
    if (text.split() or [""])[0].upper() == "ATR":   # v2.96 ATR 조회 — 일지 손절 점검(매매 훈련 홈 v58이 이 글을 만들어 줌)
        import atr_check
        send_telegram(atr_check.on_demand(text, resolve_ticker, naver_name_search), chat_id)
        return
    if text in ("주도", "주도섹터", "주도 섹터", "루틴", "매일루틴", "매일 루틴"):   # v2.98 주도 섹터 · 매일 루틴(스캐너 v5.406)
        import leaders_alert
        send_telegram(leaders_alert.on_demand(), chat_id)
        return
    if text in ("새테마", "새로뜬테마", "새로 뜬 테마", "테마돈", "테마 돈"):   # v3.14 새로 뜬 테마(스캐너 v5.451)
        import theme_ignite_alert
        send_telegram(theme_ignite_alert.on_demand(), chat_id)
        return
    if text in ("동시호가", "종가동시호가", "마감동시호가"):   # v3.13 장 마감 동시호가(스캐너 v5.448)
        import close_auction_alert
        send_telegram(close_auction_alert.on_demand(), chat_id)
        return
    if text in ("120돌파", "120일선", "120일선돌파"):   # v3.08 120일선 돌파 장대양봉(스캐너 v5.416)
        import ma120_break_alert
        send_telegram(ma120_break_alert.on_demand(), chat_id)
        return
    if text.replace(" ", "") in ("스캘핑", "스캘핑끄기", "스캘핑켜기", "단타"):   # v3.30 스캘핑 실시간 알림
        import scalp_alert
        send_telegram(scalp_alert.command(text), chat_id)
        return
    if text in ("내일", "내일후보", "내일 후보"):   # v3.32 내일 후보(스캐너 v5.481)
        import tomorrow_alert
        send_telegram(tomorrow_alert.on_demand(), chat_id)
        return
    if text in ("원픽", "오늘의원픽", "오늘의 원픽", "오늘원픽"):   # v3.35 오늘의 원픽(스캐너 v5.490)
        import one_pick_alert
        send_telegram(one_pick_alert.on_demand(), chat_id)
        return
    if text in ("린치", "피터린치", "피터린치종목", "깔때기"):   # v3.29 피터린치 종목(스캐너 v5.476)
        import lynch_alert
        send_telegram(lynch_alert.on_demand(), chat_id)
        return
    if text in fib_pullback_alert.ALIASES:   # v3.25 눌림 추적(스캐너 v5.460)
        send_telegram(fib_pullback_alert.on_demand(), chat_id)
        return
    if text in sector_pullback_alert.ALIASES:   # v3.38 시작된 섹터의 눌림(스캐너 v5.507)
        send_telegram(sector_pullback_alert.on_demand(), chat_id)
        return
    if text in ("대금폭발", "조용한대금", "거래대금폭발"):   # v3.07 조용하던 종목 거래대금 폭발(스캐너 v5.415)
        import quiet_burst_alert
        send_telegram(quiet_burst_alert.on_demand(), chat_id)
        return
    if text.startswith(("수급 ", "종목수급 ")):   # v3.18 한 종목 수급(스캐너 v5.454) — 종목이 안 붙은 "수급"은 아래 섹터 수급
        import stock_flow_cmd
        q = stock_flow_cmd.query(text)
        if q:
            stock_flow_cmd.configure(SCANNER_URL, _SCANNER_HEADERS)
            send_telegram(stock_flow_cmd.on_demand(q), chat_id)
            return
    if text in ("수급", "섹터수급", "섹터 수급"):   # v3.06 섹터 수급(스캐너 v5.413)
        import sector_flow_alert
        send_telegram(sector_flow_alert.on_demand(), chat_id)
        return
    if text in ("거래대금", "거래대금상위", "거래대금 상위", "대금"):   # v2.97 거래대금 상위 10(스캐너 v5.403)
        import turnover_alert
        send_telegram(turnover_alert.on_demand(), chat_id)
        return
    if text in ("테마", "테마점화", "테마 점화", "바구니"):   # v2.92 테마 바구니 현황(스캐너 v5.393)
        import theme_ignite
        send_telegram(theme_ignite.on_demand(), chat_id)
        return
    if text in ("덜빠진", "덜빠진종목", "덜 빠진", "상대강도", "버틴종목"):   # v2.88 지수 하락 구간 상대강도(스캐너 v5.385)
        import rs_strong
        send_telegram(rs_strong.on_demand(SCANNER_URL, _SCANNER_HEADERS), chat_id)
        return
    _mc = text.split()
    if len(_mc) == 2 and _mc[0].upper() in ("RSI추가", "RSI삭제"):   # v3.04
        import rsi_alert
        _t = resolve_ticker(_mc[1]).upper()
        lst = rsi_alert.edit_list(_t, add=_mc[0].upper() == "RSI추가")
        send_telegram(f"📊 RSI {_mc[0][3:]}: {_t}\n감시 중: {', '.join(lst)}", chat_id)
        return
    if len(_mc) == 2 and _mc[0] in ("이평추가", "이평삭제"):
        import ma_cross
        _t = resolve_ticker(_mc[1]).upper()
        lst = ma_cross.edit_list(_t, add=_mc[0] == "이평추가")
        send_telegram(f"📈 {_mc[0][2:]}: {_t}\n감시 중: {', '.join(lst)}", chat_id)
        return

    if text in ("빗각", "빗각현황", "추세선"):
        import trendlines
        send_telegram(trendlines.status_text(get_stock_data), chat_id)
        return

    # 거래대금 조회
    if text in ("거래대금", "거래대금조회", "시장", "시장거래대금"):
        send_telegram("💰 거래대금 조회 중... (몇 초 걸려요)", chat_id)
        trading_value_report()
        return

    parts = text.split()
    raw = parts[0]
    command = parts[1].upper() if len(parts) > 1 else ""
    # 한글/영문 이름이면 코드로 변환 (예: 네이버 → 035420.KS, 애플 → AAPL)
    ticker = resolve_ticker(raw).upper()

    # 코인 먼저 시도
    crypto_tickers = ["BTC", "ETH", "XRP", "SOL", "DOGE", "ADA", "LINK", "ONDO"]
    if ticker in crypto_tickers:
        data = get_crypto_data(ticker)
        if data:
            emoji = "🚀" if data["change_pct"] >= 0 else "📉"
            send_telegram(
                f"🪙 <b>{ticker}</b> 현재가\n"
                f"${data['price']:,.2f} (USD)\n"
                f"{emoji} 24시간 등락: {data['change_pct']:+.2f}%\n"
                f"조회 시각: {_fmt_time_dual(with_seconds=True)}",
                chat_id
            )
            return

    data = get_stock_data(ticker)
    if not data and _re.search(r"[가-힣]", raw):
        # names.py에 없는 한글 이름 → 네이버 자동완성으로 코드 해석 (신규 상장·개명 대응)
        code = naver_name_search(raw)
        if code:
            ticker = code
            data = get_stock_data(code)
    if not data:
        send_telegram(f"❌ <b>{raw}</b> 를 찾을 수 없어요.\n이름이나 코드를 확인해주세요.\n\n예: 삼성전자, 네이버, 애플\n또는: AAPL, 005930.KS\n코인: BTC, ETH, SOL\n\n📋 명령어 목록: <code>메뉴</code>", chat_id)
        return

    price_str = format_price(data["price"], data["currency"])
    emoji = "🚀" if data["change_pct"] >= 0 else "📉"

    if command == "52주" or command == "52":
        send_telegram(
            f"📊 <b>{ticker}</b> 52주 고저\n\n"
            f"현재가: {price_str}\n"
            f"52주 최고: {format_price(data['week52_high'], data['currency'])}\n"
            f"52주 최저: {format_price(data['week52_low'], data['currency'])}\n"
            f"조회 시각: {_fmt_time_dual(with_seconds=True)}",
            chat_id
        )
    elif command == "등락":
        send_telegram(
            f"{emoji} <b>{ticker}</b> 오늘 등락\n\n"
            f"현재가: {price_str}\n"
            f"전일 종가: {format_price(data['prev_close'], data['currency'])}\n"
            f"등락: {data['change']:+.2f} ({data['change_pct']:+.2f}%)\n"
            f"조회 시각: {_fmt_time_dual(with_seconds=True)}",
            chat_id
        )
    else:
        send_telegram(
            f"📈 <b>{ticker}</b> 현재가\n"
            f"{price_str} ({data['currency']})\n"
            f"{emoji} {data['change_pct']:+.2f}% (오늘)\n"
            f"조회 시각: {_fmt_time_dual(with_seconds=True)}",
            chat_id
        )

MIN_SESSION_ELAPSED = 0.05   # 개장 후 이 미만(한국장 약 20분)이면 표본이 너무 적어 예상치 자체를 안 냄

# v2.23: 거래량 확증 시간비례 외삽 편향 보정표 (KR 전용).
# 실측: KR 29종목 x 59거래일(2026-06-05~2026-08-28, 5분봉 yfinance) = 1,682종목-일.
# 값 = 그 경과시간(분)에서 naive 시간비례 외삽치가 실제 종가거래량의 몇 배였는지의 중앙값.
# 전체 방법론·IQR·유동성구간 분석·6x6 예비표본과의 비교: pullback/docs/volume_confirm_bias_investigation.md
# 재측정 시 이 딕셔너리 값만 교체하면 됨 — 주변 로직(보간·판정)은 안 건드려도 됨.
# 미국장은 세션 구조가 달라 별도 실측 전까지 이 표를 적용하지 않는다(volume_confirm 참조).
VOLUME_PROJECTION_BIAS = {
    20: 3.27, 30: 2.75, 40: 2.43, 45: 2.31, 60: 2.07,
    90: 1.80, 120: 1.61, 180: 1.33, 210: 1.25, 270: 1.14, 390: 1.00,
}
_BIAS_KEYS = sorted(VOLUME_PROJECTION_BIAS)


def _bias_correction_factor(elapsed_min):
    """VOLUME_PROJECTION_BIAS 앵커 사이를 선형보간해 경과시간(분)에 해당하는
    편향 배수를 반환. 표 범위 밖이면 가장 가까운 끝값으로 clamp."""
    if elapsed_min <= _BIAS_KEYS[0]:
        return VOLUME_PROJECTION_BIAS[_BIAS_KEYS[0]]
    if elapsed_min >= _BIAS_KEYS[-1]:
        return VOLUME_PROJECTION_BIAS[_BIAS_KEYS[-1]]
    for lo, hi in zip(_BIAS_KEYS, _BIAS_KEYS[1:]):
        if lo <= elapsed_min <= hi:
            v_lo, v_hi = VOLUME_PROJECTION_BIAS[lo], VOLUME_PROJECTION_BIAS[hi]
            t = (elapsed_min - lo) / (hi - lo)
            return v_lo + (v_hi - v_lo) * t
    return 1.0  # 이론상 도달 불가(위 clamp가 먼저 걸림) — 방어용


def _session_elapsed_ratio(now_kst):
    """한국장(09:00~15:30, 6.5h) 경과 비율. 장외/주말/개장 직후면 None(판정 불가).

    v2.11: 시:분만 보고 자정~새벽을 "막 개장한 순간"으로 오판(0.01)해 거래량을
    100배 가까이 부풀리던 버그를 고쳤었음(안국약품/엘티씨, 2026-07-22 00:00 KST).
    v2.15: 그 수정에 **요일 체크가 빠져있었음** — 시:분 조건만으론 주말에도
    평일과 같은 시:분이면 "장중"으로 계산됨. 반환값 의미도 바꿈: 예전엔
    "장외=1.0"(그 값 그대로 나눠 "확정치로 취급")이었는데, 이제 장외/개장
    직후는 아예 None을 반환해 volume_confirm이 "판정 불가"로 명확히 표시하게
    한다(과거 값을 그대로 밀어붙이는 대신 "모른다"고 정직하게 답함)."""
    if not _kr_market_open(now_kst):
        return None
    open_min, close_min = 9 * 60, 15 * 60 + 30
    cur_min = now_kst.hour * 60 + now_kst.minute
    ratio = (cur_min - open_min) / (close_min - open_min)
    return ratio if ratio >= MIN_SESSION_ELAPSED else None


def _session_elapsed_ratio_us(now_kst):
    """미국장(09:30~16:00 ET, 6.5h) 경과 비율. 장외/주말/개장 직후면 None.

    v2.15: KST 고정 오프셋(22:30~05:00)으로 계산하던 걸 ET로 실제 변환 후
    판정하도록 재작성 — 서머타임이 자동 반영되고(예전엔 EST/EDT 전환기에
    실제 개장 시각과 최대 1시간 어긋났을 것), 요일도 ET 기준으로 정확히
    판단된다(KST로는 토요일이어도 ET로는 아직 금요일 오전~정오일 수 있어
    실제로는 미장이 열려 있는 경우를 놓치지 않음 — 반대로 KST 요일만
    봤다면 이런 경계 케이스에서 진짜 알림을 막았을 것)."""
    if not _us_market_open(now_kst):
        return None
    now_et = now_kst.astimezone(ET)
    open_min, close_min = 9 * 60 + 30, 16 * 60
    cur_min = now_et.hour * 60 + now_et.minute
    ratio = (cur_min - open_min) / (close_min - open_min)
    return ratio if ratio >= MIN_SESSION_ELAPSED else None


def volume_confirm(ticker, cur_volume, now_kst):
    """돌파 거래량 확증 (v2.3): 실시간 누적 거래량을 시간보정해 예상 종가
    거래량비 계산. 평균은 스캐너 /api/vol에서.
    반환 (표시문자열, vol_data_available).
    v2.24: 두 번째 값의 이름을 vok→vol_data_available로 정정. 이 값은
    "거래량이 우호적(돌파에 확증적)"이라는 뜻이 아니라 "거래량 비율을
    판정할 데이터가 있었는지"(장중/평균 조회 성공 여부)를 의미한다 —
    실제 우호/비우호 등급(🟢/🟡/🔴)은 표시문자열(tag) 안에만 있음.
    호출부는 이 값을 "판정 가능하면 tag를 보여주고, 아니면 안내 문구로
    대체"하는 데만 쓴다 — 진입 가/부 판단에 쓰면 안 됨(그건 tag의 색으로).

    v2.9: 한국 전용이던 걸 미국 종목도 지원. 원인은 두 가지였음 —
    (1) _get_stock_data_yahoo가 애초에 실시간 누적 거래량(volume)을 안 돌려줘서
        cur_volume가 항상 None → 이 함수 진입 자체를 못 함.
    (2) code = _kr_code(ticker)가 미국 티커에선 항상 None이라, 그 이후 로직이
        전부 한국 전용(코드 있어야 스캐너 조회, 한국장 시간으로 경과비율 계산)
        구조였음. 미국은 스캐너에 티커 그대로(.KQ/.KS 없이) 조회하고, 경과비율도
        미국장 시간 기준으로 따로 계산하게 분기.

    v2.15: 장외/주말/개장 직후에는 avg를 조회하기 전에 먼저 걸러서 "판정
    불가"를 바로 반환 — TWLO 사고(주말 KST 00:00에 "예상 1478%" 오발송)의
    직접 원인이 여기(시간보정 분모가 잘못 계산됨)였음.

    v2.23: 시간비례 외삽 자체의 장초반 과대추정 편향을 KR에 한해 보정
    (VOLUME_PROJECTION_BIAS/_bias_correction_factor 참조, 근거는
    pullback/docs/volume_confirm_bias_investigation.md). 보정 후 값을
    "추정"으로 표시하고 원시값을 괄호로 병기, 80분 이내는 장초반 경고
    추가. 미국장은 별도 실측 전까지 기존 "예상" 원시값 그대로."""
    if not cur_volume:
        return None, False
    code = _kr_code(ticker)
    is_kr = bool(code)
    if is_kr and not _kr_market_open(now_kst):
        return "⚪ 거래량 판정 불가 (국장 장외)", False
    if not is_kr and not _us_market_open(now_kst):
        return "⚪ 거래량 판정 불가 (미장 장외)", False
    try:
        if code:
            res = requests.get(f"{SCANNER_URL}/api/vol/{code}.KQ", timeout=8, headers=_SCANNER_HEADERS)
            j = res.json()
            if not j.get("ok"):
                res = requests.get(f"{SCANNER_URL}/api/vol/{code}.KS", timeout=8, headers=_SCANNER_HEADERS)
                j = res.json()
        else:
            res = requests.get(f"{SCANNER_URL}/api/vol/{ticker.upper()}", timeout=8, headers=_SCANNER_HEADERS)
            j = res.json()
        avg = j.get("avg_volume_50") or 0
    except Exception:
        return None, False
    if not avg:
        return None, False
    session_ratio = _session_elapsed_ratio(now_kst) if is_kr else _session_elapsed_ratio_us(now_kst)
    if session_ratio is None:
        return "⚪ 거래량 판정 불가 (장 시작 직후, 표본 부족)", False
    raw_ratio = (cur_volume / session_ratio) / avg
    raw_pct = int(raw_ratio * 100)
    if is_kr:
        # v2.23: naive 시간비례 외삽은 장초반일수록 실제 종가거래량 대비
        # 크게 과대추정한다(실측: 20분 경과 시 중앙값 3.27배) — VOLUME_PROJECTION_BIAS로
        # 보정. 미국장은 세션 구조가 달라 별도 실측 전까지 원시값 그대로 둔다.
        elapsed_min = now_kst.hour * 60 + now_kst.minute - 9 * 60
        factor = _bias_correction_factor(elapsed_min)
        ratio = raw_ratio / factor
        pct = int(ratio * 100)
        label = "추정"
        raw_note = f" (원시 {raw_pct}%)"
        early_warn = " (장초반 — 변동폭 큼)" if elapsed_min <= 80 else ""
    else:
        ratio, pct, label, raw_note, early_warn = raw_ratio, raw_pct, "예상", "", ""
    if ratio >= 1.5:
        tag = f"🟢 거래량 확증 {label} {pct}%{raw_note}{early_warn}"
    elif ratio >= 1.0:
        tag = f"🟡 거래량 애매 {label} {pct}%{raw_note}{early_warn}"
    else:
        tag = f"🔴 거래량 부족 {label} {pct}%{raw_note} — 가짜 돌파 의심{early_warn}"
    return tag, True


_pivot_near = set()      # 접근 예고 발송 기록
# v2.28(사용자 지시 — 2026-09-09 사고 수정): {포지션id: {"date": 마지막
# 관측 날짜, "ticker":.., "stages": {'stop','2R','3R',...}}} 발송 기록.
# 예전엔 순수 in-memory라(값도 set뿐) 오늘처럼 4회 재시작하면 그때마다
# 빈 dict로 리셋 → 여전히 +2R 위인 살아있는 포지션이 "처음 보는 상태"로
# 오인돼 +2R/+10R이 중복 발송됐다(3:18/3:21 두 번씩, 컨테이너 중복
# 아님 — INSTANCE_ID로 확정). 이제 _save_sent_log()로 파일 영속 +
# 재시작 시 복원(파일 하단 _sent_log_loaded 복원부 참고).
_pos_fired = {}
_pos_last_price = {}     # {포지션id: 직전 폴링(2분 전) 가격} — 급락 감지용 (v2.12)
_pos_last_price_time = {}  # {포지션id: 위 가격을 관측한 시각} — v2.15, 장외 갭 오탐 방지용
_flash_fired = {}        # {포지션id: 마지막 급락 알림 시각} — 같은 하락에 반복 알림 방지 (재시작 시 초기화)
FLASH_DROP_PCT = -5.0    # 진입 종목이 폴링 주기(2분) 사이 이 이상 빠지면 급락 알림
FLASH_COOLDOWN_MIN = 10  # 종목당 재알림 쿨다운(분)
FLASH_MAX_GAP_MIN = 5    # 직전 관측과 이 이상 벌어지면 "2분 폴링"이 아니라 장외 공백이므로 급락판정 skip


def check_positions():
    """진입중 포지션의 R 진행률 감시 (v2.1) — 2분마다.
    +2R: 절반 익절 + 손절 본전 이동 안내 / +3R 이상: 마일스톤 / 손절가 터치: 실행 알림.
    각 이벤트는 포지션당 1회만.
    v2.12: 폴링 주기(2분) 사이 -5% 이상 급락하면 별도 급락 알림(반복 쿨다운 10분).
    R마일스톤과 달리 "짧은 시간 급변"이 신호라 며칠에 걸친 하락과는 구분해야 해서
    직전 폴링 가격(_pos_last_price)과만 비교한다 — entry/stop 대비가 아님."""
    now = datetime.now(KST).strftime("%H:%M:%S")
    today = datetime.now(KST).strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/positions", timeout=10, headers=_SCANNER_HEADERS)
        positions = res.json().get("positions", [])
    except Exception as e:
        print(f"[{now}] 포지션 조회 실패: {e}")
        return
    if not positions:
        return
    print(f"[{now}] 포지션 R 감시: {len(positions)}종목")
    for p in positions:
        pid = p.get("id")
        entry, stop = p.get("entry"), p.get("stop")
        ticker = p.get("ticker")
        if not pid or not ticker or not entry or not stop or stop >= entry:
            continue
        # v2.15: 장외면 스킵 — 급락 감지가 "직전 폴링 대비" 비교라 장외
        # 고정가를 반복 비교하면 무의미하고, 폴링 재개 시점(개장 직후) 가격
        # 변화를 "2분 새 급락"으로 오탐할 위험도 있음. R마일스톤/손절도 마찬가지로
        # 실시간 가격 전제이므로 장중에만 평가.
        _is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open() if _is_kr else _us_market_open()):
            continue
        data = get_stock_data(ticker)
        if not data:
            continue
        price = data["price"]
        cur = data["currency"]
        name = p.get("name") or ticker
        rec = _pos_fired.setdefault(pid, {"date": today, "ticker": ticker, "stages": set()})
        rec["date"] = today   # 관측될 때마다 갱신 — 아래 정리(살아있는 목록에 없으면 삭제)의 근거
        fired = rec["stages"]
        r_now = (price - entry) / (entry - stop)

        # 🔻 급락 감지 (v2.12): 직전 폴링(2분 전) 대비 -5% 이상 하락.
        # v2.15: 직전 관측이 FLASH_MAX_GAP_MIN(5분)보다 오래됐으면(장 마감 공백,
        # 봇 재시작 등) 비교 자체를 skip — 그 사이 정상적인 갭이 "2분 새 급락"으로
        # 오탐되는 걸 방지. 가격/시각은 항상 최신으로 갱신해 다음 비교 기준을 만듦.
        prev_price = _pos_last_price.get(pid)
        prev_time = _pos_last_price_time.get(pid)
        now_dt0 = datetime.now(KST)
        _pos_last_price[pid] = price
        _pos_last_price_time[pid] = now_dt0
        gap_ok = prev_time is not None and (now_dt0 - prev_time).total_seconds() <= FLASH_MAX_GAP_MIN * 60
        if prev_price and prev_price > 0 and gap_ok:
            drop_pct = (price - prev_price) / prev_price * 100
            if drop_pct <= FLASH_DROP_PCT:
                last_fire = _flash_fired.get(pid)
                now_dt = datetime.now(KST)
                if not last_fire or (now_dt - last_fire).total_seconds() >= FLASH_COOLDOWN_MIN * 60:
                    _flash_fired[pid] = now_dt
                    send_telegram("\n".join([
                        "🔻 <b>급락 감지</b>",
                        "",
                        f"종목: <b>{name}</b> ({ticker})",
                        f"{format_price(prev_price, cur)} → <b>{format_price(price, cur)}</b> ({round(drop_pct, 1)}%, 2분 폴링 기준)",
                        f"현재 {round(r_now, 2)}R",
                        "",
                        "뉴스/공시 확인 후 대응하세요. 셋업 붕괴면 손절가 전이라도 이탈 검토.",
                    ]))
                    print(f"  🔻 {name} 급락 {round(drop_pct, 1)}% ({prev_price}→{price})")

        # 🛑 손절가 터치
        if price <= stop and "stop" not in fired:
            fired.add("stop")
            _save_sent_log()   # v2.28
            send_telegram("\n".join([
                "🛑 <b>손절가 도달 — 실행하세요</b>",
                "",
                f"종목: <b>{name}</b> ({ticker})",
                f"현재가: <b>{format_price(price, cur)}</b> ≤ 손절 {format_price(stop, cur)}",
                f"현재 {round(r_now, 2)}R",
                "",
                "규칙: -1R = 손절. 협상 없음. 종료 사유 기록까지가 시스템.",
            ]))
            print(f"  🛑 {name} 손절 도달 {price} <= {stop}")
            continue

        # 💰 +2R: 절반 익절 + 본전 이동
        if r_now >= 2 and "2R" not in fired:
            fired.add("2R")
            _save_sent_log()   # v2.28
            send_telegram("\n".join([
                "💰 <b>+2R 도달 — 절반 익절 + 손절 본전 이동</b>",
                "",
                f"종목: <b>{name}</b> ({ticker})",
                f"현재가: <b>{format_price(price, cur)}</b> (진입 {format_price(entry, cur)})",
                f"진행: <b>+{round(r_now, 2)}R</b>",
                "",
                "① 절반 익절 → 시스템 월급 확정",
                "② 나머지 손절을 진입가로 이동 → 프리 트레이드",
                "③ 이후 10/21일선 트레일링 — 러너는 조급하게 걷지 않기",
                "실행 후 일지에 부분청산 기록하세요.",
            ]))
            print(f"  💰 {name} +2R 도달 ({round(r_now, 2)}R)")
            continue

        # 🏔 +3R 이상 마일스톤 (각 1회)
        if r_now >= 3:
            ms = f"{int(r_now)}R"
            if ms not in fired:
                fired.add(ms)
                _save_sent_log()   # v2.28
                send_telegram("\n".join([
                    f"🏔 <b>+{int(r_now)}R 마일스톤</b> — 러너가 달리는 중",
                    "",
                    f"종목: <b>{name}</b> ({ticker})",
                    f"현재가: <b>{format_price(price, cur)}</b> · <b>+{round(r_now, 2)}R</b>",
                    "",
                    "행동: 없음. 10/21일선 종가 이탈 전까지 보유.",
                ]))
                print(f"  🏔 {name} +{int(r_now)}R")

    # v2.28(사용자 지시 [1] "하루 지나면 정리"): 날짜 경과 대신 "지금 살아있는
    # 목록에 없음"을 기준으로 정리 — pid는 저널 id(생성 시각 기반)라 재사용
    # 안 되므로 재등장 오판 위험이 없고, 날짜 유예(예: 1일)를 두면 연휴
    # 동안 열려있던 포지션까지 잘못 지워질 수 있어(장이 안 열려 관측 자체가
    # 없었을 뿐) 더 안전하다. 응답 자체가 성공했을 때만(이 지점 도달) 비교.
    live_pids = {pp.get("id") for pp in positions if pp.get("id")}
    stale_pids = [k for k in _pos_fired if k not in live_pids]
    if stale_pids:
        for k in stale_pids:
            del _pos_fired[k]
        _save_sent_log()


_gate_last = {"suggest": None}

# ── v2.7: 게이트 캐시 + 알림 헤더 ──
_gate_cache = {"ts": 0, "data": None}
_GATE_CACHE_TTL = 300      # 5분. 알림마다 API 때리지 않게.
_GATE_EMOJI = {
    "confirmed": "🟢 확인된 상승",
    "pressure": "🟡 조정 압박",
    "correction": "🔴 조정",
}


def get_gate(force=False):
    """스캐너 /api/market/gate 조회 (5분 캐시). 실패 시 옛 캐시 또는 None."""
    now = _time.time()
    if not force and _gate_cache["data"] and now - _gate_cache["ts"] < _GATE_CACHE_TTL:
        return _gate_cache["data"]
    try:
        res = requests.get(f"{SCANNER_URL}/api/market/gate", timeout=15, headers=_SCANNER_HEADERS)
        j = res.json()
        if not j.get("ok"):
            return _gate_cache["data"]
    except Exception as e:
        print(f"[게이트] 조회 실패: {e}")
        return _gate_cache["data"]
    _gate_cache["ts"] = now
    _gate_cache["data"] = j
    return j


def _gate_line(ticker):
    """알림 헤더용 시장 게이트 한 줄. 종목 시장(KR/US)에 맞는 게이트 사용.
    한국 종목 → 코스피/코스닥 중 나쁜 쪽, 미국 종목 → S&P/나스닥 중 나쁜 쪽.
    노출 %가 아니라 오픈 리스크 상한(R)을 보여준다 (R설정에 이미 있는 규칙).
    반환: 문자열 (실패 시 None)."""
    j = get_gate()
    if not j:
        return None
    is_kr = bool(_kr_code(ticker))
    gate = j.get("gate_kr") if is_kr else j.get("gate_us")
    max_r = j.get("max_open_r_kr") if is_kr else j.get("max_open_r_us")
    if not gate:
        return None
    idx = j.get("indices") or {}
    codes = ("KOSPI", "KOSDAQ") if is_kr else ("^GSPC", "^IXIC")
    parts = []
    for code in codes:
        v = idx.get(code)
        if not v:
            continue
        d = v.get("dist_days")
        dtxt = "분산?" if d is None else f"분산{d}"   # None=판정불가 (0 아님)
        parts.append(f"{v['label']} {dtxt}")
    em = _GATE_EMOJI.get(gate, gate)
    line = f"[시장] {em} · {' · '.join(parts)}"
    if gate == "correction":
        line += "\n         신규 진입 0 — 관찰만"
    else:
        line += f"\n         신규 오픈 리스크 상한 {max_r}R"
    return line


def check_market_gate():
    """시장 게이트 자동 제안 감시 (v2.7) — 30분마다, 4개 지수.
    제안이 바뀌는 순간(특히 FTD 발생 → 🟢) 텔레그램 알림."""
    j = get_gate(force=True)
    if not j:
        return
    sug = j.get("suggest")
    if not sug or sug == _gate_last["suggest"]:
        _gate_last["suggest"] = sug
        return
    prev = _gate_last["suggest"]
    _gate_last["suggest"] = sug
    if prev is None:
        return   # 봇 시작 직후 첫 관측은 알림 없이 기억만
    lines = [
        "📢 <b>시장 게이트 제안 변경</b>",
        "",
        f"{_GATE_EMOJI.get(prev, prev)} → <b>{_GATE_EMOJI.get(sug, sug)}</b>",
        f"근거: {j.get('why', '')}",
        "",
        "<b>지수별</b>",
    ]
    idx = j.get("indices") or {}
    # v2.25: 서버(pullback v5.163+)가 지수 조회 실패 시 직전 판정을 유지하며
    # stale/stale_age_sec을 얹어 보낸다(성공 응답·구버전 서버엔 없음 → .get()
    # 으로 안전하게 무시됨). 72h 초과 폴백은 stale 없이 indices[code]=None +
    # why에 사유가 담겨온다.
    stale = j.get("stale")
    stale_age_sec = j.get("stale_age_sec") or 0
    for code in ("KOSPI", "KOSDAQ", "^GSPC", "^IXIC"):
        v = idx.get(code)
        if v and stale:
            prev_em = _GATE_EMOJI.get(v.get("gate"), "")[:2]
            hours = stale_age_sec // 3600
            lines.append(
                f"· <b>{v['label']}</b> ⚪ 조회 실패 — 직전 {prev_em} 유지 ({hours}시간)"
            )
            continue
        if not v:
            lines.append(f"· {code}: {j.get('why') or '조회 실패'}")
            continue
        d = v.get("dist_days")
        dtxt = "판정불가(거래량없음)" if d is None else f"분산 {d}개"
        raw = v.get("dist_raw")
        detail = ""
        if raw is not None and d is not None and raw != d:
            drops = []
            if v.get("dist_pre_ftd"):
                drops.append(f"FTD전 {v['dist_pre_ftd']}")
            if v.get("dist_expired"):
                drops.append(f"5%만료 {v['dist_expired']}")
            if drops:
                detail = f" (원시 {raw} − {', '.join(drops)})"
        ftd_txt = ""
        if v.get("ftd"):
            ftd_txt = f" · FTD {v['ftd_days_ago']}일전"
        elif v.get("in_correction"):
            ftd_txt = f" · 반등 {v.get('rally_day')}일차"
        vs = v.get("vol_source")
        vsrc = f" [거래량:{vs}]" if vs and vs != "index" else ""
        lines.append(
            f"· <b>{v['label']}</b> {_GATE_EMOJI.get(v['gate'], '')[:2]} "
            f"{dtxt}{detail}{ftd_txt}{vsrc}"
        )
    lines += [
        "",
        f"한국 종목: {_GATE_EMOJI.get(j.get('gate_kr'), '?')} (상한 {j.get('max_open_r_kr')}R)",
        f"미국 종목: {_GATE_EMOJI.get(j.get('gate_us'), '?')} (상한 {j.get('max_open_r_us')}R)",
    ]
    if j.get("ftd"):
        lines += ["", "🔔 FTD 확인 — 시험 매수 0.5R 1~2건부터. 풀사이즈 금지."]
    cur = j.get("current")
    if cur and cur != sug:
        lines += ["", f"현재 설정({_GATE_EMOJI.get(cur, cur)})과 다름 — 스캐너 일지 탭에서 [적용] 확인하세요."]
    send_telegram("\n".join(lines))
    print(f"[게이트] {prev} → {sug}")


def weekly_report():
    """주간 리포트 (v2.2) — 일요일 09:00 KST.
    주말 루틴의 자동화: 주간 R·승패·충동 카운트·진입중 포지션."""
    try:
        res = requests.get(f"{SCANNER_URL}/api/journal", timeout=30, headers=_SCANNER_HEADERS)
        rows = res.json()
        if isinstance(rows, dict):
            rows = rows.get("journal", rows.get("rows", []))
    except Exception as e:
        print(f"[주간리포트] 일지 조회 실패: {e}")
        return
    from datetime import timedelta
    now = datetime.now(KST)
    week_start = (now - timedelta(days=now.weekday() + 7)).strftime("%Y-%m-%d")  # 지난 월요일
    week_end = (now - timedelta(days=1)).strftime("%Y-%m-%d")                    # 어제(토)
    wins = losses = impulse = 0
    r_sum = 0.0
    open_pos = []
    for r in rows if isinstance(rows, list) else []:
        status = r.get("status") or "entered"
        if status == "entered" and r.get("result_r") == "":
            open_pos.append(r.get("name") or r.get("ticker") or "?")
            continue
        if (r.get("category") or "추세추종") == "관찰":
            continue
        d = r.get("closed_date") or r.get("last_checked") or r.get("date") or ""
        if not (week_start <= d <= week_end):
            continue
        try:
            rv = float(r.get("result_r"))
        except (TypeError, ValueError):
            continue
        r_sum += rv
        wins += rv > 0
        losses += rv < 0
        reason = (r.get("exit_reason") or r.get("closed_reason") or "")
        impulse += "충동" in str(reason)
    total = wins + losses
    lines = [
        "📊 <b>주간 리포트</b>",
        f"{week_start} ~ {week_end}",
        "",
        f"종료 매매: {total}건 (승 {wins} / 패 {losses})",
        f"주간 합계: <b>{'+' if r_sum > 0 else ''}{round(r_sum, 2)}R</b>",
        f"충동 청산: {impulse}건" + (" ⚠️" if impulse else " ✅"),
        f"진입중: {len(open_pos)}종목" + (f" ({', '.join(open_pos[:5])})" if open_pos else ""),
        "",
        "주말 루틴: 섹터 탭 주도업종 확인 · 관찰 리스트 정리 · CSV 백업",
    ]
    if total == 0:
        lines.insert(4, "(이번 주 종료 매매 없음 — 🔴 게이트면 그게 정상)")
    send_telegram("\n".join(lines))
    print("[주간리포트] 발송")


_dist_fired = {}         # {포지션id: 마지막 경고한 봉 날짜(v2.30, 이전엔 발송일)} — 봉당 1회만


def check_distribution():
    """보유 종목 분산(매도) 신호 감시 (v2.4) — 매일 16:10 KST(종가 확정 후).
    진입 종목이 분산 danger면 ⚠️ 알림. 같은 종목 봉당 1회만(v2.30 — 평가한
    봉 날짜 키, 이전엔 발송일 키라 휴장일에 같은 봉으로 재발송됐음).

    v2.15: schedule.every().day는 주말도 그대로 실행돼서, 주말 16:10에
    돌면 금요일 종가 그대로인 데이터를 "오늘자"로 다시 평가 → 이미
    금요일에 알림 나간 종목이 (날짜 키가 바뀌었다는 이유만으로) 토/일
    각각 또 알림 나가는 구조였음(피벗 돌파와 같은 계열 버그). 주말 스킵."""
    now = datetime.now(KST)
    if now.weekday() >= 5:
        return
    today = now.strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/positions", timeout=10, headers=_SCANNER_HEADERS)
        positions = res.json().get("positions", [])
    except Exception as e:
        print(f"[분산] 포지션 조회 실패: {e}")
        return
    for p in positions:
        pid = p.get("id")
        ticker = p.get("ticker")
        if not pid or not ticker:
            continue
        code = _kr_code(ticker)
        q = f"{code}.KQ" if code else ticker
        try:
            res = requests.get(f"{SCANNER_URL}/api/dist/{q}", timeout=10, headers=_SCANNER_HEADERS)
            j = res.json()
            if not j.get("ok") and code:
                res = requests.get(f"{SCANNER_URL}/api/dist/{code}.KS", timeout=10, headers=_SCANNER_HEADERS)
                j = res.json()
        except Exception:
            continue
        if not j.get("ok") or j.get("level") != "danger":
            continue
        # v2.30: 중복 방지 키 = 평가한 봉 날짜(pullback bar_date). 발송일 키는
        # 휴장일(2026-09-25 추석)에 같은 09-23 봉을 재평가해 날짜만 바뀐
        # 같은 경고를 또 보냈다. bar_date가 없으면(pullback 구버전) 발송일로
        # 폴백 — pullback이 bar_date를 주도록 배포된 뒤에도 이 로그가 찍히면 버그.
        bar_key = j.get("bar_date")
        if not bar_key:
            print(f"[분산] ⚠️ bar_date 없음 — 발송일 키로 폴백 ({ticker})")
            bar_key = today
        if _dist_fired.get(pid) == bar_key:    # 이 봉으로 이미 경고함
            continue
        _dist_fired[pid] = bar_key
        _save_sent_log()   # v2.28
        name = p.get("name") or ticker
        sigs = j.get("signals", [])
        detail = j.get("detail", {})
        send_telegram("\n".join([
            "⚠️ <b>분산 경고 — 보유 종목 매도 신호</b>",
            "",
            f"종목: <b>{name}</b> ({ticker})",
            f"신호: {', '.join(sigs)}",
            f"당일 {detail.get('day_ret_pct', '?')}% · 거래량 {detail.get('vol_ratio', '?')}배",
            "",
            "기관 매도 신호가 감지됐어요. 규칙 점검:",
            "· +2R 넘었으면 이미 절반 익절했는지",
            "· 남은 물량 트레일링 손절(10/21일선) 확인",
            "· 셋업 훼손이면 손절가 전이라도 이탈 검토 (BHE 교훈)",
        ]))
        print(f"  ⚠️ {name} 분산 danger: {sigs}")


_ma_break_fired = {}     # {포지션id: 날짜} — 이평 이탈 하루 1회
_ma_near_fired = {}      # {티커: 날짜} — 이평 접근 하루 1회


def _get_ma(ticker):
    """스캐너에서 종목 이평값 받기. 실패 시 None."""
    code = _kr_code(ticker)
    for q in ([f"{code}.KQ", f"{code}.KS"] if code else [ticker]):
        try:
            res = requests.get(f"{SCANNER_URL}/api/ma/{q}", timeout=8, headers=_SCANNER_HEADERS)
            j = res.json()
            if j.get("ok"):
                return j
        except Exception:
            continue
    return None


def check_ma_break():
    """보유 종목 이평 이탈 감시 (v2.5) — 매일 16:10 KST(종가 확정 후).
    진입 종목이 10/21(20)일선을 오늘 종가로 하향 이탈하면 트레일링 손절 알림.
    +2R 이후 러너 관리용 — 종가 기준이라 장중 페이크에 안 속음.

    v2.15: check_distribution과 같은 이유로 주말 스킵 추가 — schedule
    라이브러리가 주말도 그대로 실행해서, 금요일 종가로 이미 알림 나간
    종목이 토/일에 날짜 키만 바뀌어 또 알림 나가는 구조였음."""
    now = datetime.now(KST)
    if now.weekday() >= 5:
        return
    today = now.strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/positions", timeout=10, headers=_SCANNER_HEADERS)
        positions = res.json().get("positions", [])
    except Exception as e:
        print(f"[이평이탈] 조회 실패: {e}")
        return
    for p in positions:
        pid = p.get("id"); ticker = p.get("ticker")
        if not pid or not ticker or _ma_break_fired.get(pid) == today:
            continue
        ma = _get_ma(ticker)
        if not ma:
            continue
        name = p.get("name") or ticker
        cur = "KRW" if _kr_code(ticker) else "USD"
        # 10일선 먼저(더 민감), 없으면 20일선
        broke = None
        if ma.get("broke10"):
            broke = ("10일선", ma.get("ma10"))
        elif ma.get("broke20"):
            broke = ("20일선", ma.get("ma20"))
        if not broke:
            continue
        _ma_break_fired[pid] = today
        _save_sent_log()   # v2.28
        line, maval = broke
        send_telegram("\n".join([
            f"📉 <b>{line} 이탈 — 트레일링 손절 검토</b>",
            "",
            f"종목: <b>{name}</b> ({ticker})",
            f"종가 {format_price(ma.get('close'), cur)} < {line} {format_price(maval, cur)}",
            "",
            "러너 관리 규칙:",
            "· +2R 넘겨 본전 이동한 물량이면 → 이탈 시 트레일링 청산",
            "· 아직 초기 진입이면 → 손절가와 함께 판단",
            "· 종가 이탈이라 장중 페이크 아님 (신뢰도 높음)",
        ]))
        print(f"  📉 {name} {line} 이탈")


def check_ma_near():
    """관찰 종목 이평 지지 접근 감시 (v2.5) — 장중 2분마다.
    관찰(watch) 종목이 20/50일선 ±1% 안에 들어오면 '지지선 접근' 알림.
    ※ 진입 신호 아님 — 반등일(양봉+거래량) 확인은 사용자 몫. 참고용 관찰 알림."""
    now = datetime.now(KST)
    today = now.strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/pending", timeout=10, headers=_SCANNER_HEADERS)
        pending = res.json().get("pending", [])
    except Exception as e:
        # v2.27(사용자 지시 [2]): 조용한 실패 금지 — 사유·시각 로그.
        print(f"[관찰접근] /api/watch/pending 조회 실패 ({now.strftime('%H:%M:%S')}): {e}")
        return
    for w in pending:
        ticker = w.get("ticker")
        # 관찰 카테고리만 (대기=피벗 돌파 감시는 별도)
        if not ticker or (w.get("category") or w.get("cat")) != "관찰":
            continue
        if _ma_near_fired.get(ticker) == today:
            continue
        # v2.15: 장외면 스킵 — 이평값 자체는 일봉 기준이라 장중에도 안 바뀌지만,
        # 새벽/주말에 "지지 접근" 알림이 뜨는 건 타이밍상 무의미해서 실시간
        # 알림류와 동일하게 장중에만 발송.
        _is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open() if _is_kr else _us_market_open()):
            continue
        ma = _get_ma(ticker)
        if not ma:
            continue
        name = w.get("name") or ticker
        cur = "KRW" if _kr_code(ticker) else "USD"
        # 20일선 또는 50일선 ±1% 접근 (아직 이탈 전 = 지지 테스트)
        near = None
        for w_ma in (20, 50):
            d = ma.get(f"dist{w_ma}_pct")
            if d is not None and -1.0 <= d <= 1.5 and not ma.get(f"below{w_ma}"):
                near = (f"{w_ma}일선", ma.get(f"ma{w_ma}"), d)
                break
        if not near:
            continue
        _ma_near_fired[ticker] = today
        _save_sent_log()   # v2.28
        line, maval, d = near
        _lines = [
            f"🎯 <b>{line} 지지 접근 — 관찰</b>",
            "",
            f"종목: <b>{name}</b> ({ticker})",
            f"현재 {format_price(ma.get('close'), cur)} · {line} {format_price(maval, cur)} ({d:+.1f}%)",
            "",
            "눌림목 진입 준비:",
            "· 지지선 찍고 반등일(양봉+거래량 회복) 확인 후 진입",
            "· 지금 사는 건 떨어지는 칼 — 반등 확인이 먼저",
        ]
        _gl = _gate_line(ticker)          # v2.7: 게이트를 알림 안에
        if _gl:
            _lines = [_gl, ""] + _lines
        send_telegram("\n".join(_lines))
        print(f"  🎯 {name} {line} 접근 ({d:+.1f}%)")

    # v2.27(사용자 지시 [1]): check_my_tracker()는 여기 얹지 않고 별도
    # schedule.every(2).minutes로 분리 등록(파일 하단). v2.26 당시엔 "새
    # 스케줄러 만들지 마라"는 지시로 여기 얹었으나, /api/watch/pending
    # 실패 시 이 함수가 조용히 return(바로 아래 except)해버려서 내 추적
    # 체크까지 같이 막히는 게 발견돼 분리함.



# ── 🧱 보유 종목 바닥선(저점관리 기준선) 알림 (v2.54) ─────────────
# 사용자 지시 2026-11-10 "내가 보유한 종목 바닥가가 오면 알림받는걸 먼저만들자. 알림봇으로".
# 스캐너 v5.378 GET /api/lowpoint/held-floors = 보유(토스 잔고 + 저점 매매 기록) × 저점관리 행(기준선 active_line).
HELD_FLOOR_NEAR_PCT = 3.0     # 기준선 +3% 안이면 "접근" — AI 어림값(측정 근거 없음, 사용자에게 고지)
_held_floor_fired = {}        # {code: {"date": "YYYY-MM-DD", "kinds": ["near"|"touch"]}} — 종목·종류별 하루 1회


def held_floor_decide(row, price, fired_kinds):
    """→ "touch"(현재가 ≤ 기준선) | "near"(≤ 기준선×(1+3%)) | None. 순수 함수.
    이미 이탈 중(state=broken)인 종목은 매일 반복 알림이 되므로 장중 알림 없이 아침 요약에만 둔다.
    오늘 "touch"를 보냈으면 더 안 보내고, "near"만 보냈으면 "touch"는 한 번 더 보낸다."""
    if not row.get("has_floor") or row.get("state") == "broken" or not price or price <= 0:
        return None
    line = row.get("active_line")
    if not line or line <= 0 or "touch" in fired_kinds:
        return None
    if price <= line:
        return "touch"
    if price <= line * (1 + HELD_FLOOR_NEAR_PCT / 100) and "near" not in fired_kinds:
        return "near"
    return None


def _held_cur(row):
    return "USD" if row.get("mkt") == "US" else "KRW"


def format_held_floor_alert(row, price, kind):
    """보유 종목 기준선 접근·도달 알림 본문(HTML)."""
    cur = _held_cur(row)
    line = row["active_line"]
    d = (price / line - 1) * 100
    head = "🧱 <b>보유 종목 기준선 도달(장중)</b>" if kind == "touch" else f"🧱 <b>보유 종목 기준선 접근 (+{HELD_FLOOR_NEAR_PCT:g}% 안)</b>"
    name = html.escape(str(row.get("name") or row.get("code")))
    lines = [head, "", f"종목: <b>{name}</b> ({html.escape(str(row.get('code')))})",
             f"현재 {format_price(price, cur)} · 기준선 {format_price(line, cur)} ({d:+.1f}%)"]
    fl = row.get("floor_line")
    if fl and abs(fl - line) > 1e-9:
        lines.append(f"원래 바닥선 {format_price(fl, cur)}")
    hit = row.get("hit") or {}
    if hit.get("bar_date"):
        lines.append(f"신호: {'주봉' if hit.get('tf') == 'week' else '월봉'} {html.escape(str(hit['bar_date']))}")
    avg = row.get("avg_price")
    if avg:
        lines.append(f"평단 {format_price(avg, cur)} ({(price / avg - 1) * 100:+.1f}%)")
    lines += ["", "· 장중 가격이다 — 지킴/이탈 판정은 종가로 한다", "· 저점매매는 손절 없음 · 평단 −50%면 같은 수량 물타기"]
    return "\n".join(lines)


def format_held_floor_digest(payload):
    """아침 요약 — 감시 중인 보유 종목과 바닥선이 없는 종목을 둘 다 적는다(조용한 0건 금지)."""
    rows = (payload or {}).get("rows") or []
    labels = (payload or {}).get("state_label") or {}
    reason = {"no_row": "추적 전", "no_hit": "저점 신호 없음", "no_floor": "바닥선 없음", "no_data": "시세 없음"}
    with_f = [r for r in rows if r.get("has_floor")]
    without = [r for r in rows if not r.get("has_floor")]
    lines = [f"🧱 <b>보유 종목 바닥선 감시</b> · {len(with_f)}/{len(rows)}종목"]
    if not rows:
        lines.append("보유 종목 없음(토스 동기화·저점 매매 기록 기준)")
    for r in sorted(with_f, key=lambda x: (x.get("dist_pct") is None, x.get("dist_pct") or 0)):
        cur = _held_cur(r)
        dist = r.get("dist_pct")
        st = labels.get(r.get("state"), r.get("state") or "")
        lines.append(f"· {html.escape(str(r.get('name') or r.get('code')))} 기준선 {format_price(r['active_line'], cur)}"
                     + (f" · 종가 {format_price(r['last_close'], cur)}" if r.get("last_close") else "") + (f" ({dist:+.1f}%)" if dist is not None else "") + f" · {html.escape(st)}")
    if without:
        lines.append("바닥선 없음: " + ", ".join(f"{html.escape(str(r.get('name') or r.get('code')))}({reason.get(r.get('reason'), r.get('reason'))})"
                                              for r in without))
    if (payload or {}).get("checked_at"):
        lines.append(f"<i>저점관리 추적 {html.escape(str(payload['checked_at'])[:16])}</i>")
    return "\n".join(lines)


def _fetch_held_floors():
    try:
        res = requests.get(f"{SCANNER_URL}/api/lowpoint/held-floors", timeout=15, headers=_SCANNER_HEADERS)
        j = res.json()
    except Exception as e:
        print(f"[보유 바닥선] 조회 실패 ({datetime.now(KST).strftime('%H:%M:%S')}): {e}")
        return None
    if not j.get("ok"):
        print(f"[보유 바닥선] 응답 오류: {j}")
        return None
    return j


def check_held_floors():
    """v2.54 — 장중 2분마다. 보유 종목 현재가가 저점관리 기준선 +3% 안/아래로 오면 종목·종류별 하루 1회 알림."""
    if not (_kr_market_open() or _us_market_open()):
        return
    j = _fetch_held_floors()
    if not j:
        return
    today = datetime.now(KST).strftime("%Y-%m-%d")
    for row in j.get("rows") or []:
        if not row.get("has_floor"):
            continue
        is_us = row.get("mkt") == "US"
        if not (_us_market_open() if is_us else _kr_market_open()):
            continue
        code = str(row.get("code") or "")
        rec = _held_floor_fired.get(code)
        kinds = rec["kinds"] if rec and rec.get("date") == today else []
        if "touch" in kinds:
            continue
        base = code.upper().split(".")[0]
        q = _get_stock_data_yahoo(code) if is_us else get_kr_quote_naver(base)
        price = (q or {}).get("price")
        kind = held_floor_decide(row, price, kinds)
        if not kind:
            continue
        _held_floor_fired[code] = {"date": today, "kinds": kinds + [kind]}
        _save_sent_log()
        send_telegram(format_held_floor_alert(row, price, kind))
        print(f"  🧱 {row.get('name')} 기준선 {kind} ({price})")


def held_floor_digest():
    """v2.54 — 매일 08:52 KST 감시 목록 요약(바닥선 없는 보유 종목도 적는다)."""
    j = _fetch_held_floors()
    if j:
        send_telegram(format_held_floor_digest(j))
        print(f"[보유 바닥선] 요약 {j.get('n_with_floor')}/{j.get('n')}종목")


# ── 💥 조용하던 종목 거래량 폭발 (v2.55) ───────────────────────────
# 사용자 지시 2026-11-10 "거래량이 마르고 조용하던 종목이 어는날 거래량이 터졌을때, 그거잡을수있어?" → 시점 c(장중+마감), 대상 c(KR+US).
# 스캐너 v5.379 GET /api/quiet-surge?market=kr|us&mode=intraday|close. 판정 숫자는 전부 스캐너 쪽(quiet_surge.py, AI 어림값·측정 전).
QUIET_SURGE_SLOTS = [   # (슬롯, 시장, 모드, 시간대, 시작 HH:MM) — 시작부터 30분 안의 첫 폴링에서 1회
    ("kr-10", "kr", "intraday", "KST", "10:00"),
    ("kr-13", "kr", "intraday", "KST", "13:00"),
    ("kr-close", "kr", "close", "KST", "20:15"),     # KR 애프터 종료(20:00)·확정(20:10) 뒤
    ("us-1030", "us", "intraday", "ET", "10:30"),
    ("us-1300", "us", "intraday", "ET", "13:00"),
    ("us-close", "us", "close", "ET", "16:30"),
]
QUIET_SURGE_WINDOW_MIN = 30
_quiet_surge_fired = {}   # {"슬롯:날짜" 또는 "close-kr:세션날짜": True}


def quiet_surge_due(now_kst, fired):
    """지금 돌아야 할 슬롯 → [(키, 슬롯, 시장, 모드)]. 그 시장 시간대 기준 평일·시작~+30분, 아직 안 보낸 것만. 순수 함수."""
    out = []
    for slot, market, mode, tzname, hm in QUIET_SURGE_SLOTS:
        local = now_kst if tzname == "KST" else now_kst.astimezone(ET)
        if local.weekday() >= 5:
            continue
        h, m = map(int, hm.split(":"))
        start = h * 60 + m
        cur = local.hour * 60 + local.minute
        if not (start <= cur < start + QUIET_SURGE_WINDOW_MIN):
            continue
        key = f"{slot}:{local.strftime('%Y-%m-%d')}"
        if key not in fired:
            out.append((key, slot, market, mode))
    return out


def _qs_link(ticker):
    tk = str(ticker or "").upper()
    code = tk[:-3] if tk.endswith((".KS", ".KQ")) else tk
    return f'<a href="{stock_url(tk)}">{html.escape(tk)}</a>'


def format_quiet_surge(payload):
    """→ 텔레그램 본문 또는 None(장중 0건은 안 보낸다 — 로그만). 마감은 0건이어도 보낸다(조용한 0건 금지)."""
    p = payload or {}
    market, mode = p.get("market"), p.get("mode")
    cur = "USD" if market == "us" else "KRW"
    hits, follows = p.get("hits") or [], p.get("followups") or []
    mk = "미국" if market == "us" else "국내"
    if mode == "intraday":
        if not hits:
            return None
        head = f"💥 <b>조용하던 종목 거래량 폭발 — {mk} 장중</b> (장 {p.get('elapsed_pct')}% 경과 · 잠정)"
    else:
        head = f"💥 <b>조용하던 종목 거래량 폭발 — {mk} 마감</b> ({html.escape(str(p.get('session_date')))} 확정)"
    lines = [head, ""]
    if not hits:
        lines.append(f"오늘 폭발 0건 (대상 {p.get('n_checked')}종목)")
    for r in hits[:15]:
        chg = r.get("change_pct")
        lines.append(f"· <b>{html.escape(str(r.get('name')))}</b> {_qs_link(r.get('ticker'))} {format_price(r['close'], cur)}"
                     + (f" ({chg:+.1f}%)" if chg is not None else "")
                     + f" · 거래량 {r['surge_ratio']:.1f}배{'(장중 환산)' if mode == 'intraday' else ''} · 직전 20일 {r['quiet_ratio']:.2f}")
    if len(hits) > 15:
        lines.append(f"…외 {len(hits) - 15}종목")
    if mode == "close" and follows:
        lines += ["", "<b>며칠 전 폭발 → 그 뒤 거래량</b> (폭발 전 20일 평균 대비 · 종가는 폭발일 대비)"]
        for f in follows[:15]:
            after = " · ".join(f"D+{k + 1} ×{a['vol_x']:.1f} ({a['close_vs_surge_pct']:+.1f}%)" for k, a in enumerate(f.get("after") or []))
            lines.append(f"· {html.escape(str(f.get('name')))} {_qs_link(f.get('ticker'))} {html.escape(str(f.get('date'))[5:])} {f['surge_ratio']:.1f}배 → {after}")
    lines += ["", "· 직전 20일 = 그 앞 60일 대비 거래량(0.6 이하 = 조용했다)",
              "· 장중 값은 잠정 — 종가 확정 후 판단 · 돌파 성패는 다음 며칠 거래량으로",
              "· 측정 전 관심 신호"]
    return "\n".join(lines)


def check_quiet_surge():
    """v2.55 — 2분마다 슬롯을 확인해 해당 시각에만 스캐너를 부른다. 마감은 세션 날짜로 한 번 더 중복을 막는다(휴장일 재발송 방지)."""
    now = datetime.now(KST)
    for key, slot, market, mode in quiet_surge_due(now, _quiet_surge_fired):
        try:
            res = requests.get(f"{SCANNER_URL}/api/quiet-surge", params={"market": market, "mode": mode},
                               timeout=180, headers=_SCANNER_HEADERS)
            p = res.json()
        except Exception as e:
            print(f"[거래량 폭발] {slot} 조회 실패 ({now.strftime('%H:%M:%S')}): {e} — 다음 폴링에 재시도")
            continue
        if not p.get("ok"):
            print(f"[거래량 폭발] {slot} 응답 오류: {p}")
            continue
        _quiet_surge_fired[key] = True
        if p.get("reason") == "no_session_bar":
            print(f"[거래량 폭발] {slot} 세션 봉 없음(휴장·캐시 낡음) — 발송 안 함")
            _save_sent_log()
            continue
        if mode == "close":
            skey = f"close-{market}:{p.get('session_date')}"
            if skey in _quiet_surge_fired:
                print(f"[거래량 폭발] {slot} 세션 {p.get('session_date')} 이미 보냄 — 건너뜀")
                _save_sent_log()
                continue
            _quiet_surge_fired[skey] = True
        _save_sent_log()
        msg = format_quiet_surge(p)
        if msg:
            send_telegram(msg)
        print(f"[거래량 폭발] {slot} 폭발 {p.get('n_hits')} · 후속 {len(p.get('followups') or [])} · 대상 {p.get('n_checked')}")

# ── 📌 내 추적 트리거 알림 (v2.26) ──────────────────────────────
# pullback 저널의 my_trigger_price/my_trigger_dir(pullback v5.220)을
# 읽어 방향에 맞게 도달하면 1회 발송. 대상은 "📌 내 추적" 보드가 보여주는
# 것과 정확히 같음(status가 pending 또는 watch이고 my_trigger_price가
# 있는 레코드 전부) — 관찰 종료(status가 다른 값으로 바뀜)되면 다음
# 폴링부터 자동으로 대상에서 빠진다(매번 /api/journal을 새로 읽으므로
# 별도 취소 로직 불필요, 사용자 지시 [2] 후반부).
_my_tracker_sent = {}   # v2.26: {ticker: 마지막 발송 날짜(YYYY-MM-DD)} — 종목당 하루 1회.
# 재시작 후 복원(.update)은 파일 하단에서 _sent_log_loaded가 정의된 뒤
# 한다 — 여기서 바로 부르면 아직 없는 이름이라 NameError(모듈 최상단
# 코드는 위→아래로 순서대로 실행됨, 함수 본문과 달리 늦은 바인딩이 아님).


def check_my_tracker():
    """v2.27부터 독립 스케줄(파일 하단 schedule.every(2).minutes)로 직접
    돈다 — check_ma_near()의 /api/watch/pending 실패가 이 체크까지 막는
    문제(v2.26 때는 얹혀 있었음)를 없애기 위해 분리(사용자 지시 [1]).
    KR/US 세션 판정은 기존 _kr_market_open/_us_market_open 그대로
    재사용(KR 09:00~15:30 KST, US는 09:30~16:00 ET를 KST로 환산하면
    서머타임 포함 22:30~05:00대)."""
    now = datetime.now(KST)
    today = now.strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/journal", timeout=15, headers=_SCANNER_HEADERS)
        journal = res.json()
        if not isinstance(journal, list):
            print(f"[내추적] 저널 응답이 리스트가 아님 ({now.strftime('%H:%M:%S')}): {type(journal)}")
            return
    except Exception as e:
        print(f"[내추적] 저널 조회 실패 ({now.strftime('%H:%M:%S')}): {e}")
        return

    checked = 0
    reached_count = 0
    for r in journal:
        ticker = r.get("ticker")
        trigger = r.get("my_trigger_price")
        status = r.get("status") or "entered"
        if not ticker or trigger is None or status not in ("pending", "watch"):
            continue
        if _my_tracker_sent.get(ticker) == today:
            continue
        is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open(now) if is_kr else _us_market_open(now)):
            continue
        d = get_stock_data(ticker)
        if not d:
            continue
        checked += 1
        price = d["price"]
        currency = d["currency"]
        direction = "below" if r.get("my_trigger_dir") == "below" else "above"   # 기본 above(v5.220과 동일 마이그레이션 규칙)
        reached = (price <= trigger) if direction == "below" else (price >= trigger)
        if not reached:
            continue
        reached_count += 1
        _my_tracker_sent[ticker] = today
        _save_sent_log()   # v2.26
        name = r.get("name") or ticker
        arrow = "▼이하" if direction == "below" else "▲이상"
        lines = [
            f"📌 <b>{name} 도달</b>",
            f"{format_price(trigger, currency)} {arrow} → 현재 {format_price(price, currency)}",
        ]
        sc = r.get("scenario")
        if sc and sc.get("levels"):
            lv = sc["levels"]
            parts = []
            if lv.get("support") is not None:
                parts.append(f"지지 {format_price(lv['support'], currency)}")
            if lv.get("invalidation") is not None:
                parts.append(f"무효 {format_price(lv['invalidation'], currency)}")
            if parts:
                lines.append(" / ".join(parts))
        send_telegram("\n".join(lines))
        print(f"  📌 {name} 트리거 도달({direction}) {price} vs {trigger}")

    # v2.27(사용자 지시 [3]): 도달 0건이어도 "돌았다"는 사실 자체를 로그로 남김.
    print(f"[내추적] {now.strftime('%H:%M:%S')} 조회 {checked}건 · 도달 {reached_count}건")


# ── 눌림 지지 진입 알림 (v2.14) ──────────────────────────────
# 기존 🚀피벗돌파와 별개의 알림 유형. RS90+ · U/D1.5+ · 주봉10EMA ±2% 이내인
# "강한 종목의 얕은 눌림"만 골라서 "지지 확인 후 진입" 알림 — 지금 사라는
# 뜻이 아니라 지지 캔들(양봉+거래량 회복)을 기다리라는 준비 신호.
# 스캐너 /api/pullback-signal/{ticker}(v5.04 신규)에서 RS 백분위·U/D·주봉
# 10EMA·ATR%·월봉 되돌림을 받아오고, 게이트 임계값 판정은 여기(봇)에서 —
# 운영하면서 튜닝하기 쉽게 하려는 의도.
_pullback_fired = {}      # {포지션id: 마지막 발송 날짜} — 같은 관찰종목 하루 1회
PULLBACK_RS_MIN = 90
# v2.15: PULLBACK_UD_MIN(예전 1.5) 게이트 제거 — ~/pullback 스캐너 쪽 측정
# (2026-08 U/D Volume Ratio 조사, v5.57~v5.58)에서 U/D 비율의 방향이 성과와
# 역상관/0비트로 나와 게이트로 쓸 근거가 없다고 결론남. 필터링엔 안 쓰고
# 참고 수치로만 메시지에 남김(아래 "RS {rs} · U/D {ud}" 줄).
PULLBACK_NEAR_PCT = 2.0       # 주봉10EMA ±2% 이내면 "근접"
PULLBACK_BREAK_PCT = -3.0     # 10EMA 아래로 이만큼 넘게 이탈하면 붕괴로 보고 제외


def _get_pullback_signal(ticker):
    """스캐너 /api/pullback-signal 조회. 한국 종목은 접미사(.KQ/.KS) 둘 다
    시도(_get_ma와 동일 패턴 — 저널에 접미사 없이 등록된 구 레코드 대비)."""
    code = _kr_code(ticker)
    for q in ([f"{code}.KQ", f"{code}.KS"] if code else [ticker]):
        try:
            res = requests.get(f"{SCANNER_URL}/api/pullback-signal/{q}", timeout=8, headers=_SCANNER_HEADERS)
            j = res.json()
            if j.get("ok"):
                return j
        except Exception:
            continue
    return None


def check_pullback_support():
    """눌림 지지 진입 알림 — 장중 2분마다. 관찰(watch) 종목 중 RS90+ ·
    U/D1.5+ · 주봉10EMA ±2% 이내(단 -3% 넘게 이탈한 붕괴 종목은 제외)인
    것만 "지지 확인 후 진입" 알림. 자동 진입(대기→진입 플립) 로직을 타지
    않음 — 관찰 상태 그대로 유지해 R 통계를 오염시키지 않는다."""
    now = datetime.now(KST)
    today = now.strftime("%Y-%m-%d")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/pending", timeout=10, headers=_SCANNER_HEADERS)
        pending = res.json().get("pending", [])
    except Exception as e:
        print(f"[눌림지지] 조회 실패: {e}")
        return
    for w in pending:
        if (w.get("category") or w.get("cat")) != "관찰":
            continue
        wid = w.get("id")
        ticker = w.get("ticker")
        if not wid or not ticker or _pullback_fired.get(wid) == today:
            continue
        # v2.15: 장외면 스킵 — check_ma_near과 동일한 이유(타이밍 무의미)
        _is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open() if _is_kr else _us_market_open()):
            continue
        sig = _get_pullback_signal(ticker)
        if not sig:
            continue
        rs = sig.get("rs_rank")
        ud = sig.get("ud_ratio")
        ema10w = sig.get("weekly_ema10")
        dist = sig.get("weekly_ema10_dist_pct")
        if rs is None or rs < PULLBACK_RS_MIN:
            continue
        if ema10w is None or dist is None or dist < PULLBACK_BREAK_PCT:
            continue     # 데이터 없음 또는 이미 붕괴(10EMA -3% 넘게 이탈)
        if not (-PULLBACK_NEAR_PCT <= dist <= PULLBACK_NEAR_PCT):
            continue     # 아직 근접 전

        _pullback_fired[wid] = today
        _save_sent_log()   # v2.28
        name = w.get("name") or ticker
        cur = "KRW" if _kr_code(ticker) else "USD"
        close = sig.get("close")
        atr_pct = sig.get("atr_pct")
        stop = round(ema10w * 0.97, 2)
        risk_pct = round((close - stop) / close * 100, 2) if close else None
        atr_ok = (risk_pct is not None and atr_pct is not None
                  and risk_pct <= atr_pct * 1.5)

        lines = [
            "📉 <b>눌림 지지 접근 — 지지 확인 대기</b>",
            "",
            f"종목: <b>{name}</b> ({ticker})",
            f"현재가: <b>{format_price(close, cur)}</b> · 주봉10EMA {format_price(ema10w, cur)} ({dist:+.1f}%)",
            f"RS {rs}" + (f" · U/D {ud} (참고용, 게이트 아님)" if ud is not None else ""),
            f"손절 참고가: {format_price(stop, cur)} (지지선 -3%)",
        ]
        if risk_pct is not None:
            lines.append(f"손절폭 {risk_pct:.1f}%" + (" ✅ ATR×1.5 이내" if atr_ok else " ⚠️ ATR×1.5 초과 — 사이즈 축소 검토"))
        if sig.get("confluence"):
            lines.append("🔀 월봉 상승분 50% 되돌림과 근접 — confluence")
        lines += [
            "",
            "⚠️ 지금 진입 아님 — 지지 캔들(양봉+거래량 회복) 확인 후 진입",
            "(관찰 상태 유지 — 자동으로 진입 처리되지 않음)",
        ]
        _gl = _gate_line(ticker)
        if _gl:
            lines = [_gl, ""] + lines
        send_telegram("\n".join(lines))
        print(f"  📉 {name} 눌림지지 접근 RS{rs} UD{ud} dist{dist:+.1f}%")


def check_pivot_breakout():
    """눌림목 스캐너의 대기(pending) 종목을 읽어, 피벗가 돌파 시 텔레그램 알림.
    스캐너 /api/watch/pending에서 {ticker, name, pivot, ...} 목록을 받아
    각 현재가가 피벗 이상이면 '돌파' 알림. 진짜 재돌파(피벗 아래로 내려갔다
    다시 올라옴)만 재알림 — 날짜와 무관.

    v2.15 버그수정: 2026-08-09 00:00 KST에 CXW/RCUS/TWLO/340570 4종목이
    동시에 "돌파" 알림 — 미장 19시간 전, 국장 32시간 전에 이미 마감된
    상태였음. 원인 두 가지 결합:
    (1) 이 함수 자체에 요일/장시간 가드가 없어서 스케줄러(매 1분)가 주말
        새벽에도 계속 돌아 스캐너의 (전 거래일 종가 그대로인) 가격으로
        피벗 비교를 반복함.
    (2) 옛 `_pivot_fired`가 {종목id: "YYYY-MM-DD"} 날짜 키였음 — 자정
        (KST 00:00)에 날짜 문자열이 바뀌면, 그 전날 이미 피벗 위였던
        종목 전부가 "아직 오늘자 기록 없음"으로 보여 다음 폴링에 한꺼번에
        재알림됨. "재돌파"가 아니라 그냥 자정이 지났을 뿐인데도.
    두 개를 각각 고침 — 종목별 시장 개장 여부로 걸러서 장외엔 아예 안
    돌게(1), `_pivot_fired`를 `_pivot_above`(마지막 관측이 피벗 위였는지)
    상태전환 방식으로 교체해 "아래→위 전이"만 알림으로 인정(2, 날짜 무관).
    부수 효과: 봇 재시작 직후에도 이미 피벗 위인 종목 전체가 "신규 돌파"로
    오인되던 문제가 같이 해결됨(처음 관측한 종목은 알림 없이 상태만 기록)."""
    # v2.29(버그수정): 아래 "_target_fired -= _stale_target" /
    # "_pivot_near -= _stale_near"(v2.28에서 추가)가 global 선언 없이
    # 들어가면서, 파이썬이 이 함수 전체에서 두 이름을 로컬 변수로 컴파일 —
    # pending 항목 전부가 이 둘에 닿기 전에 continue되는 사이클마다
    # UnboundLocalError로 크래시(1분 주기 스케줄이라 봇이 계속 재시작됨).
    # 두 이름 다 선언해야 한다 — 하나만 고치면 바로 다음 줄에서 같은 이유로 죽는다.
    global _target_fired, _pivot_near
    now = datetime.now(KST).strftime("%H:%M:%S")
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/pending", timeout=10, headers=_SCANNER_HEADERS)
        pending = res.json().get("pending", [])
    except Exception as e:
        print(f"[{now}] 대기종목 조회 실패: {e}")
        return
    if not pending:
        return
    print(f"[{now}] 피벗 돌파 감시: {len(pending)}종목")
    _today = datetime.now(KST).strftime("%Y-%m-%d")

    # ── v2.8.1 리테스트 감시 (pending 목록과 독립) ──
    # 대기 항목은 피벗 도달 시 '진입'으로 자동 전환돼 pending에서 사라진다.
    # pending 루프 안에서 리테스트를 보면 돌파한 종목이 바로 감시에서 빠지므로,
    # _pivot_state(발화 기록)를 직접 순회한다. 돌파날 놓쳐도 2차 기회 알림.
    for _wid, st in list(_pivot_state.items()):
        if st.get("retest_fired") or st.get("fired") == _today:
            continue
        _tk = st.get("ticker")
        if not _tk:
            continue
        # v2.15: 장외면 스킵 — 리테스트도 실시간 가격이어야 의미 있음
        _is_kr_tk = bool(_kr_code(_tk))
        if not (_kr_market_open() if _is_kr_tk else _us_market_open()):
            continue
        try:
            _p = float(st["pivot"])
            _d = get_stock_data(_tk)
            if not _d:
                continue
            _pr = _d["price"]
            # 피벗 -3% ~ +1.5% 구간으로 복귀 = 리테스트 존
            if _p * 0.97 <= _pr <= _p * 1.015:
                st["retest_fired"] = True
                _nm = st.get("name") or _tk
                _cur = _d["currency"]
                _st = st.get("stop")
                _lines = [
                    "🔁 <b>피벗 리테스트</b> — 2차 진입 기회",
                    "",
                    f"종목: <b>{_nm}</b> ({_tk})",
                    f"현재가: <b>{format_price(_pr, _cur)}</b> · 피벗 {format_price(_p, _cur)}",
                    f"돌파일: {st.get('fired')} (그날 진입 못 했다면 지금이 재기회)",
                ]
                if _st:
                    _lines.append(f"손절: {format_price(_st, _cur)}")
                _lines += [
                    "",
                    "· 피벗 위에서 지지받고 반등하면 진입 유효",
                    "· 피벗 -3% 아래로 깨지면 리테스트 실패 — 관망",
                ]
                _gl = _gate_line(_tk)
                if _gl:
                    _lines = [_gl, ""] + _lines
                send_telegram("\n".join(_lines))
                print(f"  🔁 {_nm} 리테스트 {_pr} ~ 피벗 {_p}")
        except Exception as _e:
            print(f"  리테스트 체크 오류 {_tk}: {_e}")

    for w in pending:
        wid = w.get("id")
        ticker = w.get("ticker")
        pivot = w.get("pivot")
        if not ticker or not pivot:
            continue

        # v2.15: 장외면 스킵 — 목표가/피벗접근/피벗돌파 전부 실시간 가격이
        # 전제라, 장 마감 후(스캐너가 전일 종가를 그대로 돌려주는 상태)엔
        # 판정 자체가 무의미. 종목마다 자기 시장(KR/US) 기준으로 판정.
        _is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open() if _is_kr else _us_market_open()):
            continue
        data = get_stock_data(ticker)
        if not data:
            continue
        price = data["price"]
        # ── 하향 목표가 도달 (v2.6) ── 눌림목 대기용.
        # 진입 목표가가 '현재가보다 낮게' 설정된 종목(RCUS $30인데 목표 $26)이,
        # 목표가까지 눌려 내려오면 "지지 도달, 반등 확인" 알림. 피벗(상향)과 반대.
        tb = w.get("target_below")
        try:
            tb = float(tb) if tb else None
        except (TypeError, ValueError):
            tb = None
        # 하향 목표 판별: 목표가(entry)가 '현재가보다 낮게' 설정 = 눌림목 대기.
        # RCUS 목표 $26 < 현재 $30 → 내려오길 기다리는 중. 이미 목표 아래로
        # 내려왔으면(price <= tb) 도달 알림. 목표가 현재가 위면 상향 대기라 skip.
        if tb and price > tb and wid not in _target_fired:
            # 목표까지 +2% 이내로 근접하면 알림 (딱 도달 전에 준비)
            if price <= tb * 1.02:
                _target_fired.add(wid)
                _save_sent_log()   # v2.28
                name = w.get("name") or ticker
                cur = data["currency"]
                stop = w.get("stop")
                _lines = [
                    "🎯 <b>목표가 도달 — 눌림목 진입 준비</b>",
                    "",
                    f"종목: <b>{name}</b> ({ticker})",
                    f"현재가: <b>{format_price(price, cur)}</b> (목표 {format_price(tb, cur)})",
                    f"손절: {format_price(stop, cur)}" if stop else "",
                    "",
                    "지지선까지 눌려 내려왔어요. 진입 규칙:",
                    "· 지지 찍고 반등일(양봉+거래량 회복) 확인 후 진입",
                    "· 지금 사는 건 떨어지는 칼 — 반등 확인 먼저",
                ]
                _gl = _gate_line(ticker)          # v2.7
                if _gl:
                    _lines = [_gl, ""] + _lines
                send_telegram("\n".join(_lines))
                print(f"  🎯 {name} 목표가 도달 {price} ≤ {tb}")
        if wid not in _pivot_near and pivot * 0.99 <= price < pivot:
            _pivot_near.add(wid)
            _save_sent_log()   # v2.28
            name = w.get("name") or ticker
            cur = data["currency"]
            _lines = [
                "⚡ <b>피벗 접근</b> — 준비",
                "",
                f"종목: <b>{name}</b> ({ticker})",
                f"현재가: <b>{format_price(price, cur)}</b> (피벗까지 {round((pivot / price - 1) * 100, 2)}%)",
                f"피벗: {format_price(pivot, cur)}",
                "",
                "돌파 시 다시 알림. 거래량 미리 확인해두세요.",
            ]
            _gl = _gate_line(ticker)          # v2.7
            if _gl:
                _lines = [_gl, ""] + _lines
            send_telegram("\n".join(_lines))
            print(f"  ⚡ {name} 피벗 접근 {price} → {pivot}")
        # v2.15: 날짜 무관 상태전환 — 아래→위로 "다시" 올라올 때만 돌파 알림.
        # (자정에 날짜가 바뀌어도 이미 피벗 위였던 종목은 재알림되지 않음 —
        # 옛 _pivot_fired의 날짜 키 리셋 버그가 여기서 원천적으로 사라짐)
        # v2.24: 히스테리시스 밴드 — pivot*DOWN ~ pivot*UP 사이는 "판단 보류"
        # 구간으로 두고 직전 상태를 그대로 유지(전이 없음, 알림 없음). 경계
        # 진동(위 주석 참조)으로 이 구간 안에서만 오가는 노이즈는 무시된다.
        _was_above = _pivot_above.get(wid)
        if price >= pivot * PIVOT_BREAK_UP_MULT:
            _now_above = True
        elif price <= pivot * PIVOT_BREAK_DOWN_MULT:
            _now_above = False
        else:
            _now_above = _was_above    # 밴드 안 — 상태 유지(전이 아님)
        _pivot_above[wid] = _now_above
        if _was_above is None:
            # 처음 관측(감시 등록 직후 or 봇 재시작 직후) — 상태만 기록하고
            # 알림은 안 보냄. 재시작 직후 이미 피벗 위인 종목 전체가
            # "신규 돌파"로 오인되는 걸 방지.
            continue
        if _now_above and not _was_above:      # 진짜 돌파(아래→위 전이)!
            # v2.8: 리테스트 감시 시작 (같은 날은 리테스트 판정 안 함)
            _pivot_state[wid] = {"pivot": float(pivot), "fired": _today, "retest_fired": False,
                                 "ticker": ticker, "name": w.get("name") or ticker,
                                 "stop": w.get("stop")}
            name = w.get("name") or ticker
            entry = w.get("entry")
            stop = w.get("stop")
            cur = data["currency"]
            lines = [
                "🚀 <b>피벗 돌파!</b> 진입 검토",
                "",
                f"종목: <b>{name}</b> ({ticker})",
                f"현재가: <b>{format_price(price, cur)}</b>",
                f"피벗: {format_price(pivot, cur)} 돌파 ✅",
            ]
            if stop:
                lines.append(f"손절: {format_price(stop, cur)}")
                # ── v2.8: 손절폭 즉시 판정 — 알림 하나로 진입 판단 끝나게 ──
                try:
                    _sw = (float(pivot) - float(stop)) / float(pivot) * 100
                    _lim = 7.0 if _kr_code(ticker) else 5.0
                    if _sw > _lim:
                        lines.append(f"🚫 손절폭 {_sw:.1f}% (기준 {_lim:.0f}% 초과) — 이 자리 진입 비권장. 눌림 대기")
                    else:
                        lines.append(f"✅ 손절폭 {_sw:.1f}% (기준 {_lim:.0f}% 이내)")
                except (TypeError, ValueError, ZeroDivisionError):
                    pass
            # 거래량 확증 (v2.3, v2.23 편향보정): 실시간 누적 거래량 시간보정 → 추정 거래량비
            # vol_data_available: 거래량이 우호적이라는 뜻이 아니라 판정 가능 여부일 뿐
            # (v2.24, 옛 이름 vok가 "우호적"으로 오독되기 쉬웠음) — 우호/비우호 등급은 vtag 안에.
            vtag, vol_data_available = volume_confirm(ticker, data.get("volume"), datetime.now(KST))
            lines.append("")
            if vol_data_available:
                lines.append(vtag)
            else:
                lines.append("⚠️ 거래량은 HTS에서 직접 확인 (전일 동시간 대비)")
            lines.append("피벗 +2% 추격 금지")
            lines.append(f"시각: {_fmt_time_dual(with_date=True)}")
            _gl = _gate_line(ticker)          # v2.7: 게이트를 알림 안에 (헤더)
            if _gl:
                lines = [_gl, ""] + lines
            send_telegram("\n".join(lines))
            print(f"  🚀 {name} 피벗돌파 {price} >= {pivot}")

    # v2.28(사용자 지시 [1][3]): _target_fired/_pivot_near 정리 — 대기목록
    # (pending)에서 사라진 wid는 이미 진입 전환됐거나 관찰 종료된 것이라
    # 더 지켜볼 이유가 없다. _pos_fired와 같은 "지금 살아있는 목록에
    # 없으면 삭제" 기준(날짜 유예 없음 — pending 이탈은 즉시 확정적 사실).
    live_wids = {ww.get("id") for ww in pending if ww.get("id")}
    _stale_target = _target_fired - live_wids
    _stale_near = _pivot_near - live_wids
    if _stale_target or _stale_near:
        _target_fired -= _stale_target
        _pivot_near -= _stale_near
        _save_sent_log()


def check_alerts():
    now = datetime.now(KST).strftime("%H:%M:%S")
    print(f"[{now}] 가격 확인 중...")
    for a in alerts:
        if a["triggered"]:
            continue
        data = get_stock_data(a["ticker"])
        if not data:
            continue
        price = data["price"]
        print(f"  {a['ticker']}: 현재 {price} / 목표 {a['condition']} {a['target']}")
        fired = (a["condition"] == "above" and price >= a["target"]) or \
                (a["condition"] == "below" and price <= a["target"])
        if fired:
            a["triggered"] = True
            direction = "도달 🚀" if a["condition"] == "above" else "하락 📉"
            msg = (f"🔔 <b>주식 알림 발동!</b>\n\n"
                   f"종목: <b>{a['ticker']}</b>\n"
                   f"현재가: <b>{format_price(price, data['currency'])}</b>\n"
                   f"목표가 {format_price(a['target'], data['currency'])} {direction}\n"
                   f"시각: {_fmt_time_dual(with_date=True)}")
            send_telegram(msg)

_opening_surge_fired_date = None   # 오늘 이미 발송했는지 (같은 날 중복 방지)


def check_opening_surge():
    """장 시작 10분 돈 유입(거래량 급증) 알림 (v2.13) — 09:10 KST 1회.
    스캐너 /api/opening-surge를 호출해 유니버스 전체 중 평소 대비 거래량이
    급증(기본 3배↑)한 종목만 텔레그램으로 보낸다. 주말은 스킵.
    스케줄러가 09:10에 정확히 안 맞아 여러 번 걸릴 수 있어 날짜별 1회만 발송."""
    global _opening_surge_fired_date
    now = datetime.now(KST)
    if now.weekday() >= 5:
        print("[장초반 급증] 주말이라 건너뜀")
        return
    today = now.strftime("%Y-%m-%d")
    if _opening_surge_fired_date == today:
        return
    try:
        res = requests.get(f"{SCANNER_URL}/api/opening-surge", timeout=60, headers=_SCANNER_HEADERS)
        j = res.json()
        hits = j.get("hits", [])
    except Exception as e:
        print(f"[장초반 급증] 조회 실패: {e}")
        return
    _opening_surge_fired_date = today
    _save_sent_log()   # v2.28
    # v2.30: 휴장일(2026-09-25 추석)엔 오늘 봉이 없어 직전 거래일 하루치
    # 거래량이 "장 시작 10분치"로 계산돼 996~4235배 급증이 발송됐다.
    # pullback v5.287이 오늘 봉 없는 종목을 제외하고 사유를 준다 — 사유가
    # 오면 hits 유무와 무관하게 발송 안 함.
    if j.get("reason") == "no_today_bar":
        print(f"[장초반 급증] 오늘 봉 없음(휴장/캐시 낡음, 제외 {j.get('n_stale_excluded')}종목) — 발송 안 함")
        return
    if not hits:
        print("[장초반 급증] 급증 종목 없음")
        return
    lines = [
        "💸 <b>장 시작 10분 — 돈 유입 급증 종목</b>",
        "",
        "평소(50일 평균) 대비 거래량이 시간보정 기준 3배 이상인 종목이에요.",
        "",
    ]
    for h in hits[:10]:
        lines.append(
            f"· <b>{h['name']}</b> ({h['ticker']}) {h['change_pct']:+.1f}% "
            f"· 평소대비 <b>{h['surge_ratio']}배</b> · 거래대금 {h['value_eok']:,.0f}억"
        )
    lines += [
        "",
        "※ 진입 신호 아님 — 왜 돈이 몰렸는지(뉴스/공시) 확인 후 판단하세요.",
        f"시각: {_fmt_time_dual(now)}",
    ]
    send_telegram("\n".join(lines))
    print(f"  💸 장초반 급증 {len(hits)}종목 발송")


# ── 발송 기록 파일 저장 (v2.19, 사용자 지시) ──────────────────────────
# v2.28(사용자 지시 — 2026-09-09 사고 수정): 애초 "포지션/피벗류는
# 재시작하면 어차피 자연 복구된다"고 판단해 _moneyflow_sent/_jongga_sent
# 만 파일화했었는데, 그 "자연 복구"가 실제로는 "다 잊어버리고 다시 판정을
# 시작한다"는 뜻이었다 — R마일스톤처럼 조건이 여러 폴링에 걸쳐 계속
# 참인 종류는 재시작마다 "새로 발견"돼 중복 발송으로 이어졌다(오늘
# 4회 재시작 · +2R/+10R 중복 발송 실사고, 컨테이너 중복은 INSTANCE_ID로
# 배제 확인). 이제 "이미 보냈다" 기록류 전부를 이 파일에 같이 저장한다
# (전수 확인 결과는 각 dict 선언부 주석 참고 — _gate_last/_pivot_above/
# _pivot_state는 "재시작 시 처음 관측으로 취급해 알림을 안 보냄"이라는
# 자체 안전장치가 이미 있어 이 부류의 버그가 없음, 그대로 둠).
# Railway 볼륨(DATA_DIR 환경변수, 웹서비스처럼 볼륨 마운트가 있으면)
# 우선, 없으면 /tmp — worker dyno라 재배포 시 컨테이너가 새로 뜨는 건
# pullback과 동일하지만, 최소한 "같은 배포 안에서 재시작"(크래시 후
# 자동 재기동 등)에는 살아남아 그 사이의 중복 발송을 막는다.
def _sent_log_path():
    d = os.environ.get("DATA_DIR", "/tmp")
    try:
        os.makedirs(d, exist_ok=True)
    except OSError:
        d = "/tmp"
    return os.path.join(d, "sent_log.json")


_SENT_LOG_PATH = _sent_log_path()


def _load_sent_log():
    if os.path.exists(_SENT_LOG_PATH):
        try:
            with open(_SENT_LOG_PATH, encoding="utf-8") as f:
                data = json.load(f)
                return data if isinstance(data, dict) else {}
        except (ValueError, OSError):
            return {}
    return {}


def _save_sent_log():
    try:
        tmp = _SENT_LOG_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({
                "moneyflow_sent": _moneyflow_sent, "jongga_sent": _jongga_sent,
                "toss_sync_sent": _toss_sync_sent,
                "my_tracker_sent": _my_tracker_sent,   # v2.26
                # v2.28: dict key(pid/wid)는 원래 int지만 JSON object key는
                # 항상 문자열로 직렬화된다 — 복원 시 _restore_id_keyed()가
                # 다시 int로 되돌린다(안 하면 실시간 int 키와 안 맞아
                # 복원된 기록이 조용히 무시됨).
                "pos_fired": {str(pid): {"date": rec.get("date"), "ticker": rec.get("ticker"),
                                          "stages": list(rec.get("stages") or [])}
                              for pid, rec in _pos_fired.items()},
                "target_fired": list(_target_fired),
                "pivot_near": list(_pivot_near),
                "ma_near_fired": _ma_near_fired,     # 티커(문자열) 키라 변환 불필요
                "held_floor_fired": _held_floor_fired,   # v2.54 코드(문자열) 키
                "quiet_surge_fired": _quiet_surge_fired,  # v2.55
                "pullback_fired": _pullback_fired,
                "dist_fired": _dist_fired,
                "ma_break_fired": _ma_break_fired,
                "opening_surge_fired_date": _opening_surge_fired_date,
            }, f, ensure_ascii=False)
        os.replace(tmp, _SENT_LOG_PATH)
    except OSError as e:
        print(f"[발송기록] 저장 실패: {e}")


_moneyflow_sent = {}  # v2.17: {market: 마지막으로 발송한 daykey} — 재발송 방지.
                      # v2.19: 파일로도 저장(_save_sent_log) — 재시작 후에도 유지.


def check_money_flow():
    """💰 돈의 흐름 데일리 리포트 알림 (v2.17, 사용자 지시). pullback 앱이
    장마감 후 생성해 저장하는 GET /api/moneyflow/{market}/summary를
    폴링해서, 아직 안 보낸 날짜의 리포트가 있으면 텔레그램으로 요약 발송.
    1단계 계산만 있거나 AI 요약 JSON 파싱 실패(error 필드 있음) 시엔
    조용히 스킵하고 다음 폴링에서 재시도 — 완성될 때까지 기다리는 게
    목적이라 실패를 알림으로 띄우지 않는다.

    v2.19(사용자 지시): pullback API의 trading_day 필드(v5.99 — 주말+
    공휴일 정적 목록 기준)로 비개장일 리포트는 스킵. 이 함수는 원래
    자체 요일 가드가 없었는데(10분 지속폴링이라 "완성될 때까지 기다림"
    설계) trading_day가 False면 애초에 완성될 정상 리포트가 아니므로
    같은 이유로 스킵 — 필드 없으면(구 배포) fail-open으로 기존 동작."""
    for market, label in (("kr", "KR"), ("us", "US")):
        try:
            res = requests.get(f"{SCANNER_URL}/api/moneyflow/{market}/summary", timeout=15, headers=_SCANNER_HEADERS)
            j = res.json()
        except Exception as e:
            print(f"[돈의흐름] {market} 조회 실패: {e}")
            continue
        date = j.get("date")
        if j.get("error") or not date:
            continue
        if j.get("trading_day") is False:   # v2.19
            continue
        if _moneyflow_sent.get(market) == date:
            continue
        try:
            date_disp = datetime.strptime(date, "%Y-%m-%d").strftime("%-m/%-d")
        except ValueError:
            date_disp = date
        strong = j.get("strong_themes") or []
        weak = j.get("weak_themes") or []
        lines = [
            f"💰 <b>돈의 흐름 — {label} {date_disp}</b>",
            "",
            "강세: " + (" / ".join(strong) if strong else "(없음)"),
            "약세: " + (" / ".join(weak) if weak else "(없음)"),
        ]
        final = j.get("final_sentence")
        if final:
            lines += ["", f"📝 오늘 한 문장: {final}"]
        lines += ["", f"전문: {j.get('url') or SCANNER_URL + '/moneyflow'}"]
        send_telegram("\n".join(lines))
        _moneyflow_sent[market] = date
        _save_sent_log()   # v2.19
        print(f"[돈의흐름] {market} {date} 발송 완료")


_jongga_sent = {}  # v2.18: {'date': 마지막으로 발송한 날짜} — 재발송 방지.
                   # v2.19: 파일로도 저장(_save_sent_log) — 재시작 후에도 유지.

# v2.19: 시작 시 파일에서 발송 기록 복원 — 둘 다 선언된 뒤에 로드해야
# _load_sent_log()가 채워준 값을 정확히 반영(선언 순서 그대로 덮어쓰기 방지).
_sent_log_loaded = _load_sent_log()
_moneyflow_sent.update(_sent_log_loaded.get("moneyflow_sent") or {})
_jongga_sent.update(_sent_log_loaded.get("jongga_sent") or {})
if _sent_log_loaded:
    print(f"[발송기록] 복원: moneyflow={_moneyflow_sent} jongga={_jongga_sent}")


def check_jongga():
    """🇰🇷 종가베팅 후보 알림 (v2.18, 사용자 지시). pullback 앱의
    GET /api/jongga/candidates(v5.97)를 평일 14:48경 1회 폴링해서, 오늘
    후보가 있으면 텔레그램으로 발송. check_money_flow(v2.17)와 같은
    구조(API 폴링 → 포맷 → 날짜 키로 재발송 방지 → 발송) — 다만 저건
    10분 간격 지속 폴링(리포트 완성 시점을 못 예측해서)이고, 이건
    pullback 쪽 스냅샷이 14:40~15:00 사이 1회 확정되는 걸 알고 있어
    check_distribution/check_ma_break(v2.4/2.5, 매일 16:10 KST)처럼
    schedule.every().day.at()로 고정 시각 1회만 건다.
    후보 0개 또는 API 에러/스냅샷 없음(ok=False)은 조용히 스킵 — 침묵
    자체는 실패가 아니라 정상 동작(사용자 지시 2·3번).

    v2.19(사용자 지시): 자체 주말 가드(weekday>=5)는 그대로 유지하고,
    pullback API의 trading_day 필드(v5.99 — 주말+공휴일 정적 목록 기준)로
    공휴일까지 추가로 걸러 이중 확인. trading_day 필드가 아직 없는(구
    배포) 응답이면 None이라 걸러지지 않고 기존처럼 동작(fail-open)."""
    now = datetime.now(KST)
    if now.weekday() >= 5:
        return
    today = now.strftime("%Y-%m-%d")
    if _jongga_sent.get("date") == today:
        return
    try:
        res = requests.get(f"{SCANNER_URL}/api/jongga/candidates", timeout=15, headers=_SCANNER_HEADERS)
        j = res.json()
    except Exception as e:
        print(f"[종가베팅] 조회 실패: {e}")
        return
    if not j.get("ok"):
        return
    if j.get("trading_day") is False:   # v2.19: pullback이 공휴일이라고 확인해주면 스킵
        return
    candidates = j.get("candidates") or []
    if not candidates:
        return
    lines = [f"🌆 <b>오늘의 종가베팅 후보 {len(candidates)}개</b>", ""]
    for c in candidates:
        name = c.get("name") or c.get("ticker") or "?"
        chg = c.get("change_pct")
        rank = c.get("turnover_rank")
        chg_str = f"+{chg}%" if chg is not None else "?"
        rank_str = f"{rank}위" if rank is not None else "?"
        lines.append(f"{name} ({chg_str}, 거래대금 {rank_str})")
    lines += ["", "⏰ 15:20 동시호가 전 진입 · 익일 시초~9:05 전량 매도"]
    send_telegram("\n".join(lines))
    _jongga_sent["date"] = today
    _save_sent_log()   # v2.19
    print(f"[종가베팅] {today} {len(candidates)}건 발송 완료")


_toss_sync_sent = {}   # v2.20: {ip: 마지막으로 발송한 날짜(YYYY-MM-DD)} — 같은 IP 하루 1회만.
_toss_sync_sent.update(_sent_log_loaded.get("toss_sync_sent") or {})   # v2.20: 재시작 후 복원
_my_tracker_sent.update(_sent_log_loaded.get("my_tracker_sent") or {})   # v2.26: 재시작 후 복원


# v2.28(사용자 지시 [1][3] — 2026-09-09 사고 수정): pid/wid는 원래 int인데
# JSON object key는 항상 문자열로 저장되므로, 복원 시 되돌리지 않으면
# 실시간 코드의 int 키(예: p.get("id"))와 안 맞아 복원된 기록이 조용히
# 무시된다(파일엔 있는데 dedup은 다시 처음부터 — 딱 오늘 사고와 같은
# 증상이 재발). 정수로 안 바뀌는 키(비정상 데이터)는 원문 그대로 둔다.
def _restore_id_keyed(d):
    out = {}
    for k, v in (d or {}).items():
        try:
            out[int(k)] = v
        except (TypeError, ValueError):
            out[k] = v
    return out


for _pid, _rec in (_sent_log_loaded.get("pos_fired") or {}).items():
    try:
        _pid_key = int(_pid)
    except (TypeError, ValueError):
        _pid_key = _pid
    _pos_fired[_pid_key] = {"date": _rec.get("date"), "ticker": _rec.get("ticker"),
                             "stages": set(_rec.get("stages") or [])}
_target_fired.update(_sent_log_loaded.get("target_fired") or [])   # 리스트 원소는 JSON 왕복해도 int 유지(딕셔너리 키만 문자열화됨)
_pivot_near.update(_sent_log_loaded.get("pivot_near") or [])
_ma_near_fired.update(_sent_log_loaded.get("ma_near_fired") or {})   # 티커(문자열) 키라 변환 불필요
_held_floor_fired.update(_sent_log_loaded.get("held_floor_fired") or {})   # v2.54
_quiet_surge_fired.update(_sent_log_loaded.get("quiet_surge_fired") or {})   # v2.55
_pullback_fired.update(_restore_id_keyed(_sent_log_loaded.get("pullback_fired")))
_dist_fired.update(_restore_id_keyed(_sent_log_loaded.get("dist_fired")))
_ma_break_fired.update(_restore_id_keyed(_sent_log_loaded.get("ma_break_fired")))
if _sent_log_loaded.get("opening_surge_fired_date"):
    _opening_surge_fired_date = _sent_log_loaded["opening_surge_fired_date"]
if _sent_log_loaded:
    print(f"[발송기록] 복원(v2.28): pos_fired={len(_pos_fired)} target_fired={len(_target_fired)} "
          f"pivot_near={len(_pivot_near)} ma_near_fired={len(_ma_near_fired)} "
          f"pullback_fired={len(_pullback_fired)} dist_fired={len(_dist_fired)} "
          f"ma_break_fired={len(_ma_break_fired)} opening_surge_fired_date={_opening_surge_fired_date}")


def check_toss_sync():
    """💼 토스 포지션 동기화 실패(IP 미허용) 알림 (v2.20, 사용자 지시).
    pullback의 GET /api/positions(v5.104)가 sync_error 필드를 준다 — 토스
    Open API가 맥 로컬의 현재 공인 IP를 허용 목록에서 거부(403)하면 채워지고,
    다음 성공적인 동기화 때 서버가 자동으로 지운다. 발송 로직은 이 필드의
    존재 여부만 본다 — "언제부터"(since) 계산이나 정상 여부 판정은 전부
    pullback 쪽 책임, 여기선 그대로 반영만 한다.
    sync_error 없으면 조용히 스킵(정상 상태에서 매번 조회만 하고 끝) —
    check_jongga/check_money_flow와 같은 "침묵이 곧 정상" 패턴.
    같은 ip로는 하루 1회만 발송(_toss_sync_sent, check_jongga의
    _jongga_sent와 동일한 날짜키 dedup 패턴 재사용) — 09:30/21:30
    스케줄 중 하나가 이미 오늘 이 IP로 보냈으면 다음 폴링은 스킵."""
    try:
        res = requests.get(f"{SCANNER_URL}/api/positions", timeout=15, headers=_SCANNER_HEADERS)
        j = res.json()
    except Exception as e:
        print(f"[토스동기화] 조회 실패: {e}")
        return
    # v2.26: pullback v5.222부터 TOSS_SYNC_ENABLED=false면 동기화 자체를
    # 서버가 안 돌린다(의도적 비활성 — 실패가 아님). 그 상태에선 성공적인
    # 재동기화가 다시는 안 일어나 sync_error가 영원히 안 지워지므로,
    # sync_enabled 필드(false일 때만 명시적으로 내려옴, 구버전 응답은
    # 필드 자체가 없어 None → 기존처럼 동작)로 걸러 매일 두 번 헛알림
    # 나가는 걸 막는다.
    if j.get("sync_enabled") is False:
        return
    err = j.get("sync_error")
    if not err:
        return
    ip = err.get("ip") or "확인불가"
    today = datetime.now(KST).strftime("%Y-%m-%d")
    if _toss_sync_sent.get(ip) == today:
        return
    since_raw = err.get("since")
    since_disp = since_raw or "?"
    if since_raw:
        try:
            since_disp = datetime.fromisoformat(since_raw).astimezone(KST).strftime("%m/%d %H:%M")
        except ValueError:
            pass
    send_telegram(
        f"⚠️ 토스 포지션 동기화 실패 중 — IP 미허용: {ip}\n"
        f"토스증권 → Open API → 허용 IP에 등록 필요 (since {since_disp})"
    )
    _toss_sync_sent[ip] = today
    _save_sent_log()   # v2.20
    print(f"[토스동기화] IP 미허용 알림 발송 (ip={ip})")


def check_surge():
    """급등락 감지"""
    tickers = [a["ticker"] for a in alerts]
    if MORNING_TICKERS:
        tickers += [t.strip().upper() for t in MORNING_TICKERS.split(";")]
    tickers = list(set(tickers))

    for ticker in tickers:
        # v2.15: 장외면 스킵 — 장 마감 후 change_pct는 전일 종가 대비 고정값이라
        # 매번 재조회해도 값이 안 바뀜. 게이트 없으면 폴링마다 API만 낭비.
        _is_kr = bool(_kr_code(ticker))
        if not (_kr_market_open() if _is_kr else _us_market_open()):
            continue
        data = get_stock_data(ticker)
        if not data:
            continue
        pct = data["change_pct"]
        if abs(pct) >= SURGE_THRESHOLD:
            emoji = "🚀" if pct > 0 else "📉"
            prev = prev_prices.get(ticker)
            # ✅ 이전 값과 1% 이상 차이날 때만 재알림
            if prev is None or abs(prev - pct) >= 1.0:
                prev_prices[ticker] = pct
                send_telegram(
                    f"{emoji} <b>{ticker} 급{'등' if pct > 0 else '락'} 알림!</b>\n\n"
                    f"현재가: {format_price(data['price'], data['currency'])}\n"
                    f"등락률: {pct:+.2f}%\n"
                    f"시각: {_fmt_time_dual(with_seconds=True)}"
                )
        else:
            # ✅ 급등락 구간 벗어나면 초기화 (재진입 감지용)
            prev_prices.pop(ticker, None)

def watch_digest():
    """v2.8 데일리 관찰 다이제스트 — 매 거래일 08:50 KST.

    [배경] Seulki의 반복 패턴: 스캐너에서 종목 발견 → 다음날 새 종목에 정신
    팔려 기존 관찰을 잊음 → 돌파 놓침 → 그 종목은 상승 추세를 탐.
    '다음날 다시 체크'를 사람이 아니라 봇이 매일 아침 하게 만든다.

    내용: 대기 종목 전체를 피벗 근접순으로 + 셋업 깨진 것(가격<손절) 정리 제안
    + 2주 넘게 트리거 없는 것 만료 제안. 관찰 목록을 항상 짧고 살아있게.
    """
    now = datetime.now(KST)
    if now.weekday() >= 5:      # 주말 스킵
        return
    try:
        res = requests.get(f"{SCANNER_URL}/api/watch/pending", timeout=15, headers=_SCANNER_HEADERS)
        pending = res.json().get("pending", [])
    except Exception as e:
        print(f"[다이제스트] 조회 실패: {e}")
        return
    if not pending:
        return

    near, waiting, broken, stale = [], [], [], []
    today = now.date()
    for w in pending:
        ticker = w.get("ticker")
        pivot = w.get("pivot")
        if not ticker or not pivot:
            continue
        d = get_stock_data(ticker)
        if not d:
            waiting.append((w, None, None))
            continue
        price = d["price"]
        cur = d["currency"]
        try:
            dist = (float(pivot) - price) / price * 100
        except (TypeError, ValueError, ZeroDivisionError):
            continue
        stop = w.get("stop")
        # D: 셋업 무효 — 가격이 손절선 아래 = 대기 셋업 붕괴
        try:
            if stop and price < float(stop):
                broken.append((w, price, cur))
                continue
        except (TypeError, ValueError):
            pass
        # D: 만료 제안 — 등록 후 14일 넘게 트리거 없음
        try:
            reg = datetime.strptime(w.get("date", ""), "%Y-%m-%d").date()
            if (today - reg).days > 14:
                stale.append((w, dist, cur))
                continue
        except (TypeError, ValueError):
            pass
        if 0 <= dist <= 3.0:
            near.append((w, dist, cur, price))
        else:
            waiting.append((w, dist, cur))

    near.sort(key=lambda x: x[1])
    lines = ["📋 <b>아침 관찰 다이제스트</b>", ""]
    if near:
        lines.append("🎯 <b>임박 (피벗 3% 이내)</b> — 오늘 볼 것")
        for w, dist, cur, price in near:
            lines.append(f"· <b>{w.get('name')}</b> 피벗까지 +{dist:.1f}% "
                         f"(현재 {format_price(price, cur)} → {format_price(w.get('pivot'), cur)})")
        lines.append("")
    if waiting:
        lines.append(f"⏳ 대기 {len(waiting)}종목: "
                     + " · ".join(f"{w.get('name')}({dist:+.1f}%)" if dist is not None else f"{w.get('name')}(?)"
                                  for w, dist, cur in waiting[:8]))
        lines.append("")
    if broken:
        lines.append("💔 <b>셋업 무효 — 정리 권장</b> (가격이 손절선 아래)")
        for w, price, cur in broken:
            lines.append(f"· {w.get('name')} 현재 {format_price(price, cur)} < 손절 {format_price(w.get('stop'), cur)}")
        lines.append("  → 일지에서 '무산' 처리하세요. 죽은 항목이 쌓이면 목록을 안 보게 됩니다.")
        lines.append("")
    if stale:
        lines.append(f"🗓 14일+ 무반응 {len(stale)}종목: "
                     + " · ".join(w.get('name') for w, _, _ in stale[:6])
                     + " — 셋업 재검토/정리 권장")
    send_telegram("\n".join(lines).rstrip())
    print(f"[다이제스트] 임박{len(near)} 대기{len(waiting)} 무효{len(broken)} 만료{len(stale)}")


def format_recheck_message(payload):
    """v2.50 — 스캐너 홈 달력 "재확인 종목"(/api/user-events/due) → 텔레그램 본문.
    종목 있는 일정은 종목 링크(v3.03 autolink.stock_url — KR = 스캐너 종목 페이지, 그 외 트레이딩뷰),
    메모는 그 아래 한 줄씩. 종목 없는 일정은 제목만. 일정이 없으면 None(발송 안 함).
    send_telegram이 parse_mode=HTML이라 사용자 입력은 전부 html.escape."""
    events = (payload or {}).get("events") or []
    if not events:
        return None
    date = (payload or {}).get("date") or ""
    lines = [f"📅 <b>오늘 열어볼 종목</b> · {html.escape(date)}", ""]
    for e in events:
        title = html.escape(str(e.get("title") or ""))
        tk = str(e.get("ticker") or "").upper()
        tm = e.get("time")
        head = f"<b>{html.escape(tm)}</b> " if tm else ""
        if tk:
            code = tk[:-3] if tk.endswith((".KS", ".KQ")) else tk
            url = stock_url(tk)
            lines.append(f"· {head}📌 <a href=\"{url}\">{html.escape(tk)}</a> {title}")
        else:
            lines.append(f"· {head}{title}")
        memo = str(e.get("memo") or "").strip()
        for ln in memo.splitlines():
            if ln.strip():
                lines.append(f"   ↳ {html.escape(ln.strip())}")
    return "\n".join(lines)


def check_recheck_events():
    """v2.50 — 매일 08:45 KST(주말 포함: 날짜는 사용자가 고른 것). 스캐너 달력에서
    오늘 날짜로 등록된 일정을 읽어 보낸다. 조회 실패는 로그만(다음 날 다시)."""
    try:
        res = requests.get(f"{SCANNER_URL}/api/user-events/due", timeout=15, headers=_SCANNER_HEADERS)
        payload = res.json()
    except Exception as e:
        print(f"[재확인] 조회 실패: {e}")
        return
    if not payload.get("ok"):
        print(f"[재확인] 응답 오류: {payload.get('error')}")
        return
    msg = format_recheck_message(payload)
    if msg:
        send_telegram(msg)
    print(f"[재확인] {payload.get('date')} {len(payload.get('events') or [])}건")


def format_added_message(payload):
    """v2.53 — 스캐너 v5.377 자동 일정(빗각×기준선 수렴, /api/user-events/added) → 텔레그램 본문.
    사용자 지시 2026-11-07 "빗각이랑 사이가 좁아질때(변곡점 가까이 올때) 홈화면 달력에 추가해주고 알림봇으로 알림도 보내줘. 추가되면".
    v2.83(사용자 지시 2026-11-15 "알림봇에 이게 눈에 하나도 안들어옴. 눈에 읽히기 쉽게바꿔줘"): 만나는 날짜별로 묶고, 종목마다 한 줄 —
    종가 · 빗각까지 %(돌파 거리) · 기준선까지 %(무효 거리). 빗각에 가까운 순. 스캐너 v5.383 구조 필드 conv를 쓰고, conv 없는 옛 일정은
    제목+메모 그대로. 만나는 날(일정 날짜)엔 기존 재확인 알림(format_recheck_message)이 한 번 더 보낸다. 새 일정이 없으면 None."""
    events = (payload or {}).get("events") or []
    if not events:
        return None
    WDAY = "월화수목금토일"

    def link(e):
        tk = str(e.get("ticker") or "").upper()
        code = tk[:-3] if tk.endswith((".KS", ".KQ")) else tk
        return stock_url(tk), tk, code

    def pct(a, b):
        return f"{(a / b - 1) * 100:+.1f}%"

    def row(e):
        url, tk, code = link(e)
        cv = e.get("conv") or {}
        if not all(isinstance(cv.get(k), (int, float)) and cv.get(k) for k in ("line", "base", "close")):
            title = html.escape(str(e.get("title") or tk))
            memo = str(e.get("memo") or "").strip()
            return 9e9, f"• <a href=\"{url}\">{title}</a>" + (f"\n   {html.escape(memo)}" if memo else "")
        us = cv.get("mkt") == "US"
        f = (lambda x: f"{x:,.2f}") if us else (lambda x: f"{x:,.0f}")
        name = str(cv.get("name") or code)
        name = (code if us else name.split(" - ")[0])[:14]
        flag = "🇺🇸" if us else "🇰🇷"
        c, ln, bs = cv["close"], cv["line"], cv["base"]
        to_line, to_base = ln / c - 1, bs / c - 1
        line = (f"{flag} <a href=\"{url}\"><b>{html.escape(name)}</b></a> {f(c)}\n"
                f"   ↗ 빗각 {f(ln)} ({pct(ln, c)})  ↘ 기준선 {f(bs)} ({pct(bs, c)})")
        return abs(to_line), line

    by_date = {}
    for e in events:
        by_date.setdefault(str(e.get("date") or ""), []).append(e)
    lines = [f"📐 <b>빗각×기준선 수렴</b> · 새로 {len(events)}종목 달력에 추가",
             "<i>그 주 종가가 빗각 위 = 돌파 · 기준선 아래 = 저점 무효 (자동 빗각, 검증 전)</i>"]
    for d in sorted(by_date):
        try:
            dt_ = datetime.strptime(d, "%Y-%m-%d")
            head = f"{dt_.month}/{dt_.day}({WDAY[dt_.weekday()]})"
        except ValueError:
            head = d
        rows = sorted((row(e) for e in by_date[d]), key=lambda x: x[0])
        lines += ["", f"🗓 <b>{html.escape(head)} 만남</b> · {len(rows)}종목"] + [r for _, r in rows]
    lines += ["", "<i>%는 지금 종가에서 그 선까지 거리 · 빗각에 가까운 순</i>"]
    return "\n".join(lines)


def check_added_events():
    """v2.53 — 매일 08:46 KST. 지난 24시간(직전 실행 시각부터) 스캐너가 새로 만든 수렴 일정을 보낸다.
    스캐너 추적은 07:00 KST라 그날 아침에 추가된 건 바로 이 알림에 실린다(수동 갱신으로 낮에 추가된 건 다음 날 아침).
    조회 실패는 로그만."""
    since = (datetime.now(KST) - timedelta(hours=24)).isoformat()
    try:
        res = requests.get(f"{SCANNER_URL}/api/user-events/added", params={"since": since}, timeout=15, headers=_SCANNER_HEADERS)
        payload = res.json()
    except Exception as e:
        print(f"[수렴 일정] 조회 실패: {e}")
        return
    if not payload.get("ok"):
        print(f"[수렴 일정] 응답 오류: {payload.get('error')}")
        return
    msg = format_added_message(payload)
    if msg:
        send_telegram(msg)
    print(f"[수렴 일정] {len(payload.get('events') or [])}건 (since {since})")


def morning_summary():
    """아침 9시 요약"""
    if not MORNING_TICKERS:
        return
    tickers = [t.strip().upper() for t in MORNING_TICKERS.split(";")]
    msg = f"🌅 <b>아침 시세 요약</b> ({datetime.now(KST).strftime('%Y-%m-%d')})\n\n"
    for ticker in tickers:
        data = get_stock_data(ticker)
        if data:
            emoji = "🟢" if data["change_pct"] >= 0 else "🔴"
            msg += f"{emoji} <b>{ticker}</b>: {format_price(data['price'], data['currency'])} ({data['change_pct']:+.2f}%)\n"
        else:
            crypto_data = get_crypto_data(ticker)
            if crypto_data:
                emoji = "🟢" if crypto_data["change_pct"] >= 0 else "🔴"
                msg += f"{emoji} <b>{ticker}</b>: ${crypto_data['price']:,.2f} ({crypto_data['change_pct']:+.2f}%)\n"
    send_telegram(msg)


# ── v2.31 매크로 아침 요약 — 매일 08:45 KST(주말 포함) ──────────────────
# 금리 심볼 채택 근거(2026-09-30 실조회): ^TYX/^TNX는 v8 chart가 정상 응답,
# US30YT=X/US10YT=X는 404 "No data found". ^TYX는 과거 %×10 스케일이었으나
# 지금은 % 그대로(5.594) — 혹시 ×10으로 돌아오면 _macro_fetch에서 보정.
# 전일 대비 기준: range=1d의 meta.previousClose(= 직전 정산가, 야후 화면과
# 일치). range=1y 일봉 closes[-2]는 선물의 "라이브 봉" 앞 봉이라 하루 밀린
# 값(CL=F 실측 -3.7% vs 정산 기준 -0.2%)이 나와 쓰지 않는다.
MACRO_TIME = os.environ.get("MACRO_TIME", "08:45")   # KST HH:MM
# v2.36(사용자 지시): 코스피·코스닥 추가 — 아침 메시지로 **전일 KR 마감**을 확인하려는 것.
# 심볼 채택 근거(2026-10-01 실조회): ^KS11 → KOSPI Composite Index 6,918.25,
# ^KQ11 → Kosdaq Composite Index 885.57, 둘 다 v8 chart가 meta.previousClose를 주고
# exchangeTimezoneName이 Asia/Seoul이다. 금리가 아니므로 MACRO_RATE_SYMBOLS에 넣지 않는다
# (값=소수 둘째 자리, 등락=%, 색 규칙은 기존 지수·선물과 동일한 경로를 그대로 탄다).
# 순서는 사용자 지정: 나스닥 선물 → S&P 선물 → 미국 30년 → 미국 10년 → 코스피 → 코스닥
# → 금 → WTI → 브렌트.
MACRO_SYMBOLS_RAW = os.environ.get(
    "MACRO_SYMBOLS",
    "NQ=F|나스닥100;ES=F|S&P 선물;^TYX|미국 30년;^TNX|미국 10년;"
    "^KS11|코스피;^KQ11|코스닥;GC=F|금;CL=F|WTI;BZ=F|브렌트",
)
MACRO_RETRY_SEC = int(os.environ.get("MACRO_RETRY_SEC", "60"))
MACRO_RATE_SYMBOLS = {"^IRX", "^FVX", "^TNX", "^TYX"}   # %p 변화로 표기


def _macro_symbols(raw=None):
    """'SYM|라벨;SYM|라벨' → [(SYM, 라벨)]. 라벨 생략 시 심볼 그대로."""
    out = []
    for part in (MACRO_SYMBOLS_RAW if raw is None else raw).split(";"):
        part = part.strip()
        if not part:
            continue
        sym, _, label = part.partition("|")
        out.append((sym.strip(), label.strip() or sym.strip()))
    return out


def _macro_fetch(symbol):
    """야후 v8 chart 1회 조회. 실패 시 None.
    반환: {"price", "prev_close", "is_rate", "high52", "low52"}.
    high52/low52 = 과거 1년 일봉 종가(오늘 라이브 봉 제외)의 최고/최저 —
    못 구하면 None(52주 표기 생략)."""
    headers = {"User-Agent": "Mozilla/5.0"}
    base = "https://query1.finance.yahoo.com/v8/finance/chart/"
    try:
        r = requests.get(f"{base}{symbol}?interval=5m&range=1d", headers=headers, timeout=10)
        meta = r.json()["chart"]["result"][0]["meta"]
        price = float(meta["regularMarketPrice"])
        prev = float(meta.get("previousClose") or meta["chartPreviousClose"])
    except Exception as e:
        print(f"[매크로] {symbol} 조회 실패: {e}")
        return None
    is_rate = symbol in MACRO_RATE_SYMBOLS
    if is_rate and price > 20:   # 레거시 %×10 스케일 방어
        print(f"[매크로] {symbol} 값 {price} → ×10 스케일로 보고 /10")
        price, prev = price / 10, prev / 10
    high52 = low52 = None
    try:
        r = requests.get(f"{base}{symbol}?interval=1d&range=1y", headers=headers, timeout=10)
        closes = [c for c in r.json()["chart"]["result"][0]["indicators"]["quote"][0]["close"]
                  if c is not None]
        if is_rate and closes and max(closes) > 20:
            closes = [c / 10 for c in closes]
        # 마지막 봉은 현재가가 반영된 라이브 봉 — 비교 대상에서 뺀다
        if closes and abs(closes[-1] - price) <= abs(price) * 1e-4:
            closes = closes[:-1]
        if len(closes) >= 200:   # 1년치에 한참 못 미치면 판정 안 함
            high52, low52 = max(closes), min(closes)
    except Exception as e:
        print(f"[매크로] {symbol} 52주 조회 실패(표기 생략): {e}")
    return {"price": price, "prev_close": prev, "is_rate": is_rate,
            "high52": high52, "low52": low52}


# v2.32: <pre> 고정폭 열 정렬. 열 폭(표시 칸 수, 한글=2칸)은 여기 한 곳에서만.
MACRO_COL_NAME = 12    # 이름 — 왼쪽 정렬
MACRO_COL_VALUE = 9    # 값 — 오른쪽 정렬
MACRO_COL_CHANGE = 7   # 등락 — 오른쪽 정렬
MACRO_COL_GAP = "  "   # 값·등락·52주 사이 구분


def _disp_width(text):
    """고정폭 표시 칸 수 — 동아시아 전각(W/F, 한글 포함)은 2칸."""
    return sum(2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1 for ch in text)


def _pad_left(text, width):
    """왼쪽 정렬. 폭을 넘으면 자르지 않고 그대로(그 줄만 밀림)."""
    return text + " " * max(0, width - _disp_width(text))


def _pad_right(text, width):
    return " " * max(0, width - _disp_width(text)) + text


# 줄 앞 방향 기호(텔레그램은 글자색 미지원). v2.33 🔺🔽▫️ → v2.34 🔴🔵⚪
MACRO_DIR_UP = "🔴"
MACRO_DIR_DOWN = "🔵"
MACRO_DIR_FLAT = "⚪"   # 보합·조회 실패


def format_macro_line(label, q):
    """정렬된 한 줄(이스케이프 전 평문). 맨 앞에 방향 이모지 정확히 1개
    (🔴상승/🔵하락/⚪보합·조회실패 — 모든 줄 동일 폭이라 열 정렬 유지).
    q=None이면 값 열에 '조회 실패'. 금리 값은 5.594%(v2.34 복원), 등락은 %p라 % 없음."""
    name = _pad_left(label, MACRO_COL_NAME)
    if q is None:
        return MACRO_DIR_FLAT + name + _pad_right("조회 실패", MACRO_COL_VALUE)
    price, prev = q["price"], q["prev_close"]
    if q["is_rate"]:
        delta = round(price - prev, 3) or 0.0   # -0.000 → +0.000(보합)
        value, change = f"{price:.3f}%", f"{delta:+.3f}"
    else:
        delta = round((price - prev) / prev * 100 if prev else 0.0, 2) or 0.0
        value, change = f"{price:,.2f}", f"{delta:+.2f}%"
    arrow = MACRO_DIR_UP if delta > 0 else MACRO_DIR_DOWN if delta < 0 else MACRO_DIR_FLAT
    line = (arrow + name + _pad_right(value, MACRO_COL_VALUE)
            + MACRO_COL_GAP + _pad_right(change, MACRO_COL_CHANGE))
    if q.get("high52") is not None and price >= q["high52"]:
        line += MACRO_COL_GAP + "▲52주"
    elif q.get("low52") is not None and price <= q["low52"]:
        line += MACRO_COL_GAP + "▼52주"
    return line


def format_macro_message(rows, now_kst, holiday=False):
    """rows = [(라벨, q 또는 None)]. 제목은 일반 텍스트, 본문은 <pre> 블록.
    send_telegram이 parse_mode=HTML이므로 모든 텍스트는 html.escape.
    전부 None이면 실패 메시지 1줄."""
    stamp = now_kst.strftime("%m-%d %H:%M")
    if all(q is None for _, q in rows):
        return html.escape(f"📊 매크로 조회 실패 · {stamp} KST")
    head = f"📊 매크로 · {stamp} KST"
    if holiday:
        head += " · 휴장 — 전일 값"
    body = "\n".join(format_macro_line(label, q) for label, q in rows)
    return f"{html.escape(head)}\n<pre>{html.escape(body)}</pre>"


def macro_is_holiday(rows, last_prices):
    """성공한 심볼 값이 전부 직전 발송 값과 같으면 휴장(주말 등)."""
    pairs = [(q["price"], last_prices.get(label)) for label, q in rows if q is not None]
    pairs = [(p, lp) for p, lp in pairs if lp is not None]
    return bool(pairs) and all(abs(p - lp) < 1e-9 for p, lp in pairs)


def _macro_state_path():
    return os.path.join(os.environ.get("DATA_DIR", "/tmp"), "macro_last.json")


def _macro_load_last():
    try:
        with open(_macro_state_path(), encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {}


def _macro_save_last(rows):
    last = {label: q["price"] for label, q in rows if q is not None}
    try:
        with open(_macro_state_path(), "w", encoding="utf-8") as f:
            json.dump(last, f, ensure_ascii=False)
    except Exception as e:
        print(f"[매크로] 상태 저장 실패: {e}")


def macro_report(retry=True):
    """매크로 요약 1건 발송. 전체 실패면 MACRO_RETRY_SEC 뒤 1회 재시도
    (메인 루프를 막지 않게 schedule 1회성 잡), 재시도도 전체 실패면 실패 1건."""
    rows = [(label, _macro_fetch(sym)) for sym, label in _macro_symbols()]
    now = datetime.now(KST)
    if all(q is None for _, q in rows) and retry:
        print(f"[매크로] 전체 조회 실패 — {MACRO_RETRY_SEC}초 뒤 1회 재시도")
        def _retry_once():
            macro_report(retry=False)
            return schedule.CancelJob
        schedule.every(MACRO_RETRY_SEC).seconds.do(_retry_once)
        return
    holiday = macro_is_holiday(rows, _macro_load_last())
    send_telegram(format_macro_message(rows, now, holiday=holiday))
    if any(q is not None for _, q in rows):
        _macro_save_last(rows)
    print(f"[매크로] 발송 (성공 {sum(q is not None for _, q in rows)}/{len(rows)}, 휴장={holiday})")


MORNING_AT = "07:00"     # v3.25 사용자 2026-12-16 "7시로해줘" — 아침에 흩어져 오던 것들을 이 시각에 모아 07:06에 한 통


def register_macro_schedule(sched):
    """07:00 KST 매일(주말 포함). 서버 TZ와 무관하게 Asia/Seoul 기준. v3.25부터 환경변수 MACRO_TIME은 쓰지 않는다(아침 준비 묶음 시각에 고정)."""
    return sched.every().day.at(MORNING_AT, "Asia/Seoul").do(_bundled(macro_report, evening_digest.MORNING, "macro"))   # v3.25 MACRO_TIME(08:45) → 07:00 아침 준비 묶음


# 시작 알림
# 대기종목(피벗 감시) 개수 조회 (실패해도 무시)
_pending_cnt = 0
try:
    _r = requests.get(f"{SCANNER_URL}/api/watch/pending", timeout=10, headers=_SCANNER_HEADERS)
    _pending_cnt = _r.json().get("count", 0)
except Exception:
    pass
send_telegram(
    "✅ <b>얼마냐봇 시작!</b>\n\n"
    "📌 모니터링 중인 종목:\n" +
    "\n".join([f"• {a['ticker']} {'이상' if a['condition']=='above' else '이하'} {a['target']}" for a in alerts]) +
    f"\n⚡ 급등락 기준: ±{SURGE_THRESHOLD}%\n"
    f"🚀 피벗 돌파 감시: 일지 대기종목 {_pending_cnt}개 (1분마다)\n"
    # v2.28(사용자 지시 [2]): 이 시각 근처에 "시작!" 메시지가 두 번 오면
    # 컨테이너 중복 실행 — 인스턴스ID가 다르면 확정, 같으면(우연 X) 다른
    # 원인(예: 발송 로직 자체의 중복 호출)부터 의심.
    f"🔖 인스턴스: <code>{INSTANCE_ID}</code>\n\n"
    "💬 사용방법이 궁금하면 <code>알려줘</code> 라고 보내주세요!"
)

# 스케줄
import evening_digest   # v3.23 저녁 묶음 · v3.25 아침(07:06) · 마감 전(14:51) · 저녁(20:42~21:00) 세 묶음
evening_digest.register(schedule, _send_telegram_raw)
schedule.every(30).seconds.do(check_alerts)
schedule.every(1).minutes.do(check_pivot_breakout)   # 대기종목 피벗 돌파 감시
schedule.every(2).minutes.do(check_positions)        # 진입 포지션 R 마일스톤/손절 감시 (v2.1)
schedule.every(30).minutes.do(check_market_gate)     # 시장 게이트 제안 변경 감시 (v2.2)
# v2.6 [루트 수정] 분산/이평이탈은 '완성된 일봉' 기반 판정인데 장중에 돌리고 있었음.
#   [원인] 11:00(장 시작 2h) / 15:00·15:20(종가 동시호가 15:20~15:30 전)에 실행 →
#          스캐너 캐시가 8분마다 장중 갱신되므로 c.iloc[-1]이 '미완성 일봉'.
#          슈피겐 사례: 11:00 스냅샷 -4.6%/0.31배로 danger 발동 → 종가는 +0.71%/0.57배.
#          종가 데이터였으면 is_down_day=False라 신호 자체가 안 떴음.
#   [수정] KRX 종가 확정(15:30) + 데이터 반영 여유를 두고 16:10 KST 1회만 실행.
#          미국 종목은 이 시각 기준 직전 세션이 이미 마감이라 완성 봉으로 판정됨.
schedule.every().day.at("16:10", "Asia/Seoul").do(check_distribution)  # 분산 경고 (종가 확정 후)
schedule.every().day.at("16:10", "Asia/Seoul").do(check_ma_break)      # 보유 이평 이탈 (종가 확정 후)
schedule.every(2).minutes.do(check_ma_near)                            # 관찰 이평 접근 (v2.5, 장중)
schedule.every(2).minutes.do(check_pullback_support)                   # 눌림 지지 진입 (v2.14, 장중)
schedule.every(2).minutes.do(check_quiet_surge)                        # v2.55 조용하던 종목 거래량 폭발 (KR·US 장중·마감 슬롯)
schedule.every(2).minutes.do(check_held_floors)                        # v2.54 보유 종목 기준선 접근·도달 (장중)
schedule.every().day.at("07:02", "Asia/Seoul").do(_bundled(held_floor_digest, evening_digest.MORNING, "mine"))   # v2.54 보유 종목 바닥선 감시 요약
schedule.every(2).minutes.do(check_my_tracker)                         # 내 추적 트리거 도달 (v2.27, check_ma_near에서 분리)
schedule.every().sunday.at("09:00", "Asia/Seoul").do(weekly_report)  # 주간 리포트 (v2.2)
schedule.every(5).minutes.do(check_surge)
schedule.every().day.at("07:02", "Asia/Seoul").do(_bundled(morning_summary, evening_digest.MORNING, "prices"))   # v3.25 09:00 → 07:02 아침 준비 묶음
schedule.every().day.at("07:01", "Asia/Seoul").do(_bundled(watch_digest, evening_digest.MORNING, "mine"))      # v2.8 아침 관찰 다이제스트
schedule.every().day.at("07:01", "Asia/Seoul").do(_bundled(check_recheck_events, evening_digest.MORNING, "mine"))  # v2.50 달력 재확인 종목(스캐너 /api/user-events/due)
# v3.09 꺼짐(사용자 2026-12-08 "빗각알림은 꺼줘") — schedule.every().day.at("08:46", "Asia/Seoul").do(check_added_events)  # v2.53 빗각×기준선 수렴 자동 일정(스캐너 /api/user-events/added)
# v3.25 꺼짐(거래대금 상위 10이 장 마감 정리에 들어가 겹친다 — 명령 `거래대금`은 그대로) — schedule.every().day.at("16:00", "Asia/Seoul").do(scheduled_trading_value_report)
schedule.every().day.at("09:10", "Asia/Seoul").do(check_opening_surge)  # v2.13 장 시작 10분 돈 유입 급증
schedule.every(10).minutes.do(check_money_flow)  # v2.17 돈의 흐름 데일리 리포트 발송 감시
schedule.every().day.at("14:48", "Asia/Seoul").do(_bundled(check_jongga, evening_digest.PRECLOSE, "jongga"))  # v2.18 종가베팅 후보 발송
schedule.every().day.at("09:30", "Asia/Seoul").do(check_toss_sync)  # v2.20 토스 동기화 IP 실패 감시
schedule.every().day.at("21:30", "Asia/Seoul").do(check_toss_sync)  # v2.20 (하루 2회)
register_macro_schedule(schedule)  # v2.31 매크로 아침 요약 (MACRO_TIME KST, 주말 포함)
import signal_tracker  # v2.37 코인 선물 RSI 신호 (자체 판정·Webhook·추적·09:00 NZ 요약, HTTP :$PORT)
signal_tracker.register(schedule, send_telegram)
import trendlines  # v2.56 빗각(추세선) 추적 — 장중 접근(선 ±3%) 하루 1회 · 장 마감 뒤 종가 점검(KR 20:20 KST · US 16:30 ET)
trendlines.register(schedule, get_stock_data, send_telegram, SCANNER_URL, _SCANNER_HEADERS, alerts=False)   # v2.90 선 목록 = 스캐너 추적 장부
import theme_ignite
theme_ignite.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS, alerts=False)   # v3.25 알림 꺼짐(새로 뜬 테마 v3.14가 내 바구니까지 본다 — 명령 `테마`는 그대로) · v2.92 테마 점화(스캐너 v5.393 테마 바구니)
import turnover_alert
turnover_alert.register(schedule, evening_digest.wrap(send_telegram, "turnover", evening_digest.short_turnover), SCANNER_URL, _SCANNER_HEADERS)   # v2.97 거래대금 상위 10(스캐너 v5.403)
import leaders_alert
leaders_alert.register(schedule, evening_digest.wrap(send_telegram, "leaders", evening_digest.short_leaders), SCANNER_URL, _SCANNER_HEADERS)   # v2.98 주도 섹터 · 매일 루틴(스캐너 v5.406)
import sector_flow_alert
sector_flow_alert.register(schedule, evening_digest.MORNING.wrap(send_telegram, "flow"), SCANNER_URL, _SCANNER_HEADERS)   # v3.06 섹터 수급 아침 08:00(스캐너 v5.413)
import tomorrow_alert
tomorrow_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v3.32 내일 후보 밤 20:15~(스캐너 v5.481)
import one_pick_alert
one_pick_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v3.35 오늘의 원픽(스캐너 v5.490)
import lynch_alert
lynch_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v3.29 피터린치 종목 아침 08:05~(스캐너 v5.476)
import scalp_alert
scalp_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v3.30 스캘핑 실시간(20초마다, 스캐너 v5.477)
import quiet_burst_alert
quiet_burst_alert.register(schedule, evening_digest.wrap(send_telegram, "money"), SCANNER_URL, _SCANNER_HEADERS)   # v3.07 조용하던 종목 거래대금 폭발(스캐너 v5.415)
import theme_ignite_alert
theme_ignite_alert.register(schedule, evening_digest.wrap(send_telegram, "theme"), SCANNER_URL, _SCANNER_HEADERS)   # v3.14 새로 뜬 테마(스캐너 v5.451)
import close_auction_alert
close_auction_alert.register(schedule, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v3.13 장 마감 동시호가(스캐너 v5.448)
import fib_pullback_alert
fib_pullback_alert.register(schedule, evening_digest.EVENING.wrap(send_telegram, "pullback"), SCANNER_URL, _SCANNER_HEADERS)   # v3.25 눌림 추적(스캐너 v5.460)
import sector_pullback_alert
sector_pullback_alert.register(schedule, evening_digest.EVENING.wrap(send_telegram, "sectorpull"), SCANNER_URL, _SCANNER_HEADERS)   # v3.38 시작된 섹터의 눌림: 장중 바로 · 저녁 정리(스캐너 v5.507)
import ma120_break_alert
ma120_break_alert.register(schedule, evening_digest.wrap(send_telegram, "ma120"), SCANNER_URL, _SCANNER_HEADERS)   # v3.08 120일선 돌파 장대양봉(스캐너 v5.416)
import watch_notes
import held_cmd
held_cmd.configure(SCANNER_URL, _SCANNER_HEADERS)   # v3.27 보유 종목 직접 넣기(스캐너 v5.462)
watch_notes.configure(SCANNER_URL, _SCANNER_HEADERS)   # v3.02 스캐너 관찰 목록 하나로(종목 페이지 + 관찰과 같은 목록)
watch_notes.register(schedule, get_stock_data, evening_digest.MORNING.wrap(send_telegram, "watch"))   # v3.00 관찰 종목 매일 07:00 KST
import buy_track
buy_track.register(schedule, get_stock_data, evening_digest.EVENING.wrap(send_telegram, "mine"))   # v2.94 매수 종목 6개월 추적(매수가 대비 단계 알림)
import review
review.register(schedule, get_stock_data, send_telegram, SCANNER_URL, _SCANNER_HEADERS)   # v2.95 토요일 09:05 KST 주간 리뷰
import ma_cross  # v2.58 120·240일선 상향 돌파 — 장중 시도(잠정) 하루 1회 · 종가 확정(KR 20:20 KST · US 16:30 ET)
ma_cross.register(schedule, get_stock_data, evening_digest.PRECLOSE.wrap(evening_digest.EVENING.wrap(send_telegram, "macross"), "macross"), SCANNER_URL, _SCANNER_HEADERS)  # v2.59 KR 전체 · v3.25 14:46(마감 전 묶음)·20:20(장 마감 정리)
import rsi_alert
rsi_alert.register(schedule, get_stock_data, evening_digest.EVENING.wrap(send_telegram, "rsi"))  # v3.04 일봉 RSI 30/70 진입(장중 잠정 · 20:20 종가)
import training  # v2.60 매일 훈련 알림 — 요일별 오늘 할 일 + 매매 훈련 홈 링크(기본 오클랜드 09:30)
training.register(schedule, send_telegram)

check_alerts()

import coin_bot  # v2.91 코인 전용 봇 — COIN_TELEGRAM_TOKEN 이 있을 때만 새 봇 메시지를 읽고 답한다
_coin_poller = coin_bot.Poller(coin_bot.token()) if coin_bot.token() else None
print(f"[코인봇] {'켜짐 — 코인 알림·명령은 새 봇' if _coin_poller else '꺼짐 — 코인 알림은 얼마냐봇'}")

last_update_id = None
while True:
    schedule.run_pending()
    if _coin_poller:
        _coin_poller.poll()
    updates = get_updates(offset=last_update_id)
    for update in updates:
        last_update_id = update["update_id"] + 1
        cm = update.get("my_chat_member")
        if cm:  # v2.61 방에 추가/승격됐을 때 chat id 안내
            chat = cm.get("chat", {})
            cid = str(chat.get("id", ""))
            status = (cm.get("new_chat_member") or {}).get("status", "")
            if cid and status in ("member", "administrator"):
                send_telegram(chat_id_notice(cid, chat.get("title", "")), cid)
            continue
        msg = update.get("message", {})
        text = msg.get("text", "")
        chat_id = str(msg.get("chat", {}).get("id", ""))
        if text and (not text.startswith("/") or text.split("@")[0].strip() in MENU_ALIASES):   # v2.87 /메뉴·/start
            handle_message(text, chat_id)
    time.sleep(1)
