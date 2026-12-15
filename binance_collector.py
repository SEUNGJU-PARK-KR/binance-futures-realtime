#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""바이낸스 USDT-M 선물 실시간 수집기 (비한국 IP 전용, 예: Altare·InstaBox·nodaroo).

수집 스트림 (wss://fstream.binance.com)
- `!forceOrder@arr` : 전종목 강제청산(청산 주문) 실시간
  ※ 2026-04-23 바이낸스가 USD-M WS를 `/public`·`/market`·`/private`로 분리했다.
    레거시 루트 `/ws`·`/stream`은 접속·ACK만 되고 `/public` 계열(bookTicker·depth)만
    데이터가 오며 `forceOrder`·`markPrice`·`kline`은 **`/market` 경로에서만** 온다.
    (2026-12-15 실측: 레거시 `/ws/!forceOrder@arr` 60초 0건, `/market/ws/!forceOrder@arr` 60초 15건)
- REST `GET /fapi/v1/premiumIndex`: 전종목 마크가격·지수가격·펀딩비율·다음 펀딩시각 (기본 60초마다)

저장
- data/binance/futures/liquidation/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz (UTC)
    한 줄 = [event_ms, symbol, side, price, avg_price, last_filled_qty, order_qty, status]
- data/binance/futures/markprice/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz (UTC)
    한 줄 = [ts_ms, symbol, mark_price, index_price, funding_rate, next_funding_time]
- 상태: collector/state.json (10초), 끊김: data/binance/gaps.jsonl

환경변수
- MARK_SAMPLE_SEC (기본 60): markPrice 샘플 주기
- WS_MAX_STREAMS_PER_CONN (기본 160): WebSocket 연결 1개당 최대 스트림 수(공식 상한 200 이하)
- SYMBOL_REFRESH_SEC (기본 21600): 거래대금 순 종목 목록 재조회 주기
- DATA_DIR (기본 ./data), STATE_DIR (기본 ./collector)
- TEST_SEC: n초 뒤 스스로 종료(시험용)
"""
import asyncio
import gzip
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

try:
    import websockets
except ImportError:
    print("websockets 패키지가 필요합니다: pip install websockets", flush=True)
    raise

BASE = Path(os.environ.get("DM_BASE") or Path(__file__).resolve().parent)
DATA = BASE / "data" / "binance" / "futures"
STATE_DIR = BASE / "collector"
STATE = STATE_DIR / "state.json"
GAPS = BASE / "data" / "binance" / "gaps.jsonl"
MARK_SAMPLE_SEC = float(os.environ.get("MARK_SAMPLE_SEC", "60"))
TEST_SEC = float(os.environ.get("TEST_SEC", "0") or 0)
# 레거시 루트(/ws, /stream)는 /public 계열만 데이터가 온다 → market 데이터는 /market 경로 사용
MARKET_STREAM = "wss://fstream.binance.com/market/stream"
MARKET_WS = "wss://fstream.binance.com/market/ws"
LEGACY_WS = "wss://fstream.binance.com/ws"
MAX_STREAMS_PER_CONN = max(2, int(os.environ.get("WS_MAX_STREAMS_PER_CONN", "160")))
SYMBOL_REFRESH_SEC = float(os.environ.get("SYMBOL_REFRESH_SEC", str(6 * 3600)))
SUBSCRIBE_CHUNK = 100          # SUBSCRIBE 1회 파라미터 상한(1008 payload too long 방지)

FORCE_ORDER_STREAM = "!forceOrder@arr"
FORCE_ORDER_URL = f"{MARKET_WS}/{FORCE_ORDER_STREAM}"
MARK_PRICE_URL = f"{MARKET_WS}/!markPrice@arr@1s"


def _log(msg):
    print(f"[{utcnow().isoformat()}] {msg}", flush=True)


def utcnow():
    return datetime.now(timezone.utc)


def log_gap(event):
    GAPS.parent.mkdir(parents=True, exist_ok=True)
    with open(GAPS, "a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


class HourWriter:
    def __init__(self, kind):
        self.kind = kind
        self.key = None
        self.fh = None
        self.count = 0

    def write(self, obj, dt):
        key = (dt.year, dt.month, dt.day, dt.hour)
        if key != self.key:
            self.close()
            self.key = key
            p = DATA / self.kind / f"year={dt.year}" / f"date={dt:%Y-%m-%d}"
            p.mkdir(parents=True, exist_ok=True)
            self.fh = gzip.open(p / f"hour={dt:%H}.jsonl.gz", "at",
                                encoding="utf-8", compresslevel=6)
        self.fh.write(json.dumps(obj, separators=(",", ":")))
        self.fh.write("\n")
        self.count += 1
        if self.count % 500 == 0:
            self.fh.flush()

    def flush(self):
        if self.fh:
            self.fh.flush()

    def close(self):
        if self.fh:
            try:
                self.fh.flush()
                self.fh.close()
            except Exception:
                pass
            self.fh = None
            self.key = None


class Collector:
    def __init__(self):
        self.liq = HourWriter("liquidation")
        self.mrk = HourWriter("markprice")
        self.stop = False
        self.stats = {
            "liquidation": {"connected": False, "count": 0, "disconnects": 0, "last_utc": None,
                            "errors": 0, "last_error": None, "duplicates": 0,
                            "connections": 0, "connections_up": 0, "streams": 0,
                            "symbols": 0, "route": MARKET_STREAM,
                            "max_streams_per_conn": MAX_STREAMS_PER_CONN},
            "markprice": {"connected": False, "count": 0, "disconnects": 0, "last_utc": None,
                          "symbols": 0},
        }
        self._conns = {}              # 연결 이름 -> {"up":bool, "streams":int, "last_error":str}
        self._seen = {}               # 중복 제거용: (s,T,q,ap,S) -> utc epoch
        self._force_backoff = {}      # 연결 이름 -> 현재 backoff

    # ---------- 강제청산 ----------
    def _conn_up(self, name, streams):
        self._conns[name] = {"up": True, "streams": streams}
        self.stats["liquidation"]["connections"] = len(self._conns)
        self.stats["liquidation"]["connections_up"] = sum(
            1 for c in self._conns.values() if c.get("up"))
        self.stats["liquidation"]["connected"] = self.stats["liquidation"]["connections_up"] > 0
        self.stats["liquidation"]["streams"] = sum(
            c.get("streams", 0) for c in self._conns.values())

    def _conn_down(self, name):
        if name in self._conns:
            self._conns[name]["up"] = False
        self.stats["liquidation"]["connections_up"] = sum(
            1 for c in self._conns.values() if c.get("up"))
        self.stats["liquidation"]["connected"] = self.stats["liquidation"]["connections_up"] > 0

    def _force_error(self, name, detail):
        self.stats["liquidation"]["errors"] += 1
        self.stats["liquidation"]["last_error"] = f"{name}: {detail}"[:400]
        _log(f"forceOrder[{name}] error {detail[:400]}")
        if name in self._conns:
            self._conns[name]["last_error"] = detail[:200]

    def _is_duplicate(self, key):
        now = time.time()
        if key in self._seen:
            if now - self._seen[key] < 300:
                return True
        self._seen[key] = now
        if len(self._seen) > 50000:  # 오래된 키 정리
            cut = now - 300
            self._seen = {k: v for k, v in self._seen.items() if v >= cut}
        return False

    def liquid_symbols(self):
        """USDT-M TRADING 종목명(소문자)을 24시간 거래대금(quoteVolume) 내림차순으로 돌려준다."""
        import urllib.request
        syms = []
        try:
            req = urllib.request.Request(
                "https://fapi.binance.com/fapi/v1/ticker/24hr",
                headers={"User-Agent": "dm-collector/1.0"})
            with urllib.request.urlopen(req, timeout=25) as r:
                tick = json.loads(r.read().decode("utf-8"))

            def vol(x):
                try:
                    return float(x.get("quoteVolume") or 0)
                except Exception:
                    return 0.0

            tick = [t for t in tick if str(t.get("symbol", "")).endswith("USDT")]
            tick.sort(key=vol, reverse=True)
            syms = [t["symbol"].lower() for t in tick]
        except Exception as e:
            _log(f"ticker/24hr failed {type(e).__name__}: {e}")
        if not syms:
            try:
                req = urllib.request.Request(
                    "https://fapi.binance.com/fapi/v1/exchangeInfo",
                    headers={"User-Agent": "dm-collector/1.0"})
                with urllib.request.urlopen(req, timeout=25) as r:
                    info = json.loads(r.read().decode("utf-8"))
                syms = [x["symbol"].lower() for x in info.get("symbols", [])
                        if x.get("quoteAsset") == "USDT" and x.get("status") == "TRADING"]
            except Exception as e:
                _log(f"exchangeInfo failed {type(e).__name__}: {e}")
        return syms

    def write_state(self):
        state = {
            "pid": os.getpid(),
            "updated_utc": utcnow().isoformat(),
            "mark_sample_sec": MARK_SAMPLE_SEC,
            "stats": self.stats,
        }
        try:
            STATE_DIR.mkdir(parents=True, exist_ok=True)
            tmp = STATE.with_suffix(".tmp")
            tmp.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
            os.replace(tmp, STATE)
        except Exception:
            pass

    def _handle_force_frame(self, name, raw):
        """forceOrder 프레임 1개 처리. error 프레임은 버리지 않고 기록한다."""
        try:
            msg = json.loads(raw)
        except Exception:
            return
        if not isinstance(msg, dict):
            return
        if msg.get("code") is not None or msg.get("error") is not None:
            self._force_error(name, json.dumps(msg, ensure_ascii=False)[:300])
            return
        if "result" in msg and "o" not in msg:       # SUBSCRIBE ACK
            return
        data = msg.get("data") if isinstance(msg.get("data"), dict) else msg
        o = data.get("o")
        if not isinstance(o, dict):
            return
        key = (o.get("s"), o.get("T"), o.get("q"), o.get("ap"), o.get("S"))
        if self._is_duplicate(key):     # !forceOrder@arr 과 종목별 @forceOrder 중복 수신 방지
            self.stats["liquidation"]["duplicates"] += 1
            return
        dt = utcnow()
        row = [data.get("E") or o.get("T"), o.get("s"), o.get("S"),
               o.get("p"), o.get("ap"), o.get("l"), o.get("q"), o.get("X")]
        self.liq.write(row, dt)
        self.stats["liquidation"]["count"] += 1
        self.stats["liquidation"]["last_utc"] = dt.isoformat()

    async def _force_ws(self, name, params):
        """연결 1개 담당: /market 경로로 구독하고 끊기면 지수 backoff로 재연결한다."""
        while not self.stop:
            t0 = utcnow()
            backoff = self._force_backoff.get(name, 1)
            try:
                async with websockets.connect(MARKET_STREAM, open_timeout=20,
                                              ping_interval=20, ping_timeout=30,
                                              max_size=2 ** 23) as ws:
                    # SUBSCRIBE 1회 100개 한도(1008 payload too long) → 100개씩 전송
                    for i in range(0, len(params), SUBSCRIBE_CHUNK):
                        await ws.send(json.dumps({"method": "SUBSCRIBE",
                                                  "params": params[i:i + SUBSCRIBE_CHUNK],
                                                  "id": i // SUBSCRIBE_CHUNK + 1}))
                        await asyncio.sleep(0.2)
                        if self.stop:
                            break
                    self._conn_up(name, len(params))
                    _log(f"forceOrder[{name}] subscribed {len(params)} streams")
                    async for raw in ws:
                        if self.stop:
                            break
                        self._handle_force_frame(name, raw)
                    self._force_backoff[name] = 1
            except Exception as e:
                self._force_error(name, f"{type(e).__name__}: {e}")
            if self.stop:
                break
            self._conn_down(name)
            self.stats["liquidation"]["disconnects"] += 1
            self.liq.flush()
            log_gap({"stream": f"forceOrder:{name}", "at_utc": utcnow().isoformat(),
                     "since_utc": t0.isoformat(), "reconnect_in_sec": backoff})
            await asyncio.sleep(backoff)
            self._force_backoff[name] = min(backoff * 2, 60)

    async def run_force_order(self):
        """전종목 강제청산.

        연결 1개당 스트림을 MAX_STREAMS_PER_CONN(기본 160, 공식 상한 200 이하) 이하로 나눠
        여러 WebSocket 태스크로 구독한다. 첫 연결에만 `!forceOrder@arr`(전종목)을 넣고,
        나머지 종목은 24시간 거래대금 순으로 채운다.
        """
        while not self.stop:
            symbols = await asyncio.to_thread(self.liquid_symbols)
            override = os.environ.get("FORCE_SYMBOLS", "").strip()   # 시험용 강제 종목 목록
            if override:
                symbols = [s.strip().lower() for s in override.split(",") if s.strip()]
            per_conn = MAX_STREAMS_PER_CONN
            first_cap = per_conn - 1                      # 첫 연결은 arr 1개를 포함
            chunks = [symbols[i:i + first_cap] for i in range(0, len(symbols), first_cap)] or [[]]
            self._conns = {}
            self._force_backoff = {}
            tasks = []
            for i, chunk in enumerate(chunks):
                params = ([FORCE_ORDER_STREAM] if i == 0 else []) + \
                         [f"{sym}@forceOrder" for sym in chunk]
                tasks.append(asyncio.create_task(self._force_ws(f"conn{i}", params)))
            self.stats["liquidation"]["symbols"] = len(symbols)
            _log(f"forceOrder starting {len(tasks)} connections, {len(symbols)} symbols, "
                 f"arr on conn0, route {MARKET_STREAM}")
            await asyncio.wait(tasks, timeout=SYMBOL_REFRESH_SEC)   # 주기적으로 종목 갱신
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self.stop:
                break

    async def run_premium_index(self):
        """전종목 마크가격·펀딩비율을 REST로 주기 수집 (WS markPrice 스트림이 무응답이라 대체)."""
        import urllib.request
        backoff = 5
        while not self.stop:
            t0 = time.time()
            try:
                req = urllib.request.Request(
                    "https://fapi.binance.com/fapi/v1/premiumIndex",
                    headers={"User-Agent": "dm-collector/1.0"})
                with urllib.request.urlopen(req, timeout=20) as r:
                    rows = json.loads(r.read().decode("utf-8"))
                dt = utcnow()
                ts = int(time.time() * 1000)
                n = 0
                for m in rows:
                    self.mrk.write([ts, m.get("symbol"), m.get("markPrice"), m.get("indexPrice"),
                                    m.get("lastFundingRate"), m.get("nextFundingTime")], dt)
                    n += 1
                self.stats["markprice"]["count"] += n
                self.stats["markprice"]["symbols"] = n
                self.stats["markprice"]["last_utc"] = dt.isoformat()
                self.stats["markprice"]["connected"] = True
                backoff = 5
            except Exception as e:
                self.stats["markprice"]["connected"] = False
                self.stats["markprice"]["disconnects"] += 1
                print(f"[{utcnow().isoformat()}] premiumIndex error {type(e).__name__}: {e}",
                      flush=True)
                log_gap({"stream": "premiumIndex", "at_utc": utcnow().isoformat(),
                         "error": f"{type(e).__name__}: {e}"[:200]})
            wait = max(0.0, MARK_SAMPLE_SEC - (time.time() - t0))
            slept = 0.0
            while slept < wait and not self.stop:
                await asyncio.sleep(min(5.0, wait - slept))
                slept += 5.0
            backoff = min(backoff * 2, 120)

    async def state_loop(self):
        while not self.stop:
            self.write_state()
            await asyncio.sleep(10)

    async def run(self):
        log_gap({"stream": "start", "at_utc": utcnow().isoformat(), "pid": os.getpid(),
                 "mark_sample_sec": MARK_SAMPLE_SEC, "force_route": MARKET_STREAM,
                 "max_streams_per_conn": MAX_STREAMS_PER_CONN})
        tasks = [asyncio.create_task(self.run_force_order()),
                 asyncio.create_task(self.run_premium_index()),
                 asyncio.create_task(self.state_loop())]
        if TEST_SEC > 0:
            tasks.append(asyncio.create_task(self._stopper()))
        await asyncio.gather(*tasks, return_exceptions=True)
        self.liq.close()
        self.mrk.close()
        self.write_state()
        log_gap({"stream": "stop", "at_utc": utcnow().isoformat()})

    async def _stopper(self):
        await asyncio.sleep(TEST_SEC)
        print(f"[{utcnow().isoformat()}] TEST_SEC reached, stopping", flush=True)
        self.stop = True


def main():
    c = Collector()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def on_signal(signum, frame):
        c.stop = True

    for sig in ("SIGINT", "SIGTERM"):
        try:
            signal.signal(getattr(signal, sig), on_signal)
        except Exception:
            pass
    try:
        loop.run_until_complete(c.run())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
