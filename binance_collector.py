#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""바이낸스 USDT-M 선물 실시간 수집기 (비한국 IP 전용, 예: Altare·InstaBox·nodaroo).

수집 스트림 (wss://fstream.binance.com)
- `!forceOrder@arr` : 전종목 강제청산(청산 주문) 실시간
- `!markPrice@arr@1s`: 전종목 마크가격·지수가격·펀딩비율·다음 펀딩시각 (기본 60초마다 1회 샘플 저장)

저장
- data/binance/futures/liquidation/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz (UTC)
    한 줄 = [event_ms, symbol, side, price, avg_price, last_filled_qty, order_qty, status]
- data/binance/futures/markprice/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz (UTC)
    한 줄 = [ts_ms, symbol, mark_price, index_price, funding_rate, next_funding_time]
- 상태: collector/state.json (10초), 끊김: data/binance/gaps.jsonl

환경변수
- MARK_SAMPLE_SEC (기본 60): markPrice 샘플 주기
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

BASE = Path(os.environ.get("DM_BASE", Path(__file__).resolve().parent.parent))
DATA = BASE / "data" / "binance" / "futures"
STATE_DIR = BASE / "collector"
STATE = STATE_DIR / "state.json"
GAPS = BASE / "data" / "binance" / "gaps.jsonl"
MARK_SAMPLE_SEC = float(os.environ.get("MARK_SAMPLE_SEC", "60"))
TEST_SEC = float(os.environ.get("TEST_SEC", "0") or 0)
WS_BASE = "wss://fstream.binance.com/ws"

FORCE_ORDER_URL = f"{WS_BASE}/!forceOrder@arr"
MARK_PRICE_URL = f"{WS_BASE}/!markPrice@arr@1s"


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
            "liquidation": {"connected": False, "count": 0, "disconnects": 0, "last_utc": None},
            "markprice": {"connected": False, "count": 0, "disconnects": 0, "last_utc": None,
                          "symbols": 0},
        }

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

    async def run_force_order(self):
        backoff = 1
        while not self.stop:
            t0 = utcnow()
            try:
                async with websockets.connect(FORCE_ORDER_URL, open_timeout=20,
                                              ping_interval=20, ping_timeout=30,
                                              max_size=2 ** 23) as ws:
                    self.stats["liquidation"]["connected"] = True
                    print(f"[{utcnow().isoformat()}] forceOrder connected", flush=True)
                    async for raw in ws:
                        if self.stop:
                            break
                        msg = json.loads(raw)
                        o = msg.get("o") or {}
                        if not o:
                            continue
                        dt = utcnow()
                        row = [msg.get("E") or o.get("T"), o.get("s"), o.get("S"),
                               o.get("p"), o.get("ap"), o.get("l"), o.get("q"), o.get("X")]
                        self.liq.write(row, dt)
                        self.stats["liquidation"]["count"] += 1
                        self.stats["liquidation"]["last_utc"] = dt.isoformat()
                        backoff = 1
            except Exception as e:
                print(f"[{utcnow().isoformat()}] forceOrder error {type(e).__name__}: {e}",
                      flush=True)
            if self.stop:
                break
            self.stats["liquidation"]["connected"] = False
            self.stats["liquidation"]["disconnects"] += 1
            self.liq.flush()
            log_gap({"stream": "forceOrder", "at_utc": utcnow().isoformat(),
                     "since_utc": t0.isoformat(), "reconnect_in_sec": backoff})
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def run_mark_price(self):
        backoff = 1
        while not self.stop:
            t0 = utcnow()
            try:
                async with websockets.connect(MARK_PRICE_URL, open_timeout=20,
                                              ping_interval=20, ping_timeout=30,
                                              max_size=2 ** 25) as ws:
                    self.stats["markprice"]["connected"] = True
                    print(f"[{utcnow().isoformat()}] markPrice connected", flush=True)
                    last_sample = 0.0
                    async for raw in ws:
                        if self.stop:
                            break
                        now = time.time()
                        if now - last_sample < MARK_SAMPLE_SEC:
                            continue
                        last_sample = now
                        rows = json.loads(raw)
                        if not isinstance(rows, list):
                            continue
                        dt = utcnow()
                        ts = int(now * 1000)
                        for m in rows:
                            self.mrk.write([ts, m.get("s"), m.get("p"), m.get("i"),
                                            m.get("r"), m.get("T")], dt)
                            self.stats["markprice"]["count"] += 1
                        self.stats["markprice"]["symbols"] = len(rows)
                        self.stats["markprice"]["last_utc"] = dt.isoformat()
                        backoff = 1
            except Exception as e:
                print(f"[{utcnow().isoformat()}] markPrice error {type(e).__name__}: {e}",
                      flush=True)
            if self.stop:
                break
            self.stats["markprice"]["connected"] = False
            self.stats["markprice"]["disconnects"] += 1
            self.mrk.flush()
            log_gap({"stream": "markPrice", "at_utc": utcnow().isoformat(),
                     "since_utc": t0.isoformat(), "reconnect_in_sec": backoff})
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def state_loop(self):
        while not self.stop:
            self.write_state()
            await asyncio.sleep(10)

    async def run(self):
        log_gap({"stream": "start", "at_utc": utcnow().isoformat(), "pid": os.getpid(),
                 "mark_sample_sec": MARK_SAMPLE_SEC})
        tasks = [asyncio.create_task(self.run_force_order()),
                 asyncio.create_task(self.run_mark_price()),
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
