#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Altare App Hosting worker: Binance futures realtime collector + hourly teldrive ingest.

- Binance WS 수집(강제청산 + 마크가격/펀딩비율)을 백그라운드 스레드에서 돌린다.
- 10분마다 닫힌 시간 파일을 오라클 VM의 강제명령(forced command) 수신기로 전송한다.
  (ssh 키는 환경변수 ORACLE_KEY_B64 → /tmp 에 0600으로 풀어 쓴다)
- $PORT 가 있으면 최소 HTTP 상태 엔드포인트를 띄운다(플랫폼 헬스체크/로그 확인용).

환경변수
- ORACLE_KEY_B64 : 오라클 수신용 ed25519 개인키 base64 (없으면 업로드 비활성)
- ORACLE_HOST    : 수신 서버 SSH 대상 (예: user@host)
- MARK_SAMPLE_SEC: 기본 60
- UPLOAD_SEC     : 기본 600
"""
import asyncio
import base64
import json
import os
import stat
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import paramiko
import websockets

import binance_collector as bc

BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "binance" / "futures"
KEY_PATH = Path("/tmp/dm_oracle_key")
ORACLE = os.environ.get("ORACLE_HOST", "")
UPLOAD_SEC = float(os.environ.get("UPLOAD_SEC", "600"))
STATE = {"collector": bc.Collector(), "uploads": {"ok": 0, "fail": 0, "last": None},
         "started_utc": datetime.now(timezone.utc).isoformat()}


def log(msg):
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


def materialize_key():
    raw = os.environ.get("ORACLE_KEY_B64", "").strip()
    if not raw or not ORACLE:
        log("ORACLE_KEY_B64/ORACLE_HOST not set; upload disabled")
        return False
    KEY_PATH.write_bytes(base64.b64decode(raw))
    KEY_PATH.chmod(stat.S_IRUSR | stat.S_IWUSR)
    return True


def push_file(local: Path, kind: str, datepart: str, hour: str) -> bool:
    size = local.stat().st_size
    remote_cmd = f"put {kind} date={datepart} hour={hour} {size}"
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    try:
        user, _, host = ORACLE.partition("@")
        client.connect(host or ORACLE, port=22, username=user,
                       key_filename=str(KEY_PATH), timeout=25, banner_timeout=30,
                       auth_timeout=30, look_for_keys=False, allow_agent=False)
        chan = client.get_transport().open_session()
        chan.settimeout(300)
        chan.exec_command(remote_cmd)
        with open(local, "rb") as fh:
            while True:
                chunk = fh.read(65536)
                if not chunk:
                    break
                chan.sendall(chunk)
        chan.shutdown_write()
        out = chan.makefile("rb").read().decode("utf-8", "replace").strip()
        rc = chan.recv_exit_status()
        if rc == 0 and out.startswith("OK"):
            local.unlink(missing_ok=True)
            STATE["uploads"]["ok"] += 1
            STATE["uploads"]["last"] = out
            log(f"uploaded {kind} {datepart}/{hour} -> {out}")
            return True
        STATE["uploads"]["fail"] += 1
        log(f"upload failed rc={rc} out={out[:300]}")
        return False
    except Exception as e:
        STATE["uploads"]["fail"] += 1
        log(f"upload exception {type(e).__name__}: {e}")
        return False
    finally:
        try:
            client.close()
        except Exception:
            pass


def upload_pass():
    now = datetime.now(timezone.utc)
    for f in sorted(DATA.rglob("hour=*.jsonl.gz")):
        parts = {p.split("=")[0]: p.split("=", 1)[1] for p in f.parts if "=" in p}
        datepart, hour = parts.get("date"), (parts.get("hour") or "").split(".")[0]
        if not (datepart and hour):
            continue
        try:
            start = datetime.strptime(f"{datepart} {hour}", "%Y-%m-%d %H").replace(
                tzinfo=timezone.utc)
        except ValueError:
            continue
        if (now - start) < timedelta(hours=1, minutes=5):
            continue
        kind = f.parents[2].name
        push_file(f, kind, datepart, hour)


def upload_loop(enabled: bool):
    while True:
        if enabled:
            try:
                upload_pass()
            except Exception:
                log("upload pass error: " + traceback.format_exc(limit=3))
        time.sleep(UPLOAD_SEC)


def collector_loop():
    while True:
        try:
            asyncio.run(STATE["collector"].run())
        except Exception:
            log("collector crashed: " + traceback.format_exc(limit=3))
        time.sleep(10)


def diag() -> dict:
    """바이낸스 접근성 진단. 모든 프로브를 병렬·짧은 타임아웃으로 돌려 5초 안에 돌아온다."""
    return asyncio.run(_diag_async())


REST_TIMEOUT = 3.0
WS_BUDGET = 3.2


async def _diag_async() -> dict:
    import ssl
    import urllib.request

    ctx = ssl.create_default_context()
    t0 = time.monotonic()

    def rest_probe(url: str) -> str:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "diag/1.0"})
            with urllib.request.urlopen(req, timeout=REST_TIMEOUT, context=ctx) as r:
                return f"{r.status} {r.read()[:120].decode('utf-8', 'replace')}"
        except Exception as e:
            return f"{type(e).__name__}: {e}"[:200]

    async def ws_first_frame(url: str, want_force: bool = False) -> str:
        """연결 후 첫 프레임을 WS_BUDGET 안에서 기다린다."""
        end = time.monotonic() + WS_BUDGET
        try:
            async with websockets.connect(url, open_timeout=WS_BUDGET, close_timeout=0.5,
                                          max_size=2 ** 24) as ws:
                if want_force:
                    await ws.send(json.dumps({"method": "SUBSCRIBE",
                                              "params": ["!forceOrder@arr", "!markPrice@arr@1s"],
                                              "id": 1}))
                marks = 0
                while True:
                    left = end - time.monotonic()
                    if left <= 0:
                        return (f"no_frame_in_{WS_BUDGET}s (markPrice frames={marks})")
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=left)
                    except asyncio.TimeoutError:
                        return (f"no_frame_in_{WS_BUDGET}s (markPrice frames={marks})")
                    msg = json.loads(raw) if str(raw)[:1] in "[{" else None
                    if isinstance(msg, dict) and (msg.get("code") is not None
                                                  or msg.get("error") is not None):
                        return "error_frame " + json.dumps(msg, ensure_ascii=False)[:160]
                    data = msg.get("data") if isinstance(msg, dict) and isinstance(
                        msg.get("data"), dict) else msg
                    if isinstance(data, dict) and isinstance(data.get("o"), dict):
                        return "forceOrder_data " + json.dumps(data, ensure_ascii=False)[:160]
                    marks += 1
                    if not want_force:
                        return "data " + str(raw)[:160]
        except Exception as e:
            return f"{type(e).__name__}: {e}"[:200]

    jobs = {
        "rest_fapi_ping": asyncio.to_thread(rest_probe, "https://fapi.binance.com/fapi/v1/ping"),
        "rest_ticker_24hr": asyncio.to_thread(
            rest_probe, "https://fapi.binance.com/fapi/v1/ticker/price?symbol=BTCUSDT"),
        # market 데이터(forceOrder·markPrice)는 /market 경로에서만 온다
        "ws_market_force": ws_first_frame(f"{bc.MARKET_WS}/!forceOrder@arr", want_force=True),
        "ws_market_mark": ws_first_frame(f"{bc.MARKET_WS}/!markPrice@arr@1s"),
        "ws_legacy_force": ws_first_frame(f"{bc.LEGACY_WS}/!forceOrder@arr"),
        "egress_ip": asyncio.to_thread(rest_probe, "https://ipinfo.io/json"),
    }
    keys = list(jobs)
    values = await asyncio.gather(*jobs.values(), return_exceptions=True)
    out = {}
    for k, v in zip(keys, values):
        out[k] = v if isinstance(v, str) else f"{type(v).__name__}: {v}"[:200]
    out["elapsed_ms"] = int((time.monotonic() - t0) * 1000)
    out["routes"] = {"force": bc.FORCE_ORDER_URL, "legacy": f"{bc.LEGACY_WS}/!forceOrder@arr",
                     "max_streams_per_conn": bc.MAX_STREAMS_PER_CONN}
    return out


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/diag"):
            body = json.dumps(diag(), ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        c = STATE["collector"]
        body = json.dumps({
            "ok": True,
            "uptime_started_utc": STATE["started_utc"],
            "stats": c.stats,
            "uploads": STATE["uploads"],
            "mark_sample_sec": bc.MARK_SAMPLE_SEC,
        }, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


def serve_health():
    port = os.environ.get("PORT")
    if not port:
        log("no PORT; running as worker without HTTP")
        return
    srv = ThreadingHTTPServer(("0.0.0.0", int(port)), Health)
    srv.daemon_threads = True
    log(f"health server on :{port}")
    srv.serve_forever()


def main():
    log("worker start")
    enabled = materialize_key()
    threading.Thread(target=collector_loop, daemon=True).start()
    threading.Thread(target=upload_loop, args=(enabled,), daemon=True).start()
    serve_health()


if __name__ == "__main__":
    main()
