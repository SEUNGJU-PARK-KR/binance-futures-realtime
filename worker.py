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
from http.server import BaseHTTPRequestHandler, HTTPServer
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
        client.connect(ORACLE, port=22, username=ORACLE.split("@")[0],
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
    """바이낸스 접근성 진단: REST ping + 단일 종목 WS 수신 여부."""
    import ssl
    import urllib.request
    out = {}
    ctx = ssl.create_default_context()
    for name, url in (("rest_fapi_ping", "https://fapi.binance.com/fapi/v1/ping"),
                      ("rest_fapi_time", "https://fapi.binance.com/fapi/v1/time"),
                      ("rest_spot_ping", "https://api.binance.com/api/v3/ping")):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "diag/1.0"})
            with urllib.request.urlopen(req, timeout=12, context=ctx) as r:
                out[name] = f"{r.status} {r.read()[:120].decode('utf-8', 'replace')}"
        except Exception as e:
            out[name] = f"{type(e).__name__}: {e}"

    async def ws_probe(url, wait=12):
        try:
            async with websockets.connect(url, open_timeout=12, max_size=2 ** 24) as ws:
                msg = await asyncio.wait_for(ws.recv(), timeout=wait)
                return f"data {str(msg)[:160]}"
        except Exception as e:
            return f"{type(e).__name__}: {e}"

    probes = [
        ("ws_bookticker", "wss://fstream.binance.com/ws/btcusdt@bookTicker"),
        ("ws_aggtrade", "wss://fstream.binance.com/ws/btcusdt@aggTrade"),
        ("ws_aggtrade2", "wss://fstream.binance.com/ws/btcusdt@aggTrade"),
        ("ws_mark_symbol", "wss://fstream.binance.com/ws/btcusdt@markPrice"),
        ("ws_all_mark", "wss://fstream.binance.com/ws/!markPrice@arr"),
        ("ws_all_mark_1s", "wss://fstream.binance.com/ws/!markPrice@arr@1s"),
        ("ws_all_mark_combined", "wss://fstream.binance.com/stream?streams=!markPrice@arr"),
        ("ws_all_forceorder", "wss://fstream.binance.com/ws/!forceOrder@arr"),
        ("ws_all_ticker", "wss://fstream.binance.com/ws/!ticker@arr"),
    ]
    for label, url in probes:
        try:
            out[label] = asyncio.run(ws_probe(url, wait=15))
        except Exception as e:
            out[label] = f"{type(e).__name__}: {e}"

    try:
        out["egress_ip"] = urllib.request.urlopen(
            "https://ipinfo.io/json", timeout=10, context=ctx).read()[:200].decode("utf-8", "replace")
    except Exception as e:
        out["egress_ip"] = f"{type(e).__name__}: {e}"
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
    srv = HTTPServer(("0.0.0.0", int(port)), Health)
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
