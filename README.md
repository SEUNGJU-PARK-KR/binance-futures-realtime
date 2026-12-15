# Binance futures realtime collector (worker)

Binance USDT-M 선물 실시간 데이터를 수집하고, 닫힌 시간 파일을 오퍼레이터의 스토리지로 전송하는 워커 앱입니다.
App Hosting / Docker / 일반 리눅스 어디서든 돌 수 있게 만들었습니다.

## 수집
- `!forceOrder@arr` : 전종목 강제청산(청산 주문) 실시간
- REST `GET /fapi/v1/premiumIndex`: 전종목 마크가격·지수가격·펀딩비율·다음 펀딩시각 (기본 60초마다 1회 샘플)

> 2026-04-23 바이낸스가 USD-M WebSocket을 `/public`·`/market`·`/private`로 분리했습니다.
> 레거시 루트(`/ws`, `/stream`)는 접속·ACK만 되고 `/public` 계열만 데이터가 오며,
> `forceOrder`·`markPrice`·`kline`은 **`/market` 경로에서만** 수신됩니다.
> 이 앱은 `/market/stream`에서 `!forceOrder@arr` + 종목별 `@forceOrder`를 연결당 160개 이하로 나눠 구독합니다.

## 저장
`data/binance/futures/{liquidation,markprice}/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz` (UTC)

- liquidation: `[event_ms, symbol, side, price, avg_price, last_filled_qty, order_qty, status]`
- markprice : `[ts_ms, symbol, mark_price, index_price, funding_rate, next_funding_time]`

## 전송
10분마다 닫힌 시간 파일을 SSH(강제명령 수신기)로 오퍼레이터 서버에 전송하고, 서버가 오브젝트 스토리지에 적재한 뒤 크기를 대조합니다. 성공한 파일만 로컬에서 지웁니다.

## 환경변수
- `ORACLE_KEY_B64` (필수): 수신 서버용 ed25519 개인키 base64
- `ORACLE_HOST` (필수): 수신 서버 SSH 대상, 예 `user@host`
- `MARK_SAMPLE_SEC` (선택): 마크가격 샘플 주기(초), 기본 60
- `UPLOAD_SEC` (선택): 업로드 주기(초), 기본 600
- `WS_MAX_STREAMS_PER_CONN` (선택): WebSocket 연결당 최대 스트림 수, 기본 160 (바이낸스 상한 200 이하)
- `SYMBOL_REFRESH_SEC` (선택): 거래대금 순 종목 목록 재조회 주기, 기본 21600(6시간)

## 상태 확인
- `GET /` — 연결 상태·수집 카운트·업로드 카운트 JSON
- `GET /diag` — 바이낸스 접근성 진단(REST·`/market` WS·레거시 WS 대조), 병렬 프로브로 4초 안에 응답

## 로컬 실행
```sh
python3 -m venv .venv && ./.venv/bin/pip install -r requirements.txt
ORACLE_KEY_B64=... PORT=8080 ./.venv/bin/python worker.py
```
