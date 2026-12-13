# Binance futures realtime collector (Altare App Hosting worker)

비한국 IP에서 바이낸스 USDT-M 선물 실시간 데이터를 수집해 오라클 VM 경유로 t드라이브에 적재한다.

- 수집: `!forceOrder@arr`(전종목 강제청산), `!markPrice@arr@1s`(60초 샘플 → 마크가격·지수가격·펀딩비율·다음 펀딩시각)
- 저장: `data/binance/futures/{liquidation,markprice}/year=YYYY/date=YYYY-MM-DD/hour=HH.jsonl.gz` (UTC)
- 전송: 10분마다 닫힌 시간 파일을 SSH(강제명령 수신기)로 오라클에 전송 → 오라클이 `rclone-teldrive`로
  `teldrive:data-monetization/<년>/binance/futures/<kind>/date=YYYY-MM-DD/hour=HH.jsonl.gz`에 적재, 원격 크기 대조
- 상태: `GET /` 가 JSON(수집 카운트·연결 상태·업로드 카운트) 반환

환경변수
- `ORACLE_KEY_B64` (필수): 오라클 수신용 ed25519 개인키 base64
- `ORACLE_HOST` (선택): 기본 `ubuntu@129.159.36.59`
- `MARK_SAMPLE_SEC` (선택): 기본 60
