# THE ENTITY // v7.0 OMNI-INTELLIGENCE FULLSTACK ORACLE

기존 v6.2의 모든 취약점을 전면 보완한 **완전판 풀스택 AI 주식 분석 · 거시융합 자율 신경망 · 24H 텔레그램 감시 플랫폼**입니다.

## v6.2 → v7.0 핵심 업그레이드 6대 영역
1. **실제 재무지표 & 실시간 뉴스 자동 수집:** 종목별 PER·Forward PER·PBR·ROE·영업이익률·매출성장률·목표주가와 최신 뉴스 헤드라인(한국 Google News RSS + Yahoo Finance 뉴스 + 감성 태깅)을 서버에서 자동 수집해 화면과 **Gemini 멀티 에이전트 AI**에 실시간 반영합니다.
2. **거시경제 융합 11-Feature 자율 신경망:** 서버(`/api/macro`)가 **KOSPI, S&P 500, USD/KRW 환율, 미국 10년 국채금리(^TNX)** 5년 일봉을 병렬 수집해 신경망 입력 피처를 기존 7개에서 **11개(벤치마크 상대강도·환율 모멘텀·금리 변화·시장 변동성 레짐 추가)**로 고도화했습니다.
3. **24시간 텔레그램 실시간 감시 봇 + Render 절전 방지 펄스:** 브라우저를 닫아도 서버 백그라운드 루프 및 `/api/cron/pulse` 엔드포인트가 목표가·손절가·RSI 임계치를 감시해 스마트폰 텔레그램으로 즉시 경보를 발송합니다.
4. **백엔드 비동기 스레드풀 최적화:** 모든 `yfinance`·RSS 호출을 `asyncio.to_thread`와 `ThreadPoolExecutor`로 분리해 이벤트 루프 블로킹을 제거하고 상관관계·거시지표 조회 속도를 대폭 단축했습니다.
5. **전략 파라미터 자동 최적화 & 역사적 폭락장 타임머신 복원:** Tab 3에 **In-Sample(70%) vs Out-of-Sample(30%) 자동 최적화(과적합 탐지 + AI 감사)**와 **4대 역사적 폭락장(2008·2020·2022·2000) 단순보유 vs 분할매수 vs 엔티티 방어 시뮬레이터**를 통합했습니다.
6. **PC ↔ 모바일 1클릭 서버 상태 동기화:** Tab 5에서 관심종목·학습 가중치·복기 장부를 서버로 푸시/풀 동기화할 수 있으며, 기존 오프라인 JSON 백업·복원도 완벽 지원합니다.

---

## 기존 Render 서비스에 v7.0 업데이트하는 법 (2분 완료)
1. 내 GitHub 저장소의 기존 파일(`main.py`, `static/index.html`, `render.yaml`, `requirements.txt`, `README.md`)을 v7.0 파일로 덮어씁니다.
2. Render가 GitHub 변경을 감지해 **자동으로 v7.0 재배포**를 시작합니다.
3. *(선택)* Render 대시보드 **Environment**에 아래 변수를 추가하면 추가 기능이 즉시 켜집니다:
   - `GEMINI_API_KEY`: 실제 뉴스·재무 기반 Gemini AI 활성화
   - `ACCESS_PIN`: 나만의 접속 PIN 잠금
   - `TELEGRAM_BOT_TOKEN` & `TELEGRAM_CHAT_ID`: 24시간 텔레그램 경보 봇 활성화
   - `CRON_SECRET`: 무료 크론 서비스(cron-job.org / UptimeRobot)에서 10분마다 `https://내주소.onrender.com/api/cron/pulse?key=내비밀키`를 호출하게 두면 **Render 무료 플랜 절전 방지 + 24H 텔레그램 감시**를 동시에 해결할 수 있습니다!
