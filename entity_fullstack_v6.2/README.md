# THE ENTITY // v6.2 Fullstack Live & Autonomous Stock Oracle

영화 *미션 임파서블*의 엔티티를 컨셉으로 한 **실시간 한국·미국 주식 자동 연동 + 오프라인 자율 학습(Pure-JS MLP) 풀스택 웹 애플리케이션**입니다.
단일 패키지로 **Render (추천)**, **Vercel**, 그리고 **내 PC 로컬 실행**을 모두 지원합니다.

## 주요 기능
- **실시간 한국·미국 주가 & 5년 일봉 자동 연동:** 백엔드(`yfinance`)가 CORS 차단 없이 국내(`005930.KS`, `086520.KQ` 등)·미국(`NVDA`, `TSLA`)·ETF·암호화폐 실시간 시세와 5년 치 일봉을 공급합니다.
- **서버 측 보안 격리:** `GEMINI_API_KEY`는 브라우저에 절대 노출되지 않고 서버 환경변수에만 보관되며, `ACCESS_PIN` 설정 시 웹사이트 입장 PIN 잠금이 자동 활성화됩니다.
- **v6.1 오프라인 자율 학습 & 퀵 워치리스트 완전 계승:** 상단 필 바 1클릭 종목 추가/삭제(6초 실행 취소), 37+ 인기 종목 카탈로그, 순수 JS 2층 신경망(Champion/Challenger 과적합 차단), T+1 익일 시가 백테스팅, 실시간 상관관계 히트맵, AI 예측 복기 장부, JSON 뇌 백업/복원 지원.

---

## 배포 방법 1: Render 무료 배포 (가장 추천 — 5분 완료)
1. 이 폴더의 모든 파일을 내 **GitHub 저장소**에 업로드합니다.
2. [Render.com](https://render.com)에 GitHub 계정으로 로그인 후 **New + → Web Service** (또는 **Blueprint**)를 선택합니다.
3. 방금 만든 GitHub 저장소를 연결합니다. (`render.yaml`이 빌드/실행 명령을 자동 인식합니다.)
   - 수동 입력 시:
     - **Build Command:** `pip install -r requirements.txt`
     - **Start Command:** `uvicorn main:app --host 0.0.0.0 --port $PORT`
4. **Environment Variables**에 원하는 값을 추가합니다 (둘 다 선택 사항):
   - `GEMINI_API_KEY`: Google AI Studio 무료 키 (넣으면 실시간 Gemini AI 브리핑·끝장 토론·블라인드 스팟 가동)
   - `ACCESS_PIN`: 예) `2026` (넣으면 웹사이트 입장 시 PIN 잠금 활성화)
5. **Create Web Service** 클릭 → 2~3분 뒤 `https://내서비스.onrender.com` 주소로 즉시 접속!

> 참고: Render 무료 플랜은 15분 이상 미접속 시 절전 모드로 들어가 첫 접속에 20~30초 정도 걸릴 수 있습니다.

---

## 배포 방법 2: Vercel 무료 서버리스 배포
1. 이 폴더의 모든 파일을 GitHub 저장소에 업로드합니다.
2. [Vercel.com](https://vercel.com) → **Add New Project** → 해당 GitHub 저장소 Import.
3. **Environment Variables**에 `GEMINI_API_KEY`, `ACCESS_PIN` (선택) 입력 후 **Deploy** 클릭.
4. `vercel.json`과 `api/index.py`가 자동으로 Python FastAPI 서버리스 앱을 배포합니다.

---

## 방법 3: 내 PC에서 바로 실행 (로컬 테스트)
```bash
# 1. 패키지 설치
pip install -r requirements.txt

# 2. (선택) .env 파일 생성
cp .env.example .env

# 3. 서버 실행
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```
브라우저에서 `http://localhost:8000` 접속!
