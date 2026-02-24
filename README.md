# mart_v2 - KB 왓섭 마트 데이터 파이프라인

KB국민카드에 전달하는 왓섭 가맹점 마트 데이터(공통정보/평가정보)를 생성하는 파이프라인.

## 파이프라인 구조

```
원본 매핑 엑셀 (or 변환 완료 엑셀/CSV)
       │
       ▼
┌─────────────────────────────────────────────┐
│  Step 1: 마케팅신업종 카테고리 매핑 (공통정보)  │
│  - 원본 엑셀 자동 감지 시 converter 변환 수행   │
│  - KB업종 → 왓섭 카테고리 매핑 (멀티프로세싱)   │
│  - DB 테이블에 매핑 결과 UPDATE               │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  Step 2: 바이트 검증 / 한글 정규화 / 품질 정제  │
│  2-a: 공통정보 후처리                         │
│    - 가맹점명/주소 바이트 초과 시 절삭           │
│    - 한글 NFD→NFC 정규화                      │
│    - 이슈 컬럼 플래그 기록                     │
│  2-b: 평가정보 후처리                         │
│    - 리뷰내용 바이트 초과 시 단위별 삭감         │
└─────────────────┬───────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────┐
│  Step 3: TXT/Excel 전달 파일 생성             │
│  - 공통정보/평가정보 → 구분자(|::|) TXT 변환    │
│  - 분할 TXT 생성 (건수 기준)                  │
└─────────────────────────────────────────────┘
```

## 디렉토리 구조

```
mart_v2/
├── pipeline.py                 # 메인 파이프라인 (진입점)
├── db_utils.py                 # NCP MySQL 연결 유틸리티
├── pyproject.toml              # 프로젝트 설정 및 의존성
├── .env                        # DB 접속 정보 (git 미추적)
│
├── kb_new_marketing/           # Step 1: 마케팅신업종 카테고리 매핑
│   ├── KB마케팅신업종_매칭_worker.py   # 매핑 워커 (멀티프로세싱)
│   ├── main.py                        # 단독 실행용 CLI
│   ├── apply_keywords.py              # 키워드 포함/제외 매칭
│   ├── convert_rule_excel.py          # 레거시 변환 스크립트
│   ├── rule_converter/                # 매핑 엑셀 → 워커 호환 형식 변환
│   │   ├── __init__.py
│   │   ├── __main__.py                #   CLI 진입점
│   │   ├── converter.py               #   변환 오케스트레이션
│   │   ├── parsers.py                 #   셀 텍스트 파싱 (업종코드, 카테고리, 키워드)
│   │   └── lookup.py                  #   마케팅신업종 코드 룩업
│   └── *.xlsx                         # 매핑 문서 (원본/변환본)
│
├── max_byte/                   # Step 2: 데이터 후처리
│   ├── __init__.py
│   ├── postprocessor.py        # 후처리 파사드 (통합 오케스트레이터)
│   ├── byte_validator.py       # 바이트 길이 검증 및 절삭
│   ├── korean_normalizer.py    # 한글 NFD→NFC 유니코드 정규화
│   └── data_cleaner.py         # 데이터 품질 정제
│
├── txt/                        # Step 3: 전달 파일 생성
│   └── KB전달데이터_구분자변환.py  # TXT/Excel 내보내기
│
└── data/                       # 출력 디렉토리
    └── KB국민카드/              # 전달 TXT 파일
```

## 환경 설정

### 요구사항

- Python 3.11+
- [uv](https://docs.astral.sh/uv/) (패키지 매니저)

### 설치

```bash
uv sync
```

### DB 접속 설정

프로젝트 루트에 `.env` 파일 생성:

```env
NCP_HOST=<호스트>
NCP_PORT=3306
NCP_USER=<사용자>
NCP_PASSWORD=<비밀번호>
```

## 사용법

### 전체 파이프라인 실행

원본 매핑 엑셀 하나로 변환 + 매핑 + 후처리 + 내보내기 전체를 실행합니다.

```bash
python pipeline.py --baseymd 202601 \
    --common-table "merchant_mart.kb_왓섭_공통정보_2602" \
    --review-table "merchant_mart.kb_왓섭_평가정보_2602" \
    --rule-file "kb_new_marketing/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

### 특정 단계만 실행

```bash
# Step 2, 3만 (후처리 + 내보내기)
python pipeline.py --baseymd 202601 --steps 2 3 \
    --common-table "merchant_mart.kb_왓섭_공통정보_2602" \
    --review-table "merchant_mart.kb_왓섭_평가정보_2602"

# 공통정보만
python pipeline.py --baseymd 202601 --steps 2 3 \
    --common-table "merchant_mart.kb_왓섭_공통정보_2602" --common-only
```

### rule_converter 단독 실행

```bash
cd kb_new_marketing
python -m rule_converter "[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

### CLI 옵션

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `--baseymd` | 기준년월 (YYYYMM) | 필수 |
| `--common-table` | 공통정보 테이블 (schema.table) | 필수 |
| `--review-table` | 평가정보 테이블 (schema.table) | None |
| `--steps` | 실행 단계 (1, 2, 3) | 1 2 3 |
| `--rule-file` | 매핑 룰 파일 경로 (Step 1 필요) | None |
| `--output-dir` | TXT 출력 디렉토리 | ./data/KB국민카드 |
| `--chunk-size` | Step 1 DB 조회 청크 크기 | 10000 |
| `--workers` | Step 1 멀티프로세싱 워커 수 | 8 |
| `--common-only` | 공통정보만 처리 | false |
| `--review-only` | 평가정보만 처리 | false |

## 주요 모듈 설명

### pipeline.py

3단계 파이프라인의 진입점. `--rule-file`로 원본 매핑 엑셀을 전달하면 자동으로 변환 여부를 판별하여 `rule_converter`를 실행한 뒤 매핑을 수행합니다.

### rule_converter

원본 매핑 엑셀(8~9컬럼)을 워커 호환 20컬럼 형식으로 변환하는 패키지.

- **parsers.py**: 업종코드 파싱, 카테고리 분류 분리, 키워드 정규화
- **lookup.py**: 마케팅신업종 시트에서 세세분류명 → 코드 매핑 테이블 구축
- **converter.py**: 파서 + 룩업을 조합하여 변환 오케스트레이션

### max_byte

DB 데이터 후처리 모듈. MySQL의 바이트 제한에 맞게 데이터를 검증/절삭합니다.

- **byte_validator.py**: 컬럼별 바이트 한도 검증 및 절삭 (EUC-KR 기준)
- **korean_normalizer.py**: macOS 등에서 발생하는 한글 NFD를 NFC로 정규화
- **data_cleaner.py**: 불필요 문자, 중복 구분자, 공백 정리 등
- **postprocessor.py**: 위 모듈을 조합하는 파사드

### db_utils.py

NCP MySQL 직접 연결 클래스. `.env`에서 접속 정보를 읽어 SQLAlchemy 엔진을 생성합니다. context manager 패턴을 지원합니다.

## 의존성

| 패키지 | 용도 |
|--------|------|
| pandas | 데이터프레임 처리 |
| numpy | 수치 연산 |
| sqlalchemy | DB 연결 및 ORM |
| pymysql | MySQL 드라이버 |
| python-dotenv | .env 환경변수 로드 |
| tqdm | 진행률 표시 |
| pyarrow | 고속 데이터 직렬화 |
| openpyxl | Excel 읽기/쓰기 |
