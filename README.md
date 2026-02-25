# mart_v2 - KB 왓섭 마트 데이터 파이프라인

KB국민카드에 월별 전달하는 왓섭 가맹점풍성화 마트 데이터(공통정보/평가정보)를 생성하는 4단계 파이프라인.

## 파이프라인 구조

```
merchant_mart (원본 DB, 읽기 전용)
       │
       ▼
┌─────────────────────────────────────────────────┐
│  Step 0: 테이블 복사                              │
│  merchant_mart → merchant_store (작업용 DB)       │
│  기존 테이블은 _backup으로 RENAME 후 재생성         │
└─────────────────┬───────────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────────┐
│  Step 1: 마케팅신업종 카테고리 매핑 (공통정보)       │
│  - 원본 매핑 엑셀 자동 감지 → rule_converter 변환   │
│  - KB업종 → 왓섭 카테고리 매핑 (멀티프로세싱 8워커)  │
│  - 미매칭 가맹점 → 폴백 매핑 (fallback_mappings.csv)│
│  - DB 테이블에 매핑 결과 UPDATE                    │
└─────────────────┬───────────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────────┐
│  Step 2: 후처리 (병렬: 공통/평가 각각 별도 DB 연결)   │
│  2-a: 공통정보                                     │
│    2.0 폐업 가맹점 상세정보 NULL 처리                │
│    2.1 31개 컬럼 바이트 검증 & 절삭                  │
│    2.2 NFD→NFC 한글 정규화 + 독립자모 NULL           │
│    2.3 데이터 품질 정제 (정크값/빈문자열/줄바꿈)       │
│  2-b: 평가정보                                     │
│    2.0 폐업 가맹점 상세정보 NULL 처리                │
│    2.1 리뷰내용 |::| 구분자 기준 바이트 절삭          │
│    2.2 NFD→NFC 한글 정규화                          │
│    2.3 데이터 품질 정제                              │
│  Step 2.5: 카테고리코드 검증 (--category-csv 시)     │
└─────────────────┬───────────────────────────────┘
                  │
                  ▼
┌─────────────────────────────────────────────────┐
│  Step 3: TXT 전달 파일 생성                        │
│  - |==| 구분자 TXT 변환 (스트리밍, 200K행 청크)      │
│  - 450MB 단위 분할 TXT 생성                        │
└─────────────────────────────────────────────────┘
       │
       ▼
  output/KB국민카드/
    DAA_M_TMDAAUH01_WASB_001_YYYYMM.dat  (평가정보)
    DAA_M_TMDAAUH02_WASB_001_YYYYMM.dat  (공통정보)
    *_part{N}.txt                         (450MB 분할)
```

## 디렉토리 구조

```
mart_v2/
├── pipeline.py                 # 메인 파이프라인 오케스트레이터 (Step 0~3)
├── db_utils.py                 # NcpDB — NCP MySQL 직접 연결 유틸리티
├── pyproject.toml              # 프로젝트 설정 및 의존성
├── .env                        # DB 접속 정보 (git 미추적)
│
├── input/                      # 인풋 데이터 (사람이 준비)
│   ├── ws_categories_*.csv            # 카테고리 마스터 CSV
│   ├── fallback_mappings.csv          # 폴백 매핑 설정
│   └── [매핑문서].xlsx                # 마케팅신업종 룰 파일
│
├── output/                     # 전달 데이터 (KB 전달용, git 미추적)
│   └── KB국민카드/                     # .dat + _part*.txt
│
├── reports/                    # 리포트 (확인용, git 미추적)
│   ├── 미매칭_가맹점_리포트.xlsx        # Step 1 미매칭 리포트
│   └── 카테고리코드_검증_리포트.xlsx    # Step 2.5 검증 리포트
│
├── kb_new_marketing/           # Step 1: 마케팅신업종 카테고리 매핑
│   ├── main.py                        # 단독 실행용 CLI 오케스트레이터
│   ├── KB마케팅신업종_매칭_worker.py     # 매핑 워커 (멀티프로세싱)
│   ├── apply_keywords.py              # 키워드 포함/제외 매칭 로직
│   ├── convert_rule_excel.py          # 레거시 변환 스크립트
│   └── rule_converter/                # 매핑 엑셀 → 워커 호환 형식 변환 패키지
│
├── max_byte/                   # Step 2: 데이터 후처리 모듈
│   ├── __init__.py                    # Postprocessor, ByteValidator 등 노출
│   ├── postprocessor.py               # 후처리 파사드 (2.0→2.1→2.2→2.3 오케스트레이션)
│   ├── byte_validator.py              # 바이트 검증 & 절삭 (3가지 전략)
│   ├── korean_normalizer.py           # 한글 NFD→NFC 정규화 + 독립자모 NULL
│   ├── data_cleaner.py               # 데이터 품질 정제 + 폐업 NULL 처리
│   └── category_validator.py          # 카테고리코드 정합성 검증 (Step 2.5)
│
├── txt/                        # Step 3: 전달 파일 생성
│   └── KB전달데이터_구분자변환.py        # |==| 구분자 TXT 스트리밍 내보내기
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

```bash
uv run python pipeline.py --baseymd 202601 \
    --common-table "kb_왓섭_공통정보_2월전달용" \
    --review-table "kb_왓섭_평가정보_2월전달용" \
    --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

### 특정 단계만 실행

```bash
# Step 0 스킵 (이미 복사된 테이블에서 매핑부터)
uv run python pipeline.py --baseymd 202601 --steps 1 2 3 \
    --common-table "kb_왓섭_공통정보_2월전달용" \
    --review-table "kb_왓섭_평가정보_2월전달용" \
    --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"

# 후처리 + 내보내기만 (Step 2, 3)
uv run python pipeline.py --baseymd 202601 --steps 2 3 \
    --common-table "kb_왓섭_공통정보_2월전달용" \
    --review-table "kb_왓섭_평가정보_2월전달용"

# 공통정보만
uv run python pipeline.py --baseymd 202601 \
    --common-table "kb_왓섭_공통정보_2월전달용" --common-only \
    --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

### rule_converter 단독 실행

```bash
cd kb_new_marketing
python -m rule_converter "../input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

### CLI 옵션

| 옵션 | 설명 | 기본값 |
|------|------|--------|
| `--baseymd` | 기준년월 (YYYYMM) | 필수 |
| `--common-table` | 공통정보 테이블명 (스키마 제외) | 필수 |
| `--review-table` | 평가정보 테이블명 (스키마 제외) | None |
| `--steps` | 실행 단계 리스트 | 0 1 2 3 |
| `--rule-file` | 매핑 룰 파일 경로 (Step 1 필요) | None |
| `--source-db` | 원본 DB | merchant_mart |
| `--dest-db` | 대상 DB | merchant_store |
| `--output-dir` | TXT 출력 디렉토리 | ./output/KB국민카드 |
| `--category-csv` | 카테고리 마스터 CSV (Step 2.5) | None |
| `--chunk-size` | Step 1 DB 조회 청크 크기 | 10000 |
| `--workers` | Step 1 멀티프로세싱 워커 수 | 8 |
| `--common-only` | 공통정보만 처리 | false |
| `--review-only` | 평가정보만 처리 | false |

## DB 스키마

| 스키마 | 역할 | 파이프라인 접근 |
|--------|------|----------------|
| `merchant_mart` | 원본 데이터 | 읽기 전용 (Step 0 소스) |
| `merchant_store` | 작업용 복사본 | 읽기/쓰기 (Step 1~3 대상) |

- 모든 테이블: `utf8mb4_0900_ai_ci` collation 통일

## 전달 파일 명명 규칙

| 파일코드 | 데이터 | 주기 |
|----------|--------|------|
| `DAA_M_TMDAAUH01_WASB_001` | 왓섭 평가정보 | 분기 |
| `DAA_M_TMDAAUH02_WASB_001` | 왓섭 공통정보 | 월별 |

## 성능

315만건 기준 (2026-02 측정):

| 단계 | 소요 시간 | 비고 |
|------|-----------|------|
| Step 0 테이블 복사 | ~137s | 공통+평가 병렬 (서버 내부 복사) |
| Step 1 마케팅신업종 매핑 | ~210s | 8워커 멀티프로세싱 |
| Step 2-a 공통정보 후처리 | ~64s | 2-a/2-b 병렬 실행 |
| Step 2-b 평가정보 후처리 | ~126s | |
| Step 3 TXT 내보내기 | ~378s | 공통+평가 병렬 |
| **전체 파이프라인** | **~15분** | |

## 주요 기술 결정

1. **pymysql raw cursor**: SQLAlchemy `text()` 파싱이 리뷰 본문의 `%D`, `:val` 패턴과 충돌하여 raw cursor 사용
2. **InnoDB 임시테이블 + UPDATE JOIN**: NCP MySQL에서 MEMORY 엔진 비활성화 상태이므로 InnoDB 기반 배치 업데이트
3. **스트리밍 TXT 내보내기**: `pd.read_sql(chunksize=200_000)` — 메모리 3GB → ~200MB로 절감
4. **CREATE TABLE AS SELECT**: 인덱스 없이 복사하여 Step 0 속도 최적화 (결과 테이블에서 인덱스 불필요)
5. **통합 UPDATE 최적화**: DataCleaner에서 4개 UPDATE → 1개 통합 UPDATE로 테이블 스캔 횟수 절감
6. **병렬 실행 (ThreadPoolExecutor)**: Step 0/2/3에서 공통정보·평가정보를 각각 별도 NcpDB 연결로 병렬 처리
7. **INSERT 단일 커넥션**: Step 1 DB 업데이트 시 batch_size=50,000 + 단일 커넥션 (454회 트랜잭션 → 1회)
8. **폴백 매핑 외부화**: 룰 미매칭 가맹점에 `input/fallback_mappings.csv` 기반 폴백 적용 (코드 수정 없이 매핑 추가 가능)

## 주의사항

1. **독립자모 NULL 처리는 리뷰에 적용 금지**: `KoreanNormalizer`의 독립자모(ㄱ-ㅎ, ㅏ-ㅣ) NULL 처리는 `왓섭_대표메뉴명` 등 짧은 필드 전용. 리뷰(`왓섭_온라인리뷰내용`)에 적용하면 `ㅋㅋ`, `ㅎㅎ`, `ㅠㅠ` 포함 리뷰가 통째로 NULL 처리되어 데이터 43%가 소실됨. 평가정보 후처리(`run_review`)에서는 `null_jamo=False`로 호출해야 함.
2. **TXT 파일코드 매핑**: `TMDAAUH01` = 평가정보(분기), `TMDAAUH02` = 공통정보(월별). 혼동 주의.
3. **`python` 명령 없음**: macOS에서는 `python3` 또는 `uv run python` 사용.
4. **한글 파일명 import**: `importlib.util` + `sys.modules` 등록 필수.
5. **DB 스키마**: `merchant_mart`(원본 읽기전용), `merchant_store`(쓰기용). 원본 직접 수정 금지.
6. **폐업 NULL 처리는 공통/평가 모두 적용**: `폐업여부=1`이면 식별 컬럼만 남기고 상세정보를 NULL 처리. 공통정보뿐 아니라 평가정보에도 Step 2.0에서 실행됨.

## 의존성

| 패키지 | 용도 |
|--------|------|
| pandas | 데이터프레임 처리 |
| numpy | 수치 연산 |
| sqlalchemy | DB 연결 |
| pymysql | MySQL 드라이버 |
| python-dotenv | .env 환경변수 로드 |
| tqdm | 진행률 표시 |
| pyarrow | 고속 데이터 직렬화 |
| openpyxl | Excel 읽기/쓰기 |
