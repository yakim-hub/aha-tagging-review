# max_byte - MySQL 데이터 후처리 모듈

KB 왓섭 마트 데이터의 바이트 검증, 한글 정규화, 품질 정제를 수행하는 후처리 패키지.

## 사용법

```python
from db_utils import NcpDB
from max_byte import Postprocessor

with NcpDB() as db:
    pp = Postprocessor(db)

    # 공통정보 후처리 (31개 컬럼 바이트 검증 + 정규화 + 품질 정제)
    pp.run(
        table="merchant_store.kb_왓섭_공통정보_2월전달용",
        byte_columns={"왓섭_가맹점명": "가맹점명_이슈", ...},
        byte_limits={"왓섭_가맹점명": 128, ...},
        comma_cols={"왓섭_대표메뉴명", "왓섭_정기휴무일", "왓섭_주요_해시태그"},
        normalize_col="왓섭_대표메뉴명",
        pk="가맹점번호",
    )

    # 평가정보 후처리 (리뷰내용 |::| 구분자 기준 절삭)
    pp.run_review(
        table="merchant_store.kb_왓섭_평가정보_2월전달용",
        review_col="왓섭_온라인리뷰내용",
        byte_limit=3900,
        delimiter="|::|",
        pk="가맹점번호",
    )

    # 개별 단계만 실행
    pp.step_byte_validation(table, columns, limits, comma_cols)
    pp.step_korean_normalize(table, column, pk)
    pp.step_data_clean(table)
```

## 실행 순서

```
Step 2.0: DataCleaner.nullify_closed()  (폐업 가맹점 상세정보 NULL 처리)
    ↓
Step 2.1: ByteValidator  (바이트 검증 & 절삭)
    ↓
Step 2.2: KoreanNormalizer  (한글 NFD→NFC 정규화 + 독립자모 NULL)
    ↓
Step 2.3: DataCleaner.clean_all()  (데이터 품질 정제)
```

순서가 중요한 이유:
- **폐업 먼저**: 폐업 가맹점의 불필요한 컬럼을 NULL로 처리하여 이후 단계 처리량 절감
- **바이트 다음**: 절삭하지 않으면 바이트 초과로 에러 발생 가능
- **정규화 다음**: NFD→NFC 변환 후 바이트 길이가 줄어들 수 있음 (분해형이 조합형보다 김)
- **품질 정제 마지막**: 정규화 완료된 텍스트에서 정크값을 판별해야 정확

## 모듈 구성

### byte_validator.py — ByteValidator

MySQL VARCHAR 바이트 제한 검증 및 절삭.

| 메서드 | 설명 |
|--------|------|
| `check_limits(table, columns, limits)` | 전체 컬럼 바이트 초과 일괄 체크 (단일 쿼리) |
| `check_single_column(table, col, limit)` | 단일 컬럼 바이트 초과 건수 체크 |
| `validate_and_fix(table, columns, limits, comma_cols)` | 검증 + 자동 절삭 통합 워크플로우 |
| `fix_overflow_byte_aware(table, col, limit)` | 한글 3바이트 고려 바이트 기반 절삭 |
| `fix_overflow_iterative(table, col, limit, delimiter)` | 구분자 기준 반복 절삭 + 바이트 폴백 |
| `fix_overflow(table, col, limit, strategy)` | 전략 기반 절삭 |
| `print_stats(db, table, column, byte_limit)` | 바이트 크기 통계 출력 |

**절삭 전략 (TruncateStrategy)**:
- `SIMPLE_LEFT`: `LEFT(col, limit)` 문자 기반 단순 절삭
- `COMMA_DELIMITED`: 쉼표(`, `) 구분자 기준 절삭 — 대표메뉴명, 정기휴무일, 해시태그 등
- `CUSTOM_DELIMITER`: 사용자 정의 구분자 절삭 — 리뷰내용 `|::|` 등

**바이트 기반 절삭 로직** (`fix_overflow_byte_aware`):
1. 1차: `LEFT(col, limit//3)` 근사 절삭 (한글 최대 3바이트 기준)
2. 2차: `LEFT(col, CHAR_LENGTH(col)-1)` 1글자씩 미세 조정 (최대 100회)

**구분자 기반 반복 절삭** (`fix_overflow_iterative`):
1. `SUBSTRING_INDEX`로 마지막 구분자 단위 제거 (최대 10회 반복)
2. 구분자 없는 건은 `fix_overflow_byte_aware` 폴백

### korean_normalizer.py — KoreanNormalizer

한글 유니코드 NFD(분해형) → NFC(조합형) 정규화.

| 메서드 | 설명 |
|--------|------|
| `normalize(table, column, pk)` | NFD→NFC 정규화 + 독립 자모 NULL 처리 |

**처리 로직**:

1. **NFD→NFC 정규화** (chunk_size=50,000 / batch_size=500)
   - `REGEXP '[\u1100-\u11FF]'`로 NFD 포함 행만 필터링 (전체 스캔 회피)
   - Python `unicodedata.normalize('NFC', x)` 적용 (SQL로 NFC 변환 불가)
   - InnoDB 임시테이블(`_tmp_nfc`) + `UPDATE JOIN`으로 배치 반영
   - pymysql `executemany`가 multi-row INSERT로 자동 rewrite

2. **독립 자모 NULL 처리**
   - `REGEXP '[ㄱ-ㅎㅏ-ㅣ]'` 매칭 → `SET column = NULL` (단일 UPDATE)

### data_cleaner.py — DataCleaner

폐업 가맹점 NULL 처리 + 무의미한 데이터 품질 정제.

| 메서드 | 설명 |
|--------|------|
| `nullify_closed(table)` | 폐업 가맹점(`폐업여부='1'`) 상세정보 일괄 NULL 처리 |
| `clean_all(table, menu_col, name_col, addr_col)` | 전체 품질 정제 워크플로우 |
| `replace_newlines(table, columns)` | 줄바꿈(`\n`, `\r`) → 공백 치환 |
| `nullify_empty_strings(table, columns)` | 빈문자열(`''`) → NULL |
| `trim_whitespace(table, columns)` | 앞뒤 공백 제거 (TRIM) |
| `nullify_junk_values(table, column)` | 짧은값/특수문자/숫자만 → NULL |

**`nullify_closed` 유지 컬럼** (폐업이어도 NULL로 만들지 않는 컬럼):
- 기준년월, 가맹점번호, 가맹점번호_num, 가맹점업종코드
- 왓섭_가맹점명, 왓섭_브랜드_여부, 왓섭_직영_여부
- KB왓섭매핑여부, 폐업여부, 왓섭KB가맹점매핑정확도등급

**`clean_all` 최적화 전략**:
1. `_aggregate_counts()`: 10+ 카운트 쿼리 → **단일 SUM(CASE WHEN) 쿼리**로 집계
2. `_combined_update()`: 4개 UPDATE → **1개 통합 UPDATE**로 테이블 스캔 1회

**처리 순서**:
| Step | 대상 | 처리 |
|------|------|------|
| 0-a | 전체 VARCHAR/TEXT | 줄바꿈 → 공백 (TXT 행 구분자 충돌 방지) |
| 1 | 왓섭_대표메뉴명, 왓섭_도로명주소 | 빈문자열 → NULL |
| 2 | 왓섭_대표메뉴명, 왓섭_가맹점명 | TRIM (앞뒤 공백 제거) |
| 3 | 왓섭_대표메뉴명 | 짧은값(≤2자, 한글/영문 제외) → NULL |
| 4 | 왓섭_대표메뉴명 | 특수문자만 → NULL |
| 5 | 왓섭_대표메뉴명 | 숫자만 → NULL |
| 6 | 왓섭_가맹점명 | 특수문자만 → NULL (`"-"` 예외) |

### postprocessor.py — Postprocessor

위 3개 모듈을 순차 실행하는 오케스트레이터 파사드.

| 메서드 | 설명 |
|--------|------|
| `run(table, byte_columns, ...)` | 공통정보 후처리 (2.0→2.1→2.2→2.3) |
| `run_review(table, review_col, ...)` | 평가정보 후처리 (바이트절삭→정규화→품질정제) |
| `step_byte_validation(...)` | Step 2.1만 |
| `step_korean_normalize(...)` | Step 2.2만 |
| `step_data_clean(...)` | Step 2.3만 |

### category_validator.py — CategoryValidator (Step 2.5)

카테고리코드 정합성 검증. **DB 수정 없음** — 리포트만 생성.

| 메서드 | 설명 |
|--------|------|
| `validate(table, output_dir)` | 카테고리코드 검증 실행, 리포트 Excel 저장 |

**검증 항목 3가지**:
1. **미등록 코드**: DB에는 있지만 CSV 마스터에 없는 카테고리코드
2. **폐지 코드**: DB 카테고리코드가 CSV에서 `사용여부=N`
3. **카테고리명 불일치**: 코드는 매칭되지만 카테고리명(대/중/소/세/세세)이 다른 건

```python
from max_byte import CategoryValidator

validator = CategoryValidator(db, "input/ws_categories_20260223.csv")
result = validator.validate("merchant_store.kb_왓섭_공통정보_2월전달용", "reports")
# → reports/카테고리코드_검증_리포트.xlsx 생성
```

**트리거**: `pipeline.py --steps 2 --category-csv input/ws_categories_*.csv`

## DB 연결 인터페이스

`db` 객체는 다음 인터페이스를 만족해야 합니다:

| 메서드 | 입력 | 반환 |
|--------|------|------|
| `execute(query)` | SQL 문자열 | SELECT → `pd.DataFrame`, DML → `int` (affected rows) |
| `_engine` | - | SQLAlchemy Engine (raw_connection 접근용) |

`db_utils.NcpDB` 클래스와 호환.

## 성능

315만건 기준:
- 공통정보 후처리 (31컬럼): ~64s
- 평가정보 후처리 (리뷰내용): ~126s
