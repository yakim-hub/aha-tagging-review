# max_byte - MySQL 데이터 후처리 파이프라인

KB 왓섭 마트 데이터의 바이트 검증, 한글 정규화, 품질 정제를 수행하는 후처리 모듈.

## 사용법

```python
from db_utils import NcpDB
from max_byte import Postprocessor

with NcpDB() as db:
    pp = Postprocessor(db)

    # 전체 후처리 파이프라인 실행
    pp.run(
        table="merchant_mart.kb_왓섭_공통정보_temp",
        byte_columns={"왓섭_가맹점명": "가맹점명_이슈", "왓섭_도로명주소": "주소_이슈"},
        byte_limits={"왓섭_가맹점명": 128, "왓섭_도로명주소": 256},
        comma_cols={"왓섭_대표메뉴명"},
        normalize_col="왓섭_대표메뉴명",
        pk="가맹점번호_num",
    )

    # 또는 개별 단계만 실행
    pp.step_byte_validation(table, columns, limits, comma_cols)
    pp.step_korean_normalize(table, column, pk)
    pp.step_data_clean(table)
```

## 파이프라인 실행 순서

```
Step 2.1: ByteValidator (바이트 검증 & 절삭)
    ↓
Step 2.2: KoreanNormalizer (한글 NFD→NFC 정규화)
    ↓
Step 2.3: DataCleaner (데이터 품질 정제)
```

순서가 중요한 이유:
- **바이트 먼저**: 절삭하지 않으면 INSERT 시 바이트 초과로 에러 발생
- **정규화 다음**: NFD→NFC 변환 후 바이트 길이가 줄어들 수 있음 (분해형이 조합형보다 김)
- **품질 정제 마지막**: 정규화 완료된 텍스트에서 정크값을 판별해야 정확

## 모듈 구성

### `byte_validator.py` - ByteValidator

MySQL VARCHAR 바이트 제한 검증 및 절삭.

| 메서드 | 설명 |
|--------|------|
| `check_limits(table, columns, limits)` | 전체 컬럼 바이트 초과 일괄 체크 (단일 쿼리) |
| `validate_and_fix(table, columns, limits, comma_cols)` | 검증 + 자동 절삭 통합 워크플로우 |
| `fix_overflow_byte_aware(table, col, limit)` | 한글 3바이트 고려 바이트 기반 절삭 |
| `fix_overflow_iterative(table, col, limit, delimiter)` | 구분자 기준 반복 절삭 + 바이트 폴백 |
| `fix_overflow(table, col, limit, strategy)` | 전략 기반 절삭 (SIMPLE_LEFT / COMMA / CUSTOM) |

**절삭 전략 (TruncateStrategy)**:
- `SIMPLE_LEFT`: `LEFT(col, limit)` 문자 기반 단순 절삭
- `COMMA_DELIMITED`: 쉼표(`, `) 구분자 기준 절삭
- `CUSTOM_DELIMITER`: 사용자 정의 구분자 기준 절삭 (예: `|::|`)

**바이트 기반 절삭 로직** (`fix_overflow_byte_aware`):
1. 1차: `LEFT(col, limit//3)` 근사 절삭 (한글 최대 3바이트 기준)
2. 2차: `LEFT(col, CHAR_LENGTH(col)-1)` 1글자씩 미세 조정 (최대 100회)

### `korean_normalizer.py` - KoreanNormalizer

한글 유니코드 NFD(분해형) → NFC(조합형) 정규화.

| 메서드 | 설명 |
|--------|------|
| `normalize(table, column, pk)` | NFD→NFC 정규화 + 독립 자모 NULL 처리 |

**처리 로직**:
1. **NFD→NFC 정규화** (청크 50,000건 + 배치 500건)
   - `U+1100-U+11FF` 패턴으로 NFD 감지
   - Python `unicodedata.normalize('NFC', x)` 적용
   - `CASE WHEN pk='...' THEN '...'` 배치 UPDATE
   - SQL에서 NFC 변환 불가 → Python으로 처리
2. **독립 자모 NULL 처리**
   - `ㄱ-ㅎ`, `ㅏ-ㅣ` 포함 레코드 → NULL (단일 UPDATE)

**기본 파라미터**: `column="왓섭_대표메뉴명"`, `pk="가맹점번호_num"`

### `data_cleaner.py` - DataCleaner

무의미한 데이터를 NULL로 정리하는 품질 정제.

| 메서드 | 설명 |
|--------|------|
| `clean_all(table, menu_col, name_col, addr_col)` | 전체 품질 정제 워크플로우 (6단계) |
| `nullify_empty_strings(table, columns)` | 빈문자열(`''`) → NULL |
| `trim_whitespace(table, columns)` | 앞뒤 공백 제거 (TRIM) |
| `nullify_junk_values(table, column)` | 짧은값/특수문자/숫자만 → NULL |

**`clean_all` 처리 순서**:
1. 전체 이슈 건수 사전 집계 (10+쿼리 → 단일 쿼리 최적화)
2. 빈문자열 → NULL (`왓섭_대표메뉴명`, `왓섭_도로명주소` 통합 UPDATE)
3. 앞뒤 공백 TRIM (`왓섭_대표메뉴명`, `왓섭_가맹점명` 통합 UPDATE)
4. 메뉴명 정크값 NULL (짧은값 + 특수문자만 + 숫자만 → 단일 UPDATE)
5. 가맹점명 특수문자만 NULL (`"-"` 예외)

**정크값 판별 기준 (REGEXP)**:
- 짧은값: `CHAR_LENGTH <= 2` AND 한글/영문 아닌 것
- 특수문자만: `'^[^가-힣a-zA-Z0-9]+$'`
- 숫자만: `'^[0-9]+$'`

### `postprocessor.py` - Postprocessor

위 3개 모듈을 순차 실행하는 오케스트레이터.

| 메서드 | 설명 |
|--------|------|
| `run(table, byte_columns, ...)` | 전체 파이프라인 (2.1→2.2→2.3) |
| `step_byte_validation(...)` | Step 2.1만 실행 |
| `step_korean_normalize(...)` | Step 2.2만 실행 |
| `step_data_clean(...)` | Step 2.3만 실행 |

## 사용 컬럼

| 컬럼 | 역할 | 사용 모듈 |
|------|------|-----------|
| `가맹점번호_num` | PK (배치 UPDATE용) | KoreanNormalizer |
| `왓섭_대표메뉴명` | 메뉴명 (정규화 + 품질정제) | KoreanNormalizer, DataCleaner |
| `왓섭_가맹점명` | 가맹점명 (품질정제) | DataCleaner |
| `왓섭_도로명주소` | 주소 (품질정제) | DataCleaner |
| 바이트 체크 대상 | 동적 지정 (파라미터) | ByteValidator |

## DB 연결

`db` 객체는 `execute(query)` 메서드를 가져야 하며:
- **SELECT** → `pd.DataFrame` 반환
- **DML** → `int` (affected rows) 반환

`db_utils.NcpDB` 클래스와 호환.
