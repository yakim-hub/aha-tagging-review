# kb_new_marketing - 마케팅신업종 카테고리 매핑

KB 마케팅신업종 분류체계를 왓섭 카테고리에 매핑하는 모듈.
매핑 엑셀 문서를 파싱하여 DB 테이블에 5개 컬럼(대/중/세/세세분류명 + 코드)을 UPDATE합니다.

## 사용법

### pipeline.py에서 호출 (권장)

```bash
# pipeline.py Step 1에서 자동 실행
uv run python pipeline.py --baseymd 202601 \
    --common-table "kb_왓섭_공통정보_2월전달용" \
    --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
```

원본 매핑 엑셀(카테고리매핑_취합본 시트)을 전달하면 자동으로 `rule_converter`가 실행되어 워커 호환 형식(`마케팅신업종룰` 시트)으로 변환합니다.

### 단독 실행

```bash
# CLI로 직접 실행
uv run python kb_new_marketing/main.py \
    -r "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx" \
    -t "merchant_store.kb_왓섭_공통정보_2월전달용"

# 옵션
    -c 5000       # 청크 크기 (기본: 10000)
    -w 4          # 워커 수 (기본: 8)
    --dry-run     # 테이블 검증만 수행
    --no-auto-create  # 누락 컬럼 자동생성 비활성화
```

### rule_converter 단독 실행

```bash
cd kb_new_marketing
python -m rule_converter "../input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
# → *_converted.xlsx 생성
```

## 모듈 구성

### main.py — CLI 오케스트레이터

| 함수 | 설명 |
|------|------|
| `validate_target_table(db, table)` | 대상 테이블 존재 및 필수 컬럼 검증 (누락 시 자동 생성) |
| `print_summary(result, elapsed)` | 매핑 결과 요약 출력 |

**필수 컬럼**:
- SELECT용: `가맹점번호`, `가맹점업종코드`, `왓섭_카테고리코드`, `왓섭_가맹점명`(또는 `가맹점명`)
- UPDATE용: `마케팅신업종대분류구분명`, `마케팅신업종중분류구분명`, `마케팅신업종세분류구분명`, `마케팅신업종세세분류구분명`, `마케팅신업종세세분류구분코드`

UPDATE 컬럼이 없으면 `VARCHAR(100)` 타입으로 자동 생성합니다.

### KB마케팅신업종_매칭_worker.py — 매핑 워커

멀티프로세싱 기반 카테고리 매핑 엔진.

- `run_category_mapping(rule_filepath, target_table, chunk_size, num_workers, engine)`
- DB 테이블을 `chunk_size` 단위로 읽어 `num_workers` 병렬 매핑
- 룰 우선순위에 따라 매핑 → DB UPDATE

### rule_converter/ — 매핑 엑셀 변환 패키지

원본 매핑 엑셀(8~9컬럼)을 워커 호환 20컬럼 형식으로 변환.

| 모듈 | 역할 |
|------|------|
| `converter.py` | 변환 오케스트레이션 — 파서 + 룩업 조합 |
| `parsers.py` | 셀 텍스트 파싱 — 업종코드(포함/제외), 카테고리(대~세세), 키워드 정규화 |
| `lookup.py` | 마케팅신업종 시트에서 세세분류명 → 코드 매핑 테이블 구축 |

**변환 판별 기준**: 엑셀 시트명으로 자동 판별
- `마케팅신업종룰` 시트 있음 → 변환 완료본 (그대로 사용)
- `카테고리매핑_취합본` 시트 있음 → 원본 (변환 필요)

### apply_keywords.py — 키워드 적용 유틸리티

구 매핑 파일의 키워드 브랜칭 패턴을 신 매핑 파일에 적용하는 스크립트.

## 매핑 흐름

```
원본 매핑 엑셀 (.xlsx)
    │
    ├─ 시트: 카테고리매핑_취합본
    │       rule_converter가 자동 변환
    │       ↓
    │  변환본 (.xlsx) — 마케팅신업종룰 시트
    │
    └─ 시트: 마케팅신업종룰
            이미 변환 완료 → 그대로 사용
    │
    ▼
KB마케팅신업종_매칭_worker.py
    │
    ├─ Step 1: 룰 파싱 (우선순위, 업종코드, 카테고리, 키워드)
    ├─ Step 2: DB 테이블 청크 로드 (chunk_size=10000)
    ├─ Step 3: 멀티프로세싱 매핑 (num_workers=8)
    ├─ Step 3.5: 미매칭 → 폴백 매핑 (input/fallback_mappings.csv)
    │             └─ 폴백으로도 미매칭 → reports/미매칭_가맹점_리포트.xlsx
    ├─ Step 4: DB UPDATE (임시테이블 + UPDATE JOIN, batch=50000)
    ├─ Step 5: 변경 내역 분석 (기존값 vs 신규값 비교)
    └─ Step 6: 임시 테이블 정리 (temp_rule_updates, category_rule_* DROP)
```

### 폴백 매핑

룰 매칭이 안 된 가맹점에 대해 왓섭 카테고리(대/중/소분류) 기준으로 폴백 매핑을 적용합니다.

- **소스**: `input/fallback_mappings.csv`
- **키**: (왓섭_대분류, 왓섭_중분류, 왓섭_소분류)
- **값**: 마케팅신업종 대/중/세/세세분류명 + 코드
- 폴백으로도 매핑 안 된 건 → `reports/미매칭_가맹점_리포트.xlsx`로 저장

## 매핑 결과

| 컬럼 | 설명 |
|------|------|
| `마케팅신업종대분류구분명` | 대분류 (예: 음식) |
| `마케팅신업종중분류구분명` | 중분류 (예: 한식) |
| `마케팅신업종세분류구분명` | 세분류 (예: 찌개/전골) |
| `마케팅신업종세세분류구분명` | 세세분류 (예: 김치찌개) |
| `마케팅신업종세세분류구분코드` | KB 세세분류 코드 |
