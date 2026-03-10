"""
Schema contracts for post-processing module.
=============================================
Single source of truth for all column names and table references
used across the aha-post-processing pipeline.

Phase 1 of DB decoupling: schema extraction and table name constantization.
Column names are documented here as TypedDicts and constant lists but are
NOT yet wired into the worker/postprocessor code (too risky for Phase 1).
Table names ARE constantized and imported from existing code.

Usage:
    from schemas import TableNames, DB

    # Table references
    full_table = f"{DB.MART}.{table_name}"
    temp_table = f"{DB.STAGE}.{TableNames.TEMP_RULE_UPDATES}"

    # Column lists (documentation / future use)
    from schemas import COMMON_OUTPUT_COLUMNS, REVIEW_OUTPUT_COLUMNS
"""

from __future__ import annotations

from typing import TypedDict


# ============================================================
# Database Schema Names
# ============================================================

class DB:
    """Database schema names used by post-processing module."""

    MART = "merchant_mart"
    STAGE = "merchant_stage"
    WAREHOUSE = "merchant_warehouse"
    STORE = "merchant_store"
    LAKE = "merchant_lake"


# ============================================================
# Table Name Constants
# ============================================================

class TableNames:
    """All table names used by post-processing module.

    Dynamic table names (user-provided via CLI args) are not included here.
    Only system-managed/internal table names are constantized.
    """

    # ---- Worker internal temp tables ----
    TEMP_RULE_UPDATES = "temp_rule_updates"

    # ---- Rule history table prefix ----
    RULE_TABLE_PREFIX = "category_rule_KB마케팅신업종"

    # ---- NFC normalization temp table ----
    TEMP_NFC = "_tmp_nfc"

    # ---- Default tables (legacy defaults, used when CLI arg omitted) ----
    DEFAULT_COMMON_TABLE = "kb_왓섭_공통정보_2601_v3"
    DEFAULT_REVIEW_TABLE = "kb_왓섭_평가정보_2601_v3"

    # ---- KB new data loading (tools/) ----
    KB_CARD_INFO_INTEGRATED = "kb_card_info_integrated"

    # ---- Mapping test stage table prefix ----
    MAPPING_TEST_PREFIX = "마케팅신업종_매핑_테스트_테이블"


# ============================================================
# Primary Key Constants
# ============================================================

class PKColumns:
    """Primary key column names."""

    MERCHANT_ID = "가맹점번호"
    MERCHANT_ID_NUM = "가맹점번호_num"


# ============================================================
# Column Name Constants - Merchant Identity
# ============================================================

# 가맹점 기본 식별 컬럼
MERCHANT_IDENTITY_COLUMNS: list[str] = [
    "가맹점번호",
    "가맹점명",
    "가맹점업종코드",
]

# ============================================================
# Column Name Constants - Watsub Category (5-level hierarchy)
# ============================================================

WATSUB_CATEGORY_COLUMNS: list[str] = [
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
]

WATSUB_CATEGORY_CODE = "왓섭_카테고리코드"

# ============================================================
# Column Name Constants - Marketing New Category (KB output)
# ============================================================

MARKETING_CATEGORY_COLUMNS: list[str] = [
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
]

# ============================================================
# Column Name Constants - Common (부가정보) Output
# ============================================================

# 81-column output for KB delivery (부가정보)
# Order matches _common_query() in KB전달데이터_구분자변환.py
COMMON_OUTPUT_COLUMNS: list[str] = [
    "기준년월",
    "가맹점번호",
    # Watsub category 5-level
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    # Marketing new category
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
    # Merchant detail
    "왓섭_가맹점명",
    "왓섭_사업자등록번호",
    "왓섭_도로명우편번호",
    "왓섭_도로명주소",
    "왓섭_위도",
    "왓섭_경도",
    "왓섭_브랜드_여부",
    "왓섭_브랜드명",
    "왓섭_직영_여부",
    "왓섭_예약_가능_여부",
    "왓섭_배달_가능_여부",
    "왓섭_포장_가능_여부",
    "왓섭_주차_가능_여부",
    "왓섭_동물_출입_가능_여부",
    "왓섭_가맹점대표연락처",
    # Business hours (7 days + holiday)
    "왓섭_월요일_영업시간",
    "왓섭_화요일_영업시간",
    "왓섭_수요일_영업시간",
    "왓섭_목요일_영업시간",
    "왓섭_금요일_영업시간",
    "왓섭_토요일_영업시간",
    "왓섭_일요일_영업시간",
    "왓섭_공휴일_영업시간",
    "왓섭_정기휴무일",
    # Payment methods
    "왓섭_카드_결제_가능_여부",
    "왓섭_카카오페이_결제_가능_여부",  # aliased from 왓섭_lblbp페이_결제_가능_여부
    "왓섭_네이버페이_결제_가능_여부",  # aliased from 왓섭_obwfs페이_결제_가능_여부
    "왓섭_제로페이_결제_가능_여부",
    "왓섭_온누리상품권_결제_가능_여부",
    "왓섭_지역화폐_결제_가능_여부",
    # Menu / hashtag
    "왓섭_대표메뉴명",
    "왓섭_대표메뉴금액",
    "왓섭_주요_해시태그",
    # Industry code
    "왓섭_표준산업분류코드",
    # Reserved columns (30 slots for future use)
    "왓섭_가맹점풍성화정보1",
    "왓섭_가맹점풍성화정보2",
    "왓섭_가맹점풍성화정보3",
    "왓섭_가맹점풍성화정보4",
    "왓섭_가맹점풍성화정보5",
    "왓섭_가맹점풍성화정보6",
    "왓섭_가맹점풍성화정보7",
    "왓섭_가맹점풍성화정보8",
    "왓섭_가맹점풍성화정보9",
    "왓섭_가맹점풍성화정보10",
    "왓섭_가맹점풍성화정보11",
    "왓섭_가맹점풍성화정보12",
    "왓섭_가맹점풍성화정보13",
    "왓섭_가맹점풍성화정보14",
    "왓섭_가맹점풍성화정보15",
    "왓섭_가맹점풍성화정보16",
    "왓섭_가맹점풍성화정보17",
    "왓섭_가맹점풍성화정보18",
    "왓섭_가맹점풍성화정보19",
    "왓섭_가맹점풍성화정보20",
    "왓섭_가맹점풍성화정보21",
    "왓섭_가맹점풍성화정보22",
    "왓섭_가맹점풍성화정보23",
    "왓섭_가맹점풍성화정보24",
    "왓섭_가맹점풍성화정보25",
    "왓섭_가맹점풍성화정보26",
    "왓섭_가맹점풍성화정보27",
    "왓섭_가맹점풍성화정보28",
    "왓섭_가맹점풍성화정보29",
    "왓섭_가맹점풍성화정보30",
    # Status flags
    "KB왓섭매핑여부",
    "폐업여부",
    "왓섭_카테고리코드",
    "왓섭_브랜드코드",
    "왓섭KB가맹점매핑정확도등급",
]

# DB source column aliases (before renaming in SELECT)
COMMON_COLUMN_ALIASES: dict[str, str] = {
    "왓섭_lblbp페이_결제_가능_여부": "왓섭_카카오페이_결제_가능_여부",
    "왓섭_obwfs페이_결제_가능_여부": "왓섭_네이버페이_결제_가능_여부",
}

# ============================================================
# Column Name Constants - Review (평가정보) Output
# ============================================================

REVIEW_OUTPUT_COLUMNS: list[str] = [
    "기준년월",
    "가맹점번호",
    "왓섭_온라인평점",
    "왓섭_온라인리뷰수",
    "왓섭_온라인리뷰내용",
    "KB왓섭매핑여부",
    "폐업여부",
    "왓섭KB가맹점매핑정확도등급",
]

# ============================================================
# Column Name Constants - ByteSpec (config.py)
# ============================================================

class ByteSpecColumns(TypedDict, total=False):
    """Columns subject to byte validation (from DEFAULT_BYTE_SPEC).

    Keys are column names, values are byte limits.
    """
    기준년월: int
    가맹점번호: int
    왓섭_사업자등록번호: int
    왓섭_도로명우편번호: int
    왓섭_대분류_카테고리명: int
    왓섭_중분류_카테고리명: int
    왓섭_소분류_카테고리명: int
    왓섭_세분류_카테고리명: int
    왓섭_세세분류_카테고리명: int
    왓섭_브랜드명: int
    왓섭_가맹점명: int
    왓섭_대표메뉴명: int
    왓섭_도로명주소: int
    왓섭_정기휴무일: int
    왓섭_주요_해시태그: int
    왓섭_가맹점대표연락처: int
    왓섭_월요일_영업시간: int
    왓섭_화요일_영업시간: int
    왓섭_수요일_영업시간: int
    왓섭_목요일_영업시간: int
    왓섭_금요일_영업시간: int
    왓섭_토요일_영업시간: int
    왓섭_일요일_영업시간: int
    왓섭_공휴일_영업시간: int
    마케팅신업종대분류구분명: int
    마케팅신업종중분류구분명: int
    마케팅신업종세분류구분명: int
    마케팅신업종세세분류구분명: int
    마케팅신업종세세분류구분코드: int
    왓섭_표준산업분류코드: int
    왓섭_카테고리코드: int
    왓섭_브랜드코드: int


# Byte-spec column names list (same 30 columns from config.py DEFAULT_BYTE_SPEC)
BYTE_SPEC_COLUMNS: list[str] = [
    "기준년월",
    "가맹점번호",
    "왓섭_사업자등록번호",
    "왓섭_도로명우편번호",
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    "왓섭_브랜드명",
    "왓섭_가맹점명",
    "왓섭_대표메뉴명",
    "왓섭_도로명주소",
    "왓섭_정기휴무일",
    "왓섭_주요_해시태그",
    "왓섭_가맹점대표연락처",
    "왓섭_월요일_영업시간",
    "왓섭_화요일_영업시간",
    "왓섭_수요일_영업시간",
    "왓섭_목요일_영업시간",
    "왓섭_금요일_영업시간",
    "왓섭_토요일_영업시간",
    "왓섭_일요일_영업시간",
    "왓섭_공휴일_영업시간",
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
    "왓섭_표준산업분류코드",
    "왓섭_카테고리코드",
    "왓섭_브랜드코드",
]

# Comma-delimited columns (special byte truncation strategy)
COMMA_DELIMITED_COLUMNS: frozenset[str] = frozenset({
    "왓섭_대표메뉴명",
    "왓섭_정기휴무일",
    "왓섭_주요_해시태그",
})


# ============================================================
# Column Name Constants - Stage Table (14-column lightweight)
# ============================================================

# Used by prepare_stage_table() in pipeline.py for mapping dry-run
STAGE_COLUMNS: list[str] = [
    "가맹점번호",
    "왓섭_가맹점명",
    "가맹점업종코드",
    "왓섭_카테고리코드",
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
]


# ============================================================
# Column Name Constants - Worker Mapping Result
# ============================================================

# Columns produced by apply_rules_optimized() per matched merchant
MAPPING_RESULT_COLUMNS: list[str] = [
    "가맹점번호",
    "가맹점명",
    "가맹점업종코드",
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
    "적용된_룰ID",
]


# ============================================================
# Column Name Constants - Worker SQL SELECT (run_category_mapping)
# ============================================================

# Columns loaded from target_table for rule matching (Step 2 in worker)
WORKER_SELECT_COLUMNS: list[str] = [
    "가맹점번호",
    # 가맹점명 is auto-detected: 왓섭_가맹점명 or 가맹점명
    "가맹점업종코드",
    "왓섭_카테고리코드",
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    # Existing marketing values (aliased as 기존_*)
    "마케팅신업종대분류구분명",  # → 기존_대분류
    "마케팅신업종중분류구분명",  # → 기존_중분류
    "마케팅신업종세분류구분명",  # → 기존_세분류
    "마케팅신업종세세분류구분명",  # → 기존_세세분류
    "마케팅신업종세세분류구분코드",  # → 기존_세세코드
]


# ============================================================
# Column Name Constants - Closed Merchant Keep Columns
# ============================================================

# Columns preserved when nullifying closed merchants (폐업여부=1)
# All other columns are set to NULL
KEEP_ON_CLOSED_COLUMNS: frozenset[str] = frozenset({
    "기준년월",
    "가맹점번호",
    "가맹점번호_num",
    "가맹점업종코드",
    "왓섭_가맹점명",
    "왓섭_브랜드_여부",
    "왓섭_직영_여부",
    "KB왓섭매핑여부",
    "폐업여부",
    "왓섭KB가맹점매핑정확도등급",
})


# ============================================================
# Column Name Constants - Rule File Columns
# ============================================================

# Expected columns in the marketing rule Excel/CSV file
RULE_FILE_COLUMNS: list[str] = [
    "룰ID",
    "왓섭_대분류_카테고리명",
    "왓섭_중분류_카테고리명",
    "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명",
    "왓섭_세세분류_카테고리명",
    "포함 구업종코드",
    "제외 구업종코드",
    "포함 키워드",
    "제외 키워드",
    "마케팅신업종대분류구분명",
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
    "비고",
]


# ============================================================
# Column Name Constants - Fallback Mapping CSV
# ============================================================

FALLBACK_CSV_COLUMNS: list[str] = [
    "왓섭_대분류",
    "왓섭_중분류",
    "왓섭_소분류",
    "마케팅신업종대분류",
    "마케팅신업종중분류",
    "마케팅신업종세분류",
    "마케팅신업종세세분류",
    "마케팅신업종세세코드",
]


# ============================================================
# Column Name Constants - Category Validator
# ============================================================

# CSV-to-DB column mapping for category validation
CATEGORY_LEVEL_MAP: dict[str, str] = {
    "대분류_이름": "왓섭_대분류_카테고리명",
    "중분류_이름": "왓섭_중분류_카테고리명",
    "소분류_이름": "왓섭_소분류_카테고리명",
    "세분류_이름": "왓섭_세분류_카테고리명",
    "세세분류_이름": "왓섭_세세분류_카테고리명",
}


# ============================================================
# Status / Flag Columns
# ============================================================

STATUS_COLUMNS: list[str] = [
    "KB왓섭매핑여부",
    "폐업여부",
    "왓섭KB가맹점매핑정확도등급",
]
