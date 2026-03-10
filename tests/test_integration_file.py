"""파일 모드 통합 스모크 테스트 — aha-post-processing.

Phase 1 스키마 상수 (DB, TableNames, PKColumns, 컬럼 목록)를 검증한다.
아직 --input-mode file이 구현되지 않았으므로 스키마 계약만 테스트한다.
"""


def test_common_output_columns_count():
    """COMMON_OUTPUT_COLUMNS가 81개 컬럼인지 검증."""
    from schemas import COMMON_OUTPUT_COLUMNS

    assert len(COMMON_OUTPUT_COLUMNS) == 81, (
        f"COMMON_OUTPUT_COLUMNS: {len(COMMON_OUTPUT_COLUMNS)}개 (기대: 81)"
    )


def test_review_output_columns_count():
    """REVIEW_OUTPUT_COLUMNS가 8개 컬럼인지 검증."""
    from schemas import REVIEW_OUTPUT_COLUMNS

    assert len(REVIEW_OUTPUT_COLUMNS) == 8, (
        f"REVIEW_OUTPUT_COLUMNS: {len(REVIEW_OUTPUT_COLUMNS)}개 (기대: 8)"
    )


def test_db_schema_names():
    """DB 클래스의 스키마 이름이 올바른지 검증."""
    from schemas import DB

    assert DB.MART == "merchant_mart"
    assert DB.STAGE == "merchant_stage"
    assert DB.WAREHOUSE == "merchant_warehouse"
    assert DB.STORE == "merchant_store"
    assert DB.LAKE == "merchant_lake"


def test_table_names_constants():
    """TableNames 클래스의 상수들이 올바른지 검증."""
    from schemas import TableNames

    assert TableNames.TEMP_RULE_UPDATES == "temp_rule_updates"
    assert TableNames.TEMP_NFC == "_tmp_nfc"
    assert hasattr(TableNames, "DEFAULT_COMMON_TABLE")
    assert hasattr(TableNames, "DEFAULT_REVIEW_TABLE")


def test_pk_columns():
    """PKColumns 상수 검증."""
    from schemas import PKColumns

    assert PKColumns.MERCHANT_ID == "가맹점번호"
    assert PKColumns.MERCHANT_ID_NUM == "가맹점번호_num"


def test_common_output_columns_structure():
    """COMMON_OUTPUT_COLUMNS의 핵심 컬럼 존재 여부 검증."""
    from schemas import COMMON_OUTPUT_COLUMNS

    required_cols = [
        "기준년월",
        "가맹점번호",
        "왓섭_대분류_카테고리명",
        "마케팅신업종대분류구분명",
        "왓섭_가맹점명",
        "왓섭_도로명주소",
        "왓섭_위도",
        "왓섭_경도",
        "KB왓섭매핑여부",
        "폐업여부",
        "왓섭KB가맹점매핑정확도등급",
    ]
    for col in required_cols:
        assert col in COMMON_OUTPUT_COLUMNS, f"'{col}'이 COMMON_OUTPUT_COLUMNS에 없음"


def test_common_output_has_30_reserved_columns():
    """COMMON_OUTPUT_COLUMNS에 30개 예약 컬럼(왓섭_가맹점풍성화정보1~30)이 존재하는지 검증."""
    from schemas import COMMON_OUTPUT_COLUMNS

    reserved = [c for c in COMMON_OUTPUT_COLUMNS if c.startswith("왓섭_가맹점풍성화정보")]
    assert len(reserved) == 30, f"예약 컬럼 수: {len(reserved)} (기대: 30)"


def test_review_output_columns_structure():
    """REVIEW_OUTPUT_COLUMNS의 핵심 컬럼 존재 여부 검증."""
    from schemas import REVIEW_OUTPUT_COLUMNS

    required_cols = [
        "기준년월",
        "가맹점번호",
        "왓섭_온라인평점",
        "왓섭_온라인리뷰수",
        "KB왓섭매핑여부",
    ]
    for col in required_cols:
        assert col in REVIEW_OUTPUT_COLUMNS, f"'{col}'이 REVIEW_OUTPUT_COLUMNS에 없음"


def test_byte_spec_columns_count():
    """BYTE_SPEC_COLUMNS가 올바른 개수인지 검증."""
    from schemas import BYTE_SPEC_COLUMNS

    # ByteSpecColumns TypedDict에 정의된 필드 수와 일치해야 함
    assert len(BYTE_SPEC_COLUMNS) > 0
    assert "가맹점번호" in BYTE_SPEC_COLUMNS
    assert "왓섭_가맹점명" in BYTE_SPEC_COLUMNS


def test_comma_delimited_columns():
    """COMMA_DELIMITED_COLUMNS 상수 검증."""
    from schemas import COMMA_DELIMITED_COLUMNS

    assert "왓섭_대표메뉴명" in COMMA_DELIMITED_COLUMNS
    assert "왓섭_정기휴무일" in COMMA_DELIMITED_COLUMNS
    assert "왓섭_주요_해시태그" in COMMA_DELIMITED_COLUMNS
    assert len(COMMA_DELIMITED_COLUMNS) == 3
