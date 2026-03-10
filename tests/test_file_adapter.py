"""
FileNcpDB 단위 테스트
====================
파일 기반 NcpDB 어댑터의 핵심 기능을 검증합니다.

테스트 범위:
    - CSV/Parquet 파일 로드
    - SELECT/UPDATE 쿼리 실행
    - execute() 라우팅 로직
    - MySQL -> SQLite 쿼리 변환
    - 컨텍스트 매니저 라이프사이클
    - 출력 파일 생성
"""

import pytest
import pandas as pd
from pathlib import Path

from file_adapter import FileNcpDB, translate_mysql_to_sqlite


# ============================================================
# Fixtures
# ============================================================

@pytest.fixture
def data_dir(tmp_path: Path) -> Path:
    """테스트용 데이터 디렉토리 생성 (CSV + Parquet 파일)."""
    # CSV 파일 생성
    csv_df = pd.DataFrame({
        "가맹점번호": ["M001", "M002", "M003"],
        "가맹점명": ["카페A", "식당B", "마트C"],
        "업종코드": ["100", "200", "300"],
    })
    csv_df.to_csv(tmp_path / "merchants.csv", index=False)

    # Parquet 파일 생성
    pq_df = pd.DataFrame({
        "가맹점번호": ["M001", "M002"],
        "평점": [4.5, 3.8],
        "리뷰수": [120, 45],
    })
    pq_df.to_parquet(tmp_path / "reviews.parquet", index=False)

    return tmp_path


@pytest.fixture
def empty_dir(tmp_path: Path) -> Path:
    """빈 데이터 디렉토리."""
    d = tmp_path / "empty"
    d.mkdir()
    return d


# ============================================================
# 파일 로드 테스트
# ============================================================

class TestFileLoading:
    """CSV/Parquet 파일 -> SQLite 테이블 로드 테스트."""

    def test_load_csv(self, data_dir: Path):
        """CSV 파일이 SQLite 테이블로 정상 로드되는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT * FROM merchants")
            assert len(df) == 3
            assert "가맹점번호" in df.columns
            assert "가맹점명" in df.columns

    def test_load_parquet(self, data_dir: Path):
        """Parquet 파일이 SQLite 테이블로 정상 로드되는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT * FROM reviews")
            assert len(df) == 2
            assert "평점" in df.columns

    def test_load_multiple_files(self, data_dir: Path):
        """여러 파일이 각각 별도 테이블로 로드되는지 확인."""
        with FileNcpDB(data_dir) as db:
            # 두 테이블 모두 존재
            merchants = db.select("SELECT * FROM merchants")
            reviews = db.select("SELECT * FROM reviews")
            assert len(merchants) == 3
            assert len(reviews) == 2

    def test_load_empty_dir(self, empty_dir: Path):
        """빈 디렉토리에서 에러 없이 시작 가능한지 확인."""
        with FileNcpDB(empty_dir) as db:
            # sqlite_master에서 테이블 목록 조회 가능
            result = db.select(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
            assert len(result) == 0

    def test_load_nonexistent_dir(self, tmp_path: Path):
        """존재하지 않는 디렉토리에서도 에러 없이 시작 가능한지 확인."""
        with FileNcpDB(tmp_path / "nonexistent") as db:
            result = db.select(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
            assert len(result) == 0

    def test_csv_loaded_as_string(self, data_dir: Path):
        """CSV 파일이 문자열 타입으로 로드되는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT 업종코드 FROM merchants LIMIT 1")
            # CSV는 dtype=str로 로드하므로 문자열이어야 함
            assert df["업종코드"].iloc[0] == "100"


# ============================================================
# SELECT 쿼리 테스트
# ============================================================

class TestSelectQuery:
    """SELECT 쿼리 실행 및 DataFrame 반환 테스트."""

    def test_select_all(self, data_dir: Path):
        """SELECT * 쿼리가 DataFrame을 반환하는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT * FROM merchants")
            assert isinstance(df, pd.DataFrame)
            assert len(df) == 3

    def test_select_with_where(self, data_dir: Path):
        """WHERE 절이 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT * FROM merchants WHERE 가맹점번호 = 'M001'")
            assert len(df) == 1
            assert df["가맹점명"].iloc[0] == "카페A"

    def test_select_count(self, data_dir: Path):
        """COUNT 집계 쿼리가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select("SELECT COUNT(*) AS cnt FROM merchants")
            assert df["cnt"].iloc[0] == 3

    def test_select_join(self, data_dir: Path):
        """JOIN 쿼리가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            df = db.select(
                "SELECT m.가맹점명, r.평점 "
                "FROM merchants m "
                "JOIN reviews r ON m.가맹점번호 = r.가맹점번호"
            )
            assert len(df) == 2


# ============================================================
# UPDATE 쿼리 테스트
# ============================================================

class TestUpdateQuery:
    """DML 쿼리 실행 및 affected rows 반환 테스트."""

    def test_update_returns_rowcount(self, data_dir: Path):
        """UPDATE가 영향받은 행 수를 반환하는지 확인."""
        with FileNcpDB(data_dir) as db:
            n = db.update("UPDATE merchants SET 가맹점명 = '변경됨' WHERE 가맹점번호 = 'M001'")
            assert n == 1
            # 변경 확인
            df = db.select("SELECT 가맹점명 FROM merchants WHERE 가맹점번호 = 'M001'")
            assert df["가맹점명"].iloc[0] == "변경됨"

    def test_update_all_rows(self, data_dir: Path):
        """전체 행 UPDATE가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            n = db.update("UPDATE merchants SET 업종코드 = '999'")
            assert n == 3

    def test_insert(self, data_dir: Path):
        """INSERT가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            n = db.update(
                "INSERT INTO merchants (가맹점번호, 가맹점명, 업종코드) "
                "VALUES ('M004', '신규점포', '400')"
            )
            assert n == 1
            df = db.select("SELECT COUNT(*) AS cnt FROM merchants")
            assert df["cnt"].iloc[0] == 4

    def test_delete(self, data_dir: Path):
        """DELETE가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            n = db.update("DELETE FROM merchants WHERE 가맹점번호 = 'M003'")
            assert n == 1
            df = db.select("SELECT COUNT(*) AS cnt FROM merchants")
            assert df["cnt"].iloc[0] == 2

    def test_create_table_as_select(self, data_dir: Path):
        """CREATE TABLE AS SELECT가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            db.update("CREATE TABLE merchants_copy AS SELECT * FROM merchants")
            df = db.select("SELECT * FROM merchants_copy")
            assert len(df) == 3

    def test_drop_table_if_exists(self, data_dir: Path):
        """DROP TABLE IF EXISTS가 정상 작동하는지 확인."""
        with FileNcpDB(data_dir) as db:
            # 존재하는 테이블 DROP
            db.update("DROP TABLE IF EXISTS merchants")
            result = db.select(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='merchants'"
            )
            assert len(result) == 0

            # 존재하지 않는 테이블 DROP (에러 없어야 함)
            db.update("DROP TABLE IF EXISTS nonexistent_table")


# ============================================================
# execute() 라우팅 테스트
# ============================================================

class TestExecuteRouting:
    """execute() 메서드의 SELECT/DML 자동 라우팅 테스트."""

    def test_execute_select(self, data_dir: Path):
        """SELECT 쿼리가 DataFrame으로 라우팅되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.execute("SELECT * FROM merchants")
            assert isinstance(result, pd.DataFrame)

    def test_execute_update(self, data_dir: Path):
        """UPDATE 쿼리가 int로 라우팅되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.execute("UPDATE merchants SET 가맹점명 = 'X' WHERE 가맹점번호 = 'M001'")
            assert isinstance(result, int)
            assert result == 1

    def test_execute_show_tables(self, data_dir: Path):
        """SHOW TABLES가 DataFrame으로 라우팅되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.execute("SHOW TABLES")
            assert isinstance(result, pd.DataFrame)
            assert len(result) >= 2  # merchants + reviews

    def test_execute_insert(self, data_dir: Path):
        """INSERT가 int로 라우팅되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.execute(
                "INSERT INTO merchants (가맹점번호, 가맹점명, 업종코드) "
                "VALUES ('M099', 'test', '999')"
            )
            assert isinstance(result, int)


# ============================================================
# MySQL -> SQLite 변환 테스트
# ============================================================

class TestQueryTranslation:
    """translate_mysql_to_sqlite() 함수의 변환 로직 테스트."""

    def test_strip_schema_prefix(self):
        """스키마.테이블 참조에서 스키마가 제거되는지 확인."""
        result = translate_mysql_to_sqlite(
            "SELECT * FROM merchant_stage.my_table WHERE id = 1"
        )
        assert "merchant_stage." not in result
        assert "my_table" in result

    def test_strip_schema_in_create_table(self):
        """CREATE TABLE AS SELECT에서 스키마가 제거되는지 확인."""
        result = translate_mysql_to_sqlite(
            "CREATE TABLE merchant_stage.new_table AS "
            "SELECT * FROM merchant_mart.old_table"
        )
        assert "merchant_stage." not in result
        assert "merchant_mart." not in result
        assert "new_table" in result
        assert "old_table" in result

    def test_backtick_to_bracket(self):
        """백틱이 대괄호로 변환되는지 확인."""
        result = translate_mysql_to_sqlite(
            "SELECT `가맹점번호`, `가맹점명` FROM my_table"
        )
        assert "`" not in result
        assert "[가맹점번호]" in result
        assert "[가맹점명]" in result

    def test_show_tables(self):
        """SHOW TABLES가 sqlite_master 쿼리로 변환되는지 확인."""
        result = translate_mysql_to_sqlite("SHOW TABLES")
        assert "sqlite_master" in result

    def test_desc_table(self):
        """DESC 테이블이 PRAGMA table_info로 변환되는지 확인."""
        result = translate_mysql_to_sqlite("DESC my_table")
        assert "PRAGMA table_info" in result
        assert "my_table" in result

    def test_desc_with_schema(self):
        """DESC 스키마.테이블이 올바르게 변환되는지 확인."""
        result = translate_mysql_to_sqlite("DESC merchant_stage.my_table")
        assert "PRAGMA table_info" in result
        assert "my_table" in result
        assert "merchant_stage" not in result

    def test_information_schema_tables(self):
        """INFORMATION_SCHEMA.TABLES 쿼리가 sqlite_master로 변환되는지 확인."""
        result = translate_mysql_to_sqlite(
            "SELECT COUNT(*) AS cnt FROM information_schema.TABLES "
            "WHERE TABLE_SCHEMA = 'merchant_stage' AND TABLE_NAME = 'my_table'"
        )
        assert "sqlite_master" in result
        assert "my_table" in result

    def test_information_schema_columns(self):
        """INFORMATION_SCHEMA.COLUMNS 쿼리가 pragma_table_info로 변환되는지 확인."""
        result = translate_mysql_to_sqlite(
            "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = 'merchant_stage' AND TABLE_NAME = 'my_table'"
        )
        assert "pragma_table_info" in result
        assert "my_table" in result
        assert "COLUMN_NAME" in result

    def test_rename_table(self):
        """RENAME TABLE이 ALTER TABLE RENAME TO로 변환되는지 확인."""
        result = translate_mysql_to_sqlite(
            "RENAME TABLE merchant_stage.old_table TO merchant_stage.new_table"
        )
        assert "ALTER TABLE" in result
        assert "RENAME TO" in result
        assert "old_table" in result
        assert "new_table" in result

    def test_alter_comment_ignored(self):
        """ALTER TABLE COMMENT 구문이 무시(None)되는지 확인."""
        result = translate_mysql_to_sqlite(
            "ALTER TABLE merchant_stage.my_table COMMENT = '테스트 코멘트'"
        )
        assert result is None

    def test_create_database_ignored(self):
        """CREATE DATABASE 구문이 무시(None)되는지 확인."""
        result = translate_mysql_to_sqlite(
            "CREATE DATABASE IF NOT EXISTS merchant_stage"
        )
        assert result is None

    def test_alter_add_index(self):
        """ALTER TABLE ADD INDEX가 CREATE INDEX로 변환되는지 확인."""
        result = translate_mysql_to_sqlite(
            "ALTER TABLE merchant_stage.my_table ADD INDEX idx_pk (`가맹점번호`)"
        )
        assert "CREATE INDEX" in result
        assert "idx_pk" in result
        assert "my_table" in result

    def test_drop_table_with_schema(self):
        """DROP TABLE에서 스키마가 제거되는지 확인."""
        result = translate_mysql_to_sqlite(
            "DROP TABLE IF EXISTS merchant_stage.my_table"
        )
        assert "merchant_stage." not in result
        assert "my_table" in result

    def test_plain_select_unchanged(self):
        """스키마 참조 없는 일반 SELECT는 거의 변경되지 않는지 확인."""
        q = "SELECT COUNT(*) AS cnt FROM my_table WHERE id > 10"
        result = translate_mysql_to_sqlite(q)
        assert "my_table" in result
        assert "cnt" in result


# ============================================================
# 컨텍스트 매니저 라이프사이클 테스트
# ============================================================

class TestContextManager:
    """FileNcpDB 컨텍스트 매니저 동작 테스트."""

    def test_engine_not_available_outside_context(self, data_dir: Path):
        """with 문 밖에서 engine 접근 시 RuntimeError가 발생하는지 확인."""
        db = FileNcpDB(data_dir)
        with pytest.raises(RuntimeError, match="초기화"):
            _ = db.engine

    def test_engine_available_inside_context(self, data_dir: Path):
        """with 문 안에서 engine 접근이 정상적인지 확인."""
        with FileNcpDB(data_dir) as db:
            assert db.engine is not None

    def test_engine_disposed_after_exit(self, data_dir: Path):
        """with 문 종료 후 engine이 None인지 확인."""
        db = FileNcpDB(data_dir)
        with db:
            assert db.engine is not None
        with pytest.raises(RuntimeError):
            _ = db.engine

    def test_database_param_accepted(self, data_dir: Path):
        """database 파라미터가 에러 없이 수용되는지 확인 (호환성)."""
        with FileNcpDB(data_dir, database="merchant_warehouse") as db:
            df = db.select("SELECT * FROM merchants")
            assert len(df) == 3


# ============================================================
# 출력 파일 생성 테스트
# ============================================================

class TestOutputFiles:
    """__exit__ 시 Parquet 파일 생성 테스트."""

    def test_output_files_created(self, data_dir: Path, tmp_path: Path):
        """컨텍스트 종료 시 output_dir에 Parquet 파일이 생성되는지 확인."""
        output_dir = tmp_path / "output"

        with FileNcpDB(data_dir, output_dir=output_dir) as db:
            # 테이블이 로드되었는지 확인
            _ = db.select("SELECT * FROM merchants")

        # output_dir이 생성되었는지
        assert output_dir.exists()
        # Parquet 파일이 생성되었는지
        parquet_files = list(output_dir.glob("*.parquet"))
        assert len(parquet_files) >= 2  # merchants + reviews

    def test_output_file_content(self, data_dir: Path, tmp_path: Path):
        """저장된 Parquet 파일의 내용이 올바른지 확인."""
        output_dir = tmp_path / "output"

        with FileNcpDB(data_dir, output_dir=output_dir) as db:
            db.update("UPDATE merchants SET 가맹점명 = '변경됨' WHERE 가맹점번호 = 'M001'")

        # 저장된 파일 읽기
        df = pd.read_parquet(output_dir / "merchants.parquet")
        row = df[df["가맹점번호"] == "M001"]
        assert row["가맹점명"].iloc[0] == "변경됨"

    def test_new_table_saved(self, data_dir: Path, tmp_path: Path):
        """새로 생성된 테이블도 저장되는지 확인."""
        output_dir = tmp_path / "output"

        with FileNcpDB(data_dir, output_dir=output_dir) as db:
            db.update("CREATE TABLE new_table AS SELECT * FROM merchants WHERE 가맹점번호 = 'M001'")

        assert (output_dir / "new_table.parquet").exists()
        df = pd.read_parquet(output_dir / "new_table.parquet")
        assert len(df) == 1

    def test_default_output_dir(self, data_dir: Path):
        """output_dir 미지정 시 data_dir/output에 저장되는지 확인."""
        with FileNcpDB(data_dir) as db:
            _ = db.select("SELECT * FROM merchants")

        default_output = data_dir / "output"
        assert default_output.exists()

    def test_empty_table_not_saved(self, data_dir: Path, tmp_path: Path):
        """빈 테이블은 저장되지 않는지 확인."""
        output_dir = tmp_path / "output"

        with FileNcpDB(data_dir, output_dir=output_dir) as db:
            db.update("CREATE TABLE empty_table (id TEXT, name TEXT)")

        assert not (output_dir / "empty_table.parquet").exists()


# ============================================================
# 통합 시나리오 테스트
# ============================================================

class TestIntegrationScenarios:
    """실제 파이프라인 패턴을 시뮬레이션하는 통합 테스트."""

    def test_copy_table_pattern(self, data_dir: Path):
        """Step 0 테이블 복사 패턴 시뮬레이션."""
        with FileNcpDB(data_dir) as db:
            # DROP IF EXISTS + CREATE TABLE AS SELECT
            db.update("DROP TABLE IF EXISTS merchants_backup")
            db.update("CREATE TABLE merchants_backup AS SELECT * FROM merchants")
            df = db.select("SELECT * FROM merchants_backup")
            assert len(df) == 3

    def test_update_then_select_pattern(self, data_dir: Path):
        """UPDATE 후 SELECT 확인 패턴."""
        with FileNcpDB(data_dir) as db:
            db.update("UPDATE merchants SET 업종코드 = '999' WHERE 가맹점번호 = 'M001'")
            df = db.select("SELECT 업종코드 FROM merchants WHERE 가맹점번호 = 'M001'")
            assert df["업종코드"].iloc[0] == "999"

    def test_information_schema_check_pattern(self, data_dir: Path):
        """INFORMATION_SCHEMA 존재 확인 패턴 시뮬레이션."""
        with FileNcpDB(data_dir) as db:
            # 테이블 존재 확인
            df = db.execute(
                "SELECT COUNT(*) AS cnt FROM information_schema.TABLES "
                "WHERE TABLE_SCHEMA = 'merchant_stage' AND TABLE_NAME = 'merchants'"
            )
            assert isinstance(df, pd.DataFrame)
            assert df["cnt"].iloc[0] == 1

    def test_information_schema_columns_pattern(self, data_dir: Path):
        """INFORMATION_SCHEMA.COLUMNS 컬럼 목록 조회 패턴."""
        with FileNcpDB(data_dir) as db:
            df = db.execute(
                "SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                "WHERE TABLE_SCHEMA = 'merchant_stage' AND TABLE_NAME = 'merchants'"
            )
            assert isinstance(df, pd.DataFrame)
            col_names = set(df["COLUMN_NAME"].tolist())
            assert "가맹점번호" in col_names
            assert "가맹점명" in col_names

    def test_schema_qualified_query(self, data_dir: Path):
        """스키마.테이블 형식의 실제 쿼리 패턴."""
        with FileNcpDB(data_dir) as db:
            # 파이프라인에서 사용되는 패턴: schema.table
            df = db.execute("SELECT COUNT(*) AS cnt FROM merchant_stage.merchants")
            assert df["cnt"].iloc[0] == 3

    def test_alter_comment_noop(self, data_dir: Path):
        """ALTER TABLE COMMENT가 에러 없이 무시되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.update("ALTER TABLE merchants COMMENT = '테스트'")
            assert result == 0  # 무시됨

    def test_create_database_noop(self, data_dir: Path):
        """CREATE DATABASE가 에러 없이 무시되는지 확인."""
        with FileNcpDB(data_dir) as db:
            result = db.update("CREATE DATABASE IF NOT EXISTS merchant_stage")
            assert result == 0
