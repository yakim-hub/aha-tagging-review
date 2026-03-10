"""
파일 기반 NcpDB 대체 어댑터 (SQLite in-memory 백엔드)
=====================================================
DB 연결 없이 Parquet/CSV 파일로 파이프라인을 실행할 수 있는 어댑터.
NcpDB와 동일한 인터페이스(execute, select, update, engine)를 제공.

사용법:
    from file_adapter import FileNcpDB

    with FileNcpDB("./data") as db:
        df = db.execute("SELECT * FROM my_table")  # SELECT -> DataFrame
        n  = db.execute("UPDATE my_table SET ...")   # DML -> affected rows (int)

파일 로딩 규칙:
    - data_dir 내 .parquet 파일 -> 파일명(stem)을 테이블명으로 로드
    - data_dir 내 .csv 파일 -> 파일명(stem)을 테이블명으로 로드 (dtype=str)
    - __exit__ 시 모든 테이블을 output_dir에 Parquet으로 저장
"""

from __future__ import annotations

import logging
import re
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine

logger = logging.getLogger(__name__)


# ============================================================
# MySQL -> SQLite 쿼리 변환
# ============================================================

# 알려진 DB 스키마 접두어 목록 (schemas.py의 DB 클래스 기반)
_KNOWN_SCHEMAS = (
    "merchant_mart", "merchant_stage", "merchant_warehouse",
    "merchant_store", "merchant_lake", "merchant_legacy",
    "merchant_play_ground", "information_schema",
)

# schema.table 참조에서 알려진 스키마를 제거하는 패턴
# merchant_stage.my_table -> my_table
# 단일 문자 alias(m.col, r.col)는 보존됨
_SCHEMA_DOT_TABLE = re.compile(
    r"\b("
    + "|".join(re.escape(s) for s in _KNOWN_SCHEMAS)
    + r")\."
    r"([a-zA-Z_\u3131-\uD79D][\w\u3131-\uD79D]*)",
    re.IGNORECASE,
)

# 백틱 -> 대괄호 변환 패턴
_BACKTICK = re.compile(r"`([^`]+)`")

# INFORMATION_SCHEMA.TABLES 쿼리 패턴
_INFO_SCHEMA_TABLES = re.compile(
    r"SELECT\s+.*?\bFROM\s+(?:information_schema|INFORMATION_SCHEMA)\.TABLES\b.*?"
    r"TABLE_NAME\s*=\s*'([^']+)'",
    re.IGNORECASE | re.DOTALL,
)

# INFORMATION_SCHEMA.COLUMNS 쿼리 패턴
_INFO_SCHEMA_COLUMNS = re.compile(
    r"SELECT\s+.*?\bFROM\s+(?:information_schema|INFORMATION_SCHEMA)\.COLUMNS\b.*?"
    r"TABLE_NAME\s*=\s*'([^']+)'",
    re.IGNORECASE | re.DOTALL,
)

# RENAME TABLE 패턴
_RENAME_TABLE = re.compile(
    r"RENAME\s+TABLE\s+(\S+)\s+TO\s+(\S+)",
    re.IGNORECASE,
)

# ALTER TABLE ... COMMENT 패턴 (SQLite 미지원 -> 무시)
_ALTER_COMMENT = re.compile(
    r"ALTER\s+TABLE\s+\S+\s+COMMENT\s*=\s*'[^']*'",
    re.IGNORECASE,
)

# ALTER TABLE ... ADD INDEX 패턴 (SQLite에서는 CREATE INDEX로 변환)
_ALTER_ADD_INDEX = re.compile(
    r"ALTER\s+TABLE\s+(\S+)\s+ADD\s+INDEX\s+(\S+)\s*\(([^)]+)\)",
    re.IGNORECASE,
)

# CREATE DATABASE IF NOT EXISTS 패턴 (SQLite 미지원 -> 무시)
_CREATE_DB = re.compile(
    r"CREATE\s+DATABASE\s+IF\s+NOT\s+EXISTS\s+\S+",
    re.IGNORECASE,
)

# DROP TABLE IF EXISTS 패턴 - 스키마.테이블 처리
_DROP_TABLE = re.compile(
    r"DROP\s+TABLE\s+IF\s+EXISTS\s+(\S+)",
    re.IGNORECASE,
)


def _strip_schema(name: str) -> str:
    """스키마.테이블 -> 테이블. 백틱/대괄호도 제거."""
    name = name.replace("`", "").replace("[", "").replace("]", "")
    if "." in name:
        return name.rsplit(".", 1)[1]
    return name


def translate_mysql_to_sqlite(query: str) -> str | None:
    """MySQL 쿼리를 SQLite 호환 쿼리로 변환.

    Returns:
        변환된 쿼리 문자열. 무시해야 할 쿼리(COMMENT, CREATE DATABASE)면 None 반환.
    """
    q = query.strip()

    # ---- 무시할 구문 ----
    if _ALTER_COMMENT.match(q):
        return None
    if _CREATE_DB.match(q):
        return None

    # ---- SHOW TABLES ----
    if q.upper().startswith("SHOW"):
        if "TABLES" in q.upper():
            return "SELECT name FROM sqlite_master WHERE type='table'"

    # ---- DESC / DESCRIBE ----
    if q.upper().startswith(("DESC ", "DESCRIBE ")):
        parts = q.split()
        table = _strip_schema(parts[1]) if len(parts) > 1 else ""
        return f"PRAGMA table_info([{table}])"

    # ---- INFORMATION_SCHEMA.TABLES (존재 확인용) ----
    m = _INFO_SCHEMA_TABLES.search(q)
    if m:
        table_name = m.group(1)
        return (
            f"SELECT COUNT(*) AS cnt FROM sqlite_master "
            f"WHERE type='table' AND name='{table_name}'"
        )

    # ---- INFORMATION_SCHEMA.COLUMNS (컬럼 목록용) ----
    m = _INFO_SCHEMA_COLUMNS.search(q)
    if m:
        table_name = m.group(1)
        return (
            f"SELECT name AS COLUMN_NAME FROM pragma_table_info('{table_name}')"
        )

    # ---- RENAME TABLE ----
    m = _RENAME_TABLE.match(q)
    if m:
        src = _strip_schema(m.group(1))
        dst = _strip_schema(m.group(2))
        return f"ALTER TABLE [{src}] RENAME TO [{dst}]"

    # ---- ALTER TABLE ... ADD INDEX -> CREATE INDEX ----
    m = _ALTER_ADD_INDEX.search(q)
    if m:
        table = _strip_schema(m.group(1))
        idx_name = _strip_schema(m.group(2))
        cols = m.group(3)
        # 백틱 제거
        cols = cols.replace("`", "")
        return f"CREATE INDEX IF NOT EXISTS [{idx_name}] ON [{table}] ({cols})"

    # ---- 일반 쿼리: 스키마.테이블 -> 테이블, 백틱 -> 대괄호 ----
    result = _SCHEMA_DOT_TABLE.sub(r"\2", q)
    result = _BACKTICK.sub(r"[\1]", result)

    return result


# ============================================================
# FileNcpDB
# ============================================================

class FileNcpDB:
    """파일 기반 NcpDB 대체 어댑터 (SQLite in-memory 백엔드).

    NcpDB와 동일한 인터페이스를 제공하여 파이프라인 코드 변경 없이
    파일 입출력으로 전환할 수 있습니다.

    Args:
        data_dir: 입력 데이터 디렉토리 (Parquet/CSV 파일 위치)
        database: 호환용 파라미터 (SQLite에서는 무시)
        output_dir: 결과 저장 디렉토리 (기본: data_dir/output)
    """

    def __init__(
        self,
        data_dir: str | Path,
        database: str = "default",
        *,
        output_dir: str | Path | None = None,
    ):
        self._data_dir = Path(data_dir)
        self._output_dir = Path(output_dir) if output_dir else self._data_dir / "output"
        self._database = database
        self._engine: Engine | None = None
        self._loaded_tables: set[str] = set()

    def __enter__(self):
        self._engine = create_engine("sqlite:///:memory:")
        self._load_files()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._engine:
            self._save_modified_tables()
            self._engine.dispose()
            self._engine = None
        return False

    @property
    def engine(self) -> Engine:
        """SQLAlchemy Engine 접근. with 문 밖에서 호출 시 RuntimeError."""
        if self._engine is None:
            raise RuntimeError("FileNcpDB가 초기화되지 않았습니다. with 문 내에서 사용하세요.")
        return self._engine

    # ---- Public API (NcpDB 호환) ----

    def execute(self, query: str):
        """SQL 실행. SELECT/SHOW/DESC -> DataFrame, DML -> affected rows (int)."""
        q = query.strip()
        if q.upper().startswith(("SELECT", "SHOW", "DESC", "DESCRIBE", "PRAGMA")):
            return self.select(q)
        return self.update(q)

    def select(self, query: str) -> pd.DataFrame:
        """SELECT 쿼리 실행 -> DataFrame 반환."""
        translated = translate_mysql_to_sqlite(query)
        if translated is None:
            return pd.DataFrame()
        with self._engine.connect() as conn:
            return pd.read_sql(text(translated), conn)

    def update(self, query: str) -> int:
        """DML 쿼리 실행 -> affected rows 반환."""
        translated = translate_mysql_to_sqlite(query)
        if translated is None:
            logger.debug("SQLite 미지원 구문 무시: %s", query[:80])
            return 0
        with self._engine.begin() as conn:
            result = conn.execute(text(translated))
            return result.rowcount

    # ---- 내부 메서드 ----

    def _load_files(self) -> None:
        """data_dir 내 모든 .parquet/.csv 파일을 SQLite 테이블로 로드."""
        if not self._data_dir.exists():
            logger.warning("데이터 디렉토리가 존재하지 않습니다: %s", self._data_dir)
            return

        for f in sorted(self._data_dir.iterdir()):
            if f.suffix == ".parquet":
                df = pd.read_parquet(f)
                table_name = f.stem
                df.to_sql(table_name, self._engine, if_exists="replace", index=False)
                self._loaded_tables.add(table_name)
                logger.info("  파일 로드: %s (%d행, %d컬럼)", f.name, len(df), len(df.columns))
            elif f.suffix == ".csv":
                df = pd.read_csv(f, dtype=str)
                table_name = f.stem
                df.to_sql(table_name, self._engine, if_exists="replace", index=False)
                self._loaded_tables.add(table_name)
                logger.info("  파일 로드: %s (%d행, %d컬럼)", f.name, len(df), len(df.columns))

        logger.info("총 %d개 테이블 로드 완료", len(self._loaded_tables))

    def _save_modified_tables(self) -> None:
        """SQLite 내 모든 테이블을 output_dir에 Parquet으로 저장."""
        self._output_dir.mkdir(parents=True, exist_ok=True)
        insp = inspect(self._engine)
        saved = 0
        for table_name in insp.get_table_names():
            with self._engine.connect() as conn:
                df = pd.read_sql(text(f'SELECT * FROM [{table_name}]'), conn)
            if not df.empty:
                out_path = self._output_dir / f"{table_name}.parquet"
                df.to_parquet(out_path, index=False)
                saved += 1
                logger.info("  테이블 저장: %s (%d행)", out_path.name, len(df))
        logger.info("총 %d개 테이블 저장 완료 -> %s", saved, self._output_dir)
