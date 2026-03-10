"""
NCP MySQL 직접 연결 유틸리티
============================
기존 DBConfig(SSH 터널) 대체 → NCP DB 직접 연결

사용법:
    from db_utils import NcpDB

    with NcpDB() as db:
        df = db.execute("SELECT * FROM table")   # SELECT → DataFrame
        n  = db.execute("UPDATE table SET ...")    # DML → affected rows (int)
        df = db.select("SELECT ...")               # SELECT 전용
        db.update("ALTER TABLE ...")               # DML 전용

환경변수 (.env):
    NCP_HOST, NCP_PORT, NCP_USER, NCP_PASSWORD
"""

import os
import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

from schemas import DB

# .env 로드
load_dotenv()


def _build_ncp_engine(database: str = DB.WAREHOUSE):
    """NCP MySQL 엔진 생성"""
    cfg = {
        "host": os.getenv("NCP_HOST"),
        "port": int(os.getenv("NCP_PORT", 3306)),
        "user": os.getenv("NCP_USER"),
        "password": os.getenv("NCP_PASSWORD"),
        "database": database,
        "charset": "utf8mb4",
    }
    url = (
        f"mysql+pymysql://{cfg['user']}:{cfg['password']}@"
        f"{cfg['host']}:{cfg['port']}/{cfg['database']}"
        f"?charset={cfg['charset']}"
    )
    return create_engine(url)


class NcpDB:
    """
    NCP MySQL 직접 연결 클래스.
    기존 DBConfig 인터페이스(execute, select, update, _engine) 호환.
    """

    def __init__(self, database: str = DB.WAREHOUSE):
        self._database = database
        self._engine = None

    def __enter__(self):
        self._engine = _build_ncp_engine(self._database)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if self._engine:
            self._engine.dispose()
            self._engine = None
        return False

    @property
    def engine(self):
        """SQLAlchemy Engine 접근. with 문 밖에서 호출 시 RuntimeError."""
        if self._engine is None:
            raise RuntimeError("NcpDB가 초기화되지 않았습니다. with 문 내에서 사용하세요.")
        return self._engine

    def execute(self, query: str):
        """
        SQL 실행. SELECT → DataFrame, DML → affected rows (int).
        """
        q = query.strip()
        if q.upper().startswith("SELECT") or q.upper().startswith("SHOW") or q.upper().startswith("DESC"):
            return self.select(q)
        return self.update(q)

    def select(self, query: str) -> pd.DataFrame:
        """SELECT 쿼리 실행 → DataFrame 반환"""
        with self._engine.connect() as conn:
            return pd.read_sql(text(query), conn)

    def update(self, query: str) -> int:
        """DML 쿼리 실행 → affected rows 반환"""
        with self._engine.begin() as conn:
            result = conn.execute(text(query))
            return result.rowcount
