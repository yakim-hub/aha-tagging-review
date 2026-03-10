"""
aha-post-processing source package.

Public API:
    - DB: Database schema name constants
    - TableNames: Table name constants
    - PKColumns: Primary key column constants
    - FileNcpDB: 파일 기반 NcpDB 대체 어댑터
"""

from schemas import DB, PKColumns, TableNames
from file_adapter import FileNcpDB

__all__ = [
    "DB",
    "TableNames",
    "PKColumns",
    "FileNcpDB",
]
