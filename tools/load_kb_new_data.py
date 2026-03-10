"""
KB 신규 원천 데이터 적재 스크립트
DAA_M_TBDAADT01_WASB_001_202602.dat → merchant_lake

1) merchant_lake.DAA_M_TBDAADT01_WASB_001_202602 테이블 생성 + 전체 적재
2) merchant_lake.kb_card_info_integrated 에 append (PK 중복 시 긴급 중단)

Usage:
    .venv/bin/python tools/load_kb_new_data.py
    .venv/bin/python tools/load_kb_new_data.py --dry-run
"""

import logging
import sys
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from db_utils import NcpDB
from schemas import DB, TableNames

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

# ============================================================
# 설정
# ============================================================

DAT_FILE = PROJECT_ROOT / "DAA_M_TBDAADT01_WASB_001_202602.dat"
DEST_DB = DB.LAKE
RAW_TABLE = f"{DEST_DB}.DAA_M_TBDAADT01_WASB_001_202602"
INTEGRATED_TABLE = f"{DEST_DB}.{TableNames.KB_CARD_INFO_INTEGRATED}"

# DAT 파일 컬럼 (8개, |==| 구분자)
DAT_COLUMNS = [
    "가맹점번호",
    "사업자등록번호",
    "가맹점명",
    "가맹점업종코드",
    "가맹점업종명",
    "우편번호",
    "전화번호변환",
    "가맹점도로명전체주소",
]

# kb_card_info_integrated append 시 고정값
INTEGRATED_DEFAULTS = {
    "출처테이블": "DAA_M_TBDAADT01_WASB_001_202602",
    "비고": "26년 2월 kb 신규데이터 (26년 3월분) (약 만건)",
    "기준년월": "202602",
}

# ============================================================
# DDL
# ============================================================

RAW_TABLE_DDL = f"""
CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
  `가맹점번호` VARCHAR(50) NOT NULL,
  `사업자등록번호` VARCHAR(20) DEFAULT NULL,
  `가맹점명` VARCHAR(500) DEFAULT NULL,
  `가맹점업종코드` VARCHAR(10) DEFAULT NULL,
  `가맹점업종명` VARCHAR(200) DEFAULT NULL,
  `우편번호` VARCHAR(10) DEFAULT NULL,
  `전화번호변환` VARCHAR(50) DEFAULT NULL,
  `가맹점도로명전체주소` TEXT,
  PRIMARY KEY (`가맹점번호`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
  COMMENT='26년 2월 KB 신규 원천 데이터'
"""


# ============================================================
# 파일 파서
# ============================================================

def parse_dat(filepath: Path, chunk_size: int = 50_000):
    """DAT 파일 파싱 (|==| 구분자, 8개 필드)."""
    chunk = []
    with open(filepath, "r", encoding="utf-8-sig") as f:
        for line_num, line in enumerate(f, 1):
            line = line.rstrip("\n").rstrip("\r")
            if not line:
                continue

            fields = line.split("|==|")
            if len(fields) != len(DAT_COLUMNS):
                logger.warning(
                    f"  {filepath.name}:{line_num} — "
                    f"expected {len(DAT_COLUMNS)} cols, got {len(fields)}, skipping"
                )
                continue

            # strip 공백 + 빈 문자열 → None
            fields = [v.strip() if v and v.strip() else None for v in fields]
            chunk.append(fields)

            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []

    if chunk:
        yield chunk


# ============================================================
# 배치 INSERT
# ============================================================

def batch_insert(engine, table_fqn: str, columns: list[str],
                 rows: list[list], batch_size: int = 50_000) -> int:
    """pymysql executemany 배치 INSERT."""
    placeholders = ", ".join(["%s"] * len(columns))
    col_names = ", ".join(f"`{c}`" for c in columns)
    sql = f"INSERT INTO {table_fqn} ({col_names}) VALUES ({placeholders})"

    total = 0
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i + batch_size]
            cur.executemany(sql, batch)
            total += len(batch)
        raw.commit()
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()

    return total


# ============================================================
# Step 1: 원본 테이블 적재
# ============================================================

def load_raw_table(db: NcpDB, dry_run: bool = False) -> int:
    """DAT → merchant_lake.DAA_M_TBDAADT01_WASB_001_202602."""
    logger.info(f"Step 1: {RAW_TABLE} 적재")

    if not DAT_FILE.exists():
        raise FileNotFoundError(f"DAT 파일 없음: {DAT_FILE}")

    if dry_run:
        total = sum(1 for _ in open(DAT_FILE, "r", encoding="utf-8-sig") if _.strip())
        logger.info(f"  [DRY-RUN] {total:,}행 → {RAW_TABLE}")
        return 0

    db.update(RAW_TABLE_DDL)
    db.update(f"TRUNCATE TABLE {RAW_TABLE}")
    logger.info(f"  테이블 생성/초기화 완료")

    total = 0
    for chunk in parse_dat(DAT_FILE):
        inserted = batch_insert(db.engine, RAW_TABLE, DAT_COLUMNS, chunk)
        total += inserted
        logger.info(f"  {total:,}행 적재 완료")

    logger.info(f"  Step 1 완료: {total:,}행")
    return total


# ============================================================
# Step 2: kb_card_info_integrated append
# ============================================================

def append_to_integrated(db: NcpDB, dry_run: bool = False) -> int:
    """DAT → kb_card_info_integrated append (PK 중복 시 긴급 중단)."""
    logger.info(f"Step 2: {INTEGRATED_TABLE} append")

    if not DAT_FILE.exists():
        raise FileNotFoundError(f"DAT 파일 없음: {DAT_FILE}")

    # 중복 체크: DAT 파일의 가맹점번호가 이미 integrated에 있는지 확인
    logger.info("  PK 중복 사전 검사 중...")

    # DAT 파일에서 가맹점번호만 먼저 수집
    all_merchant_ids = []
    for chunk in parse_dat(DAT_FILE):
        for row in chunk:
            if row[0]:  # 가맹점번호
                all_merchant_ids.append(row[0])

    logger.info(f"  DAT 파일 가맹점번호: {len(all_merchant_ids):,}개")

    # 배치로 중복 체크 (한번에 1000개씩)
    duplicates = []
    check_batch_size = 1000
    for i in range(0, len(all_merchant_ids), check_batch_size):
        batch_ids = all_merchant_ids[i:i + check_batch_size]
        placeholders = ", ".join([f"'{mid}'" for mid in batch_ids])
        df = db.select(
            f"SELECT 가맹점번호 FROM {INTEGRATED_TABLE} "
            f"WHERE 가맹점번호 IN ({placeholders})"
        )
        if not df.empty:
            duplicates.extend(df["가맹점번호"].tolist())

    if duplicates:
        logger.error(f"  *** 긴급 중단: PK 중복 {len(duplicates)}건 발견! ***")
        logger.error(f"  중복 가맹점번호 (처음 10개): {duplicates[:10]}")
        raise RuntimeError(
            f"kb_card_info_integrated PK 중복 {len(duplicates)}건 발견. "
            f"적재를 중단합니다."
        )

    logger.info("  PK 중복 없음 확인 완료")

    if dry_run:
        logger.info(f"  [DRY-RUN] {len(all_merchant_ids):,}행 → {INTEGRATED_TABLE}")
        return 0

    # integrated 컬럼 순서로 변환
    integrated_columns = [
        "가맹점번호", "사업자등록번호", "가맹점업종코드", "가맹점명",
        "우편번호", "가맹점도로명전체주소", "가맹점업종명", "전화번호변환",
        "전화번호_정제", "search_query",
        "출처테이블", "비고", "기준년월",
    ]

    total = 0
    for chunk in parse_dat(DAT_FILE):
        integrated_rows = []
        for row in chunk:
            # DAT: [가맹점번호, 사업자등록번호, 가맹점명, 가맹점업종코드,
            #        가맹점업종명, 우편번호, 전화번호변환, 가맹점도로명전체주소]
            integrated_rows.append([
                row[0],  # 가맹점번호
                row[1],  # 사업자등록번호
                row[3],  # 가맹점업종코드
                row[2],  # 가맹점명
                row[5],  # 우편번호
                row[7],  # 가맹점도로명전체주소
                row[4],  # 가맹점업종명
                row[6],  # 전화번호변환
                None,    # 전화번호_정제
                None,    # search_query
                INTEGRATED_DEFAULTS["출처테이블"],
                INTEGRATED_DEFAULTS["비고"],
                INTEGRATED_DEFAULTS["기준년월"],
            ])

        inserted = batch_insert(db.engine, INTEGRATED_TABLE,
                                integrated_columns, integrated_rows)
        total += inserted
        logger.info(f"  {total:,}행 적재 완료")

    logger.info(f"  Step 2 완료: {total:,}행")
    return total


# ============================================================
# Main
# ============================================================

def main():
    import argparse
    parser = argparse.ArgumentParser(description="KB 신규 원천 데이터 적재")
    parser.add_argument("--dry-run", action="store_true",
                        help="적재 없이 대상 확인만")
    args = parser.parse_args()

    logger.info("=" * 60)
    logger.info("KB 신규 원천 데이터 적재")
    logger.info(f"  DAT: {DAT_FILE.name}")
    logger.info(f"  드라이런: {'O' if args.dry_run else 'X'}")
    logger.info("=" * 60)

    t = time.time()

    with NcpDB(database=DEST_DB) as db:
        raw_count = load_raw_table(db, dry_run=args.dry_run)
        integrated_count = append_to_integrated(db, dry_run=args.dry_run)

    elapsed = time.time() - t
    logger.info("=" * 60)
    logger.info(f"완료 ({elapsed:.1f}s)")
    logger.info(f"  원본 테이블: {raw_count:,}행")
    logger.info(f"  integrated: {integrated_count:,}행")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
