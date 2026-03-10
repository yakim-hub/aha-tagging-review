"""
db_history/ 납품 TXT/dat 파일 → merchant_stage 이력 테이블 적재

각 기간별 개별 테이블 생성 (dat 파일 명명 규칙 동일):
  - 부가정보: {common_table_template}_{baseymd}
  - 평가정보: {review_table_template}_{baseymd}

카드사별 설정(CardIssuerConfig)으로 테이블명/파일 패턴을 관리.
현재 지원: KB국민카드 (기본값)

Usage:
    # 전체 기간 로딩 (KB 기본)
    uv run python load_history.py --all

    # 특정 카드사 지정
    uv run python load_history.py --all --issuer kb

    # 특정 기간만
    uv run python load_history.py --period 20260126

    # 드라이런
    uv run python load_history.py --all --dry-run

    # 부가정보만
    uv run python load_history.py --period 20260225 --common-only
"""

import argparse
import logging
import os
import sys
import time
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from db_utils import NcpDB
from helpers import run_parallel
from schemas import DB

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

DEST_DB = DB.STORE


# ============================================================
# 카드사별 설정 (테이블명 템플릿, dat 파일 패턴, 기간 설정)
# ============================================================

@dataclass(frozen=True)
class CardIssuerConfig:
    """카드사별 테이블명/파일 패턴 설정.

    Attributes:
        name: 카드사 식별자 (예: "kb")
        label: 표시용 카드사명 (예: "KB국민카드")
        common_table_template: 부가정보 테이블명 템플릿 ({baseymd} 플레이스홀더)
        review_table_template: 평가정보 테이블명 템플릿 ({baseymd} 플레이스홀더)
        common_dat_template: 부가정보 dat 파일명 템플릿 ({baseymd} 플레이스홀더)
        review_dat_template: 평가정보 dat 파일명 템플릿 ({baseymd} 플레이스홀더)
        period_config: 기간별 설정 dict (키: 기간명, 값: baseymd/패턴/컬럼 등)
    """
    name: str
    label: str
    common_table_template: str
    review_table_template: str
    common_dat_template: str
    review_dat_template: str
    period_config: dict = field(default_factory=dict)

    def common_table_name(self, baseymd: str) -> str:
        """부가정보 이력 테이블명."""
        return self.common_table_template.format(baseymd=baseymd)

    def review_table_name(self, baseymd: str) -> str:
        """평가정보 이력 테이블명."""
        return self.review_table_template.format(baseymd=baseymd)

    def common_dat_filename(self, baseymd: str) -> str:
        """부가정보 dat 파일명."""
        return self.common_dat_template.format(baseymd=baseymd)

    def review_dat_filename(self, baseymd: str) -> str:
        """평가정보 dat 파일명."""
        return self.review_dat_template.format(baseymd=baseymd)


def _find_files(directory: Path, pattern: str) -> list[Path]:
    """macOS NFC/NFD 혼재 파일시스템 호환 파일 탐색.

    macOS는 볼륨에 따라 파일명이 NFC 또는 NFD로 저장된다.
    glob은 [왓섭]의 []를 패턴으로 해석하고, NFC/NFD 불일치도 발생하므로
    os.listdir + fnmatch 방식으로 양쪽 모두 매칭.
    """
    import fnmatch

    if not directory.exists():
        return []

    # NFC/NFD 양쪽 다 시도
    nfc_pattern = unicodedata.normalize("NFC", pattern)
    nfd_pattern = unicodedata.normalize("NFD", pattern)

    matched = []
    for name in os.listdir(directory):
        nfc_name = unicodedata.normalize("NFC", name)
        if fnmatch.fnmatch(nfc_name, nfc_pattern) or \
           fnmatch.fnmatch(name, nfd_pattern):
            matched.append(directory / name)

    return sorted(matched)

# ============================================================
# 컬럼 스키마 정의 (TXT 내보내기 순서와 동일)
# ============================================================

# 부가정보 81컬럼 (KB전달데이터_구분자변환.py _common_query 순서)
COMMON_COLUMNS = [
    "기준년월", "가맹점번호",
    "왓섭_대분류_카테고리명", "왓섭_중분류_카테고리명", "왓섭_소분류_카테고리명",
    "왓섭_세분류_카테고리명", "왓섭_세세분류_카테고리명",
    "마케팅신업종대분류구분명", "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명", "마케팅신업종세세분류구분명", "마케팅신업종세세분류구분코드",
    "왓섭_가맹점명", "왓섭_사업자등록번호", "왓섭_도로명우편번호", "왓섭_도로명주소",
    "왓섭_위도", "왓섭_경도",
    "왓섭_브랜드_여부", "왓섭_브랜드명", "왓섭_직영_여부",
    "왓섭_예약_가능_여부", "왓섭_배달_가능_여부", "왓섭_포장_가능_여부",
    "왓섭_주차_가능_여부", "왓섭_동물_출입_가능_여부",
    "왓섭_가맹점대표연락처",
    "왓섭_월요일_영업시간", "왓섭_화요일_영업시간", "왓섭_수요일_영업시간",
    "왓섭_목요일_영업시간", "왓섭_금요일_영업시간",
    "왓섭_토요일_영업시간", "왓섭_일요일_영업시간", "왓섭_공휴일_영업시간",
    "왓섭_정기휴무일",
    "왓섭_카드_결제_가능_여부", "왓섭_카카오페이_결제_가능_여부",
    "왓섭_네이버페이_결제_가능_여부", "왓섭_제로페이_결제_가능_여부",
    "왓섭_온누리상품권_결제_가능_여부", "왓섭_지역화폐_결제_가능_여부",
    "왓섭_대표메뉴명", "왓섭_대표메뉴금액", "왓섭_주요_해시태그",
    "왓섭_표준산업분류코드",
    *[f"왓섭_가맹점풍성화정보{i}" for i in range(1, 31)],
    "KB왓섭매핑여부",
    "폐업여부", "왓섭_카테고리코드", "왓섭_브랜드코드", "왓섭KB가맹점매핑정확도등급",
]

# 평가정보 8컬럼
REVIEW_COLUMNS = [
    "기준년월", "가맹점번호",
    "왓섭_온라인평점", "왓섭_온라인리뷰수", "왓섭_온라인리뷰내용",
    "KB왓섭매핑여부",
    "폐업여부", "왓섭KB가맹점매핑정확도등급",
]

# 20251030 전용 — 부가정보 77컬럼 (뒤 4개 컬럼 없음)
COMMON_COLUMNS_77 = [c for c in COMMON_COLUMNS
                     if c not in ("폐업여부", "왓섭_카테고리코드",
                                  "왓섭_브랜드코드", "왓섭KB가맹점매핑정확도등급")]

# 20251030 전용 — 평가정보 6컬럼 (뒤 2개 컬럼 없음)
REVIEW_COLUMNS_6 = [c for c in REVIEW_COLUMNS
                    if c not in ("폐업여부", "왓섭KB가맹점매핑정확도등급")]

# ============================================================
# 기간별 설정 (KB국민카드)
# ============================================================

# [왓섭]은 리터럴이므로 glob에서 [를 \[로 이스케이프
_WS = "[[]왓섭]"  # glob 패턴에서 리터럴 [ 매칭

_KB_PERIOD_CONFIG = {
    "20251030": {
        "baseymd": "202509",
        "common_pattern": f"{_WS} KB국민카드_가맹점풍성화_공통정보_20251030_part*.txt",
        "review_pattern": f"{_WS} KB국민카드_가맹점풍성화_평가정보_20251030_part*.txt",
        "common_columns": COMMON_COLUMNS_77,
        "review_columns": REVIEW_COLUMNS_6,
    },
    "20251223": {
        "baseymd": "202511",
        "common_pattern": f"{_WS} KB국민카드_가맹점풍성화_공통정보_202511_part*.txt",
        "review_pattern": f"{_WS} KB국민카드_가맹점풍성화_평가정보_202511_part*.txt",
    },
    "20260126": {
        "baseymd": "202512",
        "common_pattern": f"{_WS} KB국민카드_가맹점풍성화_공통정보_202512*.txt",
        "review_pattern": f"{_WS} KB국민카드_가맹점풍성화_평가정보_202512*.txt",
    },
    "20260225": {
        "baseymd": "202601",
        "common_pattern": "DAA_M_TMDAAUH02_WASB_001_202601.dat",
        "review_pattern": "DAA_M_TMDAAUH01_WASB_001_202601.dat",
    },
}

# ============================================================
# 카드사 설정 레지스트리
# ============================================================

KB_CONFIG = CardIssuerConfig(
    name="kb",
    label="KB국민카드",
    common_table_template="DAA_M_TMDAAUH02_WASB_001_{baseymd}",
    review_table_template="DAA_M_TMDAAUH01_WASB_001_{baseymd}",
    common_dat_template="DAA_M_TMDAAUH02_WASB_001_{baseymd}.dat",
    review_dat_template="DAA_M_TMDAAUH01_WASB_001_{baseymd}.dat",
    period_config=_KB_PERIOD_CONFIG,
)

# 카드사 레지스트리 — 새 카드사 추가 시 여기에 등록
ISSUER_REGISTRY: dict[str, CardIssuerConfig] = {
    "kb": KB_CONFIG,
}

DEFAULT_ISSUER = KB_CONFIG


def get_issuer_config(issuer_name: str) -> CardIssuerConfig:
    """카드사 식별자로 설정을 조회한다.

    Args:
        issuer_name: 카드사 식별자 (예: "kb")

    Returns:
        CardIssuerConfig 인스턴스

    Raises:
        ValueError: 등록되지 않은 카드사
    """
    key = issuer_name.lower()
    if key not in ISSUER_REGISTRY:
        available = ", ".join(sorted(ISSUER_REGISTRY.keys()))
        raise ValueError(f"알 수 없는 카드사: {issuer_name!r} (사용 가능: {available})")
    return ISSUER_REGISTRY[key]


# ============================================================
# 테이블명 헬퍼 (하위 호환용 — 기본 KB 카드사)
# ============================================================

# 하위 호환: PERIOD_CONFIG는 KB 기본값을 가리킨다
PERIOD_CONFIG = _KB_PERIOD_CONFIG


def common_table_name(baseymd: str, issuer: CardIssuerConfig = None) -> str:
    """부가정보 이력 테이블명 (dat 파일명과 동일).

    Args:
        baseymd: 기준년월
        issuer: 카드사 설정 (기본: KB국민카드)
    """
    cfg = issuer or DEFAULT_ISSUER
    return cfg.common_table_name(baseymd)


def review_table_name(baseymd: str, issuer: CardIssuerConfig = None) -> str:
    """평가정보 이력 테이블명 (dat 파일명과 동일).

    Args:
        baseymd: 기준년월
        issuer: 카드사 설정 (기본: KB국민카드)
    """
    cfg = issuer or DEFAULT_ISSUER
    return cfg.review_table_name(baseymd)


# ============================================================
# DDL 생성
# ============================================================

def _build_ddl(table_fqn: str, columns: list[str]) -> str:
    """컬럼 리스트 기반 DDL 생성 (부가정보/평가정보 공용)."""
    cols = []
    for c in columns:
        if c == "가맹점번호":
            cols.append(f"  `{c}` VARCHAR(15) NOT NULL")
        elif c == "기준년월":
            cols.append(f"  `{c}` VARCHAR(6) NOT NULL")
        elif c == "왓섭_온라인리뷰내용":
            cols.append(f"  `{c}` MEDIUMTEXT")
        else:
            cols.append(f"  `{c}` TEXT")
    col_str = ",\n".join(cols)
    return f"""
CREATE TABLE IF NOT EXISTS {table_fqn} (
{col_str},
  PRIMARY KEY (`가맹점번호`),
  KEY `idx_baseymd` (`기준년월`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
"""


def _common_ddl(baseymd: str, columns: list[str] | None = None,
                issuer: CardIssuerConfig = None) -> str:
    """부가정보 이력 테이블 DDL."""
    tbl = f"{DEST_DB}.{common_table_name(baseymd, issuer)}"
    return _build_ddl(tbl, columns or COMMON_COLUMNS)


def _review_ddl(baseymd: str, columns: list[str] | None = None,
                issuer: CardIssuerConfig = None) -> str:
    """평가정보 이력 테이블 DDL."""
    tbl = f"{DEST_DB}.{review_table_name(baseymd, issuer)}"
    return _build_ddl(tbl, columns or REVIEW_COLUMNS)


# ============================================================
# 파일 파서
# ============================================================

def parse_delimited_file(filepath: Path, expected_cols: int,
                         chunk_size: int = 50_000):
    """
    |==| 구분자 파일을 line-by-line 스트리밍 파싱.

    Yields:
        list[list[str|None]] — 청크 단위 행 리스트
    """
    chunk = []
    with open(filepath, "r", encoding="utf-8-sig") as f:
        for line_num, line in enumerate(f):
            line = line.rstrip("\n").rstrip("\r")
            if not line:
                continue

            fields = line.split("|==|")

            if len(fields) != expected_cols:
                logger.warning(
                    f"  {filepath.name}:{line_num + 1} — "
                    f"expected {expected_cols} cols, got {len(fields)}, skipping"
                )
                continue

            # 빈 문자열 → None (DB NULL)
            fields = [v if v else None for v in fields]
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
            batch = rows[i : i + batch_size]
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
# 단일 데이터 타입 로딩
# ============================================================

def load_data_type(engine, period_dir: Path, file_pattern: str,
                   table_fqn: str, columns: list[str],
                   expected_cols: int, data_label: str,
                   chunk_size: int = 50_000,
                   batch_size: int = 50_000) -> int:
    """한 데이터 타입(부가정보 or 평가정보)의 파일을 파싱하여 DB에 적재."""
    files = _find_files(period_dir, file_pattern)
    if not files:
        logger.warning(f"  {data_label}: 파일 없음 (패턴: {file_pattern})")
        return 0

    logger.info(f"  {data_label}: {len(files)}개 파일 발견")

    total_rows = 0
    for f in files:
        logger.info(f"    {f.name} 로딩 중...")
        for chunk in parse_delimited_file(f, expected_cols, chunk_size):
            inserted = batch_insert(engine, table_fqn, columns,
                                    chunk, batch_size)
            total_rows += inserted
            logger.info(f"      {total_rows:,}행 적재 완료")

    return total_rows


# ============================================================
# 기간 로딩 (별도 DB 연결 — ThreadPoolExecutor용)
# ============================================================

def _load_common_with_own_db(period_dir: Path, cfg: dict,
                              chunk_size: int, batch_size: int,
                              issuer: CardIssuerConfig = None) -> int:
    """부가정보 로딩 (별도 NcpDB 연결)."""
    baseymd = cfg["baseymd"]
    columns = cfg.get("common_columns", COMMON_COLUMNS)
    tbl = f"{DEST_DB}.{common_table_name(baseymd, issuer)}"

    with NcpDB() as db:
        db.update(_common_ddl(baseymd, columns, issuer))
        db.update(f"TRUNCATE TABLE {tbl}")
        return load_data_type(
            db.engine, period_dir, cfg["common_pattern"],
            tbl, columns, len(columns),
            "부가정보", chunk_size, batch_size,
        )


def _load_review_with_own_db(period_dir: Path, cfg: dict,
                              chunk_size: int, batch_size: int,
                              issuer: CardIssuerConfig = None) -> int:
    """평가정보 로딩 (별도 NcpDB 연결)."""
    baseymd = cfg["baseymd"]
    columns = cfg.get("review_columns", REVIEW_COLUMNS)
    tbl = f"{DEST_DB}.{review_table_name(baseymd, issuer)}"

    with NcpDB() as db:
        db.update(_review_ddl(baseymd, columns, issuer))
        db.update(f"TRUNCATE TABLE {tbl}")
        return load_data_type(
            db.engine, period_dir, cfg["review_pattern"],
            tbl, columns, len(columns),
            "평가정보", chunk_size, batch_size,
        )


def load_period(period_name: str, history_dir: Path,
                load_common: bool = True, load_review: bool = True,
                chunk_size: int = 50_000, batch_size: int = 50_000,
                dry_run: bool = False,
                issuer: CardIssuerConfig = None) -> dict:
    """한 기간의 부가정보/평가정보를 병렬로 적재.

    Args:
        period_name: 기간 폴더명 (예: "20260225")
        history_dir: db_history 디렉토리 경로
        load_common: 부가정보 적재 여부
        load_review: 평가정보 적재 여부
        chunk_size: 파일 읽기 청크 크기
        batch_size: DB INSERT 배치 크기
        dry_run: 적재 없이 대상 확인만
        issuer: 카드사 설정 (기본: KB국민카드)
    """
    cfg_issuer = issuer or DEFAULT_ISSUER
    period_cfg = cfg_issuer.period_config

    if period_name not in period_cfg:
        raise ValueError(f"알 수 없는 기간: {period_name} "
                         f"(카드사: {cfg_issuer.label}, "
                         f"사용 가능: {list(period_cfg.keys())})")

    cfg = period_cfg[period_name]
    baseymd = cfg["baseymd"]
    period_dir = history_dir / period_name

    if not period_dir.exists():
        raise FileNotFoundError(f"디렉토리 없음: {period_dir}")

    logger.info(f"[{cfg_issuer.label}] 기간 {period_name} (기준년월: {baseymd}) 적재 시작")

    if dry_run:
        if load_common:
            files = _find_files(period_dir, cfg["common_pattern"])
            logger.info(f"  [DRY-RUN] 부가정보: {len(files)}개 파일 → "
                        f"{DEST_DB}.{common_table_name(baseymd, cfg_issuer)}")
        if load_review:
            files = _find_files(period_dir, cfg["review_pattern"])
            logger.info(f"  [DRY-RUN] 평가정보: {len(files)}개 파일 → "
                        f"{DEST_DB}.{review_table_name(baseymd, cfg_issuer)}")
        return {"common": 0, "review": 0}

    tasks = {}
    if load_common:
        tasks["common"] = (_load_common_with_own_db,
                           (period_dir, cfg, chunk_size, batch_size),
                           {"issuer": cfg_issuer})
    if load_review:
        tasks["review"] = (_load_review_with_own_db,
                           (period_dir, cfg, chunk_size, batch_size),
                           {"issuer": cfg_issuer})

    def _on_done(label, rows):
        data_label = "부가정보" if label == "common" else "평가정보"
        logger.info(f"  {data_label} 적재 완료: {rows:,}행")

    return run_parallel(tasks, on_complete=_on_done)


# ============================================================
# dat 파일에서 직접 로딩 (pipeline Step 4용)
# ============================================================

def load_from_dat_files(baseymd: str, output_dir: str,
                        load_common: bool = True,
                        load_review: bool = True,
                        chunk_size: int = 50_000,
                        batch_size: int = 50_000,
                        issuer: CardIssuerConfig = None) -> dict:
    """
    pipeline Step 3에서 생성된 dat 파일을 이력 테이블에 적재.

    Args:
        baseymd: 기준년월 (예: 202601)
        output_dir: dat 파일이 있는 디렉토리 (예: ./output/KB국민카드)
        load_common: 부가정보 적재 여부
        load_review: 평가정보 적재 여부
        chunk_size: 파일 읽기 청크 크기
        batch_size: DB INSERT 배치 크기
        issuer: 카드사 설정 (기본: KB국민카드)
    """
    cfg_issuer = issuer or DEFAULT_ISSUER
    out = Path(output_dir)

    common_dat = out / cfg_issuer.common_dat_filename(baseymd)
    review_dat = out / cfg_issuer.review_dat_filename(baseymd)

    tasks = {}
    if load_common and common_dat.exists():
        cfg = {"baseymd": baseymd, "common_pattern": common_dat.name}
        tasks["common"] = (_load_common_with_own_db,
                           (out, cfg, chunk_size, batch_size),
                           {"issuer": cfg_issuer})
    elif load_common:
        logger.warning(f"부가정보 dat 파일 없음: {common_dat}")

    if load_review and review_dat.exists():
        cfg = {"baseymd": baseymd, "review_pattern": review_dat.name}
        tasks["review"] = (_load_review_with_own_db,
                           (out, cfg, chunk_size, batch_size),
                           {"issuer": cfg_issuer})
    elif load_review:
        logger.warning(f"평가정보 dat 파일 없음: {review_dat}")

    def _on_done(label, rows):
        data_label = "부가정보" if label == "common" else "평가정보"
        logger.info(f"  {data_label} 이력 적재 완료: {rows:,}행")

    return run_parallel(tasks, on_complete=_on_done)


# ============================================================
# CLI
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="db_history/ 납품 파일 → merchant_stage 이력 테이블 적재",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
    # 전체 기간 로딩
    uv run python load_history.py --all

    # 특정 기간만
    uv run python load_history.py --period 20260126

    # 드라이런 (로딩 없이 대상 확인)
    uv run python load_history.py --all --dry-run

    # 부가정보만
    uv run python load_history.py --period 20260225 --common-only
        """,
    )

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--period", type=str,
                       help="특정 기간 폴더 (예: 20251223, 20260126, 20260225)")
    group.add_argument("--all", action="store_true",
                       help="모든 기간 로딩")

    parser.add_argument("--common-only", action="store_true",
                        help="부가정보만 적재")
    parser.add_argument("--review-only", action="store_true",
                        help="평가정보만 적재")
    parser.add_argument("--dry-run", action="store_true",
                        help="적재 없이 대상 파일/테이블 확인만")
    parser.add_argument("--chunk-size", type=int, default=50_000,
                        help="파일 읽기 청크 크기 (기본: 50000)")
    parser.add_argument("--batch-size", type=int, default=50_000,
                        help="DB INSERT 배치 크기 (기본: 50000)")
    parser.add_argument("--history-dir", type=str,
                        default=str(PROJECT_ROOT / "db_history"),
                        help="db_history 디렉토리 경로")
    parser.add_argument("--issuer", type=str, default="kb",
                        help=f"카드사 식별자 (기본: kb, "
                             f"사용 가능: {', '.join(ISSUER_REGISTRY.keys())})")

    args = parser.parse_args()

    load_common = not args.review_only
    load_review = not args.common_only
    history_dir = Path(args.history_dir)
    issuer_cfg = get_issuer_config(args.issuer)

    periods = list(issuer_cfg.period_config.keys()) if args.all else [args.period]

    total_start = time.time()
    logger.info("=" * 60)
    logger.info(f"이력 테이블 적재 시작 [{issuer_cfg.label}]")
    logger.info(f"  카드사: {issuer_cfg.label} ({issuer_cfg.name})")
    logger.info(f"  대상 기간: {periods}")
    logger.info(f"  부가정보: {'O' if load_common else 'X'}")
    logger.info(f"  평가정보: {'O' if load_review else 'X'}")
    logger.info(f"  드라이런: {'O' if args.dry_run else 'X'}")
    logger.info("=" * 60)

    for period in periods:
        t = time.time()
        try:
            result = load_period(
                period, history_dir,
                load_common=load_common,
                load_review=load_review,
                chunk_size=args.chunk_size,
                batch_size=args.batch_size,
                dry_run=args.dry_run,
                issuer=issuer_cfg,
            )
            elapsed = time.time() - t
            logger.info(f"기간 {period} 완료 ({elapsed:.1f}s) — {result}")
        except Exception as e:
            logger.error(f"기간 {period} 실패: {e}", exc_info=True)

    total = time.time() - total_start
    logger.info("=" * 60)
    logger.info(f"전체 완료 | {total:.1f}s ({total / 60:.1f}분)")
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
