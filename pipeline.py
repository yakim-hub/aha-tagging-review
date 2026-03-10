"""
KB 왓섭 마트 데이터 파이프라인
==============================
6단계 순차 실행:
  Step 0:   copy              → merchant_mart 원본 테이블을 merchant_stage로 복사
  Step 0.5: category_validate → 카테고리코드 검증 (DB 수정 없음, 리포트만)
  Step 1:   kb_new_marketing  → 마케팅신업종 카테고리 매핑 (부가정보)
  Step 2:   max_byte          → 바이트 검증 / 한글 정규화 / 데이터 품질 정제
             2-a: 부가정보 후처리
             2-b: 평가정보 후처리
  Step 3:   txt               → TXT/Excel 전달 파일 생성
  Step 4:   history           → 이력 테이블 적재 (dat → merchant_stage 개별 테이블)

카테고리 검증(Step 0.5)은 매핑(Step 1) 전에 실행.
불일치가 있으면 경고 후 사용자 확인을 거쳐 매핑 진행.

원본(merchant_mart)은 읽기 전용, 모든 쓰기는 merchant_stage 대상.

Usage:
    # 전체 파이프라인 (복사 → 변환 → 매핑 → 후처리 → 내보내기)
    python pipeline.py --baseymd 202601 \\
        --common-table "kb_왓섭_공통정보_2월전달용" \\
        --review-table "kb_왓섭_평가정보_2월전달용" \\
        --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"

    # Step 0 스킵 (이미 복사된 테이블 사용)
    python pipeline.py --baseymd 202601 --steps 1 2 3 \\
        --common-table "kb_왓섭_공통정보_2월전달용" \\
        --review-table "kb_왓섭_평가정보_2월전달용" \\
        --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
"""

import argparse
import logging
import sys
import time
from pathlib import Path

# 프로젝트 루트 / 소스 디렉토리
PROJECT_ROOT = Path(__file__).resolve().parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import pandas as pd

from config import step
from helpers import import_korean_module, run_parallel
from db_utils import NcpDB
from schemas import DB, TableNames

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# DB 스키마 기본값 (schemas.py의 DB 클래스에서 관리)
SOURCE_DB = DB.MART
DEST_DB = DB.STAGE
STAGE_DB = DB.STAGE


# ============================================================
# 병렬 실행 헬퍼 (각 스레드에서 별도 DB 연결 사용)
# ============================================================
def _copy_with_own_db(table_name: str, source_db: str, dest_db: str):
    """테이블 복사를 별도 NcpDB 연결로 실행."""
    with NcpDB() as own_db:
        step_copy_tables(own_db, table_name, source_db, dest_db)


def _run_with_own_db(step_fn, table: str, **kwargs):
    """후처리 step 함수를 별도 NcpDB 연결로 실행."""
    with NcpDB() as own_db:
        return step_fn(own_db, table, **kwargs)


def _export_with_own_db(export_fn, baseymd, output_dir, **kwargs):
    """TXT 내보내기 함수를 별도 NcpDB 연결로 실행."""
    with NcpDB() as own_db:
        return export_fn(own_db, baseymd, output_dir, **kwargs)


# ============================================================
# Step 0: 원본 테이블 복사 (merchant_mart → merchant_stage)
# ============================================================
def step_copy_tables(db: NcpDB, table_name: str,
                     source_db: str = SOURCE_DB,
                     dest_db: str = DEST_DB) -> None:
    """원본 테이블을 dest DB로 구조+데이터 복사.

    기존 테이블이 있으면 _backup으로 RENAME 후 재생성.
    """
    src = f"{source_db}.{table_name}"
    dst = f"{dest_db}.{table_name}"
    bak = f"{dest_db}.{table_name}_backup"

    # 기존 backup 테이블 제거 → 현재 테이블을 backup으로 RENAME
    db.update(f"DROP TABLE IF EXISTS {bak}")

    # 현재 테이블이 존재하면 backup으로 RENAME
    exists = db.execute(
        f"SELECT COUNT(*) AS cnt FROM information_schema.TABLES "
        f"WHERE TABLE_SCHEMA = '{dest_db}' AND TABLE_NAME = '{table_name}'"
    )['cnt'].iloc[0]

    if exists:
        db.update(f"RENAME TABLE {dst} TO {bak}")
        logger.info(f"  기존 테이블 백업: {dst} → {bak}")

    # 원본에서 새로 복사
    logger.info(f"  {src} → {dst} 복사 중...")
    db.update(f"CREATE TABLE {dst} AS SELECT * FROM {src}")

    logger.info(f"  복사 완료: {dst}")


@step("Step 0: 테이블 복사")
def step_copy(db: NcpDB, common_table: str, review_table: str | None,
              source_db: str = SOURCE_DB, dest_db: str = DEST_DB,
              common: bool = True, review: bool = True) -> None:
    """Step 0: merchant_mart → merchant_stage 테이블 복사 (병렬)"""
    logger.info("Step 0: 원본 테이블 복사 (merchant_mart → merchant_stage)")

    tasks = {}
    if common:
        tasks["부가정보"] = (_copy_with_own_db, (common_table, source_db, dest_db))
    if review and review_table:
        tasks["평가정보"] = (_copy_with_own_db, (review_table, source_db, dest_db))
    run_parallel(tasks, on_complete=lambda lbl, _: logger.info(f"  {lbl} 복사 완료"))


# ============================================================
# Stage 테이블 준비 (매핑 테스트용 경량 테이블)
# ============================================================
#
# 목적:
#   사무직 담당자가 매핑 Dry-Run 테스트 시 바라보는 전용 테이블.
#   merchant_stage의 공통정보 테이블(31+ 컬럼)에서 매핑에 필요한
#   14개 컬럼만 추출하여 merchant_stage에 경량 테이블로 생성합니다.
#
# 사용 시점:
#   개발자가 매월 파이프라인 실행 후 (또는 DB 데이터 변경 후) 1회 실행.
#   사무직 담당자는 이 테이블의 캐시만 사용하므로 DB 변동을 신경쓰지 않아도 됩니다.
#
# 테이블명 규칙:
#   {원본 테이블명}_{YYYYMMDD} (생성일 타임스탬프)
#   예: kb_왓섭_공통정보_2월전달용_20260227
#   → 테이블명으로 언제 생성된 데이터인지 바로 확인 가능
#
# 포함 컬럼 (14개):
#   - 가맹점번호:              PK, 가맹점 식별자
#   - 가맹점명:                키워드 매칭 대상 (룰의 포함/제외키워드와 비교)
#   - 가맹점업종코드:          업종코드 매칭 대상 (룰의 포함/제외업종코드와 비교)
#   - 왓섭_카테고리코드:       왓섭 카테고리 식별 코드
#   - 왓섭_대분류_카테고리명:  룰 인덱싱 키 (5단계 카테고리 중 1단계)
#   - 왓섭_중분류_카테고리명:  룰 인덱싱 키 (2단계)
#   - 왓섭_소분류_카테고리명:  룰 인덱싱 키 (3단계)
#   - 왓섭_세분류_카테고리명:  룰 인덱싱 키 (4단계)
#   - 왓섭_세세분류_카테고리명: 룰 인덱싱 키 (5단계)
#   - 마케팅신업종대분류구분명:  매핑 결과 (대분류)
#   - 마케팅신업종중분류구분명:  매핑 결과 (중분류)
#   - 마케팅신업종세분류구분명:  매핑 결과 (세분류)
#   - 마케팅신업종세세분류구분명: 매핑 결과 (세세분류)
#   - 마케팅신업종세세분류구분코드: 매핑 결과 코드
#
_STAGE_COLUMNS = [
    "가맹점번호",              # PK
    "왓섭_가맹점명",           # 키워드 매칭 대상
    "가맹점업종코드",          # 업종코드 매칭 대상
    "왓섭_카테고리코드",       # 카테고리 식별
    "왓섭_대분류_카테고리명",  # 룰 인덱싱 (1단계)
    "왓섭_중분류_카테고리명",  # 룰 인덱싱 (2단계)
    "왓섭_소분류_카테고리명",  # 룰 인덱싱 (3단계)
    "왓섭_세분류_카테고리명",  # 룰 인덱싱 (4단계)
    "왓섭_세세분류_카테고리명",  # 룰 인덱싱 (5단계)
    "마케팅신업종대분류구분명",  # 기존 매핑 결과
    "마케팅신업종중분류구분명",
    "마케팅신업종세분류구분명",
    "마케팅신업종세세분류구분명",
    "마케팅신업종세세분류구분코드",
]


def prepare_stage_table(
    common_table: str,
    source_db: str = DEST_DB,
    stage_db: str = STAGE_DB,
) -> str:
    """매핑 테스트용 경량 stage 테이블을 생성합니다.

    merchant_stage의 공통정보 테이블에서 매핑에 필요한 14개 컬럼만 추출하여
    merchant_stage에 타임스탬프 테이블명으로 생성합니다.

    테이블명 형식: 마케팅신업종_매핑_테스트_테이블_{YYYYMMDD_HHMMSS}
    예: 마케팅신업종_매핑_테스트_테이블_20260227_143052

    이 함수는 개발자가 실행합니다. 사무직 담당자는 생성된 테이블의
    캐시(.cache/)만 사용하므로 DB 변동을 직접 관리할 필요가 없습니다.

    Args:
        common_table: 원본 테이블명 (스키마 제외, 예: kb_왓섭_공통정보_2월전달용)
        source_db: 원본 DB 스키마 (기본: merchant_stage)
        stage_db: stage DB 스키마 (기본: merchant_stage)

    Returns:
        생성된 stage 테이블명 (타임스탬프 포함)
    """
    from datetime import datetime as dt

    timestamp = dt.now().strftime('%Y%m%d_%H%M%S')
    stage_table = f"마케팅신업종_매핑_테스트_테이블_{timestamp}"
    src = f"{source_db}.{common_table}"
    dst = f"{stage_db}.{stage_table}"

    with NcpDB() as db:
        # ── 원본 컬럼 확인 ──
        df_cols = db.select(
            f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE TABLE_SCHEMA = '{source_db}' AND TABLE_NAME = '{common_table}'"
        )
        existing = set(df_cols['COLUMN_NAME'].tolist())

        # ── SELECT 컬럼 조합 ──
        select_cols = []
        for col in _STAGE_COLUMNS:
            if col in existing:
                select_cols.append(col)
            else:
                logger.warning(f"  컬럼 '{col}'이 원본에 없어 NULL로 대체")
                select_cols.append(f"NULL AS {col}")

        select_str = ", ".join(select_cols)

        # ── stage DB 스키마 생성 (없으면) ──
        db.update(f"CREATE DATABASE IF NOT EXISTS {stage_db}")

        # ── 기존 동일 이름 테이블 DROP → 재생성 ──
        db.update(f"DROP TABLE IF EXISTS {dst}")

        sql = (
            f"CREATE TABLE {dst} AS "
            f"SELECT {select_str} FROM {src} "
            f"WHERE 왓섭_대분류_카테고리명 IS NOT NULL"
        )
        db.update(sql)

        # ── 테이블 코멘트 추가 (언제, 어디서, 어떤 데이터인지 기록) ──
        comment = (
            f"매핑 테스트용 stage 테이블 | "
            f"원본: {src} | "
            f"생성일: {dt.now().strftime('%Y-%m-%d %H:%M')} | "
            f"컬럼: {len(_STAGE_COLUMNS)}개 (매핑 필수 컬럼만)"
        )
        db.update(f"ALTER TABLE {dst} COMMENT = '{comment}'")

        row_count = db.select(f"SELECT COUNT(*) AS cnt FROM {dst}")['cnt'].iloc[0]
        logger.info(f"  Stage 테이블 생성 완료: {dst} ({row_count:,}건, {len(_STAGE_COLUMNS)}컬럼)")

    return stage_table


# ============================================================
# Step 1: 마케팅신업종 카테고리 매핑 (부가정보)
# ============================================================
_MAPPING_SHEET_CANDIDATES = ('카테고리매핑_취합본_수정', '카테고리매핑_취합본')


def _needs_conversion(path: Path) -> bool:
    """원본 매핑 엑셀인지 판별 (변환 필요 여부)."""
    if path.suffix.lower() != '.xlsx':
        return False
    xls = pd.ExcelFile(path)
    if '마케팅신업종룰' in xls.sheet_names:
        return False
    return any(name in xls.sheet_names for name in _MAPPING_SHEET_CANDIDATES)


@step("Step 1: 마케팅 매핑")
def step_marketing(db: NcpDB, rule_file: str, common_table: str,
                   chunk_size: int = 10000, num_workers: int = 8) -> dict:
    """kb_new_marketing 매핑 실행 (dest DB 테이블 대상)"""
    logger.info("Step 1: 마케팅신업종 카테고리 매핑")

    # 원본 매핑 엑셀이면 자동 변환
    rule_path = Path(rule_file)
    if _needs_conversion(rule_path):
        logger.info("  원본 매핑 엑셀 감지 → converter 자동 실행")
        from kb_new_marketing.rule_converter import convert
        rule_file = convert(str(rule_path))
        logger.info(f"  변환 완료: {rule_file}")

    # worker 모듈 동적 import (한글 파일명)
    worker_path = SRC_DIR / "kb_new_marketing" / "KB마케팅신업종_매칭_worker.py"
    worker = import_korean_module(worker_path)

    # 테이블 검증
    from kb_new_marketing.main import validate_target_table
    if not validate_target_table(db, common_table):
        raise RuntimeError(f"테이블 검증 실패: {common_table}")

    result = worker.run_category_mapping(
        rule_filepath=rule_file,
        target_table=common_table,
        chunk_size=chunk_size,
        num_workers=num_workers,
        engine=db.engine,
    )

    summary = result.get("summary", {})
    logger.info(f"  매핑 완료 — 전체: {summary.get('total', 0):,}건, "
                f"신규: {summary.get('new', 0):,}건, "
                f"변경: {summary.get('changed', 0):,}건")
    return result


# ============================================================
# Step 2: 바이트 검증 / 한글 정규화 / 데이터 품질 정제
# ============================================================
def step_postprocess_common(db: NcpDB, common_table: str,
                            spec: 'ByteSpec' = None,
                            normalize_col: str = "왓섭_대표메뉴명",
                            pk: str = "가맹점번호") -> dict:
    """부가정보 후처리"""
    logger.info("Step 2-a: 부가정보 후처리")

    from max_byte import Postprocessor
    from config import DEFAULT_BYTE_SPEC

    if spec is None:
        spec = DEFAULT_BYTE_SPEC

    pp = Postprocessor(db)
    return pp.run(
        table=common_table,
        byte_columns=spec.byte_columns,
        byte_limits=spec.byte_limits,
        comma_cols=spec.comma_cols,
        normalize_col=normalize_col,
        pk=pk,
    )


def step_postprocess_review(db: NcpDB, review_table: str,
                            review_col: str = "왓섭_온라인리뷰내용",
                            byte_limit: int = 3900,
                            delimiter: str = "|::|",
                            pk: str = "가맹점번호") -> dict:
    """평가정보 후처리"""
    logger.info("Step 2-b: 평가정보 후처리")

    from max_byte import Postprocessor

    pp = Postprocessor(db)
    return pp.run_review(
        table=review_table,
        review_col=review_col,
        byte_limit=byte_limit,
        delimiter=delimiter,
        pk=pk,
    )


# ============================================================
# Step 0.5: 카테고리코드 검증 (DB 수정 없음, 리포트만)
# Step 1(매핑) 전에 실행하여 카테고리 불일치를 사전에 확인
# ============================================================
@step("Step 0.5: 카테고리 검증")
def step_validate_category(db: NcpDB, common_table: str,
                           category_csv: str,
                           migration_csv: str = None,
                           output_dir: str = "./reports") -> dict:
    """카테고리코드 정합성 검증 + 자동 수정.

    migration_csv가 있으면 폐지/미등록 코드도 자동 수정 시도.
    """
    logger.info("Step 0.5: 카테고리코드 검증 + 자동 수정")

    from max_byte.category_validator import CategoryValidator

    validator = CategoryValidator(db, category_csv, migration_csv=migration_csv)
    return validator.validate_and_fix(common_table, output_dir)


# ============================================================
# Step 3: TXT/Excel 전달 파일 생성
# ============================================================
@step("Step 3: TXT 내보내기")
def step_export(db: NcpDB, baseymd: str,
                common_table: str | None = None,
                review_table: str | None = None,
                output_dir: str = "./output/KB국민카드",
                common: bool = True, review: bool = True,
                export_split: bool = True, export_excel: bool = False,
                use_shared_db: bool = False) -> None:
    """txt 모듈로 부가정보/평가정보 TXT 내보내기 (dest DB 테이블 대상)"""
    logger.info("Step 3: TXT/Excel 전달 파일 생성")

    # txt 모듈 동적 import (한글 파일명)
    txt_path = SRC_DIR / "txt" / "KB전달데이터_구분자변환.py"
    txt_mod = import_korean_module(txt_path, register=False)

    export_kwargs = dict(
        export_single=True,
        export_split_txt_flag=export_split,
        export_excel=export_excel,
    )

    if use_shared_db:
        # 파일 모드: 공유 DB 인스턴스로 순차 실행
        if common and common_table:
            logger.info(f"  부가정보 TXT 내보내기 (소스: {common_table})")
            txt_mod.process_common_data(db, baseymd, output_dir,
                                        table=common_table, **export_kwargs)
            logger.info("  부가정보 TXT 완료")
        if review and review_table:
            logger.info(f"  평가정보 TXT 내보내기 (소스: {review_table})")
            txt_mod.process_review_data(db, baseymd, output_dir,
                                        table=review_table, **export_kwargs)
            logger.info("  평가정보 TXT 완료")
    else:
        # DB 모드: 병렬 내보내기 (각각 별도 DB 연결)
        tasks = {}
        if common and common_table:
            logger.info(f"  부가정보 TXT 내보내기 (소스: {common_table})")
            tasks["부가정보"] = (
                _export_with_own_db,
                (txt_mod.process_common_data, baseymd, output_dir),
                dict(table=common_table, **export_kwargs),
            )
        if review and review_table:
            logger.info(f"  평가정보 TXT 내보내기 (소스: {review_table})")
            tasks["평가정보"] = (
                _export_with_own_db,
                (txt_mod.process_review_data, baseymd, output_dir),
                dict(table=review_table, **export_kwargs),
            )
        run_parallel(tasks, on_complete=lambda lbl, _: logger.info(f"  {lbl} TXT 완료"))


# ============================================================
# Step 4: 이력 테이블 적재 (dat → merchant_stage)
# ============================================================
@step("Step 4: 이력 적재")
def step_save_history(baseymd: str, output_dir: str = "./output/KB국민카드",
                      common: bool = True, review: bool = True,
                      issuer_name: str = "kb") -> dict:
    """Step 3에서 생성된 dat 파일을 이력 테이블에 적재.

    Args:
        baseymd: 기준년월
        output_dir: dat 파일 디렉토리
        common: 부가정보 적재 여부
        review: 평가정보 적재 여부
        issuer_name: 카드사 식별자 (기본: "kb")
    """
    logger.info("Step 4: 이력 테이블 적재")

    from load_history import load_from_dat_files, get_issuer_config

    issuer_cfg = get_issuer_config(issuer_name)
    result = load_from_dat_files(
        baseymd=baseymd,
        output_dir=output_dir,
        load_common=common,
        load_review=review,
        issuer=issuer_cfg,
    )
    return result


# ============================================================
# 파이프라인 메인
# ============================================================
def run_pipeline(
    baseymd: str,
    common_table: str,
    review_table: str = None,
    steps: list[int] = None,
    rule_file: str = None,
    category_csv: str = None,
    migration_csv: str = None,
    source_db: str = SOURCE_DB,
    dest_db: str = DEST_DB,
    output_dir: str = "./output/KB국민카드",
    chunk_size: int = 10000,
    num_workers: int = 8,
    common: bool = True,
    review: bool = True,
    input_mode: str = "db",
    data_dir: str = None,
    file_output_dir: str = None,
) -> None:
    """
    전체 파이프라인 실행.

    - Step 0:   merchant_mart(source) → merchant_stage(dest) 테이블 복사
    - Step 0.5: 카테고리코드 검증 + 자동 수정 (--category-csv 옵션 시, Step 1 전에 실행)
    - Step 1~3: merchant_stage(dest) 테이블 대상으로 매핑/후처리/내보내기

    Args:
        baseymd: 기준년월 (예: 202601)
        common_table: 테이블명 (스키마 제외, 예: kb_왓섭_공통정보_2월전달용)
        review_table: 테이블명 (스키마 제외)
        steps: 실행할 단계 리스트 (기본: [0,1,2,3] 전체)
        rule_file: 마케팅신업종 룰 파일 경로 (Step 1 필요)
        category_csv: 카테고리 마스터 CSV 경로 (Step 0.5 검증용, Step 1 전에 실행)
        migration_csv: 카테고리 이전 매핑 CSV 경로 (폐지/미등록 코드 → 신규 코드)
        source_db: 원본 DB (기본: merchant_mart)
        dest_db: 대상 DB (기본: merchant_stage)
        output_dir: TXT 출력 디렉토리
        chunk_size: 마케팅신업종 매핑 청크 크기
        num_workers: 마케팅신업종 매핑 워커 수
        common: 부가정보 처리 여부
        review: 평가정보 처리 여부
        input_mode: 입력 모드 ("db" 또는 "file")
        data_dir: 파일 모드 데이터 디렉토리
        file_output_dir: 파일 모드 결과 저장 디렉토리
    """
    if steps is None:
        steps = [0, 1, 2, 3, 4]

    # 파일 모드: DB 전용 Step 비활성화
    is_file_mode = input_mode == "file"
    if is_file_mode:
        # Step 0(테이블 복사)과 Step 4(이력 적재)는 DB 전용
        skipped = [s for s in steps if s in (0, 4)]
        if skipped:
            logger.warning(f"  파일 모드에서 Step {skipped}은 건너뜁니다 (DB 전용)")
            steps = [s for s in steps if s not in (0, 4)]

    # dest DB 기준 정규화된 테이블명 (Step 1~3에서 사용)
    dest_common = f"{dest_db}.{common_table}"
    dest_review = f"{dest_db}.{review_table}" if review_table else None

    total_start = time.time()

    logger.info("=" * 70)
    logger.info("KB 왓섭 마트 파이프라인 시작")
    logger.info(f"  입력 모드: {input_mode}")
    logger.info(f"  기준년월: {baseymd}")
    if is_file_mode:
        logger.info(f"  데이터 디렉토리: {data_dir}")
    else:
        logger.info(f"  원본 DB: {source_db}")
        logger.info(f"  대상 DB: {dest_db}")
    logger.info(f"  부가정보: {common_table}")
    logger.info(f"  평가정보: {review_table or '(없음)'}")
    logger.info(f"  실행 단계: {steps}")
    logger.info("=" * 70)

    # DB 어댑터 선택
    if is_file_mode:
        from file_adapter import FileNcpDB
        db_context = FileNcpDB(data_dir, output_dir=file_output_dir)
    else:
        db_context = NcpDB()

    with db_context as db:
        logger.info("DB 연결 성공")

        # Step 0: 원본 테이블 복사
        if 0 in steps:
            step_copy(db, common_table, review_table,
                      source_db, dest_db, common, review)

        # Step 0 이후: 매핑 테스트용 stage 테이블 자동 생성
        if 0 in steps and common:
            stage_table = prepare_stage_table(
                common_table=common_table,
                source_db=dest_db,
            )
            logger.info(f"  사무직 담당자용 stage 테이블: merchant_stage.{stage_table}")

        # Step 0.5: 카테고리코드 검증 + 자동 수정 (Step 1 매핑 전에 실행)
        if 1 in steps and common and category_csv:
            cat_sr = step_validate_category(
                db, dest_common, category_csv, migration_csv=migration_csv
            )
            fixed = cat_sr.data.get('fixed_mismatched', 0) + cat_sr.data.get('fixed_invalid', 0)
            unresolved = cat_sr.data.get('unresolved', 0)
            if fixed > 0:
                logger.info(f"  자동 수정 완료: {fixed}개 코드")
            if unresolved > 0:
                logger.warning(f"  미해결: {unresolved}개 코드 (category_migration.csv 확인)")
                logger.warning(f"  reports/카테고리코드_검증_리포트.xlsx '미해결' 시트 참고")

        # Step 1: 마케팅신업종 매핑 (dest 테이블 대상)
        if 1 in steps:
            if not rule_file:
                raise ValueError("Step 1 실행에는 --rule-file 이 필요합니다.")
            step_marketing(db, rule_file, dest_common, chunk_size, num_workers)

        # Step 2: 후처리 (dest 테이블 대상)
        if 2 in steps:
            t = time.time()
            if is_file_mode:
                # 파일 모드: SQLite in-memory는 멀티스레드 불가 → 순차 실행
                if common:
                    step_postprocess_common(db, dest_common)
                    logger.info(f"  Step 2-a 완료 ({time.time() - t:.1f}s)")
                if review and dest_review:
                    step_postprocess_review(db, dest_review)
                    logger.info(f"  Step 2-b 완료 ({time.time() - t:.1f}s)")
            else:
                # DB 모드: 병렬 실행 (각각 별도 DB 연결)
                pp_tasks = {}
                if common:
                    pp_tasks["2-a"] = (_run_with_own_db, (step_postprocess_common, dest_common))
                if review and dest_review:
                    pp_tasks["2-b"] = (_run_with_own_db, (step_postprocess_review, dest_review))
                run_parallel(
                    pp_tasks,
                    on_complete=lambda lbl, _: logger.info(f"  Step {lbl} 완료 ({time.time() - t:.1f}s)"),
                )
            logger.info(f"  Step 2 전체 완료 ({time.time() - t:.1f}s)")

        # Step 3: TXT 내보내기 (dest 테이블 대상)
        if 3 in steps:
            step_export(db, baseymd, dest_common, dest_review,
                        output_dir, common, review,
                        use_shared_db=is_file_mode)

        # Step 4: 이력 테이블 적재 (dat → merchant_stage 개별 테이블)
        if 4 in steps:
            step_save_history(baseymd, output_dir, common, review)

    elapsed = time.time() - total_start
    logger.info("=" * 70)
    logger.info(f"파이프라인 완료 | 총 {elapsed:.1f}s ({elapsed / 60:.1f}분)")
    logger.info("=" * 70)


# ============================================================
# CLI
# ============================================================
def main():
    parser = argparse.ArgumentParser(
        description="KB 왓섭 마트 데이터 파이프라인",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
    # 전체 파이프라인 (merchant_mart → merchant_stage 복사 → 매핑 → 후처리 → 내보내기)
    python pipeline.py --baseymd 202601 \\
        --common-table "kb_왓섭_공통정보_2월전달용" \\
        --review-table "kb_왓섭_평가정보_2월전달용" \\
        --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"

    # Step 0 스킵 (이미 복사된 테이블에서 매핑부터)
    python pipeline.py --baseymd 202601 --steps 1 2 3 \\
        --common-table "kb_왓섭_공통정보_2월전달용" \\
        --review-table "kb_왓섭_평가정보_2월전달용" \\
        --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"

    # 후처리 + 내보내기만
    python pipeline.py --baseymd 202601 --steps 2 3 \\
        --common-table "kb_왓섭_공통정보_2월전달용" \\
        --review-table "kb_왓섭_평가정보_2월전달용"

    # 부가정보만
    python pipeline.py --baseymd 202601 \\
        --common-table "kb_왓섭_공통정보_2월전달용" --common-only \\
        --rule-file "input/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑문서 20260224.xlsx"
        """,
    )

    parser.add_argument("--baseymd", default=None, help="기준년월 (예: 202601)")
    parser.add_argument("--common-table", required=True,
                        help="부가정보 테이블명 (스키마 제외, 예: kb_왓섭_공통정보_2월전달용)")
    parser.add_argument("--review-table", default=None,
                        help="평가정보 테이블명 (스키마 제외)")
    parser.add_argument("--steps", nargs="+", type=int, default=[0, 1, 2, 3, 4],
                        help="실행할 단계 (기본: 0 1 2 3 4)")
    parser.add_argument("--rule-file", default=None,
                        help="마케팅신업종 룰 파일 경로 (Step 1 필요)")
    parser.add_argument("--category-csv", default=None,
                        help="카테고리 마스터 CSV 경로 (Step 0.5 검증용, Step 1 전에 실행)")
    parser.add_argument("--migration-csv", default=None,
                        help="카테고리 이전 매핑 CSV (폐지/미등록 코드 → 신규 코드)")
    parser.add_argument("--source-db", default=SOURCE_DB,
                        help=f"원본 DB (기본: {SOURCE_DB})")
    parser.add_argument("--dest-db", default=DEST_DB,
                        help=f"대상 DB (기본: {DEST_DB})")
    parser.add_argument("--output-dir", default="./output/KB국민카드",
                        help="TXT 출력 디렉토리")
    parser.add_argument("--chunk-size", type=int, default=10000,
                        help="Step 1 청크 크기 (기본: 10000)")
    parser.add_argument("--workers", type=int, default=8,
                        help="Step 1 워커 수 (기본: 8)")
    parser.add_argument("--common-only", action="store_true",
                        help="부가정보만 처리")
    parser.add_argument("--review-only", action="store_true",
                        help="평가정보만 처리")
    parser.add_argument("--prepare-stage", action="store_true",
                        help="매핑 테스트용 경량 stage 테이블 생성 (merchant_stage 내 경량 복사)")
    parser.add_argument("--dry-run", action="store_true",
                        help="매핑 Dry-Run 테스트 (DB UPDATE 없이 매핑률만 확인)")
    parser.add_argument("--dry-run-mode", choices=["full", "sample", "unmatched-only"],
                        default="full",
                        help="Dry-Run 테스트 모드 (기본: full)")

    # ── 파일 모드 옵션 ──
    parser.add_argument("--input-mode", choices=["db", "file"], default="db",
                        help="입력 모드: db(NCP MySQL) 또는 file(로컬 Parquet/CSV) (기본: db)")
    parser.add_argument("--data-dir", type=str, default=None,
                        help="파일 모드 데이터 디렉토리 (--input-mode file 시 필수)")
    parser.add_argument("--file-output-dir", type=str, default=None,
                        help="파일 모드 결과 저장 디렉토리 (기본: data-dir/output)")

    args = parser.parse_args()

    common = not args.review_only
    review = not args.common_only

    # Stage 테이블 준비
    if args.prepare_stage:
        logger.info("매핑 테스트용 Stage 테이블 생성 중...")
        stage_table = prepare_stage_table(
            common_table=args.common_table,
            source_db=args.dest_db,
        )
        logger.info("=" * 60)
        logger.info("Stage 테이블 준비 완료")
        logger.info(f"  테이블명: merchant_stage.{stage_table}")
        logger.info("")
        logger.info("[사무직 담당자 안내]")
        logger.info("  1) 첫 실행 (캐시 생성):")
        logger.info(f'     mapping_test.py --rule-file "..." --common-table "{stage_table}" --dest-db merchant_stage')
        logger.info("  2) 이후 반복 (캐시 사용):")
        logger.info('     mapping_test.py --rule-file "..." --use-cache')
        logger.info("=" * 60)
        return

    # Dry-Run 모드: 매핑 테스트만 실행
    if args.dry_run:
        if not args.rule_file:
            parser.error("--dry-run 사용 시 --rule-file이 필요합니다.")
        from mapping_test import run_mapping_test
        try:
            run_mapping_test(
                rule_filepath=args.rule_file,
                common_table=args.common_table,
                dest_db=args.dest_db,
                mode=args.dry_run_mode,
                num_workers=args.workers,
                chunk_size=args.chunk_size,
            )
        except Exception as e:
            logger.error(f"Dry-Run 실패: {e}", exc_info=True)
            sys.exit(1)
        return

    # 파일 모드 유효성 검증
    if args.input_mode == "file":
        if not args.data_dir:
            parser.error("--input-mode file 사용 시 --data-dir이 필요합니다.")

    # 파이프라인 본 실행 시 --baseymd 필수
    if not args.baseymd:
        parser.error("파이프라인 실행에는 --baseymd가 필요합니다.")

    try:
        run_pipeline(
            baseymd=args.baseymd,
            common_table=args.common_table,
            review_table=args.review_table,
            steps=args.steps,
            rule_file=args.rule_file,
            category_csv=args.category_csv,
            migration_csv=args.migration_csv,
            source_db=args.source_db,
            dest_db=args.dest_db,
            output_dir=args.output_dir,
            chunk_size=args.chunk_size,
            num_workers=args.workers,
            common=common,
            review=review,
            input_mode=args.input_mode,
            data_dir=args.data_dir,
            file_output_dir=args.file_output_dir,
        )
    except Exception as e:
        logger.error(f"파이프라인 실패: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
