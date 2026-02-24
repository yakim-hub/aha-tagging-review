#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
KB 마케팅신업종 매칭 - CLI 오케스트레이터

이 스크립트는 KB 마케팅신업종 카테고리 매핑 작업을 CLI에서 실행할 수 있게 합니다.
기존 노트북(KB마케팅신업종_매칭로직.ipynb)의 오케스트레이션 로직을 순수 Python으로 구현했습니다.

사용법:
    python main.py --rule-file "룰파일.xlsx" --target-table "schema.table"
    python main.py --rule-file "룰파일.csv" --target-table "schema.table"
    python main.py -r "룰파일.xlsx" -t "schema.table" --chunk-size 5000 --workers 4

환경 설정:
    .env 파일에 다음 환경 변수를 설정해야 합니다:
    - NCP_HOST: DB 호스트
    - NCP_PORT: DB 포트
    - NCP_USER: DB 사용자명
    - NCP_PASSWORD: DB 비밀번호

작성일: 2026-01-26
리팩토링: 노트북 → 순수 Python CLI
"""

import argparse
import logging
import sys
import time
from pathlib import Path

# 프로젝트 루트(mart_v2)를 sys.path에 추가
_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

# 현재 디렉토리(kb_new_marketing)를 sys.path에 추가 (한글 모듈 import용)
_current_dir = Path(__file__).resolve().parent
if str(_current_dir) not in sys.path:
    sys.path.insert(0, str(_current_dir))

from sqlalchemy import text
from db_utils import NcpDB

# 로깅 설정
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# ============================================================
# 상수 정의
# ============================================================
DEFAULT_CHUNK_SIZE = 10000
DEFAULT_NUM_WORKERS = 8

# 필수 컬럼 목록
# 가맹점명: 테이블에 따라 '왓섭_가맹점명' 또는 '가맹점명'으로 존재
REQUIRED_COLUMNS_SELECT = ['가맹점번호', '가맹점업종코드', '왓섭_카테고리코드']
MERCHANT_NAME_COLUMNS = ['왓섭_가맹점명', '가맹점명']  # 둘 중 하나 존재하면 OK
REQUIRED_COLUMNS_UPDATE = [
    '마케팅신업종대분류구분명', '마케팅신업종중분류구분명',
    '마케팅신업종세분류구분명', '마케팅신업종세세분류구분명', '마케팅신업종세세분류구분코드'
]

# UPDATE 컬럼 생성 시 사용할 데이터 타입
UPDATE_COLUMN_TYPE = "VARCHAR(100) DEFAULT NULL COMMENT 'KB 마케팅신업종 매핑 결과'"


# ============================================================
# 테이블 검증 함수
# ============================================================
def validate_target_table(db_config: NcpDB, target_table: str, auto_create_columns: bool = True) -> bool:
    """
    대상 테이블의 존재 여부 및 필수 컬럼을 검증합니다.

    Args:
        db_config: NcpDB 인스턴스 (이미 __enter__ 호출됨)
        target_table: 대상 테이블명 (schema.table 형식)
        auto_create_columns: 누락된 UPDATE 컬럼 자동 생성 여부

    Returns:
        True: 검증 성공 (매핑 진행 가능)
        False: 검증 실패 (매핑 불가)
    """
    logger.info("=" * 60)
    logger.info("테이블 검증 시작")
    logger.info("=" * 60)

    # 스키마/테이블 분리
    if '.' not in target_table:
        logger.error(f"테이블명 형식 오류: '{target_table}' (schema.table 형식 필요)")
        return False

    schema, table = target_table.split('.', 1)

    # 테이블 컬럼 조회
    column_query = f"""
        SELECT COLUMN_NAME
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'
    """

    df_columns = db_config.select(column_query)

    if df_columns.empty:
        logger.error(f"테이블 '{target_table}'이(가) 존재하지 않습니다!")
        return False

    existing_columns = set(df_columns['COLUMN_NAME'].tolist())
    logger.info(f"테이블 '{target_table}' 확인 완료 (총 {len(existing_columns)}개 컬럼)")

    # 조회용 필수 컬럼 검사
    logger.info("\n조회용(SELECT) 필수 컬럼 검사:")
    select_ok = True
    for col in REQUIRED_COLUMNS_SELECT:
        if col in existing_columns:
            logger.info(f"  ✓ {col}")
        else:
            logger.error(f"  ✗ {col} - 없음!")
            select_ok = False

    # 가맹점명 컬럼 검사 (왓섭_가맹점명 또는 가맹점명)
    name_col_found = [c for c in MERCHANT_NAME_COLUMNS if c in existing_columns]
    if name_col_found:
        logger.info(f"  ✓ 가맹점명 → {name_col_found[0]}")
    else:
        logger.error(f"  ✗ 가맹점명 컬럼 없음! ({' 또는 '.join(MERCHANT_NAME_COLUMNS)} 필요)")
        select_ok = False

    if not select_ok:
        logger.error("조회용 컬럼이 누락되어 매핑을 진행할 수 없습니다.")
        return False

    # 업데이트용 필수 컬럼 검사
    logger.info("\n업데이트용(UPDATE) 필수 컬럼 검사:")
    missing_update_columns = []
    for col in REQUIRED_COLUMNS_UPDATE:
        if col in existing_columns:
            logger.info(f"  ✓ {col}")
        else:
            logger.warning(f"  ✗ {col} - 없음")
            missing_update_columns.append(col)

    # 누락된 UPDATE 컬럼 자동 생성
    if missing_update_columns:
        if auto_create_columns:
            logger.info(f"\n누락된 컬럼 {len(missing_update_columns)}개를 자동 생성합니다...")

            for col in missing_update_columns:
                try:
                    alter_query = f"ALTER TABLE {target_table} ADD COLUMN `{col}` {UPDATE_COLUMN_TYPE}"
                    db_config.update(alter_query)
                    logger.info(f"  ✓ '{col}' 컬럼 생성 완료")
                except Exception as e:
                    logger.error(f"  ✗ '{col}' 컬럼 생성 실패: {e}")
                    return False
        else:
            logger.error("업데이트용 컬럼이 누락되어 매핑을 진행할 수 없습니다.")
            logger.info("--auto-create-columns 옵션을 사용하면 자동 생성됩니다.")
            return False

    logger.info("\n" + "=" * 60)
    logger.info("테이블 검증 완료! 매핑을 진행합니다.")
    logger.info("=" * 60)

    return True


# ============================================================
# 결과 출력 함수
# ============================================================
def print_summary(result: dict, elapsed_time: float) -> None:
    """
    매핑 결과 요약을 출력합니다.

    Args:
        result: run_category_mapping() 반환값
        elapsed_time: 소요 시간 (초)
    """
    summary = result.get('summary', {})

    logger.info("\n" + "=" * 60)
    logger.info("매핑 결과 요약")
    logger.info("=" * 60)
    logger.info(f"  전체 매핑: {summary.get('total', 0):,}건")
    logger.info(f"  신규 매핑: {summary.get('new', 0):,}건 (기존 NULL → 값 부여)")
    logger.info(f"  값 변경: {summary.get('changed', 0):,}건")
    logger.info(f"  동일 유지: {summary.get('same', 0):,}건")
    logger.info(f"\n  총 소요 시간: {elapsed_time:.1f}초 ({elapsed_time/60:.1f}분)")
    logger.info("=" * 60)


# ============================================================
# 메인 함수
# ============================================================
def main() -> int:
    """
    CLI 메인 진입점.

    Returns:
        0: 성공
        1: 실패
    """
    # --------------------------------------------------------
    # 인자 파싱
    # --------------------------------------------------------
    parser = argparse.ArgumentParser(
        description='KB 마케팅신업종 카테고리 매핑 CLI',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
    python main.py -r "룰파일.xlsx" -t "merchant_mart.kb_table"
    python main.py -r "룰파일.csv" -t "merchant_mart.kb_table"
    python main.py --rule-file "룰.xlsx" --target-table "schema.table" --workers 4
        """
    )

    parser.add_argument(
        '-r', '--rule-file',
        required=True,
        help='룰 파일 경로 (CSV 또는 XLSX)'
    )

    parser.add_argument(
        '-t', '--target-table',
        required=True,
        help='대상 테이블명 (schema.table 형식)'
    )

    parser.add_argument(
        '-c', '--chunk-size',
        type=int,
        default=DEFAULT_CHUNK_SIZE,
        help=f'한 번에 처리할 가맹점 수 (기본: {DEFAULT_CHUNK_SIZE})'
    )

    parser.add_argument(
        '-w', '--workers',
        type=int,
        default=DEFAULT_NUM_WORKERS,
        help=f'병렬 처리 워커 수 (기본: {DEFAULT_NUM_WORKERS})'
    )

    parser.add_argument(
        '--no-auto-create',
        action='store_true',
        help='누락된 UPDATE 컬럼 자동 생성 비활성화'
    )

    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='테이블 검증만 수행하고 실제 매핑은 실행하지 않음'
    )

    args = parser.parse_args()

    # --------------------------------------------------------
    # 룰 파일 존재 확인
    # --------------------------------------------------------
    rule_path = Path(args.rule_file)
    if not rule_path.exists():
        logger.error(f"룰 파일이 존재하지 않습니다: {rule_path}")
        return 1

    # --------------------------------------------------------
    # 설정 출력
    # --------------------------------------------------------
    logger.info("=" * 60)
    logger.info("KB 마케팅신업종 매핑 CLI")
    logger.info("=" * 60)
    logger.info(f"  룰 파일: {args.rule_file}")
    logger.info(f"  대상 테이블: {args.target_table}")
    logger.info(f"  청크 크기: {args.chunk_size:,}")
    logger.info(f"  워커 수: {args.workers}")
    logger.info(f"  자동 컬럼 생성: {'비활성' if args.no_auto_create else '활성'}")
    logger.info(f"  Dry Run: {'예' if args.dry_run else '아니오'}")
    logger.info("=" * 60)

    # --------------------------------------------------------
    # DB 연결 및 매핑 실행
    # --------------------------------------------------------
    start_time = time.time()

    try:
        # NCP DB 직접 연결
        with NcpDB() as db_config:
            logger.info("DB 연결 성공")

            # 테이블 검증
            if not validate_target_table(
                db_config,
                args.target_table,
                auto_create_columns=not args.no_auto_create
            ):
                return 1

            # Dry Run 모드면 여기서 종료
            if args.dry_run:
                logger.info("Dry Run 모드: 테이블 검증만 완료했습니다.")
                return 0

            # Worker 모듈 import (한글 파일명이라 importlib 사용)
            # sys.modules에 등록해야 multiprocessing pickle이 작동함
            import importlib.util
            _worker_path = Path(__file__).resolve().parent / 'KB마케팅신업종_매칭_worker.py'
            _module_name = 'KB마케팅신업종_매칭_worker'
            _spec = importlib.util.spec_from_file_location(_module_name, _worker_path)
            _worker = importlib.util.module_from_spec(_spec)
            sys.modules[_module_name] = _worker
            _spec.loader.exec_module(_worker)
            run_category_mapping = _worker.run_category_mapping

            # 매핑 실행
            result = run_category_mapping(
                rule_filepath=args.rule_file,
                target_table=args.target_table,
                chunk_size=args.chunk_size,
                num_workers=args.workers,
                engine=db_config._engine
            )

            # 결과 출력
            elapsed_time = time.time() - start_time
            print_summary(result, elapsed_time)

            return 0

    except KeyboardInterrupt:
        logger.warning("\n사용자에 의해 중단되었습니다.")
        return 1
    except Exception as e:
        logger.error(f"오류 발생: {e}", exc_info=True)
        return 1


if __name__ == '__main__':
    sys.exit(main())
