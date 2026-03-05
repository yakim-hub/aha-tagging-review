"""
데이터 후처리 오케스트레이터
============================
바이트 검증, 한글 정규화, 데이터 품질 정제를 순차 실행하는 파사드.
각 모듈을 조합하여 파이프라인 후처리 단계를 구성.

사용법:
    from max_byte import Postprocessor

    with NcpDB() as db:
        pp = Postprocessor(db)

        # 전체 후처리 파이프라인 실행
        pp.run(
            table="merchant_mart.kb_왓섭_공통정보_temp",
            byte_columns={"왓섭_가맹점명": "가맹점명_이슈", ...},
            byte_limits={"왓섭_가맹점명": 128, ...},
            comma_cols={"왓섭_대표메뉴명"},
            normalize_col="왓섭_대표메뉴명",
            pk="가맹점번호_num",
        )

        # 또는 개별 단계만 실행
        pp.step_byte_validation(table, columns, limits, comma_cols)
        pp.step_korean_normalize(table, column, pk)
        pp.step_data_clean(table)
"""

import logging
import time

from .byte_validator import ByteValidator
from .korean_normalizer import KoreanNormalizer
from .data_cleaner import DataCleaner

logger = logging.getLogger(__name__)


class Postprocessor:
    """
    후처리 파이프라인 오케스트레이터.

    Step 2.1: 바이트 검증 & 절삭
    Step 2.2: 한글 NFD→NFC 정규화
    Step 2.3: 데이터 품질 정제

    각 단계는 독립적으로도 사용 가능.
    """

    def __init__(self, db):
        self.db = db
        self.byte_validator = ByteValidator(db)
        self.normalizer = KoreanNormalizer(db)
        self.cleaner = DataCleaner(db)

    # ------------------------------------------------------------------
    # 전체 파이프라인
    # ------------------------------------------------------------------

    def run(
        self,
        table: str,
        byte_columns: dict,
        byte_limits: dict,
        comma_cols: set,
        normalize_col: str = "왓섭_대표메뉴명",
        pk: str = "가맹점번호_num",
        menu_col: str = "왓섭_대표메뉴명",
        name_col: str = "왓섭_가맹점명",
        addr_col: str = "왓섭_도로명주소",
    ) -> dict:
        """
        전체 후처리 파이프라인 실행.

        Args:
            table: 대상 테이블명
            byte_columns: 바이트 체크 컬럼 매핑 {컬럼명: 별칭}
            byte_limits: 바이트 제한 매핑 {컬럼명: 바이트수}
            comma_cols: 쉼표 구분 컬럼 집합
            normalize_col: 한글 정규화 대상 컬럼
            pk: Primary Key 컬럼명
            menu_col: 메뉴명 컬럼 (품질 정제용)
            name_col: 가맹점명 컬럼 (품질 정제용)
            addr_col: 주소 컬럼 (품질 정제용)

        Returns:
            각 단계별 결과를 담은 dict
        """
        logger.info("#" * 70)
        logger.info(f"# 후처리 파이프라인 시작: {table}")
        logger.info("#" * 70)

        start = time.time()
        results = {}

        # Step 2.0: 폐업 가맹점 NULL 처리
        logger.info("─" * 70)
        logger.info("📌 Step 2.0: 폐업 가맹점 상세정보 NULL 처리")
        logger.info("─" * 70)
        results['closed_nullified'] = self.cleaner.nullify_closed(table)

        # Step 2.1: 바이트 검증 & 절삭
        logger.info("─" * 70)
        logger.info("📌 Step 2.1: 바이트 검증 & 절삭")
        logger.info("─" * 70)
        self.byte_validator.validate_and_fix(table, byte_columns, byte_limits, comma_cols, pk=pk)
        results['byte_validation'] = 'done'

        # Step 2.2: 한글 정규화
        logger.info("─" * 70)
        logger.info("📌 Step 2.2: 한글 NFD→NFC 정규화")
        logger.info("─" * 70)
        results['normalization'] = self.normalizer.normalize(table, normalize_col, pk)

        # Step 2.3: 데이터 품질 정제
        logger.info("─" * 70)
        logger.info("📌 Step 2.3: 데이터 품질 정제")
        logger.info("─" * 70)
        clean_result = self.cleaner.clean_all(table, menu_col, name_col, addr_col)
        results['cleaning'] = {
            'total': clean_result.total,
            'empty_to_null': clean_result.empty_to_null,
            'trimmed': clean_result.trimmed,
        }

        elapsed = time.time() - start

        logger.info("#" * 70)
        logger.info(f"# 후처리 완료 | 총 {elapsed:.2f}s")
        logger.info("#" * 70)

        return results

    # ------------------------------------------------------------------
    # 평가정보 파이프라인
    # ------------------------------------------------------------------

    def run_review(
        self,
        table: str,
        review_col: str = "왓섭_온라인리뷰내용",
        byte_limit: int = 3900,
        delimiter: str = "|::|",
        pk: str = "가맹점번호_num",
    ) -> dict:
        """
        평가정보 테이블 후처리 파이프라인.

        처리 순서:
        Step 2.1: 바이트 검증 & |::| 구분자 기준 절삭 (왓섭_온라인리뷰내용)
        Step 2.2: 한글 NFD→NFC 정규화 (왓섭_온라인리뷰내용)
        Step 2.3: 데이터 품질 정제 (줄바꿈 치환, 빈문자열→NULL, TRIM)

        Args:
            table: 대상 테이블명
            review_col: 리뷰 내용 컬럼명
            byte_limit: 바이트 제한 (VARCHAR 바이트)
            delimiter: 리뷰 구분자
            pk: Primary Key 컬럼명

        Returns:
            각 단계별 결과를 담은 dict
        """
        logger.info("#" * 70)
        logger.info(f"# 평가정보 후처리 파이프라인 시작: {table}")
        logger.info("#" * 70)

        start = time.time()
        results = {}

        # Step 2.0: 폐업 가맹점 NULL 처리
        logger.info("─" * 70)
        logger.info("📌 Step 2.0: 폐업 가맹점 상세정보 NULL 처리")
        logger.info("─" * 70)
        results['closed_nullified'] = self.cleaner.nullify_closed(table)

        # Step 2.1: 바이트 검증 & 절삭 (|::| 구분자 기준)
        logger.info("─" * 70)
        logger.info(f"📌 Step 2.1: 바이트 검증 & 절삭 ({review_col})")
        logger.info("─" * 70)

        over_count = self.byte_validator.check_single_column(table, review_col, byte_limit)
        if over_count > 0:
            self.byte_validator.fix_overflow_iterative(
                table, review_col, byte_limit, delimiter=delimiter, pk=pk
            )
        results['byte_validation'] = 'done'

        # Step 2.2: 한글 정규화
        logger.info("─" * 70)
        logger.info(f"📌 Step 2.2: 한글 NFD→NFC 정규화 ({review_col})")
        logger.info("─" * 70)
        results['normalization'] = self.normalizer.normalize(
            table, review_col, pk, null_jamo=False
        )

        # Step 2.3: 데이터 품질 정제 (줄바꿈/빈문자열/TRIM)
        logger.info("─" * 70)
        logger.info("📌 Step 2.3: 데이터 품질 정제")
        logger.info("─" * 70)
        results['cleaning'] = self._clean_review(table, review_col)

        elapsed = time.time() - start

        logger.info("#" * 70)
        logger.info(f"# 평가정보 후처리 완료 | 총 {elapsed:.2f}s")
        logger.info("#" * 70)

        return results

    def _clean_review(self, table: str, review_col: str) -> dict:
        """평가정보 품질 정제 (줄바꿈 치환 → 빈문자열→NULL → TRIM)."""
        cleaning = {}

        # 줄바꿈 치환
        cleaning['newline_replaced'] = self.cleaner.replace_newlines(table)

        # 빈문자열 → NULL
        cleaning['empty_to_null'] = self.cleaner.nullify_empty_strings(table, [review_col])

        # TRIM
        cleaning['trimmed'] = self.cleaner.trim_whitespace(table, [review_col])

        return cleaning

    # ------------------------------------------------------------------
    # 개별 단계 (선택적 실행용)
    # ------------------------------------------------------------------

    def step_byte_validation(
        self,
        table: str,
        columns: dict,
        limits: dict,
        comma_cols: set,
        pk: str = None,
    ) -> None:
        """Step 2.1: 바이트 검증 & 절삭만 실행."""
        self.byte_validator.validate_and_fix(table, columns, limits, comma_cols, pk=pk)

    def step_korean_normalize(
        self,
        table: str,
        column: str = "왓섭_대표메뉴명",
        pk: str = "가맹점번호_num",
    ) -> dict:
        """Step 2.2: 한글 정규화만 실행."""
        return self.normalizer.normalize(table, column, pk)

    def step_data_clean(
        self,
        table: str,
        menu_col: str = "왓섭_대표메뉴명",
        name_col: str = "왓섭_가맹점명",
        addr_col: str = "왓섭_도로명주소",
    ):
        """Step 2.3: 데이터 품질 정제만 실행."""
        return self.cleaner.clean_all(table, menu_col, name_col, addr_col)
