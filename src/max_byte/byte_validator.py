"""
바이트 검증 및 절삭 모듈
========================
MySQL VARCHAR 바이트 제한 검증 및 다양한 절삭 전략 제공.
DB 연결 객체(execute 메서드)만 있으면 어디서든 사용 가능.

사용법:
    from max_byte import ByteValidator, TruncateStrategy

    validator = ByteValidator(db)

    # 바이트 초과 컬럼 검증
    issues = validator.check_limits(table, columns_map, limits_map)

    # 통합 검증 + 자동 절삭
    validator.validate_and_fix(table, columns_map, limits_map, comma_cols)

    # 개별 절삭
    validator.fix_overflow_byte_aware(table, "컬럼명", 128)
    validator.fix_overflow_iterative(table, "컬럼명", 4000, delimiter="|::|")

    # 바이트 통계 출력
    over_count = ByteValidator.print_stats(db, table, "컬럼명", 128)
"""

import logging
import time
from enum import Enum
from typing import Optional

from helpers import parse_table_ref

logger = logging.getLogger(__name__)


class TruncateStrategy(Enum):
    """절삭 전략"""
    SIMPLE_LEFT = "simple_left"           # 단순 LEFT(col, limit) - 문자 기반
    COMMA_DELIMITED = "comma_delimited"   # 쉼표 구분자 기준
    CUSTOM_DELIMITER = "custom_delimiter" # 사용자 정의 구분자


class ByteValidator:
    """
    바이트 제한 검증 및 절삭 처리.

    db 객체는 execute(query) 메서드를 가져야 하며:
    - SELECT → DataFrame 반환
    - DML → affected rows (int) 반환
    """

    def __init__(self, db):
        self.db = db

    # ------------------------------------------------------------------
    # 검증
    # ------------------------------------------------------------------

    def check_limits(self, table: str, columns: dict, limits: dict) -> list:
        """
        바이트 제한 초과 컬럼 일괄 체크.

        Args:
            table: 테이블명
            columns: {컬럼명: 별칭} 매핑
            limits: {컬럼명: 바이트제한} 매핑

        Returns:
            초과 컬럼 별칭 리스트 (예: ['가맹점명_이슈', '주소_이슈'])
        """
        if not columns:
            logger.info("✅ 체크할 컬럼 없음")
            return []

        select_parts = []
        for col_name, alias in columns.items():
            limit = limits.get(col_name, 4000)
            select_parts.append(
                f"MAX(CASE WHEN LENGTH(`{col_name}`) > {limit} THEN 1 ELSE 0 END) AS {alias}"
            )

        check_query = f"""
        SELECT
            {','.join(chr(10) + '    ' + p for p in select_parts)}
        FROM {table}
        """

        df = self.db.execute(check_query)
        issues = df.iloc[0]
        issue_cols = issues[issues == 1].index.tolist()

        if issue_cols:
            logger.warning(f"❌ 바이트 초과: {', '.join(issue_cols)}")
        else:
            logger.info("✅ 바이트 제한 통과")

        return issue_cols

    def check_single_column(self, table: str, col: str, limit: int) -> int:
        """단일 컬럼 바이트 초과 건수 체크."""
        over_df = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE LENGTH(`{col}`) > {limit}"
        )
        cnt = over_df['cnt'].iloc[0]

        if cnt > 0:
            logger.warning(f"❌ 바이트 초과: {col} ({cnt:,}건)")
        else:
            logger.info(f"✅ 바이트 제한 통과: {col}")

        return cnt

    # ------------------------------------------------------------------
    # 절삭
    # ------------------------------------------------------------------

    def fix_overflow_byte_aware(self, table: str, col: str, limit: int,
                                pk: str = None) -> int:
        """
        바이트 기반 절삭 (한글 3바이트 고려).
        1차: 근사 절삭(limit//3 글자) → 2차: 1글자씩 미세 조정.
        PK가 있으면 초과 행만 대상으로 처리하여 풀스캔 회피.
        """
        logger.info(f"🔧 {col} | 바이트 기반 절삭 중... (limit: {limit})")

        if pk is None:
            pk = self._detect_pk(table)

        approx_chars = limit // 3
        start = time.time()

        if pk:
            # PK 기반: 초과 행만 조회 후 대상 UPDATE
            over_df = self.db.execute(
                f"SELECT `{pk}` FROM {table} WHERE LENGTH(`{col}`) > {limit}"
            )
            if over_df.empty:
                logger.info(f"✅ {col:25s} | 바이트절삭 | 초과 없음")
                return 0

            pk_list = over_df[pk].tolist()
            placeholders = ', '.join(f"'{v}'" for v in pk_list)

            initial = self.db.execute(
                f"UPDATE {table} SET `{col}` = LEFT(`{col}`, {approx_chars}) "
                f"WHERE `{pk}` IN ({placeholders})"
            )

            # 미세조정
            trim_iters = 0
            for _ in range(100):
                still_df = self.db.execute(
                    f"SELECT `{pk}` FROM {table} "
                    f"WHERE `{pk}` IN ({placeholders}) AND LENGTH(`{col}`) > {limit}"
                )
                if still_df.empty:
                    break
                still_pks = ', '.join(f"'{v}'" for v in still_df[pk].tolist())
                self.db.execute(
                    f"UPDATE {table} SET `{col}` = LEFT(`{col}`, CHAR_LENGTH(`{col}`) - 1) "
                    f"WHERE `{pk}` IN ({still_pks})"
                )
                trim_iters += 1

            elapsed = time.time() - start
            logger.info(f"✅ {col:25s} | 바이트절삭 | 수정: {len(pk_list):,}행 ({trim_iters}회 미세조정) | {elapsed:.2f}s")
            return len(pk_list)
        else:
            # PK 없음 → 기존 풀스캔 방식
            initial = self.db.execute(
                f"UPDATE {table} SET `{col}` = LEFT(`{col}`, {approx_chars}) "
                f"WHERE LENGTH(`{col}`) > {limit}"
            )
            remaining = self.db.execute(
                f"SELECT COUNT(*) AS cnt FROM {table} WHERE LENGTH(`{col}`) > {limit}"
            )['cnt'].iloc[0]

            trim_iters = 0
            if remaining > 0:
                trim_q = (
                    f"UPDATE {table} SET `{col}` = LEFT(`{col}`, CHAR_LENGTH(`{col}`) - 1) "
                    f"WHERE LENGTH(`{col}`) > {limit}"
                )
                for _ in range(100):
                    if self.db.execute(trim_q) == 0:
                        break
                    trim_iters += 1

            elapsed = time.time() - start
            total = initial + remaining
            logger.info(f"✅ {col:25s} | 바이트절삭 | 수정: {total:,}행 ({trim_iters}회 미세조정) | {elapsed:.2f}s")
            return total

    def fix_overflow(
        self,
        table: str,
        col: str,
        limit: int,
        strategy: TruncateStrategy = TruncateStrategy.SIMPLE_LEFT,
        delimiter: Optional[str] = None,
    ) -> int:
        """
        전략 기반 절삭.

        - SIMPLE_LEFT: 문자 기반 LEFT (바이트 정밀도 필요시 fix_overflow_byte_aware 사용)
        - COMMA_DELIMITED: 쉼표 구분자 기준
        - CUSTOM_DELIMITER: 사용자 정의 구분자
        """
        if strategy == TruncateStrategy.SIMPLE_LEFT:
            q = (
                f"UPDATE {table} SET `{col}` = LEFT(`{col}`, {limit}) "
                f"WHERE LENGTH(`{col}`) > {limit}"
            )
        elif strategy == TruncateStrategy.COMMA_DELIMITED:
            q = (
                f"UPDATE {table} SET `{col}` = TRIM(TRAILING ',' FROM "
                f"SUBSTRING_INDEX(LEFT(`{col}`, {limit}), ',', "
                f"LENGTH(LEFT(`{col}`, {limit})) - LENGTH(REPLACE(LEFT(`{col}`, {limit}), ',', '')))) "
                f"WHERE LENGTH(`{col}`) > {limit}"
            )
        elif strategy == TruncateStrategy.CUSTOM_DELIMITER:
            if not delimiter:
                raise ValueError("CUSTOM_DELIMITER requires delimiter parameter")
            dl = len(delimiter)
            q = (
                f"UPDATE {table} SET `{col}` = "
                f"SUBSTRING_INDEX(`{col}`, '{delimiter}', "
                f"(LENGTH(`{col}`) - LENGTH(REPLACE(`{col}`, '{delimiter}', ''))) / {dl}) "
                f"WHERE LENGTH(`{col}`) > {limit} AND LOCATE('{delimiter}', `{col}`) > 0"
            )
        else:
            raise ValueError(f"Unknown strategy: {strategy}")

        start = time.time()
        try:
            result = self.db.execute(q)
            elapsed = time.time() - start
            name = {
                TruncateStrategy.SIMPLE_LEFT: "단순LEFT",
                TruncateStrategy.COMMA_DELIMITED: "쉼표구분",
                TruncateStrategy.CUSTOM_DELIMITER: f"{delimiter}구분",
            }.get(strategy, str(strategy))
            logger.info(f"✅ {col:25s} | {name} | 수정: {result:,}행 | {elapsed:.2f}s")
            return result
        except Exception as e:
            logger.warning(f"❌ {col:25s} | 에러: {str(e)[:50]}")
            return 0

    def fix_overflow_iterative(
        self,
        table: str,
        col: str,
        limit: int,
        delimiter: str,
        max_iterations: int = 10,
        pk: str = None,
    ) -> int:
        """
        구분자 기준 반복 절삭 → 남은 건은 바이트 기반 절삭 폴백.
        리뷰 내용(|::|), 메뉴명(, ) 등에 사용.

        PK가 지정되면 초과 행을 PK로 특정하여 풀스캔을 회피한다.
        """
        logger.info(f"🔧 {col} | {delimiter} 구분자 기준 반복 절삭 중...")

        total_updated = 0
        dl = len(delimiter)

        # PK 미지정 시 자동 감지
        if pk is None:
            pk = self._detect_pk(table)

        if pk:
            # PK 기반 최적화: 초과 행만 SELECT 후 IN 절로 UPDATE
            total_updated = self._iterative_with_pk(
                table, col, limit, delimiter, dl, pk, max_iterations
            )
        else:
            # PK 없으면 기존 풀스캔 방식 (폴백)
            update_q = (
                f"UPDATE {table} SET `{col}` = "
                f"SUBSTRING_INDEX(`{col}`, '{delimiter}', "
                f"(LENGTH(`{col}`) - LENGTH(REPLACE(`{col}`, '{delimiter}', ''))) / {dl}) "
                f"WHERE LENGTH(`{col}`) > {limit} AND LOCATE('{delimiter}', `{col}`) > 0"
            )
            for i in range(1, max_iterations + 1):
                start = time.time()
                result = self.db.execute(update_q)
                elapsed = time.time() - start
                if result == 0:
                    break
                total_updated += result
                logger.info(f"  ↳ 반복 {i}: {result:,}행 수정 | {elapsed:.2f}s")

        # 폴백: 구분자 없는 건 → 바이트 기반 절삭
        self._fallback_byte_truncate(table, col, limit, pk)

        logger.info(f"✅ 총 {total_updated:,}행 수정 완료!")
        return total_updated

    def _iterative_with_pk(
        self, table, col, limit, delimiter, dl, pk, max_iterations
    ) -> int:
        """PK 기반 반복 구분자 절삭 (풀스캔 회피)."""
        total_updated = 0

        for i in range(1, max_iterations + 1):
            start = time.time()

            # 초과 행 PK 조회 (소수이므로 빠름)
            over_df = self.db.execute(
                f"SELECT `{pk}` FROM {table} "
                f"WHERE LENGTH(`{col}`) > {limit} AND LOCATE('{delimiter}', `{col}`) > 0"
            )
            if over_df.empty:
                break

            pk_list = over_df[pk].tolist()
            batch_size = 500
            batch_updated = 0

            for idx in range(0, len(pk_list), batch_size):
                batch = pk_list[idx:idx + batch_size]
                placeholders = ', '.join(f"'{v}'" for v in batch)
                result = self.db.execute(
                    f"UPDATE {table} SET `{col}` = "
                    f"SUBSTRING_INDEX(`{col}`, '{delimiter}', "
                    f"(LENGTH(`{col}`) - LENGTH(REPLACE(`{col}`, '{delimiter}', ''))) / {dl}) "
                    f"WHERE `{pk}` IN ({placeholders})"
                )
                batch_updated += result

            elapsed = time.time() - start
            total_updated += batch_updated
            logger.info(f"  ↳ 반복 {i}: {batch_updated:,}행 수정 | {elapsed:.2f}s")

        return total_updated

    def _detect_pk(self, table: str) -> str | None:
        """테이블의 PK 또는 유니크 컬럼 자동 감지."""
        schema, tbl = parse_table_ref(table)

        where = f"TABLE_NAME = '{tbl}'"
        if schema:
            where = f"TABLE_SCHEMA = '{schema}' AND {where}"

        pk_df = self.db.execute(
            f"SELECT COLUMN_NAME FROM information_schema.COLUMNS "
            f"WHERE {where} AND COLUMN_KEY IN ('PRI', 'UNI') "
            f"ORDER BY COLUMN_KEY LIMIT 1"
        )
        if not pk_df.empty:
            return pk_df.iloc[0, 0]
        return None

    def _fallback_byte_truncate(self, table, col, limit, pk=None) -> None:
        """구분자 없는 초과 건 → 바이트 기반 절삭 폴백."""
        approx_chars = limit // 3

        if pk:
            over_df = self.db.execute(
                f"SELECT `{pk}` FROM {table} WHERE LENGTH(`{col}`) > {limit}"
            )
            if over_df.empty:
                return

            pk_list = over_df[pk].tolist()
            placeholders = ', '.join(f"'{v}'" for v in pk_list)

            self.db.execute(
                f"UPDATE {table} SET `{col}` = LEFT(`{col}`, {approx_chars}) "
                f"WHERE `{pk}` IN ({placeholders})"
            )

            # 미세조정 (여전히 초과인 건)
            for _ in range(100):
                still_df = self.db.execute(
                    f"SELECT `{pk}` FROM {table} "
                    f"WHERE `{pk}` IN ({placeholders}) AND LENGTH(`{col}`) > {limit}"
                )
                if still_df.empty:
                    break
                still_pks = ', '.join(f"'{v}'" for v in still_df[pk].tolist())
                self.db.execute(
                    f"UPDATE {table} SET `{col}` = LEFT(`{col}`, CHAR_LENGTH(`{col}`) - 1) "
                    f"WHERE `{pk}` IN ({still_pks})"
                )

            if len(pk_list) > 0:
                logger.info(f"  ↳ 구분자 없는 건 처리: {len(pk_list):,}행")
        else:
            self.db.execute(
                f"UPDATE {table} SET `{col}` = LEFT(`{col}`, {approx_chars}) "
                f"WHERE LENGTH(`{col}`) > {limit}"
            )
            remaining = self.db.execute(
                f"SELECT COUNT(*) AS cnt FROM {table} WHERE LENGTH(`{col}`) > {limit}"
            )['cnt'].iloc[0]
            if remaining > 0:
                trim_q = (
                    f"UPDATE {table} SET `{col}` = LEFT(`{col}`, CHAR_LENGTH(`{col}`) - 1) "
                    f"WHERE LENGTH(`{col}`) > {limit}"
                )
                for _ in range(100):
                    if self.db.execute(trim_q) == 0:
                        break
                logger.info(f"  ↳ 구분자 없는 건 처리: {remaining:,}행")

    # ------------------------------------------------------------------
    # 통합 워크플로우
    # ------------------------------------------------------------------

    def validate_and_fix(
        self,
        table: str,
        columns: dict,
        limits: dict,
        comma_delimited_cols: set,
        pk: str = None,
    ):
        """
        통합 검증 + 자동 절삭.

        Args:
            table: 테이블명
            columns: {컬럼명: 별칭} 매핑
            limits: {컬럼명: 바이트제한} 매핑
            comma_delimited_cols: 쉼표 구분 컬럼 집합
            pk: Primary Key 컬럼 (None이면 자동 감지)
        """
        issue_cols = self.check_limits(table, columns, limits)

        if not issue_cols:
            logger.info("✅ 이슈 컬럼 없음 - UPDATE 불필요")
            return

        alias_to_column = {v: k for k, v in columns.items()}
        logger.info(f"🔧 {len(issue_cols)}개 이슈 컬럼 처리 중...")

        for issue_alias in issue_cols:
            col_name = alias_to_column.get(issue_alias)
            if not col_name:
                logger.warning(f"⚠️ {issue_alias}: 매핑된 컬럼 없음")
                continue

            limit = limits.get(col_name, 4000)

            if col_name in comma_delimited_cols:
                self.fix_overflow_iterative(
                    table, col_name, limit, delimiter=", ", pk=pk
                )
            else:
                self.fix_overflow_byte_aware(table, col_name, limit, pk=pk)

        logger.info(f"🏁 완료! {len(issue_cols)}개 컬럼 처리됨")

    # ------------------------------------------------------------------
    # 통계
    # ------------------------------------------------------------------

    @staticmethod
    def print_stats(db, table: str, column: str, byte_limit: int, section: str = "전") -> int:
        """
        바이트 크기 통계 출력 및 초과 건수 반환.

        Args:
            db: DB 연결 객체
            table: 테이블명
            column: 컬럼명
            byte_limit: 바이트 제한
            section: 섹션명 (전/후)

        Returns:
            초과 건수
        """
        stats_df = db.execute(f"""
        SELECT
            MAX(CHAR_LENGTH(`{column}`)) AS max_char_length,
            MAX(LENGTH(`{column}`)) AS max_byte_length,
            ROUND(AVG(LENGTH(`{column}`)), 2) AS avg_byte_length
        FROM {table}
        """)

        over_df = db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE LENGTH(`{column}`) > {byte_limit}"
        )
        over_count = over_df['cnt'].iloc[0]

        logger.info(f"📊 [UPDATE {section}] {column} 바이트 크기 통계")
        logger.info("=" * 60)
        logger.info(stats_df.to_string(index=False))
        logger.info(f"📊 {byte_limit}바이트 초과 건수: {over_count:,}건")
        logger.info("=" * 60)

        return over_count