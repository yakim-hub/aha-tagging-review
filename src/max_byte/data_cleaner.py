"""
데이터 품질 정제 모듈
======================
빈문자열/공백/특수문자/숫자만 → NULL 등 데이터 품질 후처리.
DB 연결 객체(execute 메서드)만 있으면 어디서든 사용 가능.

사용법:
    from max_byte import DataCleaner

    cleaner = DataCleaner(db)

    # 전체 품질 정제 (원본 파이프라인 호환)
    cleaner.clean_all(table, menu_col="왓섭_대표메뉴명",
                      name_col="왓섭_가맹점명", addr_col="왓섭_도로명주소")

    # 개별 단계 실행
    cleaner.nullify_empty_strings(table, columns=["col1", "col2"])
    cleaner.trim_whitespace(table, columns=["col1", "col2"])
    cleaner.nullify_junk_values(table, column="col1")
"""

import logging
import time
from dataclasses import dataclass, field

from helpers import parse_table_ref

logger = logging.getLogger(__name__)


@dataclass
class CleanResult:
    """품질 정제 결과."""
    newline_replaced: dict = field(default_factory=dict)
    empty_to_null: dict = field(default_factory=dict)
    trimmed: dict = field(default_factory=dict)
    short_nulled: int = 0
    special_char_nulled: dict = field(default_factory=dict)
    numeric_nulled: int = 0

    @property
    def total(self) -> int:
        return (
            sum(self.newline_replaced.values())
            + sum(self.empty_to_null.values())
            + sum(self.trimmed.values())
            + self.short_nulled
            + sum(self.special_char_nulled.values())
            + self.numeric_nulled
        )


class DataCleaner:
    """
    데이터 품질 정제 처리.

    db 객체는 execute(query) 메서드를 가져야 하며:
    - SELECT → DataFrame 반환
    - DML → affected rows (int) 반환
    """

    # 폐업여부=1일 때 NULL 처리하지 않고 유지하는 컬럼 목록
    KEEP_ON_CLOSED = frozenset({
        "기준년월",
        "가맹점번호",
        "가맹점번호_num",
        "가맹점업종코드",
        "왓섭_가맹점명",
        "왓섭_브랜드_여부",
        "왓섭_직영_여부",
        "KB왓섭매핑여부",
        "폐업여부",
        "왓섭KB가맹점매핑정확도등급",
    })

    def __init__(self, db):
        self.db = db

    # ------------------------------------------------------------------
    # 폐업 가맹점 NULL 처리
    # ------------------------------------------------------------------

    def nullify_closed(self, table: str) -> int:
        """폐업여부=1인 행의 상세정보 컬럼을 NULL 처리.

        KEEP_ON_CLOSED에 정의된 식별/상태 컬럼만 유지하고,
        나머지 모든 컬럼을 NULL로 설정.

        Args:
            table: 대상 테이블명

        Returns:
            NULL 처리된 행 수
        """
        logger.info("[폐업 NULL 처리] 폐업여부=1 상세정보 NULL 처리...")

        # 폐업 건수 확인
        cnt_df = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE `폐업여부` = '1'"
        )
        closed_count = int(cnt_df['cnt'].iloc[0])
        logger.info(f"   폐업여부=1: {closed_count:,}건")

        if closed_count == 0:
            logger.info("   ✅ 폐업 가맹점 없음")
            return 0

        # 테이블의 전체 컬럼 조회
        schema, tbl = parse_table_ref(table)
        if schema:
            col_query = (
                f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{tbl}' "
                f"ORDER BY ORDINAL_POSITION"
            )
        else:
            col_query = (
                f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_NAME = '{tbl}' "
                f"ORDER BY ORDINAL_POSITION"
            )
        col_df = self.db.execute(col_query)
        all_columns = col_df['COLUMN_NAME'].tolist()

        # NULL 처리 대상 컬럼 = 전체 - 유지 컬럼
        null_columns = [c for c in all_columns if c not in self.KEEP_ON_CLOSED]

        if not null_columns:
            logger.info("   ✅ NULL 처리 대상 컬럼 없음")
            return 0

        # 단일 UPDATE로 처리
        set_clauses = ", ".join(f"`{c}` = NULL" for c in null_columns)
        affected = self.db.execute(
            f"UPDATE {table} SET {set_clauses} WHERE `폐업여부` = '1'"
        )

        logger.info(f"   NULL 처리 컬럼: {len(null_columns)}개")
        logger.info(f"   ✅ {affected:,}건 처리 완료")
        return affected

    # ------------------------------------------------------------------
    # 통합 워크플로우 (원본 파이프라인 호환)
    # ------------------------------------------------------------------

    def clean_all(
        self,
        table: str,
        menu_col: str = "왓섭_대표메뉴명",
        name_col: str = "왓섭_가맹점명",
        addr_col: str = "왓섭_도로명주소",
    ) -> CleanResult:
        """
        전체 품질 정제 워크플로우.

        처리 순서:
        0. 줄바꿈(\\n, \\r) → 공백 치환 (TXT 행 구분자 충돌 방지)
        1. 빈문자열('') → NULL
        2. 앞뒤 공백 제거 (TRIM)
        3. 짧은값(1-2자) + 특수문자만 + 숫자만 → NULL (메뉴명)
        4. 특수문자만 → NULL (가맹점명, "-" 예외)

        Args:
            table: 대상 테이블명
            menu_col: 대표메뉴명 컬럼
            name_col: 가맹점명 컬럼
            addr_col: 도로명주소 컬럼

        Returns:
            CleanResult 객체
        """
        logger.info("=" * 65)
        logger.info("데이터 품질 정제 시작")
        logger.info(f"   테이블: {table}")
        logger.info("=" * 65)

        start = time.time()
        result = CleanResult()

        # Step 0-a: 줄바꿈 제거 (\n, \r → 공백) — TXT 행 구분자 충돌 방지
        result.newline_replaced = self.replace_newlines(table)

        # Step 0-b: 전체 이슈 건수 집계 (10+ 쿼리 → 1 쿼리)
        counts = self._aggregate_counts(table, menu_col, name_col, addr_col)

        # Step 1~6: 통합 UPDATE (4개 UPDATE → 1개)
        result.empty_to_null = {
            menu_col: counts['empty_menu'],
            addr_col: counts['empty_addr'],
        }
        result.trimmed = {
            menu_col: counts['trim_menu'],
            name_col: counts['trim_name'],
        }
        result.short_nulled = counts['short_menu']
        result.special_char_nulled[menu_col] = counts['special_menu']
        result.numeric_nulled = counts['numeric_menu']
        result.special_char_nulled[name_col] = counts['special_name']

        total_issues = (
            counts['empty_menu'] + counts['empty_addr']
            + counts['trim_menu'] + counts['trim_name']
            + counts['short_menu'] + counts['special_menu']
            + counts['numeric_menu'] + counts['special_name']
        )

        if total_issues > 0:
            self._combined_update(table, menu_col, name_col, addr_col, counts)
        else:
            logger.info("[Step 1~6] 처리 대상 없음 — UPDATE 스킵")

        elapsed = time.time() - start
        self._print_summary(result, elapsed)

        return result

    # ------------------------------------------------------------------
    # 개별 정제 단계
    # ------------------------------------------------------------------

    def replace_newlines(self, table: str, columns: list = None) -> dict:
        """
        셀 데이터 내 줄바꿈(\\n, \\r) → 공백 치환.

        TXT 전달 시 행 구분자(\\n)와 충돌 방지.
        columns 미지정 시 테이블의 모든 VARCHAR/TEXT 컬럼 대상.

        Args:
            table: 대상 테이블명
            columns: 처리 대상 컬럼 리스트 (None이면 자동 감지)

        Returns:
            {컬럼명: 치환건수} dict
        """
        logger.info("[Step 0-a] 줄바꿈 제거 (\\n, \\r → 공백)...")

        if columns is None:
            # VARCHAR, TEXT 등 문자열 컬럼만 자동 감지
            schema, tbl = parse_table_ref(table)
            if schema:
                col_query = (
                    f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                    f"WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{tbl}' "
                    f"AND DATA_TYPE IN ('varchar', 'text', 'longtext', 'mediumtext', 'tinytext', 'char')"
                )
            else:
                col_query = (
                    f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                    f"WHERE TABLE_NAME = '{tbl}' "
                    f"AND DATA_TYPE IN ('varchar', 'text', 'longtext', 'mediumtext', 'tinytext', 'char')"
                )
            col_df = self.db.execute(col_query)
            columns = col_df['COLUMN_NAME'].tolist()

        if not columns:
            logger.info("   문자열 컬럼 없음")
            return {}

        # 줄바꿈 포함 건수 집계 (단일 쿼리)
        count_parts = [
            f"SUM(CASE WHEN `{c}` LIKE '%\\n%' OR `{c}` LIKE '%\\r%' THEN 1 ELSE 0 END) AS `{c}`"
            for c in columns
        ]
        count_sql = f"SELECT {', '.join(count_parts)} FROM {table}"
        count_row = self.db.execute(count_sql).iloc[0]

        # 치환이 필요한 컬럼만 필터
        targets = {col: int(cnt) for col, cnt in count_row.items() if cnt > 0}

        if not targets:
            logger.info(f"   줄바꿈 포함 데이터 없음 ({len(columns)}개 컬럼 체크)")
            return {}

        # 통합 UPDATE (대상 컬럼만)
        set_clauses = [
            f"`{col}` = REPLACE(REPLACE(`{col}`, '\\n', ' '), '\\r', ' ')"
            for col in targets
        ]
        where_clauses = [
            f"`{col}` LIKE '%\\n%' OR `{col}` LIKE '%\\r%'"
            for col in targets
        ]

        self.db.execute(f"""
            UPDATE {table}
            SET {', '.join(set_clauses)}
            WHERE {' OR '.join(f'({w})' for w in where_clauses)}
        """)

        total = sum(targets.values())
        for col, cnt in targets.items():
            logger.info(f"   {col}: {cnt:,}건")
        logger.info(f"   총 {total:,}건 줄바꿈 치환 완료")

        return targets

    def nullify_empty_strings(self, table: str, columns: list) -> dict:
        """빈문자열('') → NULL 처리."""
        results = {}
        for col in columns:
            cnt = self.db.execute(
                f"SELECT COUNT(*) AS cnt FROM {table} WHERE `{col}` = ''"
            )['cnt'].iloc[0]

            if cnt > 0:
                self.db.execute(
                    f"UPDATE {table} SET `{col}` = NULL WHERE `{col}` = ''"
                )
            results[col] = int(cnt)
            logger.info(f"   빈문자열→NULL | {col}: {cnt:,}건")

        return results

    def trim_whitespace(self, table: str, columns: list) -> dict:
        """앞뒤 공백 제거 (TRIM)."""
        results = {}
        for col in columns:
            cnt = self.db.execute(
                f"SELECT COUNT(*) AS cnt FROM {table} "
                f"WHERE `{col}` IS NOT NULL AND `{col}` != TRIM(`{col}`)"
            )['cnt'].iloc[0]

            if cnt > 0:
                self.db.execute(
                    f"UPDATE {table} SET `{col}` = TRIM(`{col}`) "
                    f"WHERE `{col}` IS NOT NULL AND `{col}` != TRIM(`{col}`)"
                )
            results[col] = int(cnt)
            logger.info(f"   TRIM | {col}: {cnt:,}건")

        return results

    def nullify_junk_values(
        self,
        table: str,
        column: str,
        *,
        short_threshold: int = 2,
        exclude_dash: bool = False,
    ) -> dict:
        """
        정크값(짧은값, 특수문자만, 숫자만) → NULL 처리.

        Args:
            table: 테이블명
            column: 대상 컬럼
            short_threshold: 짧은값 기준 글자수
            exclude_dash: "-"만으로 된 값 제외 여부
        """
        result = {'short': 0, 'special': 0, 'numeric': 0}

        # 짧은값
        short_cnt = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} "
            f"WHERE `{column}` IS NOT NULL "
            f"AND CHAR_LENGTH(`{column}`) <= {short_threshold} "
            f"AND `{column}` NOT REGEXP '^[가-힣a-zA-Z]{{1,{short_threshold}}}$'"
        )['cnt'].iloc[0]

        if short_cnt > 0:
            self.db.execute(
                f"UPDATE {table} SET `{column}` = NULL "
                f"WHERE `{column}` IS NOT NULL "
                f"AND CHAR_LENGTH(`{column}`) <= {short_threshold} "
                f"AND `{column}` NOT REGEXP '^[가-힣a-zA-Z]{{1,{short_threshold}}}$'"
            )
        result['short'] = int(short_cnt)

        # 특수문자만
        special_where = (
            f"`{column}` IS NOT NULL AND `{column}` REGEXP '^[^가-힣a-zA-Z0-9]+$'"
        )
        if exclude_dash:
            special_where += f" AND `{column}` NOT REGEXP '^-+$'"

        special_cnt = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} WHERE {special_where}"
        )['cnt'].iloc[0]

        if special_cnt > 0:
            self.db.execute(
                f"UPDATE {table} SET `{column}` = NULL WHERE {special_where}"
            )
        result['special'] = int(special_cnt)

        # 숫자만
        numeric_cnt = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} "
            f"WHERE `{column}` IS NOT NULL AND `{column}` REGEXP '^[0-9]+$'"
        )['cnt'].iloc[0]

        if numeric_cnt > 0:
            self.db.execute(
                f"UPDATE {table} SET `{column}` = NULL "
                f"WHERE `{column}` IS NOT NULL AND `{column}` REGEXP '^[0-9]+$'"
            )
        result['numeric'] = int(numeric_cnt)

        logger.info(f"   정크→NULL | {column}: 짧은값 {short_cnt:,} / 특수문자 {special_cnt:,} / 숫자 {numeric_cnt:,}")
        return result

    # ------------------------------------------------------------------
    # 내부: 통합 UPDATE (Step 1~6을 1개 쿼리로)
    # ------------------------------------------------------------------

    def _combined_update(
        self, table: str, menu_col: str, name_col: str, addr_col: str,
        counts: dict,
    ) -> None:
        """Step 1~6을 단일 UPDATE로 통합 실행.

        기존 4개 UPDATE (각각 전체 테이블 스캔) → 1개 UPDATE로 합쳐
        테이블 스캔 횟수를 줄임.
        """
        logger.info("[Step 1~6] 통합 UPDATE 실행...")

        # menu_col: 빈문자열→NULL, TRIM, 짧은값→NULL, 특수문자→NULL, 숫자→NULL
        # name_col: TRIM, 특수문자→NULL ("-" 예외)
        # addr_col: 빈문자열→NULL

        self.db.execute(f"""
            UPDATE {table}
            SET
                `{menu_col}` = CASE
                    WHEN `{menu_col}` = '' THEN NULL
                    WHEN `{menu_col}` IS NOT NULL AND (
                        (CHAR_LENGTH(TRIM(`{menu_col}`)) <= 2
                         AND TRIM(`{menu_col}`) NOT REGEXP '^[가-힣a-zA-Z]{{1,2}}$')
                        OR TRIM(`{menu_col}`) REGEXP '^[^가-힣a-zA-Z0-9]+$'
                        OR TRIM(`{menu_col}`) REGEXP '^[0-9]+$'
                    ) THEN NULL
                    ELSE TRIM(`{menu_col}`)
                END,
                `{name_col}` = CASE
                    WHEN `{name_col}` IS NOT NULL
                         AND `{name_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$'
                         AND `{name_col}` NOT REGEXP '^-+$'
                    THEN NULL
                    ELSE TRIM(`{name_col}`)
                END,
                `{addr_col}` = CASE
                    WHEN `{addr_col}` = '' THEN NULL
                    ELSE `{addr_col}`
                END
            WHERE `{menu_col}` = ''
               OR `{addr_col}` = ''
               OR (`{menu_col}` IS NOT NULL AND `{menu_col}` != TRIM(`{menu_col}`))
               OR (`{name_col}` IS NOT NULL AND `{name_col}` != TRIM(`{name_col}`))
               OR (`{menu_col}` IS NOT NULL AND (
                    (CHAR_LENGTH(`{menu_col}`) <= 2
                     AND `{menu_col}` NOT REGEXP '^[가-힣a-zA-Z]{{1,2}}$')
                    OR `{menu_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$'
                    OR `{menu_col}` REGEXP '^[0-9]+$'
                  ))
               OR (`{name_col}` IS NOT NULL
                   AND `{name_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$'
                   AND `{name_col}` NOT REGEXP '^-+$')
        """)

        logger.info(f"   빈문자열→NULL | {menu_col}: {counts['empty_menu']:,}건 | {addr_col}: {counts['empty_addr']:,}건")
        logger.info(f"   TRIM | {menu_col}: {counts['trim_menu']:,}건 | {name_col}: {counts['trim_name']:,}건")
        logger.info(f"   메뉴 정크→NULL | 짧은값: {counts['short_menu']:,} | 특수문자: {counts['special_menu']:,} | 숫자: {counts['numeric_menu']:,}")
        logger.info(f"   {name_col} 특수문자→NULL: {counts['special_name']:,}건")

    # ------------------------------------------------------------------
    # 내부: 집계 쿼리
    # ------------------------------------------------------------------

    def _aggregate_counts(
        self, table: str, menu_col: str, name_col: str, addr_col: str
    ) -> dict:
        """전체 이슈 건수를 단일 쿼리로 집계."""
        logger.info("[Step 0] 이슈 건수 집계...")

        sql = f"""
            SELECT
                SUM(CASE WHEN `{menu_col}` = '' THEN 1 ELSE 0 END) AS empty_menu,
                SUM(CASE WHEN `{addr_col}` = '' THEN 1 ELSE 0 END) AS empty_addr,
                SUM(CASE WHEN `{menu_col}` IS NOT NULL AND `{menu_col}` != TRIM(`{menu_col}`) THEN 1 ELSE 0 END) AS trim_menu,
                SUM(CASE WHEN `{name_col}` IS NOT NULL AND `{name_col}` != TRIM(`{name_col}`) THEN 1 ELSE 0 END) AS trim_name,
                SUM(CASE WHEN `{menu_col}` IS NOT NULL
                          AND CHAR_LENGTH(`{menu_col}`) <= 2
                          AND `{menu_col}` NOT REGEXP '^[가-힣a-zA-Z]{{1,2}}$' THEN 1 ELSE 0 END) AS short_menu,
                SUM(CASE WHEN `{menu_col}` IS NOT NULL
                          AND `{menu_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$' THEN 1 ELSE 0 END) AS special_menu,
                SUM(CASE WHEN `{name_col}` IS NOT NULL
                          AND `{name_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$' THEN 1 ELSE 0 END) AS special_name,
                SUM(CASE WHEN `{menu_col}` IS NOT NULL
                          AND `{menu_col}` REGEXP '^[0-9]+$' THEN 1 ELSE 0 END) AS numeric_menu
            FROM {table}
        """
        row = self.db.execute(sql).iloc[0]
        counts = {k: int(v) for k, v in row.items()}
        logger.info("   ✅ 집계 완료")
        return counts

    # ------------------------------------------------------------------
    # 내부: 각 정제 단계 (최적화된 통합 UPDATE)
    # ------------------------------------------------------------------

    def _nullify_empty(
        self, table: str, menu_col: str, addr_col: str, counts: dict
    ) -> dict:
        """빈문자열 → NULL (Multi-column UPDATE)."""
        logger.info("[Step 1] 빈문자열 → NULL...")
        empty_menu = counts['empty_menu']
        empty_addr = counts['empty_addr']

        if empty_menu > 0 or empty_addr > 0:
            self.db.execute(f"""
                UPDATE {table}
                SET `{menu_col}` = CASE WHEN `{menu_col}` = '' THEN NULL ELSE `{menu_col}` END,
                    `{addr_col}` = CASE WHEN `{addr_col}` = '' THEN NULL ELSE `{addr_col}` END
                WHERE `{menu_col}` = '' OR `{addr_col}` = ''
            """)

        logger.info(f"   {menu_col}: {empty_menu:,}건 | {addr_col}: {empty_addr:,}건")
        return {menu_col: empty_menu, addr_col: empty_addr}

    def _trim(
        self, table: str, menu_col: str, name_col: str, counts: dict
    ) -> dict:
        """앞뒤 공백 제거 (Multi-column UPDATE)."""
        logger.info("[Step 2] 공백 제거 (TRIM)...")
        trim_menu = counts['trim_menu']
        trim_name = counts['trim_name']

        if trim_menu > 0 or trim_name > 0:
            self.db.execute(f"""
                UPDATE {table}
                SET `{menu_col}` = TRIM(`{menu_col}`),
                    `{name_col}` = TRIM(`{name_col}`)
                WHERE (`{menu_col}` IS NOT NULL AND `{menu_col}` != TRIM(`{menu_col}`))
                   OR (`{name_col}` IS NOT NULL AND `{name_col}` != TRIM(`{name_col}`))
            """)

        logger.info(f"   {menu_col}: {trim_menu:,}건 | {name_col}: {trim_name:,}건")
        return {menu_col: trim_menu, name_col: trim_name}

    def _nullify_menu_junk(
        self, table: str, menu_col: str, counts: dict
    ) -> dict:
        """메뉴명 정크값 통합 NULL 처리 (짧은값 + 특수문자 + 숫자)."""
        logger.info("[Step 3-5] 메뉴명 정크값 → NULL...")
        short = counts['short_menu']
        special = counts['special_menu']
        numeric = counts['numeric_menu']

        if short + special + numeric > 0:
            self.db.execute(f"""
                UPDATE {table}
                SET `{menu_col}` = NULL
                WHERE `{menu_col}` IS NOT NULL
                  AND (
                      (CHAR_LENGTH(`{menu_col}`) <= 2 AND `{menu_col}` NOT REGEXP '^[가-힣a-zA-Z]{{1,2}}$')
                      OR `{menu_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$'
                      OR `{menu_col}` REGEXP '^[0-9]+$'
                  )
            """)

        logger.info(f"   짧은값: {short:,} | 특수문자: {special:,} | 숫자: {numeric:,}")
        return {'short': short, 'special': special, 'numeric': numeric}

    def _nullify_name_special(
        self, table: str, name_col: str, counts: dict
    ) -> int:
        """가맹점명 특수문자만 → NULL ("-" 예외)."""
        logger.info(f"[Step 6] {name_col} 특수문자만 → NULL ('-' 예외)...")
        cnt = counts['special_name']

        if cnt > 0:
            self.db.execute(f"""
                UPDATE {table}
                SET `{name_col}` = NULL
                WHERE `{name_col}` IS NOT NULL
                  AND `{name_col}` REGEXP '^[^가-힣a-zA-Z0-9]+$'
                  AND `{name_col}` NOT REGEXP '^-+$'
            """)

        logger.info(f"   {name_col}: {cnt:,}건")
        return cnt

    # ------------------------------------------------------------------
    # 내부: 결과 출력
    # ------------------------------------------------------------------

    @staticmethod
    def _print_summary(result: CleanResult, elapsed: float) -> None:
        """정제 결과 요약 출력."""
        logger.info("=" * 65)
        logger.info("📊 품질 정제 결과")
        logger.info("=" * 65)
        logger.info(f"   줄바꿈 치환: {sum(result.newline_replaced.values()):,}건")
        logger.info(f"   빈문자열 NULL: {sum(result.empty_to_null.values()):,}건")
        logger.info(f"   공백 제거: {sum(result.trimmed.values()):,}건")
        logger.info(f"   짧은값 NULL: {result.short_nulled:,}건")
        logger.info(f"   특수문자 NULL: {sum(result.special_char_nulled.values()):,}건")
        logger.info(f"   숫자 NULL: {result.numeric_nulled:,}건")
        logger.info("   ─────────────────────────────")
        logger.info(f"   총 처리: {result.total:,}건 | {elapsed:.2f}s")
        logger.info("=" * 65)
