"""
한글 정규화 모듈
================
NFD(분해형) → NFC(조합형) 유니코드 정규화 및 독립 자모 처리.
DB 연결 객체(execute 메서드)만 있으면 어디서든 사용 가능.

사용법:
    from max_byte import KoreanNormalizer

    normalizer = KoreanNormalizer(db)
    normalizer.normalize(table, column="왓섭_대표메뉴명", pk="가맹점번호")
"""

import logging
import time
import unicodedata

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)


# U+1100-U+11FF: 한글 자모 분해 영역 (NFD 흔적)
# MySQL REGEXP에서 사용할 패턴
_NFD_MYSQL_REGEXP = '[\u1100-\u11FF]'

# 독립 자모: ㄱ-ㅎ, ㅏ-ㅣ (의미 없는 단독 자모)
_STANDALONE_JAMO_REGEXP = "[ㄱ-ㅎㅏ-ㅣ]"

# Python 정규식용 패턴 (str.contains에서 사용)
_NFD_PATTERN = '[\u1100-\u11FF]'


class KoreanNormalizer:
    """
    한글 유니코드 정규화 처리.

    db 객체는 execute(query) 메서드를 가져야 하며:
    - SELECT → DataFrame 반환
    - DML → affected rows (int) 반환
    """

    def __init__(self, db, *, chunk_size: int = 50_000, batch_size: int = 5_000):
        self.db = db
        self.chunk_size = chunk_size
        self.batch_size = batch_size

    def normalize(
        self,
        table: str,
        column: str = "왓섭_대표메뉴명",
        pk: str = "가맹점번호",
        null_jamo: bool = True,
    ) -> dict:
        """
        NFD→NFC 정규화 + 독립 자모 NULL 처리.

        Args:
            table: 대상 테이블명
            column: 처리 대상 컬럼명
            pk: Primary Key 컬럼명 (CASE WHEN 배치 UPDATE에 사용)
            null_jamo: 독립 자모(ㄱ-ㅎ, ㅏ-ㅣ) 포함 시 NULL 처리 여부.
                       리뷰 등 긴 텍스트에서는 False로 설정해야 함.

        Returns:
            {"nfd_fixed": int, "jamo_nulled": int}
        """
        logger.info("=" * 65)
        logger.info(f"🔤 한글 정규화 시작")
        logger.info(f"   테이블: {table} | 컬럼: {column}")
        logger.info("=" * 65)

        start = time.time()

        nfd_count = self._fix_nfd(table, column, pk)
        jamo_count = 0
        if null_jamo:
            jamo_count = self._null_standalone_jamo(table, column)
        else:
            logger.info("[Step 2] 독립 자모 NULL — 스킵 (null_jamo=False)")

        elapsed = time.time() - start
        total = nfd_count + jamo_count

        logger.info(f"📊 결과: NFD 정규화 {nfd_count:,}건 | 독립자모 NULL {jamo_count:,}건 | {elapsed:.2f}s")
        if elapsed > 0 and total > 0:
            logger.info(f"   처리량: {total / elapsed:.0f}건/초")
        logger.info("=" * 65)

        return {"nfd_fixed": nfd_count, "jamo_nulled": jamo_count}

    # ------------------------------------------------------------------
    # NFD → NFC 정규화 (NFD 행만 조회 → 배치 UPDATE)
    # ------------------------------------------------------------------

    def _fix_nfd(self, table: str, column: str, pk: str) -> int:
        """NFD 분해 텍스트를 NFC로 정규화.

        최적화: NFD 패턴이 포함된 행만 DB에서 조회하여 처리량 최소화.
        """
        logger.info("[Step 1] NFD → NFC 정규화...")

        # NFD 패턴이 있는 행 수 먼저 확인
        nfd_count_df = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} "
            f"WHERE `{column}` REGEXP '{_NFD_MYSQL_REGEXP}'"
        )
        nfd_total_count = nfd_count_df['cnt'].iloc[0]
        logger.info(f"   NFD 포함 레코드: {nfd_total_count:,}건")

        if nfd_total_count == 0:
            logger.info(f"   ✅ NFD 정규화: 0건 (NFD 없음)")
            return 0

        # NFD가 있는 행만 청크로 읽어서 처리
        nfd_fixed = 0
        processed = 0

        while processed < nfd_total_count:
            # NFD 행만 조회 (LIMIT만 사용, OFFSET 불필요 — 처리된 행은 더이상 매칭 안됨)
            df = self.db.execute(f"""
                SELECT `{pk}`, `{column}`
                FROM {table}
                WHERE `{column}` REGEXP '{_NFD_MYSQL_REGEXP}'
                LIMIT {self.chunk_size}
            """)

            if df.empty:
                break

            # NFC 정규화 적용 (notna 마스크로 사전 필터링)
            df = df.copy()
            mask = df[column].notna()
            df['_nfc'] = df[column]
            df.loc[mask, '_nfc'] = df.loc[mask, column].apply(
                lambda x: unicodedata.normalize('NFC', x)
            )

            # 단일 연결 + 단일 UPDATE JOIN으로 벌크 반영
            self._bulk_update(table, column, pk, df)

            nfd_fixed += len(df)
            processed += len(df)

            logger.info(f"   진행: {nfd_fixed:,}/{nfd_total_count:,} "
                       f"({nfd_fixed / nfd_total_count * 100:.1f}%)")

        logger.info(f"   ✅ NFD 정규화: {nfd_fixed:,}건")
        return nfd_fixed

    def _bulk_update(self, table: str, column: str, pk: str, df) -> None:
        """InnoDB 임시테이블 + 단일 UPDATE JOIN으로 벌크 UPDATE.

        단일 연결에서 CREATE → bulk INSERT → UPDATE JOIN → COMMIT 1회.
        iterrows() 대신 벡터화 추출로 파라미터 생성.
        """
        if df.empty:
            return

        # 벡터화 파라미터 추출 (iterrows 대비 10~100x 빠름)
        params = list(zip(
            df[pk].astype(str).values,
            df['_nfc'].values,
        ))

        raw_conn = self.db.engine.raw_connection()
        try:
            cursor = raw_conn.cursor()

            cursor.execute(
                "CREATE TEMPORARY TABLE IF NOT EXISTS `_tmp_nfc` ("
                "  `pk_val` VARCHAR(50) NOT NULL, "
                "  `val` MEDIUMTEXT, "
                "  PRIMARY KEY (`pk_val`)"
                ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
            )
            cursor.execute("TRUNCATE TABLE `_tmp_nfc`")

            # batch_size 단위 INSERT (같은 연결 내, pymysql multi-row rewrite)
            for i in range(0, len(params), self.batch_size):
                cursor.executemany(
                    "INSERT INTO `_tmp_nfc` (`pk_val`, `val`) VALUES (%s, %s)",
                    params[i:i + self.batch_size],
                )

            # UPDATE JOIN 1회로 전체 반영
            cursor.execute(
                f"UPDATE {table} t "
                f"INNER JOIN `_tmp_nfc` s ON t.`{pk}` = s.`pk_val` "
                f"SET t.`{column}` = s.`val`"
            )

            raw_conn.commit()
        finally:
            raw_conn.close()

    # ------------------------------------------------------------------
    # 독립 자모 → NULL
    # ------------------------------------------------------------------

    def _null_standalone_jamo(self, table: str, column: str) -> int:
        """독립 자모(ㄱ-ㅎ, ㅏ-ㅣ) 포함 레코드를 NULL 처리."""
        logger.info("[Step 2] 독립 자모 → NULL...")

        count = self.db.execute(
            f"SELECT COUNT(*) AS cnt FROM {table} "
            f"WHERE `{column}` REGEXP '{_STANDALONE_JAMO_REGEXP}'"
        )['cnt'].iloc[0]

        logger.info(f"   독립 자모 포함: {count:,}건")

        if count > 0:
            self.db.execute(
                f"UPDATE {table} SET `{column}` = NULL "
                f"WHERE `{column}` REGEXP '{_STANDALONE_JAMO_REGEXP}'"
            )
            logger.info(f"   ✅ NULL 처리 완료")
        else:
            logger.info(f"   ✅ 독립 자모 없음")

        return count
