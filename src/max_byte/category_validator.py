"""
카테고리코드 검증 및 자동 수정 모듈
====================================
왓섭 카테고리 마스터 CSV와 DB 테이블의 카테고리 데이터를 대조하여
정합성 문제를 검증하고 자동 수정.

검증 항목:
1. 미등록 코드: DB에는 있지만 CSV 마스터에 없는 카테고리코드
2. 폐지 코드: DB에 있는 카테고리코드가 CSV에서 사용여부=N
3. 카테고리명 불일치: 코드는 매칭되지만 카테고리명(대/중/소/세/세세)이 다른 건

자동 수정:
- 카테고리명 불일치 → 마스터 CSV 기준으로 DB UPDATE
- 폐지/미등록 코드 → 이전 매핑 CSV(category_migration.csv)로 신규 코드로 UPDATE
- 이전 매핑이 없는 코드 → 리포트에 "미해결" 표시

사용법:
    from max_byte.category_validator import CategoryValidator

    # 검증만 (읽기 전용)
    validator = CategoryValidator(db, "ws_categories.csv")
    result = validator.validate("merchant_stage.kb_왓섭_공통정보_2월전달용")

    # 검증 + 자동 수정
    validator = CategoryValidator(db, "ws_categories.csv",
                                  migration_csv="category_migration.csv")
    result = validator.validate_and_fix("merchant_stage.kb_왓섭_공통정보_2월전달용")
"""

import logging
import time
from pathlib import Path

import pandas as pd
from sqlalchemy import text

logger = logging.getLogger(__name__)


# CSV → DB 컬럼 매핑
_LEVEL_MAP = {
    "대분류_이름": "왓섭_대분류_카테고리명",
    "중분류_이름": "왓섭_중분류_카테고리명",
    "소분류_이름": "왓섭_소분류_카테고리명",
    "세분류_이름": "왓섭_세분류_카테고리명",
    "세세분류_이름": "왓섭_세세분류_카테고리명",
}


class CategoryValidator:
    """카테고리코드 정합성 검증 및 자동 수정기."""

    def __init__(self, db, csv_path: str, migration_csv: str = None):
        self.db = db
        self.master = self._load_master(csv_path)
        self.migration = self._load_migration(migration_csv) if migration_csv else {}

    def _load_master(self, csv_path: str) -> pd.DataFrame:
        """CSV 마스터를 로드하여 코드 기준 dict-like 구조로 준비."""
        df = pd.read_csv(csv_path, dtype=str)
        df = df.fillna("")
        logger.info(f"   카테고리 마스터 로드: {len(df):,}건 "
                    f"(Y={len(df[df['사용여부'] == 'Y']):,} / N={len(df[df['사용여부'] == 'N']):,})")
        return df.set_index("왓섭_카테고리코드")

    def _load_migration(self, csv_path: str) -> dict:
        """이전 매핑 CSV를 로드하여 {구_코드: 신_코드} dict 반환."""
        path = Path(csv_path)
        if not path.exists():
            logger.warning(f"   이전 매핑 CSV 없음: {csv_path}")
            return {}
        df = pd.read_csv(path, dtype=str)
        df = df.dropna(subset=["매핑전_카테고리코드", "매핑후_카테고리코드"])
        if df.empty:
            logger.info(f"   이전 매핑 CSV 로드: 0건 (빈 파일)")
            return {}
        migration = dict(zip(df["매핑전_카테고리코드"], df["매핑후_카테고리코드"]))
        logger.info(f"   이전 매핑 CSV 로드: {len(migration):,}건")
        return migration

    # ------------------------------------------------------------------
    # 검증 (읽기 전용) — 기존 로직 유지
    # ------------------------------------------------------------------
    def validate(self, table: str, output_dir: str = "reports") -> dict:
        """카테고리코드 검증 실행 (읽기 전용).

        Returns:
            {
                "unregistered": int, "deprecated": int, "mismatched": int,
                "unregistered_df": DataFrame, "deprecated_df": DataFrame,
                "mismatched_df": DataFrame, "db_categories": DataFrame,
            }
        """
        logger.info("=" * 65)
        logger.info("카테고리코드 검증 시작")
        logger.info(f"   테이블: {table}")
        logger.info("=" * 65)

        start = time.time()

        # DB에서 카테고리코드별 고유 조합 추출
        db_categories = self._load_db_categories(table)

        if db_categories.empty:
            logger.warning("   카테고리코드가 있는 행이 없습니다.")
            return {"unregistered": 0, "deprecated": 0, "mismatched": 0}

        # 검증 실행
        unregistered = self._check_unregistered(db_categories)
        deprecated = self._check_deprecated(db_categories)
        mismatched = self._check_mismatched(db_categories)

        elapsed = time.time() - start

        # 결과 요약
        logger.info("─" * 65)
        logger.info("검증 결과 요약")
        logger.info(f"   미등록 코드: {len(unregistered):,}건")
        logger.info(f"   폐지 코드 (사용여부=N): {len(deprecated):,}건")
        logger.info(f"   카테고리명 불일치: {len(mismatched):,}건")
        logger.info(f"   소요: {elapsed:.2f}s")
        logger.info("=" * 65)

        return {
            "unregistered": len(unregistered),
            "deprecated": len(deprecated),
            "mismatched": len(mismatched),
            "unregistered_df": unregistered,
            "deprecated_df": deprecated,
            "mismatched_df": mismatched,
            "db_categories": db_categories,
        }

    # ------------------------------------------------------------------
    # 검증 + 자동 수정
    # ------------------------------------------------------------------
    def validate_and_fix(self, table: str, output_dir: str = "reports") -> dict:
        """카테고리코드 검증 후 자동 수정 실행.

        1. 카테고리명 불일치 → 마스터 기준으로 UPDATE
        2. 폐지/미등록 코드 → 이전 매핑 CSV 기준으로 UPDATE
        3. 수정 불가 건 → 리포트에 "미해결" 표시

        Returns:
            {"unregistered": int, "deprecated": int, "mismatched": int,
             "fixed_mismatched": int, "fixed_invalid": int, "unresolved": int}
        """
        result = self.validate(table, output_dir)

        # 검증 결과가 비어있으면 수정할 것 없음
        total_issues = result.get("unregistered", 0) + result.get("deprecated", 0) + result.get("mismatched", 0)
        if total_issues == 0:
            logger.info("수정할 항목 없음")
            return result

        logger.info("=" * 65)
        logger.info("자동 수정 시작")
        logger.info("=" * 65)

        fix_start = time.time()
        fixed_records = []     # 수정 완료 기록
        unresolved_records = []  # 미해결 기록

        # 1) 카테고리명 불일치 수정
        mismatched_df = result.get("mismatched_df", pd.DataFrame())
        fixed_mismatched = 0
        if not mismatched_df.empty:
            fixed_mismatched, fixed_m = self._fix_mismatched(table, mismatched_df)
            fixed_records.extend(fixed_m)

        # 2) 폐지/미등록 코드 수정
        deprecated_df = result.get("deprecated_df", pd.DataFrame())
        unregistered_df = result.get("unregistered_df", pd.DataFrame())
        fixed_invalid, fixed_i, unresolved_i = self._fix_invalid_codes(
            table, deprecated_df, unregistered_df
        )
        fixed_records.extend(fixed_i)
        unresolved_records.extend(unresolved_i)

        fix_elapsed = time.time() - fix_start

        # 리포트 저장
        report_path = self._save_report(
            unregistered_df, deprecated_df, mismatched_df, output_dir,
            fixed_records=fixed_records,
            unresolved_records=unresolved_records,
        )

        # 수정 결과 요약
        logger.info("─" * 65)
        logger.info("수정 결과 요약")
        logger.info(f"   카테고리명 불일치 수정: {fixed_mismatched:,}개 코드")
        logger.info(f"   폐지/미등록 코드 수정: {fixed_invalid:,}개 코드")
        logger.info(f"   미해결 (이전 매핑 필요): {len(unresolved_records):,}개 코드")
        if report_path:
            logger.info(f"   리포트: {report_path}")
        logger.info(f"   소요: {fix_elapsed:.2f}s")
        logger.info("=" * 65)

        return {
            "unregistered": result["unregistered"],
            "deprecated": result["deprecated"],
            "mismatched": result["mismatched"],
            "fixed_mismatched": fixed_mismatched,
            "fixed_invalid": fixed_invalid,
            "unresolved": len(unresolved_records),
        }

    # ------------------------------------------------------------------
    # 자동 수정: 카테고리명 불일치
    # ------------------------------------------------------------------
    def _fix_mismatched(self, table: str, mismatched_df: pd.DataFrame):
        """카테고리명 불일치를 마스터 기준으로 UPDATE.

        Returns:
            (fixed_count, fixed_records_list)
        """
        logger.info("[수정 1] 카테고리명 불일치 수정...")

        codes = mismatched_df["왓섭_카테고리코드"].unique()
        fixed_count = 0
        fixed_records = []

        with self.db.engine.begin() as conn:
            for code in codes:
                if code not in self.master.index:
                    continue
                master_row = self.master.loc[code]

                # 마스터에서 5단계 카테고리명 추출
                vals = {}
                for csv_col, db_col in _LEVEL_MAP.items():
                    v = str(master_row[csv_col]).strip()
                    vals[db_col] = v if v and v != "nan" else None

                # SET 절 구성
                set_parts = []
                for db_col, val in vals.items():
                    if val is None:
                        set_parts.append(f"`{db_col}` = NULL")
                    else:
                        escaped = val.replace("'", "''")
                        set_parts.append(f"`{db_col}` = '{escaped}'")

                sql = f"UPDATE {table} SET {', '.join(set_parts)} WHERE 왓섭_카테고리코드 = '{code}'"
                result = conn.execute(text(sql))
                affected = result.rowcount

                if affected > 0:
                    fixed_count += 1
                    # 변경 상세 기록
                    code_mismatches = mismatched_df[mismatched_df["왓섭_카테고리코드"] == code]
                    changes = "; ".join(
                        f"{r['단계']}: '{r['DB값']}'→'{r['마스터값']}'"
                        for _, r in code_mismatches.iterrows()
                    )
                    fixed_records.append({
                        "유형": "카테고리명불일치",
                        "카테고리코드": code,
                        "변경내용": changes,
                        "영향행수": affected,
                    })
                    logger.info(f"   {code}: {affected:,}행 수정 ({changes})")

        logger.info(f"   카테고리명 불일치 수정 완료: {fixed_count}개 코드")
        return fixed_count, fixed_records

    # ------------------------------------------------------------------
    # 자동 수정: 폐지/미등록 코드
    # ------------------------------------------------------------------
    def _fix_invalid_codes(self, table: str,
                           deprecated_df: pd.DataFrame,
                           unregistered_df: pd.DataFrame):
        """폐지/미등록 코드를 이전 매핑 CSV 기준으로 UPDATE.

        Returns:
            (fixed_count, fixed_records_list, unresolved_records_list)
        """
        logger.info("[수정 2] 폐지/미등록 코드 수정...")

        # 폐지 + 미등록 코드 합치기
        invalid_codes = set()
        code_type = {}  # 코드 → "폐지" / "미등록"

        if not deprecated_df.empty:
            for code in deprecated_df["왓섭_카테고리코드"].unique():
                invalid_codes.add(code)
                code_type[code] = "폐지"

        if not unregistered_df.empty:
            for code in unregistered_df["왓섭_카테고리코드"].unique():
                invalid_codes.add(code)
                code_type[code] = "미등록"

        if not invalid_codes:
            logger.info("   수정 대상 없음")
            return 0, [], []

        fixed_count = 0
        fixed_records = []
        unresolved_records = []

        with self.db.engine.begin() as conn:
            for code in sorted(invalid_codes):
                typ = code_type[code]

                # 이전 매핑 CSV에서 신규 코드 조회
                new_code = self.migration.get(code)
                if not new_code:
                    # 건수 조회
                    all_codes_df = pd.concat([deprecated_df, unregistered_df], ignore_index=True)
                    code_rows = all_codes_df[all_codes_df["왓섭_카테고리코드"] == code]
                    cnt = code_rows["건수"].sum() if not code_rows.empty else 0
                    unresolved_records.append({
                        "유형": typ,
                        "매핑전_카테고리코드": code,
                        "사유": f"이전 매핑 CSV에 없음 (category_migration.csv에 매핑전/매핑후 추가 필요)",
                        "영향행수": int(cnt),
                    })
                    logger.warning(f"   {code} ({typ}): 이전 매핑 없음 → 미해결")
                    continue

                # 신규 코드가 마스터에 유효한지 검증
                if new_code not in self.master.index:
                    unresolved_records.append({
                        "유형": typ,
                        "매핑전_카테고리코드": code,
                        "사유": f"신규코드 {new_code}가 마스터에 없음",
                        "영향행수": 0,
                    })
                    logger.warning(f"   {code} ({typ}): 신규코드 {new_code}가 마스터에 미등록")
                    continue

                new_master = self.master.loc[new_code]
                if new_master["사용여부"] != "Y":
                    unresolved_records.append({
                        "유형": typ,
                        "매핑전_카테고리코드": code,
                        "사유": f"신규코드 {new_code}도 사용여부=N (폐지)",
                        "영향행수": 0,
                    })
                    logger.warning(f"   {code} ({typ}): 신규코드 {new_code}도 폐지됨")
                    continue

                # UPDATE 실행: 코드 + 5단계 카테고리명
                set_parts = [f"왓섭_카테고리코드 = '{new_code}'"]
                for csv_col, db_col in _LEVEL_MAP.items():
                    v = str(new_master[csv_col]).strip()
                    if v and v != "nan":
                        escaped = v.replace("'", "''")
                        set_parts.append(f"`{db_col}` = '{escaped}'")
                    else:
                        set_parts.append(f"`{db_col}` = NULL")

                sql = f"UPDATE {table} SET {', '.join(set_parts)} WHERE 왓섭_카테고리코드 = '{code}'"
                result = conn.execute(text(sql))
                affected = result.rowcount

                if affected > 0:
                    fixed_count += 1
                    fixed_records.append({
                        "유형": typ,
                        "카테고리코드": f"{code} → {new_code}",
                        "변경내용": f"코드+카테고리명 이전 ({typ}→유효)",
                        "영향행수": affected,
                    })
                    logger.info(f"   {code} → {new_code} ({typ}): {affected:,}행 수정")

        logger.info(f"   폐지/미등록 수정 완료: {fixed_count}개 코드, 미해결: {len(unresolved_records)}개")
        return fixed_count, fixed_records, unresolved_records

    # ------------------------------------------------------------------
    # DB 조회 및 검증 헬퍼 (기존 로직 유지)
    # ------------------------------------------------------------------
    def _load_db_categories(self, table: str) -> pd.DataFrame:
        """DB에서 카테고리코드별 고유 조합을 추출."""
        query = f"""
            SELECT
                왓섭_카테고리코드,
                왓섭_대분류_카테고리명,
                왓섭_중분류_카테고리명,
                왓섭_소분류_카테고리명,
                왓섭_세분류_카테고리명,
                왓섭_세세분류_카테고리명,
                COUNT(*) AS 건수
            FROM {table}
            WHERE 왓섭_카테고리코드 IS NOT NULL
              AND 왓섭_카테고리코드 != ''
            GROUP BY 왓섭_카테고리코드,
                     왓섭_대분류_카테고리명, 왓섭_중분류_카테고리명,
                     왓섭_소분류_카테고리명, 왓섭_세분류_카테고리명,
                     왓섭_세세분류_카테고리명
        """
        df = self.db.execute(query)
        total = df['건수'].sum()
        logger.info(f"   DB 카테고리 조합: {len(df):,}건 (총 {total:,}행)")
        return df

    def _check_unregistered(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """DB에는 있지만 CSV 마스터에 없는 코드."""
        logger.info("[검증 1] 미등록 코드 확인...")

        db_codes = set(db_df["왓섭_카테고리코드"].unique())
        master_codes = set(self.master.index)
        unregistered_codes = db_codes - master_codes

        if not unregistered_codes:
            logger.info("   미등록 코드 없음")
            return pd.DataFrame()

        result = db_df[db_df["왓섭_카테고리코드"].isin(unregistered_codes)].copy()
        result = result.sort_values("건수", ascending=False)
        total_rows = result["건수"].sum()

        logger.warning(f"   미등록 코드: {len(unregistered_codes)}개 ({total_rows:,}행 영향)")
        for _, row in result.head(10).iterrows():
            logger.info(f"      {row['왓섭_카테고리코드']} | "
                        f"{row['왓섭_대분류_카테고리명']}>{row['왓섭_중분류_카테고리명']} | "
                        f"{row['건수']:,}건")
        if len(result) > 10:
            logger.info(f"      ... 외 {len(result) - 10}건")

        return result

    def _check_deprecated(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """DB에 있는 코드 중 CSV에서 사용여부=N인 것."""
        logger.info("[검증 2] 폐지 코드 확인 (사용여부=N)...")

        deprecated_codes = set(
            self.master[self.master["사용여부"] == "N"].index
        )
        db_codes = set(db_df["왓섭_카테고리코드"].unique())
        found = db_codes & deprecated_codes

        if not found:
            logger.info("   폐지 코드 없음")
            return pd.DataFrame()

        result = db_df[db_df["왓섭_카테고리코드"].isin(found)].copy()
        result = result.sort_values("건수", ascending=False)
        total_rows = result["건수"].sum()

        # CSV의 변경사유 추가
        result["변경사유"] = result["왓섭_카테고리코드"].map(
            lambda c: self.master.loc[c, "변경사유"] if c in self.master.index else ""
        )

        logger.warning(f"   폐지 코드: {len(found)}개 ({total_rows:,}행 영향)")
        for _, row in result.head(10).iterrows():
            reason = row.get("변경사유", "")
            reason_str = f" ({reason})" if reason else ""
            logger.info(f"      {row['왓섭_카테고리코드']} | "
                        f"{row['왓섭_대분류_카테고리명']}>{row['왓섭_중분류_카테고리명']} | "
                        f"{row['건수']:,}건{reason_str}")
        if len(result) > 10:
            logger.info(f"      ... 외 {len(result) - 10}건")

        return result

    def _check_mismatched(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """코드는 매칭되지만 카테고리명이 다른 건."""
        logger.info("[검증 3] 카테고리명 불일치 확인...")

        results = []

        for _, row in db_df.iterrows():
            code = row["왓섭_카테고리코드"]
            if code not in self.master.index:
                continue  # 미등록은 검증1에서 처리

            master_row = self.master.loc[code]
            # 사용여부=N은 검증2에서 처리, 여기선 Y만
            if master_row["사용여부"] != "Y":
                continue

            for csv_col, db_col in _LEVEL_MAP.items():
                master_val = str(master_row[csv_col]).strip()
                db_val = str(row[db_col]).strip() if pd.notna(row[db_col]) else ""

                # 둘 다 비어있으면 일치
                if not master_val and not db_val:
                    continue
                if master_val == "nan":
                    master_val = ""
                if db_val == "None":
                    db_val = ""
                if not master_val and not db_val:
                    continue

                if master_val != db_val:
                    results.append({
                        "왓섭_카테고리코드": code,
                        "단계": csv_col.replace("_이름", ""),
                        "DB값": db_val,
                        "마스터값": master_val,
                        "건수": row["건수"],
                    })

        if not results:
            logger.info("   카테고리명 불일치 없음")
            return pd.DataFrame()

        result_df = pd.DataFrame(results)
        result_df = result_df.sort_values("건수", ascending=False)

        # 고유 코드 수
        unique_codes = result_df["왓섭_카테고리코드"].nunique()
        total_rows = db_df[
            db_df["왓섭_카테고리코드"].isin(result_df["왓섭_카테고리코드"])
        ]["건수"].sum()

        logger.warning(f"   카테고리명 불일치: {len(result_df)}건 "
                       f"({unique_codes}개 코드, {total_rows:,}행 영향)")
        for _, row in result_df.head(10).iterrows():
            logger.info(f"      {row['왓섭_카테고리코드']} | {row['단계']} | "
                        f"DB: '{row['DB값']}' → 마스터: '{row['마스터값']}' | "
                        f"{row['건수']:,}건")
        if len(result_df) > 10:
            logger.info(f"      ... 외 {len(result_df) - 10}건")

        return result_df

    # ------------------------------------------------------------------
    # 리포트 저장
    # ------------------------------------------------------------------
    def _save_report(self, unregistered: pd.DataFrame,
                     deprecated: pd.DataFrame,
                     mismatched: pd.DataFrame,
                     output_dir: str,
                     fixed_records: list = None,
                     unresolved_records: list = None) -> str:
        """검증 결과를 Excel 리포트로 저장."""
        has_issues = len(unregistered) > 0 or len(deprecated) > 0 or len(mismatched) > 0
        has_fixes = (fixed_records and len(fixed_records) > 0)
        has_unresolved = (unresolved_records and len(unresolved_records) > 0)

        if not has_issues and not has_fixes and not has_unresolved:
            return None

        Path(output_dir).mkdir(parents=True, exist_ok=True)
        report_path = str(Path(output_dir) / "카테고리코드_검증_리포트.xlsx")

        with pd.ExcelWriter(report_path, engine="openpyxl") as writer:
            if len(unregistered) > 0:
                unregistered.to_excel(writer, sheet_name="미등록코드", index=False)
            if len(deprecated) > 0:
                deprecated.to_excel(writer, sheet_name="폐지코드", index=False)
            if len(mismatched) > 0:
                mismatched.to_excel(writer, sheet_name="카테고리명불일치", index=False)
            if has_fixes:
                pd.DataFrame(fixed_records).to_excel(
                    writer, sheet_name="수정완료", index=False
                )
            if has_unresolved:
                pd.DataFrame(unresolved_records).to_excel(
                    writer, sheet_name="미해결", index=False
                )

        return report_path
