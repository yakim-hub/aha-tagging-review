"""
카테고리코드 검증 모듈
=====================
왓섭 카테고리 마스터 CSV와 DB 테이블의 카테고리 데이터를 대조하여
정합성 문제를 리포트. DB 데이터는 수정하지 않음.

검증 항목:
1. 미등록 코드: DB에는 있지만 CSV 마스터에 없는 카테고리코드
2. 폐지 코드: DB에 있는 카테고리코드가 CSV에서 사용여부=N
3. 카테고리명 불일치: 코드는 매칭되지만 카테고리명(대/중/소/세/세세)이 다른 건

사용법:
    from max_byte.category_validator import CategoryValidator

    validator = CategoryValidator(db, "ws_categories_20260223.csv")
    result = validator.validate("merchant_store.kb_왓섭_공통정보_2월전달용")
"""

import time
from pathlib import Path

import pandas as pd


# CSV → DB 컬럼 매핑
_LEVEL_MAP = {
    "대분류_이름": "왓섭_대분류_카테고리명",
    "중분류_이름": "왓섭_중분류_카테고리명",
    "소분류_이름": "왓섭_소분류_카테고리명",
    "세분류_이름": "왓섭_세분류_카테고리명",
    "세세분류_이름": "왓섭_세세분류_카테고리명",
}


class CategoryValidator:
    """카테고리코드 정합성 검증기. DB는 읽기 전용."""

    def __init__(self, db, csv_path: str):
        self.db = db
        self.master = self._load_master(csv_path)

    def _load_master(self, csv_path: str) -> pd.DataFrame:
        """CSV 마스터를 로드하여 코드 기준 dict-like 구조로 준비."""
        df = pd.read_csv(csv_path, dtype=str)
        df = df.fillna("")
        print(f"   카테고리 마스터 로드: {len(df):,}건 "
              f"(Y={len(df[df['사용여부'] == 'Y']):,} / N={len(df[df['사용여부'] == 'N']):,})")
        return df.set_index("왓섭_카테고리코드")

    def validate(self, table: str, output_dir: str = "reports") -> dict:
        """카테고리코드 검증 실행.

        Args:
            table: 대상 테이블명 (schema.table)
            output_dir: 리포트 저장 디렉토리

        Returns:
            {"unregistered": int, "deprecated": int, "mismatched": int}
        """
        print(f"\n{'='*65}")
        print(f"🔍 카테고리코드 검증 시작")
        print(f"   테이블: {table}")
        print(f"{'='*65}")

        start = time.time()

        # DB에서 카테고리코드별 고유 조합 추출
        db_categories = self._load_db_categories(table)

        if db_categories.empty:
            print("   ⚠️ 카테고리코드가 있는 행이 없습니다.")
            return {"unregistered": 0, "deprecated": 0, "mismatched": 0}

        # 검증 실행
        unregistered = self._check_unregistered(db_categories)
        deprecated = self._check_deprecated(db_categories)
        mismatched = self._check_mismatched(db_categories)

        elapsed = time.time() - start

        # 리포트 저장
        report_path = None
        if len(unregistered) > 0 or len(deprecated) > 0 or len(mismatched) > 0:
            report_path = self._save_report(
                unregistered, deprecated, mismatched, output_dir
            )

        # 결과 요약
        print(f"\n{'─'*65}")
        print(f"📊 검증 결과 요약")
        print(f"   미등록 코드: {len(unregistered):,}건")
        print(f"   폐지 코드 (사용여부=N): {len(deprecated):,}건")
        print(f"   카테고리명 불일치: {len(mismatched):,}건")
        if report_path:
            print(f"   📄 리포트: {report_path}")
        else:
            print(f"   ✅ 이상 없음")
        print(f"   소요: {elapsed:.2f}s")
        print(f"{'='*65}")

        return {
            "unregistered": len(unregistered),
            "deprecated": len(deprecated),
            "mismatched": len(mismatched),
        }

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
        print(f"   DB 카테고리 조합: {len(df):,}건 (총 {total:,}행)")
        return df

    def _check_unregistered(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """DB에는 있지만 CSV 마스터에 없는 코드."""
        print("\n[검증 1] 미등록 코드 확인...")

        db_codes = set(db_df["왓섭_카테고리코드"].unique())
        master_codes = set(self.master.index)
        unregistered_codes = db_codes - master_codes

        if not unregistered_codes:
            print("   ✅ 미등록 코드 없음")
            return pd.DataFrame()

        result = db_df[db_df["왓섭_카테고리코드"].isin(unregistered_codes)].copy()
        result = result.sort_values("건수", ascending=False)
        total_rows = result["건수"].sum()

        print(f"   ⚠️ 미등록 코드: {len(unregistered_codes)}개 ({total_rows:,}행 영향)")
        for _, row in result.head(10).iterrows():
            print(f"      {row['왓섭_카테고리코드']} | "
                  f"{row['왓섭_대분류_카테고리명']}>{row['왓섭_중분류_카테고리명']} | "
                  f"{row['건수']:,}건")
        if len(result) > 10:
            print(f"      ... 외 {len(result) - 10}건")

        return result

    def _check_deprecated(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """DB에 있는 코드 중 CSV에서 사용여부=N인 것."""
        print("\n[검증 2] 폐지 코드 확인 (사용여부=N)...")

        deprecated_codes = set(
            self.master[self.master["사용여부"] == "N"].index
        )
        db_codes = set(db_df["왓섭_카테고리코드"].unique())
        found = db_codes & deprecated_codes

        if not found:
            print("   ✅ 폐지 코드 없음")
            return pd.DataFrame()

        result = db_df[db_df["왓섭_카테고리코드"].isin(found)].copy()
        result = result.sort_values("건수", ascending=False)
        total_rows = result["건수"].sum()

        # CSV의 변경사유 추가
        result["변경사유"] = result["왓섭_카테고리코드"].map(
            lambda c: self.master.loc[c, "변경사유"] if c in self.master.index else ""
        )

        print(f"   ⚠️ 폐지 코드: {len(found)}개 ({total_rows:,}행 영향)")
        for _, row in result.head(10).iterrows():
            reason = row.get("변경사유", "")
            reason_str = f" ({reason})" if reason else ""
            print(f"      {row['왓섭_카테고리코드']} | "
                  f"{row['왓섭_대분류_카테고리명']}>{row['왓섭_중분류_카테고리명']} | "
                  f"{row['건수']:,}건{reason_str}")
        if len(result) > 10:
            print(f"      ... 외 {len(result) - 10}건")

        return result

    def _check_mismatched(self, db_df: pd.DataFrame) -> pd.DataFrame:
        """코드는 매칭되지만 카테고리명이 다른 건."""
        print("\n[검증 3] 카테고리명 불일치 확인...")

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
            print("   ✅ 카테고리명 불일치 없음")
            return pd.DataFrame()

        result_df = pd.DataFrame(results)
        result_df = result_df.sort_values("건수", ascending=False)

        # 고유 코드 수
        unique_codes = result_df["왓섭_카테고리코드"].nunique()
        total_rows = db_df[
            db_df["왓섭_카테고리코드"].isin(result_df["왓섭_카테고리코드"])
        ]["건수"].sum()

        print(f"   ⚠️ 카테고리명 불일치: {len(result_df)}건 "
              f"({unique_codes}개 코드, {total_rows:,}행 영향)")
        for _, row in result_df.head(10).iterrows():
            print(f"      {row['왓섭_카테고리코드']} | {row['단계']} | "
                  f"DB: '{row['DB값']}' → 마스터: '{row['마스터값']}' | "
                  f"{row['건수']:,}건")
        if len(result_df) > 10:
            print(f"      ... 외 {len(result_df) - 10}건")

        return result_df

    def _save_report(self, unregistered: pd.DataFrame,
                     deprecated: pd.DataFrame,
                     mismatched: pd.DataFrame,
                     output_dir: str) -> str:
        """검증 결과를 Excel 리포트로 저장."""
        Path(output_dir).mkdir(parents=True, exist_ok=True)
        report_path = str(Path(output_dir) / "카테고리코드_검증_리포트.xlsx")

        with pd.ExcelWriter(report_path, engine="openpyxl") as writer:
            if len(unregistered) > 0:
                unregistered.to_excel(writer, sheet_name="미등록코드", index=False)
            if len(deprecated) > 0:
                deprecated.to_excel(writer, sheet_name="폐지코드", index=False)
            if len(mismatched) > 0:
                mismatched.to_excel(writer, sheet_name="카테고리명불일치", index=False)

        return report_path
