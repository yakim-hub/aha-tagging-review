"""
매핑 Dry-Run 테스트 도구
========================
매핑 엑셀 수정 후 매핑률 100% 달성 여부를 빠르게 확인하는 도구.

merchant_stage의 고정 테이블에서 가맹점 데이터를 로드하고
수정된 룰로 매핑을 시뮬레이션합니다.
DB UPDATE는 수행하지 않습니다 (read-only).

사용법:
    # 인자 없이 실행 (자동 탐지)
    python mapping_test.py

    # 샘플 모드 (빠른 테스트)
    python mapping_test.py --mode sample
"""

import argparse
import json
import logging
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import text
from tqdm import tqdm

# 프로젝트 루트 (mapping-test/ 의 상위 디렉토리)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from db_utils import NcpDB
from helpers import import_korean_module, parse_table_ref
from schemas import DB, TableNames

# 로깅 설정 — DEBUG는 개발자용 (--verbose), 사용자에게는 print()로 안내
_verbose = '--verbose' in sys.argv
logging.basicConfig(
    level=logging.DEBUG if _verbose else logging.WARNING,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# worker 모듈 동적 import (한글 파일명)
_WORKER_PATH = SRC_DIR / "kb_new_marketing" / "kb_mapping_worker.py"

# 캐시 디렉토리
CACHE_DIR = PROJECT_ROOT / ".cache"

# stage 테이블 패턴
STAGE_DB = DB.STAGE
STAGE_TABLE_PREFIX = f"{TableNames.MAPPING_TEST_PREFIX}_"

# 매핑 시트 후보 (원본 엑셀 판별용)
_MAPPING_SHEET_CANDIDATES = ('카테고리매핑_취합본_수정', '카테고리매핑_취합본')

# 룰 파일 자동 탐지 디렉토리
INPUT_DIR = PROJECT_ROOT / "input"


def _find_latest_rule_file() -> Path | None:
    """input/ 디렉토리에서 최신 매핑 룰 엑셀을 자동 탐지.

    'KB 마케팅신업종' 이 포함된 .xlsx 파일 중
    _converted, ~$ (임시파일)을 제외한 최신 파일을 반환합니다.
    """
    if not INPUT_DIR.exists():
        return None
    candidates = [
        f for f in INPUT_DIR.iterdir()
        if f.suffix == '.xlsx'
        and 'KB 마케팅신업종' in f.name
        and '_converted' not in f.name
        and not f.name.startswith('~$')
    ]
    if not candidates:
        return None
    # mtime 최신순
    candidates.sort(key=lambda f: f.stat().st_mtime, reverse=True)
    return candidates[0]


def _get_worker():
    """worker 모듈을 동적 import하여 반환."""
    return import_korean_module(_WORKER_PATH)


def _needs_conversion(path: Path) -> bool:
    """원본 매핑 엑셀인지 판별 (변환 필요 여부)."""
    if path.suffix.lower() != '.xlsx':
        return False
    xls = pd.ExcelFile(path)
    if '마케팅신업종룰' in xls.sheet_names:
        return False
    return any(name in xls.sheet_names for name in _MAPPING_SHEET_CANDIDATES)


def load_rules_without_db(rule_filepath):
    """엑셀/CSV에서 룰을 로드하고 전처리/인덱싱 (DB 저장 없이).

    Args:
        rule_filepath: 룰 파일 경로 (원본 엑셀이면 자동 변환)

    Returns:
        (common_rules, category_rules) 튜플
    """
    worker = _get_worker()
    filepath = Path(rule_filepath)

    # 원본 매핑 엑셀이면 자동 변환
    if _needs_conversion(filepath):
        print(f"      원본 매핑 엑셀을 처리 가능한 형식으로 변환하고 있습니다...")
        from kb_new_marketing.rule_converter import convert
        rule_filepath = convert(str(filepath))
        filepath = Path(rule_filepath)
        print(f"      변환 완료!")

    # 파일 읽기
    print(f"      엑셀 파일: {filepath.name}")
    suffix = filepath.suffix.lower()
    if suffix == '.csv':
        df_rules = pd.read_csv(filepath)
    else:
        df_rules = pd.read_excel(filepath)
    print(f"      매핑 룰 {len(df_rules):,}개를 읽었습니다.")

    # 전처리 + 인덱싱
    rules_list = df_rules.to_dict('records')
    processed_rules = worker.preprocess_rules(rules_list)
    common_rules, category_rules = worker.build_rule_index(processed_rules)
    print(f"      룰 준비 완료! (카테고리별 {len(category_rules):,}개 + 공통 {len(common_rules):,}개)")

    return common_rules, category_rules


def _get_cache_path(common_table):
    """캐시 파일 경로 반환."""
    return CACHE_DIR / f"merchants_{common_table}.parquet"


def _get_meta_path(common_table):
    """캐시 메타 파일 경로 반환."""
    return CACHE_DIR / f"merchants_{common_table}.meta.json"


def _find_latest_stage_table(dest_db=STAGE_DB):
    """merchant_stage에서 가장 최신 매핑 테스트 테이블을 자동 탐지.

    Returns:
        최신 테이블명 (예: '마케팅신업종_매핑_테스트_테이블_20260227') 또는 None
    """
    try:
        with NcpDB() as db:
            df = db.select(
                f"SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES "
                f"WHERE TABLE_SCHEMA = '{dest_db}' "
                f"AND TABLE_NAME LIKE '{STAGE_TABLE_PREFIX}%' "
                f"ORDER BY TABLE_NAME DESC LIMIT 1"
            )
        if df.empty:
            return None
        return df['TABLE_NAME'].iloc[0]
    except Exception as e:
        logger.debug(f"stage 테이블 조회 실패: {e}")
        return None


def _get_cached_table_name():
    """현재 캐시의 테이블명을 메타 파일에서 조회.

    Returns:
        캐시된 테이블명 또는 None
    """
    if not CACHE_DIR.exists():
        return None
    metas = sorted(CACHE_DIR.glob("merchants_*.meta.json"),
                   key=lambda p: p.stat().st_mtime, reverse=True)
    if not metas:
        return None
    meta = json.loads(metas[0].read_text())
    return meta.get('table_name')


def load_merchants_from_db(common_table, dest_db=DB.STAGE, save_cache=True):
    """DB에서 가맹점 데이터를 로드하고 선택적으로 캐시에 저장.

    Args:
        common_table: 테이블명 (스키마 제외)
        dest_db: 대상 DB 스키마
        save_cache: 캐시 저장 여부

    Returns:
        가맹점 DataFrame
    """
    target_table = f"{dest_db}.{common_table}"
    _schema, _tbl = parse_table_ref(target_table)

    with NcpDB() as db:
        # 컬럼 자동 판별
        with db.engine.connect() as conn:
            df_cols = pd.read_sql(text(
                f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_SCHEMA = '{_schema}' "
                f"AND TABLE_NAME = '{_tbl}'"
            ), conn)
        existing_cols = set(df_cols['COLUMN_NAME'].tolist())

        if '왓섭_가맹점명' in existing_cols:
            name_select = '왓섭_가맹점명'
        elif '가맹점명' in existing_cols:
            name_select = '가맹점명'
        else:
            raise ValueError("가맹점명 컬럼 없음 (왓섭_가맹점명 또는 가맹점명)")

        # stage 테이블은 생성 시점에 왓섭_대분류 IS NOT NULL 로 필터링 완료
        query = f"""
            SELECT
                가맹점번호, {name_select}, 가맹점업종코드, 왓섭_카테고리코드,
                왓섭_대분류_카테고리명, 왓섭_중분류_카테고리명,
                왓섭_소분류_카테고리명, 왓섭_세분류_카테고리명, 왓섭_세세분류_카테고리명,
                마케팅신업종대분류구분명, 마케팅신업종중분류구분명,
                마케팅신업종세분류구분명, 마케팅신업종세세분류구분명,
                마케팅신업종세세분류구분코드
            FROM {target_table}
        """

        with db.engine.connect() as conn:
            df_merchants = pd.read_sql(query, conn)

        # 원본(store) 전체 건수 조회 — 제외 건수 표시용
        original_count = None
        try:
            comment_query = text(
                f"SELECT TABLE_COMMENT FROM INFORMATION_SCHEMA.TABLES "
                f"WHERE TABLE_SCHEMA = '{_schema}' AND TABLE_NAME = '{_tbl}'"
            )
            with db.engine.connect() as conn:
                comment_row = pd.read_sql(comment_query, conn)
            if not comment_row.empty:
                comment = comment_row['TABLE_COMMENT'].iloc[0] or ''
                # 코멘트에서 원본 테이블명 추출: "원본: merchant_stage.xxx"
                m = re.search(r'원본:\s*(\S+)', comment)
                if m:
                    src_table = m.group(1)
                    with db.engine.connect() as conn:
                        cnt_df = pd.read_sql(text(f"SELECT COUNT(*) AS cnt FROM {src_table}"), conn)
                    original_count = int(cnt_df['cnt'].iloc[0])
        except Exception:
            logger.debug("원본 테이블 건수 조회 실패 (무시)", exc_info=True)

    print(f"      DB에서 가맹점 데이터를 새로 불러왔습니다. ({len(df_merchants):,}건)")
    df_merchants.attrs['original_count'] = original_count

    # 캐시 저장
    if save_cache:
        CACHE_DIR.mkdir(exist_ok=True)
        cache_file = _get_cache_path(common_table)
        meta_file = _get_meta_path(common_table)

        df_merchants.to_parquet(cache_file, index=False)
        meta = {
            "created_at": datetime.now().isoformat(timespec='seconds'),
            "table_name": common_table,
            "row_count": len(df_merchants),
            "original_count": original_count,
            "schema": dest_db,
        }
        meta_file.write_text(json.dumps(meta, ensure_ascii=False, indent=2))
        logger.debug(f"캐시 저장: {cache_file.name} ({len(df_merchants):,}건)")

    return df_merchants


def load_merchants_from_cache(common_table=None, dest_db=STAGE_DB):
    """캐시에서 가맹점 데이터를 로드.

    stage에서 최신 테이블 timestamp를 조회하고, 캐시의 테이블명과 비교하여
    변경이 감지되면 자동으로 DB에서 새로 다운로드합니다.

    Args:
        common_table: 테이블명 (None이면 가장 최근 캐시 사용)
        dest_db: stage DB 스키마

    Returns:
        가맹점 DataFrame
    """
    # ── stage 최신 테이블 자동 탐지 ──
    latest_stage = _find_latest_stage_table(dest_db)
    cached_table = _get_cached_table_name()

    if latest_stage and cached_table and latest_stage != cached_table:
        print(f"      개발자가 새 데이터를 준비했습니다! DB에서 다시 불러오는 중...")
        print(f"      (이전: {cached_table} → 최신: {latest_stage})")
        return load_merchants_from_db(latest_stage, dest_db, save_cache=True)

    if common_table:
        cache_file = _get_cache_path(common_table)
        meta_file = _get_meta_path(common_table)
    else:
        # 가장 최근 캐시 찾기
        if not CACHE_DIR.exists():
            # 캐시 없으면 stage에서 자동 로드 시도
            if latest_stage:
                print(f"      첫 실행입니다. DB에서 가맹점 데이터를 다운로드합니다... (3~5분 소요)")
                return load_merchants_from_db(latest_stage, dest_db, save_cache=True)
            raise FileNotFoundError("가맹점 데이터가 없습니다. 개발자에게 테스트 데이터 준비를 요청하세요.")
        parquets = sorted(CACHE_DIR.glob("merchants_*.parquet"), key=lambda p: p.stat().st_mtime, reverse=True)
        if not parquets:
            if latest_stage:
                print(f"      첫 실행입니다. DB에서 가맹점 데이터를 다운로드합니다... (3~5분 소요)")
                return load_merchants_from_db(latest_stage, dest_db, save_cache=True)
            raise FileNotFoundError("가맹점 데이터가 없습니다. 개발자에게 테스트 데이터 준비를 요청하세요.")
        cache_file = parquets[0]
        meta_file = cache_file.with_suffix('.meta.json')

    if not cache_file.exists():
        if latest_stage:
            print(f"      DB에서 가맹점 데이터를 불러오는 중...")
            return load_merchants_from_db(latest_stage, dest_db, save_cache=True)
        raise FileNotFoundError("가맹점 데이터가 없습니다. 개발자에게 테스트 데이터 준비를 요청하세요.")

    # 메타 정보 표시
    if meta_file.exists():
        meta = json.loads(meta_file.read_text())
        created = meta.get('created_at', '알 수 없음')
        # ISO 형식 → 읽기 좋은 형식
        try:
            dt_obj = datetime.fromisoformat(created)
            created = dt_obj.strftime('%Y년 %m월 %d일 %H:%M')
        except (ValueError, TypeError):
            pass
        print(f"      저장된 데이터를 사용합니다. (가맹점 {meta['row_count']:,}건, 저장일: {created})")
    else:
        logger.debug(f"캐시 사용: {cache_file.name}")

    df = pd.read_parquet(cache_file)

    # 메타에서 original_count를 DataFrame에 첨부 (결과 표시용)
    if meta_file.exists():
        meta = json.loads(meta_file.read_text())
        df.attrs['original_count'] = meta.get('original_count')

    return df


def run_mapping_test(
    rule_filepath,
    common_table=None,
    dest_db=DB.STAGE,
    mode="full",
    sample_per_category=10,
    use_cache=False,
    num_workers=8,
    chunk_size=10000,
    generate_report=True,
):
    """매핑 Dry-Run 테스트 실행.

    Args:
        rule_filepath: 수정된 룰 엑셀 파일 경로
        common_table: 부가정보 테이블명
        dest_db: 대상 DB 스키마
        mode: 테스트 모드 ("full" / "sample" / "unmatched-only")
        sample_per_category: sample 모드에서 카테고리당 샘플 수
        use_cache: 캐시된 가맹점 데이터 사용 여부
        num_workers: 멀티프로세싱 워커 수
        chunk_size: 청크 크기
        generate_report: 리포트 생성 여부

    Returns:
        dict: 매핑 테스트 결과
    """
    worker = _get_worker()
    start_time = time.time()

    # ── 1. 룰 로드 ──
    print()
    print("=" * 60)
    print("  매핑 테스트를 시작합니다")
    print("=" * 60)
    print()
    print(f"  [1/3] 매핑 룰 파일을 읽고 있습니다...")
    common_rules, category_rules = load_rules_without_db(rule_filepath)

    # ── 2. 가맹점 데이터 로드 ──
    print()
    print(f"  [2/3] 가맹점 데이터를 준비하고 있습니다...")

    if use_cache:
        df_merchants = load_merchants_from_cache(common_table, dest_db)
    else:
        if not common_table:
            raise ValueError("--common-table 또는 --use-cache 중 하나는 필수입니다.")
        df_merchants = load_merchants_from_db(common_table, dest_db)

    total_merchants = len(df_merchants)
    original_count = df_merchants.attrs.get('original_count')
    if original_count and original_count > total_merchants:
        excluded = original_count - total_merchants
        print(f"      (참고) 원본 데이터 {original_count:,}건 중 폐업/미분류 {excluded:,}건은 테스트에서 제외됩니다.")
    print(f"      테스트 대상: {total_merchants:,}건")

    # ── 3. 모드별 데이터 필터링 ──
    if mode == "sample":
        cat_cols = ['왓섭_대분류_카테고리명', '왓섭_중분류_카테고리명',
                    '왓섭_소분류_카테고리명', '왓섭_세분류_카테고리명',
                    '왓섭_세세분류_카테고리명']
        # 카테고리별 원본 크기 기록 (가중 매핑률 계산용)
        original_sizes = df_merchants.groupby(cat_cols, dropna=False).size()
        sampled = df_merchants.groupby(cat_cols, dropna=False).apply(
            lambda x: x.sample(min(len(x), sample_per_category), random_state=42)
        ).reset_index(drop=True)
        logger.debug(f"샘플링: {total_merchants:,}건 → {len(sampled):,}건 "
                     f"(카테고리 {len(original_sizes):,}개, 각 {sample_per_category}건)")
        df_test = sampled
    elif mode == "unmatched-only":
        # 기존 매핑 값이 NULL인 건만 필터링
        mask = df_merchants['마케팅신업종대분류구분명'].isna()
        df_test = df_merchants[mask].copy()
        logger.debug(f"미매칭건 필터링: {total_merchants:,}건 → {len(df_test):,}건")
        if df_test.empty:
            result = {
                'rule_file': str(rule_filepath),
                'mode': mode,
                'total': total_merchants,
                'test_target': 0,
                'rule_matched': 0,
                'unmatched': 0,
                'mapping_rate': 100.0,
                'elapsed': time.time() - start_time,
                'report_path': None,
            }
            print_test_summary(result)
            return result
    else:  # full
        df_test = df_merchants

    test_count = len(df_test)

    # ── 4. 매핑 시뮬레이션 ──
    print()
    print(f"  [3/3] 매핑 룰을 가맹점에 적용하고 있습니다... ({test_count:,}건)")
    print(f"        잠시 기다려 주세요. 아래 진행률 바가 100%가 되면 완료됩니다.")
    print()
    logger.debug(f"워커 {num_workers}개, 청크 {chunk_size:,}건")

    # worker는 '가맹점명' 키를 기대하므로, '왓섭_가맹점명' → '가맹점명' 변환
    if '왓섭_가맹점명' in df_test.columns:
        df_test = df_test.rename(columns={'왓섭_가맹점명': '가맹점명'})

    all_mappings = []
    num_chunks = (test_count + chunk_size - 1) // chunk_size

    # 청크 단위로 dict 변환 + 매핑 (전체를 한번에 to_dict 하면 메모리/시간 낭비)
    for i in tqdm(range(num_chunks), desc="매핑 진행률"):
        start = i * chunk_size
        end = min(start + chunk_size, test_count)
        chunk_records = df_test.iloc[start:end].to_dict('records')
        chunk_data = (chunk_records, common_rules, category_rules)
        all_mappings.extend(worker.apply_rules_optimized(chunk_data))

    rule_matched = len(all_mappings)
    unmatched_count = test_count - rule_matched

    # 테스트에서는 폴백 미적용 — 룰 매칭만으로 매핑률 산출
    # (폴백이 미매칭을 메우면 작업자가 룰 부족을 인지 못함)
    mapping_rate = (rule_matched / test_count * 100) if test_count > 0 else 100.0

    elapsed = time.time() - start_time

    # ── 5. 미매칭 분석 + 리포트 생성 ──
    report_path = None
    unmatched_df = None
    cat_cols = ['왓섭_대분류_카테고리명', '왓섭_중분류_카테고리명',
                '왓섭_소분류_카테고리명', '왓섭_세분류_카테고리명',
                '왓섭_세세분류_카테고리명']

    if unmatched_count > 0:
        matched_pks = {m['가맹점번호'] for m in all_mappings}
        unmatched_df = df_test[~df_test['가맹점번호'].isin(matched_pks)]

        # ── 5-a. 미매칭 카테고리 요약 (콘솔 출력) ──
        print()
        print()
        _print_unmatched_summary(unmatched_df, cat_cols, unmatched_count)

    if generate_report and unmatched_count > 0 and unmatched_df is not None:
        # ── 5-b. 상세 리포트 생성 ──
        print()
        print(f"  상세 리포트를 만들고 있습니다...")

        # 카테고리별 대표 샘플만 추출 (진단 + 리포트용)
        # 전체를 넘기면 openpyxl 셀 쓰기에서 수십분 소요
        sample_df = unmatched_df.groupby(cat_cols, dropna=False).head(3)

        diagnostics = worker._diagnose_batch(
            sample_df.to_dict('records'),
            common_rules, category_rules, '미매칭')

        timestamp = datetime.now().strftime('%Y%m%d_%H%M')
        report_path = PROJECT_ROOT / 'reports' / f'매핑_테스트_리포트_{timestamp}.xlsx'
        report_path.parent.mkdir(parents=True, exist_ok=True)

        # 리포트에는 카테고리별 요약 + 샘플 목록만 전달
        # (unmatched_df 전체를 넘기면 시트2 생성에서 수십분 소요)
        worker._generate_mapping_request_report(
            [],
            sample_df,
            diagnostics=diagnostics,
        )
        default_report = PROJECT_ROOT / 'reports' / '마케팅신업종_매핑_요청_리포트.xlsx'
        if default_report.exists():
            import shutil
            shutil.copy2(default_report, report_path)
            logger.debug(f"테스트 리포트 저장: {report_path}")

    result = {
        'rule_file': str(rule_filepath),
        'mode': mode,
        'total': total_merchants,
        'test_target': test_count,
        'rule_matched': rule_matched,
        'unmatched': unmatched_count,
        'mapping_rate': mapping_rate,
        'elapsed': elapsed,
        'report_path': str(report_path) if report_path else None,
    }

    print_test_summary(result)
    return result


def _print_unmatched_summary(unmatched_df, cat_cols, total_unmatched,
                             max_rows=20):
    """미매칭 카테고리 요약을 콘솔에 출력."""
    W = 60

    # 카테고리별 미매칭 건수 집계
    cat_counts = (
        unmatched_df
        .groupby(cat_cols, dropna=False)
        .size()
        .reset_index(name='미매칭건수')
        .sort_values('미매칭건수', ascending=False)
    )
    total_categories = len(cat_counts)

    print("=" * W)
    print(f"  미매칭 카테고리 요약 ({total_unmatched:,}건, {total_categories}개 카테고리)")
    print("=" * W)
    print()

    # 카테고리 경로 조합 + 건수 출력
    display = cat_counts.head(max_rows)
    for idx, (_, row) in enumerate(display.iterrows(), 1):
        # 5단계 카테고리 경로를 " > " 로 연결 (None/NaN 제거)
        parts = []
        for col in cat_cols:
            val = row[col]
            if pd.notna(val) and str(val).strip():
                parts.append(str(val).strip())

        category_path = " > ".join(parts) if parts else "(미분류)"
        count = int(row['미매칭건수'])
        pct = count / total_unmatched * 100

        print(f"  {idx:>3}. {category_path}")
        print(f"       {count:>8,}건 ({pct:.1f}%)")
        print()

    if total_categories > max_rows:
        remaining = total_categories - max_rows
        remaining_count = cat_counts.iloc[max_rows:]['미매칭건수'].sum()
        print(f"  ... 외 {remaining}개 카테고리 ({remaining_count:,}건)")
        print()

    print("-" * W)
    print(f"  위 카테고리에 해당하는 매핑 룰을 엑셀에서 추가/수정해 주세요.")
    print("=" * W)


def _format_elapsed(seconds: float) -> str:
    """소요 시간을 읽기 좋은 형식으로 변환."""
    m = int(seconds // 60)
    s = int(seconds % 60)
    if m > 0:
        return f"{m}분 {s}초"
    return f"{s}초"


def _mapping_rate_bar(rate: float, width: int = 30) -> str:
    """매핑률을 시각적 진행 바로 표현."""
    filled = int(width * rate / 100)
    bar = "█" * filled + "░" * (width - filled)
    return f"  [{bar}] {rate:.1f}%"


def print_test_summary(result):
    """테스트 결과를 콘솔에 보기 좋게 출력."""
    elapsed = result['elapsed']
    time_str = _format_elapsed(elapsed)

    total = result['test_target']
    matched = result['rule_matched']
    unmatched = result['unmatched']
    mapping_rate = result['mapping_rate']

    unmatched_pct = (unmatched / total * 100) if total > 0 else 0

    # 매핑률에 따른 상태 메시지 + 다음 행동 안내
    if mapping_rate >= 100.0:
        status_icon = ">>>"
        status_line = "매핑률 100% 달성! 수고하셨습니다!"
        next_action = "  개발자에게 매핑 엑셀 파일을 전달해 주세요."
    elif mapping_rate >= 99.0:
        status_icon = " ! "
        status_line = f"거의 완료! 미매칭 {unmatched:,}건만 해결하면 됩니다."
        next_action = "  reports/ 폴더의 리포트를 열어 미매칭 원인을 확인하세요."
    elif mapping_rate >= 95.0:
        status_icon = " ! "
        status_line = f"미매칭 {unmatched:,}건 ({unmatched_pct:.1f}%)을 해결해 주세요."
        next_action = "  reports/ 폴더의 리포트를 열어 미매칭 원인을 확인하세요."
    else:
        status_icon = " ! "
        status_line = f"미매칭 {unmatched:,}건 ({unmatched_pct:.1f}%)이 있습니다."
        next_action = "  reports/ 폴더의 리포트를 열어 미매칭 원인을 확인하세요."

    W = 60
    print()
    print()
    print("=" * W)
    print("  매핑 테스트 결과")
    print("=" * W)
    print()
    print(f"  사용한 룰 파일 : {Path(result['rule_file']).name}")
    print(f"  테스트 가맹점  : {total:,}건")
    print(f"  소요 시간      : {time_str}")
    print()
    print("-" * W)
    print(f"  매칭 성공      : {matched:>12,}건")
    if unmatched > 0:
        print(f"  미매칭         : {unmatched:>12,}건  ({unmatched_pct:.1f}%)")
    else:
        print(f"  미매칭         :            0건")
    print("-" * W)
    print()
    print(f"  매핑률")
    print(_mapping_rate_bar(mapping_rate))
    print()
    print("-" * W)
    print(f"  {status_icon} {status_line}")
    print()
    print(f"  [다음 단계]")
    print(next_action)

    if result.get('report_path'):
        report_name = Path(result['report_path']).name
        print()
        print(f"  [리포트 위치]")
        print(f"  reports/{report_name}")
        print(f"  리포트의 '해결가이드' 컬럼을 참고하여 엑셀을 수정한 뒤,")
        run_cmd = "test.bat" if sys.platform == "win32" else "./test.sh"
        print(f"  다시 {run_cmd} 를 실행해 주세요.")

    print()
    print("=" * W)
    print()


def main():
    parser = argparse.ArgumentParser(
        description="매핑 Dry-Run 테스트 (DB UPDATE 없이 매핑률 확인)",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
예시:
    # 인자 없이 실행 (룰 파일 자동 탐지, 캐시/DB 자동 판단)
    python mapping_test.py

    # 룰 파일 지정
    python mapping_test.py --rule-file "input/매핑문서.xlsx"

    # 샘플 모드 (빠른 테스트)
    python mapping_test.py --mode sample
        """,
    )

    parser.add_argument("--rule-file", default=None,
                        help="매핑 룰 엑셀 파일 경로 (미지정 시 input/ 에서 자동 탐지)")
    parser.add_argument("--common-table", default=None,
                        help="부가정보 테이블명 (미지정 시 자동 판단)")
    parser.add_argument("--mode", choices=["full", "sample", "unmatched-only"],
                        default="full",
                        help="테스트 모드 (기본: full)")
    parser.add_argument("--sample-size", type=int, default=10,
                        help="sample 모드에서 카테고리당 샘플 수 (기본: 10)")
    parser.add_argument("--use-cache", action="store_true",
                        help="캐시 강제 사용 (DB 미접속)")
    parser.add_argument("--no-report", action="store_true",
                        help="엑셀 리포트 생성 스킵")
    parser.add_argument("--workers", type=int, default=8,
                        help="멀티프로세싱 워커 수 (기본: 8)")
    parser.add_argument("--chunk-size", type=int, default=10000,
                        help="멀티프로세싱 청크 크기 (기본: 10000)")
    parser.add_argument("--dest-db", default=DB.STAGE,
                        help="대상 DB 스키마 (기본: merchant_stage)")
    parser.add_argument("--verbose", action="store_true",
                        help="상세 로그 출력 (개발자용)")

    args = parser.parse_args()

    # ── 룰 파일 자동 탐지 ──
    if args.rule_file is None:
        auto_rule = _find_latest_rule_file()
        if auto_rule is None:
            print("\n  input/ 폴더에 매핑 엑셀 파일이 없습니다.")
            print("  매핑 엑셀을 input/ 폴더에 넣고 다시 실행하세요.\n")
            sys.exit(1)
        args.rule_file = str(auto_rule)

    # ── 가맹점 데이터 소스 자동 판단 ──
    if not args.use_cache and not args.common_table:
        latest_stage = _find_latest_stage_table(args.dest_db)
        cached_table = _get_cached_table_name()

        if latest_stage and cached_table and latest_stage == cached_table:
            args.use_cache = True
        elif latest_stage:
            args.common_table = latest_stage
        elif cached_table:
            args.use_cache = True
        else:
            print("\n  DB 연결이 안 되고, 저장된 데이터도 없습니다.")
            print("  네트워크(VPN)를 확인하거나 개발자에게 문의하세요.\n")
            sys.exit(1)

    if args.mode == "unmatched-only" and args.use_cache:
        print("\n  unmatched-only 모드는 DB 연결이 필요합니다.")
        print("  네트워크(VPN)를 확인 후 다시 실행하세요.\n")
        sys.exit(1)

    try:
        run_mapping_test(
            rule_filepath=args.rule_file,
            common_table=args.common_table,
            dest_db=args.dest_db,
            mode=args.mode,
            sample_per_category=args.sample_size,
            use_cache=args.use_cache,
            num_workers=args.workers,
            chunk_size=args.chunk_size,
            generate_report=not args.no_report,
        )
    except Exception as e:
        print(f"\n  오류가 발생했습니다: {e}")
        print("  해결이 안 되면 개발자에게 위 오류 메시지를 전달해주세요.\n")
        logger.debug("상세 오류 정보", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
