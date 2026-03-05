# ============================================================
# KB 마케팅신업종 매칭 Worker
# ============================================================
# 이 파일은 KB 마케팅신업종 카테고리를 가맹점에 매핑하는 로직을 담당합니다.
# 노트북(KB마케팅신업종_매칭로직.ipynb)에서 import하여 사용합니다.
#
# ============================================================
# 📋 함수 실행 순서 (run_category_mapping 호출 시)
# ============================================================
#
# 1️⃣ run_category_mapping()           [메인 함수 - 전체 프로세스 조율]
#    │
#    ├── 2️⃣ load_and_process_rules()   [Step 1: 룰 파일 로드 및 인덱싱]
#    │       │
#    │       ├── 3️⃣ preprocess_rules()      [룰 전처리 - 키워드/업종코드 파싱]
#    │       │
#    │       └── 4️⃣ build_rule_index()      [룰 인덱싱 - 카테고리별 그룹화]
#    │
#    ├── [Step 2: 가맹점 데이터 로드]   (SQL 쿼리로 DB에서 조회, 기존값 포함)
#    │
#    ├── [Step 3: 멀티프로세싱 매핑]
#    │       │
#    │       └── 5️⃣ apply_rules_optimized()  [청크 단위 룰 매칭 - 병렬 처리]
#    │               │
#    │               └── 6️⃣ is_rule_match_fast()  [개별 룰 조건 검사]
#    │
#    ├── [Step 4: DB 업데이트]
#    │       │
#    │       └── 7️⃣ update_database_in_batches()  [임시테이블 + UPDATE JOIN]
#    │
#    ├── [Step 3.5: 미매칭 폴백 처리]
#    │       │
#    │       └── _apply_fallback_mappings()  [룰 미매칭 가맹점에 폴백 매핑 적용]
#    │
#    ├── [Step 5: 변경 내역 분석]
#    │       │
#    │       └── 8️⃣ analyze_changes()  [기존값 vs 신규값 비교, 변경건 추출]
#    │
#    └── [Step 6: 완료 및 결과 반환]
#
# ============================================================
# 📊 매칭 조건 (AND/OR 관계)
# ============================================================
#
# 전체 조건은 AND로 연결됩니다:
#   카테고리 일치 AND 포함업종코드 AND 제외업종코드 AND 포함키워드 AND 제외키워드
#
# 각 조건 내부는 OR로 동작합니다:
#   - 포함 업종코드: 코드1 OR 코드2 OR 코드3 (하나라도 일치하면 통과)
#   - 제외 업종코드: 코드1 OR 코드2 OR 코드3 (하나라도 일치하면 탈락)
#   - 포함 키워드: 키워드1 OR 키워드2 (하나라도 포함되면 통과)
#   - 제외 키워드: 키워드1 OR 키워드2 (하나라도 포함되면 탈락)
#
# ============================================================
# 📁 보조 함수
# ============================================================
#   - normalize_key_part()   : 카테고리 키 정규화 (None/빈문자열 처리)
#   - nan_to_none()          : NaN을 None으로 변환 (DB INSERT용)
#   - analyze_changes()      : 기존값과 신규값 비교하여 변경 내역 추출
#
# ============================================================
# 📤 반환값
# ============================================================
# run_category_mapping() 함수는 딕셔너리를 반환합니다:
#   {
#       'all_mappings': [...],      # 전체 매핑 결과 리스트
#       'changes': DataFrame,       # 변경된 건만 담은 DataFrame
#       'summary': {...}            # 변경 통계 요약
#   }
#
# ============================================================


# ============================================================
# 라이브러리 import
# ============================================================
# time: 실행 시간 측정용
import time
# logging: 로그 출력용 (진행 상황 표시)
import logging
# multiprocessing: 병렬처리용
# macOS는 spawn이 기본이지만, 한글 모듈명 pickle 이슈로 fork context 사용
import multiprocessing
from multiprocessing import cpu_count
# defaultdict: 기본값이 있는 딕셔너리 (카테고리별 룰 그룹핑용)
from collections import defaultdict

# pandas: 엑셀/데이터프레임 처리용
import pandas as pd
# sqlalchemy: DB 연결 및 SQL 실행용
from sqlalchemy import create_engine, text
# tqdm: 진행률 표시 바
from tqdm import tqdm

import sys
from pathlib import Path
# 프로젝트 루트(mart_v2)를 sys.path에 추가
_project_root = Path(__file__).resolve().parent.parent
if str(_project_root) not in sys.path:
    sys.path.insert(0, str(_project_root))

# 현재 디렉토리(kb_new_marketing)를 sys.path에 추가 (multiprocessing spawn 호환)
_current_dir = str(Path(__file__).resolve().parent)
if _current_dir not in sys.path:
    sys.path.insert(0, _current_dir)

from db_utils import NcpDB
from helpers import parse_table_ref


# ============================================================
# 로그 설정
# ============================================================
# 로그 레벨을 INFO로 설정하고, 시간-레벨-메시지 형식으로 출력
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
# 이 파일 전용 로거 생성
logger = logging.getLogger(__name__)


# ============================================================
# DB 접속 정보
# ============================================================
# NcpDB를 사용하여 .env에서 NCP DB 접속 정보를 로드합니다.
# 환경 변수: NCP_HOST, NCP_PORT, NCP_USER, NCP_PASSWORD
#
# engine 파라미터가 전달되면 해당 엔진 사용
# engine이 None이면 NcpDB로 새 연결 생성
_default_db_config = None  # 지연 초기화 (Lazy initialization)


# ============================================================
# 보조 함수 1: normalize_key_part
# ============================================================
def normalize_key_part(part):
    """
    카테고리 키 정규화 함수

    역할:
    - 카테고리명이 None이거나 빈 문자열('')이면 None으로 통일
    - 이렇게 해야 카테고리 비교 시 일관성 있게 처리 가능

    Args:
        part: 카테고리명 (예: '판매점', '종합', None, '')

    Returns:
        정규화된 값 (빈값이면 None, 아니면 원본 그대로)

    예시:
        normalize_key_part('판매점')  → '판매점'
        normalize_key_part(None)      → None
        normalize_key_part('')        → None
        normalize_key_part(np.nan)    → None
    """
    # pd.isna(): None, NaN 등을 체크하는 pandas 함수
    if pd.isna(part) or part == '':
        return None
    return part


# ============================================================
# 함수 3: preprocess_rules (룰 전처리)
# ============================================================
def preprocess_rules(rules_list):
    """
    [성능 최적화 1] 룰을 미리 전처리하여 반복 연산 제거

    역할:
    - 엑셀에서 읽어온 룰 데이터를 매칭에 최적화된 형태로 변환
    - 문자열을 set/tuple로 변환하여 검색 속도 향상

    왜 필요한가?
    - 100만 건 가맹점 × 1000개 룰 = 10억 번 비교
    - 매번 문자열을 split하면 너무 느림
    - 미리 변환해두면 10억 번의 split을 1000번으로 줄임

    Args:
        rules_list: 엑셀에서 읽어온 룰 딕셔너리 리스트

    Returns:
        전처리된 룰 리스트 (검색용 필드 추가됨)
    """
    # 전처리된 룰을 저장할 리스트
    processed_rules = []

    # 각 룰을 순회하며 전처리
    for rule in rules_list:

        # --------------------------------------------------------
        # 1단계: 카테고리 키 생성
        # --------------------------------------------------------
        # 5단계 카테고리를 튜플로 묶어서 하나의 키로 만듦
        # 예: ('판매점', '종합', '슈퍼마켓', None, None)
        category_key = (
            normalize_key_part(rule.get('왓섭_대분류_카테고리명')),
            normalize_key_part(rule.get('왓섭_중분류_카테고리명')),
            normalize_key_part(rule.get('왓섭_소분류_카테고리명')),
            normalize_key_part(rule.get('왓섭_세분류_카테고리명')),
            normalize_key_part(rule.get('왓섭_세세분류_카테고리명'))
        )

        # --------------------------------------------------------
        # 2단계: 포함 업종코드 파싱
        # --------------------------------------------------------
        # 엑셀에서 "4108 4109 4110" 형태로 들어옴 → {'4108', '4109', '4110'} set으로 변환
        # set을 쓰는 이유: in 연산이 O(1)로 매우 빠름 (리스트는 O(n))
        include_code_raw = rule.get('포함 구업종코드')
        # 값이 없거나 비어있으면 None
        if pd.isna(include_code_raw) or str(include_code_raw).strip() == '':
            include_codes = None
        else:
            # 공백으로 분리하여 set으로 변환 (float→int 정규화: '3404.0' → '3404')
            include_codes = set(
                str(int(float(c))) if c.replace('.', '', 1).isdigit() else c
                for c in str(include_code_raw).split()
            )

        # --------------------------------------------------------
        # 3단계: 제외 업종코드 파싱
        # --------------------------------------------------------
        # 포함 업종코드와 동일한 방식
        exclude_code_raw = rule.get('제외 구업종코드')
        if pd.isna(exclude_code_raw) or str(exclude_code_raw).strip() == '':
            exclude_codes = None
        else:
            exclude_codes = set(
                str(int(float(c))) if c.replace('.', '', 1).isdigit() else c
                for c in str(exclude_code_raw).split()
            )

        # --------------------------------------------------------
        # 4단계: 포함 키워드 파싱
        # --------------------------------------------------------
        # 엑셀에서 "하나로마트\n롯데슈퍼" 형태로 들어옴 → ('하나로마트', '롯데슈퍼') tuple로 변환
        # tuple을 쓰는 이유: immutable(불변)이라 멀티프로세싱에서 안전
        include_kw_raw = rule.get('포함 키워드')
        if pd.isna(include_kw_raw) or include_kw_raw == '':
            include_keywords = None
        elif isinstance(include_kw_raw, str):
            # 문자열이면 공백/줄바꿈으로 분리
            include_keywords = tuple(include_kw_raw.split())
        elif isinstance(include_kw_raw, list):
            # 이미 리스트면 tuple로 변환
            include_keywords = tuple(include_kw_raw)
        else:
            include_keywords = None

        # --------------------------------------------------------
        # 5단계: 제외 키워드 파싱
        # --------------------------------------------------------
        # 포함 키워드와 동일한 방식
        exclude_kw_raw = rule.get('제외 키워드')
        if pd.isna(exclude_kw_raw) or exclude_kw_raw == '':
            exclude_keywords = None
        elif isinstance(exclude_kw_raw, str):
            exclude_keywords = tuple(exclude_kw_raw.split())
        elif isinstance(exclude_kw_raw, list):
            exclude_keywords = tuple(exclude_kw_raw)
        else:
            exclude_keywords = None

        # --------------------------------------------------------
        # 6단계: 전처리된 필드를 추가하여 저장
        # --------------------------------------------------------
        processed_rules.append({
            # **rule: 원본 데이터 모두 복사 (마케팅신업종 분류 결과 등)
            **rule,
            # 전처리된 데이터 추가 (앞에 _를 붙여서 내부용임을 표시)
            '_category_key': category_key,        # 카테고리 키 (튜플)
            '_include_codes': include_codes,      # 포함 업종코드 (set)
            '_exclude_codes': exclude_codes,      # 제외 업종코드 (set)
            '_include_keywords': include_keywords, # 포함 키워드 (tuple)
            '_exclude_keywords': exclude_keywords, # 제외 키워드 (tuple)
        })

    return processed_rules


# ============================================================
# 함수 4: build_rule_index (룰 인덱싱)
# ============================================================
def build_rule_index(processed_rules):
    """
    [성능 최적화 2] 룰을 카테고리 키별로 인덱싱

    역할:
    - 룰을 카테고리별로 그룹화하여 검색 속도 향상
    - 가맹점의 카테고리에 해당하는 룰만 검사하면 됨

    왜 필요한가?
    - 1000개 룰 중 '슈퍼마켓' 관련 룰은 10개뿐
    - 전체 1000개를 검사하는 대신 10개만 검사 → 100배 빠름

    Args:
        processed_rules: 전처리된 룰 리스트

    Returns:
        (common_rules, category_rules) 튜플
        - common_rules: 모든 가맹점에 적용되는 룰 리스트
        - category_rules: 카테고리별 룰 딕셔너리

    복잡도 개선:
        O(N*M) → O(N*k) where k << M
        N: 가맹점 수, M: 전체 룰 수, k: 해당 카테고리 룰 수
    """
    # 카테고리가 모두 None인 경우 (공통 룰)
    empty_key = (None, None, None, None, None)

    # 공통 룰: 카테고리 조건 없이 모든 가맹점에 적용
    common_rules = []
    # 카테고리별 룰: 특정 카테고리에만 적용
    # defaultdict(list): 키가 없으면 자동으로 빈 리스트 생성
    category_rules = defaultdict(list)

    # 각 룰을 공통/카테고리별로 분류
    for rule in processed_rules:
        key = rule['_category_key']
        if key == empty_key:
            # 카테고리 조건이 없는 룰 → 공통 룰
            common_rules.append(rule)
        else:
            # 카테고리 조건이 있는 룰 → 해당 카테고리에 추가
            category_rules[key].append(rule)

    # --------------------------------------------------------
    # 룰ID 순으로 정렬 (낮은 룰ID가 우선 적용)
    # --------------------------------------------------------
    # lambda r: 각 룰에서 룰ID를 꺼내서 정렬 기준으로 사용
    # 룰ID가 없으면(NaN) 무한대로 처리하여 맨 뒤로
    common_rules.sort(key=lambda r: r.get('룰ID') if pd.notna(r.get('룰ID')) else float('inf'))
    for key in category_rules:
        category_rules[key].sort(key=lambda r: r.get('룰ID') if pd.notna(r.get('룰ID')) else float('inf'))

    # 로그 출력
    logger.info(f"룰 인덱스 생성 완료: 공통 룰 {len(common_rules)}개, 카테고리별 룰 {len(category_rules)}개 그룹")

    # dict()로 변환: defaultdict → 일반 dict (멀티프로세싱 호환성)
    return common_rules, dict(category_rules)


# ============================================================
# 함수 2: load_and_process_rules (룰 파일 로드)
# ============================================================
def load_and_process_rules(filepath, engine):
    """
    엑셀 파일을 로드하여 DB에 룰 테이블을 업데이트하고,
    검색에 최적화된 인덱스 형태로 가공합니다.

    역할:
    1. 엑셀 파일에서 룰 데이터 읽기
    2. DB에 룰 테이블 저장 (히스토리 관리용)
    3. 룰 전처리 및 인덱싱

    히스토리 관리:
    - 테이블명에 당일 날짜(YYYYMMDD)를 붙여서 저장
    - 예: category_rule_KB마케팅신업종_20260126
    - 과거 룰과 비교하거나 롤백할 때 유용

    Args:
        filepath: 룰 엑셀 파일 경로
        engine: SQLAlchemy DB 엔진

    Returns:
        (common_rules, category_rules) 튜플 또는 실패 시 (None, None)
    """
    # datetime: 현재 날짜를 가져오기 위해 import
    from datetime import datetime

    logger.info(f"'{filepath}' 에서 룰 파일을 로드하고 DB 업데이트를 시작합니다...")

    # --------------------------------------------------------
    # 1단계: 룰 파일 읽기 (CSV / XLSX 자동 판별)
    # --------------------------------------------------------
    try:
        filepath_obj = Path(filepath)
        suffix = filepath_obj.suffix.lower()
        if suffix == '.csv':
            df_rules = pd.read_csv(filepath)
            logger.info(f"CSV 파일 로드 완료: {len(df_rules)}행")
        else:
            df_rules = pd.read_excel(filepath)
            logger.info(f"엑셀 파일 로드 완료: {len(df_rules)}행")
    except FileNotFoundError:
        logger.error(f"룰 파일 '{filepath}'을 찾을 수 없습니다.")
        return None, None, None
    except Exception as e:
        logger.error(f"룰 파일 로드 중 오류 발생: {e}")
        return None, None, None

    # --------------------------------------------------------
    # 2단계: DB에 룰 테이블 저장 (히스토리 관리)
    # --------------------------------------------------------
    # 오늘 날짜를 YYYYMMDD 형식으로
    today_str = datetime.now().strftime('%Y%m%d')
    # 테이블명 생성 (예: category_rule_KB마케팅신업종_20260126)
    table_name = f'category_rule_KB마케팅신업종_{today_str}'
    rule_table_full = f'merchant_stage.{table_name}'

    try:
        logger.info(f"필터링된 룰을 DB 테이블 '{rule_table_full}'에 업데이트합니다...")
        with engine.connect() as conn:
            df_rules.to_sql(table_name, con=conn, schema='merchant_stage',
                            if_exists='replace', index=False)
            conn.commit()
        logger.info(f"DB 룰 테이블 '{rule_table_full}' 총 {len(df_rules)}건 룰 업데이트 완료.")
    except Exception as e:
        logger.error(f"DB 룰 테이블 업데이트 중 오류 발생: {e}")
        return None, None, None

    # --------------------------------------------------------
    # 3단계: 룰 전처리 및 인덱싱
    # --------------------------------------------------------
    # DataFrame → 딕셔너리 리스트로 변환 (처리 편의성)
    rules_list = df_rules.to_dict('records')

    # 룰 전처리 (키워드/업종코드 파싱)
    processed_rules = preprocess_rules(rules_list)
    # 룰 인덱싱 (카테고리별 그룹화)
    common_rules, category_rules = build_rule_index(processed_rules)

    return common_rules, category_rules, rule_table_full


# ============================================================
# 함수 6: is_rule_match_fast (개별 룰 매칭 검사)
# ============================================================
def is_rule_match_fast(merchant_code, merchant_name, rule):
    """
    [성능 최적화 3] 전처리된 룰로 빠른 매칭 검사

    역할:
    - 하나의 가맹점이 하나의 룰에 매칭되는지 검사
    - 모든 조건이 AND로 연결됨 (하나라도 실패하면 False)

    매칭 로직:
    1. 포함 업종코드: 가맹점 업종코드가 포함 목록에 있어야 함
    2. 제외 업종코드: 가맹점 업종코드가 제외 목록에 없어야 함
    3. 포함 키워드: 가맹점명에 포함 키워드 중 하나 이상 포함되어야 함
    4. 제외 키워드: 가맹점명에 제외 키워드가 하나도 없어야 함

    Args:
        merchant_code: 가맹점 업종코드 (예: '4108')
        merchant_name: 가맹점명 (예: '하나로마트 강남점')
        rule: 전처리된 룰 딕셔너리

    Returns:
        True: 룰에 매칭됨
        False: 룰에 매칭 안 됨
    """
    # --------------------------------------------------------
    # 조건 1: 포함 업종코드 검사
    # --------------------------------------------------------
    # 전처리된 포함 업종코드 set을 가져옴
    include_codes = rule['_include_codes']
    # 조건이 있는 경우에만 검사 (None이면 조건 없음 = 통과)
    if include_codes is not None:
        # 가맹점 업종코드가 포함 목록에 없으면 탈락
        if merchant_code not in include_codes:
            return False

    # --------------------------------------------------------
    # 조건 2: 제외 업종코드 검사
    # --------------------------------------------------------
    exclude_codes = rule['_exclude_codes']
    if exclude_codes is not None:
        # 가맹점 업종코드가 제외 목록에 있으면 탈락
        if merchant_code in exclude_codes:
            return False

    # --------------------------------------------------------
    # 조건 3: 포함 키워드 검사
    # --------------------------------------------------------
    include_keywords = rule['_include_keywords']
    if include_keywords is not None:
        # any(): 하나라도 True면 True 반환
        # 가맹점명에 포함 키워드 중 하나라도 있어야 통과
        if not any(kw in merchant_name for kw in include_keywords):
            return False

    # --------------------------------------------------------
    # 조건 4: 제외 키워드 검사
    # --------------------------------------------------------
    exclude_keywords = rule['_exclude_keywords']
    if exclude_keywords is not None:
        # 가맹점명에 제외 키워드 중 하나라도 있으면 탈락
        if any(kw in merchant_name for kw in exclude_keywords):
            return False

    # 모든 조건 통과 → 매칭 성공
    return True


# ============================================================
# 함수 5: apply_rules_optimized (청크 단위 룰 매칭)
# ============================================================
def apply_rules_optimized(chunk_data):
    """
    [성능 최적화 4] 인덱싱된 룰을 사용한 빠른 매칭

    역할:
    - 가맹점 청크(묶음)를 받아서 각 가맹점에 맞는 룰 찾기
    - 멀티프로세싱에서 각 워커가 호출하는 함수

    매칭 우선순위:
    - 룰ID가 낮은 것이 우선 (먼저 매칭된 룰 적용)
    - 카테고리 전용 룰과 공통 룰 중 룰ID가 낮은 것 선택

    Args:
        chunk_data: (merchants, common_rules, category_rules) 튜플
            - merchants: 가맹점 딕셔너리 리스트
            - common_rules: 공통 룰 리스트
            - category_rules: 카테고리별 룰 딕셔너리

    Returns:
        mappings: 매핑 결과 리스트 (가맹점번호, 마케팅신업종 분류 등)
    """
    # 입력 데이터 분해
    merchants, common_rules, category_rules = chunk_data
    # 매핑 결과 저장 리스트
    mappings = []

    # 각 가맹점에 대해 룰 매칭 수행
    for merchant in merchants:
        # --------------------------------------------------------
        # 1단계: 가맹점 정보 추출
        # --------------------------------------------------------
        # 업종코드 추출 (None이면 빈 문자열로)
        merchant_code = str(merchant.get('가맹점업종코드', '') or '')
        # 가맹점명 추출
        merchant_name = str(merchant.get('가맹점명', '') or '')

        # --------------------------------------------------------
        # 2단계: 가맹점 카테고리 키 생성
        # --------------------------------------------------------
        # 룰의 카테고리 키와 비교하기 위해 동일한 형식으로 생성
        merchant_category_key = (
            normalize_key_part(merchant.get('왓섭_대분류_카테고리명')),
            normalize_key_part(merchant.get('왓섭_중분류_카테고리명')),
            normalize_key_part(merchant.get('왓섭_소분류_카테고리명')),
            normalize_key_part(merchant.get('왓섭_세분류_카테고리명')),
            normalize_key_part(merchant.get('왓섭_세세분류_카테고리명'))
        )

        # 매칭된 룰 저장 변수
        matched_rule = None
        # 현재까지 찾은 최소 룰ID (낮을수록 우선)
        best_rule_id = float('inf')  # 무한대로 초기화

        # --------------------------------------------------------
        # 3단계: 해당 카테고리 전용 룰 검사
        # --------------------------------------------------------
        # 가맹점 카테고리에 해당하는 룰만 가져옴 (없으면 빈 리스트)
        category_specific_rules = category_rules.get(merchant_category_key, [])

        for rule in category_specific_rules:
            # 룰ID 추출 (없으면 무한대)
            rule_id = rule.get('룰ID') if pd.notna(rule.get('룰ID')) else float('inf')
            # 이미 더 낮은 룰ID로 매칭됐으면 스킵 (최적화)
            if rule_id >= best_rule_id:
                continue
            # 룰 매칭 검사
            if is_rule_match_fast(merchant_code, merchant_name, rule):
                matched_rule = rule
                best_rule_id = rule_id
                # 카테고리 룰은 이미 정렬되어 있으므로 첫 매칭이 최선
                break

        # --------------------------------------------------------
        # 4단계: 공통 룰 검사
        # --------------------------------------------------------
        # 카테고리 룰보다 낮은 룰ID를 가진 공통 룰이 있을 수 있음
        for rule in common_rules:
            rule_id = rule.get('룰ID') if pd.notna(rule.get('룰ID')) else float('inf')
            # 이미 더 낮은 룰ID로 매칭됐으면 중단 (최적화)
            if rule_id >= best_rule_id:
                # 공통 룰도 정렬되어 있으므로 더 볼 필요 없음
                break
            if is_rule_match_fast(merchant_code, merchant_name, rule):
                matched_rule = rule
                best_rule_id = rule_id
                break

        # --------------------------------------------------------
        # 5단계: 매칭 결과 저장
        # --------------------------------------------------------
        if matched_rule:
            mappings.append({
                # 가맹점 정보
                '가맹점번호': merchant.get('가맹점번호'),
                '가맹점명': merchant.get('가맹점명'),
                '가맹점업종코드': merchant.get('가맹점업종코드'),
                # 왓섭 카테고리 정보
                '왓섭_대분류_카테고리명': merchant.get('왓섭_대분류_카테고리명'),
                '왓섭_중분류_카테고리명': merchant.get('왓섭_중분류_카테고리명'),
                '왓섭_소분류_카테고리명': merchant.get('왓섭_소분류_카테고리명'),
                '왓섭_세분류_카테고리명': merchant.get('왓섭_세분류_카테고리명'),
                '왓섭_세세분류_카테고리명': merchant.get('왓섭_세세분류_카테고리명'),
                # 매칭된 마케팅신업종 정보
                '마케팅신업종대분류구분명': matched_rule.get('마케팅신업종대분류구분명'),
                '마케팅신업종중분류구분명': matched_rule.get('마케팅신업종중분류구분명'),
                '마케팅신업종세분류구분명': matched_rule.get('마케팅신업종세분류구분명'),
                '마케팅신업종세세분류구분명': matched_rule.get('마케팅신업종세세분류구분명'),
                '마케팅신업종세세분류구분코드': matched_rule.get('마케팅신업종세세분류구분코드'),
                # 디버깅용: 어떤 룰이 적용됐는지
                '적용된_룰ID': matched_rule.get('룰ID')
            })

    return mappings


# ============================================================
# 폴백 매핑 테이블 (룰 미매칭 왓섭 카테고리 → 마케팅신업종)
# ============================================================
# 외부 CSV 파일에서 로드 (input/fallback_mappings.csv)
# CSV 컬럼: 왓섭_대분류, 왓섭_중분류, 왓섭_소분류,
#           마케팅신업종대분류, 마케팅신업종중분류, 마케팅신업종세분류, 마케팅신업종세세분류, 마케팅신업종세세코드
_FALLBACK_CSV = Path(__file__).resolve().parent.parent / 'input' / 'fallback_mappings.csv'


def _load_fallback_mappings():
    """fallback_mappings.csv에서 폴백 매핑 테이블을 로드.

    Returns:
        dict: {(대분류, 중분류, 소분류): (마케팅대, 마케팅중, 마케팅세, 마케팅세세, 코드)}
    """
    if not _FALLBACK_CSV.exists():
        logger.warning(f"폴백 매핑 파일 없음: {_FALLBACK_CSV}")
        return {}

    df = pd.read_csv(_FALLBACK_CSV)
    mappings = {}
    for _, row in df.iterrows():
        key = (row['왓섭_대분류'], row['왓섭_중분류'], row['왓섭_소분류'])
        val = (
            row['마케팅신업종대분류'],
            row['마케팅신업종중분류'],
            row['마케팅신업종세분류'] if pd.notna(row['마케팅신업종세분류']) else None,
            row['마케팅신업종세세분류'],
            row['마케팅신업종세세코드'],
        )
        mappings[key] = val
    logger.info(f"폴백 매핑 로드: {len(mappings)}건 ({_FALLBACK_CSV.name})")
    return mappings


def _write_formatted_report(report_df, report_path,
                            fallback_detail_df=None, unmatched_detail_df=None):
    """매핑 요청 리포트를 서식 적용하여 엑셀로 저장.

    타이틀, 요약, 조치 안내, 그룹 헤더, 색상 구분 등을 포함하여
    사무직 담당자가 바로 이해하고 조치할 수 있는 형태로 생성.

    Args:
        report_df: 카테고리별 요약 DataFrame (시트1)
        report_path: 저장 경로
        fallback_detail_df: 임시매핑 가맹점 개별 목록 DataFrame (시트2)
        unmatched_detail_df: 미매칭 가맹점 개별 목록 DataFrame (시트2)
    """
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter
    from datetime import datetime

    # ── 스타일 정의 ──
    THIN_BORDER = Border(
        left=Side(style="thin", color="B4C6E7"),
        right=Side(style="thin", color="B4C6E7"),
        top=Side(style="thin", color="B4C6E7"),
        bottom=Side(style="thin", color="B4C6E7"),
    )
    TITLE_FILL = PatternFill(start_color="1F4E79", end_color="1F4E79", fill_type="solid")
    TITLE_FONT = Font(name="맑은 고딕", size=14, bold=True, color="FFFFFF")
    SECTION_FILL = PatternFill(start_color="2E75B6", end_color="2E75B6", fill_type="solid")
    SECTION_FONT = Font(name="맑은 고딕", size=11, bold=True, color="FFFFFF")
    INFO_FONT = Font(name="맑은 고딕", size=10)
    INFO_FONT_BOLD = Font(name="맑은 고딕", size=10, bold=True)
    GROUP_WATSUB_FILL = PatternFill(start_color="D6E4F0", end_color="D6E4F0", fill_type="solid")
    GROUP_MKT_FILL = PatternFill(start_color="FBE5D6", end_color="FBE5D6", fill_type="solid")
    GROUP_ETC_FILL = PatternFill(start_color="E2EFDA", end_color="E2EFDA", fill_type="solid")
    GROUP_FONT = Font(name="맑은 고딕", size=10, bold=True)
    HEADER_FONT = Font(name="맑은 고딕", size=10, bold=True)
    DATA_FONT = Font(name="맑은 고딕", size=10)
    FILL_TEMP = PatternFill(start_color="DAEEF3", end_color="DAEEF3", fill_type="solid")
    FILL_UNMATCHED = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")
    CENTER = Alignment(horizontal="center", vertical="center")
    LEFT_CENTER = Alignment(horizontal="left", vertical="center")
    RIGHT_CENTER = Alignment(horizontal="right", vertical="center")

    # ── 통계 계산 ──
    temp_mask = report_df['상태'] == '임시매핑'
    unmatch_mask = report_df['상태'] == '미매칭'
    temp_count = int(temp_mask.sum())
    unmatch_count = int(unmatch_mask.sum())
    temp_merchants = int(report_df.loc[temp_mask, '가맹점수'].sum()) if temp_count else 0
    unmatch_merchants = int(report_df.loc[unmatch_mask, '가맹점수'].sum()) if unmatch_count else 0
    total_count = len(report_df)
    total_merchants = int(report_df['가맹점수'].sum())

    # ── > 구분자 통합 컬럼 생성 (매핑문서와 동일 형식) ──
    ws_cat_cols = ['왓섭_대분류', '왓섭_중분류', '왓섭_소분류', '왓섭_세분류', '왓섭_세세분류']
    mkt_cat_cols = ['마케팅신업종_대분류', '마케팅신업종_중분류',
                    '마케팅신업종_세분류', '마케팅신업종_세세분류']

    def _join_cats(row, cols):
        parts = [str(row[c]) for c in cols if c in row.index and row[c] not in ('', None)]
        return '>'.join(parts)

    report_df = report_df.copy()
    report_df['왓섭_카테고리'] = report_df.apply(lambda r: _join_cats(r, ws_cat_cols), axis=1)
    report_df['KB_마케팅신업종'] = report_df.apply(lambda r: _join_cats(r, mkt_cat_cols), axis=1)

    # ── 워크북 생성 ──
    wb = Workbook()
    ws = wb.active
    ws.title = "매핑 요청 현황"
    num_cols = 14  # A ~ N

    def merge_row(row, text, font=INFO_FONT, fill=None, alignment=LEFT_CENTER, height=None):
        """한 행 전체를 병합하고 텍스트/스타일 적용."""
        ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=num_cols)
        cell = ws.cell(row=row, column=1, value=text)
        cell.font = font
        cell.alignment = alignment
        if fill:
            cell.fill = fill
        if height:
            ws.row_dimensions[row].height = height

    # ── Row 1: 타이틀 ──
    merge_row(1, "KB 마케팅신업종 매핑 요청 리포트",
              font=TITLE_FONT, fill=TITLE_FILL, alignment=CENTER, height=36)

    # ── Row 2: 생성일 ──
    merge_row(2, f"  생성일: {datetime.now().strftime('%Y-%m-%d %H:%M')}")

    # ── Row 4: 요약 섹션 ──
    merge_row(4, "  요약", font=SECTION_FONT, fill=SECTION_FILL, height=24)
    merge_row(5,
              f"  임시매핑: {temp_count}건 ({temp_merchants:,} 가맹점)"
              f" — 개발자가 임시로 지정한 매핑입니다. 정식 룰로 반영해 주세요.",
              font=INFO_FONT)
    merge_row(6,
              f"  미매칭: {unmatch_count}건 ({unmatch_merchants:,} 가맹점)"
              f" — 매핑 룰이 없는 카테고리입니다. 신규 매핑을 작성해 주세요.",
              font=INFO_FONT)
    merge_row(7,
              f"  합계: {total_count}건 ({total_merchants:,} 가맹점)",
              font=INFO_FONT_BOLD)

    # ── Row 9: 조치 안내 ──
    merge_row(9, "  조치 안내", font=SECTION_FONT, fill=SECTION_FILL, height=24)
    merge_row(10,
              "  [임시매핑]  아래 '왓섭_카테고리 → KB_마케팅신업종' 매핑을 검토하시고,"
              " 매핑문서 '카테고리매핑_취합본_수정' 시트에 정식 룰로 추가해 주세요.",
              fill=FILL_TEMP)
    merge_row(11,
              "  [미매칭]  아래 왓섭_카테고리에 대해"
              " 매핑문서에 새로운 매핑 룰을 작성해 주세요. (KB_마케팅신업종 컬럼이 비어 있습니다)",
              fill=FILL_UNMATCHED)

    # ── Row 13: 그룹 헤더 ──
    # A: 구분
    c = ws.cell(row=13, column=1, value="구분")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_ETC_FILL, CENTER, THIN_BORDER
    # B-C: 매핑문서 형식 (통합)
    c = ws.cell(row=13, column=2, value="매핑문서 형식 (복사용)")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_ETC_FILL, CENTER, THIN_BORDER
    ws.merge_cells("B13:C13")
    ws.cell(row=13, column=3).border = THIN_BORDER
    # D-H: 왓섭 카테고리
    ws.merge_cells("D13:H13")
    c = ws.cell(row=13, column=4, value="왓섭 카테고리 (현재 분류)")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_WATSUB_FILL, CENTER, THIN_BORDER
    for col in range(5, 9):
        ws.cell(row=13, column=col).border = THIN_BORDER
    # I-M: 마케팅신업종
    ws.merge_cells("I13:M13")
    c = ws.cell(row=13, column=9, value="마케팅신업종 (매핑 대상)")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_MKT_FILL, CENTER, THIN_BORDER
    for col in range(10, 14):
        ws.cell(row=13, column=col).border = THIN_BORDER
    # N: 영향도
    c = ws.cell(row=13, column=14, value="영향도")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_ETC_FILL, CENTER, THIN_BORDER
    ws.row_dimensions[13].height = 22

    # ── Row 14: 컬럼 헤더 ──
    friendly_headers = [
        ("처리상태", GROUP_ETC_FILL),
        ("왓섭_카테고리", GROUP_WATSUB_FILL),
        ("KB_마케팅신업종", GROUP_MKT_FILL),
        ("대분류", GROUP_WATSUB_FILL), ("중분류", GROUP_WATSUB_FILL),
        ("소분류", GROUP_WATSUB_FILL), ("세분류", GROUP_WATSUB_FILL),
        ("세세분류", GROUP_WATSUB_FILL),
        ("대분류", GROUP_MKT_FILL), ("중분류", GROUP_MKT_FILL),
        ("세분류", GROUP_MKT_FILL), ("세세분류", GROUP_MKT_FILL),
        ("코드", GROUP_MKT_FILL),
        ("가맹점수", GROUP_ETC_FILL),
    ]
    for col_idx, (name, fill) in enumerate(friendly_headers, 1):
        c = ws.cell(row=14, column=col_idx, value=name)
        c.font = HEADER_FONT
        c.fill = fill
        c.alignment = CENTER
        c.border = THIN_BORDER
    ws.row_dimensions[14].height = 20

    # ── Row 15+: 데이터 ──
    final_cols = ['상태', '왓섭_카테고리', 'KB_마케팅신업종',
                  '왓섭_대분류', '왓섭_중분류', '왓섭_소분류',
                  '왓섭_세분류', '왓섭_세세분류',
                  '마케팅신업종_대분류', '마케팅신업종_중분류',
                  '마케팅신업종_세분류', '마케팅신업종_세세분류',
                  '마케팅신업종_세세코드', '가맹점수']
    data_start = 15
    for i, (_, row) in enumerate(report_df.iterrows()):
        r = data_start + i
        status = row['상태']
        row_fill = FILL_TEMP if status == '임시매핑' else FILL_UNMATCHED
        for j, col in enumerate(final_cols):
            val = row.get(col, '')
            c = ws.cell(row=r, column=j + 1, value=val)
            c.font = DATA_FONT
            c.fill = row_fill
            c.border = THIN_BORDER
            c.alignment = LEFT_CENTER
            if col == '가맹점수':
                c.number_format = '#,##0'
                c.alignment = RIGHT_CENTER

    # ── 상태 전환 구분선 (미매칭 → 임시매핑 경계) ──
    if temp_count > 0 and unmatch_count > 0:
        sep_border = Border(
            left=Side(style="thin", color="B4C6E7"),
            right=Side(style="thin", color="B4C6E7"),
            top=Side(style="thin", color="B4C6E7"),
            bottom=Side(style="medium", color="1F4E79"),
        )
        for r in range(data_start, data_start + len(report_df)):
            cell_status = ws.cell(row=r, column=1).value
            next_status = ws.cell(row=r + 1, column=1).value if r < data_start + len(report_df) - 1 else None
            if cell_status != next_status and next_status is not None:
                for col_idx in range(1, num_cols + 1):
                    ws.cell(row=r, column=col_idx).border = sep_border

    # ── 컬럼 너비 ──
    col_widths = [12, 40, 40, 14, 18, 22, 14, 14, 12, 18, 14, 16, 10, 12]
    for idx, w in enumerate(col_widths):
        ws.column_dimensions[get_column_letter(idx + 1)].width = w

    # ── 틀 고정 & 자동 필터 ──
    ws.freeze_panes = "A15"
    last_row = data_start + len(report_df) - 1
    if last_row >= data_start:
        ws.auto_filter.ref = f"A14:N{last_row}"

    # ── 시트2: 가맹점 목록 ──
    detail_parts = []
    if fallback_detail_df is not None and not fallback_detail_df.empty:
        fb_copy = fallback_detail_df.copy()
        fb_copy['상태'] = '임시매핑'
        detail_parts.append(fb_copy)
    if unmatched_detail_df is not None and not unmatched_detail_df.empty:
        um_copy = unmatched_detail_df.copy()
        um_copy['상태'] = '미매칭'
        detail_parts.append(um_copy)

    if detail_parts:
        detail_df = pd.concat(detail_parts, ignore_index=True)

        # 컬럼 정리 및 리네임
        detail_rename = {
            '왓섭_대분류_카테고리명': '왓섭_대분류',
            '왓섭_중분류_카테고리명': '왓섭_중분류',
            '왓섭_소분류_카테고리명': '왓섭_소분류',
            '왓섭_세분류_카테고리명': '왓섭_세분류',
            '왓섭_세세분류_카테고리명': '왓섭_세세분류',
            '마케팅신업종대분류구분명': '마케팅신업종_대분류',
            '마케팅신업종중분류구분명': '마케팅신업종_중분류',
            '마케팅신업종세분류구분명': '마케팅신업종_세분류',
            '마케팅신업종세세분류구분명': '마케팅신업종_세세분류',
            '마케팅신업종세세분류구분코드': '마케팅신업종_세세코드',
        }
        detail_df = detail_df.rename(columns=detail_rename)
        detail_df = detail_df.fillna('')

        # > 구분자 통합 컬럼 생성
        detail_df['왓섭_카테고리'] = detail_df.apply(lambda r: _join_cats(r, ws_cat_cols), axis=1)
        detail_df['KB_마케팅신업종'] = detail_df.apply(lambda r: _join_cats(r, mkt_cat_cols), axis=1)

        detail_cols = ['상태', '가맹점번호', '가맹점명',
                       '왓섭_카테고리', 'KB_마케팅신업종',
                       '왓섭_대분류', '왓섭_중분류', '왓섭_소분류',
                       '왓섭_세분류', '왓섭_세세분류',
                       '마케팅신업종_대분류', '마케팅신업종_중분류',
                       '마케팅신업종_세분류', '마케팅신업종_세세분류',
                       '마케팅신업종_세세코드']
        detail_cols = [c for c in detail_cols if c in detail_df.columns]
        detail_df = detail_df[detail_cols]
        detail_df = detail_df.sort_values(
            ['상태', '왓섭_대분류', '왓섭_중분류', '왓섭_소분류'],
            ascending=True,
        )

        ws2 = wb.create_sheet(title="가맹점 목록")
        num_detail_cols = len(detail_cols)

        # 시트2 헤더
        detail_friendly = {
            '상태': '처리상태', '가맹점번호': '가맹점번호', '가맹점명': '가맹점명',
            '왓섭_카테고리': '왓섭_카테고리', 'KB_마케팅신업종': 'KB_마케팅신업종',
            '왓섭_대분류': '왓섭 대분류', '왓섭_중분류': '왓섭 중분류',
            '왓섭_소분류': '왓섭 소분류', '왓섭_세분류': '왓섭 세분류',
            '왓섭_세세분류': '왓섭 세세분류',
            '마케팅신업종_대분류': '마케팅 대분류', '마케팅신업종_중분류': '마케팅 중분류',
            '마케팅신업종_세분류': '마케팅 세분류', '마케팅신업종_세세분류': '마케팅 세세분류',
            '마케팅신업종_세세코드': '마케팅 코드',
        }
        for ci, col_name in enumerate(detail_cols, 1):
            c = ws2.cell(row=1, column=ci, value=detail_friendly.get(col_name, col_name))
            c.font = HEADER_FONT
            c.alignment = CENTER
            c.border = THIN_BORDER
            if col_name in ('상태', '가맹점번호', '가맹점명'):
                c.fill = GROUP_ETC_FILL
            elif col_name.startswith('왓섭'):
                c.fill = GROUP_WATSUB_FILL
            elif col_name.startswith('마케팅') or col_name == 'KB_마케팅신업종':
                c.fill = GROUP_MKT_FILL
            else:
                c.fill = GROUP_ETC_FILL

        # 시트2 데이터
        for i, (_, row) in enumerate(detail_df.iterrows()):
            r = 2 + i
            status = row.get('상태', '')
            row_fill = FILL_TEMP if status == '임시매핑' else FILL_UNMATCHED
            for ci, col_name in enumerate(detail_cols, 1):
                val = row.get(col_name, '')
                c = ws2.cell(row=r, column=ci, value=val)
                c.font = DATA_FONT
                c.fill = row_fill
                c.border = THIN_BORDER
                c.alignment = LEFT_CENTER

        # 시트2 컬럼 너비
        detail_widths = {
            '상태': 10, '가맹점번호': 16, '가맹점명': 24,
            '왓섭_카테고리': 40, 'KB_마케팅신업종': 40,
            '왓섭_대분류': 14, '왓섭_중분류': 16, '왓섭_소분류': 20,
            '왓섭_세분류': 14, '왓섭_세세분류': 14,
            '마케팅신업종_대분류': 12, '마케팅신업종_중분류': 16,
            '마케팅신업종_세분류': 14, '마케팅신업종_세세분류': 16,
            '마케팅신업종_세세코드': 12,
        }
        for ci, col_name in enumerate(detail_cols, 1):
            ws2.column_dimensions[get_column_letter(ci)].width = detail_widths.get(col_name, 12)

        # 시트2 틀 고정 & 자동 필터
        ws2.freeze_panes = "A2"
        detail_last = 1 + len(detail_df)
        ws2.auto_filter.ref = f"A1:{get_column_letter(num_detail_cols)}{detail_last}"

    wb.save(report_path)


def _generate_mapping_request_report(fallback_results, still_unmatched_df=None):
    """매핑 요청 리포트 생성 (사무직 전달용 — 임시매핑 + 미매칭 통합).

    하나의 엑셀 파일에 두 종류를 합쳐서 생성:
    - 임시매핑: 개발자가 임시로 매핑한 건 → 정식 룰 반영 요청
    - 미매칭:   매핑 자체가 안 된 건 → 매핑 작성 요청

    '상태' 컬럼으로 구분: "임시매핑" / "미매칭"

    Args:
        fallback_results: 폴백 매핑 결과 리스트 (임시매핑 건)
        still_unmatched_df: 폴백으로도 안 된 미매칭 DataFrame (없으면 None)
    """
    report_path = Path(__file__).resolve().parent.parent / 'reports' / '마케팅신업종_매핑_요청_리포트.xlsx'
    report_path.parent.mkdir(parents=True, exist_ok=True)

    rename_map = {
        '왓섭_대분류_카테고리명': '왓섭_대분류',
        '왓섭_중분류_카테고리명': '왓섭_중분류',
        '왓섭_소분류_카테고리명': '왓섭_소분류',
        '왓섭_세분류_카테고리명': '왓섭_세분류',
        '왓섭_세세분류_카테고리명': '왓섭_세세분류',
    }
    mkt_cols = ['마케팅신업종_대분류', '마케팅신업종_중분류',
                '마케팅신업종_세분류', '마케팅신업종_세세분류', '마케팅신업종_세세코드']
    cat_src = ['왓섭_대분류_카테고리명', '왓섭_중분류_카테고리명', '왓섭_소분류_카테고리명',
               '왓섭_세분류_카테고리명', '왓섭_세세분류_카테고리명']
    mkt_src = ['마케팅신업종대분류구분명', '마케팅신업종중분류구분명',
               '마케팅신업종세분류구분명', '마케팅신업종세세분류구분명',
               '마케팅신업종세세분류구분코드']

    parts = []

    # ── 1) 임시매핑 건 ──
    if fallback_results:
        df_fb = pd.DataFrame(fallback_results)
        group_cols = [c for c in cat_src + mkt_src if c in df_fb.columns]
        temp_df = (
            df_fb.groupby(group_cols, dropna=False)
            .agg(가맹점수=('가맹점번호', 'count'))
            .reset_index()
        )
        temp_df = temp_df.rename(columns={**rename_map,
            '마케팅신업종대분류구분명': '마케팅신업종_대분류',
            '마케팅신업종중분류구분명': '마케팅신업종_중분류',
            '마케팅신업종세분류구분명': '마케팅신업종_세분류',
            '마케팅신업종세세분류구분명': '마케팅신업종_세세분류',
            '마케팅신업종세세분류구분코드': '마케팅신업종_세세코드',
        })
        temp_df['상태'] = '임시매핑'
        parts.append(temp_df)

    # ── 2) 미매칭 건 ──
    if still_unmatched_df is not None and not still_unmatched_df.empty:
        # 폐업 가맹점 제외
        active_df = still_unmatched_df
        if '폐업여부' in still_unmatched_df.columns:
            active_df = still_unmatched_df[still_unmatched_df['폐업여부'] != 1]
            closed_cnt = len(still_unmatched_df) - len(active_df)
            if closed_cnt > 0:
                logger.info(f"  폐업 가맹점 제외: {closed_cnt:,}건 → 리포트 대상: {len(active_df):,}건")

        if not active_df.empty:
            available_cat = [c for c in cat_src if c in active_df.columns]
            unmatch_df = (
                active_df.groupby(available_cat, dropna=False)
                .agg(가맹점수=('가맹점번호', 'count'))
                .reset_index()
            )
            unmatch_df = unmatch_df.rename(columns=rename_map)
            for col in mkt_cols:
                unmatch_df[col] = ''
            unmatch_df['상태'] = '미매칭'
            parts.append(unmatch_df)

    if not parts:
        return

    # ── 합치기 ──
    final_cols = ['상태', '왓섭_대분류', '왓섭_중분류', '왓섭_소분류', '왓섭_세분류', '왓섭_세세분류',
                  *mkt_cols, '가맹점수']
    report_df = pd.concat(parts, ignore_index=True)
    # 컬럼 순서 정리 (없는 컬럼은 무시)
    report_df = report_df[[c for c in final_cols if c in report_df.columns]]
    report_df = report_df.sort_values(['상태', '가맹점수'], ascending=[True, False])
    report_df = report_df.fillna('')

    # 가맹점 개별 목록 준비
    fallback_detail_df = pd.DataFrame(fallback_results) if fallback_results else None
    # 미매칭: 폐업 제외한 active_df 사용 (위에서 이미 필터링됨)
    unmatched_detail_df = None
    if still_unmatched_df is not None and not still_unmatched_df.empty:
        _active = still_unmatched_df
        if '폐업여부' in still_unmatched_df.columns:
            _active = still_unmatched_df[still_unmatched_df['폐업여부'] != 1]
        if not _active.empty:
            unmatched_detail_df = _active

    _write_formatted_report(report_df, report_path,
                            fallback_detail_df=fallback_detail_df,
                            unmatched_detail_df=unmatched_detail_df)
    temp_cnt = sum(1 for p in parts if '임시매핑' in p['상태'].values)
    unmatch_cnt = len(report_df[report_df['상태'] == '미매칭']) if '상태' in report_df.columns else 0
    total_merchants = report_df['가맹점수'].sum()
    logger.info(f"  매핑 요청 리포트 저장: {report_path}")
    logger.info(f"    임시매핑 {len(report_df[report_df['상태'] == '임시매핑'])}건 + 미매칭 {unmatch_cnt}건 = 총 {len(report_df)}건 ({total_merchants:,} 가맹점)")


def _apply_fallback_mappings(df_merchants, matched_pks):
    """룰 미매칭 가맹점에 폴백 매핑을 적용.

    Args:
        df_merchants: 전체 대상 가맹점 DataFrame
        matched_pks: 이미 매칭된 가맹점번호 set

    Returns:
        (fallback_mappings, unmatched_df)
        - fallback_mappings: 폴백 매핑 결과 리스트 (all_mappings에 추가할 형식)
        - unmatched_df: 폴백으로도 처리 안 된 미매칭 DataFrame (리포트용)
    """
    fallback_table = _load_fallback_mappings()

    # 미매칭 가맹점 필터링
    unmatched_mask = ~df_merchants['가맹점번호'].isin(matched_pks)
    df_unmatched = df_merchants[unmatched_mask]

    if df_unmatched.empty:
        return [], pd.DataFrame()

    fallback_mappings = []
    still_unmatched_idx = []

    for idx, row in df_unmatched.iterrows():
        cat_key = (
            row.get('왓섭_대분류_카테고리명'),
            row.get('왓섭_중분류_카테고리명'),
            row.get('왓섭_소분류_카테고리명'),
        )
        fb = fallback_table.get(cat_key)
        if fb:
            fallback_mappings.append({
                '가맹점번호': row['가맹점번호'],
                '가맹점명': row.get('가맹점명'),
                '가맹점업종코드': row.get('가맹점업종코드'),
                '왓섭_대분류_카테고리명': row.get('왓섭_대분류_카테고리명'),
                '왓섭_중분류_카테고리명': row.get('왓섭_중분류_카테고리명'),
                '왓섭_소분류_카테고리명': row.get('왓섭_소분류_카테고리명'),
                '왓섭_세분류_카테고리명': row.get('왓섭_세분류_카테고리명'),
                '왓섭_세세분류_카테고리명': row.get('왓섭_세세분류_카테고리명'),
                '마케팅신업종대분류구분명': fb[0],
                '마케팅신업종중분류구분명': fb[1],
                '마케팅신업종세분류구분명': fb[2],
                '마케팅신업종세세분류구분명': fb[3],
                '마케팅신업종세세분류구분코드': fb[4],
                '적용된_룰ID': 'FALLBACK',
            })
        else:
            still_unmatched_idx.append(idx)

    still_unmatched_df = df_unmatched.loc[still_unmatched_idx] if still_unmatched_idx else pd.DataFrame()
    return fallback_mappings, still_unmatched_df


# ============================================================
# 보조 함수 2: nan_to_none
# ============================================================
def nan_to_none(value):
    """
    NaN을 None으로 변환

    역할:
    - pandas의 NaN 값을 Python의 None으로 변환
    - DB INSERT 시 NaN은 오류 발생, None은 NULL로 저장됨

    Args:
        value: 변환할 값

    Returns:
        NaN이면 None, 아니면 원본 값
    """
    if pd.isna(value):
        return None
    return value


# ============================================================
# 함수 8: analyze_changes (변경 내역 분석)
# ============================================================
def analyze_changes(df_merchants, all_mappings):
    """
    기존값과 신규 매핑값을 비교하여 변경 내역을 분석

    역할:
    - 매핑 전 기존값과 매핑 후 신규값을 비교
    - 실제로 변경된 건만 추출하여 DataFrame으로 반환
    - 변경 통계(신규/변경/동일) 집계

    왜 필요한가?
    - 룰 변경 후 어떤 가맹점이 영향을 받았는지 확인
    - 변경 내역을 엑셀로 저장하여 검수 가능
    - 동일한 룰로 재실행 시 불필요한 UPDATE 확인

    Args:
        df_merchants: 가맹점 DataFrame (기존값 포함)
            - 필수 컬럼: 가맹점번호, 기존_대분류, 기존_중분류, 기존_세분류, 기존_세세분류, 기존_세세코드
        all_mappings: 매핑 결과 리스트 (딕셔너리 리스트)
            - 각 딕셔너리 키: pk, 대분류, 중분류, 세분류, 세세분류, 세세코드

    Returns:
        dict: {
            'changes_df': DataFrame - 변경된 건만 담은 DataFrame
                컬럼: 가맹점번호, 가맹점명, 왓섭_카테고리코드,
                      기존_대분류, 신규_대분류, 기존_세세분류, 신규_세세분류, 변경유형
            'summary': dict - 변경 통계
                {
                    'total': 전체 매핑 건수,
                    'new': 신규 매핑 건수 (기존값 NULL → 값 부여),
                    'changed': 변경 건수 (기존값과 다른 값으로 변경),
                    'same': 동일 건수 (기존값과 동일)
                }
        }
    """
    import datetime

    logger.info("=" * 50)
    logger.info("Step 5: 변경 내역 분석")
    logger.info("=" * 50)

    # --------------------------------------------------------
    # 1. 매핑 결과를 DataFrame으로 변환 + 기존값과 벡터 JOIN
    # --------------------------------------------------------
    df_new = pd.DataFrame(all_mappings)
    df_new.rename(columns={'pk': '가맹점번호'}, inplace=True)

    # 기존값 DataFrame과 merge (가맹점번호 기준)
    merge_cols = ['가맹점번호']
    if '가맹점명' in df_merchants.columns:
        merge_cols.append('가맹점명')
    if '왓섭_카테고리코드' in df_merchants.columns:
        merge_cols.append('왓섭_카테고리코드')
    for c in ['기존_대분류', '기존_중분류', '기존_세분류', '기존_세세분류', '기존_세세코드']:
        if c in df_merchants.columns:
            merge_cols.append(c)

    df_compare = df_new.merge(
        df_merchants[merge_cols], on='가맹점번호', how='left'
    )

    # --------------------------------------------------------
    # 2. 벡터화된 비교 (iterrows 제거)
    # --------------------------------------------------------
    # None/NaN/빈문자열 정규화
    def norm_col(s):
        return s.where(s.notna(), None).replace('', None)

    old_대분류 = norm_col(df_compare.get('기존_대분류', pd.Series([None]*len(df_compare))))
    new_대분류 = norm_col(df_compare.get('대분류', pd.Series([None]*len(df_compare))))
    old_세세코드 = norm_col(df_compare.get('기존_세세코드', pd.Series([None]*len(df_compare))))
    new_세세코드 = norm_col(df_compare.get('세세코드', pd.Series([None]*len(df_compare))))

    # 변경 유형 판정 (벡터)
    is_new = old_대분류.isna() & new_대분류.notna()
    is_changed = ~is_new & (old_세세코드.fillna('__NULL__') != new_세세코드.fillna('__NULL__'))
    is_same = ~is_new & ~is_changed

    change_type = pd.Series('동일', index=df_compare.index)
    change_type[is_new] = '신규'
    change_type[is_changed] = '변경'

    stats = {
        'total': len(df_compare),
        'new': int(is_new.sum()),
        'changed': int(is_changed.sum()),
        'same': int(is_same.sum())
    }

    # --------------------------------------------------------
    # 3. 결과 출력
    # --------------------------------------------------------
    logger.info(f"📊 변경 내역 분석 결과:")
    logger.info(f"   - 전체 매핑: {stats['total']:,}건")
    logger.info(f"   - 신규 매핑: {stats['new']:,}건 (기존 NULL → 값 부여)")
    logger.info(f"   - 값 변경: {stats['changed']:,}건 (기존값과 다른 값)")
    logger.info(f"   - 동일 유지: {stats['same']:,}건 (기존값과 동일)")

    # 변경/신규 건만 추출
    mask = is_new | is_changed
    if mask.any():
        changes_df = df_compare.loc[mask, ['가맹점번호']].copy()
        if '가맹점명' in df_compare.columns:
            changes_df['가맹점명'] = df_compare.loc[mask, '가맹점명']
        if '왓섭_카테고리코드' in df_compare.columns:
            changes_df['왓섭_카테고리코드'] = df_compare.loc[mask, '왓섭_카테고리코드']
        changes_df['기존_대분류'] = old_대분류[mask].values
        changes_df['신규_대분류'] = new_대분류[mask].values
        if '기존_세세분류' in df_compare.columns:
            changes_df['기존_세세분류'] = df_compare.loc[mask, '기존_세세분류']
        if '세세분류' in df_compare.columns:
            changes_df['신규_세세분류'] = df_compare.loc[mask, '세세분류']
        changes_df['기존_세세코드'] = old_세세코드[mask].values
        changes_df['신규_세세코드'] = new_세세코드[mask].values
        changes_df['변경유형'] = change_type[mask].values
        logger.info(f"   → 변경 내역 DataFrame: {len(changes_df):,}건")
    else:
        changes_df = pd.DataFrame()
        logger.info("   → 변경된 건이 없습니다.")

    return {
        'changes_df': changes_df,
        'summary': stats
    }


# ============================================================
# 함수 7: update_database_in_batches (DB 업데이트)
# ============================================================
def update_database_in_batches(mappings, pk_column_name, target_table, batch_size=50000, engine=None):
    """
    [성능 최적화 5] 벌크 INSERT 후 단일 UPDATE로 고속 처리

    역할:
    - 매핑 결과를 DB에 반영
    - 건별 UPDATE 대신 임시 테이블 + UPDATE JOIN 방식 사용

    왜 이 방식인가?
    - 100만 건 개별 UPDATE: 약 1시간
    - 임시 테이블 + UPDATE JOIN: 약 2분
    - 약 30배 빠름

    처리 흐름:
    1. 임시 테이블 생성 (temp_rule_updates)
    2. 매핑 결과를 임시 테이블에 INSERT (배치 단위)
    3. UPDATE JOIN으로 한 번에 대상 테이블 업데이트

    Args:
        mappings: 매핑 결과 리스트
        pk_column_name: 기본키 컬럼명 (예: '가맹점번호')
        target_table: 업데이트 대상 테이블명
        batch_size: INSERT 배치 크기 (기본 50000건)
        engine: SQLAlchemy DB 엔진 (None이면 내부에서 생성)
    """
    # 매핑 결과가 없으면 종료
    if not mappings:
        logger.info("업데이트할 매핑 결과가 없습니다.")
        return

    logger.info(f"총 {len(mappings)} 건의 매핑 결과를 [고속 업데이트]합니다...")
    logger.info(f"대상 테이블: {target_table}")

    # DB 엔진: 전달받은 engine이 있으면 사용, 없으면 NcpDB로 생성
    if engine is None:
        global _default_db_config
        if _default_db_config is None:
            _default_db_config = NcpDB()
            _default_db_config.__enter__()
        engine = _default_db_config.engine

    # --------------------------------------------------------
    # Step 4-0: 대상 테이블 가맹점번호 인덱스 확인/생성
    # --------------------------------------------------------
    # UPDATE JOIN 성능을 위해 가맹점번호에 인덱스 필요
    schema, table_name = parse_table_ref(target_table)
    with engine.connect() as conn:
        idx_check = pd.read_sql(text(
            f"SHOW INDEX FROM {target_table} WHERE Column_name = '{pk_column_name}'"
        ), conn)
    if idx_check.empty:
        logger.info(f"'{pk_column_name}' 인덱스 생성 중 (UPDATE JOIN 성능 최적화)...")
        try:
            with engine.begin() as conn:
                conn.execute(text(
                    f"ALTER TABLE {target_table} ADD INDEX idx_{pk_column_name} (`{pk_column_name}`)"
                ))
            logger.info(f"  인덱스 생성 완료")
        except Exception as e:
            if '1061' in str(e):  # Duplicate key name → 이미 존재
                logger.info(f"  인덱스 이미 존재")
            else:
                raise

    # --------------------------------------------------------
    # Step 4-1: 임시 테이블 CREATE + executemany INSERT
    # --------------------------------------------------------
    logger.info(f"Step 4-1: 임시 테이블 생성 + INSERT 중...")

    # 매핑 결과를 튜플 리스트로 변환 (DataFrame 오버헤드 제거)
    rows = [
        (
            m.get(pk_column_name),
            nan_to_none(m.get('마케팅신업종대분류구분명')),
            nan_to_none(m.get('마케팅신업종중분류구분명')),
            nan_to_none(m.get('마케팅신업종세분류구분명')),
            nan_to_none(m.get('마케팅신업종세세분류구분명')),
            nan_to_none(m.get('마케팅신업종세세분류구분코드'))
        )
        for m in mappings
    ]

    with engine.begin() as conn:
        # DDL: 임시 테이블 생성 (PK 포함)
        conn.execute(text("""
            DROP TABLE IF EXISTS merchant_stage.temp_rule_updates
        """))
        conn.execute(text("""
            CREATE TABLE merchant_stage.temp_rule_updates (
                pk VARCHAR(255) NOT NULL,
                대분류 VARCHAR(255),
                중분류 VARCHAR(255),
                세분류 VARCHAR(255),
                세세분류 VARCHAR(255),
                세세코드 VARCHAR(255),
                PRIMARY KEY (pk)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci
        """))

    # executemany로 배치 INSERT (단일 커넥션 + batch_size=50000)
    insert_stmt = text("""
        INSERT INTO merchant_stage.temp_rule_updates (pk, 대분류, 중분류, 세분류, 세세분류, 세세코드)
        VALUES (:pk, :cat1, :cat2, :cat3, :cat4, :cat5)
    """)
    insert_batch_size = 50000
    insert_start = time.time()
    with engine.begin() as conn:
        for i in range(0, len(rows), insert_batch_size):
            batch = rows[i:i + insert_batch_size]
            params = [
                {'pk': r[0], 'cat1': r[1], 'cat2': r[2], 'cat3': r[3], 'cat4': r[4], 'cat5': r[5]}
                for r in batch
            ]
            conn.execute(insert_stmt, params)
    insert_elapsed = time.time() - insert_start
    logger.info(f"  INSERT 완료: {len(rows):,}건 ({insert_elapsed:.1f}초)")

    # --------------------------------------------------------
    # Step 4-2: UPDATE JOIN 실행
    # --------------------------------------------------------
    update_join_stmt = text(f"""
        UPDATE {target_table} AS m
        JOIN merchant_stage.temp_rule_updates AS tmp
            ON m.{pk_column_name} = tmp.pk
        SET
            m.마케팅신업종대분류구분명 = tmp.대분류,
            m.마케팅신업종중분류구분명 = tmp.중분류,
            m.마케팅신업종세분류구분명 = tmp.세분류,
            m.마케팅신업종세세분류구분명 = tmp.세세분류,
            m.마케팅신업종세세분류구분코드 = tmp.세세코드;
    """)

    logger.info(f"Step 4-2: UPDATE JOIN 실행 중...")
    update_start = time.time()
    with engine.begin() as conn:
        conn.execute(update_join_stmt)
    update_elapsed = time.time() - update_start
    logger.info(f"  UPDATE JOIN 완료 ({update_elapsed:.1f}초)")

    logger.info("DB 업데이트 완료.")


# ============================================================
# 메인 실행 함수 (노트북에서 호출용)
# ============================================================

# ============================================================
# 함수 1: run_category_mapping (메인 함수)
# ============================================================
def run_category_mapping(rule_filepath, target_table, chunk_size=10000, num_workers=None, engine=None):
    """
    전체 카테고리 매핑 프로세스 실행

    역할:
    - 노트북에서 호출하는 메인 함수
    - 전체 프로세스를 순서대로 실행

    실행 순서:
    1. 룰 파일 로드 및 인덱싱
    2. 가맹점 데이터 로드
    3. 멀티프로세싱으로 룰 매칭
    4. DB 업데이트

    Args:
        rule_filepath: 룰 엑셀 파일 경로
            예: './data/카테고리/[왓섭] KB 마케팅신업종 - 왓섭 카테고리 매핑로직 20260126.xlsx'
        target_table: 대상 테이블명 (필수)
            예: 'merchant_mart.kb_왓섭카테고리_매칭완료_mart_202507_ver4'
        chunk_size: 멀티프로세싱 청크 크기 (기본 10000건)
            - 너무 작으면 오버헤드 증가, 너무 크면 메모리 부족
        num_workers: 워커(병렬 프로세스) 수 (None이면 CPU 코어 수)
        engine: SQLAlchemy DB 엔진 (None이면 내부에서 생성)
            - 노트북에서 SSH 터널로 연결한 engine을 전달하면 해당 연결 사용
            - None이면 DB_URL을 사용해 새 연결 생성

    Returns:
        dict: 매핑 결과를 담은 딕셔너리
            {
                'all_mappings': list - 전체 매핑 결과 리스트 (DB UPDATE에 사용된 원본)
                'changes': DataFrame - 변경된 건만 담은 DataFrame (검수용)
                    컬럼: 가맹점번호, 가맹점명, 왓섭_카테고리코드,
                          기존_대분류, 신규_대분류, 기존_세세분류, 신규_세세분류, 변경유형
                'summary': dict - 변경 통계 요약
                    {
                        'total': 전체 매핑 건수,
                        'new': 신규 매핑 건수 (기존값 NULL → 값 부여),
                        'changed': 변경 건수 (기존값과 다른 값으로 변경),
                        'same': 동일 건수 (기존값과 동일)
                    }
            }

    사용 예시:
        from KB마케팅신업종_매칭_worker import run_category_mapping
        result = run_category_mapping('./data/룰파일.xlsx', engine=engine)
    """
    # 시작 시간 기록 (소요 시간 계산용)
    start_time = time.time()

    # --------------------------------------------------------
    # 파라미터 기본값 설정
    # --------------------------------------------------------
    # 워커 수가 None이면 CPU 코어 수 사용
    if num_workers is None:
        num_workers = cpu_count()

    # DB 엔진: 전달받은 engine이 있으면 사용, 없으면 NcpDB로 생성
    if engine is None:
        global _default_db_config
        if _default_db_config is None:
            _default_db_config = NcpDB()
            _default_db_config.__enter__()
        engine = _default_db_config.engine

    # 시작 로그
    logger.info("=" * 50)
    logger.info(f"대상 테이블: {target_table}")
    logger.info("=" * 50)

    # ========================================================
    # Step 1: 룰 로드 및 인덱싱
    # ========================================================
    logger.info("=" * 50)
    logger.info("Step 1: 룰 로드 및 인덱싱")
    logger.info("=" * 50)

    # 룰 파일을 로드하고 전처리/인덱싱
    common_rules, category_rules, rule_table = load_and_process_rules(rule_filepath, engine)

    # 룰 로드 실패 시 종료
    if common_rules is None:
        logger.error("룰 로드 실패. 프로세스를 종료합니다.")
        return

    # ========================================================
    # Step 2: 가맹점 데이터 로드
    # ========================================================
    logger.info("=" * 50)
    logger.info("Step 2: 가맹점 데이터 로드")
    logger.info("=" * 50)

    # 가맹점명 컬럼 자동 판별 (테이블에 따라 왓섭_가맹점명 또는 가맹점명)
    _schema, _tbl = parse_table_ref(target_table)
    with engine.connect() as conn:
        df_cols = pd.read_sql(text(
            f"SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE TABLE_SCHEMA = '{_schema}' "
            f"AND TABLE_NAME = '{_tbl}'"
        ), conn)
    existing_cols = set(df_cols['COLUMN_NAME'].tolist())

    if '왓섭_가맹점명' in existing_cols:
        name_select = '왓섭_가맹점명 as 가맹점명'
    elif '가맹점명' in existing_cols:
        name_select = '가맹점명'
    else:
        logger.error("가맹점명 컬럼을 찾을 수 없습니다 (왓섭_가맹점명 또는 가맹점명)")
        return

    # SQL 쿼리 작성
    # - 대상 테이블에서 직접 카테고리명 컬럼 조회 (온톨로지 JOIN 불필요)
    # - 기존 마케팅신업종 값도 함께 조회 (변경 내역 비교용)
    # 폐업여부: 리포트에서 폐업 가맹점 제외용
    closed_col = '폐업여부' if '폐업여부' in existing_cols else None
    query = f"""
        SELECT
            가맹점번호, {name_select}, 가맹점업종코드, 왓섭_카테고리코드,
            왓섭_대분류_카테고리명, 왓섭_중분류_카테고리명,
            왓섭_소분류_카테고리명, 왓섭_세분류_카테고리명, 왓섭_세세분류_카테고리명,
            마케팅신업종대분류구분명 as 기존_대분류,
            마케팅신업종중분류구분명 as 기존_중분류,
            마케팅신업종세분류구분명 as 기존_세분류,
            마케팅신업종세세분류구분명 as 기존_세세분류,
            마케팅신업종세세분류구분코드 as 기존_세세코드
            {', 폐업여부' if closed_col else ''}
        FROM {target_table}
        WHERE 왓섭_대분류_카테고리명 IS NOT NULL
    """

    # DB에서 가맹점 데이터 조회
    with engine.connect() as conn:
        total_cnt = pd.read_sql(text(f"SELECT COUNT(*) AS cnt FROM {target_table}"), conn)['cnt'].iloc[0]
        df_merchants = pd.read_sql(query, conn)

    excluded = total_cnt - len(df_merchants)
    logger.info(f"가맹점 로드 완료: 전체 {total_cnt:,}건 → 대상 {len(df_merchants):,}건 (카테고리 NULL 제외: {excluded:,}건)")

    # ========================================================
    # Step 3: 멀티프로세싱 매핑
    # ========================================================
    logger.info("=" * 50)
    logger.info(f"Step 3: 멀티프로세싱 매핑 (워커 {num_workers}개, 청크 {chunk_size:,}건)")
    logger.info("=" * 50)

    # DataFrame → 딕셔너리 리스트 변환 (멀티프로세싱 호환)
    merchants_list = df_merchants.to_dict('records')

    # --------------------------------------------------------
    # 청크 생성
    # --------------------------------------------------------
    # 전체 가맹점을 chunk_size 단위로 분할
    # 각 청크에 룰 데이터도 함께 전달 (워커가 독립적으로 처리)
    chunks = []
    for i in range(0, len(merchants_list), chunk_size):
        chunk = merchants_list[i:i + chunk_size]
        # (가맹점 청크, 공통 룰, 카테고리별 룰) 튜플로 저장
        chunks.append((chunk, common_rules, category_rules))

    logger.info(f"총 {len(chunks)}개 청크 생성")

    # --------------------------------------------------------
    # 멀티프로세싱 실행
    # --------------------------------------------------------
    all_mappings = []
    # fork context 사용: macOS spawn 기본값에서 한글 모듈명 pickle 실패 방지
    ctx = multiprocessing.get_context('fork')
    with ctx.Pool(num_workers) as pool:
        # imap: 청크를 순차적으로 워커에 분배하고 결과 수집
        # tqdm: 진행률 표시
        results = list(tqdm(
            pool.imap(apply_rules_optimized, chunks),
            total=len(chunks),
            desc="매핑 진행률"
        ))
        # 각 워커의 결과를 하나로 합침
        for result in results:
            all_mappings.extend(result)

    logger.info(f"매핑 완료: {len(all_mappings):,}건 매칭됨")

    # ========================================================
    # Step 3.5: 미매칭 폴백 처리
    # ========================================================
    matched_pks = {m['가맹점번호'] for m in all_mappings}
    unmatched_count = len(df_merchants) - len(matched_pks)

    if unmatched_count > 0:
        logger.info(f"미매칭 {unmatched_count:,}건 → 폴백 매핑 적용 중...")
        fallback_results, still_unmatched_df = _apply_fallback_mappings(df_merchants, matched_pks)

        if fallback_results:
            all_mappings.extend(fallback_results)
            logger.info(f"  폴백 매핑 완료: {len(fallback_results):,}건 추가")

        if not still_unmatched_df.empty:
            logger.warning(f"  폴백 후에도 미매칭: {len(still_unmatched_df):,}건")
        else:
            logger.info("  폴백 처리 후 미매칭 0건 — 전체 매핑 완료!")

        # ── 매핑 요청 리포트 생성 (사무직 전달용 — 임시매핑 + 미매칭 통합) ──
        _generate_mapping_request_report(
            fallback_results,
            still_unmatched_df if not still_unmatched_df.empty else None,
        )
    else:
        logger.info("미매칭 0건 — 전체 매핑 완료!")

    logger.info(f"최종 매핑: {len(all_mappings):,}건 / 대상 {len(df_merchants):,}건")

    # ========================================================
    # Step 4: DB 업데이트
    # ========================================================
    logger.info("=" * 50)
    logger.info("Step 4: DB 업데이트")
    logger.info("=" * 50)

    # 매핑 결과를 DB에 반영 (engine 전달)
    update_database_in_batches(all_mappings, '가맹점번호', target_table, engine=engine)

    # ========================================================
    # Step 5: 변경 내역 분석
    # ========================================================
    # --------------------------------------------------------
    # all_mappings의 키를 analyze_changes에서 기대하는 형식으로 변환
    # --------------------------------------------------------
    # update_database_in_batches에서 사용하는 키와 analyze_changes에서 사용하는 키 통일
    # 원본: 마케팅신업종대분류구분명 → 변환: 대분류 (analyze_changes용)
    mappings_for_analysis = []
    for m in all_mappings:
        mappings_for_analysis.append({
            'pk': m.get('가맹점번호'),
            '대분류': m.get('마케팅신업종대분류구분명'),
            '중분류': m.get('마케팅신업종중분류구분명'),
            '세분류': m.get('마케팅신업종세분류구분명'),
            '세세분류': m.get('마케팅신업종세세분류구분명'),
            '세세코드': m.get('마케팅신업종세세분류구분코드')
        })

    # 변경 내역 분석 실행
    change_result = analyze_changes(df_merchants, mappings_for_analysis)

    # ========================================================
    # Step 6: 임시 테이블 정리 및 완료
    # ========================================================
    with engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS merchant_stage.temp_rule_updates"))
        conn.execute(text(f"DROP TABLE IF EXISTS {rule_table}"))
    logger.info(f"임시 테이블 정리 완료: temp_rule_updates, {rule_table}")

    elapsed_time = time.time() - start_time
    logger.info("=" * 50)
    logger.info(f"전체 프로세스 완료! 소요 시간: {elapsed_time:.1f}초 ({elapsed_time/60:.1f}분)")
    logger.info("=" * 50)

    # --------------------------------------------------------
    # 결과 반환 (딕셔너리 형태)
    # --------------------------------------------------------
    # all_mappings: 전체 매핑 결과 (DB UPDATE용)
    # changes: 변경된 건만 담은 DataFrame (검수용)
    # summary: 변경 통계 요약
    return {
        'all_mappings': all_mappings,
        'changes': change_result['changes_df'],
        'summary': change_result['summary']
    }


# ============================================================
# 리소스 정리 함수
# ============================================================
def cleanup_db_connection():
    """
    모듈에서 생성한 NcpDB 연결을 정리합니다.
    프로그램 종료 시 자동으로 호출됩니다.
    """
    global _default_db_config
    if _default_db_config is not None:
        try:
            _default_db_config.__exit__(None, None, None)
            logger.info("NcpDB 연결 정리 완료")
        except Exception as e:
            logger.warning(f"NcpDB 연결 정리 중 오류: {e}")
        _default_db_config = None


# 프로그램 종료 시 자동 정리 등록
import atexit
atexit.register(cleanup_db_connection)
