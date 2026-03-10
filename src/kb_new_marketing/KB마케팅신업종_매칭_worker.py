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
#   - 포함 키워드: 패턴1 OR 패턴2 (SQL LIKE 문법, 하나라도 매칭되면 통과)
#   - 제외 키워드: 패턴1 OR 패턴2 (SQL LIKE 문법, 하나라도 매칭되면 탈락)
#   ※ 키워드에 %/_가 없으면 자동으로 %키워드% 처리 (하위호환)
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
import re
import time
# logging: 로그 출력용 (진행 상황 표시)
import logging
# multiprocessing: 병렬처리용
# macOS는 spawn이 기본이지만, 한글 모듈명 pickle 이슈로 fork context 사용
import multiprocessing
from multiprocessing import cpu_count
# defaultdict: 기본값이 있는 딕셔너리 (카테고리별 룰 그룹핑용)
from collections import Counter, defaultdict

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
from schemas import DB, TableNames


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
# 함수 2-1: _compile_like_pattern (SQL LIKE → 정규식 변환)
# ============================================================
def _compile_like_pattern(like_expr: str) -> re.Pattern:
    """SQL LIKE 패턴을 컴파일된 정규식으로 변환.

    지원 와일드카드:
      %  → 0개 이상 임의 문자 (SQL LIKE의 %)
      _  → 정확히 1개 임의 문자 (SQL LIKE의 _)

    하위호환: % 와 _ 가 모두 없는 기존 키워드는 자동으로 %키워드% 처리.
    예) '수학학원' → '%수학학원%' → '.*수학학원.*' (기존 substring 동작과 동일)
    """
    like_expr = like_expr.strip()
    # 하위호환: 와일드카드 없으면 %키워드%로 자동 감싸기
    if '%' not in like_expr and '_' not in like_expr:
        like_expr = f'%{like_expr}%'

    # SQL LIKE → regex 변환
    parts = []
    for ch in like_expr:
        if ch == '%':
            parts.append('.*')
        elif ch == '_':
            parts.append('.')
        else:
            parts.append(re.escape(ch))

    return re.compile('^' + ''.join(parts) + '$', re.DOTALL)


def _like_pattern_display(pattern: re.Pattern) -> str:
    """컴파일된 LIKE 패턴을 사람이 읽을 수 있는 원본 형태로 복원."""
    # ^.*수학학원.*$ → %수학학원%
    s = pattern.pattern
    if s.startswith('^'):
        s = s[1:]
    if s.endswith('$'):
        s = s[:-1]
    # .* → %, . → _ (역변환)
    result = []
    i = 0
    while i < len(s):
        if s[i:i+2] == '.*':
            result.append('%')
            i += 2
        elif s[i] == '.' and (i + 1 >= len(s) or s[i+1] != '*'):
            result.append('_')
            i += 1
        elif s[i] == '\\' and i + 1 < len(s):
            result.append(s[i+1])
            i += 2
        else:
            result.append(s[i])
            i += 1
    return ''.join(result)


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
        # 4단계: 포함 키워드 파싱 (SQL LIKE 패턴 지원)
        # --------------------------------------------------------
        # 엑셀에서 "하나로마트\n%수학%학원%" 형태로 들어옴
        # → _compile_like_pattern()으로 정규식 변환 후 tuple로 저장
        # %없는 기존 키워드는 자동으로 %키워드%로 처리 (하위호환)
        include_kw_raw = rule.get('포함 키워드')
        if pd.isna(include_kw_raw) or include_kw_raw == '':
            include_keywords = None
        elif isinstance(include_kw_raw, str):
            include_keywords = tuple(
                _compile_like_pattern(kw)
                for kw in include_kw_raw.split() if kw
            )
        elif isinstance(include_kw_raw, list):
            include_keywords = tuple(
                _compile_like_pattern(str(kw))
                for kw in include_kw_raw if kw
            )
        else:
            include_keywords = None

        # --------------------------------------------------------
        # 5단계: 제외 키워드 파싱 (SQL LIKE 패턴 지원)
        # --------------------------------------------------------
        exclude_kw_raw = rule.get('제외 키워드')
        if pd.isna(exclude_kw_raw) or exclude_kw_raw == '':
            exclude_keywords = None
        elif isinstance(exclude_kw_raw, str):
            exclude_keywords = tuple(
                _compile_like_pattern(kw)
                for kw in exclude_kw_raw.split() if kw
            )
        elif isinstance(exclude_kw_raw, list):
            exclude_keywords = tuple(
                _compile_like_pattern(str(kw))
                for kw in exclude_kw_raw if kw
            )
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
            '_include_keywords': include_keywords, # 포함 키워드 (tuple[re.Pattern])
            '_exclude_keywords': exclude_keywords, # 제외 키워드 (tuple[re.Pattern])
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
    table_name = f'{TableNames.RULE_TABLE_PREFIX}_{today_str}'
    rule_table_full = f'{DB.STAGE}.{table_name}'

    try:
        logger.info(f"필터링된 룰을 DB 테이블 '{rule_table_full}'에 업데이트합니다...")
        with engine.connect() as conn:
            df_rules.to_sql(table_name, con=conn, schema=DB.STAGE,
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
    3. 포함 키워드: 가맹점명이 포함 키워드 패턴 중 하나 이상에 매칭되어야 함 (SQL LIKE)
    4. 제외 키워드: 가맹점명이 제외 키워드 패턴 중 어느 것에도 매칭되지 않아야 함 (SQL LIKE)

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
    # 조건 3: 포함 키워드 검사 (SQL LIKE 패턴)
    # --------------------------------------------------------
    include_keywords = rule['_include_keywords']
    if include_keywords is not None:
        # any(): 하나라도 True면 True 반환
        # 가맹점명이 포함 키워드 패턴 중 하나라도 매칭되어야 통과
        if not any(kw.search(merchant_name) for kw in include_keywords):
            return False

    # --------------------------------------------------------
    # 조건 4: 제외 키워드 검사 (SQL LIKE 패턴)
    # --------------------------------------------------------
    exclude_keywords = rule['_exclude_keywords']
    if exclude_keywords is not None:
        # 가맹점명이 제외 키워드 패턴 중 하나라도 매칭되면 탈락
        if any(kw.search(merchant_name) for kw in exclude_keywords):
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
_FALLBACK_CSV = Path(__file__).resolve().parent.parent.parent / 'input' / 'fallback_mappings.csv'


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
                            fallback_detail_df=None, unmatched_detail_df=None,
                            diagnostics=None):
    """매핑 요청 리포트를 서식 적용하여 엑셀로 저장.

    타이틀, 요약, 조치 안내, 그룹 헤더, 색상 구분 등을 포함하여
    사무직 담당자가 바로 이해하고 조치할 수 있는 형태로 생성.

    Args:
        report_df: 카테고리별 요약 DataFrame (시트1, 진단 컬럼 포함)
        report_path: 저장 경로
        fallback_detail_df: 임시매핑 가맹점 개별 목록 DataFrame (시트2)
        unmatched_detail_df: 미매칭 가맹점 개별 목록 DataFrame (시트2)
        diagnostics: 카테고리별 진단 결과 리스트 (시트3 생성용)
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
    GROUP_DIAG_FILL = PatternFill(start_color="E8D5F5", end_color="E8D5F5", fill_type="solid")
    GROUP_FONT = Font(name="맑은 고딕", size=10, bold=True)
    HEADER_FONT = Font(name="맑은 고딕", size=10, bold=True)
    DATA_FONT = Font(name="맑은 고딕", size=10)
    FILL_TEMP = PatternFill(start_color="DAEEF3", end_color="DAEEF3", fill_type="solid")
    FILL_UNMATCHED = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")
    CENTER = Alignment(horizontal="center", vertical="center")
    LEFT_CENTER = Alignment(horizontal="left", vertical="center")
    RIGHT_CENTER = Alignment(horizontal="right", vertical="center")
    WRAP_LEFT = Alignment(horizontal="left", vertical="top", wrap_text=True)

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
    num_cols = 17  # A ~ Q (진단 3컬럼 추가)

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
    # O-Q: 진단 정보
    ws.merge_cells("O13:Q13")
    c = ws.cell(row=13, column=15, value="진단 정보 (원인 분석)")
    c.font, c.fill, c.alignment, c.border = GROUP_FONT, GROUP_DIAG_FILL, CENTER, THIN_BORDER
    for col in range(16, 18):
        ws.cell(row=13, column=col).border = THIN_BORDER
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
        ("미매칭 원인", GROUP_DIAG_FILL),
        ("해결 가이드", GROUP_DIAG_FILL),
        ("비고(합의사항)", GROUP_DIAG_FILL),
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
                  '마케팅신업종_세세코드', '가맹점수',
                  '미매칭_원인', '해결_가이드', '비고_합의사항']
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
            if col in ('해결_가이드', '비고_합의사항'):
                c.alignment = WRAP_LEFT
            elif col == '가맹점수':
                c.number_format = '#,##0'
                c.alignment = RIGHT_CENTER
            else:
                c.alignment = LEFT_CENTER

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
    col_widths = [12, 40, 40, 14, 18, 22, 14, 14, 12, 18, 14, 16, 10, 12,
                  18, 50, 40]  # O: 미매칭 원인, P: 해결 가이드, Q: 비고
    for idx, w in enumerate(col_widths):
        ws.column_dimensions[get_column_letter(idx + 1)].width = w

    # ── 틀 고정 & 자동 필터 ──
    ws.freeze_panes = "A15"
    last_row = data_start + len(report_df) - 1
    if last_row >= data_start:
        ws.auto_filter.ref = f"A14:Q{last_row}"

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

    # ── 시트3: 룰 진단 상세 (카테고리당 1행 통합) ──
    if diagnostics:
        diag_detail_rows = []
        for d in diagnostics:
            ck = d['category_key']
            ws_cat = '>'.join(str(v) for v in ck if v)

            # 업종코드 분포 문자열
            code_dist = d.get('code_distribution', [])
            code_dist_str = ' / '.join(
                f"{code}({cnt:,}건)" for code, cnt in code_dist
            ) if code_dist else ''

            # 실패 원인 요약 (패턴 조합)
            fc = d.get('failure_counts', {})
            cause_parts = []
            for pattern, cnt in sorted(fc.items(), key=lambda x: -x[1]):
                cause_parts.append(f"{_PATTERN_KO.get(pattern, pattern)}({cnt}개 룰)")
            cause_summary = (', '.join(cause_parts) if cause_parts
                             else _PATTERN_KO.get(d.get('diagnosis_pattern', ''), ''))

            # 관련 룰ID (공통 룰 제외, 숫자 순 정렬)
            _common_ids = d.get('common_rule_ids', set())
            rule_ids = sorted(
                set(str(fr['룰ID']) for fr in d.get('failed_rules', [])
                    if fr.get('룰ID') and str(fr['룰ID']) not in _common_ids),
                key=lambda x: int(x) if x.isdigit() else float('inf'),
            )

            diag_detail_rows.append({
                '처리상태': d['status'],
                '왓섭_카테고리': ws_cat,
                '가맹점수': d.get('merchant_count', 0),
                '업종코드 분포': code_dist_str,
                '실패 원인 요약': cause_summary,
                '조치 방법': d.get('action_summary', ''),
                '관련 룰ID': ', '.join(rule_ids),
                '비고': d.get('bigo_notes', ''),
            })

        if diag_detail_rows:
            ws3 = wb.create_sheet(title="룰 진단 상세")
            diag_cols = ['처리상태', '왓섭_카테고리', '가맹점수', '업종코드 분포',
                         '실패 원인 요약', '조치 방법', '관련 룰ID', '비고']
            diag_widths = [10, 40, 12, 40, 30, 55, 18, 40]

            # 헤더
            for ci, col_name in enumerate(diag_cols, 1):
                c = ws3.cell(row=1, column=ci, value=col_name)
                c.font = HEADER_FONT
                c.alignment = CENTER
                c.border = THIN_BORDER
                if col_name in ('처리상태', '가맹점수'):
                    c.fill = GROUP_ETC_FILL
                elif col_name.startswith('왓섭'):
                    c.fill = GROUP_WATSUB_FILL
                elif col_name == '관련 룰ID':
                    c.fill = GROUP_MKT_FILL
                else:
                    c.fill = GROUP_DIAG_FILL

            # 데이터
            for i, drow in enumerate(diag_detail_rows):
                r = 2 + i
                status = drow.get('처리상태', '')
                row_fill = FILL_TEMP if status == '임시매핑' else FILL_UNMATCHED
                for ci, col_name in enumerate(diag_cols, 1):
                    val = drow.get(col_name, '')
                    c = ws3.cell(row=r, column=ci, value=val)
                    c.font = DATA_FONT
                    c.fill = row_fill
                    c.border = THIN_BORDER
                    if col_name in ('조치 방법', '비고', '업종코드 분포', '실패 원인 요약'):
                        c.alignment = WRAP_LEFT
                    elif col_name == '가맹점수':
                        c.number_format = '#,##0'
                        c.alignment = RIGHT_CENTER
                    else:
                        c.alignment = LEFT_CENTER

            # 너비
            for ci, w in enumerate(diag_widths, 1):
                ws3.column_dimensions[get_column_letter(ci)].width = w

            # 틀 고정 & 자동 필터
            ws3.freeze_panes = "A2"
            diag_last = 1 + len(diag_detail_rows)
            ws3.auto_filter.ref = f"A1:{get_column_letter(len(diag_cols))}{diag_last}"

    # ── 시트4: 매핑 로직 안내 ──
    ws_guide = wb.create_sheet(title="매핑 로직 안내")

    GUIDE_TITLE_FONT = Font(name='맑은 고딕', size=14, bold=True)
    GUIDE_SECTION_FONT = Font(name='맑은 고딕', size=11, bold=True, color='FFFFFF')
    GUIDE_BODY_FONT = Font(name='맑은 고딕', size=10)
    GUIDE_BODY_BOLD = Font(name='맑은 고딕', size=10, bold=True)
    GUIDE_SECTION_FILL = PatternFill('solid', fgColor='4472C4')
    GUIDE_SUBSEC_FILL = PatternFill('solid', fgColor='D6E4F0')
    GUIDE_EXAMPLE_FILL = PatternFill('solid', fgColor='FFF2CC')
    GUIDE_WRAP = Alignment(horizontal='left', vertical='top', wrap_text=True)
    GUIDE_SUBSEC_FONT = Font(name='맑은 고딕', size=10, bold=True)

    ws_guide.column_dimensions['A'].width = 4
    ws_guide.column_dimensions['B'].width = 22
    ws_guide.column_dimensions['C'].width = 70
    ws_guide.column_dimensions['D'].width = 50

    r = 1
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='마케팅신업종 매핑 로직 안내서')
    c.font = GUIDE_TITLE_FONT
    c.alignment = Alignment(horizontal='left', vertical='center')

    r = 3
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='1. 매핑 개요')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    overview_items = [
        ('목적', '왓섭 5단계 카테고리(대>중>소>세>세세) → KB 마케팅신업종 4단계 분류로 자동 매핑'),
        ('매핑 방식', '엑셀 매핑 문서의 룰(조건)을 기반으로 자동 분류합니다.\n'
                    '하나의 왓섭 카테고리에 여러 룰이 있을 수 있으며,\n'
                    '가맹점의 업종코드와 가맹점명을 조건으로 세분화합니다.'),
        ('처리 순서', '① 룰 매칭 시도 → ② 실패 시 폴백(임시) 매핑 → ③ 그래도 실패 시 미매칭 처리'),
    ]
    for i, (label, desc) in enumerate(overview_items):
        r = 5 + i
        c = ws_guide.cell(row=r, column=2, value=label)
        c.font = GUIDE_BODY_BOLD
        c.alignment = GUIDE_WRAP
        c = ws_guide.cell(row=r, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP

    r = 9
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='2. 룰 매칭 조건 (4가지 AND 조건)')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    r = 11
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2,
                      value='모든 조건은 AND로 연결됩니다. 즉, 4가지 조건을 모두 만족해야 해당 룰에 매칭됩니다.')
    c.font = GUIDE_BODY_FONT
    c.alignment = GUIDE_WRAP

    conditions = [
        ('① 포함 업종코드', '가맹점의 업종코드가 룰에 지정된 목록에 있어야 합니다.',
         '룰: 포함코드=[4108, 5200]\n가맹점 업종코드: 4108 → ✅ 통과\n가맹점 업종코드: 6300 → ❌ 탈락',
         '조건이 비어있으면(없으면) 모든 업종코드 통과', 50),
        ('② 제외 업종코드', '가맹점의 업종코드가 룰에 지정된 제외 목록에 없어야 합니다.',
         '룰: 제외코드=[9999]\n가맹점 업종코드: 4108 → ✅ 통과\n가맹점 업종코드: 9999 → ❌ 탈락',
         '조건이 비어있으면 제외 없이 모두 통과', 50),
        ('③ 포함 키워드', '가맹점명이 룰에 지정된 키워드 패턴 중 하나라도 매칭되어야 합니다.\n'
         'SQL LIKE 문법 지원: %=임의문자열, _=임의1글자. %없으면 자동 %키워드% 처리.\n'
         '(패턴 문법 상세는 아래 섹션 6 참조)',
         '룰: 포함키워드=[%마트%, 슈퍼%]\n가맹점명: "하나로마트 강남점" → ✅ (%마트% 매칭)\n'
         '가맹점명: "스타벅스 역삼점" → ❌ (매칭 패턴 없음)\n'
         '룰: 포함키워드=[수학학원%]\n가맹점명: "수학학원 강남" → ✅\n가맹점명: "OO수학학원" → ❌',
         '조건이 비어있으면 모든 가맹점명 통과 (디폴트 룰)', 90),
        ('④ 제외 키워드', '가맹점명이 룰에 지정된 제외 키워드 패턴 중 하나라도 매칭되면 탈락합니다.\n'
         'SQL LIKE 문법 지원: %=임의문자열, _=임의1글자. %없으면 자동 %키워드% 처리.\n'
         '(패턴 문법 상세는 아래 섹션 6 참조)',
         '룰: 제외키워드=[%배달%, %포장%]\n가맹점명: "하나로마트 강남점" → ✅ 통과\n'
         '가맹점명: "배달의민족 강남" → ❌ (%배달% 매칭으로 탈락)',
         '가맹점명이 제외 키워드 패턴에 매칭되면 해당 룰에서 제외됨', 60),
    ]
    for i, (title, desc, example, note, example_height) in enumerate(conditions):
        base_r = 13 + i * 4
        # 소제목
        ws_guide.merge_cells(f'B{base_r}:D{base_r}')
        c = ws_guide.cell(row=base_r, column=2, value=title)
        c.font = GUIDE_SUBSEC_FONT
        c.fill = GUIDE_SUBSEC_FILL
        c.alignment = GUIDE_WRAP
        # 설명
        c = ws_guide.cell(row=base_r + 1, column=2, value='설명')
        c.font = GUIDE_BODY_BOLD
        c = ws_guide.cell(row=base_r + 1, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[base_r + 1].height = 45 if i >= 2 else None  # 키워드 설명은 3줄
        # 예시
        c = ws_guide.cell(row=base_r + 2, column=2, value='예시')
        c.font = GUIDE_BODY_BOLD
        ws_guide.merge_cells(f'C{base_r + 2}:D{base_r + 2}')
        c = ws_guide.cell(row=base_r + 2, column=3, value=example)
        c.font = GUIDE_BODY_FONT
        c.fill = GUIDE_EXAMPLE_FILL
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[base_r + 2].height = example_height
        # 비고
        c = ws_guide.cell(row=base_r + 3, column=2, value='참고')
        c.font = GUIDE_BODY_BOLD
        c = ws_guide.cell(row=base_r + 3, column=3, value=note)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP

    # ── 섹션 3: 룰 우선순위 ──
    r = 30
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='3. 룰 매칭 우선순위')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    priority_items = [
        ('룰 종류',
         '매핑 룰은 두 종류가 있습니다:\n'
         '• 카테고리 전용 룰: 특정 왓섭 카테고리에만 적용 (매핑문서에 카테고리가 지정된 룰)\n'
         '• 공통 룰: 모든 카테고리에 적용 (매핑문서에서 카테고리 칸이 비어있는 룰)'),
        ('매칭 순서',
         '① 해당 가맹점의 왓섭 카테고리에 맞는 카테고리 전용 룰을 먼저 검사합니다.\n'
         '② 전용 룰에서 매칭되지 않으면 공통 룰을 검사합니다.\n'
         '③ 두 종류 모두에서 매칭되면, 룰ID가 더 낮은(작은 숫자) 룰이 최종 적용됩니다.'),
        ('룰ID 우선순위',
         '룰ID 숫자가 작을수록 우선순위가 높습니다.\n'
         '같은 카테고리에 여러 룰이 있으면 룰ID가 가장 작은 룰부터 검사하고,\n'
         '4가지 조건(업종코드+키워드)을 모두 통과하는 첫 번째 룰이 최종 결과가 됩니다.'),
        ('진단 시 유의사항',
         '"룰 진단 상세" 시트에 공통 룰 ID(예: 1, 2)가 관련 룰로 표시될 수 있습니다.\n'
         '공통 룰은 모든 카테고리에 대해 검사되므로, 해당 카테고리 전용 룰과\n'
         '공통 룰의 실패 원인이 함께 표시됩니다.'),
    ]
    for i, (label, desc) in enumerate(priority_items):
        r = 32 + i
        c = ws_guide.cell(row=r, column=2, value=label)
        c.font = GUIDE_BODY_BOLD
        c.alignment = GUIDE_WRAP
        ws_guide.merge_cells(f'C{r}:D{r}')
        c = ws_guide.cell(row=r, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[r].height = 55

    # ── 섹션 4: 폴백(임시) 매핑 ──
    r = 37
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='4. 폴백(임시) 매핑이란?')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    fallback_items = [
        ('폴백 매핑', '룰 매칭에 실패한 가맹점에 대해, 왓섭 카테고리 기준으로\n'
                     '미리 정의된 임시 매핑(fallback_mappings.csv)을 적용합니다.'),
        ('임시매핑 의미', '개발팀이 임시로 지정한 매핑이므로, 정식 룰로 전환이 필요합니다.\n'
                       '→ 이 리포트의 "매핑 요청 현황" 시트에 임시매핑 건이 표시됩니다.'),
        ('미매칭', '폴백 매핑으로도 분류되지 않는 건입니다.\n'
                  '→ 매핑 룰 자체를 신규 등록해야 합니다.'),
    ]
    for i, (label, desc) in enumerate(fallback_items):
        r = 39 + i
        c = ws_guide.cell(row=r, column=2, value=label)
        c.font = GUIDE_BODY_BOLD
        c.alignment = GUIDE_WRAP
        ws_guide.merge_cells(f'C{r}:D{r}')
        c = ws_guide.cell(row=r, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[r].height = 40

    # ── 섹션 5: 진단 패턴별 해결 방법 ──
    r = 43
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='5. 진단 패턴별 해결 방법')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    patterns = [
        ('매핑 룰 없음', '해당 왓섭 카테고리에 대응하는 매핑 룰이 없습니다.',
         '매핑 엑셀에 해당 카테고리에 대한 신규 룰을 등록해 주세요.'),
        ('포함 업종코드 미매칭', '가맹점의 업종코드가 어떤 룰의 포함 업종코드 목록에도 없습니다.',
         '해당 업종코드를 기존 룰의 포함 목록에 추가하거나,\n업종코드 조건 없는 디폴트 룰을 추가해 주세요.'),
        ('제외 업종코드 탈락', '가맹점의 업종코드가 룰의 제외 업종코드 목록에 해당합니다.',
         '제외 업종코드 목록을 재검토하여, 해당 업종코드의 제외가 적절한지 확인해 주세요.'),
        ('포함 키워드 미매칭', '가맹점명이 어떤 룰의 포함 키워드 패턴에도 매칭되지 않습니다.\n'
         '(SQL LIKE 문법: %=임의문자열, _=임의1글자)',
         '키워드 조건 없는 디폴트 룰을 추가하거나,\n해당 유형의 가맹점명에 맞는 키워드 패턴을 기존 룰에 추가해 주세요.\n'
         '예) %마트%, 수학학원%, %수학%학원%'),
        ('제외 키워드 탈락', '가맹점명이 룰의 제외 키워드 패턴에 매칭되어 제외되었습니다.\n'
         '(SQL LIKE 문법: %=임의문자열, _=임의1글자)',
         '제외 키워드 패턴이 과도하게 넓은 범위를 차단하고 있는지 검토해 주세요.\n'
         '필요시 제외 키워드를 삭제하거나 더 구체적인 패턴으로 변경해 주세요.'),
        ('복합 원인', '하나의 카테고리에 여러 룰이 있고, 각 룰의 실패 원인이 서로 다릅니다.\n'
         '(예: 일부 룰은 업종코드 미등록, 일부 룰은 키워드 불일치)',
         '"룰 진단 상세" 시트의 "조치 방법"에 우선순위가 표시됩니다.\n'
         '1순위부터 순서대로 조치해 주세요.\n'
         '일반적으로 키워드 범위 확대 → 업종코드 추가 순서를 권장합니다.'),
    ]
    for i, (pattern_name, cause, solution) in enumerate(patterns):
        base_r = 45 + i * 3
        ws_guide.merge_cells(f'B{base_r}:B{base_r + 1}')
        c = ws_guide.cell(row=base_r, column=2, value=pattern_name)
        c.font = GUIDE_SUBSEC_FONT
        c.fill = GUIDE_SUBSEC_FILL
        c.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)
        c = ws_guide.cell(row=base_r, column=3, value=cause)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        c = ws_guide.cell(row=base_r, column=4, value='원인')
        c.font = GUIDE_BODY_BOLD
        c.alignment = CENTER
        c = ws_guide.cell(row=base_r + 1, column=3, value=solution)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        c = ws_guide.cell(row=base_r + 1, column=4, value='▶ 조치')
        c.font = GUIDE_BODY_BOLD
        c.alignment = CENTER
        ws_guide.row_dimensions[base_r + 1].height = 40

    # ── 섹션 6: 키워드 패턴(SQL LIKE) 문법 안내 ──
    r = 64
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='6. 키워드 패턴(SQL LIKE) 문법 안내')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    r = 66
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2,
                      value='포함/제외 키워드에 SQL LIKE 스타일의 와일드카드 패턴을 사용할 수 있습니다.\n'
                            '% 기호가 없는 기존 키워드는 자동으로 %키워드%로 처리되어 기존과 동일하게 동작합니다.')
    c.font = GUIDE_BODY_FONT
    c.alignment = GUIDE_WRAP
    ws_guide.row_dimensions[r].height = 35

    # 와일드카드 기호 설명 테이블 헤더
    r = 68
    for col_idx, header in enumerate(['기호', '의미', '예시'], start=2):
        c = ws_guide.cell(row=r, column=col_idx, value=header)
        c.font = GUIDE_SUBSEC_FONT
        c.fill = GUIDE_SUBSEC_FILL
        c.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)

    like_symbols = [
        ('%', '0개 이상의 임의 문자열', '%마트% → "하나로마트 강남점" ✅  "마트" ✅  "스타벅스" ❌'),
        ('_', '정확히 1개의 임의 글자', '%수학_원% → "수학학원" ✅  "수학교원" ✅  "수학원" ❌'),
        ('(없음)', '자동으로 %키워드% 처리\n(하위호환)', '마트 → %마트%와 동일하게 동작'),
    ]
    for i, (symbol, meaning, example) in enumerate(like_symbols):
        row = r + 1 + i
        c = ws_guide.cell(row=row, column=2, value=symbol)
        c.font = Font(name='맑은 고딕', size=12, bold=True)
        c.alignment = Alignment(horizontal='center', vertical='center')
        c = ws_guide.cell(row=row, column=3, value=meaning)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        c = ws_guide.cell(row=row, column=4, value=example)
        c.font = GUIDE_BODY_FONT
        c.fill = GUIDE_EXAMPLE_FILL
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[row].height = 30

    # 실전 패턴 예시
    r = 73
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='실전 패턴 예시')
    c.font = GUIDE_SUBSEC_FONT
    c.fill = GUIDE_SUBSEC_FILL
    c.alignment = GUIDE_WRAP

    # 실전 예시 테이블 헤더
    r = 74
    for col_idx, header in enumerate(['패턴', '설명', '매칭 결과'], start=2):
        c = ws_guide.cell(row=r, column=col_idx, value=header)
        c.font = GUIDE_SUBSEC_FONT
        c.fill = GUIDE_SUBSEC_FILL
        c.alignment = Alignment(horizontal='center', vertical='center', wrap_text=True)

    like_examples = [
        ('%수학학원%', '가맹점명 어디에든 "수학학원"이 포함',
         '"OO수학학원 강남" ✅  "수학학원" ✅  "영어학원" ❌'),
        ('수학학원%', '"수학학원"으로 시작하는 가맹점명',
         '"수학학원 강남" ✅  "OO수학학원" ❌'),
        ('%수학학원', '"수학학원"으로 끝나는 가맹점명',
         '"OO수학학원" ✅  "수학학원 강남" ❌'),
        ('%수학%학원%', '"수학"과 "학원"이 순서대로 포함',
         '"수학전문학원" ✅  "수학 교육 학원" ✅  "영어학원" ❌'),
        ('수학학원', '% 없으면 자동 %수학학원% 처리',
         '"OO수학학원 강남" ✅  (기존과 동일)'),
    ]
    for i, (pattern, desc, result) in enumerate(like_examples):
        row = r + 1 + i
        c = ws_guide.cell(row=row, column=2, value=pattern)
        c.font = Font(name='Consolas', size=10, bold=True)
        c.alignment = Alignment(horizontal='center', vertical='center')
        c = ws_guide.cell(row=row, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        c = ws_guide.cell(row=row, column=4, value=result)
        c.font = GUIDE_BODY_FONT
        c.fill = GUIDE_EXAMPLE_FILL
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[row].height = 25

    # ── 섹션 7: 리포트 시트 구성 안내 ──
    r = 81
    ws_guide.merge_cells(f'B{r}:D{r}')
    c = ws_guide.cell(row=r, column=2, value='7. 리포트 시트 구성 안내')
    c.font = GUIDE_SECTION_FONT
    c.fill = GUIDE_SECTION_FILL
    c.alignment = CENTER

    sheet_guide = [
        ('시트1: 매핑 요청 현황', '카테고리별 요약 — 가맹점수, 매핑 결과, 실패 원인 요약,\n'
                               '조치 방법(우선순위 포함), 비고(합의사항)를 한눈에 확인'),
        ('시트2: 가맹점 목록', '개별 가맹점 상세 — 어떤 가맹점이 임시매핑/미매칭인지\n'
                            '가맹점번호, 가맹점명, 업종코드, 왓섭 카테고리, KB 매핑 결과 확인'),
        ('시트3: 룰 진단 상세', '카테고리별 통합 진단 — 업종코드 분포, 실패 원인 요약,\n'
                             '조치 방법(우선순위), 관련 룰ID를 카테고리당 1행으로 정리'),
        ('시트4: 매핑 로직 안내', '본 시트 — 매핑 방식, 룰 우선순위, 키워드 패턴 문법, 진단 패턴 설명'),
    ]
    for i, (sheet_name, desc) in enumerate(sheet_guide):
        r = 83 + i
        c = ws_guide.cell(row=r, column=2, value=sheet_name)
        c.font = GUIDE_BODY_BOLD
        c.alignment = GUIDE_WRAP
        ws_guide.merge_cells(f'C{r}:D{r}')
        c = ws_guide.cell(row=r, column=3, value=desc)
        c.font = GUIDE_BODY_FONT
        c.alignment = GUIDE_WRAP
        ws_guide.row_dimensions[r].height = 35

    # 시트4 인쇄 설정
    ws_guide.sheet_properties.pageSetUpPr = None
    ws_guide.print_area = 'A1:D87'

    wb.save(report_path)


def _generate_mapping_request_report(fallback_results, still_unmatched_df=None,
                                     diagnostics=None):
    """매핑 요청 리포트 생성 (사무직 전달용 — 임시매핑 + 미매칭 통합 + 진단).

    하나의 엑셀 파일에 두 종류를 합쳐서 생성:
    - 임시매핑: 개발자가 임시로 매핑한 건 → 정식 룰 반영 요청
    - 미매칭:   매핑 자체가 안 된 건 → 매핑 작성 요청

    '상태' 컬럼으로 구분: "임시매핑" / "미매칭"

    Args:
        fallback_results: 폴백 매핑 결과 리스트 (임시매핑 건)
        still_unmatched_df: 폴백으로도 안 된 미매칭 DataFrame (없으면 None)
        diagnostics: 카테고리별 진단 결과 리스트 (없으면 None)
    """
    report_path = Path(__file__).resolve().parent.parent.parent / 'reports' / '마케팅신업종_매핑_요청_리포트.xlsx'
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

    # ── 2) 미매칭 건 ── (폐업 가맹점은 SELECT 단계에서 이미 제외됨)
    if still_unmatched_df is not None and not still_unmatched_df.empty:
        active_df = still_unmatched_df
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

    # ── 진단 정보 머지 (diagnostics가 있으면) ──
    if diagnostics:
        diag_rows = []
        for d in diagnostics:
            ck = d['category_key']
            diag_rows.append({
                '상태': d['status'],
                '왓섭_대분류': ck[0] or '',
                '왓섭_중분류': ck[1] or '',
                '왓섭_소분류': ck[2] or '',
                '왓섭_세분류': ck[3] or '',
                '왓섭_세세분류': ck[4] or '',
                '미매칭_원인': ', '.join(
                    f"{_PATTERN_KO.get(p, p)}({c}개 룰)"
                    for p, c in sorted(d.get('failure_counts', {}).items(),
                                       key=lambda x: -x[1])
                ) or _PATTERN_KO.get(d['diagnosis_pattern'], ''),
                '해결_가이드': d.get('action_summary', '') or d.get('resolution_guide', ''),
                '비고_합의사항': d.get('bigo_notes', ''),
            })
        diag_df = pd.DataFrame(diag_rows)
        join_cols = ['상태', '왓섭_대분류', '왓섭_중분류', '왓섭_소분류',
                     '왓섭_세분류', '왓섭_세세분류']
        report_df = report_df.merge(
            diag_df[join_cols + ['미매칭_원인', '해결_가이드', '비고_합의사항']],
            on=join_cols, how='left',
        )
        report_df[['미매칭_원인', '해결_가이드', '비고_합의사항']] = (
            report_df[['미매칭_원인', '해결_가이드', '비고_합의사항']].fillna('')
        )
    else:
        report_df['미매칭_원인'] = ''
        report_df['해결_가이드'] = ''
        report_df['비고_합의사항'] = ''

    # 가맹점 개별 목록 준비
    fallback_detail_df = pd.DataFrame(fallback_results) if fallback_results else None
    # 미매칭: 폐업 가맹점은 SELECT 단계에서 이미 제외됨
    unmatched_detail_df = None
    if still_unmatched_df is not None and not still_unmatched_df.empty:
        unmatched_detail_df = still_unmatched_df

    _write_formatted_report(report_df, report_path,
                            fallback_detail_df=fallback_detail_df,
                            unmatched_detail_df=unmatched_detail_df,
                            diagnostics=diagnostics)
    temp_cnt = sum(1 for p in parts if '임시매핑' in p['상태'].values)
    unmatch_cnt = len(report_df[report_df['상태'] == '미매칭']) if '상태' in report_df.columns else 0
    total_merchants = report_df['가맹점수'].sum()
    logger.info(f"  매핑 요청 리포트 저장: {report_path}")
    logger.info(f"    임시매핑 {len(report_df[report_df['상태'] == '임시매핑'])}건 + 미매칭 {unmatch_cnt}건 = 총 {len(report_df)}건 ({total_merchants:,} 가맹점)")


# ============================================================
# 폴백/미매칭 진단 함수 — 리포트 원인 분석용
# ============================================================
_PATTERN_KO = {
    'NO_RULES': '이 카테고리에 매핑 룰 없음',
    'INCLUDE_CODE_FAIL': '구업종코드가 룰에 미등록',
    'EXCLUDE_CODE_FAIL': '구업종코드가 룰에서 제외됨',
    'INCLUDE_KW_FAIL': '가맹점명에 필수 키워드 없음',
    'EXCLUDE_KW_FAIL': '가맹점명에 제외 키워드 포함됨',
}


def _extract_bigo_annotations(bigo_text):
    """비고 텍스트에서 [KB]/[WS] 태그를 파싱하여 합의 내용 추출."""
    if not bigo_text or pd.isna(bigo_text):
        return ''
    text = str(bigo_text).strip()
    if not text:
        return ''
    return text


def _build_resolution_guide(pattern, failed_rules, merchant):
    """패턴별 해결 가이드 텍스트 생성.

    사무직 담당자가 매핑문서를 수정할 때 바로 참고할 수 있도록
    구체적인 상황 설명과 조치 방법을 안내합니다.
    """
    raw_code = merchant.get('가맹점업종코드')
    m_code = str(raw_code) if raw_code and not pd.isna(raw_code) and str(raw_code).strip() else ''
    m_name = str(merchant.get('가맹점명', '') or '')
    has_code = bool(m_code)

    if pattern == 'NO_RULES':
        guide = (
            "이 왓섭 카테고리에 해당하는 매핑 룰이 아직 없습니다.\n"
            "▶ 조치: 매핑문서 '카테고리매핑_취합본_수정' 시트에 이 카테고리에 대한 새 룰을 추가해 주세요."
        )
    elif pattern == 'INCLUDE_CODE_FAIL':
        if has_code:
            guide = (
                f"이 카테고리에 룰은 있지만, 가맹점의 구업종코드({m_code})가 룰에 등록되어 있지 않습니다.\n"
                f"▶ 조치 A: 매핑문서에서 이 카테고리 룰의 '구업종코드(포함)' 셀에 {m_code}를 추가해 주세요.\n"
                f"▶ 조치 B: 또는 구업종코드 칸을 비워서 모든 업종코드를 허용하는 디폴트 룰을 만들어 주세요."
            )
        else:
            guide = (
                "이 카테고리에 룰은 있지만, 가맹점에 구업종코드가 없어서 매칭되지 않았습니다.\n"
                "▶ 조치: 매핑문서에서 이 카테고리에 구업종코드 칸을 비워둔 디폴트 룰을 추가해 주세요.\n"
                "  (구업종코드가 비어있는 룰은 업종코드와 상관없이 카테고리만으로 매핑됩니다)"
            )
    elif pattern == 'EXCLUDE_CODE_FAIL':
        guide = (
            f"가맹점의 구업종코드({m_code})가 룰의 '구업종코드(제외)' 목록에 포함되어 제외되었습니다.\n"
            f"▶ 조치 A: 매핑문서에서 해당 룰의 '구업종코드(제외)' 셀에서 {m_code}를 삭제해 주세요.\n"
            f"▶ 조치 B: 또는 이 업종코드를 위한 별도 룰을 새로 추가해 주세요."
        )
    elif pattern == 'INCLUDE_KW_FAIL':
        guide = (
            f"이 카테고리에 룰은 있지만, 가맹점명 '{m_name}'이 룰의 포함 키워드 패턴에 매칭되지 않습니다.\n"
            f"▶ 조치 A: 매핑문서에서 해당 룰의 '키워드(포함)' 셀에 관련 키워드 패턴을 추가해 주세요.\n"
            f"  (SQL LIKE 문법: %=임의문자열, _=임의1글자. %없으면 자동 %키워드% 처리)\n"
            f"▶ 조치 B: 또는 키워드 칸을 비워서 모든 가맹점명을 허용하는 디폴트 룰을 만들어 주세요."
        )
    elif pattern == 'EXCLUDE_KW_FAIL':
        guide = (
            f"가맹점명 '{m_name}'이 룰의 '키워드(제외)' 패턴에 매칭되어 제외되었습니다.\n"
            f"▶ 조치 A: 매핑문서에서 해당 룰의 '키워드(제외)' 셀의 패턴을 수정해 주세요.\n"
            f"  (SQL LIKE 문법: %=임의문자열, _=임의1글자. %없으면 자동 %키워드% 처리)\n"
            f"▶ 조치 B: 또는 이 가맹점을 위한 예외 룰을 새로 추가해 주세요."
        )
    else:
        guide = '원인 분석이 필요합니다.'

    if failed_rules:
        rule_ids = [str(r['룰ID']) for r in failed_rules if r.get('룰ID')]
        if rule_ids:
            guide += f"\n▶ 관련 룰ID: {', '.join(rule_ids[:10])}"

    return guide


def _build_action_summary(failure_counts, failed_rules, merchant,
                          common_rule_ids=None):
    """실패 패턴 조합을 분석하여 사무직용 통합 조치 요약 생성.

    복합 원인(구업종코드 + 키워드 등)일 때 우선순위를 명시하여
    작업자가 매핑문서에서 무엇부터 수정해야 하는지 바로 알 수 있게 한다.
    """
    _common_ids = common_rule_ids or set()
    patterns = set(failure_counts.keys())
    raw_code = merchant.get('가맹점업종코드')
    m_code = str(raw_code).strip() if raw_code and not pd.isna(raw_code) and str(raw_code).strip() else ''
    m_code_display = m_code if m_code else '(없음)'

    if not patterns:
        return '원인 분석이 필요합니다.'

    lines = []
    has_code_fail = 'INCLUDE_CODE_FAIL' in patterns
    has_kw_fail = 'INCLUDE_KW_FAIL' in patterns
    has_excl_code = 'EXCLUDE_CODE_FAIL' in patterns
    has_excl_kw = 'EXCLUDE_KW_FAIL' in patterns

    # ── 키워드 수집 (INCLUDE_KW_FAIL 룰에서) ──
    kw_set = set()
    for fr in failed_rules:
        if fr.get('실패_패턴') == 'INCLUDE_KW_FAIL':
            detail = fr.get('실패_상세', '')
            # "룰 포함키워드=수학학원 / 영어학원" 형태에서 추출
            if '룰 포함키워드=' in detail:
                kw_part = detail.split('룰 포함키워드=', 1)[1]
                kw_set.update(kw.strip() for kw in kw_part.split(' / ') if kw.strip())

    # ── 패턴 조합별 조치 안내 ──
    if has_code_fail and has_kw_fail:
        # 복합: 구업종코드 + 키워드
        code_cnt = failure_counts.get('INCLUDE_CODE_FAIL', 0)
        kw_cnt = failure_counts.get('INCLUDE_KW_FAIL', 0)
        lines.append(f"▶ 복합 원인: 업종코드 미등록({code_cnt}개 룰) + 키워드 불일치({kw_cnt}개 룰)")
        lines.append("  1순위: '키워드(포함)' 범위 확대 또는 비우기")
        if kw_set:
            lines.append(f"    현재 키워드: {', '.join(sorted(kw_set)[:8])}")
        lines.append(f"  2순위: '구업종코드(포함)'에 {m_code_display} 추가 검토")

    elif has_kw_fail and not has_code_fail:
        # 키워드만 문제
        lines.append("▶ 조치: 해당 룰의 '키워드(포함)' 범위 확대 또는 키워드 비우기 (디폴트 룰)")
        if kw_set:
            lines.append(f"  현재 키워드: {', '.join(sorted(kw_set)[:8])}")

    elif has_code_fail and not has_kw_fail:
        # 구업종코드만 문제
        lines.append(f"▶ 조치: 해당 룰의 '구업종코드(포함)'에 {m_code_display} 추가")

    elif has_excl_code:
        lines.append(f"▶ 조치: 해당 룰의 '구업종코드(제외)'에서 {m_code_display} 삭제")

    elif has_excl_kw:
        matched_kw = set()
        for fr in failed_rules:
            if fr.get('실패_패턴') == 'EXCLUDE_KW_FAIL':
                detail = fr.get('실패_상세', '')
                if '탈락 키워드=' in detail:
                    kw_part = detail.split('탈락 키워드=', 1)[1]
                    matched_kw.update(kw.strip() for kw in kw_part.split(' / ') if kw.strip())
        lines.append("▶ 조치: 해당 룰의 '키워드(제외)' 수정 필요")
        if matched_kw:
            lines.append(f"  탈락 키워드: {', '.join(sorted(matched_kw)[:8])}")

    else:
        # 기타 조합
        for pat in patterns:
            lines.append(f"▶ {_PATTERN_KO.get(pat, pat)}")

    # 관련 룰ID (공통 룰 제외)
    rule_ids = sorted(
        set(str(fr['룰ID']) for fr in failed_rules
            if fr.get('룰ID') and str(fr['룰ID']) not in _common_ids),
        key=lambda x: int(x) if x.isdigit() else float('inf'),
    )
    if rule_ids:
        lines.append(f"▶ 관련 룰ID: {', '.join(rule_ids[:10])}")

    return '\n'.join(lines)


def _diagnose_unmatched_reason(merchant, common_rules, category_rules):
    """미매칭/폴백 가맹점 1건의 실패 원인을 진단.

    Returns:
        dict: {diagnosis_pattern, candidate_rules_count, failed_rules,
               bigo_notes, resolution_guide}
    """
    raw_code = merchant.get('가맹점업종코드', '')
    merchant_code = '' if raw_code is None or (isinstance(raw_code, float) and pd.isna(raw_code)) else str(raw_code).strip()
    merchant_name = str(merchant.get('가맹점명', '') or '')

    cat_key = (
        normalize_key_part(merchant.get('왓섭_대분류_카테고리명')),
        normalize_key_part(merchant.get('왓섭_중분류_카테고리명')),
        normalize_key_part(merchant.get('왓섭_소분류_카테고리명')),
        normalize_key_part(merchant.get('왓섭_세분류_카테고리명')),
        normalize_key_part(merchant.get('왓섭_세세분류_카테고리명')),
    )

    common_rule_ids = {str(r.get('룰ID')) for r in common_rules if r.get('룰ID')}
    candidate_rules = list(category_rules.get(cat_key, [])) + list(common_rules)

    if not candidate_rules:
        guide = _build_resolution_guide('NO_RULES', [], merchant)
        return {
            'diagnosis_pattern': 'NO_RULES',
            'candidate_rules_count': 0,
            'failed_rules': [],
            'bigo_notes': '',
            'resolution_guide': guide,
        }

    failed_rules = []
    failure_counts = defaultdict(int)

    for rule in candidate_rules:
        failure_step = None
        detail = ''

        include_codes = rule['_include_codes']
        mc_display = merchant_code if merchant_code else '(없음)'
        if include_codes is not None and merchant_code not in include_codes:
            failure_step = 'INCLUDE_CODE_FAIL'
            detail = (f"가맹점 업종코드={mc_display}, "
                      f"룰 허용 업종코드={' '.join(sorted(include_codes)[:10])}")
        elif rule['_exclude_codes'] is not None and merchant_code in rule['_exclude_codes']:
            failure_step = 'EXCLUDE_CODE_FAIL'
            detail = (f"가맹점 업종코드={mc_display}, "
                      f"룰 제외 업종코드={' '.join(sorted(rule['_exclude_codes'])[:10])}")
        elif rule['_include_keywords'] is not None and not any(
                kw.search(merchant_name) for kw in rule['_include_keywords']):
            failure_step = 'INCLUDE_KW_FAIL'
            detail = (f"가맹점명={merchant_name}, "
                      f"룰 포함키워드={' / '.join(_like_pattern_display(kw) for kw in rule['_include_keywords'][:10])}")
        elif rule['_exclude_keywords'] is not None and any(
                kw.search(merchant_name) for kw in rule['_exclude_keywords']):
            matched_kw = [kw for kw in rule['_exclude_keywords'] if kw.search(merchant_name)]
            failure_step = 'EXCLUDE_KW_FAIL'
            detail = (f"가맹점명={merchant_name}, "
                      f"탈락 키워드={' / '.join(_like_pattern_display(kw) for kw in matched_kw)}")

        if failure_step:
            failure_counts[failure_step] += 1
            if len(failed_rules) < 5:
                failed_rules.append({
                    '룰ID': rule.get('룰ID'),
                    '실패_패턴': failure_step,
                    '실패_조건': _PATTERN_KO.get(failure_step, failure_step),
                    '실패_상세': detail,
                    'KB_마케팅신업종': rule.get('KB_마케팅신업종', ''),
                    '비고': _extract_bigo_annotations(rule.get('비고')),
                })

    primary = max(failure_counts, key=failure_counts.get) if failure_counts else 'NO_RULES'

    bigo_list = [str(r.get('비고', '')) for r in candidate_rules
                 if r.get('비고') and not pd.isna(r.get('비고'))]
    bigo_notes = '\n'.join(dict.fromkeys(bigo_list))  # 중복 제거, 순서 유지

    guide = _build_resolution_guide(primary, failed_rules, merchant)
    action_summary = _build_action_summary(failure_counts, failed_rules, merchant,
                                           common_rule_ids=common_rule_ids)

    return {
        'diagnosis_pattern': primary,
        'candidate_rules_count': len(candidate_rules),
        'failed_rules': failed_rules,
        'failure_counts': dict(failure_counts),
        'action_summary': action_summary,
        'common_rule_ids': common_rule_ids,
        'bigo_notes': bigo_notes,
        'resolution_guide': guide,
    }


def _diagnose_batch(merchants_list, common_rules, category_rules, status_label):
    """미매칭/폴백 가맹점을 카테고리별 그룹핑 후 대표 1건씩 진단.

    Returns:
        list[dict]: 카테고리별 진단 결과
    """
    cat_groups = defaultdict(list)
    for m in merchants_list:
        cat_key = (
            normalize_key_part(m.get('왓섭_대분류_카테고리명')),
            normalize_key_part(m.get('왓섭_중분류_카테고리명')),
            normalize_key_part(m.get('왓섭_소분류_카테고리명')),
            normalize_key_part(m.get('왓섭_세분류_카테고리명')),
            normalize_key_part(m.get('왓섭_세세분류_카테고리명')),
        )
        cat_groups[cat_key].append(m)

    diagnostics = []
    for cat_key, merchants in cat_groups.items():
        representative = merchants[0]
        diag = _diagnose_unmatched_reason(representative, common_rules, category_rules)
        diag['category_key'] = cat_key
        diag['status'] = status_label
        diag['merchant_count'] = len(merchants)
        diag['representative_name'] = str(representative.get('가맹점명', '') or '')
        _rc = representative.get('가맹점업종코드', '')
        diag['representative_code'] = '' if _rc is None or (isinstance(_rc, float) and pd.isna(_rc)) else str(_rc).strip()
        # 업종코드 분포 수집 (상위 10개)
        code_counter = Counter(
            str(m.get('가맹점업종코드', '') or '').strip() or '(없음)'
            for m in merchants
        )
        diag['code_distribution'] = code_counter.most_common(10)
        diagnostics.append(diag)

    return diagnostics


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
        conn.execute(text(f"""
            DROP TABLE IF EXISTS {DB.STAGE}.{TableNames.TEMP_RULE_UPDATES}
        """))
        conn.execute(text(f"""
            CREATE TABLE {DB.STAGE}.{TableNames.TEMP_RULE_UPDATES} (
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
    insert_stmt = text(f"""
        INSERT INTO {DB.STAGE}.{TableNames.TEMP_RULE_UPDATES} (pk, 대분류, 중분류, 세분류, 세세분류, 세세코드)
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
        JOIN {DB.STAGE}.{TableNames.TEMP_RULE_UPDATES} AS tmp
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
    # 폐업 가맹점은 매핑 대상에서 제외 (업종코드 NULL → 룰 매칭 불가)
    closed_col = '폐업여부' if '폐업여부' in existing_cols else None
    closed_filter = f"AND 폐업여부 != 1" if closed_col else ""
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
        FROM {target_table}
        WHERE 왓섭_대분류_카테고리명 IS NOT NULL
            {closed_filter}
    """

    # DB에서 가맹점 데이터 조회
    with engine.connect() as conn:
        total_cnt = pd.read_sql(text(f"SELECT COUNT(*) AS cnt FROM {target_table}"), conn)['cnt'].iloc[0]
        df_merchants = pd.read_sql(query, conn)

    excluded = total_cnt - len(df_merchants)
    logger.info(f"가맹점 로드 완료: 전체 {total_cnt:,}건 → 대상 {len(df_merchants):,}건 "
                f"(제외 {excluded:,}건: 카테고리 NULL + 폐업)")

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

        # ── 폴백/미매칭 원인 진단 ──
        diagnostics = []
        if fallback_results:
            diagnostics.extend(
                _diagnose_batch(fallback_results, common_rules, category_rules, '임시매핑'))
        if not still_unmatched_df.empty:
            diagnostics.extend(
                _diagnose_batch(still_unmatched_df.to_dict('records'),
                                common_rules, category_rules, '미매칭'))

        # ── 매핑 요청 리포트 생성 (사무직 전달용 — 임시매핑 + 미매칭 통합 + 진단) ──
        _generate_mapping_request_report(
            fallback_results,
            still_unmatched_df if not still_unmatched_df.empty else None,
            diagnostics=diagnostics,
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
        conn.execute(text(f"DROP TABLE IF EXISTS {DB.STAGE}.{TableNames.TEMP_RULE_UPDATES}"))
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
