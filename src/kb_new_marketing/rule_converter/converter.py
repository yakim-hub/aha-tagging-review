"""
변환 오케스트레이션 모듈

매핑 데이터(CSV 또는 엑셀)를 기존 워커 호환 형식으로 변환하는 핵심 로직입니다.
parsers, lookup 모듈을 조합하여 변환을 수행합니다.
"""

import logging
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

from .lookup import build_code_lookup, resolve_kb_codes
from .parsers import (
    extract_codes,
    normalize_industry_codes,
    normalize_keywords,
    parse_category_levels,
)

# 카테고리매핑 시트 우선순위 (수정본 우선)
_SHEET_CANDIDATES = ('카테고리매핑_취합본_수정', '카테고리매핑_취합본')


def _should_skip_row(src: pd.Series) -> bool:
    """변환 대상이 아닌 행인지 판별합니다.

    - KB_마케팅신업종이 비어있는 행
    - 우선순위가 비어있거나 '-'인 행 (구분선 등)
    """
    kb_text = src.get('KB_마케팅신업종')
    if pd.isna(kb_text) or not str(kb_text).strip():
        return True

    pri = src.get('우선순위')
    if pd.isna(pri) or str(pri).strip() == '-':
        return True

    return False


def _build_row(rule_id: int, src: pd.Series, code_info: dict) -> dict:
    """한 행의 데이터를 워커 호환 20컬럼 형식으로 변환합니다."""
    inc_code = extract_codes(src.get('포함 구업종'))
    exc_code = extract_codes(src.get('제외 구업종'))
    ws_levels = parse_category_levels(src.get('왓섭_카테고리 분류 (최대 5단계)'))

    # 포함/제외 키워드 (2컬럼 직접 읽기)
    inc_kw = normalize_keywords(src.get('포함 키워드'))
    exc_kw = normalize_keywords(src.get('제외 키워드'))

    ws_category_raw = src.get('왓섭_카테고리 분류 (최대 5단계)')
    ws_category = (
        str(ws_category_raw).strip()
        if not pd.isna(ws_category_raw)
        else None
    )

    # 구업종 룰 참고용: 포함/제외 원문 합산
    inc_raw = src.get('포함 구업종')
    exc_raw = src.get('제외 구업종')
    parts = []
    if not pd.isna(inc_raw) and str(inc_raw).strip():
        parts.append(str(inc_raw).strip())
    if not pd.isna(exc_raw) and str(exc_raw).strip():
        parts.append('[제외] ' + str(exc_raw).strip())
    code_note = ' / '.join(parts) if parts else None

    bigo_col = '비고\n(2025.10.21 이하늘 추가)'
    bigo_val = src.get(bigo_col)
    bigo = bigo_val if not pd.isna(bigo_val) else None

    return {
        '룰ID': rule_id,
        '구업종 룰': code_note,
        '포함 구업종코드': inc_code,
        '제외 구업종코드': exc_code,
        '왓섭_카테고리 분류(최대 5단계)': ws_category,
        '왓섭_대분류_카테고리명': ws_levels[0],
        '왓섭_중분류_카테고리명': ws_levels[1],
        '왓섭_소분류_카테고리명': ws_levels[2],
        '왓섭_세분류_카테고리명': ws_levels[3],
        '왓섭_세세분류_카테고리명': ws_levels[4],
        '포함 키워드': inc_kw,
        '제외 키워드': exc_kw,
        'KB_마케팅신업종': src.get('KB_마케팅신업종'),
        '마케팅신업종대분류구분명': code_info['마케팅신업종대분류구분명'],
        '마케팅신업종중분류구분명': code_info['마케팅신업종중분류구분명'],
        '마케팅신업종세분류구분명': code_info.get('마케팅신업종세분류구분명'),
        '마케팅신업종세세분류구분명': code_info['마케팅신업종세세분류구분명'],
        '마케팅신업종세세분류구분코드': code_info['마케팅신업종세세분류구분코드'],
        '예정 키워드': None,
        '비고': bigo,
    }


def _load_input(input_path: Path) -> tuple[pd.DataFrame, dict[str, dict]]:
    """입력 파일을 읽고 (매핑 DataFrame, 코드 룩업) 튜플을 반환합니다.

    CSV: 카테고리매핑 데이터만 포함 (코드 룩업 없음 → 빈 dict)
    XLSX: 카테고리매핑 시트 + 마케팅신업종 시트로 코드 룩업
    """
    suffix = input_path.suffix.lower()

    if suffix == '.csv':
        df = pd.read_csv(input_path)
        logger.debug('입력 형식: CSV')
        return df, {}

    # xlsx
    xls = pd.ExcelFile(input_path)
    sheet_name = None
    for name in _SHEET_CANDIDATES:
        if name in xls.sheet_names:
            sheet_name = name
            break
    if sheet_name is None:
        raise ValueError(
            f"엑셀에 카테고리매핑 시트가 없습니다. "
            f"필요한 시트: {_SHEET_CANDIDATES}"
        )
    df = pd.read_excel(xls, sheet_name=sheet_name)
    logger.debug(f'사용 시트: {sheet_name}')
    code_lookup = build_code_lookup(xls)
    if code_lookup:
        logger.debug(f'코드 룩업: {len(code_lookup)}건 (마케팅신업종 시트)')
    else:
        logger.debug('코드 룩업: 마케팅신업종 시트 없음 (코드 None)')
    return df, code_lookup


def convert(input_path: str, output_path: str | None = None) -> str:
    """매핑 데이터(CSV 또는 엑셀)를 기존 워커 호환 형식으로 변환.

    - 포함/제외 키워드를 각각의 컬럼에서 직접 읽기
    - 마케팅신업종 시트에서 세세분류코드 룩업
    - 행 순서를 룰ID로 할당 (작업자의 행 재배치 의도 반영)
    - 구업종코드는 정수 문자열로 정규화 (pandas float 방지)

    Args:
        input_path: CSV 또는 엑셀 파일 경로
        output_path: 출력 파일 경로 (None이면 자동 생성)

    Returns:
        출력 파일 경로
    """
    input_path = Path(input_path)
    if output_path is None:
        output_path = input_path.parent / f'{input_path.stem}_converted.xlsx'
    else:
        output_path = Path(output_path)

    df, code_lookup = _load_input(input_path)

    rows: list[dict] = []
    warnings: list[str] = []
    rule_seq = 0

    for _, src in df.iterrows():
        if _should_skip_row(src):
            continue

        rule_seq += 1
        kb_text = src.get('KB_마케팅신업종')
        code_info, warning = resolve_kb_codes(str(kb_text), code_lookup)
        if warning:
            warnings.append(f'[경고] 룰 {rule_seq}: {warning}')
        rows.append(_build_row(rule_seq, src, code_info))

    if warnings:
        logger.warning(f'변환 경고 ({len(warnings)}건):')
        for w in warnings:
            logger.warning(f'  {w}')

    df_out = pd.DataFrame(rows)

    # 구업종코드를 정수 문자열로 정규화
    for col in ('포함 구업종코드', '제외 구업종코드'):
        df_out[col] = df_out[col].apply(normalize_industry_codes)

    df_out.to_excel(str(output_path), index=False, sheet_name='마케팅신업종룰')

    logger.debug(f'변환 완료: {input_path.name} ({len(df)}행) → {output_path.name} ({len(df_out)}행)')

    return str(output_path)
