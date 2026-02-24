"""
엑셀 셀 텍스트 파싱 모듈

각 함수는 엑셀 한 셀의 텍스트를 받아 구조화된 데이터로 변환합니다.
- parse_industry_codes : KB_수수료기반 가맹점코드 → (포함코드, 제외코드)
- parse_category_levels: 왓섭_카테고리 분류 텍스트  → [대, 중, 소, 세, 세세]
- normalize_keywords   : 키워드 텍스트 정규화       → 줄바꿈 구분 문자열
"""

import re

import pandas as pd


def parse_industry_codes(text: str | None) -> tuple[str | None, str | None]:
    """KB_수수료기반 가맹점코드 텍스트에서 포함/제외 코드 파싱.

    괄호 안 숫자를 추출하고, '제외' 키워드 유무로 포함/제외를 분류합니다.
    '활용' 명시이거나 표기 없는 경우 기본값 = 포함.

    Returns:
        (포함_구업종코드, 제외_구업종코드) - 공백 구분 문자열 또는 None
    """
    if pd.isna(text) or not str(text).strip():
        return None, None

    include_codes: list[str] = []
    exclude_codes: list[str] = []

    for line in str(text).split('\n'):
        line = line.strip()
        if not line:
            continue
        codes = re.findall(r'\((\d+)\)', line)
        if not codes:
            continue

        if '제외' in line:
            exclude_codes.extend(codes)
        else:
            include_codes.extend(codes)

    inc = ' '.join(include_codes) if include_codes else None
    exc = ' '.join(exclude_codes) if exclude_codes else None
    return inc, exc


def parse_category_levels(text: str | None, max_depth: int = 5) -> list[str | None]:
    """'>' 구분 카테고리 문자열을 max_depth 단계로 분리.

    Returns:
        [대분류, 중분류, 소분류, 세분류, 세세분류] - 없는 단계는 None
    """
    if pd.isna(text) or not str(text).strip():
        return [None] * max_depth

    parts = [p.strip() for p in str(text).split('>')]
    result = parts[:max_depth]
    while len(result) < max_depth:
        result.append(None)
    return result


def normalize_keywords(text: str | None) -> str | None:
    """키워드 텍스트 정규화: 콤마/줄바꿈 구분 → 줄바꿈 구분."""
    if pd.isna(text) or not str(text).strip():
        return None
    parts = []
    for segment in re.split(r'[,\n]', str(text)):
        segment = segment.strip()
        if segment:
            parts.append(segment)
    return '\n'.join(parts) if parts else None


def normalize_industry_codes(code_str: str | None) -> str | None:
    """구업종코드를 정수 문자열로 강제 변환 (엑셀 저장 시 float 방지).

    '3404.0 4108.0' → '3404 4108'
    """
    if pd.isna(code_str) or not str(code_str).strip():
        return None
    return ' '.join(
        str(int(float(c))) for c in str(code_str).split()
    )
