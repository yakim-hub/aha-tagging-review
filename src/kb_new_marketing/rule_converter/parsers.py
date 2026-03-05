"""
엑셀 셀 텍스트 파싱 모듈

각 함수는 엑셀 한 셀의 텍스트를 받아 구조화된 데이터로 변환합니다.
- extract_codes        : 포함/제외 구업종 셀       → 공백 구분 코드 문자열
- parse_category_levels: 왓섭_카테고리 분류 텍스트  → [대, 중, 소, 세, 세세]
- normalize_keywords   : 키워드 텍스트 정규화       → 줄바꿈 구분 문자열
"""

import re

import pandas as pd


def extract_codes(text: str | None) -> str | None:
    """포함/제외 구업종 셀에서 구업종코드를 추출.

    셀 형식: '8304(열쇠/도장)' 또는 코드만 '8304'.
    여러 항목은 줄바꿈·콤마로 구분. 3~5자리 숫자를 관대하게 추출합니다.
    텍스트가 있지만 코드를 추출하지 못하면 경고를 출력합니다.

    Returns:
        공백 구분 코드 문자열 또는 None
    """
    if pd.isna(text) or not str(text).strip():
        return None

    codes: list[str] = []
    for token in re.split(r'[\n,]', str(text)):
        token = token.strip()
        if not token:
            continue
        found = re.findall(r'\b(\d{3,5})\b', token)
        codes.extend(found)

    if not codes and str(text).strip():
        import logging
        logging.warning(
            '구업종코드를 추출하지 못했습니다: %r', str(text).strip(),
        )

    # 중복 제거 (순서 유지)
    seen: set[str] = set()
    unique: list[str] = []
    for c in codes:
        if c not in seen:
            seen.add(c)
            unique.append(c)

    return ' '.join(unique) if unique else None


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
