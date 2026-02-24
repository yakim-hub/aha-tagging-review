"""
KB 마케팅신업종 코드 룩업 모듈

엑셀 내장 '마케팅신업종' 시트에서 세세분류명 → 코드/분류명 매핑을 제공합니다.
"""

import pandas as pd

_SHEET_NAME = '마케팅신업종'


def build_code_lookup(xls: pd.ExcelFile) -> dict[str, dict]:
    """엑셀의 마케팅신업종 시트에서 세세분류명 → 코드 매핑 테이블 생성.

    Args:
        xls: 엑셀 파일의 ExcelFile 객체

    Returns:
        {세세분류명: {대분류명, 중분류명, 세분류명, 세세분류명, 세세분류코드}} 딕셔너리
    """
    if _SHEET_NAME not in xls.sheet_names:
        return {}

    df = pd.read_excel(xls, sheet_name=_SHEET_NAME)
    lookup: dict[str, dict] = {}
    for _, row in df.drop_duplicates(subset=['마케팅신업종세세분류구분명']).iterrows():
        name = row['마케팅신업종세세분류구분명']
        lookup[name] = {
            '마케팅신업종대분류구분명': row['마케팅신업종대분류구분명'],
            '마케팅신업종중분류구분명': row['마케팅신업종중분류구분명'],
            '마케팅신업종세분류구분명': row.get('마케팅신업종세분류구분명'),
            '마케팅신업종세세분류구분명': name,
            '마케팅신업종세세분류구분코드': row['마케팅신업종세세분류구분코드'],
        }
    return lookup


def resolve_kb_codes(kb_text: str, code_lookup: dict[str, dict]) -> tuple[dict, str | None]:
    """KB_마케팅신업종 텍스트에서 세세분류명을 추출하고 코드 룩업.

    Args:
        kb_text: 'A > B > C > D' 형태의 KB 마케팅신업종 텍스트
        code_lookup: build_code_lookup()으로 생성한 룩업 테이블

    Returns:
        (코드정보 딕셔너리, 경고메시지 또는 None)
    """
    parts = [p.strip() for p in str(kb_text).split('>')]
    sese_name = parts[-1]

    code_info = code_lookup.get(sese_name)
    if code_info is not None:
        return code_info, None

    # 코드 매핑 없는 경우 → 텍스트에서 분류명 추출
    fallback = {
        '마케팅신업종대분류구분명': parts[0] if len(parts) > 0 else None,
        '마케팅신업종중분류구분명': parts[1] if len(parts) > 1 else None,
        '마케팅신업종세분류구분명': parts[2] if len(parts) > 2 else None,
        '마케팅신업종세세분류구분명': sese_name,
        '마케팅신업종세세분류구분코드': None,
    }
    warning = f'세세분류명 "{sese_name}" 코드 매핑 없음'
    return fallback, warning
