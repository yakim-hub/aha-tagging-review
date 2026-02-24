"""
매핑 데이터(CSV/XLSX) → 기존 워커 호환 엑셀 변환 모듈 (하위 호환 래퍼)

실제 구현은 rule_converter 패키지로 분리되었습니다.
기존 사용법을 유지하기 위한 진입점입니다.

사용법:
    python convert_rule_excel.py <입력파일.csv|xlsx> [출력파일]
    또는
    python -m rule_converter <입력파일.csv|xlsx> [출력파일]
"""

import sys

from rule_converter import convert

if __name__ == '__main__':
    if len(sys.argv) < 2:
        print('사용법: python convert_rule_excel.py <입력파일.csv|xlsx> [출력파일]')
        sys.exit(1)

    in_path = sys.argv[1]
    out_path = sys.argv[2] if len(sys.argv) > 2 else None
    convert(in_path, out_path)
