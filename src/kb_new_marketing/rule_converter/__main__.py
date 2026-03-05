"""
CLI 진입점

사용법:
    python -m rule_converter <입력파일.csv|xlsx> [출력파일]
    python -m rule_converter "매핑데이터.csv"
    python -m rule_converter "새엑셀.xlsx" "변환결과.xlsx"
"""

import sys

from .converter import convert


def main() -> int:
    if len(sys.argv) < 2:
        print('사용법: python -m rule_converter <입력파일.csv|xlsx> [출력파일]')
        return 1

    in_path = sys.argv[1]
    out_path = sys.argv[2] if len(sys.argv) > 2 else None
    convert(in_path, out_path)
    return 0


if __name__ == '__main__':
    sys.exit(main())
