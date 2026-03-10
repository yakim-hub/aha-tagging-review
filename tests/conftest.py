"""테스트 공통 설정."""

import sys
from pathlib import Path

# src 디렉토리를 Python 경로에 추가
SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
