"""
max_byte 패키지
================
MySQL 데이터 후처리 모듈 모음.

사용법:
    from max_byte import Postprocessor          # 통합 파사드
    from max_byte import ByteValidator           # 바이트 검증/절삭
    from max_byte import KoreanNormalizer        # 한글 NFD→NFC
    from max_byte import DataCleaner             # 데이터 품질 정제
    from max_byte import TruncateStrategy        # 절삭 전략 enum
"""

from .byte_validator import ByteValidator, TruncateStrategy
from .korean_normalizer import KoreanNormalizer
from .data_cleaner import DataCleaner, CleanResult
from .postprocessor import Postprocessor
from .category_validator import CategoryValidator

__all__ = [
    "ByteValidator",
    "TruncateStrategy",
    "KoreanNormalizer",
    "DataCleaner",
    "CleanResult",
    "Postprocessor",
    "CategoryValidator",
]
