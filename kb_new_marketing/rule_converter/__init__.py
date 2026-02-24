"""
rule_converter - 매핑 데이터(CSV/XLSX) → 기존 워커 호환 엑셀 변환 패키지

모듈 구성:
    parsers     - 셀 텍스트 파싱 (업종코드, 카테고리, 키워드)
    lookup      - 마케팅신업종 시트 기반 코드 룩업 테이블
    converter   - 변환 오케스트레이션 (파서 + 룩업 → 워커 호환 엑셀)
"""

from .converter import convert

__all__ = ['convert']
