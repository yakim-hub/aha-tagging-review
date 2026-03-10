"""
공용 헬퍼 함수
==============
파이프라인 전체에서 반복 사용되는 유틸리티.
"""

import importlib.util
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from types import ModuleType

logger = logging.getLogger(__name__)


def import_korean_module(path: Path, *, register: bool = True) -> ModuleType:
    """한글 파일명 모듈을 동적 import.

    Args:
        path: 모듈 .py 파일 경로
        register: True면 sys.modules에 등록 (multiprocessing pickle 호환)

    Returns:
        로드된 모듈 객체
    """
    module_name = path.stem
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    if register:
        sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


def parse_table_ref(table: str) -> tuple:
    """'schema.table' → (schema, table). 스키마 없으면 (None, table).

    Args:
        table: 테이블 참조 문자열 ('merchant_stage.kb_왓섭_공통정보_temp' 등)

    Returns:
        (schema, table_name) 튜플
    """
    parts = table.split('.', 1)
    if len(parts) == 2:
        return parts[0], parts[1]
    return None, table


def run_parallel(
    tasks: dict,
    *,
    max_workers: int = 2,
    on_complete=None,
) -> dict:
    """레이블별 함수를 병렬 실행.

    Args:
        tasks: {label: (func, args, kwargs)} 딕셔너리.
               args/kwargs 생략 가능: (func,) 또는 (func, args).
        max_workers: 최대 스레드 수
        on_complete: 완료 콜백 (label, result) → None

    Returns:
        {label: result} 딕셔너리
    """
    if not tasks:
        return {}

    results = {}
    futures = {}

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        for label, spec in tasks.items():
            if callable(spec):
                func, args, kwargs = spec, (), {}
            elif len(spec) == 1:
                func, args, kwargs = spec[0], (), {}
            elif len(spec) == 2:
                func, args, kwargs = spec[0], spec[1], {}
            else:
                func, args, kwargs = spec[0], spec[1], spec[2]
            futures[ex.submit(func, *args, **kwargs)] = label

        for f in as_completed(futures):
            label = futures[f]
            result = f.result()  # 예외 전파
            results[label] = result
            if on_complete:
                on_complete(label, result)

    return results
