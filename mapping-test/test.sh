#!/bin/bash
# 매핑 테스트 실행 (인자 없이 엔터만 치면 됩니다)
cd "$(dirname "$0")/.."
.venv/bin/python mapping-test/mapping_test.py "$@"
