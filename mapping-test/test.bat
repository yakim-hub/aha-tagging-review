@echo off
chcp 65001 >nul 2>&1
REM 매핑 테스트 실행 (더블클릭 또는 터미널에서 test 입력)
cd /d "%~dp0\.."

REM venv python 우선, 없으면 시스템 python
if exist ".venv\Scripts\python.exe" (
    .venv\Scripts\python.exe mapping-test\mapping_test.py %*
) else (
    python mapping-test\mapping_test.py %*
)

echo.
echo 아무 키나 누르면 창이 닫힙니다...
pause >nul
