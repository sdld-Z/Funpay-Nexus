@echo off
cd /d "%~dp0"
title FunPay Nexus

echo ==========================================
echo         FunPay Nexus - Launcher
echo ==========================================
echo.

set "PY_CMD="
where py >nul 2>nul && set "PY_CMD=py -3"
if "%PY_CMD%"=="" (
    where python >nul 2>nul && set "PY_CMD=python"
)

if "%PY_CMD%"=="" (
    echo [ERROR] Python not found in PATH!
    echo Install Python 3.11+ from https://www.python.org/downloads/
    echo and check "Add Python to PATH".
    pause
    exit /b 1
)

if not exist ".venv\Scripts\python.exe" (
    echo [1/3] Creating virtual environment .venv...
    %PY_CMD% -m venv .venv
    if errorlevel 1 (
        echo [ERROR] Failed to create .venv
        pause
        exit /b 1
    )
)

echo [2/3] Installing dependencies...
".venv\Scripts\python.exe" -m pip install --upgrade pip --quiet
".venv\Scripts\python.exe" -m pip install -r requirements.txt
if errorlevel 1 (
    echo [ERROR] Failed to install dependencies.
    pause
    exit /b 1
)

echo.
echo [3/3] Starting FunPay Nexus at http://127.0.0.1:8000 ...
echo Keep this window open while using the dashboard!
echo.

start /b cmd /c "timeout /t 3 /nobreak >nul & start http://127.0.0.1:8000"
set "PYTHONPATH=%~dp0backend"
".venv\Scripts\python.exe" -m uvicorn app.main:app --host 127.0.0.1 --port 8000

pause
