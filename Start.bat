@echo off
setlocal EnableExtensions
chcp 65001 >nul
title Ase Labs Temporal Awareness v4.4.1 - Public Demo

cd /d "%~dp0"

set "TA_API_HOST=127.0.0.1"
set "TA_API_PORT=8000"
set "TA_DB_PATH=%CD%\data\temporal_awareness.db"
set "DASHBOARD_URL=http://%TA_API_HOST%:%TA_API_PORT%/dashboard"
if not exist "%CD%\data" mkdir "%CD%\data"

echo ============================================================
echo Ase Labs Temporal Awareness v4.4.1 - Public Demo
echo Herausgeber: Ase Labs
echo Projekt: %CD%
echo Dashboard: %DASHBOARD_URL%
echo Persistenz: %TA_DB_PATH%
echo ============================================================
echo.

set "PY_CMD="
if exist "C:\Program Files\Python310\python.exe" (
    set "PY_CMD="C:\Program Files\Python310\python.exe""
)

if not defined PY_CMD (
    py -3.10 --version >nul 2>nul
    if not errorlevel 1 set "PY_CMD=py -3.10"
)

if not defined PY_CMD (
    python --version >nul 2>nul
    if not errorlevel 1 set "PY_CMD=python"
)

if not defined PY_CMD (
    echo [FEHLER] Kein Python gefunden.
    echo Erwartet: C:\Program Files\Python310\python.exe
    echo Oder: py -3.10 / python im PATH
    echo.
    pause
    exit /b 1
)

echo [1/4] Python pruefen...
%PY_CMD% --version
if errorlevel 1 (
    echo [FEHLER] Python konnte nicht gestartet werden.
    pause
    exit /b 1
)

echo.
echo [2/4] API-Abhaengigkeiten pruefen...
%PY_CMD% -c "import fastapi, uvicorn" >nul 2>nul
if errorlevel 1 (
    echo FastAPI/Uvicorn fehlen. Installation aus requirements.txt wird gestartet...
    %PY_CMD% -m pip install -r requirements.txt
    if errorlevel 1 (
        echo [FEHLER] Installation fehlgeschlagen.
        echo Bitte pruefen: Internet/Pip/Python-Installation.
        pause
        exit /b 1
    )
) else (
    echo OK - API-Abhaengigkeiten vorhanden.
)

echo.
echo [3/4] Version pruefen...
%PY_CMD% -m temporal_awareness.cli version
if errorlevel 1 (
    echo [FEHLER] Projektmodul konnte nicht geladen werden.
    echo Start.Bat muss im Projekt-Hauptordner liegen.
    pause
    exit /b 1
)

echo.
echo [4/4] Dashboard wird geoeffnet und API gestartet...
echo.
echo Wichtig: Dieses Fenster offen lassen. Beenden mit STRG+C.
echo.
start "" /b cmd /c "timeout /t 2 /nobreak >nul & start "" "%DASHBOARD_URL%""

%PY_CMD% examples\run_api.py

echo.
echo API wurde beendet.
pause
