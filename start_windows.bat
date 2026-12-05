
@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title KoveerBridge - Start

set "ROOT=%~dp0"
set "PYEXE="
set "QUIET=0"

if /I "%~1"=="/quiet" set "QUIET=1"

echo.
echo ============================================
echo       KoveerBridge - Startup Manager
echo ============================================
echo.

REM ==================================================
REM 1. Locate Python 3.8
REM ==================================================

where py >nul 2>nul
if not errorlevel 1 (
    py -3.8 -c "import sys; raise SystemExit(0 if sys.version_info[:2]==(3,8) else 1)" >nul 2>nul
    if not errorlevel 1 set "PYEXE=py -3.8"
)

if not defined PYEXE (
    where python >nul 2>nul
    if not errorlevel 1 (
        python -c "import sys; raise SystemExit(0 if sys.version_info[:2]==(3,8) else 1)" >nul 2>nul
        if not errorlevel 1 set "PYEXE=python"
    )
)

if not defined PYEXE (
    echo ERROR: Python 3.8 was not found.
    goto failed
)

echo [OK] Python 3.8 detected.

REM ==================================================
REM 2. Check required files
REM ==================================================

for %%F in (
    multi_runner_2.py
    dashboard_server_2.py
    dashboard_with_chart.py
    po_auth.py
    po_client.py
    main_runner.py
    chart_api.py
    requirements-windows-py38.txt
) do (
    if not exist "%ROOT%%%F" (
        echo ERROR: Missing file: %%F
        goto failed
    )
)

echo [OK] Required project files found.

REM ==================================================
REM 3. Check dependencies
REM ==================================================

%PYEXE% -c "import websockets,msgpack,flask,psutil,certifi"
if errorlevel 1 (
    echo.
    echo ERROR: Required Python packages are missing.
    echo Run install_windows.bat first.
    goto failed
)

echo [OK] Required packages imported.

REM ==================================================
REM 4. Check whether services are already running
REM    Uses psutil - no PowerShell / WMI required.
REM ==================================================

%PYEXE% -c "import os,sys,psutil; root=os.path.normcase(os.path.abspath(sys.argv[1])); targets={'multi_runner_2.py','dashboard_server_2.py','dashboard_with_chart.py'}; found=[]; exec('for p in psutil.process_iter([\"name\",\"cmdline\"]):\n try:\n  n=(p.info.get(\"name\") or \"\").lower(); a=p.info.get(\"cmdline\") or []\n  if n.startswith(\"python\"):\n   for x in a[1:]:\n    if x.lower().endswith(\".py\") and os.path.normcase(os.path.abspath(x)) in {os.path.normcase(os.path.join(root,t)) for t in targets}: found.append(os.path.basename(x)); break\n except (psutil.NoSuchProcess,psutil.ZombieProcess): pass\n except psutil.AccessDenied: raise'); print('RUNNING='+','.join(found)); sys.exit(10 if found else 0)" "%ROOT%"

if errorlevel 10 (
    echo.
    echo ERROR: One or more KoveerBridge services are already running.
    echo Use restart_windows.bat instead.
    goto failed
)

if errorlevel 1 (
    echo.
    echo ERROR: Could not verify running processes.
    goto failed
)

echo [OK] No duplicate project processes detected.

REM ==================================================
REM 5. Configure SSL certificate
REM ==================================================

set "SSL_CERT_FILE="
for /f "delims=" %%C in ('%PYEXE% -c "import certifi; print(certifi.where())" 2^>nul') do (
    set "SSL_CERT_FILE=%%C"
)

if not defined SSL_CERT_FILE (
    echo ERROR: Could not locate certifi certificate bundle.
    goto failed
)

echo [OK] SSL certificate configured.

REM ==================================================
REM 6. Start services in separate console windows
REM ==================================================

echo.
echo ============================================
echo Starting KoveerBridge services...
echo ============================================

start "KoveerBridge Runner" /D "%ROOT%" %PYEXE% "%ROOT%multi_runner_2.py"
if errorlevel 1 goto launch_failed

timeout /t 2 /nobreak >nul

start "KoveerBridge Dashboard" /D "%ROOT%" %PYEXE% "%ROOT%dashboard_server_2.py"
if errorlevel 1 goto launch_failed

timeout /t 2 /nobreak >nul

start "KoveerBridge Chart" /D "%ROOT%" %PYEXE% "%ROOT%dashboard_with_chart.py"
if errorlevel 1 goto launch_failed

timeout /t 3 /nobreak >nul

REM ==================================================
REM 7. Final message
REM ==================================================

echo.
echo ============================================
echo Startup commands sent.
echo ============================================
echo.
echo Dashboard : http://127.0.0.1:8080
echo Chart     : http://127.0.0.1:8081
echo.
echo Check all three service windows for errors.
echo The URLs are accessible from this PC only.
echo.

if "%QUIET%"=="1" exit /b 0
pause
exit /b 0

:launch_failed
echo.
echo ERROR: Windows could not launch one of the services.
goto failed

:failed
echo.
echo ============================================
echo STARTUP ABORTED
echo ============================================

if "%QUIET%"=="1" exit /b 1
pause
exit /b 1

