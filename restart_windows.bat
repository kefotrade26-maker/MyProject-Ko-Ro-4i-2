
@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title KoveerBridge - Restart

echo ============================================
echo KoveerBridge - Restart
echo ============================================

call "%~dp0stop_windows.bat" /quiet
if errorlevel 1 (
    echo ERROR: Could not confirm that all project processes stopped.
    echo Restart cancelled to avoid duplicate processes.
    pause
    exit /b 1
)

timeout /t 3 /nobreak >nul

call "%~dp0start_windows.bat"
exit /b %ERRORLEVEL%

