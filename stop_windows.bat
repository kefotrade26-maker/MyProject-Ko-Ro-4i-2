
@echo off
setlocal EnableExtensions
cd /d "%~dp0"
title KoveerBridge - Safe Stop

set "QUIET=0"
if /I "%~1"=="/quiet" set "QUIET=1"

set "ROOT=%~dp0"

echo Stopping KoveerBridge processes from this project folder...

powershell.exe -NoProfile -ExecutionPolicy Bypass -Command ^
 "$ErrorActionPreference='Continue'; $root=[IO.Path]::GetFullPath('%ROOT%'); $targets=@('multi_runner_2.py','dashboard_server_2.py','dashboard_with_chart.py'); $found=@(); $all=Get-CimInstance Win32_Process | Where-Object { $_.Name -match '^python(w)?\.exe$' -and $_.CommandLine }; foreach($x in $all){ foreach($t in $targets){ $full=[IO.Path]::GetFullPath((Join-Path $root $t)); if($x.CommandLine.IndexOf($full,[StringComparison]::OrdinalIgnoreCase) -ge 0){ $found += $x; break } } }; if($found.Count -eq 0){ Write-Host 'No project processes found.'; exit 0 }; foreach($x in $found){ Write-Host ('Stopping PID ' + $x.ProcessId + ' - ' + $x.Name); Stop-Process -Id $x.ProcessId -Force -ErrorAction Continue }; Start-Sleep -Seconds 1; $remaining=@(); foreach($x in $found){ if(Get-Process -Id $x.ProcessId -ErrorAction SilentlyContinue){ $remaining += $x.ProcessId } }; if($remaining.Count -gt 0){ Write-Host ('WARNING: Could not stop PID(s): ' + ($remaining -join ', ')); exit 2 }; Write-Host 'All matching project processes stopped.'; exit 0"

set "RC=%ERRORLEVEL%"

if not "%RC%"=="0" (
    echo WARNING: Stop command returned code %RC%.
) else (
    echo Stop completed. Data files were not touched.
)

if "%QUIET%"=="1" exit /b %RC%
pause
exit /b %RC%

