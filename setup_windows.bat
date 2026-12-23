@echo off
setlocal
cd /d "%~dp0"

where powershell.exe >nul 2>nul
if errorlevel 1 (
    echo [FAIL] PowerShell tidak ditemukan di sistem ini.
    pause
    exit /b 1
)

powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%~dp0setup_windows.ps1" %*
set "RC=%ERRORLEVEL%"

echo.
if "%~1"=="" (
    pause
)
exit /b %RC%
