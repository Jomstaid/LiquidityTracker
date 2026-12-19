@echo off
cd /d "%~dp0"
:loop
C:\Python315\python.exe -u liquidity_tracker.py >> tracker.log 2>&1
timeout /t 5 /nobreak >nul
goto loop
