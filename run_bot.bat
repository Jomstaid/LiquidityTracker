@echo off
cd /d "%~dp0"
:loop
for %%F in (tracker.log) do if %%~zF GTR 5000000 move /y tracker.log tracker.prev.log >nul
C:\Python315\python.exe -u liquidity_tracker.py >> tracker.log 2>&1
timeout /t 5 /nobreak >nul
goto loop
