@echo off
rem OASA snapshot collector — wrapper για 24/7 λειτουργία σε Windows.
rem Ξαναξεκινά τον collector αν πέσει. Logs: snapshots\logs\collector_YYYY-MM-DD.log
rem Για αυτόματη εκκίνηση μετά από reboot: Task Scheduler -> "At startup" -> αυτό το .bat
rem Αλλαγή φακέλου αποθήκευσης: set OASA_SNAP_DIR=D:\oasa_data  (πριν το loop παρακάτω)
cd /d %~dp0
if "%OASA_SNAP_DIR%"=="" set OASA_SNAP_DIR=%~dp0snapshots
if not exist "%OASA_SNAP_DIR%\logs" mkdir "%OASA_SNAP_DIR%\logs"
set PY=python
if exist .venv\Scripts\python.exe set PY=.venv\Scripts\python.exe
:loop
echo [%date% %time%] collector starting >> "%OASA_SNAP_DIR%\logs\wrapper.log"
%PY% -u oasa_snapshots.py --interval 30 --log-dir "%OASA_SNAP_DIR%\logs" >nul 2>> "%OASA_SNAP_DIR%\logs\wrapper.log"
echo [%date% %time%] collector exited (errorlevel %errorlevel%), restart in 30s >> "%OASA_SNAP_DIR%\logs\wrapper.log"
timeout /t 30 /nobreak >nul
goto loop
