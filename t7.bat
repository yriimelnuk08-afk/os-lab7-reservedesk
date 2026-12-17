@echo off
rem Lab 7 (OS), ReserveDesk: performance experiment T7 (N = 1, 5, 10; 50 PROBE per client; 3 repeats).
rem Run from the OS_LAB7 folder after build.bat. Close all other programs if possible.
cd /d "%~dp0"
title Lab 7 - T7 load test
if not exist bin\loadtest.exe (
    echo bin\loadtest.exe not found - run build.bat first.
    pause
    exit /b 1
)
tasklist /fi "imagename eq reserve_server.exe" | find /i "reserve_server.exe" >nul && goto :already
tasklist /fi "imagename eq journal_service.exe" | find /i "journal_service.exe" >nul && goto :already
if not exist out_t7 mkdir out_t7

call :section "T7. Environment of the experiment"
call :run bin\loadtest.exe --info
call :shot

call :section "T7. Fresh services: --quiet (no console output per request, log files only)"
call :run start "JournalService" cmd /k bin\journal_service.exe --quiet --out out_t7\reservations.csv --log out_t7\journal_log.csv
call :run start "ReservationServer" cmd /k bin\reserve_server.exe --quiet --log out_t7\server_log.csv
call :run bin\lab7ctl.exe wait server_ready 20000
call :run bin\lab7ctl.exe pids
call :shot

call :section "T7. N = 1, 5, 10 connections L1..LN, 50 PROBE each, 3 repeats"
call :run bin\loadtest.exe --n 1,5,10 --probes 50 --repeat 3 --out out_t7\t7_results.csv
call :shot
call :run type out_t7\t7_results.csv
call :shot

call :section "Stop the services"
call :run bin\lab7ctl.exe signal server_stop
call :run bin\lab7ctl.exe signal journal_stop
call :shot
goto :eof

:already
echo reserve_server.exe or journal_service.exe is still running. Close the old windows first.
pause
exit /b 1

:section
cls
echo === %~1 ===
echo.
goto :eof

:run
echo %CD%^>%*
%*
echo.
goto :eof

:shot
echo %CD%^>
title Lab 7 - take a screenshot, then press any key
pause >nul
title Lab 7 - T7 load test
goto :eof
