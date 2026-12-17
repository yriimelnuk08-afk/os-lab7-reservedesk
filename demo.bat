@echo off
rem Lab 7 (OS), ReserveDesk: integration tests T1-T6 with a pause before every screenshot.
rem Run from the OS_LAB7 folder after build.bat (a normal cmd window is enough).
rem Every service and client opens in its OWN window (separate process, separate PID).
rem Before each screenshot arrange the windows so that all of them are visible, then press a key here.
cd /d "%~dp0"
title Lab 7 - test coordinator (T1-T6)
if not exist bin\reserve_server.exe (
    echo bin\reserve_server.exe not found - run build.bat first.
    pause
    exit /b 1
)
tasklist /fi "imagename eq reserve_server.exe" | find /i "reserve_server.exe" >nul && goto :already
tasklist /fi "imagename eq journal_service.exe" | find /i "journal_service.exe" >nul && goto :already
tasklist /fi "imagename eq reserve_client.exe" | find /i "reserve_client.exe" >nul && goto :already
rem Logs of the previous run are kept in out_prev (only one previous run is kept).
if exist out (
    if exist out_prev rmdir /s /q out_prev
    ren out out_prev
)
mkdir out

rem ---------------------------------------------------------------- services
call :section "Start: JournalService (Named Pipe server) and ReservationServer (TCP 127.0.0.1:50707)"
call :run start "JournalService" cmd /k bin\journal_service.exe
call :run start "ReservationServer" cmd /k bin\reserve_server.exe --port 50707
call :run bin\lab7ctl.exe wait server_ready 20000
call :shot

rem ---------------------------------------------------------------- T1
call :section "T1. IPC: A, B, C connected at the same time; PROBE goes TCP -> server -> Named Pipe -> journal"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t1_A.txt
call :run start "Client B" bin\reserve_client.exe --id B --script tests\t1_B.txt
call :run start "Client C" bin\reserve_client.exe --id C --script tests\t1_C.txt
call :run bin\lab7ctl.exe wait t1_done_A 30000
call :run bin\lab7ctl.exe wait t1_done_B 30000
call :run bin\lab7ctl.exe wait t1_done_C 30000
call :run bin\lab7ctl.exe pids
echo %CD%^>netstat -ano -p tcp ^| findstr :50707
netstat -ano -p tcp | findstr :50707
echo.
call :run powershell -NoProfile -Command "[System.IO.Directory]::GetFiles('\\.\pipe\') | Where-Object { $_ -like '*Lab7*' }"
call :shot
call :run bin\lab7ctl.exe signal t1_end

rem ---------------------------------------------------------------- T2
call :section "T2. Variant 8 control scenario (lease 15 s): RESERVE race, foreign CANCEL, EXPIRED, RESERVE+CANCEL"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t2_A.txt
call :run start "Client B" bin\reserve_client.exe --id B --script tests\t2_B.txt
call :run start "Client C" bin\reserve_client.exe --id C --script tests\t2_C.txt
call :run bin\lab7ctl.exe wait t2_done 90000
call :run type out\reservations.csv
call :shot
call :run bin\lab7ctl.exe signal t2_close

rem ---------------------------------------------------------------- T3
call :section "T3. Concurrency: A and B RESERVE S2 at the same moment, C sends PROBE and STATUS"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t3_A.txt
call :run start "Client B" bin\reserve_client.exe --id B --script tests\t3_B.txt
call :run start "Client C" bin\reserve_client.exe --id C --script tests\t3_C.txt
call :run bin\lab7ctl.exe wait t3_done 60000
call :shot
call :section "T3 (extra). 10 connections RESERVE S3 at the same moment, 10 rounds: exactly one OK per round"
call :run bin\loadtest.exe --race 10 --n 10
call :shot
call :run bin\lab7ctl.exe signal t3_close

rem ---------------------------------------------------------------- T4
call :section "T4. Validation: unknown op, bad arguments, duplicate request_id / client_id, broken and oversized frames"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t4_A.txt
call :run bin\lab7ctl.exe wait t4_A_ready 30000
rem Second client with the same ID A while A is connected -> ERR DUPLICATE
call :run bin\reserve_client.exe --id A
call :run start "Client C" bin\reserve_client.exe --id C --script tests\t4_C.txt
call :run start "Client B" bin\reserve_client.exe --id B --script tests\t4_B.txt
call :run bin\lab7ctl.exe wait t4_C_done 60000
call :run bin\lab7ctl.exe wait t4_B_done 60000
call :run bin\lab7ctl.exe signal t4_check
call :run bin\lab7ctl.exe wait t4_A_done 30000
call :shot
call :run bin\lab7ctl.exe signal t4_close

rem ---------------------------------------------------------------- T5
call :section "T5. Disconnect: B reserves S3 (8 s) and closes the connection without QUIT"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t5_A.txt
call :run bin\lab7ctl.exe wait t5_A_ready 30000
call :run start "Client B" bin\reserve_client.exe --id B --script tests\t5_B.txt
call :run bin\lab7ctl.exe wait t5_A_ok 60000
call :shot
call :section "T5. B connects again: its ID was released by the server"
call :run bin\reserve_client.exe --id B --script tests\t5_B2.txt
call :run bin\lab7ctl.exe wait t5_done 60000
call :shot
call :run bin\lab7ctl.exe signal t5_close

rem ---------------------------------------------------------------- T6
call :section "T6. Helper: JournalService is killed; dependent requests get HELPER_ERROR, no hang"
call :run start "Client A" bin\reserve_client.exe --id A --script tests\t6_A.txt
call :run bin\lab7ctl.exe wait t6_A_ok 30000
call :run taskkill /IM journal_service.exe /F
call :run bin\lab7ctl.exe wait t6_done 60000
call :shot
call :run bin\lab7ctl.exe signal t6_close

rem ---------------------------------------------------------------- finish
call :section "Controlled server shutdown and the merged log"
call :run bin\lab7ctl.exe signal server_stop
call :run bin\lab7ctl.exe merge out
call :run dir /b out
call :shot
call :run findstr /c:"EXPIRE" /c:"HELPER_DOWN" /c:"DISCONNECT" out\server_log.csv
call :shot
cls
echo Scenario T1-T6 finished. Logs: out\*.csv, merged: out\all_log.csv
echo Close the remaining service windows.
pause
goto :eof

:already
echo Old windows of the project are still running. Close them (or run: taskkill /IM reserve_client.exe /IM reserve_server.exe /IM journal_service.exe /F)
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
title Lab 7 - test coordinator (T1-T6)
goto :eof
