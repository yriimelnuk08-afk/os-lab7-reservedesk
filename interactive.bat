@echo off
rem Lab 7 (OS), ReserveDesk: live demo for the defense - services + three interactive clients.
rem Type commands in the client windows: RESERVE S1 15000, STATUS S1, CANCEL S1, LIST, PROBE, DIAG, QUIT (HELP - list).
cd /d "%~dp0"
if not exist bin\reserve_server.exe (
    echo bin\reserve_server.exe not found - run build.bat first.
    pause
    exit /b 1
)
if not exist out mkdir out
echo %CD%^>start "JournalService" cmd /k bin\journal_service.exe
start "JournalService" cmd /k bin\journal_service.exe
echo %CD%^>start "ReservationServer" cmd /k bin\reserve_server.exe
start "ReservationServer" cmd /k bin\reserve_server.exe
echo %CD%^>bin\lab7ctl.exe wait server_ready 20000
bin\lab7ctl.exe wait server_ready 20000
for %%c in (A B C) do (
    echo %CD%^>start "Client %%c" cmd /k bin\reserve_client.exe --id %%c
    start "Client %%c" cmd /k bin\reserve_client.exe --id %%c
)
echo.
echo Stop: QUIT in each client, then "bin\lab7ctl.exe signal server_stop" and "bin\lab7ctl.exe signal journal_stop".
