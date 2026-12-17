@echo off
rem Lab 7 (OS), ReserveDesk: build all programs with MSVC.
rem Run from "x64 Native Tools Command Prompt for VS 2022" (cl.exe must be in PATH).
cd /d "%~dp0"
where cl >nul 2>nul
if errorlevel 1 (
    echo cl.exe not found. Open "x64 Native Tools Command Prompt for VS 2022" and run build.bat again.
    exit /b 1
)
if not exist bin mkdir bin
if not exist obj mkdir obj
set "CXXF=/nologo /std:c++17 /EHsc /O2 /utf-8 /W4 /DNDEBUG /Foobj\ "
set "FAILED=0"

call :run cl %CXXF% journal\journal_service.cpp /Fe:bin\journal_service.exe
call :run cl %CXXF% server\reserve_server.cpp server\journal_link.cpp /Fe:bin\reserve_server.exe Ws2_32.lib Psapi.lib
call :run cl %CXXF% client\reserve_client.cpp /Fe:bin\reserve_client.exe Ws2_32.lib
call :run cl %CXXF% tests\loadtest.cpp /Fe:bin\loadtest.exe Ws2_32.lib Psapi.lib Advapi32.lib
call :run cl %CXXF% tests\lab7ctl.cpp /Fe:bin\lab7ctl.exe
call :run dir /b bin\*.exe

echo.
if "%FAILED%"=="1" (echo BUILD FAILED) else (echo BUILD OK)
echo %CD%^>
exit /b %FAILED%

:run
echo %CD%^>%*
%*
if errorlevel 1 set "FAILED=1"
echo.
goto :eof
