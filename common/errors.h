// errors.h — текстові назви кодів помилок Win32 і Winsock для журналів і консолі.
// Власник: Студент 4 (Шеремет Мирослав) — журналювання та діагностика.
#pragma once
#include "win.h"
#include <string>

namespace errs {

// Код Win32 (GetLastError) -> "ERROR_BROKEN_PIPE(109)"
inline std::string win(DWORD e) {
    const char* n = nullptr;
    switch (e) {
        case ERROR_SUCCESS: n = "ERROR_SUCCESS"; break;
        case ERROR_FILE_NOT_FOUND: n = "ERROR_FILE_NOT_FOUND"; break;
        case ERROR_ACCESS_DENIED: n = "ERROR_ACCESS_DENIED"; break;
        case ERROR_INVALID_HANDLE: n = "ERROR_INVALID_HANDLE"; break;
        case ERROR_SHARING_VIOLATION: n = "ERROR_SHARING_VIOLATION"; break;
        case ERROR_SEM_TIMEOUT: n = "ERROR_SEM_TIMEOUT"; break;
        case ERROR_BROKEN_PIPE: n = "ERROR_BROKEN_PIPE"; break;
        case ERROR_PIPE_BUSY: n = "ERROR_PIPE_BUSY"; break;
        case ERROR_NO_DATA: n = "ERROR_NO_DATA"; break;
        case ERROR_PIPE_NOT_CONNECTED: n = "ERROR_PIPE_NOT_CONNECTED"; break;
        case ERROR_MORE_DATA: n = "ERROR_MORE_DATA"; break;
        case WAIT_TIMEOUT: n = "WAIT_TIMEOUT"; break;
        case ERROR_PIPE_CONNECTED: n = "ERROR_PIPE_CONNECTED"; break;
        case ERROR_OPERATION_ABORTED: n = "ERROR_OPERATION_ABORTED"; break;
        case ERROR_IO_PENDING: n = "ERROR_IO_PENDING"; break;
        case ERROR_ALREADY_EXISTS: n = "ERROR_ALREADY_EXISTS"; break;
        default: break;
    }
    return std::string(n ? n : "Win32") + "(" + std::to_string(e) + ")";
}

// Код Winsock (WSAGetLastError) -> "WSAECONNRESET(10054)"
inline std::string wsa(int e) {
    const char* n = nullptr;
    switch (e) {
        case WSAEINTR: n = "WSAEINTR"; break;
        case WSAENOTSOCK: n = "WSAENOTSOCK"; break;
        case WSAEADDRINUSE: n = "WSAEADDRINUSE"; break;
        case WSAECONNABORTED: n = "WSAECONNABORTED"; break;
        case WSAECONNRESET: n = "WSAECONNRESET"; break;
        case WSAETIMEDOUT: n = "WSAETIMEDOUT"; break;
        case WSAECONNREFUSED: n = "WSAECONNREFUSED"; break;
        case WSAESHUTDOWN: n = "WSAESHUTDOWN"; break;
        case WSAENOTCONN: n = "WSAENOTCONN"; break;
        case WSAEACCES: n = "WSAEACCES"; break;
        default: break;
    }
    return std::string(n ? n : "WSA") + "(" + std::to_string(e) + ")";
}

}  // namespace errs
