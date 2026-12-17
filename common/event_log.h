// event_log.h — журнал операцій кожного процесу (journal.csv-подібний формат).
// Власник: Студент 4 (Шеремет Мирослав) — журналювання та координація тестів.
//
// Кожен процес пише свій файл out\<роль>_log.csv з однаковими правилами:
//   time;pid;role;client_id;ref;op;result;detail
//   time   — локальний час з мілісекундами "YYYY-MM-DD HH:MM:SS.mmm" (сортується як рядок)
//   ref    — "#<request_id>" для запиту або тип події (EVT, PIPE, ...)
// Після запуску файли об'єднуються: lab7ctl merge out  ->  out\all_log.csv
#pragma once
#include "win.h"
#include <cstdio>
#include <mutex>
#include <string>

namespace elog {

inline std::string now_text() {
    SYSTEMTIME t;
    GetLocalTime(&t);
    char b[32];
    snprintf(b, sizeof b, "%04u-%02u-%02u %02u:%02u:%02u.%03u", t.wYear, t.wMonth, t.wDay, t.wHour,
             t.wMinute, t.wSecond, t.wMilliseconds);
    return b;
}

inline std::wstring widen(const std::string& s) {
    if (s.empty()) return L"";
    int n = MultiByteToWideChar(CP_UTF8, 0, s.data(), static_cast<int>(s.size()), nullptr, 0);
    std::wstring w(static_cast<size_t>(n), L'\0');
    MultiByteToWideChar(CP_UTF8, 0, s.data(), static_cast<int>(s.size()), &w[0], n);
    return w;
}

// Створює батьківський каталог файла (один рівень, напр. "out").
inline void ensure_parent_dir(const std::string& path) {
    size_t p = path.find_last_of("\\/");
    if (p == std::string::npos || p == 0) return;
    CreateDirectoryW(widen(path.substr(0, p)).c_str(), nullptr);  // ERROR_ALREADY_EXISTS — нормально
}

// ';', CR, LF у полях журналу заміняємо, щоб не зламати CSV
inline std::string field(const std::string& s) {
    std::string r = s;
    for (char& c : r) {
        if (c == ';') c = '|';
        if (c == '\r' || c == '\n') c = ' ';
    }
    return r;
}

class EventLog {
public:
    ~EventLog() {
        if (h_ != INVALID_HANDLE_VALUE) CloseHandle(h_);
    }

    bool open(const std::string& path, const std::string& role, bool echo = true) {
        role_ = role;
        echo_ = echo;
        pid_ = GetCurrentProcessId();
        ensure_parent_dir(path);
        // FILE_APPEND_DATA: кожен WriteFile дописує в кінець; FILE_SHARE_* — щоб інші процеси
        // і команда type могли читати/дописувати одночасно.
        h_ = CreateFileW(widen(path).c_str(), FILE_APPEND_DATA, FILE_SHARE_READ | FILE_SHARE_WRITE,
                         nullptr, OPEN_ALWAYS, FILE_ATTRIBUTE_NORMAL, nullptr);
        if (h_ == INVALID_HANDLE_VALUE) return false;
        LARGE_INTEGER size{};
        if (GetFileSizeEx(h_, &size) && size.QuadPart == 0) raw("time;pid;role;client_id;ref;op;result;detail\n");
        return true;
    }

    void set_echo(bool on) { echo_ = on; }

    // force_echo — показати в консолі навіть у режимі --quiet (помилки, з'єднання)
    void write(const std::string& client, const std::string& ref, const std::string& op,
               const std::string& result, const std::string& detail = "", bool force_echo = false) {
        std::string t = now_text();
        std::string line = t + ";" + std::to_string(pid_) + ";" + role_ + ";" + field(client) + ";" +
                           field(ref) + ";" + field(op) + ";" + field(result) + ";" + field(detail) + "\n";
        std::lock_guard<std::mutex> lk(m_);
        raw(line);
        if (echo_ || force_echo) {
            printf("[%s] %-3s %-6s %-9s %-14s %s\n", t.c_str() + 11, client.c_str(), ref.c_str(), op.c_str(),
                   result.c_str(), detail.c_str());
            fflush(stdout);
        }
    }

private:
    void raw(const std::string& s) {
        if (h_ == INVALID_HANDLE_VALUE) return;
        DWORD put = 0;
        WriteFile(h_, s.data(), static_cast<DWORD>(s.size()), &put, nullptr);
    }

    std::mutex m_;
    HANDLE h_ = INVALID_HANDLE_VALUE;
    std::string role_;
    DWORD pid_ = 0;
    bool echo_ = true;
};

}  // namespace elog
