// testsync.h — узгодження тестових сценаріїв між процесами без sleep().
// Власник: Студент 4 (Шеремет Мирослав) — координація тестів T1–T6.
//
// Іменована подія Windows "Local\Lab7_<name>" з ручним скиданням (manual-reset):
//   SIGNAL name  -> SetEvent: подія залишається signaled, тому всі очікувачі прокидаються разом;
//   GO name      -> WaitForSingleObject з тайм-аутом (без нескінченного очікування).
// Це не канал даних: події лише кажуть «крок виконано», самі запити йдуть через TCP.
// Подія існує, доки відкритий хоча б один її HANDLE, тому клієнт відкриває всі події
// зі сценарію ще до першої команди і тримає їх до завершення.
#pragma once
#include "win.h"
#include <map>
#include <mutex>
#include <string>

namespace tsync {

inline bool valid_name(const std::string& n) {
    if (n.empty() || n.size() > 48) return false;
    for (char c : n)
        if (!((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_'))
            return false;
    return true;
}

inline std::wstring full_name(const std::string& n) {
    std::wstring w = L"Local\\Lab7_";
    for (char c : n) w.push_back(static_cast<wchar_t>(c));
    return w;
}

class Events {
public:
    ~Events() {
        for (auto& kv : h_) CloseHandle(kv.second);
    }

    // Створює або відкриває подію і тримає HANDLE до кінця процесу.
    HANDLE get(const std::string& name) {
        std::lock_guard<std::mutex> lk(m_);
        auto it = h_.find(name);
        if (it != h_.end()) return it->second;
        HANDLE e = CreateEventW(nullptr, TRUE, FALSE, full_name(name).c_str());
        if (e) h_[name] = e;
        return e;
    }

    bool signal(const std::string& name) {
        HANDLE e = get(name);
        return e && SetEvent(e);
    }

    // WAIT_OBJECT_0 — дочекалися; WAIT_TIMEOUT — минув тайм-аут; WAIT_FAILED — помилка
    DWORD wait(const std::string& name, DWORD timeout_ms) {
        HANDLE e = get(name);
        if (!e) return WAIT_FAILED;
        return WaitForSingleObject(e, timeout_ms);
    }

private:
    std::mutex m_;
    std::map<std::string, HANDLE> h_;
};

}  // namespace tsync
