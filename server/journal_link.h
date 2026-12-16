// journal_link.h — клієнтська сторона Named Pipe у ReservationServer (зв'язок із JournalService).
// Власник: Студент 3 (Манойленко Яна): обидва кінці другого IPC-механізму.
#pragma once
#include "../common/win.h"
#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <thread>

class JournalLink {
public:
    enum class Rc { Ack, Nak, Down };
    // code — коротка причина для EVT (EXITED / BROKEN_PIPE / TIMEOUT / PROTOCOL), detail — для журналу
    using DownFn = std::function<void(const std::string& code, const std::string& detail)>;

    ~JournalLink() { close(); }

    void set_on_down(DownFn f) { on_down_ = std::move(f); }

    // Під'єднатися до каналу (чекати його появи до wait_ms) і виконати рукостискання HELLO/WELCOME.
    bool connect(const std::string& pipe_name, DWORD wait_ms, std::string& err);

    // Надіслати "kind;<seq>;payload" і дочекатися відповіді з тим самим seq.
    // reply — повний текст ACK/NAK; why — пояснення для журналу при Nak/Down.
    Rc call(const std::string& kind, const std::string& payload, std::string& reply, std::string& why);

    bool up() const { return up_; }
    DWORD pid() const { return pid_; }

    // Контрольоване закриття (без виклику on_down).
    void close();

private:
    bool io(bool write, char* buf, DWORD n, DWORD& got, DWORD timeout, DWORD& err);
    void mark_down(const std::string& code, const std::string& detail);
    void watch();

    HANDLE pipe_ = INVALID_HANDLE_VALUE;
    HANDLE ev_ = nullptr;    // подія для OVERLAPPED
    HANDLE proc_ = nullptr;  // HANDLE процесу JournalService (SYNCHRONIZE)
    HANDLE stop_ = nullptr;  // зупинка потоку-спостерігача
    std::mutex io_m_;        // один запит у роботі: серіалізація обміну по каналу
    std::atomic<bool> up_{false};
    std::atomic<bool> reported_{false};
    unsigned long long seq_ = 0;
    DWORD pid_ = 0;
    DownFn on_down_;
    std::thread watcher_;
};
