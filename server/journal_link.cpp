// journal_link.cpp — під'єднання до JournalService через Named Pipe, запит/ACK з тайм-аутом,
// виявлення завершення помічника. Власник: Студент 3 (Манойленко Яна).
#include "journal_link.h"
#include "../common/errors.h"
#include "../common/event_log.h"
#include "../common/journal_proto.h"
#include "../common/text_util.h"

bool JournalLink::connect(const std::string& pipe_name, DWORD wait_ms, std::string& err) {
    std::wstring name = elog::widen(pipe_name);
    ULONGLONG deadline = GetTickCount64() + wait_ms;
    for (;;) {
        // FILE_FLAG_OVERLAPPED — щоб кожне читання/запис мали власний тайм-аут.
        pipe_ = CreateFileW(name.c_str(), GENERIC_READ | GENERIC_WRITE, 0, nullptr, OPEN_EXISTING,
                            FILE_FLAG_OVERLAPPED, nullptr);
        if (pipe_ != INVALID_HANDLE_VALUE) break;
        DWORD e = GetLastError();
        ULONGLONG now = GetTickCount64();
        if (now >= deadline) {
            err = "канал " + pipe_name + " недоступний: " + errs::win(e);
            return false;
        }
        DWORD left = static_cast<DWORD>(deadline - now);
        if (e == ERROR_PIPE_BUSY) {
            WaitNamedPipeW(name.c_str(), left);  // усі екземпляри зайняті: обмежено чекаємо на вільний
        } else if (e == ERROR_FILE_NOT_FOUND) {
            Sleep(left < 200 ? left : 200);  // служба ще не створила канал: повторна спроба під'єднання
        } else {
            err = "CreateFileW(" + pipe_name + "): " + errs::win(e);
            return false;
        }
    }

    DWORD mode = PIPE_READMODE_MESSAGE;  // читати цілими повідомленнями
    if (!SetNamedPipeHandleState(pipe_, &mode, nullptr, nullptr)) {
        err = "SetNamedPipeHandleState: " + errs::win(GetLastError());
        close();
        return false;
    }
    ev_ = CreateEventW(nullptr, TRUE, FALSE, nullptr);

    // Рукостискання: сервер повідомляє свій PID, журнал — свій.
    std::string hello = "HELLO;" + std::to_string(GetCurrentProcessId());
    char buf[jproto::kMaxMsg];
    DWORD got = 0, e = 0;
    if (!io(true, &hello[0], static_cast<DWORD>(hello.size()), got, jproto::kAckTimeoutMs, e) ||
        !io(false, buf, sizeof buf, got, jproto::kAckTimeoutMs, e)) {
        err = "рукостискання з журналом: " + errs::win(e);
        close();
        return false;
    }
    std::vector<std::string> f = txt::split(std::string(buf, got));
    if (f.size() != 2 || f[0] != "WELCOME") {
        err = "неочікувана відповідь журналу: " + std::string(buf, got);
        close();
        return false;
    }

    // PID сервера каналу від ядра (не з повідомлення) — для спостереження за процесом помічника.
    ULONG spid = 0;
    GetNamedPipeServerProcessId(pipe_, &spid);
    pid_ = spid;
    proc_ = OpenProcess(SYNCHRONIZE, FALSE, spid);
    stop_ = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    up_ = true;
    reported_ = false;
    if (proc_) watcher_ = std::thread(&JournalLink::watch, this);
    return true;
}

// Одна операція вводу-виводу з тайм-аутом. Для повідомленнєвого каналу ReadFile повертає рівно одне
// повідомлення; якщо воно не влізло в буфер — ERROR_MORE_DATA (вважаємо помилкою протоколу).
bool JournalLink::io(bool write, char* buf, DWORD n, DWORD& got, DWORD timeout, DWORD& err) {
    OVERLAPPED ov{};
    ov.hEvent = ev_;
    ResetEvent(ev_);
    got = 0;
    BOOL ok = write ? WriteFile(pipe_, buf, n, nullptr, &ov) : ReadFile(pipe_, buf, n, nullptr, &ov);
    if (!ok) {
        DWORD e = GetLastError();
        if (e != ERROR_IO_PENDING) {
            err = e;  // ERROR_BROKEN_PIPE / ERROR_NO_DATA / ERROR_MORE_DATA ...
            return false;
        }
    }
    if (WaitForSingleObject(ev_, timeout) != WAIT_OBJECT_0) {
        CancelIoEx(pipe_, &ov);                       // скасувати саме цю операцію
        GetOverlappedResult(pipe_, &ov, &got, TRUE);  // дочекатися підтвердження скасування
        err = WAIT_TIMEOUT;
        return false;
    }
    if (!GetOverlappedResult(pipe_, &ov, &got, FALSE)) {
        err = GetLastError();
        return false;
    }
    if (write && got != n) {  // неповний запис повідомлення
        err = ERROR_NO_DATA;
        return false;
    }
    return true;
}

JournalLink::Rc JournalLink::call(const std::string& kind, const std::string& payload, std::string& reply,
                                  std::string& why) {
    std::string down_code, down_detail;
    Rc rc = Rc::Down;
    {
        std::lock_guard<std::mutex> lk(io_m_);  // mutex каналу, НЕ mutex стану сервера
        if (!up_) {
            why = "JournalService недоступний";
            return Rc::Down;
        }
        unsigned long long seq = ++seq_;
        std::string msg = kind + ";" + std::to_string(seq) + (payload.empty() ? "" : ";" + payload);
        char buf[jproto::kMaxMsg];
        DWORD got = 0, e = 0;
        ULONGLONG deadline = GetTickCount64() + jproto::kAckTimeoutMs;

        if (msg.size() > jproto::kMaxMsg) {
            why = "повідомлення довше за 512 байтів";
            return Rc::Nak;
        }
        if (!io(true, &msg[0], static_cast<DWORD>(msg.size()), got, jproto::kAckTimeoutMs, e)) {
            down_code = e == WAIT_TIMEOUT ? "TIMEOUT" : "BROKEN_PIPE";
            down_detail = "WriteFile: " + errs::win(e);
        } else {
            for (;;) {
                ULONGLONG now = GetTickCount64();
                DWORD left = now < deadline ? static_cast<DWORD>(deadline - now) : 0;
                if (!io(false, buf, sizeof buf, got, left, e)) {
                    down_code = e == WAIT_TIMEOUT ? "TIMEOUT" : (e == ERROR_MORE_DATA ? "PROTOCOL" : "BROKEN_PIPE");
                    down_detail = "ReadFile: " + errs::win(e) + (e == WAIT_TIMEOUT ? " — немає ACK за 5 с, результат невідомий" : "");
                    break;
                }
                reply.assign(buf, got);
                std::vector<std::string> f = txt::split(reply);
                uint64_t rseq = 0;
                if (f.size() < 2 || !txt::parse_u64(f[1], rseq)) {
                    down_code = "PROTOCOL";
                    down_detail = "некоректна відповідь: " + reply;
                    break;
                }
                if (rseq < seq) continue;  // запізніла відповідь на попередній запит — відкинути
                if (rseq != seq) {
                    down_code = "PROTOCOL";
                    down_detail = "seq " + f[1] + " замість " + std::to_string(seq);
                    break;
                }
                if (f[0] == "ACK") return Rc::Ack;
                why = "NAK " + (f.size() > 2 ? f[2] : std::string("?"));
                return Rc::Nak;
            }
        }
        why = down_detail;
        rc = Rc::Down;
    }
    // Після тайм-ауту або обриву стан журналу невідомий: далі канал не використовуємо.
    mark_down(down_code, down_detail);
    return rc;
}

void JournalLink::mark_down(const std::string& code, const std::string& detail) {
    up_ = false;
    if (reported_.exchange(true)) return;  // повідомити лише один раз
    if (on_down_) on_down_(code, detail);
}

// Окремий потік: чекає завершення процесу JournalService (HANDLE процесу стає signaled).
void JournalLink::watch() {
    HANDLE hs[2] = {proc_, stop_};
    DWORD w = WaitForMultipleObjects(2, hs, FALSE, INFINITE);
    if (w == WAIT_OBJECT_0) {
        DWORD code = 0;
        GetExitCodeProcess(proc_, &code);
        mark_down("EXITED", "процес JournalService PID " + std::to_string(pid_) + " завершився, код " +
                                std::to_string(code));
        CancelIoEx(pipe_, nullptr);  // розблокувати можливе очікування в call()
    }
}

void JournalLink::close() {
    up_ = false;
    reported_ = true;  // контрольоване закриття — без події HELPER_DOWN
    if (stop_) SetEvent(stop_);
    if (watcher_.joinable()) watcher_.join();
    std::lock_guard<std::mutex> lk(io_m_);
    if (pipe_ != INVALID_HANDLE_VALUE) CloseHandle(pipe_);  // журнал побачить ERROR_BROKEN_PIPE
    if (ev_) CloseHandle(ev_);
    if (proc_) CloseHandle(proc_);
    if (stop_) CloseHandle(stop_);
    pipe_ = INVALID_HANDLE_VALUE;
    ev_ = proc_ = stop_ = nullptr;
}
