// journal_service.cpp — JournalService: окремий процес, що зберігає переходи стану бронювань.
// Власник: Студент 3 (Манойленко Яна).
//
// IPC №2: Windows Named Pipe \\.\pipe\Lab7ReserveJournal (сервер каналу — цей процес).
// Прикладна функція: кожен перехід RESERVE / CANCEL / EXPIRE дописується в out\reservations.csv,
// скидається на диск (FlushFileBuffers) і лише ПІСЛЯ цього сервер отримує ACK.
//
// Запуск:  journal_service.exe [--pipe \\.\pipe\Lab7ReserveJournal] [--out out\reservations.csv]
//                              [--log out\journal_log.csv] [--delay-ms N] [--quiet]
//   --delay-ms N  — тестова затримка перед кожною відповіддю (демонстрація тайм-ауту сервера)
// Завершення: Ctrl+C або "lab7ctl signal journal_stop" (контрольоване), taskkill /F (аварійне, тест T6).
#include "../common/win.h"
#include "../common/errors.h"
#include "../common/event_log.h"
#include "../common/journal_proto.h"
#include "../common/testsync.h"
#include "../common/text_util.h"
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>

static elog::EventLog g_log;
static std::atomic<bool> g_stop{false};
static std::atomic<bool> g_main_done{false};
static HANDLE g_main_thread = nullptr;
static HANDLE g_results = INVALID_HANDLE_VALUE;
static DWORD g_delay_ms = 0;
static unsigned long g_server_pid = 0;
static unsigned long g_records = 0;

// Контрольована зупинка з іншого потоку. Головний потік може бути заблокований у синхронному
// ConnectNamedPipe / ReadFile — перериваємо це очікування через CancelSynchronousIo
// (повторюємо, доки головний потік не завершиться: він міг ще не дійти до блокуючого виклику).
static void stop_main(const char* why) {
    if (g_stop.exchange(true)) return;
    g_log.write("-", "PIPE", "STOP", "REQUESTED", why, true);
    for (int i = 0; i < 100 && !g_main_done; ++i) {
        CancelSynchronousIo(g_main_thread);
        Sleep(50);
    }
}

// Ctrl+C / закриття вікна: обробник викликається ОС в окремому потоці.
static BOOL WINAPI on_ctrl(DWORD) {
    stop_main("Ctrl+C");
    return TRUE;
}

// Запис одного переходу у файл результатів + скидання буферів ОС на диск.
static bool append_record(const std::string& line) {
    DWORD put = 0;
    if (!WriteFile(g_results, line.data(), static_cast<DWORD>(line.size()), &put, nullptr) || put != line.size())
        return false;
    return FlushFileBuffers(g_results) != 0;
}

// Обробка одного повідомлення від сервера; повертає відповідь.
static std::string handle(const std::string& msg) {
    std::vector<std::string> f = txt::split(msg);
    const std::string& kind = f[0];

    if (kind == "HELLO" && f.size() == 2) {
        g_server_pid = std::strtoul(f[1].c_str(), nullptr, 10);
        g_log.write("SRV", "PIPE", "HELLO", "OK", "server_pid=" + f[1], true);
        return "WELCOME;" + std::to_string(GetCurrentProcessId());
    }

    uint64_t seq = 0;
    if (f.size() < 2 || !txt::parse_u64(f[1], seq)) {
        g_log.write("SRV", "PIPE", "?", "NAK", "некоректне повідомлення: " + msg, true);
        return "NAK;0;BAD_MESSAGE";
    }
    std::string s = std::to_string(seq);

    if (kind == "PROBE" && f.size() == 3 && txt::clean_field(f[2])) {
        g_log.write("SRV", "#" + s, "PROBE", "ACK", "token=" + f[2]);
        return "ACK;" + s + ";PROBE;" + f[2] + ";" + std::to_string(GetCurrentProcessId());
    }

    if (kind == "REC" && f.size() == 6) {
        const std::string &op = f[2], &res = f[3], &owner = f[4], &ttl = f[5];
        bool known_op = (op == "RESERVE" || op == "CANCEL" || op == "EXPIRE");
        if (!known_op || !txt::clean_field(res) || !txt::clean_field(owner) || !txt::clean_field(ttl)) {
            g_log.write("SRV", "#" + s, op, "NAK", "BAD_MESSAGE " + msg, true);
            return "NAK;" + s + ";BAD_MESSAGE";
        }
        std::string line = elog::now_text() + ";" + std::to_string(GetCurrentProcessId()) + ";" + s + ";" + op +
                           ";" + res + ";" + owner + ";" + ttl + ";" + std::to_string(g_server_pid) + "\n";
        if (!append_record(line)) {
            DWORD e = GetLastError();
            g_log.write("SRV", "#" + s, op, "NAK", "IO_ERROR " + errs::win(e), true);
            return "NAK;" + s + ";IO_ERROR";
        }
        ++g_records;
        g_log.write(owner, "#" + s, op, "ACK", res + " ttl=" + ttl + " (записів: " + std::to_string(g_records) + ")",
                    true);
        return "ACK;" + s + ";" + op + ";" + res + ";" + owner;
    }

    g_log.write("SRV", "#" + s, kind, "NAK", "невідоме повідомлення: " + msg, true);
    return "NAK;" + s + ";BAD_MESSAGE";
}

// Обслуговування одного підключеного сервера, доки він не закриє канал.
static void serve(HANDLE pipe) {
    char buf[jproto::kMaxMsg];
    for (;;) {
        DWORD got = 0;
        if (!ReadFile(pipe, buf, sizeof buf, &got, nullptr)) {
            DWORD e = GetLastError();
            if (e == ERROR_MORE_DATA) {  // повідомлення довше за 512 байтів: дочитати і відхилити
                while (!ReadFile(pipe, buf, sizeof buf, &got, nullptr) && GetLastError() == ERROR_MORE_DATA) {
                }
                g_log.write("SRV", "PIPE", "READ", "NAK", "повідомлення > 512 байтів", true);
                const char nak[] = "NAK;0;TOO_LONG";
                DWORD put = 0;
                WriteFile(pipe, nak, sizeof nak - 1, &put, nullptr);
                continue;
            }
            if (e == ERROR_BROKEN_PIPE)
                g_log.write("SRV", "PIPE", "READ", "EOF", "сервер закрив канал " + errs::win(e), true);
            else if (e == ERROR_OPERATION_ABORTED)
                g_log.write("-", "PIPE", "READ", "STOP", "очікування перервано (Ctrl+C)", true);
            else
                g_log.write("SRV", "PIPE", "READ", "ERROR", errs::win(e), true);
            return;
        }
        std::string reply = handle(std::string(buf, got));
        if (g_delay_ms && reply.rfind("ACK;", 0) == 0) Sleep(g_delay_ms);  // тестова модель повільного журналу (--delay-ms)
        DWORD put = 0;
        if (!WriteFile(pipe, reply.data(), static_cast<DWORD>(reply.size()), &put, nullptr) || put != reply.size()) {
            g_log.write("SRV", "PIPE", "WRITE", "ERROR", errs::win(GetLastError()), true);
            return;
        }
    }
}

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    std::string pipe_name = jproto::kDefaultPipe, out_path = "out\\reservations.csv", log_path = "out\\journal_log.csv";
    bool quiet = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--pipe" && i + 1 < argc) pipe_name = argv[++i];
        else if (a == "--out" && i + 1 < argc) out_path = argv[++i];
        else if (a == "--log" && i + 1 < argc) log_path = argv[++i];
        else if (a == "--delay-ms" && i + 1 < argc) g_delay_ms = static_cast<DWORD>(std::strtoul(argv[++i], nullptr, 10));
        else if (a == "--quiet") quiet = true;
        else {
            fprintf(stderr, "Використання: journal_service.exe [--pipe NAME] [--out FILE] [--log FILE] [--delay-ms N] [--quiet]\n");
            return 1;
        }
    }

    DWORD pid = GetCurrentProcessId();
    wchar_t title[96];
    swprintf(title, 96, L"JournalService  PID %lu", pid);
    SetConsoleTitleW(title);
    if (!g_log.open(log_path, "JOURNAL", !quiet)) {
        fprintf(stderr, "Не вдалося відкрити журнал %s: %s\n", log_path.c_str(), errs::win(GetLastError()).c_str());
        return 2;
    }

    // Іменований канал: двобічний, повідомленнєвий, лише локальні клієнти, один екземпляр.
    HANDLE pipe = CreateNamedPipeW(elog::widen(pipe_name).c_str(), PIPE_ACCESS_DUPLEX | FILE_FLAG_FIRST_PIPE_INSTANCE,
                                   PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS,
                                   1, jproto::kMaxMsg, jproto::kMaxMsg, 0, nullptr);
    if (pipe == INVALID_HANDLE_VALUE) {
        DWORD e = GetLastError();
        g_log.write("-", "PIPE", "CREATE", "ERROR",
                    errs::win(e) + (e == ERROR_ACCESS_DENIED || e == ERROR_PIPE_BUSY ? " — канал уже створено іншим екземпляром" : ""),
                    true);
        return 3;
    }

    // Файл результатів варіанта: новий для кожного сеансу служби.
    elog::ensure_parent_dir(out_path);
    g_results = CreateFileW(elog::widen(out_path).c_str(), GENERIC_WRITE, FILE_SHARE_READ, nullptr, CREATE_ALWAYS,
                            FILE_ATTRIBUTE_NORMAL, nullptr);
    if (g_results == INVALID_HANDLE_VALUE) {
        g_log.write("-", "FILE", "OPEN", "ERROR", out_path + " " + errs::win(GetLastError()), true);
        CloseHandle(pipe);
        return 2;
    }
    append_record("time;journal_pid;seq;op;resource;owner;ttl_ms;server_pid\n");

    DuplicateHandle(GetCurrentProcess(), GetCurrentThread(), GetCurrentProcess(), &g_main_thread, 0, FALSE,
                    DUPLICATE_SAME_ACCESS);
    SetConsoleCtrlHandler(on_ctrl, TRUE);
    tsync::Events sync;
    HANDLE exit_ev = CreateEventW(nullptr, TRUE, FALSE, nullptr);
    std::thread stopper([&] {  // зупинка з іншого процесу: lab7ctl signal journal_stop
        HANDLE hs[2] = {sync.get("journal_stop"), exit_ev};
        if (hs[0] && WaitForMultipleObjects(2, hs, FALSE, INFINITE) == WAIT_OBJECT_0) stop_main("подія journal_stop");
    });

    printf("JournalService  PID=%lu\n  канал:      %s (duplex, message, лише локальні клієнти)\n  результати: %s\n%s\n",
           pid, pipe_name.c_str(), out_path.c_str(), g_delay_ms ? "  УВАГА: тестова затримка відповіді ввімкнена" : "");
    g_log.write("-", "PIPE", "START", "OK", pipe_name + (g_delay_ms ? " delay_ms=" + std::to_string(g_delay_ms) : ""), true);

    while (!g_stop) {
        printf("Очікую підключення ReservationServer...\n");
        fflush(stdout);
        BOOL ok = ConnectNamedPipe(pipe, nullptr);
        DWORD e = ok ? ERROR_SUCCESS : GetLastError();
        if (!ok && e != ERROR_PIPE_CONNECTED) {  // ERROR_PIPE_CONNECTED: клієнт встиг під'єднатися раніше — це успіх
            if (g_stop) break;
            g_log.write("-", "PIPE", "CONNECT", "ERROR", errs::win(e), true);
            break;
        }
        ULONG client_pid = 0;
        GetNamedPipeClientProcessId(pipe, &client_pid);
        g_log.write("SRV", "PIPE", "CONNECT", "OK", "client_pid=" + std::to_string(client_pid), true);
        serve(pipe);
        DisconnectNamedPipe(pipe);  // звільнити екземпляр для наступного сервера
        g_server_pid = 0;
    }

    g_main_done = true;
    SetEvent(exit_ev);
    stopper.join();
    CloseHandle(exit_ev);
    CloseHandle(pipe);
    CloseHandle(g_results);
    g_log.write("-", "PIPE", "STOP", "OK", "записів у файлі: " + std::to_string(g_records), true);
    if (g_main_thread) CloseHandle(g_main_thread);
    return 0;
}
