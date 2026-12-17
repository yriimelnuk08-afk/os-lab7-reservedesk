// reserve_client.cpp — клієнт ReserveDesk (A, B, C).
// Власник: Студент 2 (Строкош Анна): протокол, команди, приймання відповідей і подій, розрив зв'язку.
//
// Окремий потік-читач приймає ВСІ кадри з сокета: RES віддає головному потоку (той чекає відповідь
// на свій єдиний незавершений REQ), EVT друкує одразу — навіть коли користувач нічого не вводить.
//
// Запуск: reserve_client.exe --id A [--port 50707] [--script tests\t2_A.txt] [--timeout 10000] [--log FILE]
//
// Прикладні команди (надсилаються серверу):
//   RESERVE S1 15000 | CANCEL S1 | STATUS S1 | LIST | PROBE [token] | DIAG | QUIT
// Службові команди клієнта (для тестів, не є запитами):
//   RAW <текст>        надіслати рядок як є (перевірка валідації сервера)
//   RAWLONG <n>        надіслати кадр довжиною понад n байтів
//   DROP               розірвати з'єднання без QUIT (тест T5)
//   WAIT <EVT> [arg|-] [ms]   дочекатися події, напр. WAIT EXPIRED S1 30000
//   EXPECT a|b|...     перевірити останню відповідь (OK / ERR / код / підрядок)
//   GO <name> [ms] / SIGNAL <name>   узгодження сценарію між процесами (common/testsync.h)
//   ECHO <текст>, HELP
#include "../common/win.h"
#include "../common/errors.h"
#include "../common/event_log.h"
#include "../common/proc_stats.h"
#include "../common/protocol.h"
#include "../common/testsync.h"
#include "../common/text_util.h"

#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <fstream>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

static SOCKET g_sock = INVALID_SOCKET;
static std::string g_id;
static elog::EventLog g_log;
static tsync::Events g_sync;
static DWORD g_timeout = proto::kReplyTimeoutMs;
static uint64_t g_next_id = 0;
static std::mutex g_send_m;

// Спільне між читачем і головним потоком
static std::mutex g_m;
static std::condition_variable g_cv;
static uint64_t g_want = 0;      // ID незавершеного запиту (0 — немає)
static bool g_want_any = false;  // RAW: прийняти будь-яку відповідь
static bool g_have = false;
static std::string g_reply;
static std::deque<std::string> g_events;  // непрочитані EVT для WAIT
static bool g_lost = false;
static std::atomic<bool> g_closing{false};  // QUIT надіслано: EOF від сервера очікуваний

static std::string g_last;  // остання відповідь (для EXPECT)
static int g_checks = 0, g_failed = 0;

static void out(const std::string& s) {
    std::lock_guard<std::mutex> lk(g_send_m);  // не змішувати рядки читача і головного потоку
    printf("%s\n", s.c_str());
    fflush(stdout);
}

// ---------------------------------------------------------------- потік-читач
static void reader_main() {
    proto::LineReader rd(g_sock, proto::kMaxReply);
    std::string line;
    int e = 0;
    for (;;) {
        proto::LineReader::Result r = rd.next(line, e);
        if (r != proto::LineReader::LINE) {
            std::string why = r == proto::LineReader::CLOSED ? "сервер закрив з'єднання (EOF)"
                              : r == proto::LineReader::TOO_LONG ? "кадр від сервера довший за 4096 байтів"
                                                                 : "recv: " + errs::wsa(e);
            {
                std::lock_guard<std::mutex> lk(g_m);
                g_lost = true;
            }
            g_cv.notify_all();
            if (g_closing) {  // сокет закриваємо ми самі (QUIT / DROP / відмова HELLO)
                out("  .. з'єднання закрито");
                return;
            }
            out("  !! " + why);
            g_log.write(g_id, "TCP", "RECV", "LOST", why, false);
            return;
        }
        if (line.rfind("EVT;", 0) == 0) {  // подія: не є відповіддю на запит
            out("  <= " + line + "        [подія]");
            g_log.write(g_id, "EVT", txt::split(line)[1], "RECV", line, false);
            {
                std::lock_guard<std::mutex> lk(g_m);
                g_events.push_back(line);
            }
            g_cv.notify_all();
            continue;
        }
        std::vector<std::string> f = txt::split(line);
        uint64_t rid = 0;
        bool delivered = false;
        if (f.size() >= 3 && f[0] == "RES" && txt::parse_u64(f[1], rid)) {
            std::lock_guard<std::mutex> lk(g_m);
            if (g_want_any || (g_want != 0 && rid == g_want)) {
                g_reply = line;
                g_have = true;
                g_want = 0;
                g_want_any = false;
                delivered = true;
            }
        }
        if (delivered)
            g_cv.notify_all();
        else
            out("  <= " + line + "        [без очікуваного запиту: запізніла або чужа відповідь]");
    }
}

// ---------------------------------------------------------------- запит/відповідь
// Надсилає один кадр і чекає відповідь зі строком g_timeout. Повертає "" при тайм-ауті або розриві.
static std::string exchange(const std::string& frame, uint64_t id, bool any, const std::string& op) {
    {
        std::lock_guard<std::mutex> lk(g_m);
        if (g_lost) {
            out("  !! немає з'єднання — " + op + " не надіслано");
            return "";
        }
        g_want = id;
        g_want_any = any;
        g_have = false;
    }
    out("  => " + (frame.size() > 120 ? frame.substr(0, 120) + "... (" + std::to_string(frame.size()) + " байтів)" : frame));
    double t0 = pstat::mono_ms();
    bool sent;
    {
        std::lock_guard<std::mutex> lk(g_send_m);
        sent = proto::send_line(g_sock, frame);
    }
    if (!sent) {
        out("  !! send: " + errs::wsa(WSAGetLastError()));
        std::lock_guard<std::mutex> lk(g_m);
        g_want = 0;
        g_want_any = false;
        return "";
    }
    std::unique_lock<std::mutex> lk(g_m);
    bool got = g_cv.wait_for(lk, std::chrono::milliseconds(g_timeout), [] { return g_have || g_lost; });
    double rtt = pstat::mono_ms() - t0;
    if (got && g_have) {
        std::string r = g_reply;
        g_have = false;
        lk.unlock();
        char t[32];
        snprintf(t, sizeof t, "  (%.2f мс)", rtt);
        out("  <= " + r + t);
        std::vector<std::string> f = txt::split(r);
        g_log.write(g_id, "#" + (f.size() > 1 ? f[1] : std::string("?")), op, f.size() > 2 ? f[2] : "?", r, false);
        return r;
    }
    g_want = 0;
    g_want_any = false;
    bool lost = g_lost;
    lk.unlock();
    if (!lost) {
        out("  !! тайм-аут " + std::to_string(g_timeout / 1000) + " с: результат " + op + " НЕВІДОМИЙ (не вважаємо успіхом)");
        g_log.write(g_id, "#" + std::to_string(id), op, "TIMEOUT", "результат невідомий", false);
    }
    return "";
}

static std::string request(const std::string& op, const std::vector<std::string>& args) {
    uint64_t id = ++g_next_id;
    std::string frame = "REQ;" + std::to_string(id) + ";" + g_id + ";" + op;
    for (auto& a : args) frame += ";" + a;
    return exchange(frame, id, false, op);
}

// ---------------------------------------------------------------- службові команди
static void expect(const std::string& spec) {
    ++g_checks;
    std::vector<std::string> f = txt::split(g_last);
    std::string status = f.size() > 2 ? f[2] : "";
    std::string body = f.size() > 2 ? g_last.substr(g_last.find(';', 4) + 1) : g_last;
    bool ok = false;
    for (auto& alt : txt::split(spec, '|')) {
        if (alt == "OK" || alt == "ERR") ok = ok || status == alt;
        else if (alt == "NONE") ok = ok || g_last.empty();
        else ok = ok || (!alt.empty() && body.find(alt) != std::string::npos);
    }
    if (!ok) ++g_failed;
    out(std::string("  ") + (ok ? "[PASS]" : "[FAIL]") + " очікується " + spec + (ok ? "" : ", отримано: " + (g_last.empty() ? "<немає відповіді>" : g_last)));
    g_log.write(g_id, "CHECK", "EXPECT", ok ? "PASS" : "FAIL", spec + " <- " + g_last, false);
}

// WAIT EXPIRED S1 30000: чекати подію типу type (і з першим полем arg, якщо не "-")
static void wait_event(const std::string& type, const std::string& arg, DWORD ms) {
    out("  .. чекаю EVT;" + type + (arg == "-" ? "" : ";" + arg) + " (до " + std::to_string(ms / 1000) + " с, без запитів)");
    double t0 = pstat::mono_ms();
    std::unique_lock<std::mutex> lk(g_m);
    std::string found;
    auto match = [&] {
        for (auto it = g_events.begin(); it != g_events.end(); ++it) {
            std::vector<std::string> f = txt::split(*it);
            if (f.size() >= 2 && f[1] == type && (arg == "-" || (f.size() >= 3 && f[2] == arg))) {
                found = *it;
                g_events.erase(it);
                return true;
            }
        }
        return g_lost;
    };
    bool ok = g_cv.wait_for(lk, std::chrono::milliseconds(ms), match) && !found.empty();
    lk.unlock();
    g_last = found;
    char t[48];
    snprintf(t, sizeof t, " через %.0f мс", pstat::mono_ms() - t0);
    out(ok ? "  .. отримано " + found + t : "  !! подію не отримано за " + std::to_string(ms / 1000) + " с");
}

static void print_help() {
    out("Команди: RESERVE S1 15000 | CANCEL S1 | STATUS S1 | LIST | PROBE [token] | DIAG | QUIT\n"
        "Службові: RAW <рядок> | RAWLONG <n> | DROP | WAIT <EVT> [arg|-] [ms] | EXPECT a|b | GO <name> [ms] | SIGNAL <name> | ECHO <текст>");
}

// Виконує одну команду. Повертає false, коли сеанс завершено (QUIT / DROP).
static bool run_command(const std::string& raw_line) {
    std::string line = txt::trim(raw_line);
    if (line.empty() || line[0] == '#') return true;
    std::vector<std::string> w = txt::words(line);
    std::string cmd = txt::upper(w[0]);
    std::vector<std::string> args(w.begin() + 1, w.end());
    auto arg_ms = [&](size_t i, DWORD def) { return args.size() > i ? static_cast<DWORD>(std::strtoul(args[i].c_str(), nullptr, 10)) : def; };

    if (cmd == "ECHO") {
        out("\n== " + line.substr(4 < line.size() ? 5 : line.size()) + " ==");
    } else if (cmd == "HELP") {
        print_help();
    } else if (cmd == "EXPECT") {
        expect(args.empty() ? "OK" : args[0]);
    } else if (cmd == "GO" && !args.empty() && tsync::valid_name(args[0])) {
        DWORD ms = arg_ms(1, 60000);
        out("  .. GO " + args[0] + ": чекаю сигнал іншого процесу");
        DWORD w8 = g_sync.wait(args[0], ms);
        out(w8 == WAIT_OBJECT_0 ? "  .. GO " + args[0] + ": отримано" : "  !! GO " + args[0] + ": тайм-аут");
    } else if (cmd == "SIGNAL" && !args.empty() && tsync::valid_name(args[0])) {
        g_sync.signal(args[0]);
        out("  .. SIGNAL " + args[0]);
    } else if (cmd == "WAIT" && !args.empty()) {
        wait_event(txt::upper(args[0]), args.size() > 1 ? args[1] : "-", arg_ms(2, 30000));
    } else if (cmd == "RAW") {
        std::string text = txt::trim(line.substr(3));
        g_last = exchange(text, 0, true, "RAW");
    } else if (cmd == "RAWLONG") {
        size_t n = args.empty() ? 600 : std::strtoul(args[0].c_str(), nullptr, 10);
        uint64_t id = ++g_next_id;
        std::string frame = "REQ;" + std::to_string(id) + ";" + g_id + ";PROBE;" + std::string(n, 'x');
        g_last = exchange(frame, 0, true, "RAWLONG");
    } else if (cmd == "DROP") {
        out("  !! DROP: закриваю сокет без QUIT (RST)");
        LINGER lg{1, 0};  // l_onoff=1, l_linger=0: closesocket надсилає RST
        setsockopt(g_sock, SOL_SOCKET, SO_LINGER, reinterpret_cast<const char*>(&lg), sizeof lg);
        g_log.write(g_id, "TCP", "DROP", "OK", "закрито без QUIT", false);
        g_closing = true;
        closesocket(g_sock);
        g_sock = INVALID_SOCKET;
        return false;
    } else {
        // Прикладна операція: OP і аргументи через ';'
        for (auto& a : args)
            if (a.find(';') != std::string::npos) {
                out("  !! аргумент не може містити ';' (для довільного кадру використай RAW)");
                return true;
            }
        if (cmd == "PROBE" && args.empty()) args.push_back(g_id + "-" + std::to_string(g_next_id + 1));
        if (cmd == "QUIT") g_closing = true;
        g_last = request(cmd, args);
        if (cmd == "QUIT") return false;
    }
    return true;
}

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    SetConsoleCP(CP_UTF8);
    unsigned short port = proto::kDefaultPort;
    std::string script, log_path;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--id" && i + 1 < argc) g_id = argv[++i];
        else if (a == "--port" && i + 1 < argc) port = static_cast<unsigned short>(std::atoi(argv[++i]));
        else if (a == "--script" && i + 1 < argc) script = argv[++i];
        else if (a == "--timeout" && i + 1 < argc) g_timeout = static_cast<DWORD>(std::strtoul(argv[++i], nullptr, 10));
        else if (a == "--log" && i + 1 < argc) log_path = argv[++i];
        else {
            fprintf(stderr, "Використання: reserve_client.exe --id A [--port 50707] [--script FILE] [--timeout ms] [--log FILE]\n");
            return 1;
        }
    }
    if (g_id.empty()) {
        fprintf(stderr, "Потрібно вказати --id (A, B, C)\n");
        return 1;
    }
    DWORD pid = GetCurrentProcessId();
    wchar_t title[96];
    swprintf(title, 96, L"Client %hs  PID %lu", g_id.c_str(), pid);
    SetConsoleTitleW(title);
    g_log.open(log_path.empty() ? "out\\client_" + g_id + "_log.csv" : log_path, "CLIENT", false);

    // Сценарій читаємо одразу, а всі події GO відкриваємо заздалегідь: сигнал не загубиться.
    std::vector<std::string> lines;
    if (!script.empty()) {
        std::ifstream in(script);
        if (!in) {
            fprintf(stderr, "Не вдалося відкрити сценарій %s\n", script.c_str());
            return 1;
        }
        for (std::string l; std::getline(in, l);) {
            lines.push_back(l);
            std::vector<std::string> w = txt::words(txt::trim(l));
            if (w.size() >= 2 && (txt::upper(w[0]) == "GO" || txt::upper(w[0]) == "SIGNAL")) g_sync.get(w[1]);
        }
    }

    proto::Winsock wsa;
    if (wsa.rc != 0) {
        fprintf(stderr, "WSAStartup: %d\n", wsa.rc);
        return 2;
    }
    printf("Клієнт %s  PID=%lu  -> %s:%u%s\n", g_id.c_str(), pid, proto::kHost, port,
           script.empty() ? "" : ("  сценарій " + script).c_str());
    int e = 0;
    g_sock = proto::connect_loopback(port, e);
    if (g_sock == INVALID_SOCKET) {
        printf("  !! connect: %s — сервер не запущено?\n", errs::wsa(e).c_str());
        g_log.write(g_id, "TCP", "CONNECT", "ERROR", errs::wsa(e), false);
        if (!script.empty()) system("pause");
        return 2;
    }
    std::thread reader(reader_main);

    // HELLO прив'язує логічний ID до з'єднання
    std::string hello = request("HELLO", {"pid=" + std::to_string(pid)});
    std::vector<std::string> hf = txt::split(hello);
    if (hf.size() < 3 || hf[2] != "OK") {
        printf("  !! HELLO відхилено%s\n", hello.empty() ? "" : (" (" + hello + ")").c_str());
        g_closing = true;
        shutdown(g_sock, SD_BOTH);
        closesocket(g_sock);
        reader.join();
        if (!script.empty()) system("pause");
        return 2;
    }
    g_sync.signal("ready_" + g_id);  // для сценаріїв: клієнт під'єднаний

    bool active = true;
    for (size_t i = 0; i < lines.size() && active; ++i) active = run_command(lines[i]);
    if (!script.empty() && g_checks)
        out("\nПеревірки сценарію: " + std::to_string(g_checks - g_failed) + " з " + std::to_string(g_checks) + " PASS");

    if (active) {  // інтерактивний режим
        if (script.empty()) print_help();
        std::string l;
        for (;;) {
            printf("%s> ", g_id.c_str());
            fflush(stdout);
            if (!std::getline(std::cin, l)) {  // EOF stdin = QUIT
                run_command("QUIT");
                break;
            }
            if (!run_command(l)) break;
        }
    }

    if (g_sock != INVALID_SOCKET) {
        g_closing = true;
        shutdown(g_sock, SD_SEND);  // повідомити сервер про кінець потоку; читач отримає EOF
    }
    reader.join();
    if (g_sock != INVALID_SOCKET) closesocket(g_sock);
    return g_failed ? 4 : 0;
}
