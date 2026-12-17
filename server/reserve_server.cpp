// reserve_server.cpp — ReservationServer (варіант 8, ReserveDesk).
// Власник: Студент 1 (Мельник Юрій): з'єднання, прикладний стан, синхронізація, маршрутизація.
//
// IPC №1: TCP loopback 127.0.0.1:<port> (Winsock2), потік на кожне з'єднання.
// IPC №2: Named Pipe до JournalService (server/journal_link.cpp, Студент 3).
// Сервер — єдиний власник стану ресурсів S1, S2, S3.
//
// Запуск: reserve_server.exe [--port 50707] [--pipe \\.\pipe\Lab7ReserveJournal] [--log out\server_log.csv] [--quiet]
// Зупинка: Ctrl+C у вікні сервера або "lab7ctl signal server_stop".
#include "../common/win.h"
#include "../common/errors.h"
#include "../common/event_log.h"
#include "../common/journal_proto.h"
#include "../common/proc_stats.h"
#include "../common/protocol.h"
#include "../common/testsync.h"
#include "../common/text_util.h"
#include "journal_link.h"

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;  // монотонний годинник для строків бронювання
namespace E = proto::err;

// ---------------------------------------------------------------- з'єднання клієнта
struct Session {
    SOCKET sock = INVALID_SOCKET;
    std::string peer;  // "127.0.0.1:53122"
    std::string id;    // логічний ID після HELLO (A, B, C, L1..L10)
    std::string client_pid;
    std::set<uint64_t> used_ids;  // request_id унікальний у межах з'єднання

    std::mutex send_m;  // mutex запису: кадри RES та EVT одного сокета не перемішуються
    bool open = true;

    std::string tag() const { return id.empty() ? "?" : id; }

    bool send(const std::string& line) {
        std::lock_guard<std::mutex> lk(send_m);
        if (!open) return false;
        if (!proto::send_line(sock, line)) {  // SO_SNDTIMEO: повільний/мертвий одержувач
            open = false;
            shutdown(sock, SD_BOTH);  // читач цього з'єднання отримає помилку і звільнить ресурси
            return false;
        }
        return true;
    }
    void kill() {
        std::lock_guard<std::mutex> lk(send_m);
        if (open) {
            open = false;
            shutdown(sock, SD_BOTH);
        }
    }
    void close_socket() {
        std::lock_guard<std::mutex> lk(send_m);
        open = false;
        if (sock != INVALID_SOCKET) closesocket(sock);
        sock = INVALID_SOCKET;
    }
};
using SessionPtr = std::shared_ptr<Session>;

// ---------------------------------------------------------------- ресурс бронювання
struct Resource {
    const char* name = nullptr;
    bool reserved = false;
    bool pending = false;  // перехід чекає ACK журналу; інші зміни цього ресурсу відхиляються
    std::string owner;
    unsigned ttl = 0;
    Clock::time_point deadline{};
    Clock::time_point since{};
};

// ---------------------------------------------------------------- глобальний стан
static elog::EventLog g_log;
static JournalLink g_journal;
static tsync::Events g_sync;

static std::mutex g_state_m;  // захищає g_res; НЕ утримується під час вводу-виводу
static std::condition_variable g_lease_cv;
static std::array<Resource, 3> g_res = [] {
    std::array<Resource, 3> a{};
    a[0].name = "S1";
    a[1].name = "S2";
    a[2].name = "S3";
    return a;
}();

static std::mutex g_clients_m;  // захищає g_sessions і g_by_id
static std::condition_variable g_clients_cv;
static std::set<SessionPtr> g_sessions;
static std::map<std::string, SessionPtr> g_by_id;

static std::atomic<bool> g_stop{false};
static std::atomic<SOCKET> g_listen{INVALID_SOCKET};
static HANDLE g_exit_ev = nullptr;
static constexpr size_t kMaxSessions = 16;

static std::string num(unsigned long long v) { return std::to_string(v); }

static Resource* find_res(const std::string& n) {
    for (auto& r : g_res)
        if (n == r.name) return &r;
    return nullptr;
}

static long long remaining_ms(const Resource& r, Clock::time_point now) {
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(r.deadline - now).count();
    return ms > 0 ? ms : 0;
}

// ---------------------------------------------------------------- відповіді та події
static void reply_ok(Session& s, uint64_t id, const std::string& op, const std::string& data) {
    s.send("RES;" + num(id) + ";OK;" + data);
    g_log.write(s.tag(), "#" + num(id), op, "OK", data);
}

static void reply_err(Session& s, uint64_t id, const std::string& op, const char* code, const std::string& why) {
    s.send("RES;" + num(id) + ";ERR;" + code);
    g_log.write(s.tag(), "#" + num(id), op, std::string("ERR ") + code, why, true);
}

// EVT — усім підключеним клієнтам, що пройшли HELLO. Надсилання поза mutex стану.
static void broadcast(const std::string& type, const std::string& data) {
    std::vector<SessionPtr> targets;
    {
        std::lock_guard<std::mutex> lk(g_clients_m);
        for (auto& kv : g_by_id) targets.push_back(kv.second);
    }
    std::string line = "EVT;" + type + ";" + data, sent_to;
    for (auto& s : targets) {
        if (s->send(line)) {
            sent_to += (sent_to.empty() ? "" : ",") + s->id;
        } else {
            g_log.write(s->tag(), "EVT", type, "DROP", "не вдалося доставити (повільний або закритий клієнт) — від'єднано", true);
        }
    }
    g_log.write("*", "EVT", type, "SENT", data + " -> [" + sent_to + "]", true);
}

// ---------------------------------------------------------------- операції
static bool op_hello(Session& s, uint64_t id, const std::string& cid, const std::vector<std::string>& a) {
    if (!s.id.empty()) {
        reply_err(s, id, "HELLO", E::BAD_STATE, "HELLO уже виконано для " + s.id);
        return true;
    }
    if (!proto::valid_client_id(cid)) {
        reply_err(s, id, "HELLO", E::BAD_REQUEST, "недопустимий client_id '" + cid + "'");
        return true;
    }
    {
        std::lock_guard<std::mutex> lk(g_clients_m);
        if (g_by_id.count(cid)) {  // повторний одночасний ID
            s.send("RES;" + num(id) + ";ERR;" + E::DUPLICATE);
            g_log.write("?", "#" + num(id), "HELLO", "ERR DUPLICATE", cid + " уже підключений (" + g_by_id[cid]->peer + "), спроба з " + s.peer, true);
            return true;
        }
        for (auto& sp : g_sessions)
            if (sp.get() == &s) g_by_id[cid] = sp;
        s.id = cid;
    }
    if (!a.empty() && a[0].rfind("pid=", 0) == 0) s.client_pid = a[0].substr(4);
    s.send("RES;" + num(id) + ";OK;HELLO;" + cid + ";server_pid=" + num(GetCurrentProcessId()));
    g_log.write(cid, "#" + num(id), "HELLO", "OK", "client_pid=" + s.client_pid + " " + s.peer, true);
    return true;
}

static void op_reserve(Session& s, uint64_t id, const std::vector<std::string>& a) {
    uint64_t ttl = 0;
    if (a.size() != 2 || !txt::parse_u64(a[1], ttl) || ttl < proto::kTtlMin || ttl > proto::kTtlMax) {
        reply_err(s, id, "RESERVE", E::BAD_REQUEST, "очікується RESERVE <S1..S3> <3000..30000>");
        return;
    }
    Resource* r = find_res(a[0]);
    if (!r) {
        reply_err(s, id, "RESERVE", E::NOT_FOUND, "ресурс " + a[0]);
        return;
    }
    // 1) перевірка і захоплення — одна дія під mutex стану
    std::string busy_by;
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        if (r->reserved || r->pending) {
            busy_by = r->owner;
        } else {
            r->pending = true;  // FREE -> PENDING: конкурент уже отримає CONFLICT
            r->owner = s.id;
        }
    }
    if (!busy_by.empty()) {
        reply_err(s, id, "RESERVE", E::CONFLICT, std::string(r->name) + " зайнятий, власник " + busy_by);
        return;
    }
    // 2) запис у журнал — БЕЗ mutex стану (довгий ввід-вивід)
    std::string rep, why;
    JournalLink::Rc rc = g_journal.call("REC", "RESERVE;" + std::string(r->name) + ";" + s.id + ";" + num(ttl), rep, why);
    // 3) підтвердження або відкат
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        r->pending = false;
        if (rc == JournalLink::Rc::Ack) {
            r->reserved = true;
            r->ttl = static_cast<unsigned>(ttl);
            r->since = Clock::now();
            r->deadline = r->since + std::chrono::milliseconds(ttl);
        } else {
            r->owner.clear();  // стан не змінено
        }
    }
    g_lease_cv.notify_all();
    if (rc == JournalLink::Rc::Ack)
        reply_ok(s, id, "RESERVE", "RESERVED;" + std::string(r->name) + ";" + s.id + ";" + num(ttl));
    else
        reply_err(s, id, "RESERVE", E::HELPER_ERROR, why + " — бронювання не виконано");
}

static void op_cancel(Session& s, uint64_t id, const std::vector<std::string>& a) {
    if (a.size() != 1) {
        reply_err(s, id, "CANCEL", E::BAD_REQUEST, "очікується CANCEL <S1..S3>");
        return;
    }
    Resource* r = find_res(a[0]);
    if (!r) {
        reply_err(s, id, "CANCEL", E::NOT_FOUND, "ресурс " + a[0]);
        return;
    }
    const char* code = nullptr;
    std::string why;
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        if (!r->reserved || r->owner != s.id) {
            code = E::CONFLICT;
            why = std::string(r->name) + (r->reserved ? " належить " + r->owner : " вільний") + "; скасувати може лише власник";
        } else if (r->pending) {
            code = E::BUSY;
            why = std::string(r->name) + " — перехід уже виконується";
        } else {
            r->pending = true;
        }
    }
    if (code) {
        reply_err(s, id, "CANCEL", code, why);
        return;
    }
    std::string rep;
    JournalLink::Rc rc = g_journal.call("REC", "CANCEL;" + std::string(r->name) + ";" + s.id + ";0", rep, why);
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        r->pending = false;
        if (rc == JournalLink::Rc::Ack) {
            r->reserved = false;
            r->owner.clear();
        }
    }
    g_lease_cv.notify_all();
    if (rc == JournalLink::Rc::Ack)
        reply_ok(s, id, "CANCEL", "FREE;" + std::string(r->name));
    else
        reply_err(s, id, "CANCEL", E::HELPER_ERROR, why + " — бронювання залишилось");
}

static std::string describe(const Resource& r, Clock::time_point now, char sep) {
    std::string st = r.pending ? "PENDING" : (r.reserved ? "RESERVED" : "FREE");
    std::string owner = r.owner.empty() ? "-" : r.owner;
    long long left = r.reserved ? remaining_ms(r, now) : 0;
    return std::string(r.name) + sep + st + (sep == ';' ? ";" + owner + ";" + num(left)
                                                         : (r.reserved || r.pending ? ":" + owner + ":" + num(left) : ""));
}

static void op_status(Session& s, uint64_t id, const std::vector<std::string>& a) {
    if (a.size() != 1) {
        reply_err(s, id, "STATUS", E::BAD_REQUEST, "очікується STATUS <S1..S3>");
        return;
    }
    Resource* r = find_res(a[0]);
    if (!r) {
        reply_err(s, id, "STATUS", E::NOT_FOUND, "ресурс " + a[0]);
        return;
    }
    std::string d;
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        d = describe(*r, Clock::now(), ';');
    }
    reply_ok(s, id, "STATUS", d);  // S1;RESERVED;A;12345  |  S1;FREE;-;0
}

static void op_list(Session& s, uint64_t id, const std::vector<std::string>& a) {
    if (!a.empty()) {
        reply_err(s, id, "LIST", E::BAD_REQUEST, "LIST без аргументів");
        return;
    }
    std::string d;
    {
        std::lock_guard<std::mutex> lk(g_state_m);
        auto now = Clock::now();
        for (auto& r : g_res) d += (d.empty() ? "" : ",") + describe(r, now, '=');
    }
    reply_ok(s, id, "LIST", d);  // S1=FREE,S2=RESERVED:B:1200,S3=FREE
}

static void op_probe(Session& s, uint64_t id, const std::vector<std::string>& a) {
    if (a.size() != 1 || !txt::clean_field(a[0], 64)) {
        reply_err(s, id, "PROBE", E::BAD_REQUEST, "очікується PROBE <token>");
        return;
    }
    std::string rep, why;
    JournalLink::Rc rc = g_journal.call("PROBE", a[0], rep, why);
    std::vector<std::string> f = txt::split(rep);
    if (rc == JournalLink::Rc::Ack && f.size() == 5 && f[3] == a[0])  // ACK;seq;PROBE;token;pid
        reply_ok(s, id, "PROBE", "PROBE;" + a[0] + ";journal_pid=" + f[4]);
    else
        reply_err(s, id, "PROBE", E::HELPER_ERROR, rc == JournalLink::Rc::Ack ? "token не збігся: " + rep : why);
}

static void op_diag(Session& s, uint64_t id) {
    size_t clients;
    {
        std::lock_guard<std::mutex> lk(g_clients_m);
        clients = g_by_id.size();
    }
    char cpu[32];
    snprintf(cpu, sizeof cpu, "%.1f", pstat::cpu_ms());
    reply_ok(s, id, "DIAG", "DIAG;server_pid=" + num(GetCurrentProcessId()) + ";cpu_ms=" + cpu +
                                ";ws_kb=" + num(pstat::ws_kb()) + ";clients=" + num(clients) +
                                ";journal=" + (g_journal.up() ? "UP" : "DOWN") + ";journal_pid=" + num(g_journal.pid()));
}

static void unregister(Session& s) {
    std::lock_guard<std::mutex> lk(g_clients_m);
    auto it = g_by_id.find(s.id);
    if (it != g_by_id.end() && it->second.get() == &s) g_by_id.erase(it);
}

// Маршрутизація одного кадру. Повертає false, якщо з'єднання треба закрити (QUIT).
static bool handle(Session& s, const std::string& line) {
    std::vector<std::string> f = txt::split(line);
    uint64_t id = 0;
    if (f.size() < 4 || f[0] != "REQ" || !txt::parse_u64(f[1], id) || id == 0) {
        reply_err(s, 0, "?", E::BAD_REQUEST, "некоректний кадр: " + line.substr(0, 60));
        return true;
    }
    const std::string op = f[3];
    if (!s.used_ids.insert(id).second) {
        reply_err(s, id, op, E::DUPLICATE, "request_id " + num(id) + " уже використано в цьому з'єднанні");
        return true;
    }
    std::vector<std::string> a(f.begin() + 4, f.end());
    if (op == "HELLO") return op_hello(s, id, f[2], a);
    if (s.id.empty()) {
        reply_err(s, id, op, E::BAD_STATE, "спочатку HELLO");
        return true;
    }
    if (f[2] != s.id) {
        reply_err(s, id, op, E::BAD_REQUEST, "client_id '" + f[2] + "' не збігається з HELLO (" + s.id + ")");
        return true;
    }
    if (op == "RESERVE") op_reserve(s, id, a);
    else if (op == "CANCEL") op_cancel(s, id, a);
    else if (op == "STATUS") op_status(s, id, a);
    else if (op == "LIST") op_list(s, id, a);
    else if (op == "PROBE") op_probe(s, id, a);
    else if (op == "DIAG") op_diag(s, id);
    else if (op == "QUIT") {
        unregister(s);  // ID звільняється ДО відповіді: клієнт може одразу під'єднатися знову
        s.send("RES;" + num(id) + ";OK;BYE");
        g_log.write(s.id, "#" + num(id), "QUIT", "OK", "BYE", true);
        return false;
    } else reply_err(s, id, op, E::UNKNOWN_OP, "невідома операція '" + op + "'");
    return true;
}

// ---------------------------------------------------------------- потік з'єднання
static void client_main(SessionPtr s) {
    proto::LineReader rd(s->sock, proto::kMaxRequest);
    std::string line, reason;
    int e = 0;
    for (;;) {
        proto::LineReader::Result r = rd.next(line, e);
        if (r == proto::LineReader::LINE) {
            if (!handle(*s, line)) {
                reason = "QUIT";
                break;
            }
            continue;
        }
        if (r == proto::LineReader::TOO_LONG) {
            reply_err(*s, 0, "?", E::BAD_REQUEST, "кадр довший за 512 байтів — з'єднання закрито");
            reason = "кадр > 512 байтів";
        } else if (r == proto::LineReader::CLOSED) {
            reason = "EOF без QUIT";
        } else {
            reason = "recv: " + errs::wsa(e);
        }
        break;
    }
    unregister(*s);
    s->close_socket();
    g_log.write(s->tag(), "TCP", "DISCONNECT", g_stop ? "STOP" : (reason == "QUIT" ? "OK" : "LOST"),
                reason + " (" + s->peer + ")", true);
    std::lock_guard<std::mutex> lk(g_clients_m);
    g_sessions.erase(s);
    g_clients_cv.notify_all();
}

// ---------------------------------------------------------------- автоматичне звільнення (lease)
// Окремий потік чекає найближчий дедлайн через condition_variable::wait_until — без запитів клієнтів
// і без busy-wait. Нове бронювання або скасування будить потік (notify_all).
static void lease_main() {
    std::unique_lock<std::mutex> lk(g_state_m);
    while (!g_stop) {
        Resource* next = nullptr;
        for (auto& r : g_res)
            if (r.reserved && !r.pending && (!next || r.deadline < next->deadline)) next = &r;
        if (!next) {
            g_lease_cv.wait(lk);
            continue;
        }
        if (Clock::now() < next->deadline) {
            g_lease_cv.wait_until(lk, next->deadline);
            continue;
        }
        // Строк минув: RESERVED -> FREE. Під час запису в журнал ресурс позначено PENDING.
        Resource& r = *next;
        r.pending = true;
        std::string owner = r.owner, name = r.name;
        long long held = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - r.since).count();
        unsigned ttl = r.ttl;
        lk.unlock();
        std::string rep, why;
        JournalLink::Rc rc = g_journal.call("REC", "EXPIRE;" + name + ";" + owner + ";" + num(ttl), rep, why);
        lk.lock();
        r.pending = false;
        r.reserved = false;  // строк дії вичерпано: ресурс звільняється навіть без журналу
        r.owner.clear();
        lk.unlock();
        if (rc == JournalLink::Rc::Ack)
            g_log.write(owner, "LEASE", "EXPIRE", "OK", name + " ttl=" + num(ttl) + " фактично=" + num(held) + " мс", true);
        else
            g_log.write(owner, "LEASE", "EXPIRE", "NOT_JOURNALED", name + " звільнено, але журнал не підтвердив: " + why, true);
        broadcast("EXPIRED", name + ";" + owner);
        lk.lock();
    }
}

// ---------------------------------------------------------------- зупинка
static void request_stop(const char* why) {
    if (g_stop.exchange(true)) return;
    g_log.write("-", "SRV", "STOP", "REQUESTED", why, true);
    SOCKET ls = g_listen.exchange(INVALID_SOCKET);
    if (ls != INVALID_SOCKET) closesocket(ls);  // accept() у головному потоці поверне помилку
    {
        std::lock_guard<std::mutex> lk(g_state_m);
    }
    g_lease_cv.notify_all();
}

static BOOL WINAPI on_ctrl(DWORD type) {
    request_stop(type == CTRL_C_EVENT ? "Ctrl+C" : "закриття вікна");
    if (type == CTRL_CLOSE_EVENT && g_exit_ev) WaitForSingleObject(g_exit_ev, 4000);
    return TRUE;
}

// Зупинка з іншого процесу: lab7ctl signal server_stop
static void stop_watch_main() {
    HANDLE hs[2] = {g_sync.get("server_stop"), g_exit_ev};
    if (hs[0] && WaitForMultipleObjects(2, hs, FALSE, INFINITE) == WAIT_OBJECT_0) request_stop("подія server_stop");
}

static void on_journal_down(const std::string& code, const std::string& detail) {
    g_log.write("-", "PIPE", "HELPER_DOWN", code, detail + " — далі лише STATUS/LIST/DIAG/QUIT", true);
    broadcast("HELPER_DOWN", "JournalService;" + code);
}

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    unsigned short port = proto::kDefaultPort;
    std::string pipe_name = jproto::kDefaultPipe, log_path = "out\\server_log.csv";
    bool quiet = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) port = static_cast<unsigned short>(std::atoi(argv[++i]));
        else if (a == "--pipe" && i + 1 < argc) pipe_name = argv[++i];
        else if (a == "--log" && i + 1 < argc) log_path = argv[++i];
        else if (a == "--quiet") quiet = true;
        else {
            fprintf(stderr, "Використання: reserve_server.exe [--port 50707] [--pipe NAME] [--log FILE] [--quiet]\n");
            return 1;
        }
    }
    DWORD pid = GetCurrentProcessId();
    wchar_t title[96];
    swprintf(title, 96, L"ReservationServer  PID %lu  port %u", pid, port);
    SetConsoleTitleW(title);
    if (!g_log.open(log_path, "SERVER", !quiet)) {
        fprintf(stderr, "Не вдалося відкрити журнал %s\n", log_path.c_str());
        return 2;
    }
    g_exit_ev = CreateEventW(nullptr, TRUE, FALSE, nullptr);

    proto::Winsock wsa;
    if (wsa.rc != 0) {
        g_log.write("-", "TCP", "WSAStartup", "ERROR", "код " + num(wsa.rc), true);
        return 2;
    }

    // 1. Помічник: під'єднатися до каналу JournalService
    printf("ReservationServer  PID=%lu\nПід'єднуюсь до %s ...\n", pid, pipe_name.c_str());
    fflush(stdout);
    g_journal.set_on_down(on_journal_down);
    std::string err;
    if (!g_journal.connect(pipe_name, jproto::kConnectWaitMs, err)) {
        g_log.write("-", "PIPE", "CONNECT", "ERROR", err + " — запустіть journal_service.exe", true);
        return 3;
    }
    g_log.write("-", "PIPE", "CONNECT", "OK", "journal_pid=" + num(g_journal.pid()), true);

    // 2. TCP: socket -> bind(127.0.0.1) -> listen
    SOCKET ls = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (ls == INVALID_SOCKET) {
        g_log.write("-", "TCP", "socket", "ERROR", errs::wsa(WSAGetLastError()), true);
        return 2;
    }
    SetHandleInformation(reinterpret_cast<HANDLE>(ls), HANDLE_FLAG_INHERIT, 0);
    BOOL excl = TRUE;  // інший процес не зможе "перехопити" порт
    setsockopt(ls, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&excl), sizeof excl);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    InetPtonA(AF_INET, proto::kHost, &addr.sin_addr);
    if (bind(ls, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) == SOCKET_ERROR ||
        listen(ls, SOMAXCONN) == SOCKET_ERROR) {
        int e = WSAGetLastError();
        g_log.write("-", "TCP", "bind/listen", "ERROR", errs::wsa(e) + (e == WSAEADDRINUSE ? " — порт зайнятий" : ""), true);
        closesocket(ls);
        return 2;
    }
    g_listen = ls;
    SetConsoleCtrlHandler(on_ctrl, TRUE);
    std::thread lease(lease_main);
    std::thread stopper(stop_watch_main);
    g_log.write("-", "TCP", "LISTEN", "OK", std::string(proto::kHost) + ":" + num(port) + ", ресурси S1 S2 S3 = FREE", true);
    g_sync.signal("server_ready");

    // 3. Головний потік приймає з'єднання; кожне обслуговує окремий потік.
    while (!g_stop) {
        sockaddr_in peer{};
        int plen = sizeof peer;
        SOCKET c = accept(ls, reinterpret_cast<sockaddr*>(&peer), &plen);
        if (c == INVALID_SOCKET) {
            int e = WSAGetLastError();
            if (g_stop) break;
            g_log.write("-", "TCP", "accept", "ERROR", errs::wsa(e), true);
            if (e == WSAENOTSOCK || e == WSAEINTR) break;
            continue;
        }
        SetHandleInformation(reinterpret_cast<HANDLE>(c), HANDLE_FLAG_INHERIT, 0);
        DWORD snd_to = 3000;  // повільний одержувач: запис довше 3 с -> від'єднання
        setsockopt(c, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&snd_to), sizeof snd_to);
        char ip[32] = "?";
        InetNtopA(AF_INET, &peer.sin_addr, ip, sizeof ip);
        auto s = std::make_shared<Session>();
        s->sock = c;
        s->peer = std::string(ip) + ":" + num(ntohs(peer.sin_port));
        bool busy;
        {
            std::lock_guard<std::mutex> lk(g_clients_m);
            busy = g_sessions.size() >= kMaxSessions;
            if (!busy) g_sessions.insert(s);
        }
        if (busy) {
            proto::send_line(c, std::string("RES;0;ERR;") + E::BUSY);
            closesocket(c);
            g_log.write("?", "TCP", "ACCEPT", "ERR BUSY", "досягнуто ліміт " + num(kMaxSessions) + " з'єднань", true);
            continue;
        }
        g_log.write("?", "TCP", "ACCEPT", "OK", s->peer);
        std::thread(client_main, s).detach();
    }

    // 4. Контрольоване завершення: закрити клієнтів, дочекатися потоків, закрити канал.
    request_stop("вихід з циклу accept");
    {
        std::unique_lock<std::mutex> lk(g_clients_m);
        for (auto& s : g_sessions) s->kill();
        g_clients_cv.wait_for(lk, std::chrono::seconds(5), [] { return g_sessions.empty(); });
    }
    SetEvent(g_exit_ev);
    lease.join();
    stopper.join();
    g_journal.close();
    g_log.write("-", "SRV", "STOP", "OK", "з'єднання закрито, канал до журналу закрито", true);
    return 0;
}
