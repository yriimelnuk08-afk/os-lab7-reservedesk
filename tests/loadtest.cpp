// loadtest.cpp — тестовий клієнт T7: N одночасних з'єднань, RTT, пропускна здатність, CPU і RAM сервера.
// Власник: Студент 4 (Шеремет Мирослав).
//
//   loadtest.exe --info                                       середовище досліду (ОС, CPU, RAM, компілятор)
//   loadtest.exe [--port 50707] [--n 1,5,10] [--probes 50] [--repeat 3] [--out out\t7_results.csv]
//   loadtest.exe --race 10 [--n 10]                           T3+: N клієнтів одночасно RESERVE S3, раундів 10
//
// Методика (розділ 14 методички):
//  * N окремих TCP-з'єднань з ID L1...LN (потоки одного процесу), усі під'єднуються і виконують HELLO;
//  * відлік часу починається, коли під'єднані ВСІ (бар'єр); HELLO/QUIT у час не входять;
//  * кожен клієнт надсилає 50 PROBE з різними token, наступний — лише після відповіді на попередній;
//  * RTT — монотонний годинник (QueryPerformanceCounter) від send до отримання повної відповіді;
//  * S — успішні, E — помилки/тайм-аути, S+E = 50*N; середній RTT — лише за успішними;
//  * T — від старту серії до завершення останнього клієнта; S/T — запитів за секунду;
//  * CPU сервера (user+kernel) — запит DIAG до і після серії; RAM (Working Set) — після серії,
//    до від'єднання клієнтів. CPU% = 100 * dCPU / T.
#include "../common/win.h"
#include "../common/errors.h"
#include "../common/proc_stats.h"
#include "../common/protocol.h"
#include "../common/text_util.h"
#include "../common/event_log.h"

#include <algorithm>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

static unsigned short g_port = proto::kDefaultPort;

// ---------------------------------------------------------------- бар'єр (C++17 не має std::barrier)
class Barrier {
public:
    explicit Barrier(int n) : n_(n) {}
    void arrive_and_wait() {
        std::unique_lock<std::mutex> lk(m_);
        int gen = gen_;
        if (++count_ == n_) {
            count_ = 0;
            ++gen_;
            cv_.notify_all();
        } else {
            cv_.wait(lk, [&] { return gen != gen_; });
        }
    }

private:
    std::mutex m_;
    std::condition_variable cv_;
    int n_, count_ = 0, gen_ = 0;
};

// ---------------------------------------------------------------- одне з'єднання тестового клієнта
class Conn {
public:
    ~Conn() {
        if (s_ != INVALID_SOCKET) closesocket(s_);
        delete rd_;
    }

    bool open(const std::string& id, std::string& err) {
        id_ = id;
        int e = 0;
        s_ = proto::connect_loopback(g_port, e);
        if (s_ == INVALID_SOCKET) {
            err = "connect " + errs::wsa(e);
            return false;
        }
        DWORD to = proto::kReplyTimeoutMs;  // тайм-аут відповіді: recv поверне WSAETIMEDOUT
        setsockopt(s_, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&to), sizeof to);
        BOOL nodelay = TRUE;  // малі кадри без затримки Нейгла — RTT відображає обробку, а не буферизацію
        setsockopt(s_, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&nodelay), sizeof nodelay);
        rd_ = new proto::LineReader(s_, proto::kMaxReply);
        std::string r;
        double rtt;
        if (!call("HELLO;pid=" + std::to_string(GetCurrentProcessId()), r, rtt) || txt::split(r)[2] != "OK") {
            err = "HELLO " + id + ": " + (r.empty() ? "немає відповіді" : r);
            return false;
        }
        return true;
    }

    // Один запит; чекає RES з тим самим ID (EVT пропускає). false — тайм-аут/розрив.
    bool call(const std::string& op_args, std::string& reply, double& rtt_ms) {
        uint64_t id = ++next_;
        std::string frame = "REQ;" + std::to_string(id) + ";" + id_ + ";" + op_args;
        double t0 = pstat::mono_ms();
        if (!proto::send_line(s_, frame)) return false;
        std::string line;
        int e = 0;
        for (;;) {
            if (rd_->next(line, e) != proto::LineReader::LINE) return false;
            std::vector<std::string> f = txt::split(line);
            uint64_t rid = 0;
            if (f.size() >= 3 && f[0] == "RES" && txt::parse_u64(f[1], rid) && rid == id) break;
        }
        rtt_ms = pstat::mono_ms() - t0;
        reply = line;
        return true;
    }

    void quit() {
        std::string r;
        double t;
        call("QUIT", r, t);
        shutdown(s_, SD_SEND);
    }

private:
    SOCKET s_ = INVALID_SOCKET;
    proto::LineReader* rd_ = nullptr;
    std::string id_;
    uint64_t next_ = 0;
};

// "DIAG;server_pid=..;cpu_ms=12.5;ws_kb=4100;..." -> значення поля
static double diag_field(const std::string& reply, const std::string& key) {
    for (auto& f : txt::split(reply))
        if (f.rfind(key + "=", 0) == 0) return std::atof(f.c_str() + key.size() + 1);
    return -1;
}

struct Row {
    int n = 0, run = 0, s = 0, e = 0;
    double t_s = 0, rtt_avg = 0, rtt_p50 = 0, rtt_p95 = 0, rtt_max = 0, rps = 0, cpu_ms = 0, cpu_pct = 0;
    double ws_kb = 0;
    bool ok = false;
};

static double pct(std::vector<double> v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    size_t i = static_cast<size_t>(p * (v.size() - 1) + 0.5);
    return v[i];
}

// ---------------------------------------------------------------- серія T7 для N клієнтів
static Row run_series(int n, int probes, int run) {
    Row row;
    row.n = n;
    row.run = run;
    std::vector<std::vector<double>> rtts(static_cast<size_t>(n));
    std::vector<int> ok(static_cast<size_t>(n), 0), bad(static_cast<size_t>(n), 0);
    std::vector<double> t_end(static_cast<size_t>(n), 0);
    std::vector<char> connected(static_cast<size_t>(n), 0);
    std::string diag0, diag1, first_err;
    std::mutex err_m;
    Barrier ready(n + 1), finished(n + 1), measured(n + 1);
    double t0 = 0;

    std::vector<std::thread> th;
    for (int i = 0; i < n; ++i) {
        th.emplace_back([&, i] {
            Conn c;
            std::string err, r;
            double rtt;
            bool up = c.open("L" + std::to_string(i + 1), err);
            if (!up) {
                std::lock_guard<std::mutex> lk(err_m);
                if (first_err.empty()) first_err = err;
            }
            connected[static_cast<size_t>(i)] = up;
            if (up && i == 0) c.call("DIAG", diag0, rtt);  // CPU сервера до серії
            ready.arrive_and_wait();                       // усі під'єднані -> старт
            if (up) {
                for (int k = 1; k <= probes; ++k) {
                    std::string token = "L" + std::to_string(i + 1) + "-" + std::to_string(k);
                    if (c.call("PROBE;" + token, r, rtt) && r.find(";OK;PROBE;" + token + ";") != std::string::npos) {
                        rtts[static_cast<size_t>(i)].push_back(rtt);
                        ++ok[static_cast<size_t>(i)];
                    } else {
                        ++bad[static_cast<size_t>(i)];
                        if (r.empty()) break;  // тайм-аут або розрив: решту не надсилаємо
                    }
                }
            }
            t_end[static_cast<size_t>(i)] = pstat::mono_ms();
            finished.arrive_and_wait();                   // усі завершили серію
            if (up && i == 0) c.call("DIAG", diag1, rtt);  // CPU і RAM сервера після серії, до від'єднання
            measured.arrive_and_wait();
            if (up) c.quit();
        });
    }
    ready.arrive_and_wait();
    t0 = pstat::mono_ms();
    finished.arrive_and_wait();
    measured.arrive_and_wait();
    for (auto& t : th) t.join();

    std::vector<double> all;
    double t_last = t0;
    for (int i = 0; i < n; ++i) {
        row.s += ok[static_cast<size_t>(i)];
        row.e += bad[static_cast<size_t>(i)] + (connected[static_cast<size_t>(i)] ? (probes - ok[static_cast<size_t>(i)] - bad[static_cast<size_t>(i)]) : probes);
        all.insert(all.end(), rtts[static_cast<size_t>(i)].begin(), rtts[static_cast<size_t>(i)].end());
        t_last = std::max(t_last, t_end[static_cast<size_t>(i)]);
    }
    row.t_s = (t_last - t0) / 1000.0;
    if (!all.empty()) {
        double sum = 0;
        for (double v : all) sum += v;
        row.rtt_avg = sum / static_cast<double>(all.size());
        row.rtt_p50 = pct(all, 0.50);
        row.rtt_p95 = pct(all, 0.95);
        row.rtt_max = pct(all, 1.0);
    }
    row.rps = row.t_s > 0 ? row.s / row.t_s : 0;
    double c0 = diag_field(diag0, "cpu_ms"), c1 = diag_field(diag1, "cpu_ms");
    row.cpu_ms = (c0 >= 0 && c1 >= 0) ? c1 - c0 : -1;
    row.cpu_pct = (row.cpu_ms >= 0 && row.t_s > 0) ? 100.0 * row.cpu_ms / (row.t_s * 1000.0) : -1;
    row.ws_kb = diag_field(diag1, "ws_kb");
    row.ok = first_err.empty();
    if (!first_err.empty()) printf("  !! %s\n", first_err.c_str());
    return row;
}

static void print_header() {
    printf("\n   N   S/E      T, с   RTT сер., мс  p50     p95     max     S/T, зап/с   CPU, мс  CPU, %%   RAM, КБ\n");
    printf("  --- -------- ------- ------------ ------- ------- ------- ------------ -------- -------- --------\n");
}

static void print_row(const Row& r, const char* tag = "") {
    printf("  %3d %4d/%-3d %7.3f %12.3f %7.3f %7.3f %7.3f %12.1f %8.1f %8.1f %8.0f %s\n", r.n, r.s, r.e, r.t_s, r.rtt_avg,
           r.rtt_p50, r.rtt_p95, r.rtt_max, r.rps, r.cpu_ms, r.cpu_pct, r.ws_kb, tag);
    fflush(stdout);
}

static void save_row(const std::string& path, const Row& r) {
    elog::ensure_parent_dir(path);
    FILE* f = nullptr;
    bool fresh = fopen_s(&f, path.c_str(), "r") != 0;
    if (f) fclose(f);
    if (fopen_s(&f, path.c_str(), "a") != 0 || !f) return;
    if (fresh) fprintf(f, "time;N;run;S;E;T_s;rtt_avg_ms;rtt_p50_ms;rtt_p95_ms;rtt_max_ms;throughput_rps;server_cpu_ms;server_cpu_pct;server_ws_kb\n");
    fprintf(f, "%s;%d;%d;%d;%d;%.4f;%.4f;%.4f;%.4f;%.4f;%.1f;%.1f;%.2f;%.0f\n", elog::now_text().c_str(), r.n, r.run, r.s, r.e,
            r.t_s, r.rtt_avg, r.rtt_p50, r.rtt_p95, r.rtt_max, r.rps, r.cpu_ms, r.cpu_pct, r.ws_kb);
    fclose(f);
}

// ---------------------------------------------------------------- гонка за ресурс (додатково до T3)
// N з'єднань одночасно надсилають RESERVE S3 3000; рівно один має отримати OK, решта — CONFLICT.
static int run_race(int n, int rounds) {
    std::vector<std::string> res(static_cast<size_t>(n));
    std::vector<char> up(static_cast<size_t>(n), 0);
    Barrier b(n + 1);
    std::vector<std::thread> th;
    for (int i = 0; i < n; ++i) {
        th.emplace_back([&, i] {
            Conn c;
            std::string err, r;
            double rtt;
            up[static_cast<size_t>(i)] = c.open("L" + std::to_string(i + 1), err);
            if (!up[static_cast<size_t>(i)]) printf("  !! %s\n", err.c_str());
            b.arrive_and_wait();
            for (int k = 0; k < rounds; ++k) {
                b.arrive_and_wait();  // старт раунду: усі одночасно
                r.clear();
                if (up[static_cast<size_t>(i)]) c.call("RESERVE;S3;3000", r, rtt);
                res[static_cast<size_t>(i)] = r;
                b.arrive_and_wait();  // усі отримали відповідь
                if (r.find(";OK;RESERVED;") != std::string::npos) c.call("CANCEL;S3", r, rtt);  // переможець звільняє
                b.arrive_and_wait();  // ресурс знову FREE
            }
            if (up[static_cast<size_t>(i)]) c.quit();
        });
    }
    b.arrive_and_wait();
    int good_rounds = 0;
    printf("\nГонка: %d клієнтів одночасно RESERVE S3 3000, раундів %d\n", n, rounds);
    for (int k = 0; k < rounds; ++k) {
        b.arrive_and_wait();
        b.arrive_and_wait();
        int oks = 0, conflicts = 0, other = 0;
        std::string winner;
        for (int i = 0; i < n; ++i) {
            const std::string& r = res[static_cast<size_t>(i)];
            if (r.find(";OK;RESERVED;") != std::string::npos) {
                ++oks;
                winner = "L" + std::to_string(i + 1);
            } else if (r.find(";ERR;CONFLICT") != std::string::npos) ++conflicts;
            else ++other;
        }
        bool good = oks == 1 && other == 0;
        good_rounds += good;
        printf("  раунд %2d: OK=%d CONFLICT=%d інше=%d  переможець %-3s %s\n", k + 1, oks, conflicts, other, winner.c_str(),
               good ? "[PASS]" : "[FAIL]");
        b.arrive_and_wait();
    }
    for (auto& t : th) t.join();
    printf("Підсумок: %d з %d раундів — рівно один OK %s\n", good_rounds, rounds, good_rounds == rounds ? "[PASS]" : "[FAIL]");
    return good_rounds == rounds ? 0 : 4;
}

// ---------------------------------------------------------------- середовище досліду
static void print_info() {
    typedef LONG(WINAPI * RtlGetVersionFn)(OSVERSIONINFOW*);
    OSVERSIONINFOW v{};
    v.dwOSVersionInfoSize = sizeof v;
    auto fn = reinterpret_cast<RtlGetVersionFn>(
        reinterpret_cast<void*>(GetProcAddress(GetModuleHandleW(L"ntdll.dll"), "RtlGetVersion")));
    if (fn) fn(&v);
    char cpu[128] = "?";
    DWORD sz = sizeof cpu;
    RegGetValueA(HKEY_LOCAL_MACHINE, "HARDWARE\\DESCRIPTION\\System\\CentralProcessor\\0", "ProcessorNameString",
                 RRF_RT_REG_SZ, nullptr, cpu, &sz);
    SYSTEM_INFO si;
    GetSystemInfo(&si);
    MEMORYSTATUSEX ms{};
    ms.dwLength = sizeof ms;
    GlobalMemoryStatusEx(&ms);
    printf("Середовище досліду T7\n");
    printf("  ОС:          Windows %lu.%lu build %lu\n", v.dwMajorVersion, v.dwMinorVersion, v.dwBuildNumber);
    printf("  CPU:         %s, логічних процесорів: %lu\n", cpu, si.dwNumberOfProcessors);
    printf("  RAM:         %.1f ГБ\n", static_cast<double>(ms.ullTotalPhys) / (1024.0 * 1024 * 1024));
#if defined(_MSC_FULL_VER)
    printf("  Компілятор:  MSVC %d, C++%ld\n", _MSC_FULL_VER, static_cast<long>(_MSVC_LANG / 100 % 100));
#elif defined(__VERSION__)
    printf("  Компілятор:  GCC %s\n", __VERSION__);
#endif
#ifdef NDEBUG
    printf("  Збірка:      Release (/O2)\n");
#else
    printf("  Збірка:      Debug (для T7 потрібен Release!)\n");
#endif
    printf("  Середовище:  нативне (127.0.0.1, без мережі)\n");
}

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    std::vector<int> ns = {1, 5, 10};
    int probes = 50, repeat = 1, race = 0;
    std::string out = "out\\t7_results.csv";
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) g_port = static_cast<unsigned short>(std::atoi(argv[++i]));
        else if (a == "--n" && i + 1 < argc) {
            ns.clear();
            for (auto& x : txt::split(argv[++i], ',')) ns.push_back(std::atoi(x.c_str()));
        } else if (a == "--probes" && i + 1 < argc) probes = std::atoi(argv[++i]);
        else if (a == "--repeat" && i + 1 < argc) repeat = std::atoi(argv[++i]);
        else if (a == "--out" && i + 1 < argc) out = argv[++i];
        else if (a == "--race" && i + 1 < argc) race = std::atoi(argv[++i]);
        else if (a == "--info") {
            print_info();
            return 0;
        } else {
            fprintf(stderr, "Використання: loadtest.exe [--info] [--port P] [--n 1,5,10] [--probes 50] [--repeat 3] [--out FILE] [--race R]\n");
            return 1;
        }
    }
    for (int n : ns)
        if (n < 1 || n > 10) {
            fprintf(stderr, "N має бути 1...10 (ID L1...L10)\n");
            return 1;
        }
    proto::Winsock wsa;
    if (wsa.rc != 0) return 2;
    printf("loadtest  PID=%lu  -> %s:%u\n", GetCurrentProcessId(), proto::kHost, g_port);

    if (race > 0) return run_race(ns.size() == 1 ? ns[0] : 10, race);

    printf("T7: %d PROBE на клієнта, повторів %d; кожен PROBE проходить TCP -> сервер -> Named Pipe -> журнал і назад\n",
           probes, repeat);
    std::vector<Row> rows;
    print_header();
    for (int n : ns) {
        std::vector<Row> rs;
        for (int k = 1; k <= repeat; ++k) {
            Row r = run_series(n, probes, k);
            print_row(r, repeat > 1 ? ("повтор " + std::to_string(k)).c_str() : "");
            save_row(out, r);
            rs.push_back(r);
        }
        if (repeat > 1) {  // медіана за повторами — стійкіша до випадкових пауз ОС
            auto med = [&](double Row::*f) {
                std::vector<double> v;
                for (auto& r : rs) v.push_back(r.*f);
                return pct(v, 0.5);
            };
            Row m = rs[0];
            m.t_s = med(&Row::t_s);
            m.rtt_avg = med(&Row::rtt_avg);
            m.rtt_p50 = med(&Row::rtt_p50);
            m.rtt_p95 = med(&Row::rtt_p95);
            m.rtt_max = med(&Row::rtt_max);
            m.rps = med(&Row::rps);
            m.cpu_ms = med(&Row::cpu_ms);
            m.cpu_pct = med(&Row::cpu_pct);
            m.ws_kb = med(&Row::ws_kb);
            int s = 0, e = 0;
            for (auto& r : rs) {
                s += r.s;
                e += r.e;
            }
            m.s = s / repeat;
            m.e = e / repeat;
            rows.push_back(m);
        } else {
            rows.push_back(rs[0]);
        }
    }
    printf("\nТаблиця 19 — результати досліду%s\n", repeat > 1 ? " (медіана повторів)" : "");
    print_header();
    for (auto& r : rows) print_row(r);
    printf("\nРезультати дописано у %s\n", out.c_str());
    return 0;
}
