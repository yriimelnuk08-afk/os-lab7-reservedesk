// lab7ctl.cpp — допоміжна утиліта координатора тестів.
// Власник: Студент 4 (Шеремет Мирослав).
//
//   lab7ctl signal <name>        встановити подію Local\Lab7_<name> (крок сценарію виконано)
//   lab7ctl wait <name> [ms]     дочекатися події (за замовчуванням 30 с)
//   lab7ctl pids                 PID усіх процесів проєкту (Toolhelp32) — тест T1
//   lab7ctl merge [dir]          об'єднати dir\*_log.csv у dir\all_log.csv за часом
#include "../common/win.h"
#include "../common/event_log.h"
#include "../common/testsync.h"

#include <tlhelp32.h>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <string>
#include <vector>

static int cmd_pids() {
    const wchar_t* names[] = {L"journal_service.exe", L"reserve_server.exe", L"reserve_client.exe", L"loadtest.exe"};
    HANDLE snap = CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0);
    if (snap == INVALID_HANDLE_VALUE) return 2;
    PROCESSENTRY32W pe{};
    pe.dwSize = sizeof pe;
    printf("  PID     PPID    Потоків  Образ\n");
    int count = 0;
    for (BOOL ok = Process32FirstW(snap, &pe); ok; ok = Process32NextW(snap, &pe)) {
        for (auto n : names)
            if (_wcsicmp(pe.szExeFile, n) == 0) {
                printf("  %-7lu %-7lu %-8lu %ls\n", pe.th32ProcessID, pe.th32ParentProcessID, pe.cntThreads, pe.szExeFile);
                ++count;
            }
    }
    CloseHandle(snap);
    printf("Процесів проєкту: %d\n", count);
    return 0;
}

static int cmd_merge(const std::string& dir) {
    std::vector<std::string> lines;
    WIN32_FIND_DATAW fd;
    std::wstring pattern = elog::widen(dir + "\\*_log.csv");
    HANDLE h = FindFirstFileW(pattern.c_str(), &fd);
    if (h == INVALID_HANDLE_VALUE) {
        printf("У %s немає файлів *_log.csv\n", dir.c_str());
        return 2;
    }
    int files = 0;
    do {
        std::wstring wn = fd.cFileName;
        if (_wcsicmp(wn.c_str(), L"all_log.csv") == 0) continue;
        std::string name(wn.begin(), wn.end());  // імена файлів проєкту — ASCII
        std::ifstream in(dir + "\\" + name);
        std::string l;
        bool first = true;
        while (std::getline(in, l)) {
            if (first && l.rfind("time;", 0) == 0) {
                first = false;
                continue;
            }
            first = false;
            if (!l.empty()) lines.push_back(l);
        }
        ++files;
        printf("  %s\n", name.c_str());
    } while (FindNextFileW(h, &fd));
    FindClose(h);
    // Перше поле — час "YYYY-MM-DD HH:MM:SS.mmm", тож порядок рядків = хронологічний.
    std::stable_sort(lines.begin(), lines.end(),
                     [](const std::string& a, const std::string& b) { return a.compare(0, 23, b, 0, 23) < 0; });
    std::ofstream out(dir + "\\all_log.csv", std::ios::binary);
    out << "time;pid;role;client_id;ref;op;result;detail\n";
    for (auto& l : lines) out << l << "\n";
    printf("Об'єднано %d файлів, %zu рядків -> %s\\all_log.csv\n", files, lines.size(), dir.c_str());
    return 0;
}

int main(int argc, char** argv) {
    SetConsoleOutputCP(CP_UTF8);
    std::string cmd = argc > 1 ? argv[1] : "";
    tsync::Events ev;
    if (cmd == "signal" && argc >= 3 && tsync::valid_name(argv[2])) {
        bool ok = ev.signal(argv[2]);
        printf("signal %s: %s\n", argv[2], ok ? "OK" : "ERROR");
        return ok ? 0 : 2;
    }
    if (cmd == "wait" && argc >= 3 && tsync::valid_name(argv[2])) {
        DWORD ms = argc >= 4 ? static_cast<DWORD>(std::strtoul(argv[3], nullptr, 10)) : 30000;
        DWORD w = ev.wait(argv[2], ms);
        printf("wait %s: %s\n", argv[2], w == WAIT_OBJECT_0 ? "OK" : "TIMEOUT");
        return w == WAIT_OBJECT_0 ? 0 : 3;
    }
    if (cmd == "pids") return cmd_pids();
    if (cmd == "merge") return cmd_merge(argc >= 3 ? argv[2] : "out");
    fprintf(stderr, "Використання: lab7ctl signal <name> | wait <name> [ms] | pids | merge [dir]\n");
    return 1;
}
