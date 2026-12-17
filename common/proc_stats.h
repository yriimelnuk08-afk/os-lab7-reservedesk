// proc_stats.h — діагностика власного процесу: час CPU, резидентна пам'ять, монотонний час.
// Власник: Студент 4 (Шеремет Мирослав) — вимірювання для T7.
#pragma once
#include "win.h"
#include <psapi.h>

namespace pstat {

inline unsigned long long ft64(const FILETIME& f) {
    return (static_cast<unsigned long long>(f.dwHighDateTime) << 32) | f.dwLowDateTime;
}

// Час CPU процесу (user + kernel) у мілісекундах. GetProcessTimes рахує в одиницях по 100 нс.
inline double cpu_ms(HANDLE h = GetCurrentProcess()) {
    FILETIME created, exited, kernel, user;
    if (!GetProcessTimes(h, &created, &exited, &kernel, &user)) return -1.0;
    return static_cast<double>(ft64(kernel) + ft64(user)) / 10000.0;
}

// Working Set (резидентна пам'ять) у КБ.
inline unsigned long long ws_kb(HANDLE h = GetCurrentProcess()) {
    PROCESS_MEMORY_COUNTERS pmc{};
    pmc.cb = sizeof pmc;
    if (!GetProcessMemoryInfo(h, &pmc, sizeof pmc)) return 0;
    return static_cast<unsigned long long>(pmc.WorkingSetSize / 1024);
}

// Монотонний годинник (QueryPerformanceCounter) у мілісекундах: не залежить від зміни системного часу.
inline double mono_ms() {
    static const double freq = [] {
        LARGE_INTEGER f;
        QueryPerformanceFrequency(&f);
        return static_cast<double>(f.QuadPart);
    }();
    LARGE_INTEGER c;
    QueryPerformanceCounter(&c);
    return static_cast<double>(c.QuadPart) * 1000.0 / freq;
}

}  // namespace pstat
