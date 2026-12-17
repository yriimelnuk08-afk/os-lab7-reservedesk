// text_util.h — розбір текстових полів протоколу (спільне для всіх процесів).
// Власник: Студент 2 (Строкош Анна), узгоджено з усією командою.
#pragma once
#include <cstdint>
#include <string>
#include <vector>

namespace txt {

// "REQ;7;A;RESERVE;S1;15000" -> {"REQ","7","A","RESERVE","S1","15000"}
inline std::vector<std::string> split(const std::string& s, char sep = ';') {
    std::vector<std::string> out;
    size_t start = 0;
    for (;;) {
        size_t p = s.find(sep, start);
        if (p == std::string::npos) {
            out.push_back(s.substr(start));
            return out;
        }
        out.push_back(s.substr(start, p - start));
        start = p + 1;
    }
}

// Додатне десяткове ціле без знака, пробілів і переповнення.
inline bool parse_u64(const std::string& s, uint64_t& value, uint64_t max_value = UINT64_MAX) {
    if (s.empty() || s.size() > 19) return false;
    uint64_t v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10 + static_cast<uint64_t>(c - '0');
    }
    if (v > max_value) return false;
    value = v;
    return true;
}

// Поле протоколу: непорожнє, без ';', CR і LF.
inline bool clean_field(const std::string& s, size_t max_len = 64) {
    if (s.empty() || s.size() > max_len) return false;
    for (char c : s)
        if (c == ';' || c == '\r' || c == '\n') return false;
    return true;
}

inline std::string upper(std::string s) {
    for (char& c : s)
        if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    return s;
}

inline std::string trim(const std::string& s) {
    size_t b = s.find_first_not_of(" \t\r\n");
    if (b == std::string::npos) return "";
    size_t e = s.find_last_not_of(" \t\r\n");
    return s.substr(b, e - b + 1);
}

// Розбиття команди користувача за пробілами: "reserve S1 15000" -> {"reserve","S1","15000"}
inline std::vector<std::string> words(const std::string& s) {
    std::vector<std::string> out;
    size_t i = 0;
    while (i < s.size()) {
        while (i < s.size() && (s[i] == ' ' || s[i] == '\t')) ++i;
        size_t b = i;
        while (i < s.size() && s[i] != ' ' && s[i] != '\t') ++i;
        if (i > b) out.push_back(s.substr(b, i - b));
    }
    return out;
}

}  // namespace txt
