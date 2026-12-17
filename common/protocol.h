// protocol.h — контракт клієнт <-> сервер (TCP loopback, Winsock2) і виділення кадрів із потоку.
// Власник: Студент 2 (Строкош Анна). Контракт узгоджено з Студентом 1 (сервер), див. README.md.
//
//   REQ;<request_id>;<client_id>;<OP>;<arg1>;...\n      клієнт -> сервер, до 512 байтів з LF
//   RES;<request_id>;OK;<data1>;...\n                    відповідь на конкретний запит
//   RES;<request_id>;ERR;<error_code>\n                  відмова (request_id = 0, якщо його не вдалося прочитати)
//   EVT;<event_type>;<data1>;...\n                       подія від сервера, не є відповіддю на запит
//   RES та EVT — до 4096 байтів з LF.
#pragma once
#include "win.h"
#include <string>

namespace proto {

constexpr unsigned short kDefaultPort = 50707;
constexpr const char* kHost = "127.0.0.1";  // лише loopback: службу не відкриваємо в мережу
constexpr size_t kMaxRequest = 512;          // REQ включно з LF
constexpr size_t kMaxReply = 4096;           // RES / EVT включно з LF
constexpr DWORD kReplyTimeoutMs = 10000;     // скінченний строк очікування відповіді (PROBE <= 10 с)
constexpr unsigned kTtlMin = 3000, kTtlMax = 30000;

// Коди помилок (табл. 16 методички)
namespace err {
constexpr const char* BAD_REQUEST = "BAD_REQUEST";
constexpr const char* UNKNOWN_OP = "UNKNOWN_OP";
constexpr const char* NOT_FOUND = "NOT_FOUND";
constexpr const char* CONFLICT = "CONFLICT";
constexpr const char* BAD_STATE = "BAD_STATE";
constexpr const char* DUPLICATE = "DUPLICATE";
constexpr const char* HELPER_ERROR = "HELPER_ERROR";
constexpr const char* BUSY = "BUSY";
}  // namespace err

// Допустимі логічні ID: A, B, C і L1...L10 (тестовий клієнт T7).
inline bool valid_client_id(const std::string& id) {
    if (id == "A" || id == "B" || id == "C") return true;
    if (id.size() < 2 || id.size() > 3 || id[0] != 'L') return false;
    if (id[1] < '1' || id[1] > '9') return false;  // без провідного нуля
    int n = 0;
    for (size_t i = 1; i < id.size(); ++i) {
        if (id[i] < '0' || id[i] > '9') return false;
        n = n * 10 + (id[i] - '0');
    }
    return n >= 1 && n <= 10;
}

// Повна передача: send() може передати лише частину буфера.
inline bool send_all(SOCKET s, const char* buf, int len) {
    while (len > 0) {
        int n = send(s, buf, len, 0);
        if (n == SOCKET_ERROR || n == 0) return false;
        buf += n;
        len -= n;
    }
    return true;
}

// Один кадр = рядок + LF. Кадри одного сокета записує лише той, хто тримає його mutex запису.
inline bool send_line(SOCKET s, const std::string& line) {
    std::string frame = line;
    frame.push_back('\n');
    return send_all(s, frame.data(), static_cast<int>(frame.size()));
}

// TCP — потік байтів: один recv() не дорівнює одному повідомленню.
// LineReader накопичує байти у власному буфері й віддає завершені рядки до LF;
// залишок після LF зберігається для наступного кадру. Довжина обмежена.
class LineReader {
public:
    enum Result { LINE, CLOSED, FAILED, TOO_LONG, TIMEOUT };

    LineReader(SOCKET s, size_t max_frame) : s_(s), max_(max_frame) {}

    // err — код WSAGetLastError() для FAILED / TIMEOUT
    Result next(std::string& line, int& err) {
        err = 0;
        for (;;) {
            size_t lf = buf_.find('\n');
            if (lf != std::string::npos) {
                if (lf + 1 > max_) return TOO_LONG;
                line.assign(buf_, 0, lf);
                buf_.erase(0, lf + 1);
                if (!line.empty() && line.back() == '\r') line.pop_back();  // допускаємо CRLF
                return LINE;
            }
            if (buf_.size() >= max_) return TOO_LONG;  // LF так і не прийшов у межах кадру
            char tmp[1024];
            int n = recv(s_, tmp, sizeof tmp, 0);
            if (n > 0) {
                buf_.append(tmp, static_cast<size_t>(n));
                continue;
            }
            if (n == 0) return CLOSED;  // peer коректно завершив потік (FIN)
            err = WSAGetLastError();
            return err == WSAETIMEDOUT ? TIMEOUT : FAILED;
        }
    }

private:
    SOCKET s_;
    size_t max_;
    std::string buf_;
};

// WSAStartup / WSACleanup у парі (RAII): кожному вдалому WSAStartup — свій WSACleanup.
struct Winsock {
    int rc;
    Winsock() {
        WSADATA w{};
        rc = WSAStartup(MAKEWORD(2, 2), &w);
    }
    ~Winsock() {
        if (rc == 0) WSACleanup();
    }
    Winsock(const Winsock&) = delete;
    Winsock& operator=(const Winsock&) = delete;
};

// Клієнтське з'єднання з 127.0.0.1:port. Повертає INVALID_SOCKET і код помилки.
inline SOCKET connect_loopback(unsigned short port, int& err) {
    err = 0;
    SOCKET s = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (s == INVALID_SOCKET) {
        err = WSAGetLastError();
        return INVALID_SOCKET;
    }
    SetHandleInformation(reinterpret_cast<HANDLE>(s), HANDLE_FLAG_INHERIT, 0);  // не успадковувати
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_port = htons(port);  // порт у мережевому порядку байтів
    InetPtonA(AF_INET, kHost, &a.sin_addr);
    if (connect(s, reinterpret_cast<const sockaddr*>(&a), sizeof a) == SOCKET_ERROR) {
        err = WSAGetLastError();
        closesocket(s);
        return INVALID_SOCKET;
    }
    return s;
}

}  // namespace proto
