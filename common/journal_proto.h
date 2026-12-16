// journal_proto.h — внутрішній контракт ReservationServer <-> JournalService (Windows Named Pipe).
// Власник: Студент 3 (Манойленко Яна).
//
// Канал \\.\pipe\Lab7ReserveJournal, двобічний (PIPE_ACCESS_DUPLEX), повідомленнєвий
// (PIPE_TYPE_MESSAGE + PIPE_READMODE_MESSAGE): один WriteFile = одне повідомлення, межі зберігає ОС,
// тому, на відміну від TCP, тут не потрібен LF-розділювач. Повідомлення до 512 байтів.
//
// Сервер -> журнал                                Журнал -> сервер
//   HELLO;<server_pid>                              WELCOME;<journal_pid>
//   REC;<seq>;<op>;<resource>;<owner>;<ttl_ms>      ACK;<seq>;<op>;<resource>;<owner>   (запис збережено)
//        op = RESERVE | CANCEL | EXPIRE             NAK;<seq>;<reason>                  (не збережено)
//   PROBE;<seq>;<token>                             ACK;<seq>;PROBE;<token>;<journal_pid>
//
// seq — номер запиту сервера, зростає. Відповідь з меншим seq (запізніла) відкидається.
// Сервер тримає один запит у роботі: обмін серіалізовано окремим mutex каналу.
#pragma once
#include "win.h"

namespace jproto {

constexpr const char* kDefaultPipe = "\\\\.\\pipe\\Lab7ReserveJournal";
constexpr DWORD kMaxMsg = 512;           // байтів в одному повідомленні
constexpr DWORD kAckTimeoutMs = 5000;    // строк очікування ACK від журналу
constexpr DWORD kConnectWaitMs = 15000;  // скільки сервер чекає на появу каналу під час старту

}  // namespace jproto
