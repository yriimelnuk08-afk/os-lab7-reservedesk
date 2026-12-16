# ReserveDesk — служба бронювання ресурсів (ОС, ЛР №7, варіант 8)

Локальна багатопроцесна служба тимчасового бронювання ресурсів S1, S2, S3 з автоматичним звільненням після строку дії (lease).

| Процес | Файл | Роль |
|---|---|---|
| `reserve_server.exe` | `server/` | ReservationServer — єдиний власник стану, TCP-сервер, таймер lease |
| `reserve_client.exe` | `client/` | Клієнти A, B, C (окремі процеси, один виконуваний файл) |
| `journal_service.exe` | `journal/` | JournalService — зберігає переходи стану в `reservations.csv` |
| `loadtest.exe` | `tests/` | Тестовий клієнт T7 (L1…L10) і гонка за ресурс |
| `lab7ctl.exe` | `tests/` | Координація сценаріїв, PID процесів, об'єднання журналів |

**ОС:** Windows 11. **Компілятор:** Visual Studio 2022 (MSVC, x64), C++17. **API:** лише нативні Win32 і Winsock2.

## Команда і внесок

| Студент | Роль (табл. 17 методички) | Файли |
|---|---|---|
| 1. Мельник Юрій | Сервер: з'єднання, прикладний стан, синхронізація, маршрутизація, lease | `server/reserve_server.cpp` |
| 2. Строкош Анна | Клієнт: протокол, команди, приймання відповідей і подій, розрив | `client/reserve_client.cpp`, `common/protocol.h`, `common/text_util.h` |
| 3. Манойленко Яна | Помічник: Named Pipe (обидва кінці), прикладна функція, результати, завершення | `journal/journal_service.cpp`, `server/journal_link.*`, `common/journal_proto.h` |
| 4. Шеремет Мирослав | Тестовий клієнт T7, RTT, пропускна здатність, CPU/RAM, журналювання, координація T1–T6 | `tests/*`, `common/event_log.h`, `common/proc_stats.h`, `common/testsync.h`, `common/errors.h`, `*.bat` |

## Архітектура

```
 Client A ─┐                                   ┌──────────────────────┐
 Client B ─┼── TCP 127.0.0.1:50707 ──►  ReservationServer  ── Named Pipe ──►  JournalService
 Client C ─┘   (потік на з'єднання)    стан S1..S3, lease   \\.\pipe\Lab7ReserveJournal   out\reservations.csv
 L1..L10  ─┘   REQ / RES / EVT         ◄── EVT;EXPIRED ──    ◄── ACK / NAK ──
```

**Чому саме ці два механізми.**
- **TCP loopback (Winsock2)** між клієнтами і сервером:
  - незалежні процеси під'єднуються за відомою адресою;
  - двобічний потік;
  - сервер приймає багато постійних з'єднань (`accept` повертає окремий сокет на кожне).
- **Named Pipe** між сервером і журналом:
  - локальний механізм Windows з іменем (процеси не батько/нащадок);
  - двобічний;
  - **повідомленнєвий режим**: ОС зберігає межі записів, тому один `ReadFile` = один запис;
  - `PIPE_REJECT_REMOTE_CLIENTS` закриває доступ із мережі.

**Відповідники в Linux.**

| Windows (реалізовано) | Linux (порівняння) |
|---|---|
| `WSAStartup`, `socket`, `bind`, `listen`, `accept`, `connect`, `send`, `recv`, `closesocket` | ті самі виклики без `WSAStartup`; `close` замість `closesocket` |
| `SOCKET`, `INVALID_SOCKET`, `WSAGetLastError()` | `int fd`, `-1`, `errno` |
| `CreateNamedPipeW`, `ConnectNamedPipe`, `CreateFileW`, `ReadFile`/`WriteFile` | `mkfifo` (два FIFO для двобічного обміну) або AF_UNIX-сокет; `open`/`read`/`write` |
| `PIPE_TYPE_MESSAGE` (межі повідомлень) | FIFO — лише потік байтів (потрібен LF або префікс довжини) |
| `OVERLAPPED` + `WaitForSingleObject` (тайм-аут каналу) | `poll()` з тайм-аутом |
| `CreateEventW` (іменована подія тестів) | `sem_open` / `eventfd` |
| `GetProcessTimes`, `GetProcessMemoryInfo` | `clock_gettime(CLOCK_PROCESS_CPUTIME_ID)`, `/proc/self/status` (VmRSS) |
| `OpenProcess` + `WaitForSingleObject` (завершення помічника) | `waitpid` / `pidfd_open` + `poll` |

## Контракт 1: клієнт ↔ сервер (TCP)

ASCII-рядки з полями через `;`, кожен кадр закінчується LF. Поля не містять `;`, CR і LF. CRLF допускається (CR відкидається).

```
REQ;<request_id>;<client_id>;<OP>;<arg1>;...     клієнт -> сервер, до 512 байтів включно з LF
RES;<request_id>;OK;<data1>;...                  відповідь
RES;<request_id>;ERR;<error_code>                відмова (request_id = 0, якщо його не вдалося прочитати)
EVT;<event_type>;<data1>;...                     подія від сервера (не відповідь на запит)
```

Довжина RES та EVT — до 4096 байтів.

**Правила.**
- `request_id` — додатне ціле, унікальне в межах з'єднання. Повтор → `DUPLICATE`.
- Перший запит — `HELLO`: він прив'язує ID `A`, `B`, `C` або `L1`…`L10` до з'єднання.
  - До HELLO будь-яка інша операція → `BAD_STATE`.
  - Повторний одночасний ID → `DUPLICATE`.
  - `client_id`, що не збігається з HELLO → `BAD_REQUEST`.
- На з'єднання один незавершений REQ; клієнт чекає відповідь до 10 с.
- EVT може надійти між будь-якими відповідями. Клієнт приймає його окремим потоком-читачем.

| Операція | Відповідь OK | Можливі помилки |
|---|---|---|
| `HELLO;pid=<pid>` | `HELLO;<id>;server_pid=<pid>` | BAD_REQUEST, DUPLICATE, BAD_STATE |
| `RESERVE;<S1..S3>;<ttl_ms 3000..30000>` | `RESERVED;S1;A;15000` | BAD_REQUEST, NOT_FOUND, CONFLICT, HELPER_ERROR |
| `CANCEL;<S1..S3>` | `FREE;S1` | BAD_REQUEST, NOT_FOUND, CONFLICT (не власник / вільний), BUSY, HELPER_ERROR |
| `STATUS;<S1..S3>` | `S1;RESERVED;A;12345` або `S1;FREE;-;0` | BAD_REQUEST, NOT_FOUND |
| `LIST` | `S1=FREE,S2=RESERVED:B:1200,S3=FREE` | BAD_REQUEST |
| `PROBE;<token>` | `PROBE;<token>;journal_pid=<pid>` | BAD_REQUEST, HELPER_ERROR |
| `DIAG` | `DIAG;server_pid=..;cpu_ms=..;ws_kb=..;clients=..;journal=UP;journal_pid=..` | — |
| `QUIT` | `BYE`, після чого сервер закриває з'єднання | — |

**Довідка до таблиці.**
- **Залишок строку** у STATUS/LIST — у мілісекундах.
- **`PENDING`** — перехід ресурсу чекає ACK журналу (частки мілісекунди).
- **PROBE** — безпечна операція: стан не змінює, проходить обидва IPC.
- **DIAG** — діагностика для T7: CPU і Working Set сервера.

| Подія | Коли |
|---|---|
| `EVT;EXPIRED;<resource>;<owner>` | Строк бронювання минув. Надсилається всім підключеним клієнтам |
| `EVT;HELPER_DOWN;JournalService;<EXITED / TIMEOUT / BROKEN_PIPE / PROTOCOL>` | Сервер втратив помічника |

| Код | Ситуація |
|---|---|
| BAD_REQUEST | Зламаний кадр, неправильна кількість/формат аргументів, TTL поза 3000…30000, кадр > 512 байтів (після нього з'єднання закривається) |
| UNKNOWN_OP | Невідома операція |
| NOT_FOUND | Ресурс не S1/S2/S3 |
| CONFLICT | Ресурс зайнятий або в переході; CANCEL не власником чи вільного ресурсу |
| BAD_STATE | Операція до HELLO, повторний HELLO |
| DUPLICATE | Повторний request_id у з'єднанні або повторний одночасний client_id |
| HELPER_ERROR | JournalService недоступний / не підтвердив запис / тайм-аут 5 с: зміна стану **не** виконана |
| BUSY | Ліміт 16 з'єднань; CANCEL під час переходу цього ж ресурсу |

**Стани ресурсу.**

```
FREE ──RESERVE (ACK журналу)──► RESERVED ──CANCEL власником (ACK)──► FREE
                                    └──────строк минув (таймер)───► FREE + EVT;EXPIRED
```

## Контракт 2: сервер ↔ JournalService (Named Pipe)

- **Канал:** `\\.\pipe\Lab7ReserveJournal`. Сервер каналу — JournalService (`CreateNamedPipeW`, один екземпляр); клієнт — ReservationServer (`CreateFileW` + `SetNamedPipeHandleState(PIPE_READMODE_MESSAGE)`).
- **Режим:** duplex, message. Межі задає саме повідомлення, LF не потрібен. До 512 байтів.

| Сервер → журнал | Журнал → сервер |
|---|---|
| `HELLO;<server_pid>` | `WELCOME;<journal_pid>` |
| `REC;<seq>;RESERVE\|CANCEL\|EXPIRE;<res>;<owner>;<ttl>` | `ACK;<seq>;<op>;<res>;<owner>` (рядок записано і скинуто на диск) або `NAK;<seq>;<reason>` |
| `PROBE;<seq>;<token>` | `ACK;<seq>;PROBE;<token>;<journal_pid>` |

**Як сервер працює з каналом.**
- **Серіалізація.** Один запит у роботі: обмін захищає mutex каналу, а не mutex стану.
- **Тайм-аут ACK — 5 с.** Читання і запис overlapped, з `WaitForSingleObject`, а не з нескінченним блокуванням.
- **Відповідність seq.** Відповідь з меншим seq відкидається (запізніла).

**Завершення помічника** сервер виявляє трьома способами:
1. HANDLE процесу журналу (`OpenProcess(SYNCHRONIZE)` за PID від `GetNamedPipeServerProcessId`) стає signaled — окремий потік-спостерігач;
2. `ReadFile`/`WriteFile` повертає `ERROR_BROKEN_PIPE` / `ERROR_NO_DATA`;
3. тайм-аут ACK.

Після цього:
- залежні операції (RESERVE, CANCEL, PROBE) отримують `HELPER_ERROR`;
- STATUS, LIST, DIAG, QUIT працюють;
- клієнти отримують `EVT;HELPER_DOWN`;
- автоматичного перезапуску немає (методичка його не вимагає).

## Синхронізація стану

**Що захищають три замки:**
- `g_state_m` — масив ресурсів;
- `g_clients_m` — список з'єднань;
- `Session::send_m` — запис в один сокет (кадри RES і EVT не перемішуються).

Жоден mutex **не утримується** під час очікування мережі або журналу.

**RESERVE** виконується у три кроки:
1. **Під `g_state_m`:** перевірка FREE і позначка PENDING з власником. Це одна серіалізована дія, тож другий клієнт одразу отримує CONFLICT.
2. **Без mutex:** запис у журнал і очікування ACK.
3. **Під `g_state_m`:** ACK → RESERVED з дедлайном; інакше відкат до FREE і `HELPER_ERROR`.

**CANCEL** працює так само.

**Lease.**
- Окремий потік чекає найближчий дедлайн: `condition_variable::wait_until` за `steady_clock` (монотонний годинник). Запити клієнтів для цього не потрібні.
- Нове бронювання чи скасування будить його через `notify_all`.
- Після спливання строку ресурс звільняється навіть без ACK журналу, бо строк дії — гарантія для інших клієнтів. Це фіксується в журналі сервера як `NOT_JOURNALED`.

**Поведінка при розривах:**
- **Розрив клієнта** (EOF, WSAECONNRESET): сервер звільняє його з'єднання та ID. Бронювання залишається до спливання строку, бо належить логічному ID, а не з'єднанню.
- **Повільний одержувач:** `SO_SNDTIMEO` 3 с; якщо запис не вдався, клієнта від'єднують і це записують у журнал.

## Журнали і файли результатів

| Файл | Хто пише | Вміст |
|---|---|---|
| `out\reservations.csv` | JournalService | Файл результатів варіанта: переходи RESERVE / EXPIRE / CANCEL |
| `out\server_log.csv`, `out\journal_log.csv`, `out\client_<ID>_log.csv` | кожен процес | `time;pid;role;client_id;ref;op;result;detail`, помилки теж тут |
| `out\all_log.csv` | `lab7ctl merge out` | Усі журнали, впорядковані за часом |
| `out_t7\t7_results.csv` | loadtest | Рядки таблиці 19 |

## Збирання і запуск

1. **Збирання.** У **x64 Native Tools Command Prompt for VS 2022**:
   ```
   cd <шлях>\OS_LAB7
   build.bat
   ```
   Кожна програма — окремий `cl /std:c++17 /EHsc /O2 /utf-8 /W4 /DNDEBUG`. Бібліотеки: `Ws2_32.lib`, `Psapi.lib`, `Advapi32.lib`.
2. **Тести T1–T6:** `demo.bat`. Кожен процес відкривається у власному вікні; перед кожним скріншотом сценарій робить паузу.
3. **Дослід T7:** `t7.bat`.
4. **Жива демонстрація:** `interactive.bat` (служби + три інтерактивні клієнти).

Ручний запуск (як у методичці):

```
bin\journal_service.exe
bin\reserve_server.exe --port 50707
bin\reserve_client.exe --port 50707 --id A
bin\reserve_client.exe --port 50707 --id B
bin\reserve_client.exe --port 50707 --id C
```

**Команди в клієнті:**
- **Прикладні:** `RESERVE S1 15000`, `CANCEL S1`, `STATUS S1`, `LIST`, `PROBE`, `DIAG`, `QUIT`.
- **Службові для тестів:** `RAW`, `RAWLONG`, `DROP`, `WAIT`, `EXPECT`, `GO`, `SIGNAL`, `ECHO`. Повний список — `HELP`.

## Тести

| Тест | Як | Очікування |
|---|---|---|
| T1. IPC | `demo.bat`, `tests\t1_*.txt`, `lab7ctl pids`, `netstat`, список `\\.\pipe\` | A, B, C одночасно; PROBE з власним token через обидва IPC; 5 PID |
| T2. Сценарій | `tests\t2_*.txt` | Рівно один OK на RESERVE S1; C: STATUS → переможець, CANCEL → CONFLICT; EVT;EXPIRED через 15 с; STATUS → FREE; RESERVE/CANCEL C → OK; LIST — усі FREE; `reservations.csv`: RESERVE, EXPIRE, RESERVE, CANCEL |
| T3. Конкурентність | `tests\t3_*.txt` + `loadtest --race 10` | Один власник S2; PROBE C паралельно; 10 з 10 раундів — рівно один OK |
| T4. Валідація | `tests\t4_*.txt` | UNKNOWN_OP, BAD_REQUEST, NOT_FOUND, DUPLICATE, BAD_STATE, CONFLICT; сеанси A і C працюють далі |
| T5. Розрив | `tests\t5_*.txt` (DROP = RST) | Сервер: `WSAECONNRESET`, ID звільнено; A працює; бронювання B спливає з EVT |
| T6. Помічник | `taskkill /IM journal_service.exe /F` | EVT;HELPER_DOWN; PROBE/RESERVE → HELPER_ERROR без зависання; STATUS/LIST працюють |
| T7. Навантаження | `t7.bat` | Таблиця 19 для N = 1, 5, 10 |

## Використання ШІ

Під час розробки використано Claude (Anthropic) як помічника:
- первинний варіант коду за узгодженою архітектурою;
- сценарії тестів;
- чернетка документації.

Кожен учасник перевірив і пояснює свою частину. Результати перевірено запуском тестів T1–T7 (вивід і журнали — у звіті).
