// win.h — єдиний порядок підключення заголовків Windows для всіх модулів.
// winsock2.h має йти ДО windows.h, інакше конфлікт зі старим winsock.h.
#pragma once
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
