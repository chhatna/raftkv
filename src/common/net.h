#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>

namespace raftkv::net {

#ifdef _WIN32
using socket_t = uintptr_t;
#else
using socket_t = int;
#endif

extern const socket_t kInvalidSocket;

struct HostPort {
  std::string host;
  uint16_t port = 0;
  std::string str() const { return host + ":" + std::to_string(port); }
};

// Parses "host:port". Throws std::invalid_argument on malformed input.
HostPort parse_host_port(const std::string& s);

// Initializes the socket library once per process (WSAStartup on Windows).
void init();

socket_t listen_tcp(const HostPort& addr, int backlog = 128);
socket_t accept_tcp(socket_t listener);
socket_t connect_tcp(const HostPort& addr);
void set_nodelay(socket_t s);

bool send_all(socket_t s, const char* data, size_t len);
// Returns bytes read, 0 on orderly close, -1 on error.
long recv_some(socket_t s, char* buf, size_t len);
bool recv_exact(socket_t s, char* buf, size_t len);

// Returns 1 if readable (or closed), 0 on timeout, -1 on error.
int wait_readable(socket_t s, int timeout_ms);

// Like recv_some/recv_exact, but give up once `keep_going` turns false. Needed because on
// Windows shutdown() does not wake a thread blocked in recv() until the TCP close timeout.
long recv_some_while(socket_t s, char* buf, size_t len, const std::atomic<bool>& keep_going);
bool recv_exact_while(socket_t s, char* buf, size_t len, const std::atomic<bool>& keep_going);

// Unblocks any thread waiting in accept/recv on this socket.
void shutdown_socket(socket_t s);
void close_socket(socket_t s);

}  // namespace raftkv::net
