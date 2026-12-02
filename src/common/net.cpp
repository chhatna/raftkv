#include "common/net.h"

#include <cstring>
#include <mutex>
#include <stdexcept>

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace raftkv::net {

#ifdef _WIN32
const socket_t kInvalidSocket = static_cast<socket_t>(INVALID_SOCKET);
#else
const socket_t kInvalidSocket = -1;
#endif

HostPort parse_host_port(const std::string& s) {
  auto pos = s.rfind(':');
  if (pos == std::string::npos || pos == 0 || pos + 1 == s.size()) {
    throw std::invalid_argument("expected host:port, got '" + s + "'");
  }
  int port = std::stoi(s.substr(pos + 1));
  if (port <= 0 || port > 65535) throw std::invalid_argument("bad port in '" + s + "'");
  return HostPort{s.substr(0, pos), static_cast<uint16_t>(port)};
}

void init() {
  static std::once_flag once;
  std::call_once(once, [] {
#ifdef _WIN32
    WSADATA data;
    if (WSAStartup(MAKEWORD(2, 2), &data) != 0) throw std::runtime_error("WSAStartup failed");
#else
    signal(SIGPIPE, SIG_IGN);
#endif
  });
}

static bool resolve(const HostPort& addr, sockaddr_in* out) {
  std::memset(out, 0, sizeof(*out));
  out->sin_family = AF_INET;
  out->sin_port = htons(addr.port);
  if (inet_pton(AF_INET, addr.host.c_str(), &out->sin_addr) == 1) return true;
  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  if (getaddrinfo(addr.host.c_str(), nullptr, &hints, &res) != 0 || res == nullptr) return false;
  out->sin_addr = reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr;
  freeaddrinfo(res);
  return true;
}

socket_t listen_tcp(const HostPort& addr, int backlog) {
  init();
  sockaddr_in sa;
  if (!resolve(addr, &sa)) throw std::runtime_error("cannot resolve " + addr.str());
  socket_t s = static_cast<socket_t>(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
  if (s == kInvalidSocket) throw std::runtime_error("socket() failed");
#ifdef _WIN32
  BOOL excl = TRUE;
  setsockopt(s, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&excl), sizeof(excl));
#else
  int one = 1;
  setsockopt(s, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
#endif
  if (::bind(s, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0) {
    close_socket(s);
    throw std::runtime_error("bind failed on " + addr.str());
  }
  if (::listen(s, backlog) != 0) {
    close_socket(s);
    throw std::runtime_error("listen failed on " + addr.str());
  }
  return s;
}

socket_t accept_tcp(socket_t listener) {
  socket_t c = static_cast<socket_t>(::accept(listener, nullptr, nullptr));
  if (c != kInvalidSocket) set_nodelay(c);
  return c;
}

socket_t connect_tcp(const HostPort& addr) {
  init();
  sockaddr_in sa;
  if (!resolve(addr, &sa)) return kInvalidSocket;
  socket_t s = static_cast<socket_t>(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
  if (s == kInvalidSocket) return kInvalidSocket;
  if (::connect(s, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0) {
    close_socket(s);
    return kInvalidSocket;
  }
  set_nodelay(s);
  return s;
}

void set_nodelay(socket_t s) {
  int one = 1;
  setsockopt(s, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
}

bool send_all(socket_t s, const char* data, size_t len) {
  while (len > 0) {
    int chunk = len > (1u << 30) ? (1 << 30) : static_cast<int>(len);
#ifdef _WIN32
    int n = ::send(s, data, chunk, 0);
#else
    ssize_t n = ::send(s, data, static_cast<size_t>(chunk), MSG_NOSIGNAL);
#endif
    if (n <= 0) return false;
    data += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

long recv_some(socket_t s, char* buf, size_t len) {
  int chunk = len > (1u << 30) ? (1 << 30) : static_cast<int>(len);
#ifdef _WIN32
  int n = ::recv(s, buf, chunk, 0);
#else
  ssize_t n = ::recv(s, buf, static_cast<size_t>(chunk), 0);
#endif
  return n < 0 ? -1 : static_cast<long>(n);
}

bool recv_exact(socket_t s, char* buf, size_t len) {
  while (len > 0) {
    long n = recv_some(s, buf, len);
    if (n <= 0) return false;
    buf += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

int wait_readable(socket_t s, int timeout_ms) {
#ifdef _WIN32
  fd_set set;
  FD_ZERO(&set);
  FD_SET(static_cast<SOCKET>(s), &set);
  timeval tv{timeout_ms / 1000, (timeout_ms % 1000) * 1000};
  int r = ::select(0, &set, nullptr, nullptr, &tv);
#else
  pollfd p{s, POLLIN, 0};
  int r = ::poll(&p, 1, timeout_ms);
#endif
  return r < 0 ? -1 : (r > 0 ? 1 : 0);
}

long recv_some_while(socket_t s, char* buf, size_t len, const std::atomic<bool>& keep_going) {
  while (keep_going) {
    int r = wait_readable(s, 100);
    if (r < 0) return -1;
    if (r > 0) return recv_some(s, buf, len);
  }
  return -1;
}

bool recv_exact_while(socket_t s, char* buf, size_t len, const std::atomic<bool>& keep_going) {
  while (len > 0) {
    long n = recv_some_while(s, buf, len, keep_going);
    if (n <= 0) return false;
    buf += n;
    len -= static_cast<size_t>(n);
  }
  return true;
}

void shutdown_socket(socket_t s) {
  if (s == kInvalidSocket) return;
#ifdef _WIN32
  ::shutdown(s, SD_BOTH);
#else
  ::shutdown(s, SHUT_RDWR);
#endif
}

void close_socket(socket_t s) {
  if (s == kInvalidSocket) return;
#ifdef _WIN32
  ::closesocket(s);
#else
  ::close(s);
#endif
}

}  // namespace raftkv::net
