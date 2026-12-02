#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include "common/net.h"
#include "kv/resp.h"

namespace raftkv {

// Blocking RESP connection with explicit pipelining: queue() commands, flush(), then
// read() one reply per queued command.
class RespClient {
 public:
  RespClient() = default;
  ~RespClient() { close(); }
  RespClient(const RespClient&) = delete;
  RespClient& operator=(const RespClient&) = delete;

  bool connect(const net::HostPort& addr);
  void close();
  bool connected() const { return sock_ != net::kInvalidSocket; }

  void queue(const std::vector<std::string>& args) { out_ += resp::encode_command(args); }
  bool flush();
  bool read(resp::Value& out);
  std::optional<resp::Value> call(const std::vector<std::string>& args);

 private:
  net::socket_t sock_ = net::kInvalidSocket;
  std::string out_;
  std::string in_;
  size_t in_pos_ = 0;
};

// Client for a raftkv cluster: follows MOVED redirects to the leader and retries through
// elections, connection failures and TRYAGAIN responses until the deadline.
class ClusterClient {
 public:
  explicit ClusterClient(std::vector<net::HostPort> seeds) : seeds_(std::move(seeds)) {}

  std::optional<resp::Value> call(const std::vector<std::string>& args,
                                  std::chrono::milliseconds timeout = std::chrono::milliseconds(10000));
  const net::HostPort& current() const { return current_; }

 private:
  bool ensure_connected();

  std::vector<net::HostPort> seeds_;
  size_t next_seed_ = 0;
  net::HostPort current_;
  RespClient conn_;
};

}  // namespace raftkv
