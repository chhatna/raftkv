#include "kv/resp_client.h"

#include <thread>

namespace raftkv {

bool RespClient::connect(const net::HostPort& addr) {
  close();
  sock_ = net::connect_tcp(addr);
  return connected();
}

void RespClient::close() {
  if (sock_ != net::kInvalidSocket) net::close_socket(sock_);
  sock_ = net::kInvalidSocket;
  out_.clear();
  in_.clear();
  in_pos_ = 0;
}

bool RespClient::flush() {
  if (!connected()) return false;
  if (out_.empty()) return true;
  bool ok = net::send_all(sock_, out_.data(), out_.size());
  out_.clear();
  if (!ok) close();
  return ok;
}

bool RespClient::read(resp::Value& out) {
  char chunk[16 * 1024];
  while (connected()) {
    size_t pos = in_pos_;
    resp::ParseStatus st = resp::parse_value(in_, pos, out);
    if (st == resp::ParseStatus::kOk) {
      in_pos_ = pos;
      if (in_pos_ > 64 * 1024 && in_pos_ * 2 > in_.size()) {
        in_.erase(0, in_pos_);
        in_pos_ = 0;
      }
      return true;
    }
    if (st == resp::ParseStatus::kError) break;
    long n = net::recv_some(sock_, chunk, sizeof(chunk));
    if (n <= 0) break;
    in_.append(chunk, static_cast<size_t>(n));
  }
  close();
  return false;
}

std::optional<resp::Value> RespClient::call(const std::vector<std::string>& args) {
  queue(args);
  resp::Value v;
  if (!flush() || !read(v)) return std::nullopt;
  return v;
}

bool ClusterClient::ensure_connected() {
  if (conn_.connected()) return true;
  if (current_.port == 0) {
    current_ = seeds_[next_seed_ % seeds_.size()];
    ++next_seed_;
  }
  if (conn_.connect(current_)) return true;
  current_ = net::HostPort{};
  return false;
}

std::optional<resp::Value> ClusterClient::call(const std::vector<std::string>& args,
                                               std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  auto backoff = [] { std::this_thread::sleep_for(std::chrono::milliseconds(50)); };
  while (std::chrono::steady_clock::now() < deadline) {
    if (!ensure_connected()) {
      backoff();
      continue;
    }
    std::optional<resp::Value> v = conn_.call(args);
    if (!v) {
      current_ = net::HostPort{};
      backoff();
      continue;
    }
    if (v->is_error()) {
      const std::string& e = v->str;
      if (e.rfind("MOVED ", 0) == 0) {
        auto space = e.rfind(' ');
        conn_.close();
        current_ = net::parse_host_port(e.substr(space + 1));
        continue;
      }
      if (e.rfind("CLUSTERDOWN", 0) == 0) {
        conn_.close();
        current_ = net::HostPort{};
        backoff();
        continue;
      }
      if (e.rfind("TRYAGAIN", 0) == 0 || e.rfind("TIMEOUT", 0) == 0) {
        backoff();
        continue;
      }
    }
    return v;
  }
  return std::nullopt;
}

}  // namespace raftkv
