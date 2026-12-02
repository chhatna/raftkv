#include "raft/tcp_transport.h"

#include <algorithm>
#include <chrono>

#include "common/codec.h"
#include "common/log.h"

namespace raftkv {

TcpTransport::TcpTransport(uint32_t self_id, net::HostPort listen_addr,
                           std::map<uint32_t, net::HostPort> peers)
    : self_id_(self_id), listen_addr_(std::move(listen_addr)) {
  for (auto& [id, addr] : peers) {
    auto link = std::make_unique<PeerLink>();
    link->addr = addr;
    links_[id] = std::move(link);
  }
}

TcpTransport::~TcpTransport() { stop(); }

void TcpTransport::start(Handler handler) {
  handler_ = std::move(handler);
  listener_ = net::listen_tcp(listen_addr_);
  running_ = true;
  acceptor_ = std::thread([this] { accept_loop(); });
  for (auto& [id, link] : links_) {
    PeerLink* l = link.get();
    l->thread = std::thread([this, l] { sender_loop(*l); });
  }
}

void TcpTransport::stop() {
  if (!running_.exchange(false)) return;
  net::shutdown_socket(listener_);
  net::close_socket(listener_);
  if (acceptor_.joinable()) acceptor_.join();
  for (auto& [id, link] : links_) {
    {
      std::lock_guard<std::mutex> lock(link->mu);
      link->cv.notify_all();
    }
  }
  {
    std::lock_guard<std::mutex> lock(out_sockets_mu_);
    for (net::socket_t s : out_sockets_) net::shutdown_socket(s);
  }
  for (auto& [id, link] : links_) {
    if (link->thread.joinable()) link->thread.join();
  }
  std::vector<std::thread> readers;
  {
    std::lock_guard<std::mutex> lock(readers_mu_);
    for (net::socket_t s : reader_sockets_) net::shutdown_socket(s);
    readers.swap(readers_);
  }
  for (std::thread& t : readers) t.join();
}

void TcpTransport::send(Message msg) {
  auto it = links_.find(msg.to);
  if (it == links_.end() || !running_) return;
  std::string payload = encode_message(msg);
  Writer frame;
  frame.u32(static_cast<uint32_t>(payload.size()));
  std::string out = frame.take() + payload;
  PeerLink& link = *it->second;
  std::lock_guard<std::mutex> lock(link.mu);
  if (link.queue.size() >= kMaxQueuedFrames) link.queue.pop_front();
  link.queue.push_back(std::move(out));
  link.cv.notify_one();
}

void TcpTransport::accept_loop() {
  while (running_) {
    net::socket_t c = net::accept_tcp(listener_);
    if (c == net::kInvalidSocket) {
      if (!running_) return;
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
      continue;
    }
    std::lock_guard<std::mutex> lock(readers_mu_);
    if (!running_) {
      net::close_socket(c);
      return;
    }
    reader_sockets_.push_back(c);
    readers_.emplace_back([this, c] { reader_loop(c); });
  }
}

void TcpTransport::reader_loop(net::socket_t sock) {
  std::string payload;
  while (running_) {
    char header[4];
    if (!net::recv_exact_while(sock, header, sizeof(header), running_)) break;
    uint32_t len = Reader(std::string_view(header, 4)).u32();
    if (len > kMaxFrameBytes) {
      LOG_WARN("transport " << self_id_ << ": oversized frame (" << len << " bytes), closing");
      break;
    }
    payload.resize(len);
    if (!net::recv_exact_while(sock, payload.data(), len, running_)) break;
    try {
      handler_(decode_message(payload));
    } catch (const DecodeError& e) {
      LOG_WARN("transport " << self_id_ << ": bad frame: " << e.what());
      break;
    }
  }
  {
    std::lock_guard<std::mutex> lock(readers_mu_);
    reader_sockets_.erase(std::remove(reader_sockets_.begin(), reader_sockets_.end(), sock),
                          reader_sockets_.end());
  }
  net::close_socket(sock);
}

void TcpTransport::sender_loop(PeerLink& link) {
  net::socket_t sock = net::kInvalidSocket;
  auto backoff = std::chrono::milliseconds(50);
  while (running_) {
    std::string batch;
    {
      std::unique_lock<std::mutex> lock(link.mu);
      link.cv.wait(lock, [&] { return !running_ || !link.queue.empty(); });
      if (!running_) break;
      if (sock != net::kInvalidSocket) {
        while (!link.queue.empty()) {
          batch += link.queue.front();
          link.queue.pop_front();
        }
      }
    }
    if (sock == net::kInvalidSocket) {
      sock = net::connect_tcp(link.addr);
      if (sock == net::kInvalidSocket) {
        {
          std::lock_guard<std::mutex> lock(link.mu);
          link.queue.clear();
        }
        std::this_thread::sleep_for(backoff);
        backoff = std::min(backoff * 2, std::chrono::milliseconds(1000));
        continue;
      }
      backoff = std::chrono::milliseconds(50);
      std::lock_guard<std::mutex> lock(out_sockets_mu_);
      out_sockets_.push_back(sock);
      continue;
    }
    if (!net::send_all(sock, batch.data(), batch.size())) {
      {
        std::lock_guard<std::mutex> lock(out_sockets_mu_);
        out_sockets_.erase(std::remove(out_sockets_.begin(), out_sockets_.end(), sock), out_sockets_.end());
      }
      net::close_socket(sock);
      sock = net::kInvalidSocket;
    }
  }
  if (sock != net::kInvalidSocket) {
    {
      std::lock_guard<std::mutex> lock(out_sockets_mu_);
      out_sockets_.erase(std::remove(out_sockets_.begin(), out_sockets_.end(), sock), out_sockets_.end());
    }
    net::close_socket(sock);
  }
}

}  // namespace raftkv
