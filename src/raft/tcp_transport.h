#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "common/net.h"
#include "raft/transport.h"

namespace raftkv {

// Raft transport over TCP with length-prefixed frames. Each peer has a dedicated sender
// thread and a bounded queue: if a peer is down, its queue is dropped rather than letting
// stale heartbeats pile up (Raft will resend whatever is still relevant).
class TcpTransport : public Transport {
 public:
  TcpTransport(uint32_t self_id, net::HostPort listen_addr, std::map<uint32_t, net::HostPort> peers);
  ~TcpTransport() override;

  void start(Handler handler);
  void stop();
  void send(Message msg) override;

 private:
  struct PeerLink {
    net::HostPort addr;
    std::mutex mu;
    std::condition_variable cv;
    std::deque<std::string> queue;
    std::thread thread;
  };

  void accept_loop();
  void reader_loop(net::socket_t sock);
  void sender_loop(PeerLink& link);

  static constexpr size_t kMaxQueuedFrames = 4096;
  static constexpr uint32_t kMaxFrameBytes = 256u << 20;

  uint32_t self_id_;
  net::HostPort listen_addr_;
  Handler handler_;
  std::map<uint32_t, std::unique_ptr<PeerLink>> links_;

  std::atomic<bool> running_{false};
  net::socket_t listener_ = net::kInvalidSocket;
  std::thread acceptor_;
  std::mutex readers_mu_;
  std::vector<std::thread> readers_;
  std::vector<net::socket_t> reader_sockets_;
  std::mutex out_sockets_mu_;
  std::vector<net::socket_t> out_sockets_;
};

}  // namespace raftkv
