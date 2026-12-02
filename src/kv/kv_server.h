#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "common/net.h"
#include "kv/kv_state_machine.h"
#include "raft/raft_node.h"
#include "raft/tcp_transport.h"

namespace raftkv {

struct NodeSpec {
  uint32_t id = 0;
  net::HostPort raft_addr;
  net::HostPort client_addr;
};

// Parses "1@127.0.0.1:7001:6381,2@127.0.0.1:7002:6382" (id@host:raftPort:clientPort).
std::vector<NodeSpec> parse_cluster(const std::string& spec);

struct KvServerConfig {
  uint32_t id = 0;
  std::vector<NodeSpec> cluster;
  std::filesystem::path data_dir;
  bool fsync = true;
  milliseconds election_timeout_min{300};
  milliseconds election_timeout_max{600};
  milliseconds heartbeat_interval{50};
  milliseconds request_timeout{3000};
};

// One replica of the replicated KV service: Raft over TCP between replicas, and a RESP
// (Redis protocol) endpoint for clients. Writes go through the Raft log; reads use
// ReadIndex. Followers answer with "-MOVED 0 host:port" pointing at the leader.
class KvServer {
 public:
  explicit KvServer(KvServerConfig config);
  ~KvServer();

  void start();
  void stop();

  RaftNode& raft() { return *raft_; }
  KvStateMachine& state() { return sm_; }
  const NodeSpec& self() const { return self_; }

 private:
  struct Connection {
    net::socket_t sock = net::kInvalidSocket;
    std::thread thread;
    std::atomic<bool> done{false};
  };
  struct PendingWrite {
    uint64_t request_id = 0;
    uint64_t index = 0;
    uint64_t term = 0;
    std::future<int64_t> result;
  };
  struct Slot {
    std::string reply;
    std::vector<PendingWrite> writes;
    bool integer_reply = false;
  };

  void accept_loop();
  void serve(Connection* conn);
  std::string execute(std::vector<std::vector<std::string>>& commands, bool& quit);
  void submit_write(Slot& slot, KvOp op, const std::vector<std::string>& keys, const std::string& value);
  void resolve(Slot& slot);
  std::string not_leader_reply();
  std::string status_string();

  KvServerConfig cfg_;
  NodeSpec self_;
  KvStateMachine sm_;
  std::unique_ptr<TcpTransport> transport_;
  std::unique_ptr<RaftNode> raft_;

  std::atomic<bool> running_{false};
  std::atomic<uint64_t> next_request_id_{0};
  net::socket_t listener_ = net::kInvalidSocket;
  std::thread acceptor_;
  std::mutex conns_mu_;
  std::list<std::unique_ptr<Connection>> conns_;
};

}  // namespace raftkv
