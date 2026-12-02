#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "raft/log_store.h"
#include "raft/message.h"
#include "raft/transport.h"

namespace raftkv {

using Clock = std::chrono::steady_clock;
using std::chrono::milliseconds;

struct RaftConfig {
  uint32_t id = 0;
  std::vector<uint32_t> peers;  // other members, excluding `id`
  std::filesystem::path data_dir;
  bool fsync = true;
  milliseconds election_timeout_min{300};
  milliseconds election_timeout_max{600};
  milliseconds heartbeat_interval{50};
  size_t max_entries_per_append = 2048;
};

enum class Role { kFollower, kCandidate, kLeader };
const char* role_name(Role r);

struct ProposeResult {
  bool is_leader = false;
  uint64_t index = 0;
  uint64_t term = 0;
};

struct RaftStatus {
  uint32_t id = 0;
  Role role = Role::kFollower;
  uint64_t term = 0;
  std::optional<uint32_t> leader;
  uint64_t commit_index = 0;
  uint64_t last_applied = 0;
  uint64_t last_log_index = 0;
};

// A single Raft consensus participant (Ongaro & Ousterhout, "In Search of an
// Understandable Consensus Algorithm"). Implements leader election, log replication with
// fast conflict backtracking, persistence, leader no-op on election, ReadIndex for
// linearizable reads without writing to the log, and leader-side group commit (the leader
// fsyncs its own log once per batch, concurrently with replicating it).
//
// Committed entries are delivered, in order and exactly once per process lifetime, to the
// apply callback on a dedicated thread. The state machine is rebuilt by replaying the log
// after a restart (no snapshots/compaction yet).
class RaftNode {
 public:
  using ApplyFn = std::function<void(const LogEntry&)>;

  RaftNode(RaftConfig config, Transport& transport, ApplyFn apply);
  ~RaftNode();
  RaftNode(const RaftNode&) = delete;
  RaftNode& operator=(const RaftNode&) = delete;

  void start();
  void stop();

  // Entry point for messages from the transport. Thread-safe.
  void step(const Message& msg);

  // Appends `command` to the leader's log. Returns is_leader=false on followers.
  // A successful return does not mean the entry will commit; callers learn the outcome
  // when the entry at (index, term) is applied.
  ProposeResult propose(std::string command);

  // ReadIndex protocol (Raft thesis section 6.4): confirms this node is still leader via a
  // heartbeat round acknowledged by a majority and returns the commit index at the time of
  // the request. Once the state machine has applied that index, a local read is
  // linearizable. Returns nullopt if not leader or leadership could not be confirmed.
  std::optional<uint64_t> read_index(milliseconds timeout);

  RaftStatus status() const;
  uint32_t id() const { return cfg_.id; }

 private:
  struct Peer {
    uint64_t next_index = 1;
    uint64_t match_index = 0;
    bool inflight = false;  // an AppendEntries carrying entries is awaiting a reply
    Clock::time_point inflight_since{};
    uint64_t acked_seq = 0;
  };

  void ticker_loop();
  void applier_loop();

  // All helpers below require mu_ to be held.
  void become_follower(uint64_t term, std::optional<uint32_t> leader);
  void become_leader();
  void start_election();
  void reset_election_deadline();
  void persist_meta();
  void broadcast_append(bool heartbeat);
  void send_append(uint32_t peer_id, Peer& peer, bool heartbeat, Clock::time_point now);
  void maybe_advance_commit();
  void set_commit_index(uint64_t index);
  size_t majority() const { return (cfg_.peers.size() + 1) / 2 + 1; }
  size_t read_acks(uint64_t seq) const;

  void handle_request_vote(const Message& m);
  void handle_request_vote_reply(const Message& m);
  void handle_append_entries(const Message& m);
  void handle_append_entries_reply(const Message& m);

  RaftConfig cfg_;
  Transport& transport_;
  ApplyFn apply_;
  std::unique_ptr<LogStore> log_;

  mutable std::mutex mu_;
  std::condition_variable tick_cv_;   // wakes the ticker: new entries or read requests
  std::condition_variable apply_cv_;  // commit index advanced
  std::condition_variable state_cv_;  // commit/role/read-ack changes for waiters

  Role role_ = Role::kFollower;
  uint64_t term_ = 0;
  int64_t voted_for_ = -1;
  std::optional<uint32_t> leader_;
  uint64_t commit_index_ = 0;
  uint64_t last_applied_ = 0;
  Clock::time_point election_deadline_{};
  std::set<uint32_t> votes_;
  std::map<uint32_t, Peer> peers_;

  // Leader state.
  uint64_t self_durable_index_ = 0;  // prefix of our own log known to be fsynced
  bool log_dirty_ = false;
  uint64_t hb_seq_ = 0;
  bool read_pending_ = false;
  Clock::time_point last_broadcast_{};

  std::mt19937_64 rng_;
  bool running_ = false;
  bool stopping_ = false;
  std::thread ticker_;
  std::thread applier_;
};

}  // namespace raftkv
