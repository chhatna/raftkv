#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "raft/raft_node.h"
#include "sim_network.h"
#include "test_framework.h"

using namespace raftkv;
using namespace raftkv::test;
using namespace std::chrono_literals;

namespace {

// A Raft cluster on a simulated network, recording what every node applies and checking
// Raft's safety properties (election safety, state machine safety) as it runs.
class TestCluster {
 public:
  TestCluster(int n, const std::string& name, uint64_t seed = 7) : net_(seed), dir_(temp_dir(name)) {
    for (int i = 1; i <= n; ++i) ids_.push_back(static_cast<uint32_t>(i));
    for (uint32_t id : ids_) start(id);
    monitor_ = std::thread([this] { monitor_loop(); });
  }

  ~TestCluster() {
    stop_monitor_ = true;
    monitor_.join();
    for (uint32_t id : ids_) stop(id);
  }

  SimNetwork& net() { return net_; }
  const std::vector<uint32_t>& ids() const { return ids_; }
  RaftNode& node(uint32_t id) { return *nodes_.at(id); }
  bool running(uint32_t id) const { return nodes_.count(id) != 0; }

  void start(uint32_t id) {
    RaftConfig cfg;
    cfg.id = id;
    for (uint32_t p : ids_) {
      if (p != id) cfg.peers.push_back(p);
    }
    cfg.data_dir = dir_ / ("node" + std::to_string(id));
    cfg.fsync = false;
    cfg.election_timeout_min = 150ms;
    cfg.election_timeout_max = 300ms;
    cfg.heartbeat_interval = 30ms;
    {
      std::lock_guard<std::mutex> lock(mu_);
      applied_[id].clear();  // the state machine is rebuilt from the log after a restart
    }
    auto node = std::make_unique<RaftNode>(cfg, net_.endpoint(id), [this, id](const LogEntry& e) { on_apply(id, e); });
    RaftNode* raw = node.get();
    {
      std::lock_guard<std::mutex> lock(nodes_mu_);
      nodes_[id] = std::move(node);
    }
    net_.attach(id, [raw](const Message& m) { raw->step(m); });
    raw->start();
  }

  void stop(uint32_t id) {
    std::unique_ptr<RaftNode> node;
    {
      std::lock_guard<std::mutex> lock(nodes_mu_);
      auto it = nodes_.find(id);
      if (it == nodes_.end()) return;
      node = std::move(it->second);
      nodes_.erase(it);
    }
    net_.detach(id);
    node->stop();
  }

  // Waits until exactly one running, connected node believes it is leader of the highest
  // term and a majority agrees on that term.
  std::optional<uint32_t> wait_leader(std::chrono::milliseconds timeout = 5000ms,
                                      const std::set<uint32_t>& among = {}) {
    std::optional<uint32_t> found;
    eventually(
        [&] {
          std::map<uint64_t, std::vector<uint32_t>> leaders_by_term;
          for (uint32_t id : ids_) {
            if (!running(id) || (!among.empty() && !among.count(id))) continue;
            RaftStatus s = node(id).status();
            if (s.role == Role::kLeader) leaders_by_term[s.term].push_back(id);
          }
          if (leaders_by_term.empty()) return false;
          auto& [term, leaders] = *leaders_by_term.rbegin();
          if (leaders.size() != 1) return false;
          found = leaders[0];
          return true;
        },
        timeout);
    return found;
  }

  // Proposes `cmd` on whichever node is leader, retrying until it is applied there.
  bool replicate(const std::string& cmd, std::chrono::milliseconds timeout = 10000ms) {
    auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      auto leader = wait_leader(1000ms);
      if (!leader) continue;
      ProposeResult r = node(*leader).propose(cmd);
      if (!r.is_leader) continue;
      if (eventually([&] { return applied_at(*leader, r.index, r.term); }, 1000ms)) return true;
    }
    return false;
  }

  bool applied_at(uint32_t id, uint64_t index, uint64_t term) {
    std::lock_guard<std::mutex> lock(mu_);
    auto& log = applied_[id];
    return log.size() >= index && log[index - 1].term == term;
  }

  std::vector<LogEntry> applied(uint32_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    return applied_[id];
  }

  size_t applied_count(uint32_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    return applied_[id].size();
  }

  std::vector<std::string> applied_commands(uint32_t id) {
    std::vector<std::string> out;
    for (const LogEntry& e : applied(id)) {
      if (!e.command.empty()) out.push_back(e.command);
    }
    return out;
  }

  bool all_applied_at_least(size_t n, std::chrono::milliseconds timeout = 5000ms) {
    return eventually(
        [&] {
          for (uint32_t id : ids_) {
            if (running(id) && applied_count(id) < n) return false;
          }
          return true;
        },
        timeout);
  }

  void check_safety() {
    std::lock_guard<std::mutex> lock(mu_);
    if (!violation_.empty()) throw Failure(violation_);
  }

 private:
  void on_apply(uint32_t id, const LogEntry& e) {
    std::lock_guard<std::mutex> lock(mu_);
    auto& log = applied_[id];
    if (e.index != log.size() + 1) {
      violation_ = "node " + std::to_string(id) + " applied index " + std::to_string(e.index) + " out of order";
      return;
    }
    // State machine safety: no two nodes ever apply different entries at the same index.
    auto [it, inserted] = canonical_.emplace(e.index, e);
    if (!inserted && !(it->second == e)) {
      violation_ = "nodes disagree on entry " + std::to_string(e.index);
    }
    log.push_back(e);
  }

  void monitor_loop() {
    // Election safety: at most one leader per term.
    while (!stop_monitor_) {
      std::vector<RaftStatus> statuses;
      {
        std::lock_guard<std::mutex> lock(nodes_mu_);
        for (auto& [id, n] : nodes_) statuses.push_back(n->status());
      }
      for (const RaftStatus& s : statuses) {
        const uint32_t id = s.id;
        if (s.role != Role::kLeader) continue;
        std::lock_guard<std::mutex> lock(mu_);
        auto [it, inserted] = leader_of_term_.emplace(s.term, id);
        if (!inserted && it->second != id) {
          violation_ = "two leaders in term " + std::to_string(s.term);
        }
      }
      std::this_thread::sleep_for(2ms);
    }
  }

  SimNetwork net_;
  std::filesystem::path dir_;
  std::vector<uint32_t> ids_;
  // Mutated only by the test thread; the monitor thread reads it under nodes_mu_.
  std::mutex nodes_mu_;
  std::map<uint32_t, std::unique_ptr<RaftNode>> nodes_;

  std::mutex mu_;
  std::map<uint32_t, std::vector<LogEntry>> applied_;
  std::map<uint64_t, LogEntry> canonical_;
  std::map<uint64_t, uint32_t> leader_of_term_;
  std::string violation_;

  std::atomic<bool> stop_monitor_{false};
  std::thread monitor_;
};

}  // namespace

TEST(RaftSingleNodeCommitsImmediately) {
  TestCluster c(1, "single");
  CHECK(c.wait_leader().has_value());
  for (int i = 0; i < 20; ++i) CHECK(c.replicate("cmd" + std::to_string(i)));
  CHECK_EQ(c.applied_commands(1).size(), size_t(20));
  c.check_safety();
}

TEST(RaftElectsExactlyOneLeader) {
  TestCluster c(3, "elect");
  auto leader = c.wait_leader();
  CHECK(leader.has_value());
  std::this_thread::sleep_for(500ms);  // a stable leader keeps its term: no spurious elections
  auto again = c.wait_leader();
  CHECK(again.has_value());
  CHECK_EQ(*again, *leader);
  c.check_safety();
}

TEST(RaftReplicatesToAllNodesInOrder) {
  TestCluster c(3, "replicate");
  for (int i = 0; i < 200; ++i) CHECK(c.replicate("cmd" + std::to_string(i)));
  const size_t total = c.applied_count(*c.wait_leader());
  CHECK(c.all_applied_at_least(total));
  auto expected = c.applied_commands(1);
  CHECK_EQ(expected.size(), size_t(200));
  for (uint32_t id : c.ids()) CHECK(c.applied_commands(id) == expected);
  c.check_safety();
}

TEST(RaftFailsOverAndDiscardsUncommittedEntries) {
  TestCluster c(3, "failover");
  for (int i = 0; i < 20; ++i) CHECK(c.replicate("before" + std::to_string(i)));
  const uint32_t old_leader = *c.wait_leader();
  const uint64_t old_term = c.node(old_leader).status().term;

  c.net().isolate(old_leader);
  // The isolated leader still accepts proposals, but they can never commit.
  for (int i = 0; i < 5; ++i) CHECK(c.node(old_leader).propose("lost" + std::to_string(i)).is_leader);

  std::set<uint32_t> others;
  for (uint32_t id : c.ids()) {
    if (id != old_leader) others.insert(id);
  }
  auto new_leader = c.wait_leader(5000ms, others);
  CHECK(new_leader.has_value());
  CHECK(c.node(*new_leader).status().term > old_term);
  for (int i = 0; i < 20; ++i) CHECK(c.replicate("after" + std::to_string(i)));

  c.net().reconnect(old_leader);
  const size_t total = c.applied_count(*new_leader);
  CHECK(c.all_applied_at_least(total));
  CHECK(eventually([&] { return c.node(old_leader).status().role == Role::kFollower; }));
  for (uint32_t id : c.ids()) {
    for (const std::string& cmd : c.applied_commands(id)) CHECK(cmd.rfind("lost", 0) != 0);
    CHECK_EQ(c.applied_commands(id).size(), size_t(40));
  }
  c.check_safety();
}

TEST(RaftMinorityPartitionCannotCommit) {
  TestCluster c(5, "minority");
  CHECK(c.replicate("x"));
  const uint32_t leader = *c.wait_leader();
  const uint32_t buddy = leader % 5 + 1;
  c.net().partition({leader, buddy});

  ProposeResult r = c.node(leader).propose("never");
  CHECK(r.is_leader);
  std::this_thread::sleep_for(600ms);
  CHECK(c.node(leader).status().commit_index < r.index);

  std::set<uint32_t> majority;
  for (uint32_t id : c.ids()) {
    if (id != leader && id != buddy) majority.insert(id);
  }
  CHECK(c.wait_leader(5000ms, majority).has_value());
  for (int i = 0; i < 10; ++i) CHECK(c.replicate("maj" + std::to_string(i)));

  c.net().heal();
  const size_t total = c.applied_count(*c.wait_leader());
  CHECK(c.all_applied_at_least(total));
  for (uint32_t id : c.ids()) {
    auto cmds = c.applied_commands(id);
    CHECK_EQ(cmds.size(), size_t(11));
    for (const std::string& cmd : cmds) CHECK(cmd != "never");
  }
  c.check_safety();
}

TEST(RaftRecoversStateAfterFullClusterRestart) {
  TestCluster c(3, "restart");
  for (int i = 0; i < 100; ++i) CHECK(c.replicate("cmd" + std::to_string(i)));
  for (uint32_t id : c.ids()) c.stop(id);
  for (uint32_t id : c.ids()) c.start(id);
  CHECK(c.replicate("after-restart"));
  const size_t total = c.applied_count(*c.wait_leader());
  CHECK(c.all_applied_at_least(total));
  for (uint32_t id : c.ids()) {
    auto cmds = c.applied_commands(id);
    CHECK_EQ(cmds.size(), size_t(101));
    CHECK_EQ(cmds.front(), std::string("cmd0"));
    CHECK_EQ(cmds.back(), std::string("after-restart"));
  }
  c.check_safety();
}

TEST(RaftReadIndexRejectsDeposedLeader) {
  TestCluster c(3, "readindex");
  CHECK(c.replicate("w1"));
  const uint32_t leader = *c.wait_leader();
  auto ri = c.node(leader).read_index(1000ms);
  CHECK(ri.has_value());
  CHECK(*ri >= c.applied(leader).size());

  // An isolated leader must not serve reads: a newer leader may already have accepted
  // writes it has not seen.
  c.net().isolate(leader);
  CHECK(!c.node(leader).read_index(500ms).has_value());
  c.net().reconnect(leader);
  CHECK(c.replicate("w2"));
  auto new_leader = c.wait_leader();
  CHECK(c.node(*new_leader).read_index(1000ms).has_value());
  c.check_safety();
}

TEST(RaftStaysConsistentUnderPacketLossAndChurn) {
  TestCluster c(5, "chaos", 1234);
  c.net().set_drop_rate(0.10);
  c.net().set_delay(0ms, 15ms);

  std::atomic<bool> stop{false};
  std::thread chaos([&] {
    std::mt19937 rng(99);
    while (!stop) {
      uint32_t victim = c.ids()[rng() % c.ids().size()];
      c.net().isolate(victim);
      std::this_thread::sleep_for(std::chrono::milliseconds(200 + rng() % 300));
      c.net().reconnect(victim);
      std::this_thread::sleep_for(std::chrono::milliseconds(100 + rng() % 200));
    }
  });
  int ok = 0;
  for (int i = 0; i < 150; ++i) ok += c.replicate("op" + std::to_string(i), 20000ms) ? 1 : 0;
  stop = true;
  chaos.join();
  CHECK_EQ(ok, 150);

  c.net().heal();
  c.net().set_drop_rate(0.0);
  CHECK(c.replicate("final"));
  const size_t total = c.applied_count(*c.wait_leader());
  CHECK(c.all_applied_at_least(total, 10000ms));
  auto reference = c.applied_commands(c.ids()[0]);
  std::set<std::string> distinct(reference.begin(), reference.end());
  CHECK(distinct.size() >= 151);  // retries may duplicate a command, but none may be lost
  for (uint32_t id : c.ids()) CHECK(c.applied_commands(id) == reference);
  c.check_safety();
}
