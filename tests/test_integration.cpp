#include <memory>
#include <random>
#include <string>

#include "kv/kv_server.h"
#include "kv/resp_client.h"
#include "test_framework.h"

using namespace raftkv;
using namespace raftkv::test;
using namespace std::chrono_literals;

namespace {

struct TcpCluster {
  explicit TcpCluster(int n) : dir(temp_dir("tcp")) {
    uint16_t base = static_cast<uint16_t>(21000 + (std::random_device{}() % 400) * 10);
    for (int i = 1; i <= n; ++i) {
      NodeSpec s;
      s.id = static_cast<uint32_t>(i);
      s.raft_addr = {"127.0.0.1", static_cast<uint16_t>(base + i)};
      s.client_addr = {"127.0.0.1", static_cast<uint16_t>(base + 100 + i)};
      specs.push_back(s);
      seeds.push_back(s.client_addr);
    }
    for (const NodeSpec& s : specs) start(s.id);
  }

  void start(uint32_t id) {
    KvServerConfig cfg;
    cfg.id = id;
    cfg.cluster = specs;
    cfg.data_dir = dir / ("node" + std::to_string(id));
    cfg.fsync = false;
    cfg.election_timeout_min = 150ms;
    cfg.election_timeout_max = 300ms;
    cfg.heartbeat_interval = 30ms;
    servers[id] = std::make_unique<KvServer>(cfg);
    servers[id]->start();
  }

  void stop(uint32_t id) { servers.erase(id); }

  std::optional<uint32_t> leader() {
    for (auto& [id, s] : servers) {
      if (s->raft().status().role == Role::kLeader) return id;
    }
    return std::nullopt;
  }

  std::filesystem::path dir;
  std::vector<NodeSpec> specs;
  std::vector<net::HostPort> seeds;
  std::map<uint32_t, std::unique_ptr<KvServer>> servers;
};

}  // namespace

TEST(KvClusterServesLinearizableReadsAndSurvivesLeaderCrash) {
  TcpCluster cluster(3);
  ClusterClient client(cluster.seeds);

  for (int i = 0; i < 50; ++i) {
    auto r = client.call({"SET", "k" + std::to_string(i), "v" + std::to_string(i)});
    CHECK(r && r->is_ok());
  }
  auto got = client.call({"GET", "k7"});
  CHECK(got && got->str == "v7");
  auto missing = client.call({"GET", "nope"});
  CHECK(missing && missing->type == resp::Value::Type::kNull);
  auto del = client.call({"DEL", "k0", "nope"});
  CHECK(del && del->integer == 1);

  // Followers redirect clients to the leader.
  const uint32_t leader = *cluster.leader();
  const NodeSpec& follower = cluster.specs[leader % 3];
  RespClient direct;
  CHECK(direct.connect(follower.client_addr));
  auto moved = direct.call({"GET", "k1"});
  CHECK(moved && moved->is_error() && moved->str.rfind("MOVED 0 ", 0) == 0);
  direct.close();

  // Crash the leader: the remaining majority elects a new one and keeps every write.
  cluster.stop(leader);
  auto r = client.call({"SET", "after-crash", "yes"}, 15000ms);
  CHECK(r && r->is_ok());
  for (int i = 1; i < 50; ++i) {
    auto v = client.call({"GET", "k" + std::to_string(i)});
    CHECK(v && v->str == "v" + std::to_string(i));
  }

  // The old leader restarts from its on-disk log and catches up.
  cluster.start(leader);
  CHECK(eventually([&] { return cluster.servers[leader]->state().get("after-crash") == std::string("yes"); },
                   10000ms));
  CHECK(!cluster.servers[leader]->state().get("k0").has_value());

  // Pipelined writes followed by a read on the same connection observe those writes.
  auto new_leader = cluster.leader();
  CHECK(new_leader.has_value());
  RespClient pipe;
  CHECK(pipe.connect(cluster.specs[*new_leader - 1].client_addr));
  for (int i = 0; i < 100; ++i) pipe.queue({"SET", "p" + std::to_string(i), std::to_string(i)});
  pipe.queue({"GET", "p99"});
  CHECK(pipe.flush());
  for (int i = 0; i < 100; ++i) {
    resp::Value v;
    CHECK(pipe.read(v) && v.is_ok());
  }
  resp::Value last;
  CHECK(pipe.read(last) && last.str == "99");
}
