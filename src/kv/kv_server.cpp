#include "kv/kv_server.h"

#include <algorithm>
#include <cctype>
#include <random>
#include <sstream>
#include <stdexcept>

#include "common/log.h"
#include "kv/resp.h"

namespace raftkv {

std::vector<NodeSpec> parse_cluster(const std::string& spec) {
  std::vector<NodeSpec> nodes;
  std::stringstream ss(spec);
  std::string item;
  while (std::getline(ss, item, ',')) {
    if (item.empty()) continue;
    auto at = item.find('@');
    auto last_colon = item.rfind(':');
    if (at == std::string::npos || last_colon == std::string::npos || last_colon < at) {
      throw std::invalid_argument("bad node spec '" + item + "', expected id@host:raftPort:clientPort");
    }
    NodeSpec n;
    n.id = static_cast<uint32_t>(std::stoul(item.substr(0, at)));
    n.raft_addr = net::parse_host_port(item.substr(at + 1, last_colon - at - 1));
    int client_port = std::stoi(item.substr(last_colon + 1));
    if (client_port <= 0 || client_port > 65535) throw std::invalid_argument("bad client port in '" + item + "'");
    n.client_addr = net::HostPort{n.raft_addr.host, static_cast<uint16_t>(client_port)};
    nodes.push_back(n);
  }
  if (nodes.empty()) throw std::invalid_argument("empty cluster spec");
  return nodes;
}

namespace {

std::string upper(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) { return std::toupper(c); });
  return s;
}

std::string wrong_args(const std::string& name) {
  return resp::error("ERR wrong number of arguments for '" + name + "' command");
}

}  // namespace

KvServer::KvServer(KvServerConfig config) : cfg_(std::move(config)) {
  std::map<uint32_t, net::HostPort> peer_addrs;
  RaftConfig rc;
  rc.id = cfg_.id;
  rc.data_dir = cfg_.data_dir;
  rc.fsync = cfg_.fsync;
  rc.election_timeout_min = cfg_.election_timeout_min;
  rc.election_timeout_max = cfg_.election_timeout_max;
  rc.heartbeat_interval = cfg_.heartbeat_interval;
  bool found = false;
  for (const NodeSpec& n : cfg_.cluster) {
    if (n.id == cfg_.id) {
      self_ = n;
      found = true;
    } else {
      peer_addrs[n.id] = n.raft_addr;
      rc.peers.push_back(n.id);
    }
  }
  if (!found) throw std::invalid_argument("node id " + std::to_string(cfg_.id) + " not in cluster spec");

  // Request ids must be unique across nodes and restarts: random high bits + counter.
  std::random_device rd;
  next_request_id_ = (uint64_t(rd()) << 32 ^ uint64_t(rd())) & ~uint64_t(0xFFFFFFFF);

  transport_ = std::make_unique<TcpTransport>(cfg_.id, self_.raft_addr, peer_addrs);
  raft_ = std::make_unique<RaftNode>(rc, *transport_, [this](const LogEntry& e) { sm_.apply(e); });
}

KvServer::~KvServer() { stop(); }

void KvServer::start() {
  transport_->start([this](const Message& m) { raft_->step(m); });
  raft_->start();
  listener_ = net::listen_tcp(self_.client_addr);
  running_ = true;
  acceptor_ = std::thread([this] { accept_loop(); });
  LOG_INFO("node " << cfg_.id << " serving clients on " << self_.client_addr.str() << ", raft on "
                   << self_.raft_addr.str());
}

void KvServer::stop() {
  if (!running_.exchange(false)) return;
  net::shutdown_socket(listener_);
  net::close_socket(listener_);
  if (acceptor_.joinable()) acceptor_.join();
  {
    std::lock_guard<std::mutex> lock(conns_mu_);
    for (auto& c : conns_) net::shutdown_socket(c->sock);
  }
  for (auto& c : conns_) {
    if (c->thread.joinable()) c->thread.join();
  }
  conns_.clear();
  raft_->stop();
  transport_->stop();
}

void KvServer::accept_loop() {
  while (running_) {
    net::socket_t s = net::accept_tcp(listener_);
    if (s == net::kInvalidSocket) {
      if (!running_) return;
      std::this_thread::sleep_for(milliseconds(10));
      continue;
    }
    std::lock_guard<std::mutex> lock(conns_mu_);
    for (auto it = conns_.begin(); it != conns_.end();) {
      if ((*it)->done) {
        (*it)->thread.join();
        it = conns_.erase(it);
      } else {
        ++it;
      }
    }
    if (!running_) {
      net::close_socket(s);
      return;
    }
    auto conn = std::make_unique<Connection>();
    conn->sock = s;
    Connection* raw = conn.get();
    conns_.push_back(std::move(conn));
    raw->thread = std::thread([this, raw] { serve(raw); });
  }
}

void KvServer::serve(Connection* conn) {
  std::string buf;
  std::vector<char> chunk(64 * 1024);
  bool quit = false;
  while (running_ && !quit) {
    long n = net::recv_some_while(conn->sock, chunk.data(), chunk.size(), running_);
    if (n <= 0) break;
    buf.append(chunk.data(), static_cast<size_t>(n));

    // Everything already received is executed as one batch, so pipelined writes from a
    // client are proposed together and share Raft round trips and fsyncs.
    std::vector<std::vector<std::string>> commands;
    size_t pos = 0;
    bool protocol_error = false;
    while (true) {
      std::vector<std::string> args;
      resp::ParseStatus st = resp::parse_command(buf, pos, args);
      if (st == resp::ParseStatus::kIncomplete) break;
      if (st == resp::ParseStatus::kError) {
        protocol_error = true;
        break;
      }
      if (!args.empty()) commands.push_back(std::move(args));
    }
    buf.erase(0, pos);
    std::string out;
    if (!commands.empty()) out = execute(commands, quit);
    if (protocol_error) {
      out += resp::error("ERR Protocol error");
      quit = true;
    }
    if (!out.empty() && !net::send_all(conn->sock, out.data(), out.size())) break;
  }
  net::close_socket(conn->sock);
  conn->done = true;
}

std::string KvServer::execute(std::vector<std::vector<std::string>>& commands, bool& quit) {
  std::vector<Slot> slots(commands.size());
  // Every command in the batch arrived before the first read executes, so a single
  // ReadIndex barrier makes all reads in the batch linearizable.
  std::optional<uint64_t> read_index;
  std::optional<std::string> barrier_error;
  uint64_t own_write_index = 0;  // reads must also observe this connection's earlier writes

  for (size_t i = 0; i < commands.size(); ++i) {
    auto& args = commands[i];
    Slot& slot = slots[i];
    const std::string name = upper(args[0]);

    if (name == "SET" || name == "DEL") {
      if (name == "SET") {
        if (args.size() != 3) {
          slot.reply = args.size() > 3 ? resp::error("ERR SET options are not supported") : wrong_args("set");
          continue;
        }
        submit_write(slot, KvOp::kSet, {args[1]}, args[2]);
      } else {
        if (args.size() < 2) {
          slot.reply = wrong_args("del");
          continue;
        }
        slot.integer_reply = true;
        submit_write(slot, KvOp::kDel, std::vector<std::string>(args.begin() + 1, args.end()), "");
      }
      for (const PendingWrite& w : slot.writes) own_write_index = std::max(own_write_index, w.index);
    } else if (name == "GET" || name == "EXISTS") {
      if (args.size() != 2) {
        slot.reply = wrong_args(name == "GET" ? "get" : "exists");
        continue;
      }
      if (!read_index && !barrier_error) {
        read_index = raft_->read_index(cfg_.request_timeout);
        if (!read_index) barrier_error = not_leader_reply();
      }
      if (barrier_error) {
        slot.reply = *barrier_error;
      } else if (!sm_.wait_applied(std::max(*read_index, own_write_index), cfg_.request_timeout)) {
        slot.reply = resp::error("TIMEOUT state machine lagging");
      } else if (name == "GET") {
        auto v = sm_.get(args[1]);
        slot.reply = v ? resp::bulk(*v) : resp::null_bulk();
      } else {
        slot.reply = resp::integer(sm_.exists(args[1]) ? 1 : 0);
      }
    } else if (name == "PING") {
      slot.reply = args.size() > 1 ? resp::bulk(args[1]) : resp::simple("PONG");
    } else if (name == "ECHO") {
      slot.reply = args.size() == 2 ? resp::bulk(args[1]) : wrong_args("echo");
    } else if (name == "DBSIZE") {
      slot.reply = resp::integer(static_cast<int64_t>(sm_.size()));
    } else if (name == "RAFTSTATUS") {
      slot.reply = resp::bulk(status_string());
    } else if (name == "CONFIG" || name == "COMMAND") {
      slot.reply = resp::empty_array();
    } else if (name == "SELECT") {
      slot.reply = resp::ok();
    } else if (name == "QUIT") {
      slot.reply = resp::ok();
      quit = true;
      for (size_t j = i + 1; j < commands.size(); ++j) slots[j].reply.clear();
      slots.resize(i + 1);
      break;
    } else {
      slot.reply = resp::error("ERR unknown command '" + args[0] + "'");
    }
  }

  std::string out;
  for (Slot& s : slots) {
    resolve(s);
    out += s.reply;
  }
  return out;
}

void KvServer::submit_write(Slot& slot, KvOp op, const std::vector<std::string>& keys, const std::string& value) {
  for (const std::string& key : keys) {
    const uint64_t id = next_request_id_.fetch_add(1);
    std::future<int64_t> fut = sm_.track(id);
    ProposeResult r = raft_->propose(encode_kv_command(op, id, key, value));
    if (!r.is_leader) {
      sm_.untrack(id);
      for (PendingWrite& w : slot.writes) sm_.untrack(w.request_id);
      slot.writes.clear();
      slot.reply = not_leader_reply();
      return;
    }
    slot.writes.push_back(PendingWrite{id, r.index, r.term, std::move(fut)});
  }
}

void KvServer::resolve(Slot& slot) {
  if (slot.writes.empty()) return;
  const auto deadline = Clock::now() + cfg_.request_timeout;
  int64_t sum = 0;
  std::string err;
  for (PendingWrite& w : slot.writes) {
    if (!err.empty()) {
      sm_.untrack(w.request_id);
      continue;
    }
    while (true) {
      if (w.result.wait_for(milliseconds(20)) == std::future_status::ready) {
        sum += w.result.get();
        break;
      }
      RaftStatus st = raft_->status();
      if (!running_ || st.role != Role::kLeader || st.term != w.term) {
        sm_.untrack(w.request_id);
        err = resp::error("TRYAGAIN leadership changed before the write committed; it may or may not have been applied");
        break;
      }
      if (Clock::now() > deadline) {
        sm_.untrack(w.request_id);
        err = resp::error("TIMEOUT write not committed in time");
        break;
      }
    }
  }
  slot.writes.clear();
  if (!err.empty()) {
    slot.reply = err;
  } else {
    slot.reply = slot.integer_reply ? resp::integer(sum) : resp::ok();
  }
}

std::string KvServer::not_leader_reply() {
  RaftStatus st = raft_->status();
  if (st.leader && *st.leader != cfg_.id) {
    for (const NodeSpec& n : cfg_.cluster) {
      if (n.id == *st.leader) return resp::error("MOVED 0 " + n.client_addr.str());
    }
  }
  return resp::error("CLUSTERDOWN no leader elected yet, retry");
}

std::string KvServer::status_string() {
  RaftStatus st = raft_->status();
  std::ostringstream os;
  os << "id:" << st.id << " role:" << role_name(st.role) << " term:" << st.term
     << " leader:" << (st.leader ? std::to_string(*st.leader) : "none") << " commit:" << st.commit_index
     << " applied:" << st.last_applied << " last_log:" << st.last_log_index << " keys:" << sm_.size();
  return os.str();
}

}  // namespace raftkv
