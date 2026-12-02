#include "raft/raft_node.h"

#include <algorithm>

#include "common/log.h"

namespace raftkv {

const char* role_name(Role r) {
  switch (r) {
    case Role::kFollower:
      return "follower";
    case Role::kCandidate:
      return "candidate";
    case Role::kLeader:
      return "leader";
  }
  return "?";
}

RaftNode::RaftNode(RaftConfig config, Transport& transport, ApplyFn apply)
    : cfg_(std::move(config)),
      transport_(transport),
      apply_(std::move(apply)),
      log_(std::make_unique<LogStore>(cfg_.data_dir, cfg_.fsync)),
      rng_(std::random_device{}() ^ (uint64_t(cfg_.id) << 32)) {
  term_ = log_->current_term();
  voted_for_ = log_->voted_for();
  for (uint32_t p : cfg_.peers) peers_[p] = Peer{};
}

RaftNode::~RaftNode() { stop(); }

void RaftNode::start() {
  std::lock_guard<std::mutex> lock(mu_);
  if (running_) return;
  running_ = true;
  stopping_ = false;
  reset_election_deadline();
  LOG_INFO("node " << cfg_.id << " starting: term=" << term_ << " log_last=" << log_->last_index());
  ticker_ = std::thread([this] { ticker_loop(); });
  applier_ = std::thread([this] { applier_loop(); });
}

void RaftNode::stop() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (!running_ || stopping_) return;
    stopping_ = true;
    tick_cv_.notify_all();
    apply_cv_.notify_all();
    state_cv_.notify_all();
  }
  if (ticker_.joinable()) ticker_.join();
  if (applier_.joinable()) applier_.join();
  std::lock_guard<std::mutex> lock(mu_);
  running_ = false;
  log_->sync();
}

RaftStatus RaftNode::status() const {
  std::lock_guard<std::mutex> lock(mu_);
  RaftStatus s;
  s.id = cfg_.id;
  s.role = role_;
  s.term = term_;
  s.leader = leader_;
  s.commit_index = commit_index_;
  s.last_applied = last_applied_;
  s.last_log_index = log_->last_index();
  return s;
}

ProposeResult RaftNode::propose(std::string command) {
  std::lock_guard<std::mutex> lock(mu_);
  if (role_ != Role::kLeader || stopping_) return {};
  LogEntry e{term_, log_->last_index() + 1, std::move(command)};
  uint64_t index = e.index;
  log_->append({std::move(e)});
  log_dirty_ = true;
  tick_cv_.notify_one();
  return {true, index, term_};
}

std::optional<uint64_t> RaftNode::read_index(milliseconds timeout) {
  std::unique_lock<std::mutex> lock(mu_);
  auto deadline = Clock::now() + timeout;
  if (role_ != Role::kLeader || stopping_) return std::nullopt;
  const uint64_t term = term_;
  auto still_leader = [&] { return !stopping_ && role_ == Role::kLeader && term_ == term; };

  // A new leader only knows the true commit index once an entry from its own term (the
  // election no-op) has committed.
  state_cv_.wait_until(lock, deadline,
                       [&] { return !still_leader() || log_->term_at(commit_index_) == term_; });
  if (!still_leader() || log_->term_at(commit_index_) != term_) return std::nullopt;
  const uint64_t read_index = commit_index_;
  if (majority() == 1) return read_index;

  // Wait for a majority to acknowledge a heartbeat sent after this request arrived, which
  // proves no newer leader had been elected when the read was issued. Concurrent reads
  // share the same heartbeat round.
  const uint64_t target = hb_seq_ + 1;
  read_pending_ = true;
  tick_cv_.notify_one();
  state_cv_.wait_until(lock, deadline,
                       [&] { return !still_leader() || read_acks(target) + 1 >= majority(); });
  if (!still_leader() || read_acks(target) + 1 < majority()) return std::nullopt;
  return read_index;
}

size_t RaftNode::read_acks(uint64_t seq) const {
  size_t n = 0;
  for (const auto& [id, p] : peers_) n += p.acked_seq >= seq ? 1 : 0;
  return n;
}

void RaftNode::step(const Message& m) {
  std::lock_guard<std::mutex> lock(mu_);
  if (!running_ || stopping_ || m.to != cfg_.id) return;
  if (m.term > term_) become_follower(m.term, std::nullopt);
  switch (m.type) {
    case MsgType::kRequestVote:
      handle_request_vote(m);
      break;
    case MsgType::kRequestVoteReply:
      handle_request_vote_reply(m);
      break;
    case MsgType::kAppendEntries:
      handle_append_entries(m);
      break;
    case MsgType::kAppendEntriesReply:
      handle_append_entries_reply(m);
      break;
  }
}

void RaftNode::handle_request_vote(const Message& m) {
  Message reply;
  reply.type = MsgType::kRequestVoteReply;
  reply.from = cfg_.id;
  reply.to = m.from;
  reply.term = term_;
  const bool log_ok = m.last_log_term > log_->last_term() ||
                      (m.last_log_term == log_->last_term() && m.last_log_index >= log_->last_index());
  if (m.term == term_ && log_ok && (voted_for_ == -1 || voted_for_ == m.from)) {
    if (voted_for_ != m.from) {
      voted_for_ = m.from;
      persist_meta();
    }
    reply.vote_granted = true;
    reset_election_deadline();
  }
  transport_.send(std::move(reply));
}

void RaftNode::handle_request_vote_reply(const Message& m) {
  if (role_ != Role::kCandidate || m.term != term_ || !m.vote_granted) return;
  votes_.insert(m.from);
  if (votes_.size() >= majority()) become_leader();
}

void RaftNode::handle_append_entries(const Message& m) {
  Message reply;
  reply.type = MsgType::kAppendEntriesReply;
  reply.from = cfg_.id;
  reply.to = m.from;
  reply.term = term_;
  reply.seq = m.seq;
  if (m.term < term_) {
    transport_.send(std::move(reply));
    return;
  }
  if (role_ == Role::kLeader) {
    LOG_ERROR("node " << cfg_.id << ": two leaders in term " << term_ << " (other=" << m.from << ")");
    return;
  }
  if (role_ == Role::kCandidate) become_follower(term_, m.from);
  leader_ = m.from;
  reset_election_deadline();

  if (m.prev_log_index > log_->last_index()) {
    reply.conflict_index = log_->last_index() + 1;
    reply.conflict_term = 0;
  } else if (log_->term_at(m.prev_log_index) != m.prev_log_term) {
    reply.conflict_term = log_->term_at(m.prev_log_index);
    uint64_t i = m.prev_log_index;
    while (i > 1 && log_->term_at(i - 1) == reply.conflict_term) --i;
    reply.conflict_index = i;
  } else {
    // Skip entries we already have; truncate only at the first real conflict so that a
    // delayed, shorter AppendEntries can never erase entries we already acknowledged.
    uint64_t index = m.prev_log_index + 1;
    size_t i = 0;
    for (; i < m.entries.size(); ++i, ++index) {
      if (index > log_->last_index()) break;
      if (log_->term_at(index) != m.entries[i].term) {
        log_->truncate_from(index);
        break;
      }
    }
    if (i < m.entries.size()) {
      log_->append(std::vector<LogEntry>(m.entries.begin() + static_cast<long>(i), m.entries.end()));
      log_->sync();
    }
    const uint64_t match = m.prev_log_index + m.entries.size();
    if (m.leader_commit > commit_index_) set_commit_index(std::min(m.leader_commit, match));
    reply.success = true;
    reply.match_index = match;
  }
  transport_.send(std::move(reply));
}

void RaftNode::handle_append_entries_reply(const Message& m) {
  if (role_ != Role::kLeader || m.term != term_) return;
  auto it = peers_.find(m.from);
  if (it == peers_.end()) return;
  Peer& p = it->second;
  if (m.seq > p.acked_seq) {
    p.acked_seq = m.seq;
    state_cv_.notify_all();
  }
  if (m.success) {
    if (m.match_index >= p.next_index) p.inflight = false;
    if (m.match_index > p.match_index) {
      p.match_index = m.match_index;
      maybe_advance_commit();
    }
    p.next_index = std::max(p.next_index, p.match_index + 1);
  } else {
    uint64_t next = m.conflict_index;
    if (m.conflict_term != 0) {
      uint64_t i = log_->last_index();
      while (i > 0 && log_->term_at(i) > m.conflict_term) --i;
      if (i > 0 && log_->term_at(i) == m.conflict_term) next = i + 1;
    }
    next = std::max<uint64_t>(next, 1);
    p.next_index = std::max(p.match_index + 1, std::min(p.next_index, next));
    p.inflight = false;
  }
  tick_cv_.notify_one();
}

void RaftNode::become_follower(uint64_t term, std::optional<uint32_t> leader) {
  const bool stepped_down = role_ != Role::kFollower;
  if (term > term_) {
    term_ = term;
    voted_for_ = -1;
    persist_meta();
  }
  role_ = Role::kFollower;
  leader_ = leader;
  read_pending_ = false;
  if (stepped_down) {
    reset_election_deadline();
    LOG_INFO("node " << cfg_.id << " -> follower, term " << term_);
  }
  state_cv_.notify_all();
}

void RaftNode::become_leader() {
  role_ = Role::kLeader;
  leader_ = cfg_.id;
  const uint64_t last = log_->last_index();
  for (auto& [id, p] : peers_) p = Peer{last + 1, 0, false, {}, 0};
  // Entries appended as a follower were fsynced before being acknowledged.
  self_durable_index_ = last;
  log_->append({LogEntry{term_, last + 1, ""}});
  log_dirty_ = true;
  last_broadcast_ = Clock::time_point{};
  LOG_INFO("node " << cfg_.id << " -> LEADER, term " << term_ << ", log_last=" << last + 1);
  tick_cv_.notify_one();
  state_cv_.notify_all();
}

void RaftNode::start_election() {
  role_ = Role::kCandidate;
  ++term_;
  voted_for_ = cfg_.id;
  persist_meta();
  votes_ = {cfg_.id};
  leader_.reset();
  reset_election_deadline();
  LOG_DEBUG("node " << cfg_.id << " starts election for term " << term_);
  if (votes_.size() >= majority()) {
    become_leader();
    return;
  }
  for (uint32_t peer : cfg_.peers) {
    Message m;
    m.type = MsgType::kRequestVote;
    m.from = cfg_.id;
    m.to = peer;
    m.term = term_;
    m.last_log_index = log_->last_index();
    m.last_log_term = log_->last_term();
    transport_.send(std::move(m));
  }
}

void RaftNode::reset_election_deadline() {
  std::uniform_int_distribution<long long> dist(cfg_.election_timeout_min.count(),
                                                cfg_.election_timeout_max.count());
  election_deadline_ = Clock::now() + milliseconds(dist(rng_));
}

void RaftNode::persist_meta() { log_->save_meta(term_, voted_for_); }

void RaftNode::broadcast_append(bool heartbeat) {
  const auto now = Clock::now();
  if (heartbeat) {
    ++hb_seq_;
    read_pending_ = false;
    last_broadcast_ = now;
  }
  for (auto& [id, p] : peers_) {
    // Heartbeats do not refresh inflight_since, so a lost batch is always retransmitted.
    if (p.inflight && now - p.inflight_since > 2 * cfg_.heartbeat_interval) p.inflight = false;
    if (heartbeat || (!p.inflight && p.next_index <= log_->last_index())) {
      send_append(id, p, heartbeat, now);
    }
  }
}

void RaftNode::send_append(uint32_t peer_id, Peer& p, bool /*heartbeat*/, Clock::time_point now) {
  const uint64_t last = log_->last_index();
  if (p.next_index > last + 1) p.next_index = last + 1;
  Message m;
  m.type = MsgType::kAppendEntries;
  m.from = cfg_.id;
  m.to = peer_id;
  m.term = term_;
  m.prev_log_index = p.next_index - 1;
  m.prev_log_term = log_->term_at(m.prev_log_index);
  m.leader_commit = commit_index_;
  m.seq = hb_seq_;
  if (!p.inflight) {
    const uint64_t end = std::min<uint64_t>(last, m.prev_log_index + cfg_.max_entries_per_append);
    m.entries.reserve(end - m.prev_log_index);
    for (uint64_t i = p.next_index; i <= end; ++i) m.entries.push_back(log_->entry(i));
    p.inflight = !m.entries.empty();
    if (p.inflight) p.inflight_since = now;
  }
  transport_.send(std::move(m));
}

void RaftNode::maybe_advance_commit() {
  // The highest index stored on a majority is the majority()-th largest match index.
  std::vector<uint64_t> matches;
  matches.reserve(peers_.size() + 1);
  matches.push_back(self_durable_index_);
  for (const auto& [id, p] : peers_) matches.push_back(p.match_index);
  std::sort(matches.begin(), matches.end(), std::greater<>());
  const uint64_t n = matches[majority() - 1];
  // Only entries from the current term are committed by counting replicas (Raft 5.4.2).
  if (n > commit_index_ && log_->term_at(n) == term_) set_commit_index(n);
}

void RaftNode::set_commit_index(uint64_t index) {
  if (index <= commit_index_) return;
  commit_index_ = index;
  apply_cv_.notify_one();
  state_cv_.notify_all();
}

void RaftNode::ticker_loop() {
  std::unique_lock<std::mutex> lock(mu_);
  while (!stopping_) {
    const auto now = Clock::now();
    if (role_ == Role::kLeader) {
      const bool heartbeat_due = read_pending_ || now - last_broadcast_ >= cfg_.heartbeat_interval;
      broadcast_append(heartbeat_due);
      if (log_dirty_) {
        // Group commit: one fsync covers every entry proposed since the last one. It runs
        // without the state lock, so proposals and replication continue meanwhile.
        log_dirty_ = false;
        const uint64_t target = log_->last_index();
        const uint64_t gen = log_->generation();
        const uint64_t term = term_;
        lock.unlock();
        log_->sync();
        lock.lock();
        if (role_ == Role::kLeader && term_ == term && log_->generation() == gen) {
          self_durable_index_ = std::max(self_durable_index_, target);
          maybe_advance_commit();
        }
        continue;
      }
      tick_cv_.wait_for(lock, milliseconds(10));
    } else {
      if (now >= election_deadline_) {
        start_election();
        continue;
      }
      tick_cv_.wait_until(lock, std::min(election_deadline_, now + milliseconds(10)));
    }
  }
}

void RaftNode::applier_loop() {
  constexpr uint64_t kMaxBatch = 4096;
  std::unique_lock<std::mutex> lock(mu_);
  while (true) {
    apply_cv_.wait(lock, [&] { return stopping_ || commit_index_ > last_applied_; });
    if (stopping_) return;
    const uint64_t end = std::min(commit_index_, last_applied_ + kMaxBatch);
    std::vector<LogEntry> batch;
    batch.reserve(end - last_applied_);
    for (uint64_t i = last_applied_ + 1; i <= end; ++i) batch.push_back(log_->entry(i));
    lock.unlock();
    for (const LogEntry& e : batch) apply_(e);
    lock.lock();
    last_applied_ = end;
    state_cv_.notify_all();
  }
}

}  // namespace raftkv
