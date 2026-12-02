#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace raftkv {

struct LogEntry {
  uint64_t term = 0;
  uint64_t index = 0;
  std::string command;  // empty for the no-op a new leader appends

  bool operator==(const LogEntry&) const = default;
};

enum class MsgType : uint8_t {
  kRequestVote = 1,
  kRequestVoteReply = 2,
  kAppendEntries = 3,
  kAppendEntriesReply = 4,
};

struct Message {
  MsgType type = MsgType::kRequestVote;
  uint32_t from = 0;
  uint32_t to = 0;
  uint64_t term = 0;

  // RequestVote
  uint64_t last_log_index = 0;
  uint64_t last_log_term = 0;
  // RequestVoteReply
  bool vote_granted = false;

  // AppendEntries
  uint64_t prev_log_index = 0;
  uint64_t prev_log_term = 0;
  uint64_t leader_commit = 0;
  // Heartbeat round id, echoed back so the leader can confirm leadership for ReadIndex.
  uint64_t seq = 0;
  std::vector<LogEntry> entries;

  // AppendEntriesReply
  bool success = false;
  uint64_t match_index = 0;
  // Fast log backtracking hints (Raft paper section 5.3 optimization).
  uint64_t conflict_index = 0;
  uint64_t conflict_term = 0;
};

std::string encode_message(const Message& m);
// Throws DecodeError on malformed input.
Message decode_message(std::string_view data);

}  // namespace raftkv
