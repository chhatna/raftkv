#include "raft/message.h"

#include "common/codec.h"

namespace raftkv {

std::string encode_message(const Message& m) {
  Writer w;
  w.u8(static_cast<uint8_t>(m.type));
  w.u32(m.from);
  w.u32(m.to);
  w.u64(m.term);
  switch (m.type) {
    case MsgType::kRequestVote:
      w.u64(m.last_log_index);
      w.u64(m.last_log_term);
      break;
    case MsgType::kRequestVoteReply:
      w.u8(m.vote_granted ? 1 : 0);
      break;
    case MsgType::kAppendEntries:
      w.u64(m.prev_log_index);
      w.u64(m.prev_log_term);
      w.u64(m.leader_commit);
      w.u64(m.seq);
      w.u32(static_cast<uint32_t>(m.entries.size()));
      for (const LogEntry& e : m.entries) {
        w.u64(e.term);
        w.u64(e.index);
        w.bytes(e.command);
      }
      break;
    case MsgType::kAppendEntriesReply:
      w.u64(m.seq);
      w.u8(m.success ? 1 : 0);
      w.u64(m.match_index);
      w.u64(m.conflict_index);
      w.u64(m.conflict_term);
      break;
  }
  return w.take();
}

Message decode_message(std::string_view data) {
  Reader r(data);
  Message m;
  uint8_t type = r.u8();
  if (type < 1 || type > 4) throw DecodeError("unknown message type");
  m.type = static_cast<MsgType>(type);
  m.from = r.u32();
  m.to = r.u32();
  m.term = r.u64();
  switch (m.type) {
    case MsgType::kRequestVote:
      m.last_log_index = r.u64();
      m.last_log_term = r.u64();
      break;
    case MsgType::kRequestVoteReply:
      m.vote_granted = r.u8() != 0;
      break;
    case MsgType::kAppendEntries: {
      m.prev_log_index = r.u64();
      m.prev_log_term = r.u64();
      m.leader_commit = r.u64();
      m.seq = r.u64();
      uint32_t n = r.u32();
      m.entries.reserve(n);
      for (uint32_t i = 0; i < n; ++i) {
        LogEntry e;
        e.term = r.u64();
        e.index = r.u64();
        e.command = r.bytes();
        m.entries.push_back(std::move(e));
      }
      break;
    }
    case MsgType::kAppendEntriesReply:
      m.seq = r.u64();
      m.success = r.u8() != 0;
      m.match_index = r.u64();
      m.conflict_index = r.u64();
      m.conflict_term = r.u64();
      break;
  }
  if (!r.done()) throw DecodeError("trailing bytes in message");
  return m;
}

}  // namespace raftkv
