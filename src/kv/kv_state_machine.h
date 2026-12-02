#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>

#include "raft/message.h"
#include "storage/sharded_map.h"

namespace raftkv {

enum class KvOp : uint8_t { kSet = 1, kDel = 2 };

// Replicated command format: op, request id, key, value.
std::string encode_kv_command(KvOp op, uint64_t request_id, std::string_view key, std::string_view value);

// Applies committed Raft entries to an in-memory ShardedMap and completes the futures of
// the client requests that proposed them.
class KvStateMachine {
 public:
  void apply(const LogEntry& entry);

  // Registers interest in the result of the command carrying `request_id`. The future
  // yields 1/0 (whether a key was written/deleted) once the command is applied.
  std::future<int64_t> track(uint64_t request_id);
  void untrack(uint64_t request_id);

  bool wait_applied(uint64_t index, std::chrono::milliseconds timeout);
  uint64_t applied_index() const;

  std::optional<std::string> get(const std::string& key) const { return map_.get(key); }
  bool exists(const std::string& key) const { return map_.contains(key); }
  size_t size() const { return map_.size(); }

 private:
  ShardedMap map_;
  mutable std::mutex mu_;
  std::condition_variable applied_cv_;
  uint64_t applied_index_ = 0;
  std::unordered_map<uint64_t, std::promise<int64_t>> waiters_;
};

}  // namespace raftkv
