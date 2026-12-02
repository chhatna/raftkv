#include "kv/kv_state_machine.h"

#include "common/codec.h"
#include "common/log.h"

namespace raftkv {

std::string encode_kv_command(KvOp op, uint64_t request_id, std::string_view key, std::string_view value) {
  Writer w;
  w.u8(static_cast<uint8_t>(op));
  w.u64(request_id);
  w.bytes(key);
  w.bytes(value);
  return w.take();
}

void KvStateMachine::apply(const LogEntry& entry) {
  bool has_result = false;
  uint64_t request_id = 0;
  int64_t result = 0;
  if (!entry.command.empty()) {
    try {
      Reader r(entry.command);
      auto op = static_cast<KvOp>(r.u8());
      request_id = r.u64();
      std::string key = r.bytes();
      std::string value = r.bytes();
      switch (op) {
        case KvOp::kSet:
          map_.put(key, std::move(value));
          result = 1;
          break;
        case KvOp::kDel:
          result = map_.erase(key) ? 1 : 0;
          break;
        default:
          throw DecodeError("unknown op");
      }
      has_result = true;
    } catch (const DecodeError& e) {
      LOG_ERROR("skipping undecodable command at index " << entry.index << ": " << e.what());
    }
  }
  std::lock_guard<std::mutex> lock(mu_);
  if (has_result) {
    auto it = waiters_.find(request_id);
    if (it != waiters_.end()) {
      it->second.set_value(result);
      waiters_.erase(it);
    }
  }
  applied_index_ = entry.index;
  applied_cv_.notify_all();
}

std::future<int64_t> KvStateMachine::track(uint64_t request_id) {
  std::lock_guard<std::mutex> lock(mu_);
  return waiters_[request_id].get_future();
}

void KvStateMachine::untrack(uint64_t request_id) {
  std::lock_guard<std::mutex> lock(mu_);
  waiters_.erase(request_id);
}

bool KvStateMachine::wait_applied(uint64_t index, std::chrono::milliseconds timeout) {
  std::unique_lock<std::mutex> lock(mu_);
  return applied_cv_.wait_for(lock, timeout, [&] { return applied_index_ >= index; });
}

uint64_t KvStateMachine::applied_index() const {
  std::lock_guard<std::mutex> lock(mu_);
  return applied_index_;
}

}  // namespace raftkv
