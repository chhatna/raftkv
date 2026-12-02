#pragma once

#include <functional>

#include "raft/message.h"

namespace raftkv {

// Best-effort, asynchronous message delivery between Raft peers. Raft tolerates loss,
// duplication and reordering, so implementations may drop messages under pressure.
// send() must never block on the network or call back into the sender synchronously,
// because RaftNode calls it while holding its state lock.
class Transport {
 public:
  using Handler = std::function<void(const Message&)>;
  virtual ~Transport() = default;
  virtual void send(Message msg) = 0;
};

}  // namespace raftkv
