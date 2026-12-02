#pragma once

#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <set>
#include <thread>
#include <utility>
#include <vector>

#include "raft/transport.h"

namespace raftkv::test {

// In-process network for deterministic-ish Raft testing: per-message random delay
// (which also reorders messages), random drops, node isolation and arbitrary partitions.
class SimNetwork {
 public:
  explicit SimNetwork(uint64_t seed = 42) : rng_(seed) {
    thread_ = std::thread([this] { deliver_loop(); });
  }

  ~SimNetwork() {
    {
      std::lock_guard<std::mutex> lock(mu_);
      stop_ = true;
      cv_.notify_all();
    }
    thread_.join();
  }

  Transport& endpoint(uint32_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    auto& ep = endpoints_[id];
    if (!ep) ep = std::make_unique<Endpoint>(this);
    return *ep;
  }

  void attach(uint32_t id, Transport::Handler handler) {
    std::lock_guard<std::mutex> lock(mu_);
    handlers_[id] = std::move(handler);
  }

  // Returns only after any in-progress delivery to `id` has finished.
  void detach(uint32_t id) {
    std::lock_guard<std::mutex> dlock(deliver_mu_);
    std::lock_guard<std::mutex> lock(mu_);
    handlers_.erase(id);
  }

  void isolate(uint32_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    isolated_.insert(id);
  }

  void reconnect(uint32_t id) {
    std::lock_guard<std::mutex> lock(mu_);
    isolated_.erase(id);
  }

  // Cuts every link between `group` and the rest of the nodes.
  void partition(const std::set<uint32_t>& group) {
    std::lock_guard<std::mutex> lock(mu_);
    group_ = group;
    partitioned_ = true;
  }

  void heal() {
    std::lock_guard<std::mutex> lock(mu_);
    isolated_.clear();
    partitioned_ = false;
  }

  void set_drop_rate(double p) {
    std::lock_guard<std::mutex> lock(mu_);
    drop_rate_ = p;
  }

  void set_delay(std::chrono::milliseconds lo, std::chrono::milliseconds hi) {
    std::lock_guard<std::mutex> lock(mu_);
    delay_lo_ = lo;
    delay_hi_ = hi;
  }

 private:
  using Clock = std::chrono::steady_clock;

  class Endpoint : public Transport {
   public:
    explicit Endpoint(SimNetwork* net) : net_(net) {}
    void send(Message msg) override { net_->enqueue(std::move(msg)); }

   private:
    SimNetwork* net_;
  };

  struct Pending {
    Clock::time_point due;
    uint64_t seq;
    Message msg;
    bool operator>(const Pending& o) const { return due != o.due ? due > o.due : seq > o.seq; }
  };

  bool link_up(uint32_t a, uint32_t b) const {
    if (isolated_.count(a) || isolated_.count(b)) return false;
    if (partitioned_ && (group_.count(a) != group_.count(b))) return false;
    return true;
  }

  void enqueue(Message msg) {
    std::lock_guard<std::mutex> lock(mu_);
    if (stop_ || !link_up(msg.from, msg.to)) return;
    if (std::uniform_real_distribution<double>(0, 1)(rng_) < drop_rate_) return;
    auto delay = std::uniform_int_distribution<long long>(delay_lo_.count(), delay_hi_.count())(rng_);
    queue_.push(Pending{Clock::now() + std::chrono::milliseconds(delay), next_seq_++, std::move(msg)});
    cv_.notify_one();
  }

  void deliver_loop() {
    while (true) {
      Message msg;
      {
        std::unique_lock<std::mutex> lock(mu_);
        while (!stop_ && (queue_.empty() || queue_.top().due > Clock::now())) {
          if (queue_.empty()) {
            cv_.wait(lock);
          } else {
            cv_.wait_until(lock, queue_.top().due);
          }
        }
        if (stop_) return;
        msg = queue_.top().msg;
        queue_.pop();
      }
      std::lock_guard<std::mutex> dlock(deliver_mu_);
      Transport::Handler handler;
      {
        std::lock_guard<std::mutex> lock(mu_);
        if (!link_up(msg.from, msg.to)) continue;
        auto it = handlers_.find(msg.to);
        if (it == handlers_.end()) continue;
        handler = it->second;
      }
      handler(msg);
    }
  }

  std::mutex deliver_mu_;  // held while a handler runs; always taken before mu_
  std::mutex mu_;
  std::condition_variable cv_;
  std::priority_queue<Pending, std::vector<Pending>, std::greater<>> queue_;
  std::map<uint32_t, std::unique_ptr<Endpoint>> endpoints_;
  std::map<uint32_t, Transport::Handler> handlers_;
  std::set<uint32_t> isolated_;
  std::set<uint32_t> group_;
  bool partitioned_ = false;
  double drop_rate_ = 0.0;
  std::chrono::milliseconds delay_lo_{0};
  std::chrono::milliseconds delay_hi_{3};
  std::mt19937_64 rng_;
  uint64_t next_seq_ = 0;
  bool stop_ = false;
  std::thread thread_;
};

}  // namespace raftkv::test
