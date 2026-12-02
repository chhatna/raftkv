#pragma once

#include <array>
#include <cstddef>
#include <functional>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>

namespace raftkv {

// Concurrent hash map split into independently locked shards. Writes come from the
// single Raft apply thread; reads come from many client threads, so each shard uses a
// reader-writer lock and is cache-line aligned to avoid false sharing between shards.
class ShardedMap {
 public:
  static constexpr size_t kShards = 64;

  std::optional<std::string> get(const std::string& key) const {
    const Shard& s = shard(key);
    std::shared_lock lock(s.mu);
    auto it = s.map.find(key);
    if (it == s.map.end()) return std::nullopt;
    return it->second;
  }

  bool contains(const std::string& key) const {
    const Shard& s = shard(key);
    std::shared_lock lock(s.mu);
    return s.map.count(key) != 0;
  }

  void put(const std::string& key, std::string value) {
    Shard& s = shard(key);
    std::unique_lock lock(s.mu);
    s.map.insert_or_assign(key, std::move(value));
  }

  bool erase(const std::string& key) {
    Shard& s = shard(key);
    std::unique_lock lock(s.mu);
    return s.map.erase(key) != 0;
  }

  size_t size() const {
    size_t n = 0;
    for (const Shard& s : shards_) {
      std::shared_lock lock(s.mu);
      n += s.map.size();
    }
    return n;
  }

 private:
  struct alignas(64) Shard {
    mutable std::shared_mutex mu;
    std::unordered_map<std::string, std::string> map;
  };

  Shard& shard(const std::string& key) { return shards_[std::hash<std::string>{}(key) % kShards]; }
  const Shard& shard(const std::string& key) const {
    return shards_[std::hash<std::string>{}(key) % kShards];
  }

  std::array<Shard, kShards> shards_;
};

}  // namespace raftkv
