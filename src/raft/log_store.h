#pragma once

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <mutex>
#include <vector>

#include "raft/message.h"

namespace raftkv {

// Durable Raft state: the replicated log plus (currentTerm, votedFor).
//
// The log is an append-only file of [len][crc32][term, index, command] records. On open,
// a torn or corrupt tail (e.g. from a crash mid-write) is detected via the checksum and cut
// off. Metadata is replaced atomically by write-to-temp + rename.
//
// Threading: every method except sync() must be externally serialized (RaftNode's mutex).
// sync() may run concurrently with append()/truncate_from() so the leader can fsync
// outside its state lock; generation() lets the caller detect a truncation that raced it.
class LogStore {
 public:
  LogStore(std::filesystem::path dir, bool fsync);
  ~LogStore();
  LogStore(const LogStore&) = delete;
  LogStore& operator=(const LogStore&) = delete;

  uint64_t current_term() const { return term_; }
  int64_t voted_for() const { return voted_for_; }
  void save_meta(uint64_t term, int64_t voted_for);

  // Index 0 is a sentinel with term 0; real entries start at 1.
  uint64_t last_index() const { return entries_.size() - 1; }
  uint64_t last_term() const { return entries_.back().term; }
  uint64_t term_at(uint64_t index) const { return entries_.at(index).term; }
  const LogEntry& entry(uint64_t index) const { return entries_.at(index); }

  // Writes entries to the OS; durable only after the next sync().
  void append(const std::vector<LogEntry>& entries);
  // Removes every entry with index >= `index` (index must be >= 1).
  void truncate_from(uint64_t index);
  void sync();
  uint64_t generation() const { return generation_.load(); }

 private:
  void load_log();
  void load_meta();
  void open_for_append();
  void flush_and_maybe_fsync(std::FILE* f);

  std::filesystem::path dir_;
  std::filesystem::path log_path_;
  std::filesystem::path meta_path_;
  bool fsync_;

  uint64_t term_ = 0;
  int64_t voted_for_ = -1;
  std::vector<LogEntry> entries_;
  std::vector<uint64_t> offsets_;  // file offset of each entry's record; [0] unused

  // sync_mu_ keeps the FILE* open during an fsync; file_mu_ guards buffered writes and is
  // never held across an fsync, so appends proceed while the disk flush is in progress.
  std::mutex sync_mu_;
  std::mutex file_mu_;
  std::FILE* file_ = nullptr;
  uint64_t file_size_ = 0;
  std::atomic<uint64_t> generation_{0};
};

}  // namespace raftkv
