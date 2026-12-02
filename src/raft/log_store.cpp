#include "raft/log_store.h"

#include <fstream>
#include <iterator>
#include <stdexcept>
#include <string>

#include "common/codec.h"
#include "common/log.h"

#ifdef _WIN32
#include <io.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace raftkv {

namespace fs = std::filesystem;

namespace {

constexpr size_t kRecordHeader = 8;  // u32 length + u32 crc

void fsync_file(std::FILE* f) {
#ifdef _WIN32
  _commit(_fileno(f));
#else
  ::fsync(fileno(f));
#endif
}

void fsync_dir([[maybe_unused]] const fs::path& dir) {
#ifndef _WIN32
  int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd >= 0) {
    ::fsync(fd);
    ::close(fd);
  }
#endif
}

std::string read_file(const fs::path& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in) return {};
  return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
}

std::string encode_record(const LogEntry& e) {
  Writer payload;
  payload.u64(e.term);
  payload.u64(e.index);
  payload.bytes(e.command);
  Writer rec;
  rec.u32(static_cast<uint32_t>(payload.str().size()));
  rec.u32(crc32(payload.str()));
  std::string out = rec.take();
  out += payload.str();
  return out;
}

}  // namespace

LogStore::LogStore(fs::path dir, bool fsync)
    : dir_(std::move(dir)), log_path_(dir_ / "raft.log"), meta_path_(dir_ / "raft.meta"), fsync_(fsync) {
  fs::create_directories(dir_);
  entries_.push_back(LogEntry{});
  offsets_.push_back(0);
  load_meta();
  load_log();
  open_for_append();
}

LogStore::~LogStore() {
  std::lock_guard<std::mutex> lock(file_mu_);
  if (file_ != nullptr) {
    flush_and_maybe_fsync(file_);
    std::fclose(file_);
  }
}

void LogStore::load_meta() {
  std::string data = read_file(meta_path_);
  if (data.empty()) return;
  try {
    Reader r(data);
    uint64_t term = r.u64();
    uint64_t voted = r.u64();
    uint32_t crc = r.u32();
    std::string body = data.substr(0, 16);
    if (crc != crc32(body)) throw DecodeError("meta checksum mismatch");
    term_ = term;
    voted_for_ = static_cast<int64_t>(voted);
  } catch (const DecodeError& e) {
    throw std::runtime_error("corrupt Raft metadata in " + meta_path_.string() + ": " + e.what());
  }
}

void LogStore::load_log() {
  std::string data = read_file(log_path_);
  size_t pos = 0;
  while (pos + kRecordHeader <= data.size()) {
    Reader header(std::string_view(data).substr(pos, kRecordHeader));
    uint32_t len = header.u32();
    uint32_t crc = header.u32();
    if (pos + kRecordHeader + len > data.size()) break;
    std::string_view payload = std::string_view(data).substr(pos + kRecordHeader, len);
    if (crc32(payload) != crc) break;
    LogEntry e;
    try {
      Reader r(payload);
      e.term = r.u64();
      e.index = r.u64();
      e.command = r.bytes();
    } catch (const DecodeError&) {
      break;
    }
    if (e.index != entries_.size()) break;
    offsets_.push_back(pos);
    entries_.push_back(std::move(e));
    pos += kRecordHeader + len;
  }
  if (pos != data.size()) {
    LOG_WARN("raft log " << log_path_.string() << ": discarding " << (data.size() - pos)
                         << " bytes of torn/corrupt tail after index " << last_index());
    fs::resize_file(log_path_, pos);
  }
  file_size_ = pos;
}

void LogStore::open_for_append() {
  file_ = std::fopen(log_path_.string().c_str(), "ab");
  if (file_ == nullptr) throw std::runtime_error("cannot open " + log_path_.string());
}

void LogStore::flush_and_maybe_fsync(std::FILE* f) {
  std::fflush(f);
  if (fsync_) fsync_file(f);
}

void LogStore::save_meta(uint64_t term, int64_t voted_for) {
  Writer w;
  w.u64(term);
  w.u64(static_cast<uint64_t>(voted_for));
  w.u32(crc32(w.str()));
  fs::path tmp = dir_ / "raft.meta.tmp";
  {
    std::FILE* f = std::fopen(tmp.string().c_str(), "wb");
    if (f == nullptr) throw std::runtime_error("cannot write " + tmp.string());
    std::fwrite(w.str().data(), 1, w.str().size(), f);
    flush_and_maybe_fsync(f);
    std::fclose(f);
  }
  fs::rename(tmp, meta_path_);
  if (fsync_) fsync_dir(dir_);
  term_ = term;
  voted_for_ = voted_for;
}

void LogStore::append(const std::vector<LogEntry>& entries) {
  if (entries.empty()) return;
  std::string buf;
  std::vector<uint64_t> offsets;
  offsets.reserve(entries.size());
  {
    std::lock_guard<std::mutex> lock(file_mu_);
    uint64_t off = file_size_;
    for (const LogEntry& e : entries) {
      if (e.index != last_index() + 1 + offsets.size()) {
        throw std::logic_error("non-contiguous log append at index " + std::to_string(e.index));
      }
      std::string rec = encode_record(e);
      offsets.push_back(off);
      off += rec.size();
      buf += rec;
    }
    if (std::fwrite(buf.data(), 1, buf.size(), file_) != buf.size()) {
      throw std::runtime_error("short write to " + log_path_.string());
    }
    file_size_ = off;
  }
  offsets_.insert(offsets_.end(), offsets.begin(), offsets.end());
  entries_.insert(entries_.end(), entries.begin(), entries.end());
}

void LogStore::truncate_from(uint64_t index) {
  if (index == 0) throw std::logic_error("cannot truncate the sentinel entry");
  if (index > last_index()) return;
  std::lock_guard<std::mutex> sync_lock(sync_mu_);
  std::lock_guard<std::mutex> lock(file_mu_);
  std::fflush(file_);
  std::fclose(file_);
  file_ = nullptr;
  file_size_ = offsets_[index];
  fs::resize_file(log_path_, file_size_);
  entries_.resize(index);
  offsets_.resize(index);
  generation_.fetch_add(1);
  open_for_append();
}

void LogStore::sync() {
  std::lock_guard<std::mutex> sync_lock(sync_mu_);
  std::FILE* f = nullptr;
  {
    std::lock_guard<std::mutex> lock(file_mu_);
    if (file_ == nullptr) return;
    std::fflush(file_);
    f = file_;
  }
  if (fsync_) fsync_file(f);
}

}  // namespace raftkv
