#include <atomic>
#include <fstream>
#include <thread>

#include "common/codec.h"
#include "kv/kv_state_machine.h"
#include "kv/resp.h"
#include "raft/log_store.h"
#include "raft/message.h"
#include "storage/sharded_map.h"
#include "test_framework.h"

using namespace raftkv;
using namespace raftkv::test;

TEST(CodecRoundTripsAppendEntries) {
  Message m;
  m.type = MsgType::kAppendEntries;
  m.from = 1;
  m.to = 2;
  m.term = 7;
  m.prev_log_index = 41;
  m.prev_log_term = 6;
  m.leader_commit = 40;
  m.seq = 99;
  m.entries = {{7, 42, "set a"}, {7, 43, std::string("\0bin\xff", 5)}, {7, 44, ""}};
  Message d = decode_message(encode_message(m));
  CHECK(d.type == MsgType::kAppendEntries);
  CHECK_EQ(d.from, 1u);
  CHECK_EQ(d.term, 7u);
  CHECK_EQ(d.prev_log_index, 41u);
  CHECK_EQ(d.seq, 99u);
  CHECK(d.entries == m.entries);

  std::string bytes = encode_message(m);
  bool threw = false;
  try {
    decode_message(std::string_view(bytes).substr(0, bytes.size() - 3));
  } catch (const DecodeError&) {
    threw = true;
  }
  CHECK(threw);
}

TEST(Crc32MatchesKnownVector) { CHECK_EQ(crc32("123456789"), 0xCBF43926u); }

TEST(LogStorePersistsTruncatesAndRecovers) {
  auto dir = temp_dir("logstore");
  {
    LogStore s(dir, true);
    CHECK_EQ(s.last_index(), 0u);
    s.append({{1, 1, "a"}, {1, 2, "b"}, {2, 3, "c"}});
    s.save_meta(2, 3);
    s.sync();
  }
  {
    LogStore s(dir, true);
    CHECK_EQ(s.last_index(), 3u);
    CHECK_EQ(s.current_term(), 2u);
    CHECK_EQ(s.voted_for(), 3);
    CHECK_EQ(s.entry(3).command, std::string("c"));
    s.truncate_from(2);
    CHECK_EQ(s.last_index(), 1u);
    s.append({{3, 2, "d"}});
    s.sync();
  }
  {
    std::ofstream torn(dir / "raft.log", std::ios::binary | std::ios::app);
    // A record header promising more payload bytes than exist, as after a crash mid-write.
    const char junk[] = "\x10\x00\x00\x00garbage";
    torn.write(junk, sizeof(junk) - 1);
  }
  {
    LogStore s(dir, true);
    CHECK_EQ(s.last_index(), 2u);
    CHECK_EQ(s.term_at(2), 3u);
    CHECK_EQ(s.entry(2).command, std::string("d"));
    s.append({{3, 3, "e"}});
  }
  LogStore s(dir, true);
  CHECK_EQ(s.last_index(), 3u);
  CHECK_EQ(s.entry(3).command, std::string("e"));
}

TEST(ShardedMapHandlesConcurrentReadersAndWriters) {
  ShardedMap map;
  constexpr int kThreads = 8;
  constexpr int kKeys = 5000;
  std::atomic<bool> bad{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < kThreads; ++t) {
    threads.emplace_back([&, t] {
      for (int i = 0; i < kKeys; ++i) {
        std::string k = std::to_string(t) + ":" + std::to_string(i);
        map.put(k, k);
        auto v = map.get(k);
        if (!v || *v != k) bad = true;
        map.get(std::to_string((t + 1) % kThreads) + ":" + std::to_string(i));
      }
    });
  }
  for (auto& th : threads) th.join();
  CHECK(!bad);
  CHECK_EQ(map.size(), size_t(kThreads * kKeys));
  CHECK(map.erase("0:0"));
  CHECK(!map.erase("0:0"));
  CHECK_EQ(map.size(), size_t(kThreads * kKeys - 1));
}

TEST(RespParsesArraysInlineAndPartialInput) {
  std::string buf = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\n";
  size_t pos = 0;
  std::vector<std::string> args;
  CHECK(resp::parse_command(buf, pos, args) == resp::ParseStatus::kOk);
  CHECK(args == (std::vector<std::string>{"SET", "k", "hello"}));
  CHECK(resp::parse_command(buf, pos, args) == resp::ParseStatus::kOk);
  CHECK(args == std::vector<std::string>{"PING"});
  size_t before = pos;
  CHECK(resp::parse_command(buf, pos, args) == resp::ParseStatus::kIncomplete);
  CHECK_EQ(pos, before);
  buf += "k\r\n";
  CHECK(resp::parse_command(buf, pos, args) == resp::ParseStatus::kOk);
  CHECK(args == (std::vector<std::string>{"GET", "k"}));

  size_t p2 = 0;
  CHECK(resp::parse_command("*1\r\n$x\r\n", p2, args) == resp::ParseStatus::kError);
}

TEST(RespParsesReplyValues) {
  std::string buf = "+OK\r\n-MOVED 0 127.0.0.1:6382\r\n:42\r\n$-1\r\n$3\r\nabc\r\n*2\r\n:1\r\n$1\r\nx\r\n";
  size_t pos = 0;
  resp::Value v;
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.is_ok());
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.is_error());
  CHECK_EQ(v.str, std::string("MOVED 0 127.0.0.1:6382"));
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.integer == 42);
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.type == resp::Value::Type::kNull);
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.str == "abc");
  CHECK(resp::parse_value(buf, pos, v) == resp::ParseStatus::kOk && v.array.size() == 2);
  CHECK_EQ(pos, buf.size());
}

TEST(KvStateMachineAppliesAndCompletesRequests) {
  KvStateMachine sm;
  auto set_result = sm.track(10);
  auto del_result = sm.track(11);
  sm.apply({1, 1, ""});
  sm.apply({1, 2, encode_kv_command(KvOp::kSet, 10, "k", "v")});
  sm.apply({1, 3, encode_kv_command(KvOp::kSet, 99, "other", "x")});
  sm.apply({1, 4, encode_kv_command(KvOp::kDel, 11, "k", "")});
  CHECK_EQ(set_result.get(), 1);
  CHECK_EQ(del_result.get(), 1);
  CHECK(!sm.get("k").has_value());
  CHECK_EQ(*sm.get("other"), std::string("x"));
  CHECK_EQ(sm.applied_index(), 4u);
  CHECK(sm.wait_applied(4, std::chrono::milliseconds(1)));
  CHECK(!sm.wait_applied(5, std::chrono::milliseconds(1)));
}
