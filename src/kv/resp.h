#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

// Redis Serialization Protocol (RESP2) subset: enough for redis-cli and redis-benchmark to
// talk to a raftkv node, and for raftkv's own client and benchmark.
namespace raftkv::resp {

enum class ParseStatus { kOk, kIncomplete, kError };

// Parses one client command (a RESP array of bulk strings, or an inline command line)
// starting at `pos`. On kOk, fills `args` and advances `pos` past the command.
ParseStatus parse_command(std::string_view buf, size_t& pos, std::vector<std::string>& args);

struct Value {
  enum class Type { kSimple, kError, kInteger, kBulk, kNull, kArray };
  Type type = Type::kNull;
  std::string str;
  int64_t integer = 0;
  std::vector<Value> array;

  bool is_error() const { return type == Type::kError; }
  bool is_ok() const { return type == Type::kSimple && str == "OK"; }
};

// Parses one reply value starting at `pos`.
ParseStatus parse_value(std::string_view buf, size_t& pos, Value& out);

std::string encode_command(const std::vector<std::string>& args);

std::string ok();
std::string simple(std::string_view s);
std::string error(std::string_view s);
std::string integer(int64_t n);
std::string bulk(std::string_view s);
std::string null_bulk();
std::string empty_array();

}  // namespace raftkv::resp
