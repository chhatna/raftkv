#include "kv/resp.h"

#include <charconv>

namespace raftkv::resp {

namespace {

constexpr int64_t kMaxArgs = 1 << 20;
constexpr int64_t kMaxBulk = 512LL << 20;

// Reads a CRLF-terminated line starting at pos (excluding the CRLF).
ParseStatus read_line(std::string_view buf, size_t& pos, std::string_view& line) {
  size_t end = buf.find("\r\n", pos);
  if (end == std::string_view::npos) {
    return buf.size() - pos > 64 * 1024 ? ParseStatus::kError : ParseStatus::kIncomplete;
  }
  line = buf.substr(pos, end - pos);
  pos = end + 2;
  return ParseStatus::kOk;
}

bool to_int(std::string_view s, int64_t& out) {
  auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), out);
  return ec == std::errc() && p == s.data() + s.size();
}

ParseStatus read_bulk_body(std::string_view buf, size_t& pos, int64_t len, std::string& out) {
  if (len < 0 || len > kMaxBulk) return ParseStatus::kError;
  size_t n = static_cast<size_t>(len);
  if (buf.size() - pos < n + 2) return ParseStatus::kIncomplete;
  if (buf[pos + n] != '\r' || buf[pos + n + 1] != '\n') return ParseStatus::kError;
  out.assign(buf.data() + pos, n);
  pos += n + 2;
  return ParseStatus::kOk;
}

}  // namespace

ParseStatus parse_command(std::string_view buf, size_t& pos, std::vector<std::string>& args) {
  args.clear();
  size_t p = pos;
  if (p >= buf.size()) return ParseStatus::kIncomplete;
  std::string_view line;
  if (buf[p] != '*') {
    ParseStatus st = read_line(buf, p, line);
    if (st != ParseStatus::kOk) return st;
    size_t i = 0;
    while (i < line.size()) {
      while (i < line.size() && (line[i] == ' ' || line[i] == '\t')) ++i;
      size_t start = i;
      while (i < line.size() && line[i] != ' ' && line[i] != '\t') ++i;
      if (i > start) args.emplace_back(line.substr(start, i - start));
    }
    pos = p;
    return ParseStatus::kOk;  // an empty line yields empty args, which callers skip
  }
  ++p;
  ParseStatus st = read_line(buf, p, line);
  if (st != ParseStatus::kOk) return st;
  int64_t count = 0;
  if (!to_int(line, count) || count < 0 || count > kMaxArgs) return ParseStatus::kError;
  std::vector<std::string> out;
  out.reserve(static_cast<size_t>(count));
  for (int64_t i = 0; i < count; ++i) {
    if (p >= buf.size()) return ParseStatus::kIncomplete;
    if (buf[p] != '$') return ParseStatus::kError;
    ++p;
    st = read_line(buf, p, line);
    if (st != ParseStatus::kOk) return st;
    int64_t len = 0;
    if (!to_int(line, len)) return ParseStatus::kError;
    std::string arg;
    st = read_bulk_body(buf, p, len, arg);
    if (st != ParseStatus::kOk) return st;
    out.push_back(std::move(arg));
  }
  args = std::move(out);
  pos = p;
  return ParseStatus::kOk;
}

ParseStatus parse_value(std::string_view buf, size_t& pos, Value& out) {
  size_t p = pos;
  if (p >= buf.size()) return ParseStatus::kIncomplete;
  char tag = buf[p++];
  std::string_view line;
  ParseStatus st = read_line(buf, p, line);
  if (st != ParseStatus::kOk) return st;
  Value v;
  switch (tag) {
    case '+':
      v.type = Value::Type::kSimple;
      v.str = std::string(line);
      break;
    case '-':
      v.type = Value::Type::kError;
      v.str = std::string(line);
      break;
    case ':':
      v.type = Value::Type::kInteger;
      if (!to_int(line, v.integer)) return ParseStatus::kError;
      break;
    case '$': {
      int64_t len = 0;
      if (!to_int(line, len)) return ParseStatus::kError;
      if (len == -1) {
        v.type = Value::Type::kNull;
        break;
      }
      v.type = Value::Type::kBulk;
      st = read_bulk_body(buf, p, len, v.str);
      if (st != ParseStatus::kOk) return st;
      break;
    }
    case '*': {
      int64_t count = 0;
      if (!to_int(line, count) || count > kMaxArgs) return ParseStatus::kError;
      if (count == -1) {
        v.type = Value::Type::kNull;
        break;
      }
      v.type = Value::Type::kArray;
      for (int64_t i = 0; i < count; ++i) {
        Value item;
        st = parse_value(buf, p, item);
        if (st != ParseStatus::kOk) return st;
        v.array.push_back(std::move(item));
      }
      break;
    }
    default:
      return ParseStatus::kError;
  }
  out = std::move(v);
  pos = p;
  return ParseStatus::kOk;
}

std::string encode_command(const std::vector<std::string>& args) {
  std::string out = "*" + std::to_string(args.size()) + "\r\n";
  for (const std::string& a : args) {
    out += "$" + std::to_string(a.size()) + "\r\n";
    out += a;
    out += "\r\n";
  }
  return out;
}

std::string ok() { return "+OK\r\n"; }
std::string simple(std::string_view s) { return "+" + std::string(s) + "\r\n"; }
std::string error(std::string_view s) { return "-" + std::string(s) + "\r\n"; }
std::string integer(int64_t n) { return ":" + std::to_string(n) + "\r\n"; }
std::string bulk(std::string_view s) {
  return "$" + std::to_string(s.size()) + "\r\n" + std::string(s) + "\r\n";
}
std::string null_bulk() { return "$-1\r\n"; }
std::string empty_array() { return "*0\r\n"; }

}  // namespace raftkv::resp
