#include <iostream>
#include <sstream>
#include <string>
#include <vector>

#include "kv/resp_client.h"

using namespace raftkv;

namespace {

void usage() {
  std::cerr << "usage: kvcli --addrs host:port[,host:port...] [--raw] [COMMAND ARGS...]\n"
               "  Without a command, reads commands from stdin (one per line).\n"
               "  --raw talks to the first address only and shows redirects instead of following them.\n";
}

void print(const resp::Value& v, const std::string& indent = "") {
  switch (v.type) {
    case resp::Value::Type::kSimple:
      std::cout << indent << v.str << "\n";
      break;
    case resp::Value::Type::kError:
      std::cout << indent << "(error) " << v.str << "\n";
      break;
    case resp::Value::Type::kInteger:
      std::cout << indent << "(integer) " << v.integer << "\n";
      break;
    case resp::Value::Type::kBulk:
      std::cout << indent << "\"" << v.str << "\"\n";
      break;
    case resp::Value::Type::kNull:
      std::cout << indent << "(nil)\n";
      break;
    case resp::Value::Type::kArray:
      if (v.array.empty()) std::cout << indent << "(empty array)\n";
      for (size_t i = 0; i < v.array.size(); ++i) {
        std::cout << indent << (i + 1) << ") ";
        print(v.array[i]);
      }
      break;
  }
}

std::vector<std::string> split_words(const std::string& line) {
  std::istringstream in(line);
  std::vector<std::string> words;
  std::string w;
  while (in >> w) words.push_back(w);
  return words;
}

}  // namespace

int main(int argc, char** argv) {
  std::vector<net::HostPort> addrs;
  bool raw = false;
  std::vector<std::string> command;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (command.empty() && a == "--addrs" && i + 1 < argc) {
      std::stringstream ss(argv[++i]);
      std::string item;
      while (std::getline(ss, item, ',')) addrs.push_back(net::parse_host_port(item));
    } else if (command.empty() && a == "--raw") {
      raw = true;
    } else {
      command.push_back(a);
    }
  }
  if (addrs.empty()) {
    usage();
    return 2;
  }

  ClusterClient cluster(addrs);
  RespClient direct;
  auto run = [&](const std::vector<std::string>& args) -> bool {
    std::optional<resp::Value> v;
    if (raw) {
      if (!direct.connected() && !direct.connect(addrs[0])) {
        std::cout << "(error) cannot connect to " << addrs[0].str() << "\n";
        return false;
      }
      v = direct.call(args);
    } else {
      v = cluster.call(args);
    }
    if (!v) {
      std::cout << "(error) no response from cluster\n";
      return false;
    }
    print(*v);
    return !v->is_error();
  };

  if (!command.empty()) return run(command) ? 0 : 1;
  std::string line;
  while (std::getline(std::cin, line)) {
    auto words = split_words(line);
    if (words.empty()) continue;
    run(words);
  }
  return 0;
}
