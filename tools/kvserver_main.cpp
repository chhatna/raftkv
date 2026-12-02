#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

#include "common/log.h"
#include "kv/kv_server.h"

namespace {

std::atomic<bool> g_stop{false};

void usage() {
  std::cerr << "usage: kvserver --id N --cluster SPEC --data-dir DIR [--no-fsync] [--log-level LEVEL]\n"
               "  SPEC  comma-separated id@host:raftPort:clientPort, e.g.\n"
               "        1@127.0.0.1:7001:6381,2@127.0.0.1:7002:6382,3@127.0.0.1:7003:6383\n"
               "  LEVEL debug | info | warn | error\n";
}

}  // namespace

int main(int argc, char** argv) {
  raftkv::KvServerConfig cfg;
  std::string cluster;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&]() -> std::string {
      if (i + 1 >= argc) {
        usage();
        std::exit(2);
      }
      return argv[++i];
    };
    if (a == "--id") {
      cfg.id = static_cast<uint32_t>(std::stoul(next()));
    } else if (a == "--cluster") {
      cluster = next();
    } else if (a == "--data-dir") {
      cfg.data_dir = next();
    } else if (a == "--no-fsync") {
      cfg.fsync = false;
    } else if (a == "--log-level") {
      std::string l = next();
      raftkv::log_level() = l == "debug"  ? raftkv::LogLevel::kDebug
                            : l == "warn"  ? raftkv::LogLevel::kWarn
                            : l == "error" ? raftkv::LogLevel::kError
                                           : raftkv::LogLevel::kInfo;
    } else {
      usage();
      return 2;
    }
  }
  if (cfg.id == 0 || cluster.empty() || cfg.data_dir.empty()) {
    usage();
    return 2;
  }

  try {
    cfg.cluster = raftkv::parse_cluster(cluster);
    raftkv::KvServer server(cfg);
    server.start();
    std::signal(SIGINT, [](int) { g_stop = true; });
    std::signal(SIGTERM, [](int) { g_stop = true; });
    while (!g_stop) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    LOG_INFO("shutting down");
    server.stop();
  } catch (const std::exception& e) {
    std::cerr << "fatal: " << e.what() << "\n";
    return 1;
  }
  return 0;
}
