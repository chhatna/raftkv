#include <chrono>
#include <cstdio>
#include <exception>
#include <string>

#include "common/log.h"
#include "test_framework.h"

int main(int argc, char** argv) {
  std::string filter = argc > 1 ? argv[1] : "";
  raftkv::log_level() = argc > 2 ? raftkv::LogLevel::kInfo : raftkv::LogLevel::kWarn;
  int passed = 0;
  int failed = 0;
  for (auto& t : raftkv::test::registry()) {
    if (!filter.empty() && t.name.find(filter) == std::string::npos) continue;
    std::printf("[ RUN  ] %s\n", t.name.c_str());
    std::fflush(stdout);
    auto start = std::chrono::steady_clock::now();
    std::string error;
    try {
      t.fn();
    } catch (const std::exception& e) {
      error = e.what();
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
    if (error.empty()) {
      ++passed;
      std::printf("[  OK  ] %s (%lld ms)\n", t.name.c_str(), static_cast<long long>(ms));
    } else {
      ++failed;
      std::printf("[ FAIL ] %s (%lld ms)\n         %s\n", t.name.c_str(), static_cast<long long>(ms), error.c_str());
    }
    std::fflush(stdout);
  }
  std::printf("\n%d passed, %d failed\n", passed, failed);
  return failed == 0 ? 0 : 1;
}
