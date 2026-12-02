#pragma once

#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <sstream>
#include <string>

namespace raftkv {

enum class LogLevel { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3, kOff = 4 };

inline std::atomic<LogLevel>& log_level() {
  static std::atomic<LogLevel> level{LogLevel::kInfo};
  return level;
}

inline void log_write(LogLevel level, const std::string& msg) {
  static std::mutex mu;
  static const char* names[] = {"DEBUG", "INFO", "WARN", "ERROR"};
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
  std::lock_guard<std::mutex> lock(mu);
  std::fprintf(stderr, "%lld.%03lld [%s] %s\n", static_cast<long long>(ms / 1000),
               static_cast<long long>(ms % 1000), names[static_cast<int>(level)], msg.c_str());
}

}  // namespace raftkv

#define RAFTKV_LOG(level, expr)                                     \
  do {                                                              \
    if (static_cast<int>(level) >= static_cast<int>(::raftkv::log_level().load())) { \
      std::ostringstream raftkv_os_;                                \
      raftkv_os_ << expr;                                           \
      ::raftkv::log_write(level, raftkv_os_.str());                 \
    }                                                               \
  } while (0)

#define LOG_DEBUG(expr) RAFTKV_LOG(::raftkv::LogLevel::kDebug, expr)
#define LOG_INFO(expr) RAFTKV_LOG(::raftkv::LogLevel::kInfo, expr)
#define LOG_WARN(expr) RAFTKV_LOG(::raftkv::LogLevel::kWarn, expr)
#define LOG_ERROR(expr) RAFTKV_LOG(::raftkv::LogLevel::kError, expr)
