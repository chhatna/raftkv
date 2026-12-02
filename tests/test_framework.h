#pragma once

#include <chrono>
#include <filesystem>
#include <functional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace raftkv::test {

struct TestCase {
  std::string name;
  std::function<void()> fn;
};

inline std::vector<TestCase>& registry() {
  static std::vector<TestCase> tests;
  return tests;
}

struct Registrar {
  Registrar(const char* name, std::function<void()> fn) { registry().push_back({name, std::move(fn)}); }
};

class Failure : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

inline std::string where(const char* file, int line) {
  return std::filesystem::path(file).filename().string() + ":" + std::to_string(line);
}

// Fresh, empty directory under the system temp dir.
inline std::filesystem::path temp_dir(const std::string& name) {
  static std::mt19937_64 rng(std::random_device{}());
  auto dir = std::filesystem::temp_directory_path() / "raftkv_tests" / (name + "_" + std::to_string(rng() % 1000000));
  std::filesystem::remove_all(dir);
  std::filesystem::create_directories(dir);
  return dir;
}

// Polls `pred` until it returns true or `timeout` expires.
inline bool eventually(const std::function<bool()>& pred,
                       std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
  auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (pred()) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  return pred();
}

}  // namespace raftkv::test

#define TEST(name)                                                              \
  static void name();                                                           \
  static ::raftkv::test::Registrar name##_registrar(#name, name);               \
  static void name()

#define CHECK(cond)                                                                                \
  do {                                                                                             \
    if (!(cond)) throw ::raftkv::test::Failure(::raftkv::test::where(__FILE__, __LINE__) + ": CHECK(" #cond ") failed"); \
  } while (0)

#define CHECK_EQ(a, b)                                                                     \
  do {                                                                                     \
    const auto va_ = (a);                                                                  \
    const auto vb_ = (b);                                                                  \
    if (!(va_ == vb_)) {                                                                   \
      std::ostringstream os_;                                                              \
      os_ << ::raftkv::test::where(__FILE__, __LINE__) << ": CHECK_EQ(" #a ", " #b ") failed: " \
          << va_ << " vs " << vb_;                                                         \
      throw ::raftkv::test::Failure(os_.str());                                            \
    }                                                                                      \
  } while (0)
