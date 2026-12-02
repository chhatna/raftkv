#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "kv/resp_client.h"

using namespace raftkv;
using Clock = std::chrono::steady_clock;

namespace {

struct Options {
  std::vector<net::HostPort> addrs;
  int clients = 8;
  int pipeline = 16;
  long requests = 100000;
  double read_ratio = 0.0;
  size_t value_size = 64;
  long keyspace = 100000;
};

void usage() {
  std::cerr << "usage: kvbench --addrs host:port[,host:port...] [--clients N] [--pipeline N]\n"
               "               [--requests N] [--read-ratio 0..1] [--value-size BYTES] [--keyspace N]\n";
}

double pct(std::vector<double>& v, double p) {
  if (v.empty()) return 0;
  size_t i = static_cast<size_t>(p * static_cast<double>(v.size() - 1));
  return v[i];
}

}  // namespace

int main(int argc, char** argv) {
  Options o;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    if (i + 1 >= argc) {
      usage();
      return 2;
    }
    std::string v = argv[++i];
    if (a == "--addrs") {
      std::stringstream ss(v);
      std::string item;
      while (std::getline(ss, item, ',')) o.addrs.push_back(net::parse_host_port(item));
    } else if (a == "--clients") {
      o.clients = std::stoi(v);
    } else if (a == "--pipeline") {
      o.pipeline = std::stoi(v);
    } else if (a == "--requests") {
      o.requests = std::stol(v);
    } else if (a == "--read-ratio") {
      o.read_ratio = std::stod(v);
    } else if (a == "--value-size") {
      o.value_size = std::stoul(v);
    } else if (a == "--keyspace") {
      o.keyspace = std::stol(v);
    } else {
      usage();
      return 2;
    }
  }
  if (o.addrs.empty() || o.clients <= 0 || o.pipeline <= 0) {
    usage();
    return 2;
  }

  ClusterClient probe(o.addrs);
  auto r = probe.call({"SET", "__kvbench_probe", "1"});
  if (!r || r->is_error()) {
    std::cerr << "cluster not available: " << (r ? r->str : "no response") << "\n";
    return 1;
  }
  const net::HostPort leader = probe.current();

  const long per_client = o.requests / o.clients;
  std::vector<std::vector<double>> latencies(static_cast<size_t>(o.clients));
  std::atomic<long> errors{0};
  std::atomic<long> completed{0};
  const std::string value(o.value_size, 'x');

  const auto start = Clock::now();
  std::vector<std::thread> threads;
  for (int c = 0; c < o.clients; ++c) {
    threads.emplace_back([&, c] {
      RespClient conn;
      if (!conn.connect(leader)) {
        errors += per_client;
        return;
      }
      std::mt19937_64 rng(static_cast<uint64_t>(c) * 7919 + 17);
      std::uniform_int_distribution<long> key_dist(0, o.keyspace - 1);
      std::uniform_real_distribution<double> op_dist(0.0, 1.0);
      auto& lat = latencies[static_cast<size_t>(c)];
      lat.reserve(static_cast<size_t>(per_client));
      long done = 0;
      while (done < per_client) {
        const int batch = static_cast<int>(std::min<long>(o.pipeline, per_client - done));
        for (int i = 0; i < batch; ++i) {
          std::string key = "key:" + std::to_string(key_dist(rng));
          if (op_dist(rng) < o.read_ratio) {
            conn.queue({"GET", key});
          } else {
            conn.queue({"SET", key, value});
          }
        }
        const auto t0 = Clock::now();
        if (!conn.flush()) {
          errors += per_client - done;
          return;
        }
        for (int i = 0; i < batch; ++i) {
          resp::Value v;
          if (!conn.read(v)) {
            errors += per_client - done;
            return;
          }
          if (v.is_error()) ++errors;
          lat.push_back(std::chrono::duration<double, std::milli>(Clock::now() - t0).count());
        }
        done += batch;
        completed += batch;
      }
    });
  }
  for (auto& t : threads) t.join();
  const double secs = std::chrono::duration<double>(Clock::now() - start).count();

  std::vector<double> all;
  for (auto& l : latencies) all.insert(all.end(), l.begin(), l.end());
  std::sort(all.begin(), all.end());

  std::printf("raftkv benchmark against leader %s\n", leader.str().c_str());
  std::printf("  clients=%d pipeline=%d requests=%ld read_ratio=%.2f value_size=%zu\n", o.clients,
              o.pipeline, completed.load(), o.read_ratio, o.value_size);
  std::printf("  throughput : %.0f ops/sec (%.2f s)\n", static_cast<double>(completed.load()) / secs, secs);
  std::printf("  latency ms : p50 %.2f  p95 %.2f  p99 %.2f  max %.2f\n", pct(all, 0.50), pct(all, 0.95),
              pct(all, 0.99), all.empty() ? 0.0 : all.back());
  std::printf("  errors     : %ld\n", errors.load());
  return errors.load() == 0 ? 0 : 1;
}
