#include "cdrc/internal/utils.h"

namespace cdrc::utils {

size_t num_threads() {
  static size_t n_threads = []() -> size_t {
    if (const auto env_p = std::getenv("NUM_THREADS")) {
      return std::stoi(env_p) + 1;
    }
    return std::thread::hardware_concurrency() + 1;
  }();
  return n_threads;
}

std::vector<std::atomic<bool>> ThreadID::in_use(num_threads());

thread_local ThreadID threadID;

ThreadID::ThreadID() {
  for (size_t i = 0; i < num_threads(); i++) {
    bool expected = false;
    if (!in_use[i] && in_use[i].compare_exchange_strong(expected, true)) {
      tid = static_cast<int>(i);
      return;
    }
  }
  std::cerr << "Error: more than " << num_threads() << " threads created"
            << std::endl;
  std::exit(1);
}

ThreadID::~ThreadID() { in_use[tid] = false; }

uint64_t hash64_2(uint64_t x) {
  x = (x ^ (x >> 30)) * UINT64_C(0xbf58476d1ce4e5b9);
  x = (x ^ (x >> 27)) * UINT64_C(0x94d049bb133111eb);
  x = x ^ (x >> 31);
  return x;
}

namespace rand {
thread_local static unsigned long x = 123456789;
thread_local static unsigned long y = 362436069;
thread_local static unsigned long z = 521288629;

void init(int seed) { x += seed; }

unsigned long get_rand() {
  unsigned long t;
  x ^= x << 16;
  x ^= x >> 5;
  x ^= x << 1;

  t = x;
  x = y;
  y = z;
  z = t ^ x ^ y;

  return z;
}
}  // namespace rand

}  // namespace cdrc::utils
