#pragma once
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <stdexcept>
namespace five_index_window {
class PhaseGate {
 public:
  using Clock = std::chrono::steady_clock;
  explicit PhaseGate(size_t workers) : expected_(workers) {
    if (!workers) throw std::invalid_argument("empty phase gate");
  }
  bool ready_and_wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    ++ready_; cv_.notify_all();
    cv_.wait(lock,[&]{return released_ || aborted_;});
    return !aborted_;
  }
  Clock::time_point release_when_ready() {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock,[&]{return ready_ == expected_ || aborted_;});
    if (aborted_) return {};
    begin_ = Clock::now(); released_ = true; cv_.notify_all();
    return begin_;
  }
  void abort() {
    std::lock_guard<std::mutex> lock(mutex_);
    aborted_ = true; cv_.notify_all();
  }
 private:
  size_t expected_,ready_=0;
  bool released_=false,aborted_=false;
  Clock::time_point begin_{};
  std::mutex mutex_; std::condition_variable cv_;
};
}
