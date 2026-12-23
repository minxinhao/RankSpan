#ifndef CDRC_INTERNAL_UTILS_H
#define CDRC_INTERNAL_UTILS_H

#include <cstdint>
#include <cstdlib>
#include <atomic>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

const int PADDING = 64;

#if defined(__GNUC__)
#define PARLAY_PREFETCH(addr, rw, locality) __builtin_prefetch ((addr), (rw), (locality))
#else
#define PARLAY_PREFETCH(addr, rw, locality)
#endif

namespace cdrc {

struct empty_guard {};

template<class F>
[[nodiscard]] inline auto scope_guard(F&& f) {
  return std::unique_ptr<void, std::decay_t<F>>{(void*)1, std::forward<F>(f)};
}

namespace internal {

template<typename Tp>
struct alignas(128) AlignedVector : public std::vector<Tp> { };

struct alignas(128) AlignedInt {
  AlignedInt() : x(0) {}
  AlignedInt(unsigned int x_) : x(x_) {}
  operator unsigned int() const { return x; }
 private:
  unsigned int x;
};

struct alignas(128) AlignedLong {
  AlignedLong() : x(0) {}
  AlignedLong(uint64_t x_) : x(x_) {}
  operator uint64_t() const { return x; }
 private:
  uint64_t x;
};

struct alignas(128) AlignedBool {
  AlignedBool() : b(false) {}
  AlignedBool(bool b_) : b(b_) {}
  operator bool() const { return b; }
 private:
  bool b;
};

}  // namespace internal

namespace utils {

size_t num_threads();

template<typename T, typename Sfinae = void>
struct Padded;

template<typename T>
struct alignas(128) Padded<T, typename std::enable_if<std::is_fundamental<T>::value>::type> {
  Padded() = default;
  Padded(T _x) : x(_x) { }
  operator T() { return x; }
  T x;
};

template<typename T>
struct alignas(128) Padded<T, typename std::enable_if<std::is_class<T>::value>::type> : public T { };

template<typename T>
class StickyCounter {
  static_assert(std::is_integral_v<T> && std::is_unsigned_v<T>);

public:

  [[nodiscard]] bool is_lock_free() const { return true; }
  static constexpr bool is_always_lock_free = true;
  [[nodiscard]] constexpr T max_value() const { return zero_pending_flag - 1; }

  StickyCounter() noexcept : x(1) {}
  explicit StickyCounter(T desired) noexcept : x(desired == 0 ? zero_flag : desired) {}

  // Increment the counter by the given amount if the counter is not zero.
  //
  // Returns true if the increment was successful, i.e., the counter
  // was not stuck at zero. Returns false if the counter was zero
  bool increment(T arg, std::memory_order order = std::memory_order_seq_cst) noexcept {
    //if (x.load() & zero_flag) return false;
    auto val = x.fetch_add(arg, order);
    return (val & zero_flag) == 0;
  }

  // Decrement the counter by the given amount. The counter must initially be
  // at least this amount, i.e., it is not permitted to decrement the counter
  // to a negative number.
  //
  // Returns true if the counter was decremented to zero. Returns
  // false if the counter was not decremented to zero
  bool decrement(T arg, std::memory_order order = std::memory_order_seq_cst) noexcept {
    if (x.fetch_sub(arg, order) == arg) {
      T expected = 0;
      if (x.compare_exchange_strong(expected, zero_flag)) [[likely]] return true;
      else if ((expected & zero_pending_flag) && (x.exchange(zero_flag) & zero_pending_flag)) return true;
    }
    return false;
  }

  // Loads the current value of the counter. If the current value is zero, it is guaranteed
  // to remain zero until the counter is reset
  T load(std::memory_order order = std::memory_order_seq_cst) const noexcept {
    auto val = x.load(order);
    if (val == 0 && x.compare_exchange_strong(val, zero_flag | zero_pending_flag)) [[unlikely]] return 0;
    return (val & zero_flag) ? 0 : val;
  }

  // Resets the value of the counter to the given value. This may be called when the counter
  // is zero to bring it back to a non-zero value.
  //
  // It is not permitted to race with an increment or decrement.
  void reset(T desired, std::memory_order order = std::memory_order_seq_cst) noexcept {
    x.store(desired == 0 ? zero_flag : desired, order);
  }

private:
  static constexpr inline T zero_flag = (T(1) << (sizeof(T)*8 - 1));
  static constexpr inline T zero_pending_flag = (T(1) << (sizeof(T)*8 - 2));

  mutable std::atomic<T> x;
};

struct ThreadID {
  static std::vector<std::atomic<bool>> in_use;
  int tid;
  ThreadID();
  ~ThreadID();
  int getTID() const { return tid; }
};

extern thread_local ThreadID threadID;

uint64_t hash64_2(uint64_t x);

template <typename T>
struct CustomHash;

template<>
struct CustomHash<uint64_t> {
  size_t operator()(uint64_t a) const {
    return hash64_2(a);
  }
};

template<class T>
struct CustomHash<T*> {
  size_t operator()(T* a) const {
    return hash64_2((uint64_t) a);
  }
};

namespace rand {
  void init(int seed);
  unsigned long get_rand();
}

}  // namespace utils

}  // namespace cdrc

#endif  // CDRC_INTERNAL_UTILS_H