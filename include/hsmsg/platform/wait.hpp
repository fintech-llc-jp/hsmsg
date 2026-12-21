#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>

#include "hsmsg/platform/cpu_relax.hpp"

#if defined(__linux__)
#include <linux/futex.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <ctime>
#else
#include <thread>
#endif

namespace hsmsg::platform {

static_assert(sizeof(std::atomic<std::uint32_t>) == sizeof(std::uint32_t),
              "futex requires a plain 32-bit atomic");

// Blocks while `word == expected`, until woken or `timeout` elapses. May
// return spuriously; callers re-check their condition. Pairs with wake().
inline void wait_on(std::atomic<std::uint32_t>& word, std::uint32_t expected,
                    std::chrono::nanoseconds timeout) noexcept {
#if defined(__linux__)
  if (word.load(std::memory_order_acquire) != expected) return;
  if (timeout.count() < 0) timeout = std::chrono::nanoseconds{0};
  timespec ts;
  ts.tv_sec = static_cast<time_t>(
      std::chrono::duration_cast<std::chrono::seconds>(timeout).count());
  ts.tv_nsec = static_cast<long>((timeout % std::chrono::seconds{1}).count());
  // FUTEX_WAIT takes a relative timeout. Failures (EAGAIN/EINTR/ETIMEDOUT)
  // all mean "re-check the condition".
  syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word),
          FUTEX_WAIT_PRIVATE, expected, &ts, nullptr, 0);
#else
  // No futex on macOS: busy-poll, yielding the CPU between polls.
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (word.load(std::memory_order_acquire) == expected) {
    if (std::chrono::steady_clock::now() >= deadline) return;
    cpu_relax();
    std::this_thread::yield();
  }
#endif
}

// Wakes threads blocked in wait_on() on `word`. Call after changing it.
inline void wake(std::atomic<std::uint32_t>& word) noexcept {
#if defined(__linux__)
  syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word),
          FUTEX_WAKE_PRIVATE, 1 << 30, nullptr, nullptr, 0);
#else
  (void)word;  // pollers observe the store directly
#endif
}

}  // namespace hsmsg::platform
