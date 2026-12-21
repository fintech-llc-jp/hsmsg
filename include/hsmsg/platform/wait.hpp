#pragma once

#include <atomic>
#include <cerrno>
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

// Blocks while `word == expected`, until woken or `timeout` elapses. Returns
// early only when woken, when the value differs, or on timeout; EINTR is
// retried (callers should still re-check their condition). Pairs with wake().
inline void wait_on(std::atomic<std::uint32_t>& word, std::uint32_t expected,
                    std::chrono::nanoseconds timeout) noexcept {
#if defined(__linux__)
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  for (;;) {
    if (word.load(std::memory_order_acquire) != expected) return;
    auto remaining = deadline - std::chrono::steady_clock::now();
    if (remaining <= std::chrono::nanoseconds{0}) return;
    timespec ts;
    ts.tv_sec = static_cast<time_t>(
        std::chrono::duration_cast<std::chrono::seconds>(remaining).count());
    ts.tv_nsec = static_cast<long>(
        (std::chrono::duration_cast<std::chrono::nanoseconds>(remaining) %
         std::chrono::seconds{1}).count());
    // FUTEX_WAIT takes a relative timeout.
    const long r = syscall(SYS_futex, reinterpret_cast<std::uint32_t*>(&word),
                           FUTEX_WAIT_PRIVATE, expected, &ts, nullptr, 0);
    if (r == -1 && errno == EINTR) continue;  // signal: wait out the remaining time
    return;  // woken, value differs (EAGAIN) or timed out (ETIMEDOUT)
  }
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
