#include <atomic>
#include <chrono>
#include <cstdint>
#include <thread>

#if defined(__linux__)
#include <pthread.h>
#include <signal.h>
#endif

#include "hsmsg/platform/cache_line.hpp"
#include "hsmsg/platform/clock.hpp"
#include "hsmsg/platform/cpu_relax.hpp"
#include "hsmsg/platform/thread_config.hpp"
#include "hsmsg/platform/wait.hpp"
#include "hsmsg_test.hpp"

using namespace std::chrono_literals;
namespace plat = hsmsg::platform;

HSMSG_TEST(cache_line_size) {
#if defined(__APPLE__) && defined(__aarch64__)
  HSMSG_CHECK_EQ(plat::cache_line, 128);
#else
  HSMSG_CHECK_EQ(plat::cache_line, 64);
#endif
}

HSMSG_TEST(cpu_relax_callable) { plat::cpu_relax(); }

HSMSG_TEST(now_ticks_monotonic) {
  std::uint64_t prev = plat::now_ticks();
  for (int i = 0; i < 1000; ++i) {
    const std::uint64_t t = plat::now_ticks();
    HSMSG_CHECK(t >= prev);
    prev = t;
  }
}

HSMSG_TEST(apply_never_throws) {
  bool threw = false;
  bool r = false;
  try {
    r = plat::apply({.cpu = 0, .name = "t"});
  } catch (...) {
    threw = true;
  }
  HSMSG_CHECK(!threw);
#if defined(__linux__)
  (void)r;  // may legitimately fail on CI (cpu absent / no permission)
#else
  HSMSG_CHECK(!r);
#endif
}

HSMSG_TEST(apply_name_only_does_not_throw) {
  plat::ThreadConfig cfg;
  cfg.name = "hsmsg-test";
  bool r = plat::apply(cfg);
  (void)r;
}

HSMSG_TEST(apply_impossible_cpu_returns_false) {
  HSMSG_CHECK(!plat::apply({.cpu = 100000}));
}

HSMSG_TEST(wait_on_times_out) {
  std::atomic<std::uint32_t> v{0};
  const auto t0 = std::chrono::steady_clock::now();
  plat::wait_on(v, 0, 20ms);
  const auto dt = std::chrono::steady_clock::now() - t0;
  HSMSG_CHECK(dt >= 15ms);
  HSMSG_CHECK(dt < 2s);
}

HSMSG_TEST(wait_on_returns_immediately_if_value_differs) {
  std::atomic<std::uint32_t> v{5};
  const auto t0 = std::chrono::steady_clock::now();
  plat::wait_on(v, 0, 2s);
  HSMSG_CHECK(std::chrono::steady_clock::now() - t0 < 1s);
}

HSMSG_TEST(wait_on_wakes_promptly) {
  std::atomic<std::uint32_t> v{0};
  std::thread t([&] {
    std::this_thread::sleep_for(20ms);
    v.store(1);
    plat::wake(v);
  });
  const auto t0 = std::chrono::steady_clock::now();
  plat::wait_on(v, 0, 5s);
  const auto dt = std::chrono::steady_clock::now() - t0;
  t.join();
  HSMSG_CHECK_EQ(v.load(), 1u);
  HSMSG_CHECK(dt < 2s);
}

#if defined(__linux__)
// A signal interrupting FUTEX_WAIT (EINTR) must not cut the wait short.
HSMSG_TEST(wait_on_survives_signal_interruption) {
  struct sigaction sa {};
  sa.sa_handler = [](int) {};
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;  // no SA_RESTART: futex returns EINTR
  struct sigaction old {};
  HSMSG_CHECK_EQ(sigaction(SIGUSR1, &sa, &old), 0);

  std::atomic<std::uint32_t> v{0};
  std::atomic<bool> started{false}, done{false};
  std::chrono::nanoseconds dt{};
  std::thread waiter([&] {
    started.store(true);
    const auto t0 = std::chrono::steady_clock::now();
    plat::wait_on(v, 0, 100ms);
    dt = std::chrono::steady_clock::now() - t0;
    done.store(true);
  });
  while (!started.load()) std::this_thread::yield();
  // Keep signalling until the waiter returns, so some signals land in the futex wait.
  while (!done.load()) {
    pthread_kill(waiter.native_handle(), SIGUSR1);
    std::this_thread::sleep_for(1ms);
  }
  waiter.join();
  sigaction(SIGUSR1, &old, nullptr);
  HSMSG_CHECK(dt >= 95ms);
  HSMSG_CHECK(dt < 2s);
}
#endif

HSMSG_TEST_MAIN()
