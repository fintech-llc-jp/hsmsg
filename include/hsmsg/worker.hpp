#pragma once

// Worker: a dedicated thread running a user loop, optionally configured
// (cpu pin / RT priority / name) via platform::ThreadConfig.
//
//   Worker w(ThreadConfig{.cpu = 2, .name = "rx"},
//            [](const Worker& self) { while (!self.stop_requested()) { /* poll */ } });
//
// The thread calls platform::apply(cfg) first thing, on itself; the result is
// kept in pinned() (false on macOS if cpu/rt_priority was requested) and is
// otherwise ignored. stop() requests the loop to end and joins; it is
// idempotent, thread-safe (concurrent callers are serialised; each returns
// once the thread has been joined), safe after the loop already returned, and
// called by the destructor. Destroying the Worker while another thread is
// still inside stop() is a user error. The loop must poll stop_requested(); a loop that never does makes
// stop()/~Worker block forever.
//
// A `void()` loop may capture the Worker by reference to poll it
// (`Worker w(cfg, [&w] { while (!w.stop_requested()) ... });`): all state is
// initialised before the thread starts.
//
// If the loop throws, the exception is swallowed and failed() becomes true.
//
// Calling stop() from the worker's own thread (inside the loop) only requests
// the stop; the thread stays joinable and a later stop()/~Worker from another
// thread joins it. Destroying the Worker from its own thread (the loop deletes
// it) cannot join, so the thread is DETACHED: the loop must then return
// without touching the Worker again and without throwing.

#include <atomic>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

#include "hsmsg/platform/thread_config.hpp"

namespace hsmsg {

class Worker {
 public:
  using ThreadConfig = platform::ThreadConfig;

  Worker(ThreadConfig cfg, std::function<void()> loop)
      : Worker(cfg, [l = std::move(loop)](const Worker&) { l(); }) {}

  Worker(ThreadConfig cfg, std::function<void(const Worker&)> loop)
      : thread_([this, cfg, l = std::move(loop)] {
          current_ = this;
          pinned_.store(platform::apply(cfg), std::memory_order_relaxed);
          try {
            l(*this);
          } catch (...) {
            failed_.store(true, std::memory_order_relaxed);
          }
        }) {}

  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  ~Worker() {
    stop();
    if (thread_.joinable()) thread_.detach();  // only when run on the worker thread
  }

  void stop() noexcept {
    stop_.store(true, std::memory_order_release);
    // On the worker's own thread: only request the stop. Never lock here — a
    // joiner on another thread may hold join_mu_ while waiting for us.
    if (current_ == this) return;
    std::lock_guard<std::mutex> lk(join_mu_);
    if (thread_.joinable()) thread_.join();
  }

  bool stop_requested() const noexcept { return stop_.load(std::memory_order_acquire); }
  // Result of platform::apply on the worker thread (meaningful once the loop ran).
  bool pinned() const noexcept { return pinned_.load(std::memory_order_relaxed); }
  bool failed() const noexcept { return failed_.load(std::memory_order_relaxed); }

 private:
  std::atomic<bool> stop_{false};
  std::atomic<bool> pinned_{false};
  std::atomic<bool> failed_{false};
  std::mutex join_mu_;  // serialises join() across concurrent stop() callers
  // The Worker whose loop runs on this thread (nullptr elsewhere).
  inline static thread_local const Worker* current_ = nullptr;
  std::thread thread_;  // last: started after the flags are initialised
};

}  // namespace hsmsg
