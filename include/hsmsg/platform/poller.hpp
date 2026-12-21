#pragma once

// Readability poller: kqueue on macOS/BSD, epoll on Linux. Level-triggered.
// Not for the hot path (hot path = busy peek()); for blocking waits only.
// Errors -> std::system_error. Move-only; the destructor closes the poller fd.
// Closing a registered fd removes it implicitly on both kernels.

#include <chrono>
#include <cstddef>
#include <span>

namespace hsmsg::platform {

class Poller {
 public:
  Poller();
  ~Poller();
  Poller(const Poller&) = delete;
  Poller& operator=(const Poller&) = delete;
  Poller(Poller&& o) noexcept : pfd_(o.pfd_) { o.pfd_ = -1; }
  Poller& operator=(Poller&& o) noexcept;

  // Watch `fd` for readability (data, EOF or error).
  void add(int fd);
  // Stop watching `fd`; a no-op if it was not registered.
  void remove(int fd);
  // Waits up to `timeout` (negative = forever) and writes up to
  // ready_out.size() readable fds into ready_out. Returns how many (0 on
  // timeout or EINTR).
  std::size_t wait(std::chrono::nanoseconds timeout, std::span<int> ready_out);

 private:
  int pfd_ = -1;
};

}  // namespace hsmsg::platform
