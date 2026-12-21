#include "hsmsg/platform/poller.hpp"

#include <unistd.h>

#include <cerrno>
#include <climits>
#include <system_error>

#if defined(__linux__)
#include <sys/epoll.h>
#else
#include <sys/event.h>
#include <sys/time.h>
#include <sys/types.h>
#endif

namespace hsmsg::platform {

namespace {
[[noreturn]] void throw_errno(const char* what) {
  throw std::system_error(errno, std::generic_category(), what);
}
}  // namespace

Poller& Poller::operator=(Poller&& o) noexcept {
  if (this != &o) {
    if (pfd_ >= 0) ::close(pfd_);
    pfd_ = o.pfd_;
    o.pfd_ = -1;
  }
  return *this;
}

Poller::~Poller() {
  if (pfd_ >= 0) ::close(pfd_);
}

#if defined(__linux__)

Poller::Poller() {
  pfd_ = ::epoll_create1(EPOLL_CLOEXEC);
  if (pfd_ < 0) throw_errno("epoll_create1");
}

void Poller::add(int fd) {
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.fd = fd;
  if (::epoll_ctl(pfd_, EPOLL_CTL_ADD, fd, &ev) < 0) throw_errno("epoll_ctl(ADD)");
}

void Poller::remove(int fd) {
  if (::epoll_ctl(pfd_, EPOLL_CTL_DEL, fd, nullptr) < 0 && errno != ENOENT && errno != EBADF)
    throw_errno("epoll_ctl(DEL)");
}

std::size_t Poller::wait(std::chrono::nanoseconds timeout, std::span<int> out) {
  if (out.empty()) return 0;
  epoll_event evs[64];
  const int max = static_cast<int>(out.size() < 64 ? out.size() : 64);
  int ms = -1;
  if (timeout.count() >= 0) {
    // round up so a tiny positive timeout does not become a busy 0
    const long long m = (timeout.count() + 999'999) / 1'000'000;
    ms = m > INT_MAX ? INT_MAX : static_cast<int>(m);
  }
  const int n = ::epoll_wait(pfd_, evs, max, ms);
  if (n < 0) {
    if (errno == EINTR) return 0;
    throw_errno("epoll_wait");
  }
  for (int i = 0; i < n; ++i) out[static_cast<std::size_t>(i)] = evs[i].data.fd;
  return static_cast<std::size_t>(n);
}

#else  // kqueue

Poller::Poller() {
  pfd_ = ::kqueue();
  if (pfd_ < 0) throw_errno("kqueue");
}

void Poller::add(int fd) {
  struct kevent kev;
  EV_SET(&kev, static_cast<uintptr_t>(fd), EVFILT_READ, EV_ADD | EV_ENABLE, 0, 0, nullptr);
  if (::kevent(pfd_, &kev, 1, nullptr, 0, nullptr) < 0) throw_errno("kevent(ADD)");
}

void Poller::remove(int fd) {
  struct kevent kev;
  EV_SET(&kev, static_cast<uintptr_t>(fd), EVFILT_READ, EV_DELETE, 0, 0, nullptr);
  if (::kevent(pfd_, &kev, 1, nullptr, 0, nullptr) < 0 && errno != ENOENT && errno != EBADF)
    throw_errno("kevent(DEL)");
}

std::size_t Poller::wait(std::chrono::nanoseconds timeout, std::span<int> out) {
  if (out.empty()) return 0;
  struct kevent evs[64];
  const int max = static_cast<int>(out.size() < 64 ? out.size() : 64);
  timespec ts{};
  const timespec* tsp = nullptr;
  if (timeout.count() >= 0) {
    ts.tv_sec = static_cast<time_t>(timeout.count() / 1'000'000'000);
    ts.tv_nsec = static_cast<long>(timeout.count() % 1'000'000'000);
    tsp = &ts;
  }
  const int n = ::kevent(pfd_, nullptr, 0, evs, max, tsp);
  if (n < 0) {
    if (errno == EINTR) return 0;
    throw_errno("kevent(wait)");
  }
  std::size_t k = 0;
  for (int i = 0; i < n; ++i) {
    if (evs[i].flags & EV_ERROR) continue;
    out[k++] = static_cast<int>(evs[i].ident);
  }
  return k;
}

#endif

}  // namespace hsmsg::platform
