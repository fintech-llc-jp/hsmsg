#include "hsmsg/tcp/tcp_duplex.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <system_error>

#if defined(MSG_NOSIGNAL)
#define HSMSG_SEND_FLAGS MSG_NOSIGNAL
#else
#define HSMSG_SEND_FLAGS 0  // macOS: SO_NOSIGPIPE set on the socket
#endif

namespace hsmsg::tcp {

namespace {

using Clock = std::chrono::steady_clock;

[[noreturn]] void throw_errno(const char* what, int err = errno) {
  throw std::system_error(err, std::generic_category(), what);
}

struct Fd {  // RAII for the factory error paths
  int fd;
  explicit Fd(int f) : fd(f) {}
  ~Fd() {
    if (fd >= 0) ::close(fd);
  }
  int release() {
    int f = fd;
    fd = -1;
    return f;
  }
};

void set_nonblock(int fd) {
  const int fl = ::fcntl(fd, F_GETFL, 0);
  if (fl < 0 || ::fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0) throw_errno("fcntl(O_NONBLOCK)");
  if (::fcntl(fd, F_SETFD, FD_CLOEXEC) < 0) throw_errno("fcntl(FD_CLOEXEC)");
}

void tune_socket(int fd) {
  set_nonblock(fd);
  int one = 1;
  if (::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one) < 0)
    throw_errno("setsockopt(TCP_NODELAY)");
#ifdef SO_NOSIGPIPE
  if (::setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one) < 0)
    throw_errno("setsockopt(SO_NOSIGPIPE)");
#endif
}

sockaddr_in resolve(std::string_view host, std::uint16_t port) {
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(port);
  const std::string h(host);
  if (::inet_pton(AF_INET, h.c_str(), &a.sin_addr) == 1) return a;
  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* res = nullptr;
  const int rc = ::getaddrinfo(h.c_str(), nullptr, &hints, &res);
  if (rc != 0 || res == nullptr)
    throw std::runtime_error("cannot resolve host '" + h + "': " + ::gai_strerror(rc));
  a.sin_addr = reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr;
  ::freeaddrinfo(res);
  return a;
}

int remaining_ms(Clock::time_point deadline) {
  const auto d = deadline - Clock::now();
  if (d <= std::chrono::nanoseconds::zero()) return 0;
  return static_cast<int>(
      std::min<long long>(std::chrono::ceil<std::chrono::milliseconds>(d).count(), 1'000'000));
}

// Waits for `events`; false on timeout.
bool poll_fd(int fd, short events, Clock::time_point deadline) {
  for (;;) {
    pollfd p{fd, events, 0};
    const int rc = ::poll(&p, 1, remaining_ms(deadline));
    if (rc > 0) return true;
    if (rc == 0) {
      if (Clock::now() >= deadline) return false;
      continue;
    }
    if (errno != EINTR) throw_errno("poll");
  }
}

struct Hello {
  std::uint32_t magic, schema_id, schema_version, reserved;
};
static_assert(sizeof(Hello) == 16);

void write_all(int fd, const void* buf, std::size_t n, Clock::time_point deadline) {
  const auto* p = static_cast<const char*>(buf);
  while (n > 0) {
    const ssize_t w = ::send(fd, p, n, HSMSG_SEND_FLAGS);
    if (w > 0) {
      p += w;
      n -= static_cast<std::size_t>(w);
      continue;
    }
    if (w < 0 && errno == EINTR) continue;
    if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      if (!poll_fd(fd, POLLOUT, deadline))
        throw std::system_error(std::make_error_code(std::errc::timed_out), "handshake send");
      continue;
    }
    if (w < 0 && (errno == EPIPE || errno == ECONNRESET))
      throw std::runtime_error("peer closed during handshake");
    throw_errno("send(handshake)");
  }
}

void read_all(int fd, void* buf, std::size_t n, Clock::time_point deadline) {
  auto* p = static_cast<char*>(buf);
  while (n > 0) {
    const ssize_t r = ::recv(fd, p, n, 0);
    if (r > 0) {
      p += r;
      n -= static_cast<std::size_t>(r);
      continue;
    }
    if (r == 0) throw std::runtime_error("peer closed during handshake");
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      if (!poll_fd(fd, POLLIN, deadline))
        throw std::system_error(std::make_error_code(std::errc::timed_out), "handshake recv");
      continue;
    }
    if (errno == ECONNRESET) throw std::runtime_error("peer reset during handshake");
    throw_errno("recv(handshake)");
  }
}

void validate(const TcpOptions& opts) {
  if (opts.max_frame < 8 || opts.max_frame > 0xFFFFFFFFu)
    throw std::invalid_argument("max_frame must be in [8, 2^32)");
  if (opts.tx_capacity < opts.max_frame)
    throw std::invalid_argument("tx_capacity must be >= max_frame");
}

std::size_t round_up8(std::size_t n) { return (n + 7) & ~std::size_t{7}; }

}  // namespace

// ---- TcpDuplex -------------------------------------------------------------

TcpDuplex::TcpDuplex(int fd, const TcpOptions& opts) : fd_(fd) {
  if (opts.max_frame < header_size || opts.max_frame > 0xFFFFFFFFu)
    throw std::invalid_argument("max_frame must be in [8, 2^32)");
  if (opts.tx_capacity < opts.max_frame)
    throw std::invalid_argument("tx_capacity must be >= max_frame");
  max_frame_ = opts.max_frame;
  stage_.reset(new std::byte[round_up8(max_frame_)]);
  tx_.resize(opts.tx_capacity);
  rx_.resize(std::max<std::size_t>(std::size_t{256} << 10, 2 * max_frame_));
}

TcpDuplex::TcpDuplex(TcpDuplex&& o) noexcept
    : fd_(o.fd_),
      max_frame_(o.max_frame_),
      broken_(o.broken_),
      closed_(o.closed_),
      tx_lost_bytes_(o.tx_lost_bytes_),
      stage_(std::move(o.stage_)),
      claim_len_(o.claim_len_),
      tx_(std::move(o.tx_)),
      tx_head_(o.tx_head_),
      tx_tail_(o.tx_tail_),
      rx_(std::move(o.rx_)),
      rd_(o.rd_),
      wr_(o.wr_),
      frame_len_(o.frame_len_),
      have_frame_(o.have_frame_),
      poller_(std::move(o.poller_)) {
  o.fd_ = -1;
  o.closed_ = true;
  o.tx_lost_bytes_ = 0;
  o.claim_len_ = o.tx_head_ = o.tx_tail_ = o.rd_ = o.wr_ = o.frame_len_ = 0;
  o.have_frame_ = false;
}

TcpDuplex& TcpDuplex::operator=(TcpDuplex&& o) noexcept {
  if (this != &o) {
    close_fd();
    fd_ = o.fd_;
    max_frame_ = o.max_frame_;
    broken_ = o.broken_;
    closed_ = o.closed_;
    tx_lost_bytes_ = o.tx_lost_bytes_;
    stage_ = std::move(o.stage_);
    claim_len_ = o.claim_len_;
    tx_ = std::move(o.tx_);
    tx_head_ = o.tx_head_;
    tx_tail_ = o.tx_tail_;
    rx_ = std::move(o.rx_);
    rd_ = o.rd_;
    wr_ = o.wr_;
    frame_len_ = o.frame_len_;
    have_frame_ = o.have_frame_;
    poller_ = std::move(o.poller_);
    o.fd_ = -1;
    o.closed_ = true;
    o.tx_lost_bytes_ = 0;
    o.claim_len_ = o.tx_head_ = o.tx_tail_ = o.rd_ = o.wr_ = o.frame_len_ = 0;
    o.have_frame_ = false;
  }
  return *this;
}

TcpDuplex::~TcpDuplex() { close_fd(); }

void TcpDuplex::close_fd() noexcept {
  poller_.reset();
  if (fd_ >= 0) ::close(fd_);
  fd_ = -1;
}

TcpDuplex TcpDuplex::establish(int fd, std::uint32_t schema_id, std::uint32_t schema_version,
                               const TcpOptions& opts) {
  Fd guard(fd);
  tune_socket(fd);
  const auto deadline = Clock::now() + opts.timeout;
  const Hello mine{hello_magic, schema_id, schema_version, 0};
  write_all(fd, &mine, sizeof mine, deadline);
  Hello theirs{};
  read_all(fd, &theirs, sizeof theirs, deadline);
  if (theirs.magic != hello_magic) throw std::runtime_error("tcp handshake: bad magic");
  if (theirs.schema_id != schema_id) throw std::runtime_error("tcp handshake: schema_id mismatch");
  if (theirs.schema_version != schema_version)
    throw std::runtime_error("tcp handshake: schema_version mismatch");
  TcpDuplex d(fd, opts);
  guard.release();
  return d;
}

TcpDuplex TcpDuplex::listen_accept(std::string_view host, std::uint16_t port,
                                   std::uint32_t schema_id, std::uint32_t schema_version,
                                   TcpOptions opts) {
  validate(opts);
  TcpListener l(host, port);
  return l.accept(schema_id, schema_version, opts);
}

TcpDuplex TcpDuplex::connect(std::string_view host, std::uint16_t port, std::uint32_t schema_id,
                             std::uint32_t schema_version, TcpOptions opts) {
  validate(opts);
  const sockaddr_in addr = resolve(host, port);
  Fd s(::socket(AF_INET, SOCK_STREAM, 0));
  if (s.fd < 0) throw_errno("socket");
  set_nonblock(s.fd);
  const auto deadline = Clock::now() + opts.timeout;
  if (::connect(s.fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) < 0) {
    if (errno != EINPROGRESS && errno != EINTR) throw_errno("connect");
    if (!poll_fd(s.fd, POLLOUT, deadline))
      throw std::system_error(std::make_error_code(std::errc::timed_out), "connect");
    int err = 0;
    socklen_t len = sizeof err;
    if (::getsockopt(s.fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) throw_errno("getsockopt(SO_ERROR)");
    if (err != 0) throw_errno("connect", err);
  }
  return establish(s.release(), schema_id, schema_version, opts);
}

// ---- tx --------------------------------------------------------------------

std::byte* TcpDuplex::try_claim(std::size_t n) noexcept {
  if (fd_ < 0 || broken_ || closed_) return nullptr;
  if (n < header_size || n > max_frame_) return nullptr;
  if (tx_.size() - (tx_tail_ - tx_head_) < n) {
    flush();  // the kernel may have room now
    if (closed_ || tx_.size() - (tx_tail_ - tx_head_) < n) return nullptr;
  }
  const auto len = static_cast<std::uint32_t>(n);
  std::memcpy(stage_.get(), &len, sizeof len);
  claim_len_ = n;
  return stage_.get();
}

bool TcpDuplex::commit() noexcept {
  if (claim_len_ == 0) return false;
  const std::size_t n = claim_len_;
  claim_len_ = 0;
  if (fd_ < 0 || broken_ || closed_) {  // connection died after the claim
    tx_lost_bytes_ += n;
    return false;
  }
  if (tx_tail_ + n > tx_.size()) {  // compact: slide pending bytes to the front
    const std::size_t pend = tx_tail_ - tx_head_;
    std::memmove(tx_.data(), tx_.data() + tx_head_, pend);
    tx_head_ = 0;
    tx_tail_ = pend;
  }
  std::memcpy(tx_.data() + tx_tail_, stage_.get(), n);  // room guaranteed by try_claim
  tx_tail_ += n;
  flush();
  return !closed_;
}

void TcpDuplex::flush() noexcept {
  if (fd_ < 0 || closed_) return;
  while (tx_head_ < tx_tail_) {
    const ssize_t w = ::send(fd_, tx_.data() + tx_head_, tx_tail_ - tx_head_, HSMSG_SEND_FLAGS);
    if (w > 0) {
      tx_head_ += static_cast<std::size_t>(w);
      continue;
    }
    if (w < 0 && errno == EINTR) continue;
    if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
    closed_ = true;  // EPIPE / ECONNRESET / other hard error
    tx_lost_bytes_ += tx_tail_ - tx_head_;
    tx_head_ = tx_tail_ = 0;
    return;
  }
  tx_head_ = tx_tail_ = 0;
}

// ---- rx --------------------------------------------------------------------

bool TcpDuplex::parse_frame() noexcept {
  const std::size_t avail = wr_ - rd_;
  if (avail < 4) return false;
  std::uint32_t len;
  std::memcpy(&len, rx_.data() + rd_, sizeof len);
  if (len < header_size || len > max_frame_) {
    broken_ = true;
    return false;
  }
  if (avail < len) return false;
  frame_len_ = len;
  have_frame_ = true;
  return true;
}

std::span<const std::byte> TcpDuplex::peek() noexcept {
  if (fd_ < 0 || broken_) return {};
  flush();
  if (have_frame_) return {rx_.data() + rd_, frame_len_};
  if (parse_frame()) return {rx_.data() + rd_, frame_len_};
  if (broken_ || closed_) return {};
  if (rd_ == wr_) {
    rd_ = wr_ = 0;
  } else if (rd_ > 0 && rx_.size() - wr_ < max_frame_) {
    std::memmove(rx_.data(), rx_.data() + rd_, wr_ - rd_);
    wr_ -= rd_;
    rd_ = 0;
  }
  for (;;) {
    const ssize_t r = ::recv(fd_, rx_.data() + wr_, rx_.size() - wr_, 0);
    if (r > 0) {
      wr_ += static_cast<std::size_t>(r);
      break;
    }
    if (r == 0) {
      closed_ = true;
      return {};
    }
    if (errno == EINTR) continue;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return {};
    closed_ = true;
    return {};
  }
  if (parse_frame()) return {rx_.data() + rd_, frame_len_};
  return {};
}

void TcpDuplex::release() noexcept {
  if (!have_frame_) return;
  rd_ += frame_len_;
  have_frame_ = false;
  frame_len_ = 0;
}

bool TcpDuplex::is_connected() noexcept {
  if (fd_ < 0 || broken_ || closed_) return false;
  char c;
  const ssize_t r = ::recv(fd_, &c, 1, MSG_PEEK);
  if (r == 0) {
    closed_ = true;
    return false;
  }
  if (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
    closed_ = true;
    return false;
  }
  return true;
}

bool TcpDuplex::wait_readable(std::chrono::nanoseconds timeout) {
  if (fd_ < 0) return false;
  if (broken_ || closed_) return true;  // let the caller notice the dead connection
  if (have_frame_) return true;
  if (const std::size_t avail = wr_ - rd_; avail >= 4) {  // complete frame already buffered?
    std::uint32_t len;
    std::memcpy(&len, rx_.data() + rd_, sizeof len);
    if (len < header_size || len > max_frame_ || avail >= len) return true;  // bad len: peek flags it
  }
  if (!poller_) {
    poller_ = std::make_unique<platform::Poller>();
    poller_->add(fd_);
  }
  int ready[1];
  return poller_->wait(timeout, ready) > 0;
}

// ---- TcpListener -----------------------------------------------------------

TcpListener::TcpListener(std::string_view host, std::uint16_t port) {
  const sockaddr_in addr = resolve(host, port);
  Fd s(::socket(AF_INET, SOCK_STREAM, 0));
  if (s.fd < 0) throw_errno("socket");
  int one = 1;
  if (::setsockopt(s.fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one) < 0)
    throw_errno("setsockopt(SO_REUSEADDR)");
  set_nonblock(s.fd);
  if (::bind(s.fd, reinterpret_cast<const sockaddr*>(&addr), sizeof addr) < 0) throw_errno("bind");
  if (::listen(s.fd, 1) < 0) throw_errno("listen");
  sockaddr_in bound{};
  socklen_t len = sizeof bound;
  if (::getsockname(s.fd, reinterpret_cast<sockaddr*>(&bound), &len) < 0) throw_errno("getsockname");
  port_ = ntohs(bound.sin_port);
  fd_ = s.release();
}

TcpListener::~TcpListener() {
  if (fd_ >= 0) ::close(fd_);
}

TcpListener& TcpListener::operator=(TcpListener&& o) noexcept {
  if (this != &o) {
    if (fd_ >= 0) ::close(fd_);
    fd_ = o.fd_;
    port_ = o.port_;
    o.fd_ = -1;
  }
  return *this;
}

TcpDuplex TcpListener::accept(std::uint32_t schema_id, std::uint32_t schema_version,
                              TcpOptions opts) {
  validate(opts);
  if (fd_ < 0) throw std::logic_error("TcpListener already used");
  const auto deadline = Clock::now() + opts.timeout;
  int c = -1;
  for (;;) {
    if (!poll_fd(fd_, POLLIN, deadline))
      throw std::system_error(std::make_error_code(std::errc::timed_out), "accept");
    c = ::accept(fd_, nullptr, nullptr);
    if (c >= 0) break;
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR || errno == ECONNABORTED)
      continue;
    throw_errno("accept");
  }
  ::close(fd_);  // exactly one connection
  fd_ = -1;
  return TcpDuplex::establish(c, schema_id, schema_version, opts);
}

}  // namespace hsmsg::tcp
