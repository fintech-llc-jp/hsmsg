#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <thread>
#include <vector>

#include "hsmsg/endpoint.hpp"
#include "hsmsg/overloaded.hpp"
#include "hsmsg/platform/poller.hpp"
#include "hsmsg/protocol.hpp"
#include "hsmsg/tcp/tcp_duplex.hpp"
#include "hsmsg_test.hpp"
#include "test_messages.hpp"

using namespace hsmsg;
using namespace testmsg;
using hsmsg::tcp::TcpDuplex;
using hsmsg::tcp::TcpListener;
using hsmsg::tcp::TcpOptions;
using hsmsg::platform::Poller;
using namespace std::chrono_literals;

static_assert(DuplexTransport<TcpDuplex>);
static_assert(!std::is_copy_constructible_v<TcpDuplex>);
static_assert(std::is_nothrow_move_constructible_v<TcpDuplex>);

namespace {

using P = Protocol<TypeList<Ping, Data>, TypeList<Pong>>;
using Clock = std::chrono::steady_clock;
constexpr std::uint32_t kSchema = 7, kVer = 1;

template <class Pred>
bool spin_until(Pred&& p, std::chrono::nanoseconds limit = 5s) {
  const auto deadline = Clock::now() + limit;
  while (!p()) {
    if (Clock::now() > deadline) return false;
    std::this_thread::yield();
  }
  return true;
}

struct Pair {
  TcpDuplex a;  // server (accepted)
  TcpDuplex b;  // client (connected)
};

Pair make_pair_duplex(TcpOptions opts = {}) {
  TcpListener l("127.0.0.1", 0);
  const std::uint16_t port = l.port();
  std::optional<TcpDuplex> srv;
  std::thread t([&] { srv.emplace(l.accept(kSchema, kVer, opts)); });
  auto cli = TcpDuplex::connect("127.0.0.1", port, kSchema, kVer, opts);
  t.join();
  return Pair{std::move(*srv), std::move(cli)};
}

struct Hello {
  std::uint32_t magic, schema_id, schema_version, reserved;
};

// A raw socket speaking the handshake by hand against a TcpDuplex.
struct RawPeer {
  int fd = -1;
  std::optional<TcpDuplex> duplex;
  ~RawPeer() {
    if (fd >= 0) ::close(fd);
  }
};

void write_raw(int fd, const void* p, std::size_t n) {
  const auto* c = static_cast<const char*>(p);
  while (n > 0) {
    const ssize_t w = ::send(fd, c, n, 0);
    HSMSG_CHECK(w > 0);
    if (w <= 0) return;
    c += w;
    n -= static_cast<std::size_t>(w);
  }
}
bool read_raw(int fd, void* p, std::size_t n, std::chrono::nanoseconds limit = 5s) {
  auto* c = static_cast<char*>(p);
  const auto deadline = Clock::now() + limit;
  while (n > 0) {
    const ssize_t r = ::recv(fd, c, n, MSG_DONTWAIT);
    if (r > 0) {
      c += r;
      n -= static_cast<std::size_t>(r);
    } else if (r == 0) {
      return false;
    } else if (Clock::now() > deadline) {
      return false;
    } else {
      std::this_thread::yield();
    }
  }
  return true;
}

void make_raw_peer(RawPeer& rp, TcpOptions opts = {}) {
  TcpListener l("127.0.0.1", 0);
  const std::uint16_t port = l.port();
  std::thread t([&] { rp.duplex.emplace(l.accept(kSchema, kVer, opts)); });
  rp.fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
  int one = 1;
  ::setsockopt(rp.fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
  HSMSG_CHECK(::connect(rp.fd, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0);
  const Hello mine{TcpDuplex::hello_magic, kSchema, kVer, 0};
  write_raw(rp.fd, &mine, sizeof mine);
  Hello theirs{};
  HSMSG_CHECK(read_raw(rp.fd, &theirs, sizeof theirs));
  HSMSG_CHECK_EQ(theirs.magic, TcpDuplex::hello_magic);
  HSMSG_CHECK_EQ(theirs.schema_id, kSchema);
  HSMSG_CHECK_EQ(theirs.schema_version, kVer);
  t.join();
}

}  // namespace

HSMSG_TEST(ping_pong_through_endpoint) {
  auto pr = make_pair_duplex();
  Endpoint<P, Side::Server, TcpDuplex> srv(std::move(pr.a));
  Endpoint<P, Side::Client, TcpDuplex> cli(std::move(pr.b));
  constexpr std::uint64_t N = 1000;
  std::atomic<bool> stop{false};
  std::thread st([&] {
    std::uint64_t answered = 0;
    while (answered < N && !stop.load()) {
      srv.poll(overloaded{[&](const Ping& p) {
                            const auto s = p.seq;
                            while (!srv.send<Pong>([&](Pong& r) { r.seq = s; }))
                              std::this_thread::yield();
                            ++answered;
                          },
                          [](const Data&) {}});
      std::this_thread::yield();
    }
  });
  for (std::uint64_t i = 1; i <= N; ++i) {
    HSMSG_CHECK(cli.send<Ping>([&](Ping& p) { p.seq = i; }));
    std::uint64_t got = 0;
    const bool ok = spin_until([&] {
      cli.poll(overloaded{[&](const Pong& r) { got = r.seq; }});
      return got != 0;
    });
    HSMSG_CHECK(ok);
    if (!ok) break;
    HSMSG_CHECK_EQ(got, i);
  }
  stop = true;
  st.join();
  HSMSG_CHECK_EQ(cli.stats().sent, N);
  HSMSG_CHECK_EQ(cli.stats().received, N);
  HSMSG_CHECK(cli.transport().is_connected());
}

HSMSG_TEST(wire_format_and_byte_by_byte_reassembly) {
  RawPeer rp;
  make_raw_peer(rp);
  TcpDuplex& d = *rp.duplex;

  // Two Ping frames, [len=16][type=1][seq], delivered one byte at a time.
  std::vector<std::byte> wire;
  for (std::uint64_t seq : {111ull, 222ull}) {
    std::byte f[16];
    const std::uint32_t len = 16, type = Ping::type_id;
    std::memcpy(f, &len, 4);
    std::memcpy(f + 4, &type, 4);
    std::memcpy(f + 8, &seq, 8);
    wire.insert(wire.end(), f, f + 16);
  }
  std::thread feeder([&] {
    for (std::byte b : wire) {
      write_raw(rp.fd, &b, 1);
      std::this_thread::sleep_for(100us);
    }
  });
  std::vector<std::uint64_t> seen;
  std::size_t empties = 0;
  const bool ok = spin_until([&] {
    auto rec = d.peek();
    if (rec.empty()) {
      ++empties;
      return false;
    }
    HSMSG_CHECK_EQ(rec.size(), 16u);
    std::uint32_t type;
    std::uint64_t seq;
    std::memcpy(&type, rec.data() + 4, 4);
    std::memcpy(&seq, rec.data() + 8, 8);
    HSMSG_CHECK_EQ(type, Ping::type_id);
    seen.push_back(seq);
    // peek is idempotent until release
    HSMSG_CHECK_EQ(d.peek().size(), 16u);
    d.release();
    return seen.size() == 2;
  });
  feeder.join();
  HSMSG_CHECK(ok);
  HSMSG_CHECK(empties > 0);  // partial frames yielded empty peeks
  HSMSG_CHECK_EQ(seen.size(), 2u);
  if (seen.size() == 2) {
    HSMSG_CHECK_EQ(seen[0], 111u);
    HSMSG_CHECK_EQ(seen[1], 222u);
  }

  // Outbound bytes are exactly [len][type][payload].
  std::byte* p = d.try_claim(16);
  HSMSG_CHECK(p != nullptr);
  const std::uint32_t type = Pong::type_id;
  const std::uint64_t seq = 333;
  std::memcpy(p + 4, &type, 4);
  std::memcpy(p + 8, &seq, 8);
  d.commit();
  std::byte out[16];
  HSMSG_CHECK(read_raw(rp.fd, out, 16));
  std::uint32_t l2, t2;
  std::uint64_t s2;
  std::memcpy(&l2, out, 4);
  std::memcpy(&t2, out + 4, 4);
  std::memcpy(&s2, out + 8, 8);
  HSMSG_CHECK_EQ(l2, 16u);
  HSMSG_CHECK_EQ(t2, Pong::type_id);
  HSMSG_CHECK_EQ(s2, 333u);
}

HSMSG_TEST(large_burst_with_slow_reader_delivered_in_order) {
  TcpOptions o;
  o.tx_capacity = 64 << 10;
  auto pr = make_pair_duplex(o);
  Endpoint<P, Side::Server, TcpDuplex> srv(std::move(pr.a));
  Endpoint<P, Side::Client, TcpDuplex> cli(std::move(pr.b));
  constexpr std::uint64_t N = 120000;  // 120k * 56 B = 6.7 MB >> socket buffers
  std::uint64_t next = 0;
  bool in_order = true;
  // Fixed kernel buffers (explicit sizes also disable loopback autotuning,
  // which on macOS can grow to 4 MB send + 4 MB receive and absorb the whole
  // burst) so 6.7 MB cannot fit in socket buffers + 64 KiB tx. Not too small:
  // a tiny receive window makes Linux loopback crawl. The reader does not
  // start until the sender has seen a full send (or finished), so the
  // backpressure path is exercised deterministically -- no sleep race.
  const int kSndBuf = 64 << 10, kRcvBuf = 256 << 10;
  HSMSG_CHECK(::setsockopt(cli.transport().fd(), SOL_SOCKET, SO_SNDBUF, &kSndBuf,
                           sizeof kSndBuf) == 0);
  HSMSG_CHECK(::setsockopt(srv.transport().fd(), SOL_SOCKET, SO_RCVBUF, &kRcvBuf,
                           sizeof kRcvBuf) == 0);
  std::atomic<bool> saw_full{false}, sender_done{false};
  std::thread reader([&] {
    (void)spin_until([&] {
      return saw_full.load(std::memory_order_acquire) ||
             sender_done.load(std::memory_order_acquire);
    }, 20s);
    const auto deadline = Clock::now() + 20s;
    while (next < N && Clock::now() < deadline) {
      srv.poll(overloaded{[](const Ping&) {}, [&](const Data& d) {
                            if (d.seq != next) in_order = false;
                            ++next;
                          }},
               256);
    }
  });
  const auto deadline = Clock::now() + 20s;
  for (std::uint64_t i = 0; i < N && Clock::now() < deadline; ++i) {
    while (!cli.send<Data>([&](Data& d) { d.seq = i; }) && Clock::now() < deadline) {
      saw_full.store(true, std::memory_order_release);
      std::this_thread::yield();
    }
  }
  sender_done.store(true, std::memory_order_release);
  while (cli.transport().pending_tx_bytes() > 0 && Clock::now() < deadline) {
    cli.transport().flush();
    std::this_thread::yield();
  }
  reader.join();
  HSMSG_CHECK_EQ(next, N);
  HSMSG_CHECK(in_order);
  HSMSG_CHECK(saw_full.load());
  HSMSG_CHECK(cli.stats().send_full > 0);  // backpressure path was exercised
  HSMSG_CHECK_EQ(cli.stats().sent, N);
}

HSMSG_TEST(try_claim_returns_nullptr_when_tx_buffer_full) {
  RawPeer rp;
  TcpOptions o;
  o.tx_capacity = 4096;
  o.max_frame = 1024;
  make_raw_peer(rp, o);  // raw peer never reads
  TcpDuplex& d = *rp.duplex;
  HSMSG_CHECK(d.try_claim(4) == nullptr);     // below header size
  HSMSG_CHECK(d.try_claim(1025) == nullptr);  // above max_frame
  std::size_t accepted = 0;
  bool hit_full = false;
  for (std::size_t i = 0; i < 5'000'000; ++i) {
    std::byte* p = d.try_claim(1024);
    if (!p) {
      hit_full = true;
      break;
    }
    const std::uint32_t type = 5;
    std::memcpy(p + 4, &type, 4);
    d.commit();
    ++accepted;
  }
  HSMSG_CHECK(hit_full);
  HSMSG_CHECK(accepted > 0);
  HSMSG_CHECK(d.pending_tx_bytes() > 4096 - 1024);
  HSMSG_CHECK(d.is_connected());
  // Draining the peer frees space again.
  std::vector<char> sink(1 << 16);
  const bool freed = spin_until([&] {
    while (::recv(rp.fd, sink.data(), sink.size(), MSG_DONTWAIT) > 0) {
    }
    return d.try_claim(1024) != nullptr;
  });
  HSMSG_CHECK(freed);
}

HSMSG_TEST(schema_mismatch_fails_handshake) {
  for (int variant = 0; variant < 2; ++variant) {
    TcpListener l("127.0.0.1", 0);
    const auto port = l.port();
    bool srv_threw = false, cli_threw = false;
    std::thread t([&] {
      try {
        auto d = l.accept(1, 1);
      } catch (const std::system_error&) {  // timeout/syscall: not a handshake mismatch
      } catch (const std::runtime_error&) {
        srv_threw = true;
      }
    });
    try {
      auto d = TcpDuplex::connect("127.0.0.1", port, variant == 0 ? 2 : 1, variant == 0 ? 1 : 2);
    } catch (const std::system_error&) {
    } catch (const std::runtime_error&) {
      cli_threw = true;
    }
    t.join();
    HSMSG_CHECK(cli_threw);
    HSMSG_CHECK(srv_threw);
  }
}

HSMSG_TEST(bad_magic_fails_handshake) {
  TcpListener l("127.0.0.1", 0);
  const auto port = l.port();
  bool threw = false;
  std::thread t([&] {
    try {
      auto d = l.accept(kSchema, kVer);
    } catch (const std::system_error&) {
    } catch (const std::runtime_error&) {
      threw = true;
    }
  });
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  sockaddr_in a{};
  a.sin_family = AF_INET;
  a.sin_port = htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
  HSMSG_CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) == 0);
  const Hello bad{0xDEADBEEFu, kSchema, kVer, 0};
  write_raw(fd, &bad, sizeof bad);
  t.join();
  ::close(fd);
  HSMSG_CHECK(threw);
}

HSMSG_TEST(invalid_options_throw_before_socket_work) {
  TcpOptions o;
  o.max_frame = 4;
  bool t1 = false, t2 = false, t3 = false;
  try { TcpDuplex::connect("127.0.0.1", 1, 1, 1, o); } catch (const std::invalid_argument&) { t1 = true; }
  try { TcpDuplex::listen_accept("127.0.0.1", 0, 1, 1, o); } catch (const std::invalid_argument&) { t2 = true; }
  TcpListener l("127.0.0.1", 0);
  TcpOptions o2;
  o2.tx_capacity = 100;
  try { l.accept(1, 1, o2); } catch (const std::invalid_argument&) { t3 = true; }
  HSMSG_CHECK(t1);
  HSMSG_CHECK(t2);
  HSMSG_CHECK(t3);
}

HSMSG_TEST(header_only_frame_len_8_accepted) {
  RawPeer rp;
  make_raw_peer(rp);
  std::byte f[8] = {};
  const std::uint32_t len = 8, type = 4;
  std::memcpy(f, &len, 4);
  std::memcpy(f + 4, &type, 4);
  write_raw(rp.fd, f, 8);
  std::span<const std::byte> rec;
  HSMSG_CHECK(spin_until([&] { return !(rec = rp.duplex->peek()).empty(); }));
  HSMSG_CHECK_EQ(rec.size(), 8u);
  HSMSG_CHECK(!rp.duplex->is_broken());
  rp.duplex->release();
}

HSMSG_TEST(wait_readable_does_not_spin_on_partial_frame) {
  RawPeer rp;
  make_raw_peer(rp);
  TcpDuplex& d = *rp.duplex;
  std::byte f[16] = {};
  const std::uint32_t len = 16, type = 1;
  std::memcpy(f, &len, 4);
  std::memcpy(f + 4, &type, 4);
  write_raw(rp.fd, f, 10);  // partial: 10 of 16 bytes
  HSMSG_CHECK(d.wait_readable(2s));  // the 10 bytes are readable once
  HSMSG_CHECK(d.peek().empty());     // ... consumed into the rx buffer, frame incomplete
  const auto t0 = Clock::now();
  HSMSG_CHECK(!d.wait_readable(50ms));
  HSMSG_CHECK(Clock::now() - t0 >= 40ms);
  write_raw(rp.fd, f + 10, 6);
  HSMSG_CHECK(d.wait_readable(2s));
  HSMSG_CHECK(spin_until([&] { return !d.peek().empty(); }));
  d.release();
  // two frames in one read: second is already buffered after release
  std::byte two[32];
  std::memcpy(two, f, 16);
  std::memcpy(two + 16, f, 16);
  write_raw(rp.fd, two, 32);
  HSMSG_CHECK(spin_until([&] { return !d.peek().empty(); }));
  d.release();
  HSMSG_CHECK(d.wait_readable(0ns));  // buffered complete frame: immediate
  HSMSG_CHECK(!d.peek().empty());
}

HSMSG_TEST(peek_flushes_tx_while_frame_held) {
  auto pr = make_pair_duplex();
  std::byte f[8] = {};
  const std::uint32_t len = 8, type = 2;
  std::memcpy(f, &len, 4);
  std::memcpy(f + 4, &type, 4);
  std::byte* p = pr.b.try_claim(8);
  HSMSG_CHECK(p != nullptr);
  std::memcpy(p + 4, &type, 4);
  pr.b.commit();
  HSMSG_CHECK(spin_until([&] { return !pr.a.peek().empty(); }));  // a holds a frame
  HSMSG_CHECK(!pr.a.peek().empty());                              // early-return path
  HSMSG_CHECK_EQ(pr.a.pending_tx_bytes(), 0u);
}

HSMSG_TEST(connect_refused_and_accept_timeout_throw_system_error) {
  std::uint16_t dead;
  {
    TcpListener l("127.0.0.1", 0);
    dead = l.port();
  }
  bool threw = false;
  try {
    TcpDuplex::connect("127.0.0.1", dead, 1, 1);
  } catch (const std::system_error&) {
    threw = true;
  }
  HSMSG_CHECK(threw);
  threw = false;
  TcpListener l("127.0.0.1", 0);
  TcpOptions o;
  o.timeout = 50ms;
  try {
    l.accept(1, 1, o);
  } catch (const std::system_error& e) {
    threw = e.code() == std::errc::timed_out;
  }
  HSMSG_CHECK(threw);
}

HSMSG_TEST(peer_close_marks_disconnected) {
  auto pr = make_pair_duplex();
  HSMSG_CHECK(pr.a.is_connected());
  HSMSG_CHECK(pr.b.is_connected());
  { TcpDuplex gone = std::move(pr.b); }  // destructor closes
  HSMSG_CHECK(spin_until([&] { return !pr.a.is_connected(); }));
  HSMSG_CHECK(pr.a.peek().empty());
  HSMSG_CHECK(pr.a.try_claim(16) == nullptr);
  HSMSG_CHECK(!pr.b.is_connected());  // moved-from is safe
}

HSMSG_TEST(buffered_frames_still_delivered_after_peer_close) {
  RawPeer rp;
  make_raw_peer(rp);
  std::byte f[16] = {};
  const std::uint32_t len = 16, type = 1;
  std::memcpy(f, &len, 4);
  std::memcpy(f + 4, &type, 4);
  write_raw(rp.fd, f, 16);
  ::close(rp.fd);
  rp.fd = -1;
  std::span<const std::byte> rec;
  HSMSG_CHECK(spin_until([&] { return !(rec = rp.duplex->peek()).empty(); }));
  HSMSG_CHECK_EQ(rec.size(), 16u);
  rp.duplex->release();
  HSMSG_CHECK(spin_until([&] {
    rp.duplex->peek();
    return !rp.duplex->is_connected();
  }));
}

HSMSG_TEST(invalid_length_breaks_connection) {
  for (std::uint32_t bad : {0u, 4u, 7u, 65537u, 0xFFFFFFFFu}) {
    RawPeer rp;
    make_raw_peer(rp);
    std::byte f[16] = {};
    std::memcpy(f, &bad, 4);
    write_raw(rp.fd, f, 16);
    bool got_frame = false;
    const bool broken = spin_until([&] {
      if (!rp.duplex->peek().empty()) got_frame = true;
      return rp.duplex->is_broken();
    });
    HSMSG_CHECK(broken);
    HSMSG_CHECK(!got_frame);
    HSMSG_CHECK(!rp.duplex->is_connected());
    HSMSG_CHECK(rp.duplex->peek().empty());
    HSMSG_CHECK(rp.duplex->try_claim(16) == nullptr);
  }
}

HSMSG_TEST(max_frame_exactly_accepted) {
  RawPeer rp;
  TcpOptions o;
  o.max_frame = 256;
  make_raw_peer(rp, o);
  std::vector<std::byte> f(256);
  const std::uint32_t len = 256, type = 9;
  std::memcpy(f.data(), &len, 4);
  std::memcpy(f.data() + 4, &type, 4);
  write_raw(rp.fd, f.data(), f.size());
  std::span<const std::byte> rec;
  HSMSG_CHECK(spin_until([&] { return !(rec = rp.duplex->peek()).empty(); }));
  HSMSG_CHECK_EQ(rec.size(), 256u);
  HSMSG_CHECK(!rp.duplex->is_broken());
}

HSMSG_TEST(wait_readable_and_move) {
  auto pr = make_pair_duplex();
  TcpDuplex a = std::move(pr.a);
  TcpDuplex b = std::move(pr.b);
  HSMSG_CHECK(!a.wait_readable(10ms));
  std::byte* p = b.try_claim(16);
  HSMSG_CHECK(p != nullptr);
  const std::uint32_t t = 1;
  std::memcpy(p + 4, &t, 4);
  b.commit();
  HSMSG_CHECK(a.wait_readable(2s));
  HSMSG_CHECK(spin_until([&] { return !a.peek().empty(); }));
  a.release();
  a = std::move(b);  // move-assign closes a's old fd; b is now safe-but-dead
  HSMSG_CHECK(!b.is_connected());
  HSMSG_CHECK(b.peek().empty());
  HSMSG_CHECK(b.try_claim(16) == nullptr);
  HSMSG_CHECK(!b.wait_readable(1ms));
}

HSMSG_TEST(poller_basic) {
  int fds[2];
  HSMSG_CHECK(::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  Poller po;
  po.add(fds[0]);
  int ready[4];
  HSMSG_CHECK_EQ(po.wait(10ms, ready), 0u);  // timeout
  HSMSG_CHECK_EQ(::write(fds[1], "x", 1), 1);
  HSMSG_CHECK_EQ(po.wait(2s, ready), 1u);
  HSMSG_CHECK_EQ(ready[0], fds[0]);
  // level-triggered: still readable until drained
  HSMSG_CHECK_EQ(po.wait(0ns, ready), 1u);
  char c;
  HSMSG_CHECK_EQ(::read(fds[0], &c, 1), 1);
  HSMSG_CHECK_EQ(po.wait(10ms, ready), 0u);
  // remove stops events
  HSMSG_CHECK_EQ(::write(fds[1], "y", 1), 1);
  po.remove(fds[0]);
  HSMSG_CHECK_EQ(po.wait(10ms, ready), 0u);
  po.remove(fds[0]);  // double remove is a no-op
  // peer close is readable (EOF)
  po.add(fds[0]);
  HSMSG_CHECK_EQ(::read(fds[0], &c, 1), 1);  // drain the byte written above
  ::close(fds[1]);
  HSMSG_CHECK_EQ(po.wait(2s, ready), 1u);
  ::close(fds[0]);
}

HSMSG_TEST(poller_two_fds_and_move) {
  int a[2], b[2];
  HSMSG_CHECK(::pipe(a) == 0);
  HSMSG_CHECK(::pipe(b) == 0);
  Poller p1;
  p1.add(a[0]);
  p1.add(b[0]);
  Poller p2 = std::move(p1);
  HSMSG_CHECK_EQ(::write(a[1], "1", 1), 1);
  HSMSG_CHECK_EQ(::write(b[1], "2", 1), 1);
  int ready[8];
  HSMSG_CHECK_EQ(p2.wait(2s, ready), 2u);
  HSMSG_CHECK((ready[0] == a[0] && ready[1] == b[0]) || (ready[0] == b[0] && ready[1] == a[0]));
  int one[1];
  HSMSG_CHECK_EQ(p2.wait(2s, one), 1u);  // bounded by output span
  for (int fd : {a[0], a[1], b[0], b[1]}) ::close(fd);
}

// ---- send failure accounting (Bugbot: silent frame loss) -------------------

HSMSG_TEST(commit_reports_failure_after_peer_reset) {
  auto pr = make_pair_duplex();
  { TcpDuplex dead = std::move(pr.a); }  // peer closes its socket
  const auto deadline = Clock::now() + 5s;
  bool failed = false;
  while (Clock::now() < deadline) {
    std::byte* p = pr.b.try_claim(1024);
    if (p == nullptr) break;
    const std::uint32_t type = 1;
    std::memcpy(p + 4, &type, 4);
    if (!pr.b.commit()) {
      failed = true;
      break;
    }
    std::this_thread::yield();
  }
  HSMSG_CHECK(failed);
  HSMSG_CHECK(!pr.b.is_connected());
  HSMSG_CHECK(pr.b.tx_lost_bytes() > 0);
  HSMSG_CHECK(pr.b.try_claim(64) == nullptr);
}

HSMSG_TEST(endpoint_send_reports_failure_after_peer_reset) {
  auto pr = make_pair_duplex();
  { TcpDuplex dead = std::move(pr.a); }
  Endpoint<P, Side::Client, TcpDuplex> ep(std::move(pr.b));
  const auto deadline = Clock::now() + 5s;
  std::uint64_t ok = 0;
  bool failed = false;
  while (Clock::now() < deadline) {
    if (!ep.send<Data>([](Data& d) { d.seq = 1; })) {
      failed = true;
      break;
    }
    ++ok;
    std::this_thread::yield();
  }
  HSMSG_CHECK(failed);
  HSMSG_CHECK_EQ(ep.stats().send_failed, 1u);
  HSMSG_CHECK_EQ(ep.stats().sent, ok);
  HSMSG_CHECK_EQ(ep.stats().send_full, 0u);
  HSMSG_CHECK(!ep.transport().is_connected());
  HSMSG_CHECK(ep.transport().tx_lost_bytes() > 0);
}

HSMSG_TEST_MAIN()
