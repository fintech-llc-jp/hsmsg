#include <unistd.h>

#include <atomic>
#include <chrono>
#include <string>
#include <system_error>
#include <thread>
#include <variant>
#include <vector>

#include "hsmsg/connect.hpp"
#include "hsmsg/endpoint.hpp"
#include "hsmsg/overloaded.hpp"
#include "hsmsg/worker.hpp"
#include "hsmsg_test.hpp"
#include "test_messages.hpp"

using namespace hsmsg;
using namespace testmsg;
using Scheme = ParsedUri::Scheme;

namespace {

using P = Protocol<TypeList<Ping>, TypeList<Pong>>;
constexpr std::uint32_t kSchema = 0x77, kVer = 1;

template <class F>
bool throws_invalid(F&& f) {
  try {
    f();
  } catch (const std::invalid_argument&) {
    return true;
  } catch (...) {
  }
  return false;
}

bool bad(std::string_view u) {
  return throws_invalid([&] { (void)parse_uri(u); });
}

// pid-unique, <= 31 chars including '/'.
std::string seg_name(const char* tag) {
  return std::string(tag) + std::to_string(::getpid());
}

void cleanup(const std::string& name) { shm::ShmSegment::unlink("/" + name); }

// Client: send Ping{seq}, wait for Pong{seq+1}. Visits once, then runs a
// transport-specialised loop.
bool client_roundtrip(AnyTransport any, std::uint64_t seq) {
  return std::visit(
      [&](auto& t) {
        Endpoint<P, Side::Client, std::decay_t<decltype(t)>> ep(std::move(t));
        if (!ep.template send<Ping>([&](Ping& m) { m.seq = seq; })) return false;
        std::uint64_t got = 0;
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (got == 0 && std::chrono::steady_clock::now() < end)
          ep.poll(overloaded{[&](const Pong& m) { got = m.seq; }});
        return got == seq + 1;
      },
      any);
}

bool server_roundtrip(AnyTransport any) {
  return std::visit(
      [&](auto& t) {
        Endpoint<P, Side::Server, std::decay_t<decltype(t)>> ep(std::move(t));
        bool done = false;
        const auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!done && std::chrono::steady_clock::now() < end)
          ep.poll(overloaded{[&](const Ping& m) {
            while (!ep.template send<Pong>([&](Pong& r) { r.seq = m.seq + 1; })) {}
            done = true;
          }});
        // Give TCP a chance to flush the reply.
        if constexpr (requires { ep.transport().flush(); }) {
          const auto fe = std::chrono::steady_clock::now() + std::chrono::seconds(2);
          while (ep.transport().pending_tx_bytes() != 0 &&
                 std::chrono::steady_clock::now() < fe)
            ep.transport().flush();
        }
        return done;
      },
      any);
}

// Joins on destruction so a failing step cannot reach std::terminate.
struct JoinGuard {
  std::thread& t;
  ~JoinGuard() {
    if (t.joinable()) t.join();
  }
};

}  // namespace

HSMSG_TEST(parse_shm_defaults) {
  const auto p = parse_uri("shm://orders");
  HSMSG_CHECK(p.scheme == Scheme::Shm);
  HSMSG_CHECK(p.name == "/orders");
  HSMSG_CHECK_EQ(p.ring_bytes, default_ring_bytes);
}

HSMSG_TEST(parse_shm_ring_sizes) {
  HSMSG_CHECK_EQ(parse_uri("shm://orders?ring=4MiB").ring_bytes, 4194304u);
  HSMSG_CHECK_EQ(parse_uri("shm://o?ring=64KiB").ring_bytes, 65536u);
  HSMSG_CHECK_EQ(parse_uri("shm://o?ring=1GiB").ring_bytes, 1073741824u);
  HSMSG_CHECK_EQ(parse_uri("shm://o?ring=4096").ring_bytes, 4096u);
}

HSMSG_TEST(parse_tcp) {
  const auto p = parse_uri("tcp://10.0.0.2:9000");
  HSMSG_CHECK(p.scheme == Scheme::Tcp);
  HSMSG_CHECK(p.name == "10.0.0.2");
  HSMSG_CHECK_EQ(p.port, 9000u);
  HSMSG_CHECK_EQ(parse_uri("tcp://localhost:65535").port, 65535u);
}

HSMSG_TEST(parse_rejects_bad_uris) {
  HSMSG_CHECK(bad(""));
  HSMSG_CHECK(bad("http://x:80"));
  HSMSG_CHECK(bad("shm:/x"));
  HSMSG_CHECK(bad("tcp://10.0.0.2"));       // missing port
  HSMSG_CHECK(bad("tcp://10.0.0.2:"));      // empty port
  HSMSG_CHECK(bad("tcp://10.0.0.2:65536")); // out of range
  HSMSG_CHECK(bad("tcp://10.0.0.2:0"));
  HSMSG_CHECK(bad("tcp://10.0.0.2:12x"));
  HSMSG_CHECK(bad("tcp://10.0.0.2:-1"));
  HSMSG_CHECK(bad("tcp://:9000"));          // empty host
  HSMSG_CHECK(bad("tcp://[::1]:9000"));     // IPv6 literal
  HSMSG_CHECK(bad("tcp://h:9000?ring=4MiB"));
  HSMSG_CHECK(bad("shm://"));               // empty name
  HSMSG_CHECK(bad("shm://?ring=4MiB"));
  HSMSG_CHECK(bad("shm://a/b"));
  HSMSG_CHECK(bad("shm://o?foo=1"));        // unknown key
  HSMSG_CHECK(bad("shm://o?ring"));
  HSMSG_CHECK(bad("shm://o?ring=4MiB&ring=4MiB"));
  HSMSG_CHECK(bad("shm://o?ring=1000"));    // not power of two
  HSMSG_CHECK(bad("shm://o?ring=3KiB"));
  HSMSG_CHECK(bad("shm://o?ring=0"));
  HSMSG_CHECK(bad("shm://o?ring="));
  HSMSG_CHECK(bad("shm://o?ring=4MB"));     // decimal suffix not accepted
  HSMSG_CHECK(bad("shm://o?ring=4mib"));
  HSMSG_CHECK(bad("shm://o?ring=MiB"));
  HSMSG_CHECK(bad("shm://o?ring=99999999999999999999GiB"));
  HSMSG_CHECK(bad("shm://o?ring=25769803776GiB"));  // 3*2^33 GiB wrapped to 2^63
  HSMSG_CHECK(bad("shm://o?ring=17592186044416MiB"));  // 2^44 MiB, above cap
}

HSMSG_TEST(open_rejects_bad_uri_and_bad_ring) {
  HSMSG_CHECK(throws_invalid([] { open("ftp://x", Side::Client, kSchema, kVer); }));
  // Parses fine (power of two) but below the ring minimum: ShmDuplex rejects.
  HSMSG_CHECK(throws_invalid(
      [] { open("shm://hsmsg_small?ring=32", Side::Server, kSchema, kVer); }));
}

HSMSG_TEST(open_shm_pair_ping_pong) {
  const std::string name = seg_name("hsc");
  cleanup(name);
  const std::string uri = "shm://" + name + "?ring=64KiB";
  bool srv_ok = false;
  std::thread srv([&] {
    try {
      srv_ok = server_roundtrip(open(uri, Side::Server, kSchema, kVer));
    } catch (...) {
    }
  });
  JoinGuard jg{srv};
  // Client attach waits (bounded) for the segment to appear.
  const bool cli_ok = client_roundtrip(open(uri, Side::Client, kSchema, kVer), 10);
  srv.join();
  HSMSG_CHECK(cli_ok);
  HSMSG_CHECK(srv_ok);
  cleanup(name);
}

HSMSG_TEST(open_shm_alternative_is_shm) {
  const std::string name = seg_name("hsd");
  cleanup(name);
  AnyTransport s = open("shm://" + name + "?ring=4096", Side::Server, kSchema, kVer);
  HSMSG_CHECK(std::holds_alternative<shm::ShmDuplex>(s));
  cleanup(name);
}

HSMSG_TEST(open_tcp_pair_ping_pong) {
  tcp::TcpListener lis("127.0.0.1", 0);
  const std::string uri = "tcp://127.0.0.1:" + std::to_string(lis.port());
  bool srv_ok = false;
  std::thread srv([&] {
    try {
      srv_ok = server_roundtrip(AnyTransport(lis.accept(kSchema, kVer)));
    } catch (...) {
    }
  });
  JoinGuard jg{srv};
  AnyTransport c = open(uri, Side::Client, kSchema, kVer);
  HSMSG_CHECK(std::holds_alternative<tcp::TcpDuplex>(c));
  const bool cli_ok = client_roundtrip(std::move(c), 20);
  srv.join();
  HSMSG_CHECK(cli_ok);
  HSMSG_CHECK(srv_ok);
}

HSMSG_TEST(open_options_defaults) {
  const OpenOptions o;
  HSMSG_CHECK(o.timeout == std::chrono::seconds(30));
  HSMSG_CHECK(o.policy == shm::FullPolicy::Block);
  HSMSG_CHECK(o.shm.drop_wait == std::chrono::nanoseconds(0));
}

HSMSG_TEST(open_shm_passes_policy_and_shm_options) {
  const std::string name = seg_name("hse");
  cleanup(name);
  const std::string uri = "shm://" + name + "?ring=4096";
  OpenOptions o;
  o.policy = shm::FullPolicy::Fail;
  o.shm.drop_wait = std::chrono::milliseconds(3);
  o.shm.block_timeout = std::chrono::milliseconds(4);
  AnyTransport s = open(uri, Side::Server, kSchema, kVer, o);
  o.policy = shm::FullPolicy::DropOldest;
  AnyTransport c = open(uri, Side::Client, kSchema, kVer, o);
  auto* ss = std::get_if<shm::ShmDuplex>(&s);
  auto* cs = std::get_if<shm::ShmDuplex>(&c);
  HSMSG_CHECK(ss && cs);
  if (ss && cs) {
    HSMSG_CHECK(ss->full_policy() == shm::FullPolicy::Fail);
    HSMSG_CHECK(cs->full_policy() == shm::FullPolicy::DropOldest);
    HSMSG_CHECK(ss->options().drop_wait == std::chrono::milliseconds(3));
    HSMSG_CHECK(cs->options().block_timeout == std::chrono::milliseconds(4));
  }
  // Default open() keeps the old behaviour (Block).
  const std::string name2 = seg_name("hsf");
  cleanup(name2);
  AnyTransport d = open("shm://" + name2 + "?ring=4096", Side::Server, kSchema, kVer);
  HSMSG_CHECK(std::get<shm::ShmDuplex>(d).full_policy() == shm::FullPolicy::Block);
  cleanup(name);
  cleanup(name2);
}

HSMSG_TEST(open_shm_client_timeout_is_passed_through) {
  const std::string name = seg_name("hsg");
  cleanup(name);
  OpenOptions o;
  o.timeout = std::chrono::milliseconds(20);
  const auto t0 = std::chrono::steady_clock::now();
  bool threw = false;
  try {
    (void)open("shm://" + name, Side::Client, kSchema, kVer, o);
  } catch (const std::exception&) {
    threw = true;
  }
  const auto el = std::chrono::steady_clock::now() - t0;
  HSMSG_CHECK(threw);
  HSMSG_CHECK(el >= std::chrono::milliseconds(20));
  HSMSG_CHECK(el < std::chrono::milliseconds(900));  // old fixed bound was 1 s
}

HSMSG_TEST(open_tcp_timeout_is_passed_through) {
  // A port with no listener: find one by binding an ephemeral port, then close it.
  std::uint16_t port = 0;
  {
    tcp::TcpListener lis("127.0.0.1", 0);
    port = lis.port();
  }
  const std::string uri = "tcp://127.0.0.1:" + std::to_string(port);
  OpenOptions o;
  o.timeout = std::chrono::milliseconds(50);
  // Client to a closed port: fails (refused) well within the timeout.
  auto t0 = std::chrono::steady_clock::now();
  bool threw = false;
  try {
    (void)open(uri, Side::Client, kSchema, kVer, o);
  } catch (const std::exception&) {
    threw = true;
  }
  HSMSG_CHECK(threw);
  HSMSG_CHECK(std::chrono::steady_clock::now() - t0 < std::chrono::seconds(1));
  // Server with nobody connecting: gives up after ~timeout (old fixed 2 s).
  t0 = std::chrono::steady_clock::now();
  threw = false;
  try {
    (void)open(uri, Side::Server, kSchema, kVer, o);
  } catch (const std::system_error&) {
    threw = true;
  }
  const auto el = std::chrono::steady_clock::now() - t0;
  HSMSG_CHECK(threw);
  HSMSG_CHECK(el >= std::chrono::milliseconds(50));
  HSMSG_CHECK(el < std::chrono::milliseconds(1500));
}

HSMSG_TEST(open_tcp_pair_with_options) {
  tcp::TcpListener lis("127.0.0.1", 0);
  const std::string uri = "tcp://127.0.0.1:" + std::to_string(lis.port());
  bool srv_ok = false;
  std::thread srv([&] {
    try {
      srv_ok = server_roundtrip(AnyTransport(lis.accept(kSchema, kVer)));
    } catch (...) {
    }
  });
  JoinGuard jg{srv};
  OpenOptions o;
  o.timeout = std::chrono::seconds(5);
  o.tcp.tx_capacity = 8192;
  o.tcp.max_frame = 1024;
  AnyTransport c = open(uri, Side::Client, kSchema, kVer, o);
  auto& t = std::get<tcp::TcpDuplex>(c);
  HSMSG_CHECK(t.try_claim(1025) == nullptr);  // o.tcp.max_frame applied
  HSMSG_CHECK(t.try_claim(1024) != nullptr);  // (claim abandoned, not committed)
  const bool cli_ok = client_roundtrip(std::move(c), 30);
  srv.join();
  HSMSG_CHECK(cli_ok);
  HSMSG_CHECK(srv_ok);
}

HSMSG_TEST(worker_runs_loop_and_stops) {
  std::atomic<bool> started{false};
  std::atomic<int> spins{0};
  Worker w(platform::ThreadConfig{.cpu = 2, .name = "rx"}, [&](const Worker& self) {
    started = true;
    while (!self.stop_requested()) ++spins;
  });
  while (!started) std::this_thread::yield();
  {
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (spins == 0 && std::chrono::steady_clock::now() < dl) std::this_thread::yield();
  }
  HSMSG_CHECK(!w.stop_requested());
  w.stop();
  HSMSG_CHECK(w.stop_requested());
  HSMSG_CHECK(!w.failed());
  HSMSG_CHECK(spins > 0);
  (void)w.pinned();  // false on macOS; just must be readable
}

HSMSG_TEST(worker_void_loop_polls_itself_by_reference) {
  std::atomic<int> spins{0};
  Worker* wp = nullptr;
  std::atomic<bool> go{false};
  Worker w({}, [&] {
    while (!go) std::this_thread::yield();
    while (!wp->stop_requested()) ++spins;
  });
  wp = &w;
  go = true;
  {
    const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (spins == 0 && std::chrono::steady_clock::now() < dl) std::this_thread::yield();
  }
  w.stop();
  HSMSG_CHECK(w.stop_requested());
}

HSMSG_TEST(worker_destructor_stops_loop) {
  std::atomic<bool> exited{false};
  {
    Worker w({}, [&](const Worker& self) {
      while (!self.stop_requested()) std::this_thread::yield();
      exited = true;
    });
  }
  HSMSG_CHECK(exited);
}

HSMSG_TEST(worker_stop_twice_and_after_finish) {
  std::atomic<int> ran{0};
  Worker w({}, [&] { ++ran; });  // returns immediately
  while (ran == 0) std::this_thread::yield();
  w.stop();
  w.stop();
  HSMSG_CHECK_EQ(ran.load(), 1);
}

HSMSG_TEST(worker_loop_exception_is_contained) {
  Worker w({}, [] { throw std::runtime_error("boom"); });
  w.stop();
  HSMSG_CHECK(w.failed());
}

HSMSG_TEST(worker_stop_from_own_thread_then_destroy) {
  std::atomic<bool> exited{false};
  {
    Worker w({}, [&](const Worker& self) {
      const_cast<Worker&>(self).stop();  // self-stop: must not join itself
      while (!self.stop_requested()) {}
      exited = true;
    });
  }  // ~Worker on the main thread joins the (still joinable) thread
  HSMSG_CHECK(exited);
}

HSMSG_TEST(worker_destroyed_from_own_thread_does_not_terminate) {
  std::atomic<Worker*> wp{nullptr};
  std::atomic<bool> deleted{false};
  auto* w = new Worker({}, [&] {
    Worker* self = nullptr;
    while (!(self = wp.load())) std::this_thread::yield();
    delete self;  // ~Worker on its own thread: detaches instead of terminate
    deleted = true;
  });
  wp = w;
  const auto dl = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!deleted && std::chrono::steady_clock::now() < dl) std::this_thread::yield();
  HSMSG_CHECK(deleted);
  // Let the detached thread finish before the test's locals go away.
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
}

// stop() is thread-safe: concurrent callers must not join the same thread twice.
HSMSG_TEST(worker_concurrent_stop_is_safe) {
  constexpr int kThreads = 4;
  for (int iter = 0; iter < 200; ++iter) {
    Worker w({}, [](const Worker& self) {
      while (!self.stop_requested()) std::this_thread::yield();
    });
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> ts;
    for (int i = 0; i < kThreads; ++i) {
      ts.emplace_back([&] {
        ready.fetch_add(1);
        while (!go.load()) std::this_thread::yield();
        w.stop();
      });
    }
    while (ready.load() < kThreads) std::this_thread::yield();
    go.store(true);
    for (auto& t : ts) t.join();
    HSMSG_CHECK(w.stop_requested());
  }  // ~Worker after the concurrent stops
}

HSMSG_TEST_MAIN()
