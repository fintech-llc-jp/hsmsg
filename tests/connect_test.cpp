#include <unistd.h>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <variant>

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

HSMSG_TEST_MAIN()
