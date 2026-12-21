#include <unistd.h>

#include <cstring>
#include <string>

#include "hsmsg/endpoint.hpp"
#include "hsmsg/overloaded.hpp"
#include "hsmsg/protocol.hpp"
#include "hsmsg/shm/shm_duplex.hpp"
#include "hsmsg_test.hpp"
#include "test_messages.hpp"

using namespace hsmsg;
using namespace testmsg;
using hsmsg::shm::ShmDuplex;
using hsmsg::shm::ShmSegment;

namespace {

using P = Protocol<TypeList<Ping, Data>, TypeList<Pong>>;

static_assert(P::can_send<Side::Client, Ping>);
static_assert(P::can_send<Side::Client, Data>);
static_assert(!P::can_send<Side::Client, Pong>);
static_assert(P::can_send<Side::Server, Pong>);
static_assert(!P::can_send<Side::Server, Ping>);
static_assert(DuplexTransport<ShmDuplex>);

struct ServerHandlerFull {
  void operator()(const Ping&) {}
  void operator()(const Data&) {}
};
struct IncompleteHandler {
  void operator()(const Ping&) {}
};
static_assert(P::handles_all<Side::Server, ServerHandlerFull>);
static_assert(!P::handles_all<Side::Server, IncompleteHandler>);
static_assert(P::handles_all<Side::Client, decltype(overloaded{[](const Pong&) {}})>);

template <class Ep, class H>
concept CanPoll = requires(Ep ep, H h) { ep.poll(h); };
template <class Ep, class Msg>
concept CanSend = requires(Ep ep) { ep.template send<Msg>([](Msg&) {}); };

using Cli = Endpoint<P, Side::Client, ShmDuplex>;
using Srv = Endpoint<P, Side::Server, ShmDuplex>;
static_assert(CanPoll<Srv, ServerHandlerFull>);
static_assert(!CanPoll<Srv, IncompleteHandler>);  // missing Data handler
static_assert(CanSend<Cli, Ping>);
static_assert(!CanSend<Cli, Pong>);
static_assert(!CanSend<Srv, Ping>);

std::string unique_name() {
  static int n = 0;
  return "/hsm" + std::to_string(::getpid()) + "_" + std::to_string(n++);
}
struct NameGuard {
  std::string name = unique_name();
  ~NameGuard() { ShmSegment::unlink(name); }
};

constexpr std::uint32_t kSchema = 0x55, kVer = 1;

struct Pair {
  NameGuard g;
  Srv srv;
  Cli cli;
  Pair()
      : srv(ShmDuplex::create(g.name, kSchema, kVer, 4096)),
        cli(ShmDuplex::attach(g.name, kSchema, kVer)) {}
};

}  // namespace

HSMSG_TEST(ping_pong_roundtrip) {
  Pair p;
  HSMSG_CHECK(p.cli.send<Ping>([](Ping& m) { m.seq = 42; }));
  std::uint64_t got = 0;
  bool replied = false;
  auto n = p.srv.poll(overloaded{
      [&](const Ping& m) {
        got = m.seq;
        replied = p.srv.send<Pong>([&](Pong& r) { r.seq = m.seq + 1; });
      },
      [](const Data&) {}});
  HSMSG_CHECK_EQ(n, 1u);
  HSMSG_CHECK_EQ(got, 42u);
  HSMSG_CHECK(replied);
  std::uint64_t pong = 0;
  HSMSG_CHECK_EQ(p.cli.poll(overloaded{[&](const Pong& m) { pong = m.seq; }}), 1u);
  HSMSG_CHECK_EQ(pong, 43u);
  HSMSG_CHECK_EQ(p.cli.stats().sent, 1u);
  HSMSG_CHECK_EQ(p.srv.stats().received, 1u);
  HSMSG_CHECK_EQ(p.srv.poll(ServerHandlerFull{}), 0u);
}

HSMSG_TEST(send_zero_initialises_before_fill) {
  Pair p;
  HSMSG_CHECK(p.cli.send<Data>([](Data& d) { d.seq = 7; }));
  bool ok = false;
  p.srv.poll(overloaded{[](const Ping&) {}, [&](const Data& d) {
                          ok = d.seq == 7;
                          for (char c : d.pad) ok = ok && c == 0;
                        }});
  HSMSG_CHECK(ok);
}

HSMSG_TEST(poll_respects_max) {
  Pair p;
  for (int i = 0; i < 5; ++i) HSMSG_CHECK(p.cli.send<Ping>([&](Ping& m) { m.seq = i; }));
  int cnt = 0;
  auto h = overloaded{[&](const Ping&) { ++cnt; }, [](const Data&) {}};
  HSMSG_CHECK_EQ(p.srv.poll(h, 2), 2u);
  HSMSG_CHECK_EQ(p.srv.poll(h), 3u);
  HSMSG_CHECK_EQ(cnt, 5);
}

HSMSG_TEST(send_full_returns_false) {
  NameGuard g;
  auto srv = Srv(ShmDuplex::create(g.name, kSchema, kVer, 64, shm::FullPolicy::Fail));
  auto cli = Cli(ShmDuplex::attach(g.name, kSchema, kVer, std::chrono::seconds(1),
                                   shm::FullPolicy::Fail));
  int ok = 0;
  while (cli.send<Ping>([](Ping&) {})) ++ok;
  HSMSG_CHECK(ok > 0);
  HSMSG_CHECK_EQ(cli.stats().send_full, 1u);
  HSMSG_CHECK_EQ(cli.stats().sent, ok);
}

// Inject raw records through the transport (bypassing type checks).
static void inject(Cli& c, std::uint32_t type, std::size_t total) {
  std::byte* p = c.transport().try_claim(total);
  HSMSG_CHECK(p != nullptr);
  std::memcpy(p + 4, &type, 4);
  for (std::size_t i = 8; i < total; ++i) p[i] = std::byte{0xAB};
  c.transport().commit();
}

HSMSG_TEST(unknown_type_counted_without_handler) {
  Pair p;
  inject(p.cli, Rogue::type_id, 16);
  HSMSG_CHECK_EQ(p.srv.poll(ServerHandlerFull{}), 1u);
  HSMSG_CHECK_EQ(p.srv.stats().unknown, 1u);
  HSMSG_CHECK_EQ(p.srv.stats().received, 0u);
}

HSMSG_TEST(unknown_type_and_short_record_go_to_handler) {
  Pair p;
  inject(p.cli, Rogue::type_id, 24);
  inject(p.cli, Data::type_id, 16);  // short: Data needs 8+48
  std::uint32_t t0 = 0, t1 = 0;
  std::size_t l0 = 0, l1 = 0;
  int k = 0;
  auto n = p.srv.poll(overloaded{[](const Ping&) {}, [](const Data&) { HSMSG_CHECK(false); },
                                 [&](const UnknownMessage& u) {
                                   (k++ == 0 ? t0 : t1) = u.type;
                                   (k == 1 ? l0 : l1) = u.payload.size();
                                 }});
  HSMSG_CHECK_EQ(n, 2u);
  HSMSG_CHECK_EQ(t0, Rogue::type_id);
  HSMSG_CHECK_EQ(l0, 16u);
  HSMSG_CHECK_EQ(t1, Data::type_id);
  HSMSG_CHECK_EQ(l1, 8u);  // never beyond the record's length
  HSMSG_CHECK_EQ(p.srv.stats().unknown, 0u);
}

HSMSG_TEST(short_known_record_counted_not_dispatched) {
  Pair p;
  inject(p.cli, Ping::type_id, 8);  // header only
  bool called = false;
  p.srv.poll(overloaded{[&](const Ping&) { called = true; }, [](const Data&) {}});
  HSMSG_CHECK(!called);
  HSMSG_CHECK_EQ(p.srv.stats().unknown, 1u);
}

HSMSG_TEST(shm_send_success_has_no_send_failed) {
  Pair p;
  HSMSG_CHECK(p.cli.send<Ping>([](Ping&) {}));
  HSMSG_CHECK_EQ(p.cli.stats().sent, 1u);
  HSMSG_CHECK_EQ(p.cli.stats().send_failed, 0u);
}

HSMSG_TEST_MAIN()
