#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "hsmsg/shm/shm_duplex.hpp"
#include "hsmsg_test.hpp"

using namespace hsmsg::shm;
using namespace std::chrono_literals;

namespace {

constexpr std::uint32_t kSchema = 0x1234;
constexpr std::uint32_t kVer = 3;
constexpr std::uint32_t kType = 7;
constexpr std::size_t kRec = 16;  // 8-byte header + u64 payload

std::string unique_name() {
  static int n = 0;
  return "/hsm" + std::to_string(::getpid()) + "_" + std::to_string(n++);
}

// Unlinks the name on scope exit, including failure/exception paths.
struct NameGuard {
  std::string name = unique_name();
  ~NameGuard() { ShmSegment::unlink(name); }
};

template <class F>
bool throws(F&& f) {
  try {
    f();
  } catch (const std::exception&) {
    return true;
  }
  return false;
}

bool send(ShmDuplex& d, std::uint64_t v) {
  std::byte* p = d.try_claim(kRec);
  if (!p) return false;
  std::memcpy(p + 4, &kType, 4);
  std::memcpy(p + 8, &v, 8);
  d.commit();
  return true;
}

// Receives one record, spinning up to `limit`. Returns false on timeout.
bool recv(ShmDuplex& d, std::uint64_t& v, std::chrono::nanoseconds limit = 5s) {
  const auto end = std::chrono::steady_clock::now() + limit;
  for (;;) {
    auto s = d.peek();
    if (!s.empty()) {
      std::uint32_t type = 0;
      std::memcpy(&type, s.data() + 4, 4);
      std::memcpy(&v, s.data() + 8, 8);
      const bool ok = s.size() == kRec && type == kType;
      d.release();
      return ok;
    }
    if (std::chrono::steady_clock::now() >= end) return false;
    hsmsg::platform::cpu_relax();
  }
}

}  // namespace

// Fork first, while the process is still single-threaded (earlier-registered).
HSMSG_TEST(fork_cross_process_ping_pong) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, 4096);
  constexpr std::uint64_t N = 2000;
  const pid_t pid = ::fork();
  HSMSG_CHECK(pid >= 0);
  if (pid == 0) {
    // Child: attach by name, echo v+1000 back. _exit: never run the parent's
    // server destructor (would unlink) or the test registry.
    int rc = 0;
    try {
      ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
      for (std::uint64_t i = 0; i < N && rc == 0; ++i) {
        std::uint64_t v;
        if (!recv(c, v) || v != i) rc = 2;
        else if (!send(c, v + 1000)) rc = 3;
      }
    } catch (...) {
      rc = 4;
    }
    ::_exit(rc);
  }
  for (std::uint64_t i = 0; i < N; ++i) {
    if (!send(server, i)) {
      HSMSG_CHECK(false && "parent send failed");
      break;
    }
    std::uint64_t v = 0;
    if (!recv(server, v)) {
      HSMSG_CHECK(false && "parent recv timeout");
      break;
    }
    if (v != i + 1000) {
      HSMSG_CHECK(v == i + 1000);
      break;
    }
  }
  int status = 0;
  HSMSG_CHECK(::waitpid(pid, &status, 0) == pid);
  HSMSG_CHECK(WIFEXITED(status));
  HSMSG_CHECK_EQ(WEXITSTATUS(status), 0);
}

HSMSG_TEST(ping_pong_both_ways_in_process) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 1024);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  HSMSG_CHECK(s.is_server());
  HSMSG_CHECK(!c.is_server());
  for (std::uint64_t i = 0; i < 500; ++i) {
    std::uint64_t v = 0;
    HSMSG_CHECK(send(s, i));
    HSMSG_CHECK(recv(c, v, 1s));
    HSMSG_CHECK_EQ(v, i);
    HSMSG_CHECK(send(c, i * 3));
    HSMSG_CHECK(recv(s, v, 1s));
    HSMSG_CHECK_EQ(v, i * 3);
  }
  HSMSG_CHECK(s.peek().empty());
  HSMSG_CHECK(c.peek().empty());
}

HSMSG_TEST(attach_rejects_bad_schema_and_magic) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256);
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(g.name, kSchema + 1, kVer); }));
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(g.name, kSchema, kVer + 1); }));
  HSMSG_CHECK(!throws([&] { ShmDuplex::attach(g.name, kSchema, kVer); }));

  // Foreign segment with non-zero wrong magic -> immediate throw.
  NameGuard g2;
  ShmSegment raw = ShmSegment::create(g2.name, 4096);
  std::memset(raw.data(), 0xAB, 64);
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(g2.name, kSchema, kVer, 50ms); }));

  // Created but never initialised (magic == 0): times out and throws.
  NameGuard g3;
  ShmSegment blank = ShmSegment::create(g3.name, 4096);
  const auto t0 = std::chrono::steady_clock::now();
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(g3.name, kSchema, kVer, 50ms); }));
  HSMSG_CHECK(std::chrono::steady_clock::now() - t0 >= 50ms);

  // Missing segment throws std::system_error.
  NameGuard g4;
  bool sys = false;
  try {
    ShmDuplex::attach(g4.name, kSchema, kVer, 20ms);
  } catch (const std::system_error&) {
    sys = true;
  } catch (...) {
  }
  HSMSG_CHECK(sys);
}

HSMSG_TEST(attach_waits_for_late_server) {
  NameGuard g;
  std::atomic<bool> ok{false};
  std::thread t([&] {
    try {
      ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer, 2s);
      std::uint64_t v = 0;
      ok = recv(c, v, 2s) && v == 99;
    } catch (...) {
    }
  });
  std::this_thread::sleep_for(30ms);
  {
    ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256);
    HSMSG_CHECK(send(s, 99));
    t.join();  // keep the server (and its name) alive until the client is done
  }
  HSMSG_CHECK(ok.load());
}

HSMSG_TEST(name_length_limit) {
  const std::string ok31 = "/" + std::string(30, 'a');
  const std::string bad32 = "/" + std::string(31, 'a');
  HSMSG_CHECK_EQ(ok31.size(), 31u);
  HSMSG_CHECK_EQ(bad32.size(), 32u);
  HSMSG_CHECK(throws([&] { ShmDuplex::create(bad32, kSchema, kVer, 256); }));
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(bad32, kSchema, kVer, 10ms); }));
  HSMSG_CHECK(throws([&] { ShmDuplex::create("noslash", kSchema, kVer, 256); }));
  HSMSG_CHECK(!throws([&] { ShmDuplex::create(ok31, kSchema, kVer, 256); }));
  ShmSegment::unlink(ok31);
  HSMSG_CHECK(throws([&] { ShmDuplex::create(unique_name(), kSchema, kVer, 100); }));
}

HSMSG_TEST(server_unlinks_client_does_not) {
  NameGuard g;
  {
    ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256);
    {
      ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
    }  // client gone: name must still be attachable
    HSMSG_CHECK(!throws([&] { ShmDuplex::attach(g.name, kSchema, kVer, 20ms); }));
    ShmDuplex moved = std::move(s);  // moving must not unlink
    HSMSG_CHECK(!throws([&] { ShmDuplex::attach(g.name, kSchema, kVer, 20ms); }));
  }
  HSMSG_CHECK(throws([&] { ShmDuplex::attach(g.name, kSchema, kVer, 20ms); }));
  // create() replaces a stale segment of the same name.
  ShmSegment stale = ShmSegment::create(g.name, 4096);
  HSMSG_CHECK(!throws([&] { ShmDuplex::create(g.name, kSchema, kVer, 256); }));
}

HSMSG_TEST(heartbeat_stall_and_resume) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  HSMSG_CHECK(s.is_connected(50ms));  // baseline
  HSMSG_CHECK(c.is_connected(50ms));
  c.beat();
  HSMSG_CHECK(s.is_connected(50ms));  // peer changed
  std::this_thread::sleep_for(120ms);
  HSMSG_CHECK(!s.is_connected(50ms));  // stalled
  HSMSG_CHECK(!s.is_connected(50ms));  // still stalled (no new beat)
  c.beat();
  HSMSG_CHECK(s.is_connected(50ms));  // resumed
  // Own beats do not count as the peer's.
  s.beat();
  std::this_thread::sleep_for(120ms);
  HSMSG_CHECK(!s.is_connected(50ms));
  // Reverse direction.
  s.beat();
  HSMSG_CHECK(c.is_connected(50ms));
}

HSMSG_TEST(policy_fail_returns_nullptr_when_full) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::Fail);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  std::uint64_t n = 0;
  while (send(s, n)) ++n;
  HSMSG_CHECK_EQ(n, 16u);  // 256 / 16
  const auto t0 = std::chrono::steady_clock::now();
  HSMSG_CHECK(s.try_claim(kRec) == nullptr);
  HSMSG_CHECK(std::chrono::steady_clock::now() - t0 < 100ms);  // immediate
  // Everything queued is intact and drains in order; space frees up.
  for (std::uint64_t i = 0; i < n; ++i) {
    std::uint64_t v = 0;
    HSMSG_CHECK(recv(c, v, 1s));
    HSMSG_CHECK_EQ(v, i);
  }
  HSMSG_CHECK(send(s, 1000));
  // Invalid sizes always fail.
  HSMSG_CHECK(s.try_claim(4) == nullptr);
  HSMSG_CHECK(s.try_claim(129) == nullptr);
}

HSMSG_TEST(policy_block_waits_for_consumer_and_times_out) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::Block);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  while (send(s, 0)) {  // fill (Block would wait 1s per failed send; shorten)
    s.set_block_timeout(1ms);
  }
  // Timeout case: no consumer -> nullptr after ~timeout, never hangs.
  s.set_block_timeout(40ms);
  auto t0 = std::chrono::steady_clock::now();
  HSMSG_CHECK(s.try_claim(kRec) == nullptr);
  auto el = std::chrono::steady_clock::now() - t0;
  HSMSG_CHECK(el >= 40ms);
  HSMSG_CHECK(el < 2s);
  // Consumer releases one record shortly: claim succeeds well before timeout.
  s.set_block_timeout(2s);
  std::thread cons([&] {
    std::this_thread::sleep_for(30ms);
    c.peek();
    c.release();
  });
  t0 = std::chrono::steady_clock::now();
  std::byte* p = s.try_claim(kRec);
  el = std::chrono::steady_clock::now() - t0;
  cons.join();
  HSMSG_CHECK(p != nullptr);
  HSMSG_CHECK(el >= 20ms);
  HSMSG_CHECK(el < 1500ms);
  if (p) {
    std::uint64_t v = 777;
    std::memcpy(p + 4, &kType, 4);
    std::memcpy(p + 8, &v, 8);
    s.commit();
  }
}

// Deterministic, single thread: an idle consumer makes DropOldest (drop_wait
// = 0) request ONE drop and return nullptr at once (the newest message is
// lost); when the consumer next peeks it applies the drop, and the next send
// fits without dropping anything else.
HSMSG_TEST(policy_drop_oldest_idle_consumer_returns_nullptr_fast) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::DropOldest);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  HSMSG_CHECK(s.options().drop_wait == std::chrono::nanoseconds(0));  // default
  std::uint64_t n = 0;
  while (n < 16 && send(s, n)) ++n;  // seqs 0..15 fill the ring, no drops
  HSMSG_CHECK_EQ(n, 16u);
  HSMSG_CHECK_EQ(s.drops(), 0u);
  for (int k = 0; k < 5; ++k) {  // repeated sends: still only ONE drop requested
    const auto t0 = std::chrono::steady_clock::now();
    HSMSG_CHECK(s.try_claim(kRec) == nullptr);
    HSMSG_CHECK(std::chrono::steady_clock::now() - t0 < 100ms);
  }
  HSMSG_CHECK_EQ(s.drops(), 1u);
  std::uint64_t v = 0;
  HSMSG_CHECK(recv(c, v, 1s));  // applies the drop: seq 0 is gone
  HSMSG_CHECK_EQ(v, 1u);
  HSMSG_CHECK(send(s, 16));     // room now (seq 1 released), no new drop
  HSMSG_CHECK_EQ(s.drops(), 1u);
  std::vector<std::uint64_t> got;
  while (recv(c, v, 20ms)) got.push_back(v);
  HSMSG_CHECK_EQ(got.size(), 15u);  // 2..16
  if (got.size() == 15) {
    HSMSG_CHECK_EQ(got.front(), 2u);
    HSMSG_CHECK_EQ(got.back(), 16u);
    for (std::size_t i = 1; i < got.size(); ++i) HSMSG_CHECK_EQ(got[i], got[i - 1] + 1);
  }
}

// A dead (never attached / never peeking) consumer: bounded by drop_wait,
// not by block_timeout.
HSMSG_TEST(policy_drop_oldest_dead_consumer_bounded_by_drop_wait) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::DropOldest,
                                  ShmOptions{.block_timeout = 10s, .drop_wait = 20ms});
  std::uint64_t n = 0;
  while (n < 16 && send(s, n)) ++n;
  HSMSG_CHECK_EQ(n, 16u);
  const auto t0 = std::chrono::steady_clock::now();
  HSMSG_CHECK(s.try_claim(kRec) == nullptr);
  const auto el = std::chrono::steady_clock::now() - t0;
  HSMSG_CHECK(el >= 20ms);
  HSMSG_CHECK(el < 2s);
}

// Live (slow) consumer + small drop_wait: every send succeeds, order is kept,
// the newest record always arrives, and losses never exceed drop requests.
HSMSG_TEST(policy_drop_oldest_live_consumer_keeps_newest) {
  constexpr std::uint64_t N = 20'000;
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::DropOldest,
                                  ShmOptions{.drop_wait = 5s});
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  std::atomic<bool> done{false};
  std::uint64_t failed_sends = 0;
  std::thread prod([&] {
    for (std::uint64_t i = 0; i < N; ++i)
      if (!send(s, i)) ++failed_sends;
    done.store(true, std::memory_order_release);
  });
  std::vector<std::uint64_t> got;
  got.reserve(N);
  volatile std::uint32_t sink = 0;
  for (;;) {
    auto r = c.peek();
    if (r.empty()) {
      if (done.load(std::memory_order_acquire) && c.peek().empty()) break;
      continue;
    }
    std::uint64_t v;
    std::memcpy(&v, r.data() + 8, 8);
    got.push_back(v);
    c.release();
    for (int k = 0; k < 200; ++k) sink = sink + 1;  // slow consumer
  }
  prod.join();
  HSMSG_CHECK_EQ(failed_sends, 0u);
  HSMSG_CHECK(!got.empty());
  if (!got.empty()) HSMSG_CHECK_EQ(got.back(), N - 1);
  bool ordered = true;
  for (std::size_t i = 1; i < got.size(); ++i)
    if (got[i] <= got[i - 1]) ordered = false;
  HSMSG_CHECK(ordered);
  HSMSG_CHECK(N - got.size() <= s.drops());
}

HSMSG_TEST(options_are_applied_and_settable) {
  NameGuard g;
  ShmDuplex s = ShmDuplex::create(g.name, kSchema, kVer, 256, FullPolicy::Fail,
                                  ShmOptions{.block_timeout = 3ms, .drop_wait = 4ms});
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer, 1s, FullPolicy::DropOldest,
                                  ShmOptions{.block_timeout = 5ms, .drop_wait = 6ms});
  HSMSG_CHECK(s.full_policy() == FullPolicy::Fail);
  HSMSG_CHECK(s.options().block_timeout == 3ms);
  HSMSG_CHECK(s.options().drop_wait == 4ms);
  HSMSG_CHECK(c.full_policy() == FullPolicy::DropOldest);
  HSMSG_CHECK(c.options().block_timeout == 5ms);
  HSMSG_CHECK(c.options().drop_wait == 6ms);
  s.set_drop_wait(7ms);
  s.set_block_timeout(8ms);
  HSMSG_CHECK(s.options().drop_wait == 7ms);
  HSMSG_CHECK(s.options().block_timeout == 8ms);
}

HSMSG_TEST(move_only_and_usable_after_move) {
  static_assert(!std::is_copy_constructible_v<ShmDuplex>);
  static_assert(std::is_nothrow_move_constructible_v<ShmDuplex>);
  NameGuard g;
  ShmDuplex a = ShmDuplex::create(g.name, kSchema, kVer, 256);
  ShmDuplex b = std::move(a);
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  std::uint64_t v = 0;
  HSMSG_CHECK(send(b, 5));
  HSMSG_CHECK(recv(c, v, 1s));
  HSMSG_CHECK_EQ(v, 5u);
}

HSMSG_TEST(moved_from_is_inert) {
  NameGuard g;
  ShmDuplex a = ShmDuplex::create(g.name, kSchema, kVer, 256);
  ShmDuplex b = std::move(a);
  // Moved-from: defined no-op / false / empty, no UB (ASan/UBSan builds check).
  a.beat();  // NOLINT(bugprone-use-after-move)
  HSMSG_CHECK(!a.is_connected(1s));
  HSMSG_CHECK(a.try_claim(kRec) == nullptr);
  HSMSG_CHECK(a.peek().empty());
  a.release();
  // Move-assign into an object that owns another segment: old one is dropped.
  NameGuard g2;
  ShmDuplex d = ShmDuplex::create(g2.name, kSchema, kVer, 256);
  d = std::move(b);
  b.beat();  // NOLINT(bugprone-use-after-move)
  HSMSG_CHECK(!b.is_connected(1s));
  HSMSG_CHECK(throws([&] { (void)ShmDuplex::attach(g2.name, kSchema, kVer, 20ms); }));
  ShmDuplex c = ShmDuplex::attach(g.name, kSchema, kVer);
  d.beat();
  HSMSG_CHECK(c.is_connected(1s));
  std::uint64_t v = 0;
  HSMSG_CHECK(send(d, 9));
  HSMSG_CHECK(recv(c, v, 1s));
  HSMSG_CHECK_EQ(v, 9u);
  // Self-move-assignment leaves the object usable.
  ShmDuplex& dr = d;
  d = std::move(dr);
  HSMSG_CHECK(send(d, 10));
  HSMSG_CHECK(recv(c, v, 1s));
  HSMSG_CHECK_EQ(v, 10u);
}

HSMSG_TEST_MAIN()
