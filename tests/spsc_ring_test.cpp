#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <new>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "hsmsg/platform/cpu_relax.hpp"
#include "hsmsg/ring/spsc_ring.hpp"
#include "hsmsg_test.hpp"

using hsmsg::ring::SpscRing;
using D = SpscRing::DropResult;

namespace {

constexpr std::uint32_t kHdr = 8;

struct Mem {
  std::size_t cap;
  void* raw;
  explicit Mem(std::size_t capacity)
      : cap(capacity),
        raw(::operator new(SpscRing::required_bytes(capacity),
                           std::align_val_t{256})) {}
  ~Mem() { ::operator delete(raw, std::align_val_t{256}); }
  Mem(const Mem&) = delete;
  Mem& operator=(const Mem&) = delete;
};

// Writes a record with total length `total`; payload bytes filled with `fill`.
bool put(SpscRing& r, std::uint32_t total, std::uint32_t type, std::uint8_t fill) {
  std::byte* p = r.try_claim(total);
  if (!p) return false;
  std::memcpy(p + 4, &type, 4);
  std::memset(p + kHdr, fill, total - kHdr);
  r.commit();
  return true;
}

// Reads one record; returns total length (0 if none), checks payload == fill.
std::uint32_t get(SpscRing& r, std::uint32_t* type, std::uint8_t* fill) {
  auto s = r.peek();
  if (s.empty()) return 0;
  std::uint32_t len;
  std::memcpy(&len, s.data(), 4);
  std::memcpy(type, s.data() + 4, 4);
  HSMSG_CHECK_EQ(s.size(), len);
  *fill = len > kHdr ? static_cast<std::uint8_t>(s[kHdr]) : 0;
  for (std::size_t i = kHdr; i < s.size(); ++i)
    if (static_cast<std::uint8_t>(s[i]) != *fill) {
      HSMSG_CHECK(false && "payload corrupted");
      break;
    }
  r.release();
  return len;
}

}  // namespace

HSMSG_TEST(harness_char_compare) {
  HSMSG_CHECK_EQ('a', 'a');
  HSMSG_CHECK_EQ(true, true);
}

HSMSG_TEST(init_validates) {
  Mem m(1024);
  SpscRing r;
  HSMSG_CHECK(r.init(m.raw, 1024));
  SpscRing bad;
  HSMSG_CHECK(!bad.init(m.raw, 1000));  // not a power of two
  HSMSG_CHECK(r.peek().empty());
}

HSMSG_TEST(fifo_mixed_sizes) {
  Mem m(4096);
  SpscRing r;
  HSMSG_CHECK(r.init(m.raw, 4096));
  const std::uint32_t sizes[] = {8, 9, 16, 24, 33, 100, 8, 250};
  std::uint8_t f = 1;
  for (auto s : sizes) HSMSG_CHECK(put(r, s, s + 1000, f++));
  f = 1;
  for (auto s : sizes) {
    std::uint32_t t = 0;
    std::uint8_t fill = 0;
    HSMSG_CHECK_EQ(get(r, &t, &fill), s);
    HSMSG_CHECK_EQ(t, s + 1000);
    if (s > kHdr) HSMSG_CHECK_EQ(fill, f);
    ++f;
  }
  HSMSG_CHECK(r.peek().empty());
}

HSMSG_TEST(wrap_skips_padding) {
  Mem m(256);
  SpscRing r;
  HSMSG_CHECK(r.init(m.raw, 256));
  std::uint32_t t;
  std::uint8_t fill;
  // Advance position to 200 of 256 with three records.
  HSMSG_CHECK(put(r, 100, 1, 0x11));
  HSMSG_CHECK(put(r, 100, 2, 0x22));
  HSMSG_CHECK_EQ(get(r, &t, &fill), 100);
  HSMSG_CHECK_EQ(get(r, &t, &fill), 100);
  // pos = 200 (aligned 104+104 = 208); 48 bytes remain; 80 can't fit -> padding.
  HSMSG_CHECK(put(r, 80, 7, 0xAB));
  HSMSG_CHECK(put(r, 40, 8, 0xCD));
  HSMSG_CHECK_EQ(get(r, &t, &fill), 80);
  HSMSG_CHECK_EQ(t, 7);
  HSMSG_CHECK_EQ(fill, 0xAB);
  HSMSG_CHECK_EQ(get(r, &t, &fill), 40);
  HSMSG_CHECK_EQ(t, 8);
  HSMSG_CHECK_EQ(fill, 0xCD);
  HSMSG_CHECK(r.peek().empty());
}

HSMSG_TEST(full_then_release) {
  Mem m(256);
  SpscRing r;
  HSMSG_CHECK(r.init(m.raw, 256));
  int n = 0;
  while (put(r, 64, 1, static_cast<std::uint8_t>(n))) ++n;
  HSMSG_CHECK_EQ(n, 4);
  HSMSG_CHECK(r.try_claim(64) == nullptr);
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK_EQ(get(r, &t, &fill), 64);
  HSMSG_CHECK(put(r, 64, 1, 9));
}

HSMSG_TEST(oversize_rejected) {
  Mem m(256);
  SpscRing r;
  HSMSG_CHECK(r.init(m.raw, 256));
  HSMSG_CHECK(r.try_claim(129) == nullptr);
  HSMSG_CHECK(r.try_claim(4) == nullptr);  // smaller than header
  HSMSG_CHECK(put(r, 128, 1, 5));
}

HSMSG_TEST(attach_shares_state) {
  Mem m(512);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 512));
  HSMSG_CHECK(cons.attach(m.raw));
  HSMSG_CHECK(put(prod, 32, 3, 0x5A));
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 32);
  HSMSG_CHECK_EQ(fill, 0x5A);
}

HSMSG_TEST(drop_oldest_basic) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  HSMSG_CHECK(prod.drop_oldest(64) == D::NotFull);  // room: nothing dropped
  HSMSG_CHECK(prod.drop_oldest(0) == D::Empty);      // unconditional, but empty
  for (int i = 0; i < 4; ++i) HSMSG_CHECK(put(prod, 64, 1, static_cast<std::uint8_t>(i)));
  HSMSG_CHECK(prod.try_claim(64) == nullptr);  // full
  HSMSG_CHECK(prod.drop_oldest(64) == D::Dropped);
  // Space is reclaimed once the consumer applies the skip at its next peek.
  HSMSG_CHECK(prod.try_claim(64) == nullptr);
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);
  HSMSG_CHECK_EQ(fill, 1);  // record 0 dropped
  HSMSG_CHECK(put(prod, 64, 1, 4));
  for (int expect : {2, 3, 4}) {
    HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);
    HSMSG_CHECK_EQ(fill, expect);
  }
  HSMSG_CHECK(cons.peek().empty());
}

HSMSG_TEST(drop_oldest_over_padding_and_repeated) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK(put(prod, 100, 1, 1));
  HSMSG_CHECK(put(prod, 100, 1, 2));
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 100);
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 100);
  // pos=208: an 80-byte record needs 48 bytes of padding first.
  HSMSG_CHECK(put(prod, 80, 1, 3));  // padding + rec3
  HSMSG_CHECK(put(prod, 80, 1, 4));
  HSMSG_CHECK(prod.try_claim(80) == nullptr);
  HSMSG_CHECK(prod.drop_oldest(80) == D::Dropped);  // drops padding + rec3
  HSMSG_CHECK(prod.drop_oldest(80) == D::Pending);  // consumer has not reacted
  HSMSG_CHECK(cons.peek().size() == 80);            // applies skip, sees rec4
  HSMSG_CHECK(prod.drop_oldest(80) == D::NotFull);  // room now: no further drop
  HSMSG_CHECK(prod.drop_oldest(0) == D::Dropped);   // forced: rec4 (peeked, unreleased)
  HSMSG_CHECK(prod.drop_oldest(0) == D::Pending);
  cons.release();
  HSMSG_CHECK(cons.peek().empty());
  HSMSG_CHECK(prod.drop_oldest(0) == D::Empty);
  HSMSG_CHECK(put(prod, 80, 1, 6));
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 80);
  HSMSG_CHECK_EQ(fill, 6);
  HSMSG_CHECK(cons.peek().empty());
}

HSMSG_TEST(drop_oldest_keeps_order_with_wrap) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  std::uint32_t t;
  std::uint8_t fill;
  std::uint8_t next_in = 0, next_out = 0;
  // Producer always drops when full (DropOldest); consumer drains rarely.
  for (int i = 0; i < 500; ++i) {
    const std::uint32_t total = 24 + (i % 4) * 8;
    while (!put(prod, total, 1, next_in)) {
      HSMSG_CHECK(prod.drop_oldest(total) != D::Empty);
      auto s = cons.peek();  // consumer reaction applies the skip
      if (!s.empty()) {
        // Oldest surviving record: fill must be >= everything dropped, in order.
        std::uint8_t f = static_cast<std::uint8_t>(s[8]);
        HSMSG_CHECK(static_cast<std::uint8_t>(f - next_out) < 128);
        next_out = f;
        HSMSG_CHECK(get(cons, &t, &fill) != 0);
        ++next_out;
      }
    }
    ++next_in;
  }
  while (get(cons, &t, &fill) != 0) {
    HSMSG_CHECK_EQ(fill, next_out);
    ++next_out;
  }
  HSMSG_CHECK_EQ(next_out, next_in);
}

HSMSG_TEST(two_threads_1m_records) {
  constexpr std::uint64_t N = 1'000'000;
  Mem m(1 << 16);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 1 << 16));
  HSMSG_CHECK(cons.attach(m.raw));
  std::thread tp([&] {
    for (std::uint64_t i = 0; i < N; ++i) {
      const std::uint32_t total = 16 + static_cast<std::uint32_t>(i % 5) * 8;
      std::byte* p;
      while (!(p = prod.try_claim(total))) hsmsg::platform::cpu_relax();
      const std::uint32_t type = 1;
      std::memcpy(p + 4, &type, 4);
      std::memcpy(p + kHdr, &i, 8);
      for (std::uint32_t k = 16; k < total; ++k) p[k] = static_cast<std::byte>(i);
      prod.commit();
    }
  });
  std::uint64_t expect = 0;
  bool ok = true;
  while (expect < N) {
    auto s = cons.peek();
    if (s.empty()) {
      hsmsg::platform::cpu_relax();
      continue;
    }
    std::uint64_t seq;
    std::memcpy(&seq, s.data() + kHdr, 8);
    const std::size_t total = 16 + (expect % 5) * 8;
    if (seq != expect || s.size() != total) { ok = false; break; }
    for (std::size_t k = 16; k < total; ++k)
      if (s[k] != static_cast<std::byte>(expect)) ok = false;
    cons.release();
    ++expect;
  }
  if (!ok) {
    HSMSG_CHECK(false && "sequence/payload mismatch");
    std::exit(1);  // producer may be blocked on a full ring
  }
  tp.join();
  HSMSG_CHECK_EQ(expect, N);
}

HSMSG_TEST(drop_oldest_pending_drops_exactly_one) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  for (int i = 0; i < 4; ++i) HSMSG_CHECK(put(prod, 64, 1, static_cast<std::uint8_t>(i)));
  HSMSG_CHECK(prod.try_claim(64) == nullptr);
  HSMSG_CHECK(prod.drop_oldest(64) == D::Dropped);
  for (int i = 0; i < 10; ++i) {  // consumer idle: never drops more
    HSMSG_CHECK(prod.try_claim(64) == nullptr);
    HSMSG_CHECK(prod.drop_oldest(64) == D::Pending);
  }
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);  // peek()+release()
  HSMSG_CHECK_EQ(fill, 1);                   // exactly record 0 missing
  HSMSG_CHECK(put(prod, 64, 1, 4));
  for (int expect : {2, 3, 4}) {
    HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);
    HSMSG_CHECK_EQ(fill, expect);
  }
  HSMSG_CHECK(cons.peek().empty());
}

HSMSG_TEST(two_threads_drop_oldest_stress) {
  constexpr std::uint32_t N = 500'000;
  Mem m(1 << 12);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 1 << 12));
  HSMSG_CHECK(cons.attach(m.raw));
  std::atomic<bool> done{false};
  std::thread tp([&] {
    for (std::uint32_t i = 0; i < N; ++i) {
      const std::uint32_t total = 16 + (i % 7) * 8;
      std::byte* p;
      while (!(p = prod.try_claim(total))) {
        if (prod.drop_oldest(total) == D::Empty) continue;
        hsmsg::platform::cpu_relax();
      }
      const std::uint32_t type = 1;
      std::memcpy(p + 4, &type, 4);
      std::memcpy(p + kHdr, &i, 4);
      for (std::uint32_t k = 12; k < total; ++k) p[k] = static_cast<std::byte>(i + k);
      prod.commit();
    }
    done.store(true, std::memory_order_release);
  });
  std::uint64_t got = 0;
  std::int64_t last = -1;
  bool ok = true;
  for (;;) {
    auto s = cons.peek();
    if (s.empty()) {
      if (done.load(std::memory_order_acquire) && cons.peek().empty()) break;
      hsmsg::platform::cpu_relax();
      continue;
    }
    std::uint32_t seq;
    std::memcpy(&seq, s.data() + kHdr, 4);
    if (static_cast<std::int64_t>(seq) <= last || s.size() != 16 + (seq % 7) * 8) ok = false;
    for (std::size_t k = 12; k < s.size(); ++k)
      if (s[k] != static_cast<std::byte>(seq + k)) ok = false;
    last = seq;
    ++got;
    cons.release();
    if (!ok) break;
  }
  if (!ok) {
    HSMSG_CHECK(false && "order/payload violation");
    std::exit(1);
  }
  tp.join();
  HSMSG_CHECK(got > 0);
  HSMSG_CHECK_EQ(last, N - 1);  // newest record always survives
}

// Regression (final review I1): the claim failed, then the consumer applied
// the pending drop AND released a record before the producer's next
// drop_oldest(). The old loop then dropped a second record although space was
// free; drop_oldest(n) must now report NotFull and drop nothing.
HSMSG_TEST(drop_oldest_no_second_drop_once_space_freed) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  for (int i = 0; i < 4; ++i) HSMSG_CHECK(put(prod, 64, 1, static_cast<std::uint8_t>(i)));
  HSMSG_CHECK(prod.try_claim(64) == nullptr);
  HSMSG_CHECK(prod.drop_oldest(64) == D::Dropped);  // drops record 0
  HSMSG_CHECK(prod.try_claim(64) == nullptr);       // consumer has not reacted
  std::uint32_t t;
  std::uint8_t fill;
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);  // applies skip, reads+releases record 1
  HSMSG_CHECK_EQ(fill, 1);
  HSMSG_CHECK(prod.drop_oldest(64) == D::NotFull);  // must NOT drop record 2
  HSMSG_CHECK(put(prod, 64, 1, 4));
  for (int expect : {2, 3, 4}) {
    HSMSG_CHECK_EQ(get(cons, &t, &fill), 64);
    HSMSG_CHECK_EQ(fill, expect);
  }
  HSMSG_CHECK(cons.peek().empty());
}

// Two threads, slow but live consumer, fixed-size records (64 B divides the
// capacity: no padding, so one dropped record always makes room for one new
// one). Every lost record must be accounted for by a full-ring event (a send
// whose first try_claim failed); a record is never lost while space was free.
HSMSG_TEST(two_threads_drop_oldest_loss_bounded_by_full_events) {
  constexpr std::uint32_t N = 200'000;
  constexpr std::uint32_t kLen = 64;
  Mem m(1 << 12);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 1 << 12));
  HSMSG_CHECK(cons.attach(m.raw));
  std::atomic<bool> done{false};
  std::uint64_t full_events = 0, dropped = 0;
  std::thread tp([&] {
    for (std::uint32_t i = 0; i < N; ++i) {
      std::byte* p = prod.try_claim(kLen);
      if (!p) {
        ++full_events;
        while (!(p = prod.try_claim(kLen))) {
          if (prod.drop_oldest(kLen) == D::Dropped) ++dropped;
          hsmsg::platform::cpu_relax();
        }
      }
      const std::uint32_t type = 1;
      std::memcpy(p + 4, &type, 4);
      std::memcpy(p + kHdr, &i, 4);
      prod.commit();
    }
    done.store(true, std::memory_order_release);
  });
  std::uint64_t got = 0;
  std::int64_t last = -1;
  bool ok = true;
  volatile std::uint32_t sink = 0;
  for (;;) {
    auto s = cons.peek();
    if (s.empty()) {
      if (done.load(std::memory_order_acquire) && cons.peek().empty()) break;
      hsmsg::platform::cpu_relax();
      continue;
    }
    std::uint32_t seq;
    std::memcpy(&seq, s.data() + kHdr, 4);
    if (static_cast<std::int64_t>(seq) <= last || s.size() != kLen) ok = false;
    last = seq;
    ++got;
    cons.release();
    if (!ok) break;
    for (int k = 0; k < 64; ++k) sink = sink + 1;  // slow consumer
  }
  if (!ok) {
    HSMSG_CHECK(false && "order violation");
    std::exit(1);
  }
  tp.join();
  const std::uint64_t lost = N - got;
  HSMSG_CHECK_EQ(last, N - 1);
  HSMSG_CHECK(dropped <= full_events);
  HSMSG_CHECK(lost <= dropped);  // a dropped-but-peeked record is still delivered
  if (lost > full_events)
    std::fprintf(stderr, "lost=%llu full_events=%llu dropped=%llu\n",
                 static_cast<unsigned long long>(lost),
                 static_cast<unsigned long long>(full_events),
                 static_cast<unsigned long long>(dropped));
  HSMSG_CHECK(lost <= full_events);
}

// Corrupt record headers in ring memory must mark the ring broken, never
// loop or read out of bounds.
namespace {
std::byte* ring_data(void* raw) {
  return static_cast<std::byte*>(raw) + (SpscRing::required_bytes(256) - 256);
}
void poke_len(void* raw, std::size_t off, std::uint32_t len) {
  std::memcpy(ring_data(raw) + off, &len, 4);
}
void poke_type(void* raw, std::size_t off, std::uint32_t type) {
  std::memcpy(ring_data(raw) + off + 4, &type, 4);
}
bool broken_after_corruption(std::uint32_t len, std::uint32_t type) {
  Mem m(256);
  SpscRing prod, cons;
  if (!prod.init(m.raw, 256) || !cons.attach(m.raw)) return false;
  if (!put(prod, 32, 1, 1)) return false;
  poke_len(m.raw, 0, len);
  poke_type(m.raw, 0, type);
  for (int i = 0; i < 3; ++i)
    if (!cons.peek().empty()) return false;
  return cons.broken();
}
}  // namespace

HSMSG_TEST(peek_rejects_corrupt_headers) {
  HSMSG_CHECK(broken_after_corruption(0, 1));            // len < 8
  HSMSG_CHECK(broken_after_corruption(7, 1));
  HSMSG_CHECK(broken_after_corruption(129, 1));          // > capacity/2
  HSMSG_CHECK(broken_after_corruption(0xFFFFFFF0u, 1));  // huge
  HSMSG_CHECK(broken_after_corruption(0, SpscRing::padding_type));    // would loop
  HSMSG_CHECK(broken_after_corruption(64, SpscRing::padding_type));   // not to ring end
  HSMSG_CHECK(broken_after_corruption(512, SpscRing::padding_type));  // past ring end
}

HSMSG_TEST(peek_rejects_record_crossing_ring_end) {
  Mem m(256);
  SpscRing prod, cons;
  HSMSG_CHECK(prod.init(m.raw, 256));
  HSMSG_CHECK(cons.attach(m.raw));
  std::uint32_t t;
  std::uint8_t fill;
  // Move head/tail to offset 200 (56 bytes to the ring end).
  HSMSG_CHECK(put(prod, 100, 1, 1));
  HSMSG_CHECK(put(prod, 96, 1, 2));
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 100);
  HSMSG_CHECK_EQ(get(cons, &t, &fill), 96);
  HSMSG_CHECK(put(prod, 48, 1, 3));  // fits exactly in [200, 248)
  poke_len(m.raw, 200, 64);          // claims to cross the ring end
  HSMSG_CHECK(cons.peek().empty());
  HSMSG_CHECK(cons.broken());
  HSMSG_CHECK(cons.peek().empty());  // stays broken
  // A valid ring is never broken.
  Mem m2(256);
  SpscRing p2, c2;
  HSMSG_CHECK(p2.init(m2.raw, 256));
  HSMSG_CHECK(c2.attach(m2.raw));
  HSMSG_CHECK(put(p2, 128, 1, 9));
  HSMSG_CHECK_EQ(get(c2, &t, &fill), 128);
  HSMSG_CHECK(!c2.broken());
}

HSMSG_TEST_MAIN()
