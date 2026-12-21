#include <atomic>
#include <cstdint>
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
  HSMSG_CHECK(prod.drop_oldest() == D::Empty);
  for (int i = 0; i < 4; ++i) HSMSG_CHECK(put(prod, 64, 1, static_cast<std::uint8_t>(i)));
  HSMSG_CHECK(prod.try_claim(64) == nullptr);  // full
  HSMSG_CHECK(prod.drop_oldest() == D::Dropped);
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
  HSMSG_CHECK(prod.drop_oldest() == D::Dropped);  // drops padding + rec3
  HSMSG_CHECK(prod.drop_oldest() == D::Pending);  // consumer has not reacted
  HSMSG_CHECK(cons.peek().size() == 80);          // applies skip, sees rec4
  HSMSG_CHECK(prod.drop_oldest() == D::Dropped);  // drops rec4 (peeked, unreleased)
  HSMSG_CHECK(prod.drop_oldest() == D::Pending);
  cons.release();
  HSMSG_CHECK(cons.peek().empty());
  HSMSG_CHECK(prod.drop_oldest() == D::Empty);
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
      HSMSG_CHECK(prod.drop_oldest() != D::Empty);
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
  HSMSG_CHECK(prod.drop_oldest() == D::Dropped);
  for (int i = 0; i < 10; ++i) {  // consumer idle: never drops more
    HSMSG_CHECK(prod.try_claim(64) == nullptr);
    HSMSG_CHECK(prod.drop_oldest() == D::Pending);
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
        if (prod.drop_oldest() == D::Empty) continue;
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

HSMSG_TEST_MAIN()
