// Conformance test for docs/shm-abi.md.
//
// The "peer" below is an independent re-implementation of the spec on raw
// bytes and fixed offsets (no hsmsg ring/duplex code), standing in for a
// non-C++ client such as a Java process. It talks to a real ShmDuplex server
// in both directions, so any drift between the header comments / code and
// the spec fails here.

#include <unistd.h>

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>

#include "hsmsg/shm/shm_duplex.hpp"
#include "hsmsg_test.hpp"

using namespace hsmsg::shm;

namespace {

// ---- constants straight from docs/shm-abi.md ------------------------------
constexpr std::size_t kSlot = 128;
constexpr std::size_t kHeaderBytes = 384;
constexpr std::size_t kCtrlBytes = 512;
constexpr std::size_t kHeadOff = 0, kTailOff = 128, kSkipOff = 256, kCapOff = 384;
constexpr std::uint32_t kPadType = 0xFFFFFFFFu;

constexpr std::uint32_t kSchema = 0xABCD;
constexpr std::uint32_t kVer = 5;
constexpr std::size_t kCap = 256;  // small: forces wrap padding quickly

constexpr std::size_t round_up(std::size_t n) { return (n + kSlot - 1) & ~(kSlot - 1); }
constexpr std::size_t ring_bytes(std::size_t cap) { return round_up(kCtrlBytes + cap); }
constexpr std::size_t align8(std::size_t n) { return (n + 7) & ~std::size_t{7}; }

std::string unique_name() {
  static int n = 0;
  return "/hsabi" + std::to_string(::getpid()) + "_" + std::to_string(n++);
}
struct NameGuard {
  std::string name = unique_name();
  ~NameGuard() { ShmSegment::unlink(name); }
};

// Atomic u64 at a byte address (acquire/release as the spec requires).
std::uint64_t load_acq(const std::byte* p) {
  return std::atomic_ref<std::uint64_t>(*reinterpret_cast<std::uint64_t*>(const_cast<std::byte*>(p)))
      .load(std::memory_order_acquire);
}
void store_rel(std::byte* p, std::uint64_t v) {
  std::atomic_ref<std::uint64_t>(*reinterpret_cast<std::uint64_t*>(p))
      .store(v, std::memory_order_release);
}
template <class T>
T rd(const std::byte* p) {
  T v;
  std::memcpy(&v, p, sizeof v);
  return v;
}
template <class T>
void wr(std::byte* p, T v) {
  std::memcpy(p, &v, sizeof v);
}

// Spec-only ring accessor over the raw segment.
struct RawRing {
  std::byte* ctrl;
  std::byte* data;
  std::uint64_t cap;
  std::uint64_t head = 0, tail = 0;  // local copies of our own side's counter

  RawRing(std::byte* base, std::size_t ring_index, std::uint64_t capacity)
      : ctrl(base + kHeaderBytes + ring_index * ring_bytes(capacity)),
        data(ctrl + kCtrlBytes),
        cap(capacity) {
    head = load_acq(ctrl + kHeadOff);
    tail = load_acq(ctrl + kTailOff);
  }

  // Spec 3.3. Returns false if the ring is full.
  bool produce(std::uint32_t type, const void* payload, std::size_t payload_len) {
    const std::size_t L = 8 + payload_len;
    const std::uint64_t size = align8(L);
    const std::uint64_t to_end = cap - (head & (cap - 1));
    const std::uint64_t pad = to_end < size ? to_end : 0;
    const std::uint64_t free_space = cap - (head - load_acq(ctrl + kTailOff));
    if (free_space < pad + size) return false;
    if (pad) {
      std::byte* r = data + (head & (cap - 1));
      wr<std::uint32_t>(r, static_cast<std::uint32_t>(pad));
      wr<std::uint32_t>(r + 4, kPadType);
      head += pad;
    }
    std::byte* r = data + (head & (cap - 1));
    wr<std::uint32_t>(r, static_cast<std::uint32_t>(L));
    wr<std::uint32_t>(r + 4, type);
    if (payload_len) std::memcpy(r + 8, payload, payload_len);
    head += size;
    store_rel(ctrl + kHeadOff, head);
    return true;
  }

  // Spec 3.4 (no drop-oldest). Returns false if empty; throws on corruption.
  bool consume(std::uint32_t& type, std::byte* out, std::size_t& payload_len) {
    for (;;) {
      const std::uint64_t h = load_acq(ctrl + kHeadOff);
      if (tail >= h) return false;
      const std::uint64_t off = tail & (cap - 1);
      const std::uint64_t to_end = cap - off;
      const std::byte* r = data + off;
      const auto len = rd<std::uint32_t>(r);
      const auto t = rd<std::uint32_t>(r + 4);
      if (t == kPadType) {
        if (len < 8 || len != to_end) throw "corrupt padding";
        tail += len;
        continue;
      }
      if (len < 8 || len > cap / 2 || align8(len) > to_end) throw "corrupt record";
      type = t;
      payload_len = len - 8;
      std::memcpy(out, r + 8, payload_len);
      tail += align8(len);
      store_rel(ctrl + kTailOff, tail);
      return true;
    }
  }
};

}  // namespace

HSMSG_TEST(header_layout_matches_spec) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, kCap);
  ShmSegment seg = ShmSegment::open(g.name);
  const auto* b = static_cast<const std::byte*>(seg.data());

  HSMSG_CHECK(seg.size() >= kHeaderBytes + 2 * ring_bytes(kCap));
  // magic bytes 31 4D 30 47 53 4D 53 48 ("1M0GSMSH"), as a LE u64 = 0x48534D5347304D31
  const unsigned char magic_bytes[8] = {0x31, 0x4D, 0x30, 0x47, 0x53, 0x4D, 0x53, 0x48};
  HSMSG_CHECK(std::memcmp(b, magic_bytes, 8) == 0);
  HSMSG_CHECK(load_acq(b) == 0x48534D5347304D31ull);
  HSMSG_CHECK_EQ(rd<std::uint32_t>(b + 8), kSchema);
  HSMSG_CHECK_EQ(rd<std::uint32_t>(b + 12), kVer);
  HSMSG_CHECK_EQ(rd<std::uint64_t>(b + 16), kCap);
  // each ring's control block repeats the capacity at +384
  HSMSG_CHECK_EQ(rd<std::uint64_t>(b + kHeaderBytes + kCapOff), kCap);
  HSMSG_CHECK_EQ(rd<std::uint64_t>(b + kHeaderBytes + ring_bytes(kCap) + kCapOff), kCap);
  // fresh rings: head = tail = skip_to = 0
  for (std::size_t r = 0; r < 2; ++r) {
    const std::byte* c = b + kHeaderBytes + r * ring_bytes(kCap);
    HSMSG_CHECK_EQ(load_acq(c + kHeadOff), 0u);
    HSMSG_CHECK_EQ(load_acq(c + kTailOff), 0u);
    HSMSG_CHECK_EQ(load_acq(c + kSkipOff), 0u);
  }
  // C++ struct sizes agree with the spec
  HSMSG_CHECK_EQ(sizeof(ShmHeader), kHeaderBytes);
  HSMSG_CHECK_EQ(kSlot, hsmsg::ring::SpscRing::slot);
  HSMSG_CHECK_EQ(kCtrlBytes + kCap, hsmsg::ring::SpscRing::required_bytes(kCap));
}

HSMSG_TEST(heartbeat_offsets_match_spec) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, kCap);
  ShmDuplex client = ShmDuplex::attach(g.name, kSchema, kVer);
  ShmSegment seg = ShmSegment::open(g.name);
  const auto* b = static_cast<const std::byte*>(seg.data());
  HSMSG_CHECK_EQ(load_acq(b + 128), 0u);
  HSMSG_CHECK_EQ(load_acq(b + 256), 0u);
  server.beat();
  server.beat();
  client.beat();
  HSMSG_CHECK_EQ(load_acq(b + 128), 2u);  // server counter
  HSMSG_CHECK_EQ(load_acq(b + 256), 1u);  // client counter
}

// Raw spec peer produces on ring 1 (client tx); ShmDuplex server consumes.
HSMSG_TEST(raw_client_to_cpp_server) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, kCap);
  ShmSegment seg = ShmSegment::open(g.name);
  RawRing tx(static_cast<std::byte*>(seg.data()), 1, kCap);

  // 40-byte records in a 256-byte ring: wraps with padding many times.
  for (std::uint32_t i = 0; i < 200; ++i) {
    std::byte payload[32];
    for (std::size_t k = 0; k < sizeof payload; ++k)
      payload[k] = static_cast<std::byte>(i + k);
    HSMSG_CHECK(tx.produce(1000 + i, payload, sizeof payload));
    auto s = server.peek();
    HSMSG_CHECK_EQ(s.size(), 40u);
    HSMSG_CHECK_EQ(rd<std::uint32_t>(s.data()), 40u);
    HSMSG_CHECK_EQ(rd<std::uint32_t>(s.data() + 4), 1000u + i);
    HSMSG_CHECK(std::memcmp(s.data() + 8, payload, sizeof payload) == 0);
    server.release();
  }
  HSMSG_CHECK(server.peek().empty());
  HSMSG_CHECK(!server.rx_broken());
}

// ShmDuplex server produces on ring 0 (server tx); raw spec peer consumes.
HSMSG_TEST(cpp_server_to_raw_client) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, kCap);
  ShmSegment seg = ShmSegment::open(g.name);
  RawRing rx(static_cast<std::byte*>(seg.data()), 0, kCap);

  for (std::uint32_t i = 0; i < 200; ++i) {
    std::byte* p = server.try_claim(40);
    HSMSG_CHECK(p != nullptr);
    wr<std::uint32_t>(p + 4, 2000 + i);
    for (std::size_t k = 0; k < 32; ++k) p[8 + k] = static_cast<std::byte>(i * 3 + k);
    server.commit();

    std::uint32_t type = 0;
    std::byte out[64];
    std::size_t n = 0;
    HSMSG_CHECK(rx.consume(type, out, n));
    HSMSG_CHECK_EQ(type, 2000u + i);
    HSMSG_CHECK_EQ(n, 32u);
    for (std::size_t k = 0; k < 32; ++k)
      HSMSG_CHECK(out[k] == static_cast<std::byte>(i * 3 + k));
  }
  std::uint32_t type;
  std::byte out[64];
  std::size_t n;
  HSMSG_CHECK(!rx.consume(type, out, n));
}

// The raw peer sees "full" exactly when the spec's free-space rule says so.
HSMSG_TEST(raw_producer_full_rule_matches_cpp_consumer) {
  NameGuard g;
  ShmDuplex server = ShmDuplex::create(g.name, kSchema, kVer, kCap);
  ShmSegment seg = ShmSegment::open(g.name);
  RawRing tx(static_cast<std::byte*>(seg.data()), 1, kCap);
  std::byte payload[24] = {};  // 32-byte records: exactly 8 fit in 256 bytes
  int accepted = 0;
  while (tx.produce(1, payload, sizeof payload)) ++accepted;
  HSMSG_CHECK_EQ(accepted, 8);
  for (int i = 0; i < 8; ++i) {
    HSMSG_CHECK(!server.peek().empty());
    server.release();
  }
  HSMSG_CHECK(tx.produce(1, payload, sizeof payload));  // space freed by consumer's tail
}

HSMSG_TEST_MAIN()
