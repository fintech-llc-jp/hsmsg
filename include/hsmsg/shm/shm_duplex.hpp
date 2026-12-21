#pragma once

// Full-duplex shared-memory transport: two SPSC rings in one POSIX segment.
//
// Layout (all offsets 128-byte aligned):
//   [ShmHeader][ring0][ring1]
// Server (create): tx = ring0, rx = ring1. Client (attach): tx = ring1, rx = ring0.
// Only the server writes the header. It initialises everything and publishes
// `magic` LAST with release; attach() acquire-loads magic, retrying until the
// timeout while it is still 0 (segment not yet sized/initialised), and throws
// std::runtime_error on a wrong (non-zero) magic or schema mismatch.
//
// Errors: bad name -> std::invalid_argument; shm_open/ftruncate/mmap failure ->
// std::system_error; protocol problems (magic, schema, corrupt header, attach
// timeout waiting for magic) -> std::runtime_error.
//
// DropOldest: drops at most one record per full event, then waits (bounded by
// block_timeout) for the consumer to apply it. The consumer applies a drop at
// its next peek() while holding NO record (i.e. after release()); a consumer
// that sits on a peeked record, or never peeks, makes try_claim() return
// nullptr after the timeout.
//
// Roles per object: ONE thread produces (try_claim/commit) and ONE thread
// consumes (peek/release); beat()/is_connected() may be called from any single
// thread each. Move-only. Server destructor unlinks the name; client does not.

#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <new>

#include "hsmsg/platform/cpu_relax.hpp"
#include "hsmsg/ring/spsc_ring.hpp"
#include "hsmsg/shm/shm_segment.hpp"

namespace hsmsg::shm {

enum class FullPolicy {
  Block,       // spin until space or block_timeout, then nullptr
  Fail,        // nullptr immediately
  DropOldest,  // drop (at most one) oldest record per full event, then retry
};

inline constexpr std::uint64_t shm_magic = 0x48534D5347304D31ull;  // "HSMSG0M1"
inline constexpr std::size_t shm_align = ring::SpscRing::slot;     // 128

struct ShmHeader {
  struct alignas(shm_align) Beat {
    std::atomic<std::uint64_t> v{0};
  };
  alignas(shm_align) std::atomic<std::uint64_t> magic;  // published last
  std::uint32_t schema_id;
  std::uint32_t schema_version;
  std::uint64_t ring_capacity;
  Beat heartbeat[2];  // [0] = server, [1] = client; each on its own line(s)
};
static_assert(sizeof(ShmHeader) % shm_align == 0);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

class ShmDuplex {
 public:
  using Clock = std::chrono::steady_clock;

  // Server side. ring_capacity: power of two in [64, 2^32].
  static ShmDuplex create(std::string_view name, std::uint32_t schema_id,
                          std::uint32_t schema_version, std::size_t ring_capacity,
                          FullPolicy policy = FullPolicy::Block) {
    if (!std::has_single_bit(ring_capacity) ||
        ring_capacity < ring::SpscRing::min_capacity ||
        ring_capacity > ring::SpscRing::max_capacity)
      throw std::invalid_argument("ring_capacity must be a power of two in [64, 2^32]");
    ShmDuplex d;
    d.seg_ = ShmSegment::create(name, total_bytes(ring_capacity));
    auto* base = static_cast<std::byte*>(d.seg_.data());
    d.hdr_ = new (base) ShmHeader;  // zero-filled mapping; placement-new for atomics
    d.hdr_->schema_id = schema_id;
    d.hdr_->schema_version = schema_version;
    d.hdr_->ring_capacity = ring_capacity;
    d.hdr_->heartbeat[0].v.store(0, std::memory_order_relaxed);
    d.hdr_->heartbeat[1].v.store(0, std::memory_order_relaxed);
    std::byte* r0 = base + ring_offset(0, ring_capacity);
    std::byte* r1 = base + ring_offset(1, ring_capacity);
    if (!d.tx_.init(r0, ring_capacity) || !d.rx_.init(r1, ring_capacity) ||
        !d.rx_.attach(r1))
      throw std::runtime_error("ring init failed");
    d.own_ = 0;
    d.policy_ = policy;
    d.hdr_->magic.store(shm_magic, std::memory_order_release);  // publish last
    return d;
  }

  // Client side. `timeout` bounds waiting for the segment to exist, be sized,
  // and be published (magic != 0).
  static ShmDuplex attach(std::string_view name, std::uint32_t schema_id,
                          std::uint32_t schema_version,
                          std::chrono::nanoseconds timeout = std::chrono::seconds(1),
                          FullPolicy policy = FullPolicy::Block) {
    const auto deadline = Clock::now() + timeout;
    ShmDuplex d;
    d.seg_ = ShmSegment::open(name, timeout);
    if (d.seg_.size() < sizeof(ShmHeader))
      throw std::runtime_error("shm segment smaller than header");
    d.hdr_ = static_cast<ShmHeader*>(d.seg_.data());
    for (;;) {
      const std::uint64_t m = d.hdr_->magic.load(std::memory_order_acquire);
      if (m == shm_magic) break;
      if (m != 0) throw std::runtime_error("shm magic mismatch");
      if (Clock::now() >= deadline)
        throw std::runtime_error("shm segment not initialised (magic unset) before timeout");
      std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
    if (d.hdr_->schema_id != schema_id) throw std::runtime_error("shm schema_id mismatch");
    if (d.hdr_->schema_version != schema_version)
      throw std::runtime_error("shm schema_version mismatch");
    const std::uint64_t cap = d.hdr_->ring_capacity;
    if (!std::has_single_bit(cap) || cap < ring::SpscRing::min_capacity ||
        cap > ring::SpscRing::max_capacity || d.seg_.size() < total_bytes(cap))
      throw std::runtime_error("shm header corrupt (ring_capacity)");
    auto* base = static_cast<std::byte*>(d.seg_.data());
    if (!d.rx_.attach(base + ring_offset(0, cap)) ||
        !d.tx_.attach(base + ring_offset(1, cap)))
      throw std::runtime_error("ring attach failed");
    d.own_ = 1;
    d.policy_ = policy;
    return d;
  }

  ShmDuplex(const ShmDuplex&) = delete;
  ShmDuplex& operator=(const ShmDuplex&) = delete;
  ShmDuplex(ShmDuplex&&) noexcept = default;
  ShmDuplex& operator=(ShmDuplex&&) noexcept = default;
  ~ShmDuplex() = default;  // ShmSegment unmaps; owner (server) also unlinks

  // ---- transport ---------------------------------------------------------

  // n = TOTAL record length incl. the 8-byte header (ring writes len; caller
  // writes type at offset 4). nullptr = full / failed per policy / bad size.
  std::byte* try_claim(std::size_t n) noexcept {
    if (std::byte* p = tx_.try_claim(n)) return p;
    if (n < ring::SpscRing::header_size || n > tx_.capacity() / 2) return nullptr;
    switch (policy_) {
      case FullPolicy::Fail:
        return nullptr;
      case FullPolicy::Block: {
        const auto deadline = Clock::now() + block_timeout_;
        for (unsigned spins = 1;; ++spins) {
          platform::cpu_relax();
          if (std::byte* p = tx_.try_claim(n)) return p;
          if ((spins & 0xFF) == 0 && Clock::now() >= deadline) return nullptr;
        }
      }
      case FullPolicy::DropOldest: {
        // The consumer applies a drop at its next peek(): wait for it, bounded
        // by block_timeout. Empty = nothing droppable (consumer holds the
        // space): bounded number of retries, then fail.
        const auto deadline = Clock::now() + block_timeout_;
        unsigned empty_retries = 0;
        for (unsigned spins = 1;; ++spins) {
          if (tx_.drop_oldest() == ring::SpscRing::DropResult::Empty &&
              ++empty_retries > max_empty_retries)
            return nullptr;
          platform::cpu_relax();
          if (std::byte* p = tx_.try_claim(n)) return p;
          if ((spins & 0xFF) == 0 && Clock::now() >= deadline) return nullptr;
        }
      }
    }
    return nullptr;
  }
  void commit() noexcept { tx_.commit(); }
  std::span<const std::byte> peek() noexcept { return rx_.peek(); }
  void release() noexcept { rx_.release(); }

  // ---- policy ------------------------------------------------------------

  void set_full_policy(FullPolicy p) noexcept { policy_ = p; }
  FullPolicy full_policy() const noexcept { return policy_; }
  // Bound for Block (and the wait inside DropOldest). Default 1 s.
  void set_block_timeout(std::chrono::nanoseconds t) noexcept { block_timeout_ = t; }

  // ---- heartbeat ---------------------------------------------------------

  void beat() noexcept {
    hdr_->heartbeat[own_].v.fetch_add(1, std::memory_order_release);
  }

  // True iff the PEER's heartbeat changed within `timeout` (monotonic clock).
  // The first call only establishes the baseline and returns true.
  bool is_connected(std::chrono::nanoseconds timeout) noexcept {
    const auto now = Clock::now();
    const std::uint64_t v =
        hdr_->heartbeat[1 - own_].v.load(std::memory_order_acquire);
    if (!seen_init_) {
      seen_init_ = true;
      last_seen_ = v;
      last_change_ = now;
      return true;
    }
    if (v != last_seen_) {
      last_seen_ = v;
      last_change_ = now;
      return true;
    }
    return now - last_change_ < timeout;
  }

  bool is_server() const noexcept { return own_ == 0; }
  std::size_t ring_capacity() const noexcept { return tx_.capacity(); }

 private:
  ShmDuplex() = default;

  static constexpr unsigned max_empty_retries = 1000;

  static constexpr std::size_t round_up(std::size_t n) noexcept {
    return (n + shm_align - 1) & ~(shm_align - 1);
  }
  static constexpr std::size_t ring_offset(int idx, std::size_t cap) noexcept {
    return sizeof(ShmHeader) +
           static_cast<std::size_t>(idx) * round_up(ring::SpscRing::required_bytes(cap));
  }
  static constexpr std::size_t total_bytes(std::size_t cap) noexcept {
    return ring_offset(2, cap);
  }

  ShmSegment seg_;
  ShmHeader* hdr_ = nullptr;
  ring::SpscRing tx_;
  ring::SpscRing rx_;
  int own_ = 0;
  FullPolicy policy_ = FullPolicy::Block;
  std::chrono::nanoseconds block_timeout_ = std::chrono::seconds(1);
  bool seen_init_ = false;
  std::uint64_t last_seen_ = 0;
  Clock::time_point last_change_{};
};

}  // namespace hsmsg::shm
