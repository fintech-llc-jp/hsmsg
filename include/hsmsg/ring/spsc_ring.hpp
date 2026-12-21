#pragma once

// SPSC variable-length byte ring over caller-provided (possibly shared) memory.
//
// Record format (8-byte aligned): [u32 len][u32 type][payload...]
//   len  = TOTAL record length including the 8-byte header (unpadded);
//          the record occupies align8(len) bytes in the ring.
//   type = owned by the caller; 0xFFFFFFFF is reserved for wrap padding.
//
// Positions are monotonically increasing 64-bit byte counts; the ring offset
// is pos & (capacity-1). Only acquire/release orderings are used.
//
// Roles: ONE producer thread calls init/try_claim/commit/drop_oldest; ONE
// consumer thread calls attach/peek/release. Each side uses its own SpscRing
// object over the same memory (init() also leaves the object usable as the
// producer; the consumer object must call attach()).
//
// Memory must be aligned to 128 bytes and be at least required_bytes().

#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <span>

#include "hsmsg/platform/cache_line.hpp"
#include "hsmsg/platform/cpu_relax.hpp"

namespace hsmsg::ring {

class SpscRing {
 public:
  static constexpr std::size_t header_size = 8;
  static constexpr std::uint32_t padding_type = 0xFFFFFFFFu;
  // head/tail/skip_to live in separate slots, each at least 2 cache lines
  // apart so the adjacent-line prefetcher does not couple them (x86).
  static constexpr std::size_t slot =
      platform::cache_line >= 128 ? platform::cache_line : 2 * platform::cache_line;
  static constexpr std::size_t min_capacity = 64;
  static constexpr std::size_t max_capacity = std::size_t{1} << 32;  // len is u32

  enum class DropResult { Dropped, Pending, Empty };

  static constexpr std::size_t required_bytes(std::size_t capacity_pow2) noexcept {
    return sizeof(Control) + capacity_pow2;
  }

  // Producer side: initialise the control block and become the producer.
  // Returns false if capacity is not a power of two >= 64 or mem is misaligned.
  bool init(void* mem, std::size_t capacity) noexcept {
    if (!mem || !std::has_single_bit(capacity) || capacity < min_capacity ||
        capacity > max_capacity ||
        reinterpret_cast<std::uintptr_t>(mem) % slot != 0)
      return false;
    auto* c = new (mem) Control;
    c->capacity = capacity;
    c->head.store(0, std::memory_order_relaxed);
    c->tail.store(0, std::memory_order_relaxed);
    c->skip_to.store(0, std::memory_order_relaxed);
    // Publish capacity & zeroed state to a later attach() on another thread
    // (callers hand over the memory through their own synchronisation).
    std::atomic_thread_fence(std::memory_order_release);
    return bind(mem);
  }

  // Attach to memory initialised by init(); loads current positions.
  bool attach(void* mem) noexcept {
    if (!mem || reinterpret_cast<std::uintptr_t>(mem) % slot != 0) return false;
    auto* c = static_cast<Control*>(mem);
    if (!std::has_single_bit(c->capacity) || c->capacity < min_capacity ||
        c->capacity > max_capacity)
      return false;
    return bind(mem);
  }

  // ---- producer ----------------------------------------------------------

  // Claims `total_len` bytes (header included). Writes the len field and
  // returns a pointer to the record start; the caller writes type at offset 4
  // and the payload from offset 8, then calls commit(). Returns nullptr if the
  // ring is full, total_len < 8, or total_len > capacity/2.
  std::byte* try_claim(std::size_t total_len) noexcept {
    if (total_len < header_size || total_len > cap_ / 2) return nullptr;
    const std::uint64_t size = align8(total_len);
    const std::size_t off = static_cast<std::size_t>(head_ & mask_);
    const std::uint64_t to_end = cap_ - off;
    const std::uint64_t pad = to_end < size ? to_end : 0;
    const std::uint64_t needed = pad + size;
    if (cap_ - (head_ - cached_tail_) < needed) {
      // Looks full: re-read the consumer's tail.
      cached_tail_ = ctrl_->tail.load(std::memory_order_acquire);
      if (cap_ - (head_ - cached_tail_) < needed) return nullptr;
    }
    if (pad != 0) {
      write_hdr(off, static_cast<std::uint32_t>(pad), padding_type);
      head_ += pad;
    }
    std::byte* rec = data_ + (head_ & mask_);
    const auto len = static_cast<std::uint32_t>(total_len);
    std::memcpy(rec, &len, 4);
    pending_end_ = head_ + size;
    return rec;
  }

  // Publishes the record (and any preceding padding) claimed by try_claim().
  void commit() noexcept {
    head_ = pending_end_;
    ctrl_->head.store(head_, std::memory_order_release);
  }

  // DropOldest support. Drops the oldest committed, unconsumed record (plus any
  // padding in front of it) by PUBLISHING `skip_to`; the consumer applies it at
  // its next peek() and only then advances tail, so the space becomes
  // claimable after that peek() (memory the consumer may be reading is never
  // reused). Records are committed-and-immutable until the consumer passes
  // them, so reading their len here is safe.
  //   Dropped: one record was dropped; retry try_claim (it may still fail until
  //            the consumer reacts).
  //   Pending: a previous drop has not been applied by the consumer yet; NOTHING
  //            was dropped. Retry try_claim, do not drop more.
  //   Empty:   no committed record to drop (the claim can never succeed by
  //            dropping, e.g. a record held by the consumer fills the ring).
  // Intended loop (bound the retries as appropriate):
  //   while (!(p = try_claim(n))) {
  //     if (drop_oldest() == DropResult::Empty) fail();
  //     platform::cpu_relax();   // Dropped or Pending: wait for the consumer
  //   }
  // One full-ring event therefore costs at most one old record.
  DropResult drop_oldest() noexcept {
    std::uint64_t pos = ctrl_->tail.load(std::memory_order_acquire);
    cached_tail_ = pos;
    if (last_skip_ > pos) return DropResult::Pending;
    for (;;) {
      if (pos >= head_) return DropResult::Empty;  // head_ is our own value
      std::uint32_t len, type;
      const std::byte* r = data_ + (pos & mask_);
      std::memcpy(&len, r, 4);
      std::memcpy(&type, r + 4, 4);
      pos += align8(len);
      if (type != padding_type) break;
    }
    last_skip_ = pos;
    ctrl_->skip_to.store(pos, std::memory_order_release);
    return DropResult::Dropped;
  }

  // ---- consumer ----------------------------------------------------------

  // Returns the oldest record including its 8-byte header (exactly `len`
  // bytes), or an empty span. Wrap padding is skipped transparently, and a
  // pending drop_oldest() request is applied here. Calling peek() again before
  // release() returns the same record.
  std::span<const std::byte> peek() noexcept {
    if (peeked_ != 0) return {data_ + (tail_ & mask_), cur_len_};
    const std::uint64_t skip = ctrl_->skip_to.load(std::memory_order_acquire);
    bool moved = false;
    if (skip > tail_) {
      tail_ = skip;
      moved = true;
    }
    for (;;) {
      // >= (not ==): a skip_to jump can leave tail_ ahead of a stale cache.
      if (tail_ >= cached_head_) {
        cached_head_ = ctrl_->head.load(std::memory_order_acquire);
        if (tail_ >= cached_head_) break;
      }
      const std::byte* r = data_ + (tail_ & mask_);
      std::uint32_t len, type;
      std::memcpy(&len, r, 4);
      std::memcpy(&type, r + 4, 4);
      if (type == padding_type) {
        tail_ += len;
        moved = true;
        continue;
      }
      if (moved) ctrl_->tail.store(tail_, std::memory_order_release);
      cur_len_ = len;
      peeked_ = align8(len);
      return {r, len};
    }
    if (moved) ctrl_->tail.store(tail_, std::memory_order_release);
    return {};
  }

  // Releases the record returned by peek(). No-op if nothing is peeked.
  void release() noexcept {
    if (peeked_ == 0) return;
    tail_ += peeked_;
    peeked_ = 0;
    ctrl_->tail.store(tail_, std::memory_order_release);
  }

  std::size_t capacity() const noexcept { return cap_; }

 private:
  struct Control {
    alignas(slot) std::atomic<std::uint64_t> head;     // producer-written
    alignas(slot) std::atomic<std::uint64_t> tail;     // consumer-written
    alignas(slot) std::atomic<std::uint64_t> skip_to;  // producer-written
    alignas(slot) std::uint64_t capacity;              // read-only after init
  };
  static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
  static_assert(sizeof(Control) % slot == 0);

  static constexpr std::uint64_t align8(std::uint64_t n) noexcept {
    return (n + 7) & ~std::uint64_t{7};
  }

  bool bind(void* mem) noexcept {
    ctrl_ = static_cast<Control*>(mem);
    data_ = static_cast<std::byte*>(mem) + sizeof(Control);
    cap_ = ctrl_->capacity;
    mask_ = cap_ - 1;
    head_ = cached_head_ = ctrl_->head.load(std::memory_order_acquire);
    tail_ = cached_tail_ = ctrl_->tail.load(std::memory_order_acquire);
    last_skip_ = ctrl_->skip_to.load(std::memory_order_acquire);
    peeked_ = 0;
    return true;
  }

  void write_hdr(std::size_t off, std::uint32_t len, std::uint32_t type) noexcept {
    std::memcpy(data_ + off, &len, 4);
    std::memcpy(data_ + off + 4, &type, 4);
  }

  Control* ctrl_ = nullptr;
  std::byte* data_ = nullptr;
  std::uint64_t cap_ = 0;
  std::uint64_t mask_ = 0;
  // producer-local
  std::uint64_t head_ = 0;
  std::uint64_t cached_tail_ = 0;
  std::uint64_t pending_end_ = 0;
  std::uint64_t last_skip_ = 0;
  // consumer-local
  std::uint64_t tail_ = 0;
  std::uint64_t cached_head_ = 0;
  std::uint64_t peeked_ = 0;
  std::uint32_t cur_len_ = 0;
};

}  // namespace hsmsg::ring
