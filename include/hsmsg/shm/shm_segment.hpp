#pragma once

// RAII POSIX shared-memory segment (shm_open + mmap), macOS and Linux.
//
// Names must start with '/' and be at most 31 characters INCLUDING the leading
// '/' (macOS limit). Longer / malformed names throw std::invalid_argument.
// Failing shm_open/ftruncate/mmap calls throw std::system_error.
//
// create(): makes a fresh segment (any stale segment of that name is unlinked
// first, then O_EXCL create) and owns it: the destructor unmaps AND unlinks.
// open():   maps an existing segment; the destructor only unmaps.

#include <chrono>
#include <cstddef>
#include <string>
#include <utility>
#include <string_view>

namespace hsmsg::shm {

inline constexpr std::size_t max_name_length = 31;  // including leading '/'

class ShmSegment {
 public:
  ShmSegment() = default;
  ShmSegment(const ShmSegment&) = delete;
  ShmSegment& operator=(const ShmSegment&) = delete;
  ShmSegment(ShmSegment&& o) noexcept { swap(o); }
  ShmSegment& operator=(ShmSegment&& o) noexcept {
    if (this != &o) {
      reset();
      swap(o);
    }
    return *this;
  }
  ~ShmSegment() { reset(); }

  // Server side. `bytes` is rounded up by the OS to whole pages; size() reports
  // the requested size. The mapping is zero-filled.
  static ShmSegment create(std::string_view name, std::size_t bytes);

  // Client side. Retries while the segment does not exist yet or has not been
  // sized yet (creator between shm_open and ftruncate), until `timeout`.
  // Throws std::system_error (ENOENT / ETIMEDOUT-like) on expiry.
  static ShmSegment open(std::string_view name,
                         std::chrono::nanoseconds timeout = std::chrono::seconds(1));

  // Removes the name. Returns true if it existed. Never throws.
  static bool unlink(std::string_view name) noexcept;

  // Throws std::invalid_argument if the name is not acceptable.
  static void validate_name(std::string_view name);

  void* data() const noexcept { return addr_; }
  std::size_t size() const noexcept { return size_; }
  const std::string& name() const noexcept { return name_; }
  bool valid() const noexcept { return addr_ != nullptr; }

 private:
  void reset() noexcept;
  void swap(ShmSegment& o) noexcept {
    std::swap(addr_, o.addr_);
    std::swap(size_, o.size_);
    std::swap(map_len_, o.map_len_);
    std::swap(owner_, o.owner_);
    name_.swap(o.name_);
  }

  void* addr_ = nullptr;
  std::size_t size_ = 0;
  std::size_t map_len_ = 0;
  bool owner_ = false;
  std::string name_;
};

}  // namespace hsmsg::shm
