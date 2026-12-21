#include "hsmsg/shm/shm_segment.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>

namespace hsmsg::shm {
namespace {

[[noreturn]] void throw_errno(int err, const char* what) {
  throw std::system_error(err, std::generic_category(), what);
}

}  // namespace

void ShmSegment::validate_name(std::string_view name) {
  if (name.size() < 2 || name[0] != '/')
    throw std::invalid_argument("shm name must start with '/' and be non-empty");
  if (name.size() > max_name_length)
    throw std::invalid_argument("shm name longer than 31 characters (incl. '/')");
  if (name.find('/', 1) != std::string_view::npos)
    throw std::invalid_argument("shm name must not contain '/' after the first char");
}

bool ShmSegment::unlink(std::string_view name) noexcept {
  const std::string n(name);
  return ::shm_unlink(n.c_str()) == 0;
}

ShmSegment ShmSegment::create(std::string_view name, std::size_t bytes) {
  validate_name(name);
  if (bytes == 0) throw std::invalid_argument("shm segment size must be > 0");
  const std::string n(name);
  ::shm_unlink(n.c_str());  // stale segment from a crashed run; ENOENT is fine
  const int fd = ::shm_open(n.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
  if (fd < 0) throw_errno(errno, "shm_open(create)");
  if (::ftruncate(fd, static_cast<off_t>(bytes)) != 0) {
    const int e = errno;
    ::close(fd);
    ::shm_unlink(n.c_str());
    throw_errno(e, "ftruncate");
  }
  void* p = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  const int e = errno;
  ::close(fd);
  if (p == MAP_FAILED) {
    ::shm_unlink(n.c_str());
    throw_errno(e, "mmap");
  }
  ShmSegment s;
  s.addr_ = p;
  s.size_ = s.map_len_ = bytes;
  s.owner_ = true;
  s.name_ = n;
  return s;
}

ShmSegment ShmSegment::open(std::string_view name, std::chrono::nanoseconds timeout) {
  validate_name(name);
  const std::string n(name);
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  for (;;) {
    const int fd = ::shm_open(n.c_str(), O_RDWR, 0);
    int err = 0;
    if (fd >= 0) {
      struct stat st {};
      if (::fstat(fd, &st) != 0) {
        err = errno;
        ::close(fd);
        throw_errno(err, "fstat");
      }
      if (st.st_size > 0) {  // creator has ftruncate'd: safe to map
        const auto len = static_cast<std::size_t>(st.st_size);
        void* p = ::mmap(nullptr, len, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        const int e = errno;
        ::close(fd);
        if (p == MAP_FAILED) throw_errno(e, "mmap");
        ShmSegment s;
        s.addr_ = p;
        s.size_ = s.map_len_ = len;
        s.owner_ = false;
        s.name_ = n;
        return s;
      }
      ::close(fd);  // created but not sized yet
      err = EAGAIN;
    } else {
      err = errno;
      if (err != ENOENT) throw_errno(err, "shm_open(open)");
    }
    if (std::chrono::steady_clock::now() >= deadline)
      throw_errno(err == EAGAIN ? ETIMEDOUT : err, "shm open timed out");
    std::this_thread::sleep_for(std::chrono::microseconds(200));
  }
}

void ShmSegment::reset() noexcept {
  if (addr_) ::munmap(addr_, map_len_);
  if (owner_ && !name_.empty()) ::shm_unlink(name_.c_str());
  addr_ = nullptr;
  size_ = map_len_ = 0;
  owner_ = false;
  name_.clear();
}

}  // namespace hsmsg::shm
