#pragma once

#include <cstdint>
#include <chrono>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#endif
#if defined(__APPLE__)
#include <mach/mach_time.h>
#endif

namespace hsmsg::platform {

// Raw hardware tick counter (rdtsc on x86, cntvct_el0 on arm64;
// mach_absolute_time on macOS). Unit is
// platform-specific; use only for relative, low-overhead timestamps.
inline std::uint64_t now_ticks() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  return __rdtsc();
#elif defined(__APPLE__)
  // On Apple Silicon this is the cntvct_el0 counter, read via the supported
  // commpage path (raw mrs reads can be trapped/emulated in sandboxes).
  return mach_absolute_time();
#elif defined(__aarch64__)
  std::uint64_t v;
  asm volatile("isb; mrs %0, cntvct_el0" : "=r"(v)::"memory");
  return v;
#else
  return static_cast<std::uint64_t>(
      std::chrono::steady_clock::now().time_since_epoch().count());
#endif
}

}  // namespace hsmsg::platform
