#pragma once

#include <cstddef>

namespace hsmsg::platform {

// Apple Silicon has 128-byte cache lines; x86 (and other targets) use 64.
#if defined(__APPLE__) && defined(__aarch64__)
inline constexpr std::size_t cache_line = 128;
#else
inline constexpr std::size_t cache_line = 64;
#endif

}  // namespace hsmsg::platform
