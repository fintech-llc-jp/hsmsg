#pragma once

#include <optional>

namespace hsmsg::platform {

struct ThreadConfig {
  std::optional<int> cpu{};         // pin to this CPU (Linux only)
  std::optional<int> rt_priority{}; // SCHED_FIFO priority (Linux only)
  const char* name = nullptr;      // thread name (truncated to 15 chars on Linux)
};

// Applies the config to the calling thread. Never throws.
// Returns true if everything requested was applied; false otherwise
// (always false on macOS when cpu/rt_priority is requested; name and a
// user-interactive QoS hint are still applied there on a best-effort basis).
bool apply(const ThreadConfig& cfg) noexcept;

}  // namespace hsmsg::platform
