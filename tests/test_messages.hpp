#pragma once
// Test-only messages. hsmsg itself contains no application message types.
#include <cstdint>

namespace testmsg {

struct Ping {
  static constexpr std::uint32_t type_id = 1;
  std::uint64_t seq;
};
struct Pong {
  static constexpr std::uint32_t type_id = 2;
  std::uint64_t seq;
};
struct Data {
  static constexpr std::uint32_t type_id = 3;
  std::uint64_t seq;
  char pad[40];
};
// Never part of the test protocol: used to inject unknown type ids.
struct Rogue {
  static constexpr std::uint32_t type_id = 99;
  std::uint64_t v;
};

}  // namespace testmsg
