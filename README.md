# hsmsg — High Speed MeSsaGing

A header-mostly C++20 library for low-latency point-to-point messaging between
two peers over a shared-memory SPSC ring (same host) or a TCP connection,
behind one compile-time `Endpoint<Protocol, Side, Transport>` API. Messages are
fixed-layout structs filled in place in the transport's memory (zero-copy send);
the transport is chosen once from a URI at start-up, so the hot loop has no
virtual calls. Targets macOS (Apple clang) and Linux (gcc, clang).

## Build and test

Requires only CMake >= 3.25 and Ninja.

```sh
cmake --preset macos-release      # or macos-debug / linux-debug / linux-release
cmake --build --preset macos-release
ctest --preset macos-release      # 7 suites
```

Linux-only sanitizer presets (`CXX=clang++ cmake --preset ...` selects the compiler):

```sh
cmake --preset linux-asan && cmake --build --preset linux-asan && ctest --preset linux-asan  # ASan+UBSan
cmake --preset linux-tsan && cmake --build --preset linux-tsan && ctest --preset linux-tsan  # TSan
```

Builds use `-Wall -Wextra -Wpedantic -Werror`. CI (`.github/workflows/ci.yml`)
runs macOS (debug/release) and Linux gcc+clang (debug/release/asan/tsan).

## Layout

```
include/hsmsg/
  platform/   cache line, clock, cpu_relax, wait, Poller, ThreadConfig
  ring/       SpscRing (lock-free, variable-size records)
  shm/        ShmSegment, ShmDuplex (two rings in one POSIX shm segment)
  tcp/        TcpDuplex (length-framed TCP)
  endpoint.hpp, protocol.hpp   typed send/poll over any transport
  connect.hpp                  open(uri, Side, schema_id, version) -> AnyTransport
  worker.hpp                   dedicated thread with optional pinning
src/          platform, shm and tcp compiled parts
tests/        in-repo test harness (hsmsg_test.hpp) and test-only messages
```

## Usage sketch

```cpp
#include "hsmsg/connect.hpp"
#include "hsmsg/endpoint.hpp"
#include "hsmsg/overloaded.hpp"

using P = hsmsg::Protocol<hsmsg::TypeList<Ping>, hsmsg::TypeList<Pong>>;  // client sends Ping, receives Pong

hsmsg::AnyTransport any = hsmsg::open("shm://orders?ring=4MiB", hsmsg::Side::Client, schema_id, version);
std::visit([&](auto& t) {
  hsmsg::Endpoint<P, hsmsg::Side::Client, std::decay_t<decltype(t)>> ep(std::move(t));
  ep.template send<Ping>([](Ping& m) { m.seq = 1; });
  for (;;) ep.poll(hsmsg::overloaded{[](const Pong& m) { /* handle */ }});
}, any);
```

URIs: `shm://NAME[?ring=SIZE]` (SIZE power of two, e.g. `1MiB`; server creates,
client attaches) and `tcp://HOST:PORT` (server listens, client connects).
See `tests/connect_test.cpp` for a complete round trip.

## Platform notes

- Cache line: 128 bytes on Apple Silicon, 64 elsewhere (ring layout follows).
- macOS has no futex: blocking waits are busy-poll + yield; Linux uses futex.
- Poller: kqueue on macOS, epoll on Linux.
- CPU pinning / RT priority (`ThreadConfig`) is applied on Linux only; on macOS
  it is accepted and ignored (`Worker::pinned()` reports false).
- macOS limits POSIX shm names to 31 characters including the leading `/`.
- Message schemas (SBE) will live in the future `lowlat-stack` repo; hsmsg
  tests use test-only messages (`tests/test_messages.hpp`).
- TCP sequence numbers / resend are deferred (not implemented).

## Known limitations

- Ring `DropOldest` overflow policy requires the consumer not to hold a peeked record.
- IPv4 only (no IPv6 literals).
- TCP accept is one-shot: a server accepts a single connection.
- GCC's TSan cannot model `atomic_thread_fence` (`SpscRing::init`); the
  `linux-tsan` preset demotes that diagnostic (`-Wno-error=tsan`).
