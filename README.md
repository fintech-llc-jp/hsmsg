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
ctest --preset macos-release
```

Linux-only sanitizer presets (`CXX=clang++ cmake --preset ...` selects the compiler):

```sh
cmake --preset linux-asan && cmake --build --preset linux-asan && ctest --preset linux-asan  # ASan+UBSan
cmake --preset linux-tsan && cmake --build --preset linux-tsan && ctest --preset linux-tsan  # TSan
```

When hsmsg is the top-level project, builds use `-Wall -Wextra -Wpedantic
-Werror` (not imposed on a parent project that pulls hsmsg in via
`add_subdirectory`/FetchContent). The release presets add `-march=native`
(Linux) / `-mcpu=native` (macOS): those binaries are tuned for, and may only
run on, the build machine's CPU — do not ship them elsewhere. CI (`.github/workflows/ci.yml`)
runs macOS (debug/release) and Linux gcc+clang (debug/release/asan/tsan).

## Layout

```
include/hsmsg/
  platform/   cache line, clock, cpu_relax, wait, Poller, ThreadConfig
  ring/       SpscRing (lock-free, variable-size records)
  shm/        ShmSegment, ShmDuplex (two rings in one POSIX shm segment)
  tcp/        TcpDuplex (length-framed TCP)
  endpoint.hpp, protocol.hpp   typed send/poll over any transport
  connect.hpp                  open(uri, Side, schema_id, version[, OpenOptions]) -> AnyTransport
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

`open()` takes an optional `hsmsg::OpenOptions`:

| field     | default  | meaning |
|-----------|----------|---------|
| `timeout` | 30 s     | bounds TCP accept (server) / connect + handshake (client) and shm attach (client waits for the segment); overrides `tcp.timeout` |
| `policy`  | `Block`  | shm full-ring policy: `Block`, `Fail`, `DropOldest` |
| `shm`     | `{1 s, 0}` | `ShmOptions{block_timeout, drop_wait}` for `policy` |
| `tcp`     | defaults | `TcpOptions` `tx_capacity` / `max_frame` |

A TCP client facing a closed port fails at once (ECONNREFUSED; no retry), so
start the server first. The shm server never waits.

### Full-ring policies (shm)

- `Block` busy-spins (`cpu_relax`, no sleeping / futex) until space appears or
  `block_timeout` passes, then `try_claim` returns nullptr.
- `Fail` returns nullptr at once.
- `DropOldest` asks the consumer to drop the oldest unread record (at most one
  per full-ring event), retries for at most `drop_wait` (default 0), then
  returns nullptr. Only the consumer advances the ring tail: it applies the drop
  at its next `peek()` while holding no record. So with an idle or dead
  consumer — or one that sits on a peeked record — `DropOldest` returns nullptr
  and the *newest* message is lost; with `drop_wait = 0` this also happens for
  the send that first hits a full ring with a live consumer. Give `drop_wait` a
  small budget if the consumer is live. A producer-side tail CAS (true
  drop-without-consumer) is planned for M1.

### Heartbeat (shm)

`ShmDuplex::is_connected(timeout)` reports whether the *peer's* heartbeat
changed within `timeout`. Nothing beats implicitly: each side must call
`ShmDuplex::beat()` periodically (e.g. from its poll loop) for this to work.

## Platform notes

- Cache line: 128 bytes on Apple Silicon, 64 elsewhere (ring layout follows).
- `platform::wait_on`/`wake` (futex on Linux, busy-poll + yield on macOS) exist
  but no transport uses them yet: `Block` busy-spins.
- Poller: kqueue on macOS, epoll on Linux.
- CPU pinning / RT priority (`ThreadConfig`) is applied on Linux only; on macOS
  it is accepted and ignored (`Worker::pinned()` reports false).
- macOS limits POSIX shm names to 31 characters including the leading `/`.
- Message schemas (SBE) live in the application repos (the trading messages in
  `hsmatch`); hsmsg tests use test-only messages (`tests/test_messages.hpp`).
- The shared-memory layout is specified byte by byte in
  [`docs/shm-abi.md`](docs/shm-abi.md) so non-C++ peers (e.g. Java) can attach;
  `tests/shm_abi_test.cpp` checks the implementation against it.
- TCP sequence numbers / resend are deferred (not implemented).

## Known limitations

- `DropOldest` cannot drop without the consumer (see above): an idle/dead
  consumer means nullptr after `drop_wait`.
- IPv4 only (no IPv6 literals).
- TCP accept is one-shot: a server accepts a single connection.
- The ring consumer validates record headers read from shared memory; a corrupt
  header makes `peek()` return empty forever (`ShmDuplex::rx_broken()`).

## License

Apache-2.0, see `LICENSE` and `NOTICE`.
