# hsmsg M0 design (short)

Source: "C++低遅延トレーディング基盤 設計・開発計画" (claude.ai/artifact/Br9zqX8rH8M1RhUfFbghsF). hsmsg = High Speed MeSsaGing.

## Intent
Standalone messaging base for a low-latency trading stack: a type-safe bidirectional `Endpoint`, fast mode = two one-way SPSC rings in shared memory forming a duplex channel, same interface over TCP/IP to other hosts, optional thread CPU pinning. Separate repo from the rest of the stack (`lowlat-stack`, later).

## Goals
- C++20, CMake + Ninja, builds on macOS (Apple clang / Homebrew LLVM) and Linux (GCC / Clang).
- GitHub Actions CI on macOS and Linux (build + tests).
- `hsmsg::platform` absorbs OS differences: cache line 128 (Apple Silicon) / 64 (x86); no futex on macOS (busy-poll, optionally `os_sync_wait_on_address`); kqueue vs epoll; CPU pinning applied on Linux only (accepted and ignored on macOS).
- Protocol-generic: `Endpoint<Protocol, Transport>`; protocol = list of sendable types + list of receivable types; unsendable sends and unhandled receive types are compile errors.

## Non-goals (M0)
- Trading message types / SBE schema (live in `lowlat-stack`; hsmsg tests use test-only messages).
- Kernel bypass, UDP multicast, MPMC/Disruptor rings, latency measurement (Linux, later).

## Constraints / decisions (user-approved)
- Dependencies: Homebrew `cmake` + `ninja` only. In-repo test harness. No vcpkg, GoogleTest, Benchmark, sbe-tool.
- M0 messages are fixed-layout trivially-copyable structs with a small header (length, type id); SBE codegen is a `lowlat-stack` concern.
- Layout: `include/hsmsg/{platform,ring,...}`, `tests/`, `.github/workflows/ci.yml`; namespace `hsmsg`.

## Approaches
Transport via concept + template (no virtuals); URI-based runtime choice via `std::variant` visited once at startup. Alternative (virtual transport interface) rejected: vcall in hot path.

## Left to builder
Ring record format details, shm segment header, TCP framing/reconnect (M0: framing + basic send/poll, sequence-based resend deferred), exact CI matrix.
