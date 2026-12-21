# M0 deferred items (carry into M1)

Collected from per-task and final reviews. None block M0.

## Robustness / semantics
- DropOldest: with an idle/dead consumer the send returns nullptr (newest lost) because only the consumer may advance tail. Planned: producer-side CAS on tail when the consumer holds no peeked record.
- Shared-memory peer is trusted beyond record headers: `skip_to` / `head` are not validated against a corrupting peer; the producer-side drop walk trusts header lengths (a len-0 padding header could loop).
- Replaced server's destructor can unlink its successor's segment name (compare st_dev/st_ino before unlink); a stale segment can be attached before a new server's create().
- Nothing prevents a second client attaching to the same shm segment (two consumers on one SPSC ring).
- TCP: `max_frame` is not exchanged in the handshake; a failed send discards unread incoming data / EOF stops tx; accept() closes the listener after one connection; CLOEXEC is set non-atomically; each commit copies twice and makes a syscall; `is_connected()` costs a recv(MSG_PEEK).
- Endpoint reports an oversized message as "full" (`send_full`) instead of a distinct error.
- Futex `wait_on`/`wake` are unused by any transport (Block busy-spins); a shm use would need the non-PRIVATE futex variant.
- Sequence-number resend after TCP reconnect (deferred by decision).
- Bad shm names throw `std::invalid_argument` (brief said system_error/runtime_error).

## Tests / CI
- `name_length_limit` and one shm test use fixed, non-unique segment names.
- `peek_flushes_tx_while_frame_held` is weak; `drops()` counts drop requests.
- CI has never run on real GitHub runners or x86_64: watch TSan (`vm.mmap_rnd_bits`) and ASan on ubuntu-latest.
- Latency numbers are Linux-only work (not started).

## API / docs polish
- Document generic-lambda catch-all handlers and UnknownMessage interaction; behaviour when fill/handler throws; UnknownMessage-handled records are not counted in stats.
- `hsmsg::open` shadows `::open`; worker exceptions are swallowed (only `failed()`); no tcp-server `open()` test.

- Java (SlowPath) peer: only the ABI spec (`docs/shm-abi.md`) exists; no Java
  implementation, minimum Java version, or macOS `shm_open` access (Panama/JNI) is
  decided yet. ABI is v0 (pre-release); a layout change must change `magic`.
