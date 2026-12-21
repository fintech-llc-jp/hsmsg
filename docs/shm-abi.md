# hsmsg shared-memory ABI (normative)

This document defines the byte-level layout and protocol of an hsmsg shared-memory
duplex channel (`shm://`). It is written so that a non-C++ peer (for example a
Java process) can read and write a channel that a C++ `ShmDuplex` created, and so
that the C++ implementation can be checked against it
(`tests/shm_abi_test.cpp` re-implements this spec on raw bytes and talks to
`ShmDuplex` in both directions).

**Status: ABI v0 (pre-release).** The layout may change before the first
release. Any layout change MUST change `magic` (see 2.1) so old and new peers
refuse each other instead of misreading memory.

The key words MUST / MUST NOT / MAY are used as in RFC 2119.

## 1. Conventions

- **Byte order:** little-endian. Every multi-byte integer in the segment is a
  little-endian unsigned integer. (Supported hosts, x86-64 and arm64, are
  little-endian; a big-endian host is not supported.)
- **Sizes:** `u32` = 4 bytes, `u64` = 8 bytes. All offsets are bytes from the start
  of the object they are relative to.
- **Alignment unit `SLOT` = 128 bytes**, on every platform (this is deliberately
  not the CPU cache-line size: it is 128 even where the cache line is 64, so the
  layout is identical on x86-64, Linux arm64 and Apple Silicon).
- **Atomic fields** are 8-byte aligned `u64` accessed with the stated ordering
  (acquire load / release store / release fetch-add). In Java use `VarHandle`
  `getAcquire` / `setRelease` / `getAndAddRelease` on a `MemorySegment`; plain
  reads or writes of these fields are not allowed.

## 2. Segment

A channel is one POSIX shared-memory object holding a header and two rings:

```
offset 0                 ShmHeader                 384 bytes (3 * SLOT)
offset 384               ring 0                    RING_BYTES(capacity)
offset 384 + RING_BYTES  ring 1                    RING_BYTES(capacity)
total size               384 + 2 * RING_BYTES(capacity)

RING_BYTES(capacity) = round_up(512 + capacity, 128)
```

`capacity` is the ring data size in bytes: a power of two with
`64 <= capacity <= 2^32`.

### 2.1 ShmHeader (offset 0, 384 bytes)

| Offset | Size | Field | Access | Meaning |
|-------:|-----:|-------|--------|---------|
| 0   | 8 | `magic`          | u64, acquire/release | `0x48534D5347304D31`. **Written last** by the server (release). `0` means "not yet initialised". |
| 8   | 4 | `schema_id`      | u32, plain | Application message-schema id. |
| 12  | 4 | `schema_version` | u32, plain | Application message-schema version. |
| 16  | 8 | `ring_capacity`  | u64, plain | `capacity` of each ring. |
| 24  | 104 | (padding)      | - | MUST be ignored. |
| 128 | 8 | `heartbeat[0]`   | u64, atomic | Server heartbeat counter. |
| 136 | 120 | (padding)      | - | MUST be ignored. |
| 256 | 8 | `heartbeat[1]`   | u64, atomic | Client heartbeat counter. |
| 264 | 120 | (padding)      | - | MUST be ignored. |

`magic` as stored in memory is the byte sequence `31 4D 30 47 53 4D 53 48`
(ASCII `1M0GSMSH`; read as a little-endian `u64` it spells `HSMSG0M1`).

### 2.2 Roles and ring ownership

- The **server** creates and initialises the segment. The **client** attaches.
- Server transmit ring = **ring 0**, server receive ring = **ring 1**.
  Client transmit ring = **ring 1**, client receive ring = **ring 0**.
- Each ring is single-producer / single-consumer: exactly one thread of one
  process produces into it and exactly one thread of the other process consumes
  from it. The ABI gives no protection against a second client.
- Only the server writes the header (apart from the heartbeat counters, which
  each side writes for itself).

### 2.3 Creating (server)

1. Create the object, size it to the total size above (the new mapping is
   zero-filled), and map it read-write.
2. Write `schema_id`, `schema_version`, `ring_capacity`, both heartbeat
   counters (`0`).
3. Initialise both rings (section 3.1).
4. Store `magic` with **release** ordering. Nothing may be written to the header
   or rings after this by the server except as a normal producer/consumer.

The C++ server uses `shm_open(name, O_CREAT|O_EXCL|O_RDWR, 0600)` after unlinking
any stale object of the same name, then `ftruncate`. It unlinks the name when it
closes.

### 2.4 Attaching (client)

1. Wait until the object exists and its size is non-zero; map it.
2. Require size >= 384, then poll `magic` with **acquire** loads until it equals
   `0x48534D5347304D31`. If it is non-zero and different, the peer speaks another
   ABI: fail. If it is still `0` at the deadline: fail.
3. Require `schema_id` and `schema_version` to equal the values the client
   expects, else fail.
4. Read `ring_capacity`; require a power of two in `[64, 2^32]` and
   `size >= 384 + 2 * RING_BYTES(capacity)`, else fail.
5. Bind the rings (section 3.1, attach).

### 2.5 Naming

- C++ name rule: starts with `/`, then 1-30 characters with no further `/`
  (31 total including the `/`, the macOS limit).
- On Linux the object is the file `/dev/shm/<name without leading '/'>` and can be
  opened and memory-mapped with ordinary file APIs.
- On macOS the object is **not** visible in the filesystem; it must be opened
  with `shm_open(3)` and then mapped (`mmap`). A non-C++ peer therefore needs
  native access to `shm_open` there (for Java: the Foreign Function & Memory
  API, `java.lang.foreign`, or JNI).

### 2.6 Heartbeat

`heartbeat[0]` belongs to the server, `heartbeat[1]` to the client. A peer that
wants to be seen alive periodically does a release fetch-add of 1 on its own
counter. A peer judges liveness by observing that the *other* counter changed
within its timeout (acquire load). Nothing increments the counter implicitly.

## 3. Ring

A ring is a control block followed by its data area:

```
offset 0     control block   512 bytes
offset 512   data area       capacity bytes
```

### 3.1 Control block (512 bytes)

| Offset | Size | Field | Written by | Meaning |
|-------:|-----:|-------|------------|---------|
| 0   | 8 | `head`     | producer | Total bytes ever committed. Release store. |
| 128 | 8 | `tail`     | consumer | Total bytes ever consumed. Release store. |
| 256 | 8 | `skip_to`  | producer | Drop-oldest request (section 3.5). `0` = none. Release store. |
| 384 | 8 | `capacity` | server at init | Same value as `ring_capacity`; read-only afterwards. |

All other bytes of the block are padding and MUST be ignored. The block starts
at a 128-byte-aligned address (the segment offsets above guarantee this).

**Init (server):** `head = tail = skip_to = 0`, `capacity` set; the ring is
published to the client by the later release store of `magic`.
**Attach (either role on a ring it did not init):** read `capacity`
(must be a power of two in `[64, 2^32]`), then load `head`, `tail`, `skip_to`
(acquire) as starting positions.

`head`, `tail`, `skip_to` are monotonically increasing 64-bit byte counts (they
do not wrap in practice). The data-area offset of a position `p` is
`p & (capacity - 1)`. `head - tail` is the number of bytes in use and never
exceeds `capacity`.

### 3.2 Record

Records are 8-byte aligned and never straddle the end of the data area:

```
+0  u32 len    total record length INCLUDING this 8-byte header (unpadded)
+4  u32 type   caller-defined message type; 0xFFFFFFFF is reserved (padding)
+8  ...        payload (len - 8 bytes)
```

A record occupies `align8(len)` bytes of the ring, where
`align8(n) = (n + 7) & ~7`. A valid record has `8 <= len <= capacity / 2`.

The ring only transports opaque records; the meaning of `type` and the payload
belongs to the application schema selected by `schema_id` / `schema_version`.

### 3.3 Produce (producer side)

Producer keeps `head` locally (it is the only writer of `head`). To append a
record of total length `L` (`8 <= L <= capacity/2`):

1. `size = align8(L)`; `to_end = capacity - (head & (capacity-1))`;
   `pad = (to_end < size) ? to_end : 0`; `needed = pad + size`.
2. Free space is `capacity - (head - tail)`, with `tail` loaded **acquire**
   (a cached value may be used and refreshed when space looks insufficient).
   If free space `< needed`, the ring is full: apply the full-ring policy
   (section 3.5) or fail.
3. If `pad != 0`: write a padding record at the current offset:
   `len = pad`, `type = 0xFFFFFFFF` (no payload), then `head += pad`.
   Padding always runs exactly to the end of the data area.
4. Write `len = L` (u32) at the current offset, then `type` and the payload.
5. `head += size`, then store `head` with **release**. This publishes the
   record and any preceding padding together; the consumer MUST NOT see
   either before this store.

### 3.4 Consume (consumer side)

Consumer keeps `tail` locally (it is the only writer of `tail`, apart from the
drop rule below).

`peek`:
1. If a record is currently held (peeked and not released), return it again.
2. Load `skip_to` (acquire). If `skip_to > tail`: `tail = skip_to` (apply the
   drop, section 3.5) and remember to publish `tail`.
3. Loop: if `tail >= head_seen`, reload `head` (acquire); if still
   `tail >= head`, the ring is empty: publish `tail` if it moved, return empty.
4. Read `len`, `type` at offset `tail & (capacity-1)`; `to_end = capacity - offset`.
   - If `type == 0xFFFFFFFF` (padding): require `len >= 8` and `len == to_end`;
     `tail += len`; remember to publish `tail`; continue the loop.
   - Otherwise require `8 <= len <= capacity/2` and `align8(len) <= to_end`.
     Publish `tail` if it moved, then return the record (`len` bytes).
5. A header that fails these checks means the ring is corrupt: the consumer
   MUST stop reading that ring permanently (the C++ implementation reports
   `rx_broken()`) and MUST NOT read out of bounds.

`release`: `tail += align8(len)`; store `tail` with **release** (this is what
frees the record's memory for the producer to reuse).

A consumer MUST copy or fully process a record before `release`; the bytes may be
overwritten right after.

### 3.5 Full ring and drop-oldest

When the ring is full the producer may (policy chosen by the application)
block/spin with a timeout, fail immediately, or request **drop-oldest**. Only
the consumer ever writes `tail`, so a drop is a *request* by the producer:

1. The producer observes the ring full with a fresh acquire load of `tail` and
   no earlier request pending (`last_skip <= tail`).
2. It walks from `tail` over any padding to the oldest committed non-padding
   record, computes the position just after it (`skip = pos + align8(len)`),
   and stores `skip_to = skip` with **release**. The records it reads are
   committed and immutable, so reading them is safe.
3. The consumer applies the request at its next `peek` **only while it holds no
   record** (`tail = skip_to`, then publishes `tail`). A consumer that is idle,
   dead, or sitting on a peeked record frees nothing, so the producer's claim
   can still fail.

At most one request is outstanding at a time. `skip_to` is never decreased.

## 4. Message framing above the ring

The C++ `Endpoint` writes the application `type` id (a `u32`, the
message's `type_id`) at record offset 4 and the message bytes at offset 8; the
ring writes `len`. The same record format `[u32 len][u32 type][payload]` is used
over TCP (see the `TcpDuplex` header comment for the extra hello handshake).
A peer that does not know a `type` MUST skip the record (it has the `len`).

## 5. Notes for non-C++ implementations (informative)

- Atomics: use acquire/release operations only where listed above; every other
  access is a plain read or write of host (= little-endian) bytes. Java:
  `MemorySegment` + `VarHandle` (`getAcquire`, `setRelease`,
  `getAndAddRelease`) on 8-byte aligned `long` fields.
- Record payloads should be read/written with explicit little-endian accessors;
  fixed-layout SBE messages are little-endian by definition.
- Mapping: Linux can `mmap` `/dev/shm/<name>`; macOS needs `shm_open` (section 2.5).
  The segment is `0600` and owned by the server's user.
- Do not unlink the name when you are the client; the server owns the name.
- Not in this ABI: any guard against a second client, `skip_to`/`head`
  validation against a hostile peer beyond the record-header checks of 3.4
  (see `docs/m0-deferred.md`).
