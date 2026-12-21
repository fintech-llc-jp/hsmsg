#pragma once

// TCP transport satisfying hsmsg::DuplexTransport.
//
// Wire frame == shm record: [u32 len][u32 type][payload], len = TOTAL length
// incl. the 8-byte header, host byte order, no padding on the wire. TcpDuplex
// writes `len`; the caller (Endpoint) writes `type` at offset 4.
//
// Handshake (blocking-with-deadline, before the socket is used non-blocking):
// each side sends a 16-byte hello {magic, schema_id, schema_version, reserved}
// (u32 each, host order) and reads the peer's. Mismatch / EOF / garbage ->
// std::runtime_error. Syscall failures and timeouts -> std::system_error.
//
// try_claim(n): n = total record length (8 <= n <= max_frame). Returns an
// 8-byte-aligned staging pointer, or nullptr if n is invalid, the connection
// is dead, or the user-space tx buffer has no room (backpressure: the socket
// is slow). commit() copies the record into the tx buffer and tries a
// non-blocking send at once; whatever the kernel does not take stays buffered
// and goes out on the next peek()/flush()/try_claim().
//
// peek(): flushes pending tx, then (only if no complete frame is buffered)
// does one non-blocking recv; returns the next complete frame (header
// included) or an empty span. Idempotent until release(). Never blocks. A
// frame length < 8 or > max_frame marks the connection broken.
//
// Roles: one thread per TcpDuplex object (send and receive paths share the
// buffers). commit() acceptance is not delivery: a later hard socket error
// discards unsent buffered bytes (see tx_lost_bytes(), is_connected()). Move-only; moved-from objects are safe to destroy. Sequence-number
// resend after reconnect is out of scope for M0.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string_view>
#include <vector>

#include "hsmsg/platform/poller.hpp"

namespace hsmsg::tcp {

struct TcpOptions {
  std::size_t tx_capacity = std::size_t{1} << 20;  // user-space tx buffer
  std::size_t max_frame = std::size_t{64} << 10;   // max total record length
  // Bounds accept/connect and the handshake (each).
  std::chrono::nanoseconds timeout = std::chrono::seconds(2);
};

class TcpDuplex {
 public:
  static constexpr std::size_t header_size = 8;
  static constexpr std::uint32_t hello_magic = 0x48534D54u;  // "HSMT"

  // Listens, accepts exactly one connection, closes the listener.
  static TcpDuplex listen_accept(std::string_view host, std::uint16_t port,
                                 std::uint32_t schema_id, std::uint32_t schema_version,
                                 TcpOptions opts = {});
  static TcpDuplex connect(std::string_view host, std::uint16_t port, std::uint32_t schema_id,
                           std::uint32_t schema_version, TcpOptions opts = {});

  TcpDuplex(const TcpDuplex&) = delete;
  TcpDuplex& operator=(const TcpDuplex&) = delete;
  TcpDuplex(TcpDuplex&&) noexcept;
  TcpDuplex& operator=(TcpDuplex&&) noexcept;
  ~TcpDuplex();

  // ---- DuplexTransport ---------------------------------------------------
  std::byte* try_claim(std::size_t n) noexcept;
  // true: the record was accepted (buffered and/or handed to the kernel).
  // false: nothing was claimed, or the connection is closed/failed and the
  // frame was lost (counted in tx_lost_bytes()). Acceptance is NOT delivery:
  // bytes accepted by earlier successful commits can still be lost if a later
  // flush hits a hard error; they are accounted in tx_lost_bytes() and
  // is_connected() turns false.
  bool commit() noexcept;
  std::span<const std::byte> peek() noexcept;
  void release() noexcept;

  // ---- extras ------------------------------------------------------------
  // Push buffered tx to the socket (non-blocking). On a hard error (EPIPE,
  // ECONNRESET, ...) the connection is marked closed and all still-unsent
  // buffered bytes are discarded and added to tx_lost_bytes().
  void flush() noexcept;
  // Total bytes accepted by commit() (or claimed-and-committed after the
  // connection died) that were discarded without reaching the kernel.
  std::uint64_t tx_lost_bytes() const noexcept { return tx_lost_bytes_; }
  // False once the peer closed, a hard error occurred, or a bad frame arrived.
  bool is_connected() noexcept;
  bool is_broken() const noexcept { return broken_; }  // protocol violation
  int fd() const noexcept { return fd_; }
  // Blocks up to `timeout` until data (or EOF) is readable; true if so. Also
  // true at once if a complete frame is already buffered. Not hot path.
  bool wait_readable(std::chrono::nanoseconds timeout);
  std::size_t pending_tx_bytes() const noexcept { return tx_tail_ - tx_head_; }

 private:
  friend class TcpListener;
  TcpDuplex(int fd, const TcpOptions& opts);
  static TcpDuplex establish(int fd, std::uint32_t schema_id, std::uint32_t schema_version,
                             const TcpOptions& opts);
  bool parse_frame() noexcept;
  void close_fd() noexcept;

  int fd_ = -1;
  std::size_t max_frame_ = 0;
  bool broken_ = false;
  bool closed_ = false;
  std::uint64_t tx_lost_bytes_ = 0;

  // tx: staging (the claim) + byte buffer [tx_head_, tx_tail_) pending.
  std::unique_ptr<std::byte[]> stage_;
  std::size_t claim_len_ = 0;
  std::vector<std::byte> tx_;
  std::size_t tx_head_ = 0, tx_tail_ = 0;

  // rx: bytes [rd_, wr_) buffered; a complete frame of frame_len_ at rd_ when have_frame_.
  std::vector<std::byte> rx_;
  std::size_t rd_ = 0, wr_ = 0, frame_len_ = 0;
  bool have_frame_ = false;

  std::unique_ptr<platform::Poller> poller_;
};

class TcpListener {
 public:
  // Binds (SO_REUSEADDR) and listens. port 0 = ephemeral; query port().
  TcpListener(std::string_view host, std::uint16_t port);
  ~TcpListener();
  TcpListener(const TcpListener&) = delete;
  TcpListener& operator=(const TcpListener&) = delete;
  TcpListener(TcpListener&& o) noexcept : fd_(o.fd_), port_(o.port_) { o.fd_ = -1; }
  TcpListener& operator=(TcpListener&& o) noexcept;

  std::uint16_t port() const noexcept { return port_; }
  // Accepts exactly one connection (opts.timeout), closes the listener, then
  // does the handshake.
  TcpDuplex accept(std::uint32_t schema_id, std::uint32_t schema_version,
                   TcpOptions opts = {});

 private:
  int fd_ = -1;
  std::uint16_t port_ = 0;
};

}  // namespace hsmsg::tcp
