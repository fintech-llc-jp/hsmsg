#pragma once

// URI-based transport selection.
//
//   shm://NAME[?ring=SIZE]   NAME -> shared-memory segment "/NAME" (<= 31 chars
//                            incl. '/' on macOS; no '/' inside NAME).
//                            SIZE: plain bytes or with a KiB/MiB/GiB suffix
//                            (binary units only); must be a power of two;
//                            default 1 MiB. Server creates, Client attaches.
//   tcp://HOST:PORT         Server: listen on HOST:PORT, accept one connection.
//                            Client: connect. PORT 1..65535. IPv6 literals are
//                            not supported.
//
// Anything else (bad scheme, empty name/host, missing/invalid port, unknown or
// duplicate query key, malformed size) throws std::invalid_argument.
//
// Intended use: open once at start-up, then std::visit ONCE and enter a loop
// specialised on the transport type, so the hot path has no virtual calls or
// transport branches:
//
//   AnyTransport any = open("shm://orders?ring=4MiB", Side::Client, id, ver);
//   std::visit([&](auto& t) {
//     Endpoint<Proto, Side::Client, std::decay_t<decltype(t)>> ep(std::move(t));
//     run_loop(ep);   // poll/send on ep; never visits again
//   }, any);

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <variant>

#include "hsmsg/protocol.hpp"
#include "hsmsg/shm/shm_duplex.hpp"
#include "hsmsg/tcp/tcp_duplex.hpp"

namespace hsmsg {

using AnyTransport = std::variant<shm::ShmDuplex, tcp::TcpDuplex>;

struct ParsedUri {
  enum class Scheme { Shm, Tcp };
  Scheme scheme{};
  std::string name;               // shm: segment name incl. leading '/'; tcp: host
  std::uint16_t port = 0;         // tcp only
  std::size_t ring_bytes = 0;     // shm only
};

inline constexpr std::size_t default_ring_bytes = std::size_t{1} << 20;

namespace detail {

[[noreturn]] inline void bad_uri(std::string_view uri, const char* why) {
  throw std::invalid_argument(std::string("hsmsg: bad URI '") + std::string(uri) + "': " + why);
}

inline bool all_digits(std::string_view s) {
  if (s.empty()) return false;
  for (char c : s)
    if (c < '0' || c > '9') return false;
  return true;
}

// Parses digits (no overflow past `limit`).
inline bool parse_u64(std::string_view s, std::uint64_t limit, std::uint64_t& out) {
  if (!all_digits(s)) return false;
  std::uint64_t v = 0;
  for (char c : s) {
    const std::uint64_t d = static_cast<std::uint64_t>(c - '0');
    if (v > (limit - d) / 10) return false;
    v = v * 10 + d;
  }
  out = v;
  return true;
}

inline std::size_t parse_size(std::string_view uri, std::string_view s) {
  std::uint64_t mult = 1;
  auto ends = [&](std::string_view suf) {
    return s.size() > suf.size() && s.substr(s.size() - suf.size()) == suf;
  };
  if (ends("KiB")) mult = std::uint64_t{1} << 10;
  else if (ends("MiB")) mult = std::uint64_t{1} << 20;
  else if (ends("GiB")) mult = std::uint64_t{1} << 30;
  if (mult != 1) s.remove_suffix(3);
  constexpr std::uint64_t cap = std::uint64_t{1} << 40;  // far above any valid ring
  std::uint64_t n = 0;
  if (!parse_u64(s, cap, n)) bad_uri(uri, "malformed ring size");
  if (n > cap / mult) bad_uri(uri, "ring size too large");
  n *= mult;
  if (n == 0 || (n & (n - 1)) != 0) bad_uri(uri, "ring size must be a power of two");
  if (n > std::numeric_limits<std::size_t>::max()) bad_uri(uri, "ring size too large");
  return static_cast<std::size_t>(n);
}

}  // namespace detail

inline ParsedUri parse_uri(std::string_view uri) {
  using detail::bad_uri;
  ParsedUri r;
  std::string_view rest;
  if (uri.starts_with("shm://")) {
    r.scheme = ParsedUri::Scheme::Shm;
    rest = uri.substr(6);
  } else if (uri.starts_with("tcp://")) {
    r.scheme = ParsedUri::Scheme::Tcp;
    rest = uri.substr(6);
  } else {
    bad_uri(uri, "scheme must be shm:// or tcp://");
  }

  std::string_view query;
  bool has_query = false;
  if (const auto q = rest.find('?'); q != std::string_view::npos) {
    query = rest.substr(q + 1);
    rest = rest.substr(0, q);
    has_query = true;
  }

  if (r.scheme == ParsedUri::Scheme::Shm) {
    if (rest.empty()) bad_uri(uri, "empty segment name");
    if (rest.find('/') != std::string_view::npos) bad_uri(uri, "'/' not allowed in name");
    r.name = "/" + std::string(rest);
    r.ring_bytes = default_ring_bytes;
    bool seen_ring = false;
    while (has_query) {
      const auto amp = query.find('&');
      const std::string_view kv = query.substr(0, amp);
      const auto eq = kv.find('=');
      if (eq == std::string_view::npos) bad_uri(uri, "malformed query");
      if (kv.substr(0, eq) != "ring") bad_uri(uri, "unknown query key");
      if (seen_ring) bad_uri(uri, "duplicate query key");
      seen_ring = true;
      r.ring_bytes = detail::parse_size(uri, kv.substr(eq + 1));
      if (amp == std::string_view::npos) break;
      query = query.substr(amp + 1);
    }
  } else {
    if (has_query) bad_uri(uri, "tcp:// takes no query");
    const auto colon = rest.rfind(':');
    if (colon == std::string_view::npos) bad_uri(uri, "missing port");
    const std::string_view host = rest.substr(0, colon);
    if (host.empty()) bad_uri(uri, "empty host");
    if (host.find_first_of("[]:/") != std::string_view::npos)
      bad_uri(uri, "invalid host (IPv6 literals are not supported)");
    std::uint64_t port = 0;
    if (!detail::parse_u64(rest.substr(colon + 1), 65535, port) || port == 0)
      bad_uri(uri, "invalid port");
    r.name = std::string(host);
    r.port = static_cast<std::uint16_t>(port);
  }
  return r;
}

// Options for open(). Defaults suit "start both processes in any order".
struct OpenOptions {
  // Bounds, per step: TCP accept (server) / connect (client) and the TCP
  // handshake; shm attach (client: wait for the segment to appear and be
  // published). Overrides tcp.timeout. A TCP client facing a closed port gets
  // ECONNREFUSED at once (connect is not retried), so start the server first.
  std::chrono::milliseconds timeout{30000};
  // Full-ring policy for shm transports (TCP backpressure is always "fail":
  // try_claim returns nullptr when the user-space tx buffer is full).
  shm::FullPolicy policy{shm::FullPolicy::Block};
  shm::ShmOptions shm{};  // block_timeout / drop_wait for `policy`
  tcp::TcpOptions tcp{};  // tx_capacity / max_frame; its timeout is ignored
};

// Opens the transport named by `uri`. Blocks (bounded by opts.timeout) until
// the peer is there; throws on failure.
inline AnyTransport open(std::string_view uri, Side side, std::uint32_t schema_id,
                         std::uint32_t schema_version, const OpenOptions& opts = {}) {
  const ParsedUri p = parse_uri(uri);
  if (p.scheme == ParsedUri::Scheme::Shm) {
    if (side == Side::Server)
      return shm::ShmDuplex::create(p.name, schema_id, schema_version, p.ring_bytes,
                                    opts.policy, opts.shm);
    return shm::ShmDuplex::attach(p.name, schema_id, schema_version, opts.timeout,
                                  opts.policy, opts.shm);
  }
  tcp::TcpOptions to = opts.tcp;
  to.timeout = opts.timeout;
  if (side == Side::Server)
    return tcp::TcpDuplex::listen_accept(p.name, p.port, schema_id, schema_version, to);
  return tcp::TcpDuplex::connect(p.name, p.port, schema_id, schema_version, to);
}

}  // namespace hsmsg
