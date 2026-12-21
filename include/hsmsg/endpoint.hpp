#pragma once

// Type-safe endpoint over a DuplexTransport.
//
// Record format (same on every transport): [u32 len][u32 type][payload], 8-byte
// aligned, len = TOTAL length incl. the 8-byte header. The transport writes
// `len`; Endpoint writes `type` (= Msg::type_id) at byte offset 4 and the
// message at offset 8. peek() returns the whole record including the header.
//
// send(): zero-copy — the message is zeroed and filled in place in the
// transport's claimed memory. poll(): each record is copied (memcpy, a few
// dozen bytes) into an aligned local before the handler is called, so the
// handler's `const Msg&` is valid only for the call and no ring-memory
// aliasing rules are involved. UnknownMessage::payload does point into ring
// memory and is likewise valid only during the call.
//
// Threading: one thread sends and one polls (per the transport's roles).

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <span>
#include <type_traits>
#include <utility>

#include "hsmsg/protocol.hpp"

namespace hsmsg {

// commit() returns true if the record was accepted for delivery; false if the
// transport failed/closed and the record (and any buffered unsent data) was
// discarded.
template <class T>
concept DuplexTransport = requires(T t, std::size_t n) {
  { t.try_claim(n) } -> std::same_as<std::byte*>;
  { t.commit() } -> std::same_as<bool>;
  { t.peek() } -> std::same_as<std::span<const std::byte>>;
  { t.release() } -> std::same_as<void>;
};

struct EndpointStats {
  std::uint64_t sent = 0;
  std::uint64_t received = 0;
  std::uint64_t unknown = 0;    // unknown/short records NOT handled by the handler
  std::uint64_t send_full = 0;  // send() returned false: transport full (backpressure)
  std::uint64_t send_failed = 0;  // send() returned false: transport failed/closed at commit
};

template <class Proto, Side S, DuplexTransport Transport>
class Endpoint {
 public:
  static constexpr std::size_t header_size = 8;

  explicit Endpoint(Transport t) : t_(std::move(t)) {}
  Endpoint(Endpoint&&) = default;
  Endpoint& operator=(Endpoint&&) = default;

  Transport& transport() noexcept { return t_; }
  const Transport& transport() const noexcept { return t_; }
  const EndpointStats& stats() const noexcept { return stats_; }

  // Claims space, zero-initialises a Msg in place, calls fill(Msg&), commits.
  // Returns false if the transport is full (nothing is sent, send_full) or
  // failed at commit (the record was lost, send_failed).
  template <class Msg, class Fill>
    requires(Proto::template can_send<S, Msg> && std::invocable<Fill, Msg&>)
  bool send(Fill&& fill) {
    std::byte* p = t_.try_claim(header_size + sizeof(Msg));
    if (p == nullptr) {
      ++stats_.send_full;
      return false;
    }
    constexpr std::uint32_t id = Msg::type_id;
    std::memcpy(p + 4, &id, sizeof id);
    // Payload offset 8 in an 8-byte-aligned record; alignof(Msg) <= 8
    // (static_assert in Protocol), so this is suitably aligned.
    Msg* m = new (p + header_size) Msg;
    std::memset(static_cast<void*>(m), 0, sizeof(Msg));
    std::forward<Fill>(fill)(*m);
    if (!t_.commit()) {
      ++stats_.send_failed;
      return false;
    }
    ++stats_.sent;
    return true;
  }

  // Dispatches up to `max` received records to the handler; returns how many
  // records were consumed (including unknown ones).
  template <class Handler>
    requires(Proto::template handles_all<S, Handler>)
  std::size_t poll(Handler&& h, std::size_t max = 64) {
    std::size_t n = 0;
    while (n < max) {
      std::span<const std::byte> rec = t_.peek();
      if (rec.empty()) break;
      dispatch(h, rec);
      t_.release();
      ++n;
    }
    return n;
  }

 private:
  template <class Handler>
  void dispatch(Handler& h, std::span<const std::byte> rec) {
    if (rec.size() < header_size) {  // malformed: cannot even read the type
      ++stats_.unknown;
      return;
    }
    std::uint32_t type;
    std::memcpy(&type, rec.data() + 4, sizeof type);
    const auto payload = rec.subspan(header_size);
    if (try_each(h, type, payload, typename Proto::template recv_list<S>{})) {
      ++stats_.received;
      return;
    }
    if constexpr (std::is_invocable_v<Handler&, const UnknownMessage&>) {
      h(UnknownMessage{type, payload});
    } else {
      ++stats_.unknown;
    }
  }

  // True iff a known type matched AND the payload was long enough.
  template <class Handler, class... Ms>
  static bool try_each(Handler& h, std::uint32_t type, std::span<const std::byte> payload,
                       TypeList<Ms...>) {
    return (try_one<Ms>(h, type, payload) || ...);
  }

  template <class Msg, class Handler>
  static bool try_one(Handler& h, std::uint32_t type, std::span<const std::byte> payload) {
    if (type != Msg::type_id || payload.size() < sizeof(Msg)) return false;
    alignas(Msg) std::byte buf[sizeof(Msg)];
    std::memcpy(buf, payload.data(), sizeof(Msg));
    h(*std::launder(reinterpret_cast<const Msg*>(buf)));
    return true;
  }

  Transport t_;
  EndpointStats stats_{};
};

}  // namespace hsmsg
