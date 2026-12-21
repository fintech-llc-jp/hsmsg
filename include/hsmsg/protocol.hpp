#pragma once

// Compile-time protocol description.
//
//   using P = Protocol<TypeList<Ping>, TypeList<Pong>>;   // ToServer, ToClient
//
// The Client sends ToServer types and receives ToClient types; the Server the
// reverse. Every message type must be trivially copyable, standard layout,
// alignof <= 8, and define `static constexpr std::uint32_t type_id`. type_ids
// must be unique across the whole protocol and must not be 0xFFFFFFFF (the
// ring's wrap-padding marker).

#include <cstddef>
#include <concepts>
#include <cstdint>
#include <span>
#include <type_traits>

namespace hsmsg {

template <class... Ts>
struct TypeList {
  static constexpr std::size_t size = sizeof...(Ts);
};

enum class Side { Client, Server };

// Delivered to a handler's optional `operator()(const UnknownMessage&)` for a
// record with an unknown type id or a record too short for its type. `payload`
// is the bytes after the 8-byte header (never beyond the record's length) and
// is valid only during the call.
struct UnknownMessage {
  std::uint32_t type;
  std::span<const std::byte> payload;
};

inline constexpr std::uint32_t reserved_type_id = 0xFFFFFFFFu;

namespace detail {

template <class T>
concept Message = requires {
  { T::type_id } -> std::convertible_to<std::uint32_t>;
} && std::is_trivially_copyable_v<T> && std::is_standard_layout_v<T> &&
    alignof(T) <= 8 && T::type_id != reserved_type_id;

template <class L, class T>
struct list_contains;
template <class... Ts, class T>
struct list_contains<TypeList<Ts...>, T> : std::bool_constant<(std::is_same_v<Ts, T> || ...)> {};

template <class... Ts>
constexpr bool ids_unique() {
  constexpr std::uint32_t ids[] = {Ts::type_id..., 0};
  constexpr std::size_t n = sizeof...(Ts);
  for (std::size_t i = 0; i < n; ++i)
    for (std::size_t j = i + 1; j < n; ++j)
      if (ids[i] == ids[j]) return false;
  return true;
}

template <class A, class B>
struct concat;
template <class... As, class... Bs>
struct concat<TypeList<As...>, TypeList<Bs...>> {
  using type = TypeList<As..., Bs...>;
};

template <class L>
struct list_checks;
template <class... Ts>
struct list_checks<TypeList<Ts...>> {
  static constexpr bool all_messages = (Message<Ts> && ...);
  static constexpr bool unique = ids_unique<Ts...>();
};

template <class H, class L>
struct handles_list;
template <class H, class... Ts>
struct handles_list<H, TypeList<Ts...>>
    : std::bool_constant<(std::is_invocable_v<H&, const Ts&> && ...)> {};

}  // namespace detail

template <class ToServer, class ToClient>
struct Protocol {
  using to_server = ToServer;
  using to_client = ToClient;
  using all = typename detail::concat<ToServer, ToClient>::type;

  static_assert(detail::list_checks<all>::all_messages,
                "every protocol message needs static constexpr uint32_t type_id, must be "
                "trivially copyable, standard layout, alignof <= 8, and type_id != 0xFFFFFFFF");
  static_assert(detail::list_checks<all>::unique,
                "duplicate type_id within a protocol");

  template <Side S>
  using send_list = std::conditional_t<S == Side::Client, ToServer, ToClient>;
  template <Side S>
  using recv_list = std::conditional_t<S == Side::Client, ToClient, ToServer>;

  // Side S may send Msg.
  template <Side S, class Msg>
  static constexpr bool can_send = detail::list_contains<send_list<S>, Msg>::value;
  // Handler is invocable with `const Msg&` for every message Side S receives.
  template <Side S, class Handler>
  static constexpr bool handles_all = detail::handles_list<Handler, recv_list<S>>::value;
};

}  // namespace hsmsg
