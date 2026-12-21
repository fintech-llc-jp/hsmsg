#pragma once

namespace hsmsg {

// Build one callable from several lambdas: overloaded{[](const A&){}, ...}.
template <class... Fs>
struct overloaded : Fs... {
  using Fs::operator()...;
};
template <class... Fs>
overloaded(Fs...) -> overloaded<Fs...>;

}  // namespace hsmsg
