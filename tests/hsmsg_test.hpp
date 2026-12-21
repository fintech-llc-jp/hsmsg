// Minimal in-repo test harness. One HSMSG_TEST_MAIN() per test executable.
#pragma once

#include <cstdio>
#include <sstream>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace hsmsg_test {

struct Case {
  const char* name;
  void (*fn)();
};

inline std::vector<Case>& registry() {
  static std::vector<Case> r;
  return r;
}

inline int& failures() {
  static int f = 0;
  return f;
}

struct Registrar {
  Registrar(const char* name, void (*fn)()) { registry().push_back({name, fn}); }
};

inline void fail(const char* file, int line, const char* msg) {
  std::fprintf(stderr, "%s:%d: FAILED: %s\n", file, line, msg);
  ++failures();
}

template <class T>
std::string to_str(const T& v) {
  if constexpr (std::is_enum_v<T>) {
    return std::to_string(static_cast<long long>(v));
  } else if constexpr (std::is_integral_v<T> || std::is_floating_point_v<T> ||
                       std::is_convertible_v<T, const char*>) {
    std::ostringstream o;
    if constexpr (std::is_same_v<T, bool>) o << (v ? "true" : "false");
    else o << +v;
    return o.str();
  } else {
    return "<unprintable>";
  }
}

// Integral types compared with std::cmp_equal; char types and bool are not
// valid for it and fall back to ==.
template <class T>
inline constexpr bool is_plain_int =
    std::is_integral_v<T> && !std::is_same_v<T, bool> &&
    !std::is_same_v<T, char> && !std::is_same_v<T, wchar_t> &&
    !std::is_same_v<T, char8_t> && !std::is_same_v<T, char16_t> &&
    !std::is_same_v<T, char32_t>;

template <class A, class B>
bool equal(const A& a, const B& b) {
  if constexpr (is_plain_int<A> && is_plain_int<B>) {
    return std::cmp_equal(a, b);
  } else {
    return a == b;
  }
}

template <class A, class B>
void check_eq(const char* file, int line, const char* sa, const char* sb,
              const A& a, const B& b) {
  if (equal(a, b)) return;
  const std::string msg = std::string(sa) + " == " + sb + " (" + to_str(a) +
                          " vs " + to_str(b) + ")";
  fail(file, line, msg.c_str());
}

inline int run_all() {
  for (const Case& c : registry()) {
    const int before = failures();
    c.fn();
    std::printf("[%s] %s\n", failures() == before ? " OK " : "FAIL", c.name);
  }
  std::printf("%zu test(s), %d failed check(s)\n", registry().size(), failures());
  return failures() == 0 ? 0 : 1;
}

}  // namespace hsmsg_test

#define HSMSG_TEST(name)                                                  \
  static void hsmsg_test_##name();                                        \
  static const ::hsmsg_test::Registrar hsmsg_registrar_##name(#name,      \
                                                              &hsmsg_test_##name); \
  static void hsmsg_test_##name()

#define HSMSG_CHECK(expr)                                         \
  do {                                                            \
    if (!(expr)) ::hsmsg_test::fail(__FILE__, __LINE__, #expr);   \
  } while (0)

#define HSMSG_CHECK_EQ(a, b) \
  ::hsmsg_test::check_eq(__FILE__, __LINE__, #a, #b, (a), (b))

#define HSMSG_TEST_MAIN() \
  int main() { return ::hsmsg_test::run_all(); }
