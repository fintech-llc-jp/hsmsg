// Minimal in-repo test harness. One HSMSG_TEST_MAIN() per test executable.
#pragma once

#include <cstdio>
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

#define HSMSG_CHECK_EQ(a, b)                                                   \
  do {                                                                         \
    if (!((a) == (b)))                                                         \
      ::hsmsg_test::fail(__FILE__, __LINE__, #a " == " #b);                    \
  } while (0)

#define HSMSG_TEST_MAIN() \
  int main() { return ::hsmsg_test::run_all(); }
