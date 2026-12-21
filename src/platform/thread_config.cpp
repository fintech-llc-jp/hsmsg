#include "hsmsg/platform/thread_config.hpp"

#include <pthread.h>

#include <cstring>

#if defined(__linux__)
#include <sched.h>
#elif defined(__APPLE__)
#include <pthread/qos.h>
#endif

namespace hsmsg::platform {

#if defined(__linux__)

bool apply(const ThreadConfig& cfg) noexcept {
  bool ok = true;
  const pthread_t self = pthread_self();

  if (cfg.name != nullptr) {
    char buf[16];  // Linux limit: 15 chars + NUL
    std::strncpy(buf, cfg.name, sizeof(buf) - 1);
    buf[sizeof(buf) - 1] = '\0';
    if (pthread_setname_np(self, buf) != 0) ok = false;
  }

  if (cfg.cpu.has_value()) {
    const int cpu = *cfg.cpu;
    if (cpu < 0 || cpu >= CPU_SETSIZE) {
      ok = false;
    } else {
      cpu_set_t set;
      CPU_ZERO(&set);
      CPU_SET(cpu, &set);
      if (pthread_setaffinity_np(self, sizeof(set), &set) != 0) ok = false;
    }
  }

  if (cfg.rt_priority.has_value()) {
    sched_param sp{};
    sp.sched_priority = *cfg.rt_priority;
    if (pthread_setschedparam(self, SCHED_FIFO, &sp) != 0) ok = false;
  }

  return ok;
}

#else  // macOS and others: pinning / RT not supported

bool apply(const ThreadConfig& cfg) noexcept {
#if defined(__APPLE__)
  if (cfg.name != nullptr) pthread_setname_np(cfg.name);
  pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
  // cpu / rt_priority are accepted but not applied here.
  return !cfg.cpu.has_value() && !cfg.rt_priority.has_value();
}

#endif

}  // namespace hsmsg::platform
