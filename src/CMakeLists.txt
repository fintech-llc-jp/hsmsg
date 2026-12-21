add_library(hsmsg_platform STATIC platform/thread_config.cpp)
target_include_directories(hsmsg_platform PUBLIC
  $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>)
target_compile_features(hsmsg_platform PUBLIC cxx_std_20)
find_package(Threads REQUIRED)
target_link_libraries(hsmsg_platform PUBLIC Threads::Threads)
