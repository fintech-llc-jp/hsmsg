add_library(hsmsg_platform STATIC platform/thread_config.cpp platform/poller.cpp)
target_include_directories(hsmsg_platform PUBLIC
  $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>)
target_compile_features(hsmsg_platform PUBLIC cxx_std_20)
find_package(Threads REQUIRED)
target_link_libraries(hsmsg_platform PUBLIC Threads::Threads)

add_library(hsmsg_shm STATIC shm/shm_segment.cpp)
target_include_directories(hsmsg_shm PUBLIC
  $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>)
target_compile_features(hsmsg_shm PUBLIC cxx_std_20)
target_link_libraries(hsmsg_shm PUBLIC hsmsg_platform)
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
  find_library(HSMSG_RT_LIB rt)  # shm_open lives in librt on older glibc
  if(HSMSG_RT_LIB)
    target_link_libraries(hsmsg_shm PUBLIC ${HSMSG_RT_LIB})
  endif()
endif()

add_library(hsmsg_tcp STATIC tcp/tcp_duplex.cpp)
target_include_directories(hsmsg_tcp PUBLIC
  $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>)
target_compile_features(hsmsg_tcp PUBLIC cxx_std_20)
target_link_libraries(hsmsg_tcp PUBLIC hsmsg_platform)
