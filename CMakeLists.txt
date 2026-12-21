cmake_minimum_required(VERSION 3.25)
project(hsmsg VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Strict warnings only when hsmsg is the top-level project, so a consumer using
# add_subdirectory/FetchContent is not broken by newer-compiler warnings.
if(PROJECT_IS_TOP_LEVEL)
  add_compile_options(-Wall -Wextra -Wpedantic -Werror)
endif()

add_library(hsmsg INTERFACE)
add_library(hsmsg::hsmsg ALIAS hsmsg)
target_include_directories(hsmsg INTERFACE
  $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_compile_features(hsmsg INTERFACE cxx_std_20)

add_subdirectory(src)
target_link_libraries(hsmsg INTERFACE hsmsg_platform hsmsg_shm hsmsg_tcp)

if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
  enable_testing()
  add_subdirectory(tests)
endif()
