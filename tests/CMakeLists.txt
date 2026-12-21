function(hsmsg_add_test name)
  add_executable(${name} ${ARGN})
  target_include_directories(${name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
  target_link_libraries(${name} PRIVATE hsmsg::hsmsg)
  add_test(NAME ${name} COMMAND ${name})
endfunction()

hsmsg_add_test(smoke_test smoke_test.cpp)
hsmsg_add_test(platform_test platform_test.cpp)
