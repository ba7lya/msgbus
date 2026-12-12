# SPDX-License-Identifier: MIT
#
# The unit-test suite: each source registers itself with CTest through gtest_discover_tests, so a
# new test file needs no change here beyond the list below.

file(GLOB MSGBUS_TEST_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/ut/*.cxx")

add_executable(ba7lya.msgbus.ut ${MSGBUS_TEST_SOURCES})

target_include_directories(ba7lya.msgbus.ut PRIVATE "${CMAKE_SOURCE_DIR}/src")

target_compile_options(ba7lya.msgbus.ut PRIVATE ${MSGBUS_WARNING_FLAGS})
target_link_libraries(ba7lya.msgbus.ut PRIVATE ba7lya::msgbus_trace GTest::gtest_main
    $<$<BOOL:${ba7lya.msgbus_SANITIZER}>:ba7lya.msgbus_sanitizer>)

gtest_discover_tests(ba7lya.msgbus.ut)

add_subdirectory(integration)
