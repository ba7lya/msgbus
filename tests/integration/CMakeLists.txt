# SPDX-License-Identifier: MIT
#
# The integration suite: components over a real bus, asserted through the public API only. It links
# `ba7lya::msgbus` and not `src/`, so a case that needs an internal type belongs in `ut/` instead.

file(GLOB MSGBUS_INTEGRATION_SOURCES CONFIGURE_DEPENDS "${CMAKE_CURRENT_SOURCE_DIR}/*.cxx")

add_executable(ba7lya.msgbus.it ${MSGBUS_INTEGRATION_SOURCES})

target_compile_options(ba7lya.msgbus.it PRIVATE ${MSGBUS_WARNING_FLAGS})
target_link_libraries(ba7lya.msgbus.it PRIVATE ba7lya::msgbus GTest::gtest_main
    $<$<BOOL:${ba7lya.msgbus_SANITIZER}>:ba7lya.msgbus_sanitizer>)

gtest_discover_tests(ba7lya.msgbus.it)
