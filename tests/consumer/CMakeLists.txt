# SPDX-License-Identifier: MIT

cmake_minimum_required(VERSION 3.21)

# A consumer of the installed package, built in CI against a prefix `cmake --install` wrote. It uses
# the same two entry points a downstream application does: `find_package` and the namespaced target.

project(msgbus_consumer LANGUAGES CXX)

find_package(ba7lya.msgbus 0.1 CONFIG REQUIRED)

# The core needs nothing but the package and the standard library. The second program exists only to
# check the trace target, so it is opt-in: its prefix has to contain spdlog as well.
option(CONSUMER_WITH_TRACE "Also build the program that uses the trace header" OFF)

add_executable(msgbus_consumer main.cxx)
target_link_libraries(msgbus_consumer PRIVATE ba7lya::msgbus)

if(CONSUMER_WITH_TRACE)
    add_executable(msgbus_consumer_trace main_trace.cxx)
    target_link_libraries(msgbus_consumer_trace PRIVATE ba7lya::msgbus_trace)
endif()
