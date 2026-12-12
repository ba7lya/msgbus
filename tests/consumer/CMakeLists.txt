# SPDX-License-Identifier: MIT

cmake_minimum_required(VERSION 3.21)

# A consumer of the installed package, built in CI against a prefix `cmake --install` wrote. It uses
# the same two entry points a downstream application does: `find_package` and the namespaced target.

project(msgbus_consumer LANGUAGES CXX)

find_package(ba7lya.msgbus 0.1 CONFIG REQUIRED)

add_executable(msgbus_consumer main.cxx)
target_link_libraries(msgbus_consumer PRIVATE ba7lya::msgbus)
