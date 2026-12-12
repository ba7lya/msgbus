// SPDX-License-Identifier: MIT

///
/// @file main.cxx
/// @author BA7LYA (1042140025@qq.com)
/// @brief A downstream consumer: the installed package, the public headers, and nothing from `src/`.
/// @details Built only against the install tree in CI, so a header that stopped being installed, a
/// package config that stopped finding a dependency, or an install interface that stopped naming the
/// include root fails here rather than in a user's project.
/// @version 0.1
/// @date 2026-12-12
/// @copyright Copyright (c) 2026 BA7LYA
///

#include <any> // NOLINT(misc-include-cleaner): std::any is used below
#include <ba7lya/msgbus/adapter.hxx>
#include <ba7lya/msgbus/msgbus.hxx>
#include <cstdint> // NOLINT(misc-include-cleaner): std::uint64_t is used below

int main() {
    ba7lya::msgbus::msgbus bus;
    ba7lya::msgbus::adapter bridge(bus, "bridge");

    auto heard = 0;
    const auto subscribed
        = bridge.subscribe("plant/+/temperature", [&heard](const ba7lya::msgbus::message&) { ++heard; });
    if (!subscribed) { return 1; }

    bridge.publish_sync("plant/line1/temperature", std::any { std::uint64_t { 21 } });

    // Both halves of the component are exercised: the publish is stamped by the publisher it holds, and
    // the delivery arrives through the subscriber it holds.
    if (heard != 1) { return 2; }
    if (bridge.sent() != 1) { return 3; }
    if (bus.routed() != 1) { return 4; }
    if (bus.subscription_count() != 1) { return 5; }
    return 0;
}
