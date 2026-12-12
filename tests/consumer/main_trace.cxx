// SPDX-License-Identifier: MIT

///
/// @file main_trace.cxx
/// @author BA7LYA (1042140025@qq.com)
/// @brief A downstream consumer of the trace helper: `logger.hxx` and the target that owns its spdlog.
/// @details Built when the consumer is configured with `CONSUMER_WITH_TRACE=ON`. It exists to keep the
/// second exported target honest -- `ba7lya::msgbus_trace` has to bring spdlog along, or this file does
/// not compile.
/// @version 0.1
/// @date 2026-12-12
/// @copyright Copyright (c) 2026 BA7LYA
///

#include <any> // NOLINT(misc-include-cleaner): std::any is used below
#include <ba7lya/msgbus/logger.hxx>
#include <ba7lya/msgbus/msgbus.hxx>
#include <cstdint> // NOLINT(misc-include-cleaner): std::uint64_t is used below

int main() {
    ba7lya::msgbus::configure_logging(ba7lya::msgbus::log_config { .enabled_ = false });
    ba7lya::msgbus::bus_log(
        ba7lya::msgbus::direction::PUBLISH_SYNC, "plant/line1/temperature", std::any { std::uint64_t { 21 } }
    );
    return ba7lya::msgbus::logging_enabled() ? 1 : 0;
}
