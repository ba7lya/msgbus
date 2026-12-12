// SPDX-License-Identifier: MIT

///
/// @file delivery.hxx
/// @author BA7LYA (1042140025@qq.com)
/// @brief Running a resolved route: the callback, and what happens when it throws.
/// @details `router` answers which routes a topic reaches; this is the next step, and it is deliberately
/// not part of either component. The dispatcher calls it for every route that runs on the calling thread,
/// and the tests call it to run a snapshot without a bus. It touches no router state, so a worker thread
/// running it holds no lock -- the point of resolving to a snapshot first.
/// @version 0.1
/// @date 2026-12-13
/// @copyright Copyright (c) 2026 BA7LYA
///

#pragma once

#include <exception>
#include <span>

#include "message.hxx"
#include "route.hxx"

namespace ba7lya::msgbus {

///
/// @brief Runs one route, isolating whatever it throws.
/// @param route the subscription to run
/// @param msg the message it is handed
/// @return the exception the callback threw and no error handler consumed, or null when the delivery
/// completed -- or when `route.on_error_` took the failure
/// @details A throw with an error handler set is fully consumed here: it neither skips the sibling
/// subscriptions nor reaches the caller. A throw without one is returned, and the siblings are still
/// delivered either way.
/// @note An error handler that throws is swallowed: there is nowhere left to report it, and letting it out
/// would cost the remaining subscriptions their delivery.
///
[[nodiscard]]
inline std::exception_ptr deliver(const route& route, const message& msg) {
    try {
        route.callback_(msg);
    }
    catch (...) {
        const auto failure = std::current_exception();
        if (!route.on_error_) { return failure; }
        try {
            route.on_error_(msg, failure);
        }
        catch (...) { // NOLINT(bugprone-empty-catch): the swallow is the contract -- an error handler that throws has
                      // nowhere left to report it
            // Nowhere to report this. Swallowed so it cannot cost the remaining subscriptions.
        }
    }
    return nullptr;
}

///
/// @brief Runs every route, isolating each one.
/// @return the first unhandled exception, or null when every route completed or handed its failure to an
/// error handler
/// @details Every route runs regardless of what the previous one threw.
/// @note It reports only the deliveries that ran on the calling thread. A route whose executor is another
/// thread is that thread's to run, and its failures are that thread's to report.
///
[[nodiscard]]
inline std::exception_ptr deliver_all(std::span<const route> routes, const message& msg) {
    std::exception_ptr first;
    for (const auto& edge : routes) {
        if (const auto failure = deliver(edge, msg); failure && !first) { first = failure; }
    }
    return first;
}

} // namespace ba7lya::msgbus
