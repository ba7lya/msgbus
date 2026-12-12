// SPDX-License-Identifier: MIT

///
/// @file end_to_end_test.cxx
/// @author BA7LYA (1042140025@qq.com)
/// @brief Components over one real bus: the public API driven the way an application drives it.
/// @details The unit tests isolate one type at a time; these cases put a bus, a component, an executor
/// and a matching mode together and assert what crossed, on which thread, and what the bus counted. No
/// `sleep`: every wait is the bus's own barrier (`flush`, `drain_executor`).
/// @version 0.1
/// @date 2026-12-12
/// @copyright Copyright (c) 2026 BA7LYA
///

#include <any>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <gtest/gtest.h>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "adapter.hxx"
#include "common.hxx"
#include "message.hxx"
#include "msgbus.hxx"
#include "subscriber.hxx"

namespace ba7lya::msgbus {

namespace {

TEST(integration, a_component_hears_its_own_publish_on_the_executor_it_named) {
    msgbus bus;
    ASSERT_TRUE(bus.add_executor(7, UNBOUNDED)) << "executor 7 must be free on a fresh bus";
    adapter component(bus, "line-1");

    std::atomic<int> heard { 0 };
    std::mutex guard;
    std::string seen_source;
    const auto subscribed = component.subscribe(
        "plant/+/temperature",
        [&heard, &guard, &seen_source](const message& msg) {
            {
                const std::scoped_lock lock(guard);
                seen_source = msg.meta_.source_;
            }
            heard.fetch_add(1, std::memory_order_relaxed);
        },
        dispatch_options { .executor_ = 7 }
    );
    ASSERT_TRUE(subscribed.has_value()) << subscribed.error().text_;

    component.publish_sync("plant/line1/temperature", std::any { std::uint64_t { 21 } });
    ASSERT_TRUE(bus.drain_executor(7, std::chrono::seconds { 5 })) << "the named executor must reach idle";

    EXPECT_EQ(heard.load(std::memory_order_relaxed), 1);
    {
        const std::scoped_lock lock(guard);
        EXPECT_EQ(seen_source, "line-1") << "the adapter's own source is what the message carries";
    }
    EXPECT_EQ(component.sent(), 1u);
    EXPECT_EQ(bus.dropped(), 0u) << "the executor was registered, so nothing was refused";
}

TEST(integration, an_asynchronous_publish_reaches_a_subscriber_after_flush) {
    msgbus bus;
    subscriber reader(bus);

    std::atomic<int> heard { 0 };
    const auto subscribed
        = reader.subscribe("plant/#", [&heard](const message&) { heard.fetch_add(1, std::memory_order_relaxed); });
    ASSERT_TRUE(subscribed.has_value()) << subscribed.error().text_;

    EXPECT_EQ(
        bus.publish_async("plant/line1/temperature", std::any { std::uint64_t { 21 } }), publish_status::ACCEPTED
    );
    EXPECT_TRUE(bus.flush(std::chrono::seconds { 5 })) << "the routing queue must drain";
    EXPECT_EQ(heard.load(std::memory_order_relaxed), 1)
        << "flush waits for the routing worker, which ran the inline handler";
    EXPECT_EQ(bus.routed(), 1u);
    EXPECT_EQ(reader.count(), 1u);
}

TEST(integration, prefix_mode_hears_its_own_path_and_everything_below_it) {
    msgbus bus(matcher_type::PREFIX);

    std::vector<std::string> heard;
    std::mutex guard;
    const auto subscribed = bus.subscribe("plant", [&heard, &guard](const message& msg) {
        const std::scoped_lock lock(guard);
        heard.push_back(msg.topic_);
    });
    ASSERT_TRUE(subscribed.has_value()) << subscribed.error().text_;

    bus.publish_sync("plant/line1/temperature", std::any { std::uint64_t { 21 } });
    bus.publish_sync("plant", std::any { std::uint64_t { 22 } });
    bus.publish_sync("plantx", std::any { std::uint64_t { 23 } });

    const std::scoped_lock lock(guard);
    EXPECT_EQ(heard, (std::vector<std::string> { "plant/line1/temperature", "plant" }))
        << "a prefix matches its own path and below it, never a sibling that merely shares a spelling";
    EXPECT_FALSE(bus.subscribe("plant/+", [](const message&) {})) << "PREFIX accepts no wildcard";
}

TEST(integration, a_handler_failure_lands_in_the_subscriptions_error_handler) {
    msgbus bus;
    std::atomic<bool> reported { false };

    const auto subscribed = bus.subscribe(
        "plant/#", [](const message&) { throw std::runtime_error("boom"); }, dispatch_options {},
        [&reported](const message&, const std::exception_ptr& cause) {
            reported.store(cause != nullptr, std::memory_order_relaxed);
        }
    );
    ASSERT_TRUE(subscribed.has_value()) << subscribed.error().text_;

    bus.publish_sync("plant/line1/temperature", std::any { std::uint64_t { 21 } });
    EXPECT_TRUE(reported.load(std::memory_order_relaxed)) << "the subscription's handler consumed the throw";
    EXPECT_EQ(bus.routed(), 1u) << "a consumed failure still counts as a routed message";
}

} // namespace

} // namespace ba7lya::msgbus
