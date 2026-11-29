#include "random.h"

#include <cstdint>
#include <future>
#include <random>
#include <thread>

#include <gtest/gtest.h>

using namespace mooncake;

namespace {
// This source has exactly the target range. There is no implementation-specific
// rescaling to account for when injecting the two boundaries.
struct FixedEntropy {
    using result_type = uint64_t;
    static constexpr uint64_t min() { return 1; }
    static constexpr uint64_t max() { return UINT64_MAX; }
    uint64_t operator()() const { return sample; }
    uint64_t sample;
};
}  // namespace

TEST(RandomTest, FreshNonzeroValueConsultsANewSourceForEveryCall) {
    size_t calls = 0;
    auto make_entropy = [&] {
        return FixedEntropy{++calls == 1 ? uint64_t{1} : UINT64_MAX};
    };
    EXPECT_EQ(freshRandomNonzeroUint64(make_entropy), 1u);
    EXPECT_EQ(freshRandomNonzeroUint64(make_entropy), UINT64_MAX);
    EXPECT_EQ(calls, 2u);
}

TEST(RandomTest, FreshNonzeroValuePropagatesEntropyFailure) {
    auto unavailable = []() -> FixedEntropy {
        throw std::runtime_error("entropy unavailable");
    };
    EXPECT_THROW(freshRandomNonzeroUint64(unavailable), std::runtime_error);
    struct UnreadableEntropy : FixedEntropy {
        uint64_t operator()() const {
            throw std::runtime_error("entropy read failed");
        }
    };
    EXPECT_THROW(freshRandomNonzeroUint64([] { return UnreadableEntropy{}; }),
                 std::runtime_error);
}

TEST(RandomTest, ReusesEngineWithinThread) {
    EXPECT_EQ(&threadLocalRandomEngine(), &threadLocalRandomEngine());
}

TEST(RandomTest, UsesDifferentEngineAcrossThreads) {
    auto* main_engine = &threadLocalRandomEngine();
    std::promise<RandomEngine*> worker_address;
    std::promise<void> release_worker;
    auto release_future = release_worker.get_future();

    std::thread worker([&] {
        worker_address.set_value(&threadLocalRandomEngine());
        release_future.wait();
    });

    EXPECT_NE(main_engine, worker_address.get_future().get());
    release_worker.set_value();
    worker.join();
}

TEST(RandomTest, RandomIndexStaysWithinBounds) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 10000; ++i) {
        EXPECT_LT(randomIndex(17, engine), 17);
    }
}

TEST(RandomTest, ExplicitEngineIsDeterministic) {
    std::mt19937_64 first(42);
    std::mt19937_64 second(42);
    for (size_t i = 0; i < 100; ++i) {
        EXPECT_EQ(randomIndex(1000, first), randomIndex(1000, second));
    }
}

TEST(RandomTest, RandomUniformIncludesRequestedBounds) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 10000; ++i) {
        int value = randomUniform(-5, 9, engine);
        EXPECT_GE(value, -5);
        EXPECT_LE(value, 9);
    }
    EXPECT_EQ(randomUniform(7, 7, engine), 7);
}

TEST(RandomTest, RandomUniformSupportsNarrowIntegers) {
    std::mt19937_64 engine(42);
    for (size_t i = 0; i < 1000; ++i) {
        auto signed_value = randomUniform<int8_t>(-5, 9, engine);
        EXPECT_GE(signed_value, -5);
        EXPECT_LE(signed_value, 9);

        auto unsigned_value = randomUniform<uint8_t>(2, 7, engine);
        EXPECT_GE(unsigned_value, 2);
        EXPECT_LE(unsigned_value, 7);
    }
    EXPECT_FALSE(randomUniform<bool>(false, false, engine));
    EXPECT_TRUE(randomUniform<bool>(true, true, engine));
}

TEST(RandomTest, RejectsInvalidBounds) {
    std::mt19937_64 engine(42);
    EXPECT_THROW(randomIndex(0, engine), std::invalid_argument);
    EXPECT_THROW(randomUniform(2, 1, engine), std::invalid_argument);
}
