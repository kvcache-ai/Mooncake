#include "offload_read_scheduler.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <functional>
#include <map>
#include <mutex>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace mooncake {
namespace {

using ReadResult = tl::expected<void, ErrorCode>;
constexpr auto kWaitLimit = std::chrono::seconds(10);

std::string Key(const std::string &prefix, int i) {
    char buffer[16];
    std::snprintf(buffer, sizeof(buffer), "%02d", i);
    return prefix + buffer;
}

// key -> one slice of `bytes` (the pointer is never dereferenced); keys are
// zero-padded, so their sorted order is their index order.
OffloadReadObjects MakeObjects(const std::string &prefix, int count,
                               uint64_t bytes) {
    OffloadReadObjects objects;
    for (int i = 0; i < count; ++i) {
        objects.emplace(Key(prefix, i),
                        std::vector<Slice>{Slice{nullptr, bytes}});
    }
    return objects;
}

std::set<std::string> KeysOf(const OffloadReadObjects &objects) {
    std::set<std::string> keys;
    for (const auto &object : objects) keys.insert(object.first);
    return keys;
}

std::vector<std::set<std::string>> Membership(
    const std::vector<OffloadReadChunk> &chunks) {
    std::vector<std::set<std::string>> membership;
    for (const auto &chunk : chunks)
        membership.push_back(KeysOf(chunk.objects));
    return membership;
}

// Lets `count` calls meet: Arrive() returns once that many have arrived (or
// after kWaitLimit, failing the test), so they are all in flight together.
class Rendezvous {
   public:
    explicit Rendezvous(size_t count) : count_(count) {}

    void Arrive() {
        std::unique_lock<std::mutex> lock(mu_);
        ++arrived_;
        cv_.notify_all();
        EXPECT_TRUE(cv_.wait_for(lock, kWaitLimit,
                                 [this] { return arrived_ >= count_; }))
            << arrived_ << " of " << count_ << " arrived";
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    size_t count_;
    size_t arrived_ = 0;
};

// A flag one thread raises and others wait for.
class Signal {
   public:
    void Raise() {
        std::lock_guard<std::mutex> lock(mu_);
        raised_ = true;
        cv_.notify_all();
    }

    void Wait() {
        std::unique_lock<std::mutex> lock(mu_);
        EXPECT_TRUE(cv_.wait_for(lock, kWaitLimit, [this] { return raised_; }));
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    bool raised_ = false;
};

// Time for a failing chunk's thread to record the failure after its reader
// returned, before a sibling chunk finishes. The failing thread's own next
// pick does not depend on it.
void LetTheFailureLand() {
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
}

// ---- SplitOffloadReadChunks ----

TEST(SplitOffloadReadChunksTest, GreedySplitRespectsCap) {
    // 11 keys of 6 MiB with a 64 MiB cap: 10 + 1 (the 11th would make 66).
    const auto chunks =
        SplitOffloadReadChunks(MakeObjects("k", 11, 6ULL << 20), 64ULL << 20);
    ASSERT_EQ(chunks.size(), 2u);
    EXPECT_EQ(chunks[0].objects.size(), 10u);
    EXPECT_EQ(chunks[0].bytes, 60ULL << 20);
    EXPECT_EQ(chunks[1].objects.size(), 1u);
    EXPECT_EQ(chunks[1].objects.begin()->first, "k10");
}

TEST(SplitOffloadReadChunksTest, OversizedObjectGetsOwnChunk) {
    OffloadReadObjects objects;
    objects.emplace("big", std::vector<Slice>{Slice{nullptr, 100}});
    objects.emplace("small", std::vector<Slice>{Slice{nullptr, 1}});
    const auto chunks = SplitOffloadReadChunks(objects, 10);
    ASSERT_EQ(chunks.size(), 2u);
    EXPECT_EQ(Membership(chunks),
              (std::vector<std::set<std::string>>{{"big"}, {"small"}}));
    EXPECT_EQ(chunks[0].bytes, 100u);
    EXPECT_EQ(chunks[1].bytes, 1u);
}

TEST(SplitOffloadReadChunksTest, ZeroCapKeepsOneChunk) {
    const auto chunks =
        SplitOffloadReadChunks(MakeObjects("k", 50, 1 << 20), 0);
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0].objects.size(), 50u);
}

TEST(SplitOffloadReadChunksTest, EveryKeyInExactlyOneChunkWithItsSlices) {
    OffloadReadObjects objects;
    std::vector<char> buffer(64);
    for (int i = 0; i < 16; ++i) {
        // Two slices per object; bytes are summed across slices.
        objects.emplace(Key("k", i),
                        std::vector<Slice>{Slice{buffer.data() + i, 3},
                                           Slice{buffer.data() + 32 + i, 4}});
    }
    const auto chunks = SplitOffloadReadChunks(objects, 15);
    std::map<std::string, int> seen;
    for (const auto &chunk : chunks) {
        EXPECT_LE(chunk.bytes, 15u);
        uint64_t bytes = 0;
        for (const auto &[key, slices] : chunk.objects) {
            ++seen[key];
            EXPECT_EQ(slices.size(), 2u);
            EXPECT_EQ(slices[0].ptr, objects.at(key)[0].ptr);
            EXPECT_EQ(slices[1].ptr, objects.at(key)[1].ptr);
            bytes += OffloadReadObjectBytes(slices);
        }
        EXPECT_EQ(bytes, chunk.bytes);
    }
    EXPECT_EQ(chunks.size(), 8u);  // 7-byte objects, two per 15-byte chunk
    ASSERT_EQ(seen.size(), objects.size());
    for (const auto &[key, count] : seen) EXPECT_EQ(count, 1) << key;
}

// Concurrent readers of one batch must send the same chunks, whatever order
// their maps iterate in, so that the owner's cold-read singleflight (keyed by
// a batch's keys and sizes) can share each chunk's SSD read between them.
TEST(SplitOffloadReadChunksTest, ChunksDependOnlyOnKeysAndSizes) {
    // Uneven sizes, so a different order would close chunks elsewhere.
    const std::vector<uint64_t> sizes = {5, 1, 4, 4, 2, 7, 3, 3, 6, 1, 2, 5};
    OffloadReadObjects forward;
    OffloadReadObjects backward;
    backward.reserve(1024);  // other bucket count, other iteration order
    for (size_t i = 0; i < sizes.size(); ++i) {
        forward.emplace(Key("k", i), std::vector<Slice>{{nullptr, sizes[i]}});
    }
    for (size_t i = sizes.size(); i-- > 0;) {
        backward.emplace(Key("k", i), std::vector<Slice>{{nullptr, sizes[i]}});
    }
    const auto a = SplitOffloadReadChunks(forward, 10);
    const auto b = SplitOffloadReadChunks(backward, 10);
    // Greedy in key order: 5+1+4 | 4+2 | 7+3 | 3+6+1 | 2+5.
    const std::vector<std::set<std::string>> expected = {{"k00", "k01", "k02"},
                                                         {"k03", "k04"},
                                                         {"k05", "k06"},
                                                         {"k07", "k08", "k09"},
                                                         {"k10", "k11"}};
    EXPECT_EQ(Membership(a), expected);
    EXPECT_EQ(Membership(b), expected);
    for (size_t i = 0; i < a.size() && i < b.size(); ++i) {
        EXPECT_EQ(a[i].bytes, b[i].bytes) << i;
    }
}

TEST(SplitOffloadReadChunksTest, IsSplitOnlyWhenMoreThanOneChunk) {
    EXPECT_FALSE(OffloadReadIsSplit(MakeObjects("k", 8, 1 << 20), 0));
    EXPECT_FALSE(OffloadReadIsSplit(MakeObjects("k", 8, 1 << 20), 8 << 20));
    EXPECT_TRUE(OffloadReadIsSplit(MakeObjects("k", 9, 1 << 20), 8 << 20));
    EXPECT_FALSE(OffloadReadIsSplit(MakeObjects("k", 1, 512 << 20), 1 << 20));
    EXPECT_FALSE(OffloadReadIsSplit(OffloadReadObjects{}, 1));
}

// ---- OffloadReadErrorIsKeyLocal ----

TEST(OffloadReadErrorTest, OnlyKeyDataErrorsAreKeyLocal) {
    for (ErrorCode error :
         {ErrorCode::INVALID_KEY, ErrorCode::OBJECT_NOT_FOUND,
          ErrorCode::BUCKET_NOT_FOUND, ErrorCode::FILE_NOT_FOUND,
          ErrorCode::FILE_OPEN_FAIL, ErrorCode::FILE_READ_FAIL}) {
        EXPECT_TRUE(OffloadReadErrorIsKeyLocal(error)) << error;
    }
    for (ErrorCode error :
         {ErrorCode::RPC_FAIL, ErrorCode::TRANSFER_FAIL,
          ErrorCode::BUFFER_OVERFLOW, ErrorCode::OBJECT_HAS_LEASE,
          ErrorCode::LEASE_EXPIRED, ErrorCode::INTERNAL_ERROR,
          ErrorCode::INVALID_PARAMS}) {
        EXPECT_FALSE(OffloadReadErrorIsKeyLocal(error)) << error;
    }
}

// ---- RunOffloadReadPipeline ----

// Source bytes of every key and a reader that copies them into a chunk's
// destination slices, the way the owner's transfer fills them.
struct CopyingSource {
    std::map<std::string, std::string> values;
    std::mutex mu;
    std::map<std::string, int> reads;

    // Each object's destination is split into two slices of `dest`.
    OffloadReadObjects Destinations(std::map<std::string, std::string> &dest) {
        OffloadReadObjects objects;
        for (const auto &[key, value] : values) {
            auto &buffer = dest[key];
            buffer.assign(value.size(), '\0');
            const size_t head = value.size() / 3;
            objects.emplace(
                key, std::vector<Slice>{
                         Slice{buffer.data(), head},
                         Slice{buffer.data() + head, value.size() - head}});
        }
        return objects;
    }

    OffloadChunkReader reader() {
        return [this](const std::string &,
                      OffloadReadObjects &objects) -> ReadResult {
            for (auto &[key, slices] : objects) {
                const std::string &value = values.at(key);
                size_t offset = 0;
                for (auto &slice : slices) {
                    std::memcpy(slice.ptr, value.data() + offset, slice.size);
                    offset += slice.size;
                }
                std::lock_guard<std::mutex> lock(mu);
                ++reads[key];
            }
            return {};
        };
    }
};

// Single-key chunks k00..k{count-1}, in that order.
std::vector<OffloadReadChunk> SingleKeyChunks(int count) {
    std::vector<OffloadReadChunk> chunks;
    for (int i = 0; i < count; ++i) {
        chunks.push_back(OffloadReadChunk{
            {{Key("k", i), std::vector<Slice>{Slice{nullptr, 1}}}}, 1});
    }
    return chunks;
}

std::string ChunkKey(const OffloadReadObjects &objects) {
    return objects.begin()->first;
}

int ChunkIndex(const OffloadReadObjects &objects) {
    return std::stoi(ChunkKey(objects).substr(1));
}

std::vector<ErrorCode> Errors(const std::vector<OffloadChunkResult> &results) {
    std::vector<ErrorCode> errors;
    for (const auto &result : results) errors.push_back(result.error);
    return errors;
}

std::vector<bool> Started(const std::vector<OffloadChunkResult> &results) {
    std::vector<bool> started;
    for (const auto &result : results) started.push_back(result.started);
    return started;
}

std::vector<ErrorCode> Repeat(ErrorCode error, size_t count) {
    return std::vector<ErrorCode>(count, error);
}

std::vector<bool> FirstN(size_t n, size_t count) {
    std::vector<bool> started(count, false);
    for (size_t i = 0; i < n && i < count; ++i) started[i] = true;
    return started;
}

TEST(OffloadReadPipelineTest, MultiChunkReadFillsEveryDestination) {
    CopyingSource source;
    for (int i = 0; i < 40; ++i) {
        std::string value(1000 + 37 * i, '\0');
        for (size_t j = 0; j < value.size(); ++j) {
            value[j] = static_cast<char>((i * 31 + j * 7) % 251);
        }
        source.values.emplace(Key("k", i), std::move(value));
    }
    std::map<std::string, std::string> dest;
    const auto objects = source.Destinations(dest);
    auto chunks = SplitOffloadReadChunks(objects, 8 << 10);
    ASSERT_GT(chunks.size(), 4u);
    OffloadReadPipelineStats stats;
    const auto results =
        RunOffloadReadPipeline("owner", chunks, 4, source.reader(), {}, &stats);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, chunks.size()));
    EXPECT_EQ(stats.chunks, chunks.size());
    EXPECT_EQ(stats.started, chunks.size());
    EXPECT_EQ(stats.failed, 0u);
    EXPECT_EQ(stats.threads, 4u);
    ASSERT_EQ(source.reads.size(), source.values.size());
    for (const auto &[key, value] : source.values) {
        EXPECT_EQ(source.reads[key], 1) << key;
        EXPECT_EQ(dest[key], value) << key;
    }
}

TEST(OffloadReadPipelineTest, PassesTheOwnerEndpointToEveryChunk) {
    auto chunks = SingleKeyChunks(6);
    std::mutex mu;
    std::set<std::string> endpoints;
    RunOffloadReadPipeline(
        "owner-a:1234", chunks, 3,
        [&](const std::string &endpoint, OffloadReadObjects &) -> ReadResult {
            std::lock_guard<std::mutex> lock(mu);
            endpoints.insert(endpoint);
            return {};
        });
    EXPECT_EQ(endpoints, std::set<std::string>{"owner-a:1234"});
}

// K chunks in flight on K threads: K - 1 helpers and the calling thread. The
// first K reads only return once all K are in flight, so they must be on K
// different threads.
TEST(OffloadReadPipelineTest, ReadsKChunksAtOnceOnKThreads) {
    constexpr size_t kConcurrency = 3;
    auto chunks = SingleKeyChunks(32);
    Rendezvous first_window(kConcurrency);
    std::atomic<int> in_flight{0};
    std::atomic<int> peak{0};
    std::mutex mu;
    std::set<std::thread::id> threads;
    int spawns = 0;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, kConcurrency,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            const int now = ++in_flight;
            int prev = peak.load();
            while (now > prev && !peak.compare_exchange_weak(prev, now)) {
            }
            {
                std::lock_guard<std::mutex> lock(mu);
                threads.insert(std::this_thread::get_id());
            }
            if (ChunkIndex(objects) < static_cast<int>(kConcurrency)) {
                first_window.Arrive();
            }
            --in_flight;
            return {};
        },
        {}, &stats,
        [&](std::function<void()> work) {
            ++spawns;
            return std::thread(std::move(work));
        });
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 32));
    EXPECT_EQ(peak.load(), static_cast<int>(kConcurrency));
    EXPECT_EQ(spawns, static_cast<int>(kConcurrency) - 1);
    EXPECT_EQ(stats.threads, kConcurrency);
    EXPECT_EQ(threads.size(), kConcurrency);
    EXPECT_TRUE(threads.count(std::this_thread::get_id()))
        << "the calling thread did not read any chunk";
}

TEST(OffloadReadPipelineTest, NoMoreThreadsThanChunks) {
    auto chunks = SingleKeyChunks(2);
    int spawns = 0;
    OffloadReadPipelineStats stats;
    RunOffloadReadPipeline(
        "owner", chunks, 8,
        [](const std::string &, OffloadReadObjects &) -> ReadResult {
            return {};
        },
        {}, &stats,
        [&](std::function<void()> work) {
            ++spawns;
            return std::thread(std::move(work));
        });
    EXPECT_EQ(spawns, 1);
    EXPECT_EQ(stats.threads, 2u);
}

// A thread takes the next chunk as soon as its own is done: a slow chunk
// does not hold up the chunks behind it.
TEST(OffloadReadPipelineTest, SlowChunkDoesNotHoldUpTheOthers) {
    auto chunks = SingleKeyChunks(10);
    Signal others_done;
    std::atomic<int> others{0};
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 2,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            if (ChunkIndex(objects) == 0) {
                others_done.Wait();  // k01..k09, all on the other thread
            } else if (++others == 9) {
                others_done.Raise();
            }
            return {};
        });
    EXPECT_EQ(others.load(), 9);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 10));
}

// After a failure the chunks not yet started are not read; the chunks read
// before keep OK.
TEST(OffloadReadPipelineTest, SerialReadStopsAtTheFirstFailure) {
    auto chunks = SingleKeyChunks(10);
    std::vector<std::string> order;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 1,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            order.push_back(ChunkKey(objects));
            if (order.back() == "k03") {
                return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
            }
            return {};
        },
        {}, &stats);
    EXPECT_EQ(order, (std::vector<std::string>{"k00", "k01", "k02", "k03"}));
    EXPECT_EQ(Started(results), FirstN(4, 10));
    EXPECT_EQ(results[3].error, ErrorCode::BUFFER_OVERFLOW);
    for (size_t i = 0; i < 3; ++i) EXPECT_EQ(results[i].error, ErrorCode::OK);
    EXPECT_EQ(stats.started, 4u);
    EXPECT_EQ(stats.failed, 1u);
    EXPECT_EQ(stats.threads, 1u);
}

// After a failure no chunk is started, but the chunks already in flight are
// waited for: each holds owner staging until its own read returns, and they
// refer to the caller's chunks and destinations. Their own results are kept.
TEST(OffloadReadPipelineTest, FailureWaitsForInFlightChunksAndStartsNoMore) {
    auto chunks = SingleKeyChunks(12);
    Rendezvous first_window(4);
    Signal k0_failed;
    std::atomic<int> held{0};  // reads in progress ("staging leases")
    std::atomic<int> reads{0};
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 4,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            ++held;
            ++reads;
            first_window.Arrive();
            ReadResult r{};
            if (ChunkIndex(objects) == 0) {
                r = tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
                k0_failed.Raise();
            } else {
                k0_failed.Wait();
                LetTheFailureLand();
            }
            --held;
            return r;
        },
        {}, &stats);
    EXPECT_EQ(held.load(), 0) << "returned before an in-flight chunk ended";
    EXPECT_EQ(reads.load(), 4);  // the first window only
    EXPECT_EQ(stats.started, 4u);
    EXPECT_EQ(stats.failed, 1u);
    EXPECT_EQ(Started(results), FirstN(4, 12));
    EXPECT_EQ(results[0].error, ErrorCode::OBJECT_HAS_LEASE);
    for (size_t i = 1; i < 4; ++i) EXPECT_EQ(results[i].error, ErrorCode::OK);
}

// A failure of a chunk that is not the lowest in flight also stops the read:
// the thread freed by k00 takes no further chunk.
TEST(OffloadReadPipelineTest, FailureOfAnyInFlightChunkStopsTheRead) {
    auto chunks = SingleKeyChunks(10);
    Rendezvous both(2);
    Signal k1_failed;
    std::mutex mu;
    std::vector<std::string> started;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 2,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            {
                std::lock_guard<std::mutex> lock(mu);
                started.push_back(ChunkKey(objects));
            }
            both.Arrive();
            if (ChunkIndex(objects) == 1) {
                k1_failed.Raise();
                return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
            }
            k1_failed.Wait();
            LetTheFailureLand();
            return {};
        });
    EXPECT_EQ(started.size(), 2u) << "a chunk was started after k01 failed";
    EXPECT_EQ(Started(results), FirstN(2, 10));
    EXPECT_EQ(results[0].error, ErrorCode::OK);
    EXPECT_EQ(results[1].error, ErrorCode::TRANSFER_FAIL);
}

// The owner could not find or read the failed chunk's keys: the other
// chunks, with other keys, are still read. Errors about the owner or the
// whole read stop it.
TEST(OffloadReadPipelineTest, OnlyErrorsThatAreNotKeyLocalStopTheRead) {
    for (ErrorCode error :
         {ErrorCode::INVALID_KEY, ErrorCode::BUCKET_NOT_FOUND,
          ErrorCode::FILE_READ_FAIL, ErrorCode::RPC_FAIL,
          ErrorCode::TRANSFER_FAIL, ErrorCode::BUFFER_OVERFLOW,
          ErrorCode::OBJECT_HAS_LEASE, ErrorCode::LEASE_EXPIRED}) {
        SCOPED_TRACE(toString(error));
        auto chunks = SingleKeyChunks(6);
        int reads = 0;
        const auto results = RunOffloadReadPipeline(
            "owner", chunks, 1,
            [&](const std::string &,
                OffloadReadObjects &objects) -> ReadResult {
                ++reads;
                if (ChunkIndex(objects) == 2) return tl::make_unexpected(error);
                return {};
            });
        const bool key_local = OffloadReadErrorIsKeyLocal(error);
        EXPECT_EQ(reads, key_local ? 6 : 3);
        EXPECT_EQ(Started(results), FirstN(key_local ? 6 : 3, 6));
        EXPECT_EQ(results[2].error, error);
        EXPECT_EQ(results[2].stop_error(), key_local ? ErrorCode::OK : error);
    }
}

TEST(OffloadReadPipelineTest, ThrowingReaderFailsItsChunkWithInternalError) {
    auto chunks = SingleKeyChunks(6);
    Rendezvous both(2);
    Signal k0_threw;
    std::atomic<int> reads{0};
    std::vector<OffloadChunkResult> results;
    EXPECT_NO_THROW(results = RunOffloadReadPipeline(
                        "owner", chunks, 2,
                        [&](const std::string &,
                            OffloadReadObjects &objects) -> ReadResult {
                            ++reads;
                            both.Arrive();
                            if (ChunkIndex(objects) == 0) {
                                k0_threw.Raise();
                                throw std::runtime_error("boom");
                            }
                            k0_threw.Wait();
                            LetTheFailureLand();
                            return {};
                        }));
    EXPECT_EQ(reads.load(), 2);  // k00 and k01, nothing after the throw
    EXPECT_EQ(Started(results), FirstN(2, 6));
    EXPECT_EQ(results[0].error, ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(results[1].error, ErrorCode::OK);
}

std::system_error ThreadLimit() {
    return std::system_error(
        std::make_error_code(std::errc::resource_unavailable_try_again),
        "injected");
}

// std::thread throws std::system_error when no thread can be started. The
// read then goes on with the threads that did start: same result, fewer
// chunks in flight.
TEST(OffloadReadPipelineTest, ThreadStartFailureReadsWithTheThreadsStarted) {
    auto chunks = SingleKeyChunks(8);
    std::mutex mu;
    std::map<std::string, int> reads;
    std::set<std::thread::id> threads;
    int spawns = 0;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 4,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            std::lock_guard<std::mutex> lock(mu);
            ++reads[ChunkKey(objects)];
            threads.insert(std::this_thread::get_id());
            return {};
        },
        {}, &stats,
        [&](std::function<void()> work) -> std::thread {
            if (++spawns == 2) throw ThreadLimit();
            return std::thread(std::move(work));
        });
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 8));
    EXPECT_EQ(spawns, 2) << "kept trying to start threads after a failure";
    EXPECT_EQ(stats.started, 8u);
    EXPECT_EQ(stats.threads, 2u);
    EXPECT_LE(threads.size(), 2u);
    ASSERT_EQ(reads.size(), 8u);
    for (const auto &[key, count] : reads) EXPECT_EQ(count, 1) << key;
}

TEST(OffloadReadPipelineTest, NoThreadStartsReadsOnTheCallingThread) {
    auto chunks = SingleKeyChunks(8);
    const auto caller = std::this_thread::get_id();
    int reads = 0;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 4,
        [&](const std::string &, OffloadReadObjects &) -> ReadResult {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            ++reads;
            return {};
        },
        {}, &stats,
        [](std::function<void()>) -> std::thread { throw ThreadLimit(); });
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 8));
    EXPECT_EQ(reads, 8);
    EXPECT_EQ(stats.threads, 1u);
}

TEST(OffloadReadPipelineTest, NoThreadStartsThenReadFailureStops) {
    auto chunks = SingleKeyChunks(8);
    int reads = 0;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 4,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            ++reads;
            if (ChunkIndex(objects) == 1) {
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            return {};
        },
        {}, &stats,
        [](std::function<void()>) -> std::thread { throw ThreadLimit(); });
    EXPECT_EQ(reads, 2);  // k00 and k01, both on the calling thread
    EXPECT_EQ(stats.started, 2u);
    EXPECT_EQ(Started(results), FirstN(2, 8));
    EXPECT_EQ(results[1].error, ErrorCode::RPC_FAIL);
}

TEST(OffloadReadPipelineTest, SingleSlotNeverStartsThreads) {
    auto chunks = SingleKeyChunks(5);
    const auto caller = std::this_thread::get_id();
    int reads = 0;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 1,
        [&](const std::string &, OffloadReadObjects &) -> ReadResult {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            ++reads;
            return {};
        },
        {}, nullptr,
        [](std::function<void()>) -> std::thread {
            ADD_FAILURE() << "a thread was started for a single slot";
            return {};
        });
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 5));
    EXPECT_EQ(reads, 5);
}

TEST(OffloadReadPipelineTest, EmptyIsNoop) {
    std::vector<OffloadReadChunk> chunks;
    OffloadReadPipelineStats stats;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 4,
        [](const std::string &, OffloadReadObjects &) -> ReadResult {
            ADD_FAILURE() << "reader called with no chunks";
            return {};
        },
        {}, &stats);
    EXPECT_TRUE(results.empty());
    EXPECT_EQ(stats.chunks, 0u);
    EXPECT_EQ(stats.started, 0u);
}

// The key check runs right after each chunk's read, on the thread that read
// it, and only for chunks that were read.
TEST(OffloadReadPipelineTest, KeyCheckRunsAfterEachReadOnItsThread) {
    auto chunks = SplitOffloadReadChunks(MakeObjects("k", 12, 1), 3);
    ASSERT_EQ(chunks.size(), 4u);
    std::mutex mu;
    std::map<std::string, std::thread::id> read_on;
    std::map<std::string, int> checks;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 2,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            std::lock_guard<std::mutex> lock(mu);
            for (const auto &object : objects) {
                read_on[object.first] = std::this_thread::get_id();
            }
            // k06..k08 are not read, so they must not be checked.
            if (objects.count("k06")) {
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            return {};
        },
        [&](const std::string &key) {
            std::lock_guard<std::mutex> lock(mu);
            EXPECT_TRUE(read_on.count(key)) << key << " checked before read";
            EXPECT_EQ(read_on[key], std::this_thread::get_id()) << key;
            ++checks[key];
            return ErrorCode::OK;
        });
    EXPECT_EQ(checks.size(), 9u);
    for (const auto &[key, count] : checks) EXPECT_EQ(count, 1) << key;
    EXPECT_FALSE(checks.count("k06"));
    EXPECT_EQ(results[2].error, ErrorCode::FILE_READ_FAIL);
    EXPECT_TRUE(results[3].started) << "a key-local error stopped the read";
}

TEST(OffloadReadPipelineTest, ThrowingKeyCheckFailsItsChunk) {
    auto chunks = SingleKeyChunks(4);
    int reads = 0;
    const auto results = RunOffloadReadPipeline(
        "owner", chunks, 1,
        [&](const std::string &, OffloadReadObjects &) -> ReadResult {
            ++reads;
            return {};
        },
        [](const std::string &key) -> ErrorCode {
            if (key == "k01") throw std::out_of_range("no such key");
            return ErrorCode::OK;
        });
    EXPECT_EQ(reads, 2);
    EXPECT_EQ(results[1].error, ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(results[1].failed_keys.empty());
    EXPECT_EQ(Started(results), FirstN(2, 4));
}

// ---- ReadOffloadObjectsInChunks ----

// Records every reader call (on any thread) and fails the calls whose keys
// include one of `fail_keys`. With wait_for_calls > 0, a call returns only
// once that many calls have arrived, so they are all in flight together.
struct RecordingReader {
    std::mutex mu;
    std::condition_variable cv;
    std::vector<std::set<std::string>> calls;
    std::vector<std::thread::id> threads;
    std::map<std::string, ErrorCode> fail_keys;
    size_t wait_for_calls = 0;

    OffloadChunkReader reader() {
        return [this](const std::string &,
                      OffloadReadObjects &objects) -> ReadResult {
            std::unique_lock<std::mutex> lock(mu);
            calls.push_back(KeysOf(objects));
            threads.push_back(std::this_thread::get_id());
            cv.notify_all();
            EXPECT_TRUE(cv.wait_for(lock, kWaitLimit, [this] {
                return calls.size() >= wait_for_calls;
            }));
            for (const auto &object : objects) {
                auto it = fail_keys.find(object.first);
                if (it != fail_keys.end()) {
                    return tl::make_unexpected(it->second);
                }
            }
            return {};
        };
    }
};

std::set<std::string> KeyRange(int first, int last) {
    std::set<std::string> keys;
    for (int i = first; i <= last; ++i) keys.insert(Key("k", i));
    return keys;
}

// Chunk bytes 0 (the default): one read of all the owner's keys on the
// calling thread, and a failure fails every key, as before chunking. The key
// check is left to the caller.
TEST(ReadOffloadObjectsInChunksTest, ZeroChunkBytesReadsEverythingOnce) {
    auto objects = MakeObjects("k", 20, 1 << 20);
    RecordingReader recorder;
    int checks = 0;
    const OffloadKeyCheck check = [&checks](const std::string &) {
        ++checks;
        return ErrorCode::OK;
    };
    OffloadReadPipelineStats stats;
    auto read = ReadOffloadObjectsInChunks("owner", objects, 0, 4,
                                           recorder.reader(), check, &stats);
    EXPECT_TRUE(read.failed_keys.empty());
    EXPECT_FALSE(read.keys_checked);
    ASSERT_EQ(recorder.calls.size(), 1u);
    EXPECT_EQ(recorder.calls[0], KeysOf(objects));
    EXPECT_EQ(recorder.threads[0], std::this_thread::get_id());
    EXPECT_EQ(stats.chunks, 1u);
    EXPECT_EQ(checks, 0);

    recorder.calls.clear();
    recorder.fail_keys["k07"] = ErrorCode::BUFFER_OVERFLOW;
    read = ReadOffloadObjectsInChunks("owner", objects, 0, 4, recorder.reader(),
                                      check);
    ASSERT_EQ(recorder.calls.size(), 1u);
    ASSERT_EQ(read.failed_keys.size(), objects.size());
    for (const auto &[key, error] : read.failed_keys) {
        EXPECT_EQ(error, ErrorCode::BUFFER_OVERFLOW) << key;
    }
    EXPECT_EQ(checks, 0);
}

// A read that fits in one chunk, or a single object, is one read as before.
TEST(ReadOffloadObjectsInChunksTest, SmallReadOrSingleObjectIsOneRead) {
    RecordingReader recorder;
    auto small = MakeObjects("k", 8, 1 << 20);
    EXPECT_TRUE(ReadOffloadObjectsInChunks("owner", small, 8 << 20, 4,
                                           recorder.reader())
                    .failed_keys.empty());
    auto big = MakeObjects("big", 1, 512 << 20);
    EXPECT_TRUE(
        ReadOffloadObjectsInChunks("owner", big, 64 << 20, 4, recorder.reader())
            .failed_keys.empty());
    ASSERT_EQ(recorder.calls.size(), 2u);
    EXPECT_EQ(recorder.calls[0], KeysOf(small));
    EXPECT_EQ(recorder.calls[1], KeysOf(big));
    for (const auto &thread : recorder.threads) {
        EXPECT_EQ(thread, std::this_thread::get_id());
    }
}

TEST(ReadOffloadObjectsInChunksTest, LargeReadIsSplitIntoBoundedChunks) {
    auto objects = MakeObjects("k", 64, 1 << 20);
    RecordingReader recorder;
    std::atomic<int> checks{0};
    OffloadReadPipelineStats stats;
    const auto read = ReadOffloadObjectsInChunks(
        "owner", objects, 8 << 20, 4, recorder.reader(),
        [&checks](const std::string &) {
            ++checks;
            return ErrorCode::OK;
        },
        &stats);
    EXPECT_TRUE(read.failed_keys.empty());
    EXPECT_TRUE(read.keys_checked);
    EXPECT_EQ(checks.load(), 64);
    EXPECT_EQ(stats.chunks, 8u);
    EXPECT_EQ(stats.started, 8u);
    ASSERT_EQ(recorder.calls.size(), 8u);
    std::set<std::set<std::string>> calls(recorder.calls.begin(),
                                          recorder.calls.end());
    for (int i = 0; i < 8; ++i) {
        EXPECT_TRUE(calls.count(KeyRange(8 * i, 8 * i + 7))) << i;
    }
}

// A failed chunk fails only its own keys (and the keys of the chunks it kept
// from starting): the chunks read before it keep their data.
TEST(ReadOffloadObjectsInChunksTest, FailedChunkFailsOnlyItsKeys) {
    auto objects = MakeObjects("k", 12, 1 << 20);
    // Serial: chunks of 3 keys in key order; the 3rd chunk fails.
    RecordingReader serial;
    serial.fail_keys["k07"] = ErrorCode::BUFFER_OVERFLOW;
    auto read = ReadOffloadObjectsInChunks("owner", objects, 3 << 20, 1,
                                           serial.reader());
    ASSERT_EQ(serial.calls.size(), 3u) << "a chunk was read after the failure";
    EXPECT_EQ(serial.calls[2], KeyRange(6, 8));
    // 6 keys read, 3 in the failed chunk, 3 in the chunk never sent.
    EXPECT_EQ(read.failed_keys.size(), 6u);
    for (const auto &key : KeyRange(6, 11)) {
        ASSERT_TRUE(read.failed_keys.count(key)) << key;
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::BUFFER_OVERFLOW) << key;
    }

    // Concurrent: every chunk is in flight at once and only one fails, so
    // only that chunk's keys fail.
    RecordingReader concurrent;
    concurrent.fail_keys["k05"] = ErrorCode::BUFFER_OVERFLOW;
    concurrent.wait_for_calls = 4;
    read = ReadOffloadObjectsInChunks("owner", objects, 3 << 20, 4,
                                      concurrent.reader());
    ASSERT_EQ(concurrent.calls.size(), 4u);
    ASSERT_EQ(read.failed_keys.size(), 3u);
    for (const auto &key : KeyRange(3, 5)) {
        ASSERT_TRUE(read.failed_keys.count(key)) << key;
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::BUFFER_OVERFLOW);
    }
}

// A key-local error fails its chunk's keys only, and the read goes on.
TEST(ReadOffloadObjectsInChunksTest, KeyLocalFailureDoesNotStopTheRead) {
    auto objects = MakeObjects("k", 12, 1 << 20);
    RecordingReader recorder;
    recorder.fail_keys["k04"] = ErrorCode::FILE_READ_FAIL;
    const auto read = ReadOffloadObjectsInChunks("owner", objects, 3 << 20, 1,
                                                 recorder.reader());
    EXPECT_EQ(recorder.calls.size(), 4u);
    ASSERT_EQ(read.failed_keys.size(), 3u);
    for (const auto &key : KeyRange(3, 5)) {
        ASSERT_TRUE(read.failed_keys.count(key)) << key;
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::FILE_READ_FAIL);
    }
}

// The unsent keys fail with the error of the failed chunk with the lowest
// index among those that stopped the read.
TEST(ReadOffloadObjectsInChunksTest, UnsentKeysGetTheLowestIndexStopError) {
    auto objects = MakeObjects("k", 12, 1 << 20);
    // Both of the first two chunks fail while in flight together.
    RecordingReader both;
    both.wait_for_calls = 2;
    both.fail_keys["k00"] = ErrorCode::RPC_FAIL;
    both.fail_keys["k03"] = ErrorCode::BUFFER_OVERFLOW;
    auto read =
        ReadOffloadObjectsInChunks("owner", objects, 3 << 20, 2, both.reader());
    ASSERT_EQ(both.calls.size(), 2u);
    ASSERT_EQ(read.failed_keys.size(), 12u);
    for (const auto &key : KeyRange(0, 2)) {
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::RPC_FAIL) << key;
    }
    for (const auto &key : KeyRange(3, 5)) {
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::BUFFER_OVERFLOW) << key;
    }
    for (const auto &key : KeyRange(6, 11)) {
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::RPC_FAIL) << key;
    }

    // A key-local failure before the stop is not the unsent keys' error.
    RecordingReader serial;
    serial.fail_keys["k00"] = ErrorCode::INVALID_KEY;
    serial.fail_keys["k03"] = ErrorCode::TRANSFER_FAIL;
    read = ReadOffloadObjectsInChunks("owner", objects, 3 << 20, 1,
                                      serial.reader());
    ASSERT_EQ(serial.calls.size(), 2u);
    for (const auto &key : KeyRange(0, 2)) {
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::INVALID_KEY) << key;
    }
    for (const auto &key : KeyRange(3, 11)) {
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::TRANSFER_FAIL) << key;
    }
}

// The master lease is rechecked right after each chunk: keys whose lease ran
// out fail with LEASE_EXPIRED, keys read within their lease keep their data,
// and no further chunk is sent.
TEST(ReadOffloadObjectsInChunksTest, ExpiredLeaseFailsItsKeysAndStopsTheRead) {
    auto objects = MakeObjects("k", 12, 1 << 20);
    RecordingReader recorder;
    const auto read = ReadOffloadObjectsInChunks(
        "owner", objects, 3 << 20, 1, recorder.reader(),
        [](const std::string &key) {
            return key == "k07" ? ErrorCode::LEASE_EXPIRED : ErrorCode::OK;
        });
    EXPECT_TRUE(read.keys_checked);
    ASSERT_EQ(recorder.calls.size(), 3u);
    ASSERT_EQ(read.failed_keys.size(), 4u);
    for (const auto &key : {"k07", "k09", "k10", "k11"}) {
        ASSERT_TRUE(read.failed_keys.count(key)) << key;
        EXPECT_EQ(read.failed_keys.at(key), ErrorCode::LEASE_EXPIRED) << key;
    }
}

TEST(ReadOffloadObjectsInChunksTest, LogsOneSummaryPerSplitRead) {
    FLAGS_logtostderr = true;
    auto objects = MakeObjects("k", 12, 1 << 20);
    RecordingReader recorder;
    recorder.fail_keys["k04"] = ErrorCode::FILE_READ_FAIL;
    recorder.fail_keys["k07"] = ErrorCode::BUFFER_OVERFLOW;
    testing::internal::CaptureStderr();
    const auto read = ReadOffloadObjectsInChunks("owner-x", objects, 3 << 20, 1,
                                                 recorder.reader());
    const std::string log = testing::internal::GetCapturedStderr();
    EXPECT_EQ(read.failed_keys.size(), 9u);
    size_t summaries = 0;
    for (size_t at = log.find("Offload read from owner-x:");
         at != std::string::npos;
         at = log.find("Offload read from owner-x:", at + 1)) {
        ++summaries;
    }
    EXPECT_EQ(summaries, 1u) << log;
    EXPECT_NE(log.find("12 keys, 12582912 bytes in 4 chunks"),
              std::string::npos)
        << log;
    EXPECT_NE(log.find("2 of 3 sent chunks failed, 1 not sent; 9 of 12 keys "
                       "failed (BUFFER_OVERFLOW: 6, FILE_READ_FAIL: 3)"),
              std::string::npos)
        << log;
}

TEST(ReadOffloadObjectsInChunksTest, FormatsErrorCountsByCode) {
    EXPECT_EQ(FormatOffloadReadErrorCounts({}), "");
    EXPECT_EQ(FormatOffloadReadErrorCounts({{"a", ErrorCode::LEASE_EXPIRED},
                                            {"b", ErrorCode::BUFFER_OVERFLOW},
                                            {"c", ErrorCode::LEASE_EXPIRED}}),
              "BUFFER_OVERFLOW: 1, LEASE_EXPIRED: 2");
}

// ---- PlanOffloadReadChunks ----

using Owners = std::unordered_map<std::string, OffloadReadObjects>;

std::vector<std::string> ChunkOwners(const OffloadReadPlan &plan) {
    std::vector<std::string> owners;
    for (const auto &planned : plan.chunks) {
        owners.push_back(plan.endpoints[planned.owner]);
    }
    return owners;
}

// Owners with more chunks first in each round, ties by endpoint; owners
// without objects get no chunk.
TEST(PlanOffloadReadChunksTest, InterleavesOwnersRoundRobin) {
    Owners owners;
    owners["a"] = MakeObjects("a", 3, 10);  // 3 chunks at cap 10
    owners["b"] = MakeObjects("b", 1, 10);  // 1 chunk
    owners["c"] = MakeObjects("c", 2, 10);  // 2 chunks
    owners["d"] = {};
    const auto plan = PlanOffloadReadChunks(owners, 10);
    EXPECT_EQ(plan.endpoints, (std::vector<std::string>{"a", "c", "b"}));
    EXPECT_EQ(ChunkOwners(plan),
              (std::vector<std::string>{"a", "c", "b", "a", "c", "a"}));
    std::vector<std::set<std::string>> membership;
    for (const auto &planned : plan.chunks) {
        membership.push_back(KeysOf(planned.chunk.objects));
    }
    EXPECT_EQ(membership,
              (std::vector<std::set<std::string>>{
                  {"a00"}, {"c00"}, {"b00"}, {"a01"}, {"c01"}, {"a02"}}));
}

// Each owner's chunks are the per-owner split, in its order.
TEST(PlanOffloadReadChunksTest, SameChunksAsThePerOwnerSplit) {
    Owners owners;
    owners["x"] = MakeObjects("x", 23, 3 << 20);
    owners["y"] = MakeObjects("y", 9, 5 << 20);
    for (uint64_t cap : {uint64_t{0}, uint64_t{8} << 20, uint64_t{1} << 20}) {
        SCOPED_TRACE(cap);
        const auto plan = PlanOffloadReadChunks(owners, cap);
        for (const auto &[endpoint, objects] : owners) {
            std::vector<OffloadReadChunk> planned;
            for (const auto &chunk : plan.chunks) {
                if (plan.endpoints[chunk.owner] == endpoint) {
                    planned.push_back(chunk.chunk);
                }
            }
            const auto split = SplitOffloadReadChunks(objects, cap);
            EXPECT_EQ(Membership(planned), Membership(split)) << endpoint;
        }
    }
    // Chunk bytes 0: one chunk per owner.
    EXPECT_EQ(PlanOffloadReadChunks(owners, 0).chunks.size(), 2u);
}

// ---- OffloadReadChunkSelector ----

// Random plans, slot counts and orders of Take and Done (a fixed seed),
// checked against a model: each Take returns the first chunk in plan order
// whose owner is below the cap of max(1, slots - 1) chunks in flight, or of
// any owner with chunks left once only one owner has any; never more than
// `slots` are held. kNone once every chunk was handed out.
TEST(OffloadReadChunkSelectorTest, MatchesTheModel) {
    std::mt19937_64 rng(42);
    size_t capped_skips = 0;
    for (int iteration = 0; iteration < 3000; ++iteration) {
        SCOPED_TRACE("iteration " + std::to_string(iteration));
        const int owner_count = 1 + rng() % 5;
        Owners owners;
        for (int o = 0; o < owner_count; ++o) {
            const std::string endpoint(1, static_cast<char>('a' + o));
            owners[endpoint] = MakeObjects(endpoint, rng() % 12, 1);
        }
        const auto plan = PlanOffloadReadChunks(owners, 1);
        if (plan.chunks.empty()) continue;
        const size_t slots =
            std::clamp<size_t>(1 + rng() % 8, 1, plan.chunks.size());
        const size_t cap = slots > 1 ? slots - 1 : 1;
        OffloadReadChunkSelector selector(plan, slots);

        const size_t n = plan.endpoints.size();
        std::vector<std::vector<size_t>> chunks(n);
        for (size_t i = 0; i < plan.chunks.size(); ++i) {
            chunks[plan.chunks[i].owner].push_back(i);
        }
        std::vector<size_t> next(n, 0), in_flight(n, 0);
        std::vector<size_t> held;
        std::set<size_t> taken;
        for (;;) {
            const bool all_taken = taken.size() == plan.chunks.size();
            if (all_taken && held.empty()) {
                EXPECT_EQ(selector.Take(), OffloadReadChunkSelector::kNone);
                break;
            }
            const bool take =
                held.size() < slots && (held.empty() || rng() % 3 != 0);
            if (!take) {
                const size_t at = rng() % held.size();
                const size_t owner = plan.chunks[held[at]].owner;
                selector.Done(owner);
                --in_flight[owner];
                held.erase(held.begin() + at);
                continue;
            }
            size_t owners_left = 0;
            for (size_t o = 0; o < n; ++o) {
                owners_left += next[o] < chunks[o].size();
            }
            size_t expected = OffloadReadChunkSelector::kNone;
            for (size_t o = 0; o < n; ++o) {
                if (next[o] == chunks[o].size()) continue;
                if (owners_left > 1 && in_flight[o] >= cap) {
                    ++capped_skips;
                    continue;
                }
                expected = std::min(expected, chunks[o][next[o]]);
            }
            const size_t index = selector.Take();
            if (all_taken) {
                ASSERT_EQ(index, OffloadReadChunkSelector::kNone);
                continue;
            }
            // A free slot never needs the fallback.
            ASSERT_NE(expected, OffloadReadChunkSelector::kNone)
                << held.size() << " of " << slots << " held";
            ASSERT_EQ(index, expected);
            ASSERT_TRUE(taken.insert(index).second);
            const size_t owner = plan.chunks[index].owner;
            ++next[owner];
            ++in_flight[owner];
            held.push_back(index);
        }
    }
    EXPECT_GT(capped_skips, 0u) << "the cap was never in the way";
}

// Taking more chunks than slots without Done (which the pool never does)
// still hands out every chunk once: past the cap, the selector falls back to
// plan order rather than returning kNone early.
TEST(OffloadReadChunkSelectorTest, FallbackHandsOutEveryChunk) {
    Owners owners;
    owners["a"] = MakeObjects("a", 3, 1);
    owners["b"] = MakeObjects("b", 3, 1);
    const auto plan = PlanOffloadReadChunks(owners, 1);
    OffloadReadChunkSelector selector(plan, 2);
    std::set<size_t> taken;
    for (int i = 0; i < 6; ++i) {
        const size_t index = selector.Take();
        ASSERT_NE(index, OffloadReadChunkSelector::kNone);
        EXPECT_TRUE(taken.insert(index).second);
    }
    EXPECT_EQ(selector.Take(), OffloadReadChunkSelector::kNone);
}

// ---- RunOffloadReadPool / ReadOffloadObjectsPooled ----

// Counts reads per key (on any thread) and fails each read with the error
// fail(key, attempt) returns for its first key that has one.
struct CountingReader {
    std::mutex mu;
    std::vector<std::string> order;  // first key of each read
    std::map<std::string, int> attempts;
    std::map<std::string, std::vector<std::thread::id>> threads;
    std::function<ErrorCode(const std::string &, int)> fail =
        [](const std::string &, int) { return ErrorCode::OK; };

    OffloadChunkReader reader() {
        return [this](const std::string &endpoint,
                      OffloadReadObjects &objects) -> ReadResult {
            std::lock_guard<std::mutex> lock(mu);
            order.push_back(KeysOf(objects).begin()->substr(0, 3));
            ErrorCode error = ErrorCode::OK;
            for (const auto &object : objects) {
                EXPECT_EQ(object.first.substr(0, endpoint.size()), endpoint)
                    << "read from the wrong owner";
                const int attempt = ++attempts[object.first];
                threads[object.first].push_back(std::this_thread::get_id());
                if (error == ErrorCode::OK) error = fail(object.first, attempt);
            }
            if (error != ErrorCode::OK) return tl::make_unexpected(error);
            return {};
        };
    }

    int Reads(const std::string &prefix) {
        std::lock_guard<std::mutex> lock(mu);
        int reads = 0;
        for (const auto &[key, count] : attempts) {
            if (key.rfind(prefix, 0) == 0) reads += count;
        }
        return reads;
    }
};

// `count` single-key chunks per owner, keys <owner>00, <owner>01, ...
Owners SingleKeyOwners(const std::map<std::string, int> &counts) {
    Owners owners;
    for (const auto &[endpoint, count] : counts) {
        owners[endpoint] = MakeObjects(endpoint, count, 1);
    }
    return owners;
}

TEST(OffloadReadPoolTest, ReadsEveryChunkOnceFromItsOwner) {
    Owners owners;
    owners["a"] = MakeObjects("a", 20, 10);
    owners["b"] = MakeObjects("b", 7, 10);
    auto plan = PlanOffloadReadChunks(owners, 30);  // 3 keys per chunk
    ASSERT_EQ(plan.chunks.size(), 10u);
    CountingReader reader;
    OffloadReadPoolStats stats;
    const auto results =
        RunOffloadReadPool(plan, 4, 1, reader.reader(), {}, &stats);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 10));
    ASSERT_EQ(reader.attempts.size(), 27u);
    for (const auto &[key, count] : reader.attempts) {
        EXPECT_EQ(count, 1) << key;
    }
    EXPECT_EQ(stats.owners, 2u);
    EXPECT_EQ(stats.chunks, 10u);
    EXPECT_EQ(stats.started, 10u);
    EXPECT_EQ(stats.failed, 0u);
    EXPECT_EQ(stats.retries, 0u);
    EXPECT_EQ(stats.tripped_owners, 0u);
    EXPECT_EQ(stats.threads, 4u);
}

// One slot reads the plan in order on the calling thread: the owners take
// turns instead of one owner's chunks being read after the other's.
TEST(OffloadReadPoolTest, SingleSlotReadsTheOwnersInTurn) {
    auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 3}, {"b", 3}}), 1);
    CountingReader reader;
    const auto caller = std::this_thread::get_id();
    const auto results = RunOffloadReadPool(
        plan, 1, 0, reader.reader(), {}, nullptr,
        [](std::function<void()>) -> std::thread {
            ADD_FAILURE() << "a thread was started for a single slot";
            return {};
        });
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 6));
    EXPECT_EQ(reader.order, (std::vector<std::string>{"a00", "b00", "a01",
                                                      "b01", "a02", "b02"}));
    for (const auto &[key, threads] : reader.threads) {
        EXPECT_EQ(threads, std::vector<std::thread::id>{caller}) << key;
    }
}

// K chunks of the call in flight at once, across owners, and never more: the
// first K reads only return once all K are in flight.
TEST(OffloadReadPoolTest, ReadsKChunksAtOnceAcrossOwnersAndNeverMore) {
    constexpr size_t kSlots = 3;
    auto plan = PlanOffloadReadChunks(
        SingleKeyOwners({{"a", 8}, {"b", 8}, {"c", 8}, {"d", 8}}), 1);
    ASSERT_EQ(plan.chunks.size(), 32u);
    Rendezvous first_window(kSlots);
    std::atomic<int> in_flight{0};
    std::atomic<int> peak{0};
    std::atomic<int> reads{0};
    std::mutex mu;
    std::set<std::string> first_owners;
    OffloadReadPoolStats stats;
    const auto results = RunOffloadReadPool(
        plan, kSlots, 0,
        [&](const std::string &endpoint, OffloadReadObjects &) -> ReadResult {
            const int now = ++in_flight;
            int prev = peak.load();
            while (now > prev && !peak.compare_exchange_weak(prev, now)) {
            }
            if (++reads <= static_cast<int>(kSlots)) {
                {
                    std::lock_guard<std::mutex> lock(mu);
                    first_owners.insert(endpoint);
                }
                first_window.Arrive();
            }
            --in_flight;
            return {};
        },
        {}, &stats);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 32));
    EXPECT_EQ(peak.load(), static_cast<int>(kSlots));
    EXPECT_EQ(stats.threads, kSlots);
    // The first window holds one chunk of each of three owners.
    EXPECT_EQ(first_owners.size(), kSlots);
}

// A slot takes the next chunk as soon as its own is done: a slow chunk holds
// up only its own slot. b00 returns only after the other slot has read every
// chunk of a.
TEST(OffloadReadPoolTest, SlowChunkDoesNotHoldUpTheOthers) {
    auto plan =
        PlanOffloadReadChunks(SingleKeyOwners({{"a", 10}, {"b", 1}}), 1);
    Signal a_done;
    std::atomic<int> a_reads{0};
    const auto results = RunOffloadReadPool(
        plan, 2, 0,
        [&](const std::string &endpoint, OffloadReadObjects &) -> ReadResult {
            if (endpoint == "b") {
                a_done.Wait();
            } else if (++a_reads == 10) {
                a_done.Raise();
            }
            return {};
        });
    EXPECT_EQ(a_reads.load(), 10);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 11));
}

// Errors that do not trip the owner fail only the keys of their own chunk:
// the owner's other chunks are still read (without the pool, all but the
// key-local ones would stop the owner's read).
TEST(OffloadReadPoolTest, FailedChunkFailsOnlyItsKeys) {
    for (ErrorCode error : {ErrorCode::TRANSFER_FAIL, ErrorCode::FILE_READ_FAIL,
                            ErrorCode::INVALID_KEY, ErrorCode::INTERNAL_ERROR,
                            ErrorCode::LEASE_EXPIRED}) {
        SCOPED_TRACE(toString(error));
        Owners owners;
        owners["a"] = MakeObjects("a", 12, 1 << 20);
        owners["b"] = MakeObjects("b", 6, 1 << 20);
        CountingReader reader;
        reader.fail = [error](const std::string &key, int) {
            return key == "a04" ? error : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        // Chunks of 3 keys, one at a time, no retries.
        auto reads = ReadOffloadObjectsPooled(owners, 3 << 20, 1, 0,
                                              reader.reader(), {}, &stats);
        EXPECT_EQ(reader.Reads("a"), 12);
        EXPECT_EQ(reader.Reads("b"), 6);
        EXPECT_EQ(stats.started, 6u);
        EXPECT_EQ(stats.failed, 1u);
        EXPECT_EQ(stats.tripped_owners, 0u);
        ASSERT_EQ(reads.size(), 2u);
        EXPECT_TRUE(reads["b"].failed_keys.empty());
        ASSERT_EQ(reads["a"].failed_keys.size(), 3u);
        for (const auto &key : {"a03", "a04", "a05"}) {
            ASSERT_TRUE(reads["a"].failed_keys.count(key)) << key;
            EXPECT_EQ(reads["a"].failed_keys.at(key), error) << key;
        }
    }
}

// TRANSFER_FAIL is read once more, in the same slot right away; a chunk that
// then reads fine keeps its data. A chunk that fails again counts once
// toward its owner's failures in a row, so the owner is not tripped.
TEST(OffloadReadPoolTest, TransferFailIsRetriedOnceInItsSlot) {
    auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 3}}), 1);
    CountingReader reader;
    reader.fail = [](const std::string &key, int attempt) {
        if (key == "a00" && attempt == 1) return ErrorCode::TRANSFER_FAIL;
        if (key == "a02") return ErrorCode::TRANSFER_FAIL;  // every time
        return ErrorCode::OK;
    };
    OffloadReadPoolStats stats;
    const auto results =
        RunOffloadReadPool(plan, 1, 3, reader.reader(), {}, &stats);
    EXPECT_EQ(reader.order,
              (std::vector<std::string>{"a00", "a00", "a01", "a02", "a02"}));
    EXPECT_EQ(Errors(results),
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::OK,
                                      ErrorCode::TRANSFER_FAIL}));
    EXPECT_EQ(stats.retries, 2u);
    EXPECT_EQ(stats.failed, 1u);
    EXPECT_EQ(stats.tripped_owners, 0u);

    // With several slots, the retry is still on the thread of the first read.
    plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 8}, {"b", 8}}), 1);
    CountingReader concurrent;
    concurrent.fail = [](const std::string &, int attempt) {
        return attempt == 1 ? ErrorCode::TRANSFER_FAIL : ErrorCode::OK;
    };
    EXPECT_EQ(Errors(RunOffloadReadPool(plan, 4, 16, concurrent.reader())),
              Repeat(ErrorCode::OK, 16));
    for (const auto &[key, threads] : concurrent.threads) {
        ASSERT_EQ(threads.size(), 2u) << key;
        EXPECT_EQ(threads[0], threads[1]) << key;
    }
}

// No other error is retried, even while the budget lasts (nor is RPC_FAIL,
// which trips the owner; see RpcFailTripsTheOwnerAtOnce).
TEST(OffloadReadPoolTest, OnlyTransferFailIsRetried) {
    for (ErrorCode error :
         {ErrorCode::INTERNAL_ERROR, ErrorCode::INVALID_PARAMS,
          ErrorCode::FILE_READ_FAIL}) {
        SCOPED_TRACE(toString(error));
        auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 3}}), 1);
        CountingReader reader;
        reader.fail = [error](const std::string &key, int) {
            return key == "a01" ? error : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        const auto results =
            RunOffloadReadPool(plan, 1, 3, reader.reader(), {}, &stats);
        EXPECT_EQ(reader.order,
                  (std::vector<std::string>{"a00", "a01", "a02"}));
        EXPECT_EQ(Errors(results), (std::vector<ErrorCode>{ErrorCode::OK, error,
                                                           ErrorCode::OK}));
        EXPECT_EQ(stats.retries, 0u);
        EXPECT_EQ(stats.tripped_owners, 0u);
    }
}

// The retry budget is per call: however many chunks fail, at most that many
// re-reads, and no chunk is read more than twice. Every other chunk of each
// owner fails, so no owner has two failed chunks in a row and every chunk is
// read.
TEST(OffloadReadPoolTest, RetriesNeverExceedTheCallBudget) {
    for (size_t budget : {0, 1, 3}) {
        SCOPED_TRACE(budget);
        auto plan =
            PlanOffloadReadChunks(SingleKeyOwners({{"a", 10}, {"b", 10}}), 1);
        CountingReader reader;
        reader.fail = [](const std::string &key, int) {
            return (key.back() - '0') % 2 == 0 ? ErrorCode::TRANSFER_FAIL
                                               : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        const auto results =
            RunOffloadReadPool(plan, 1, budget, reader.reader(), {}, &stats);
        std::vector<ErrorCode> expected;
        for (size_t i = 0; i < 20; ++i) {
            // Plan order a00, b00, a01, b01, ...: even keys fail.
            expected.push_back((i / 2) % 2 == 0 ? ErrorCode::TRANSFER_FAIL
                                                : ErrorCode::OK);
        }
        EXPECT_EQ(Errors(results), expected);
        EXPECT_EQ(stats.retries, budget);
        EXPECT_EQ(reader.Reads(""), static_cast<int>(20 + budget));
        for (const auto &[key, count] : reader.attempts) {
            EXPECT_LE(count, 2) << key;
        }
        EXPECT_EQ(stats.tripped_owners, 0u);
    }
}

// A retry is read in the slot of the failed read: with every first read
// failing, the call still never has more than `slots` reads in flight.
TEST(OffloadReadPoolTest, RetriesStayWithinTheSlots) {
    constexpr size_t kSlots = 3;
    auto plan = PlanOffloadReadChunks(
        SingleKeyOwners({{"a", 8}, {"b", 8}, {"c", 8}, {"d", 8}}), 1);
    std::mutex mu;
    std::map<std::string, int> attempts;
    std::atomic<int> in_flight{0};
    std::atomic<int> peak{0};
    OffloadReadPoolStats stats;
    const auto results = RunOffloadReadPool(
        plan, kSlots, 32,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            const int now = ++in_flight;
            int prev = peak.load();
            while (now > prev && !peak.compare_exchange_weak(prev, now)) {
            }
            int attempt;
            {
                std::lock_guard<std::mutex> lock(mu);
                attempt = ++attempts[ChunkKey(objects)];
            }
            std::this_thread::sleep_for(std::chrono::microseconds(200));
            --in_flight;
            if (attempt == 1)
                return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
            return {};
        },
        {}, &stats);
    EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 32));
    EXPECT_EQ(stats.retries, 32u);
    EXPECT_LE(peak.load(), static_cast<int>(kSlots));
    EXPECT_EQ(stats.tripped_owners, 0u);
}

// OBJECT_HAS_LEASE, BUFFER_OVERFLOW and RPC_TIMEOUT are not retried, and the
// owner's chunks not yet started are not sent; the other owner is read in
// full.
TEST(OffloadReadPoolTest, OverloadErrorTripsTheOwnerWithoutRetry) {
    for (ErrorCode error :
         {ErrorCode::OBJECT_HAS_LEASE, ErrorCode::BUFFER_OVERFLOW,
          ErrorCode::RPC_TIMEOUT}) {
        SCOPED_TRACE(toString(error));
        Owners owners = SingleKeyOwners({{"a", 5}, {"b", 5}});
        CountingReader reader;
        reader.fail = [error](const std::string &key, int) {
            return key == "a01" ? error : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        auto reads = ReadOffloadObjectsPooled(owners, 1, 1, 3, reader.reader(),
                                              {}, &stats);
        EXPECT_EQ(reader.order,
                  (std::vector<std::string>{"a00", "b00", "a01", "b01", "b02",
                                            "b03", "b04"}));
        EXPECT_EQ(stats.retries, 0u);
        EXPECT_EQ(stats.started, 7u);
        EXPECT_EQ(stats.failed, 1u);
        EXPECT_EQ(stats.tripped_owners, 1u);
        EXPECT_TRUE(reads["b"].failed_keys.empty());
        const std::unordered_map<std::string, ErrorCode> expected = {
            {"a01", error}, {"a02", error}, {"a03", error}, {"a04", error}};
        EXPECT_EQ(reads["a"].failed_keys, expected);
    }
}

// Chunks of a tripped owner that are already in flight finish and keep
// their data; no further chunk is sent to it.
TEST(OffloadReadPoolTest, TripWaitsForTheOwnersChunksInFlight) {
    auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 9}}), 1);
    Rendezvous first_window(3);
    Signal a00_failed;
    std::atomic<int> held{0};
    std::atomic<int> reads{0};
    OffloadReadPoolStats stats;
    const auto results = RunOffloadReadPool(
        plan, 3, 3,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            ++held;
            ++reads;
            first_window.Arrive();
            ReadResult result{};
            if (ChunkKey(objects) == "a00") {
                result = tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
                a00_failed.Raise();
            } else {
                a00_failed.Wait();
                LetTheFailureLand();
            }
            --held;
            return result;
        },
        {}, &stats);
    EXPECT_EQ(held.load(), 0) << "returned before an in-flight chunk ended";
    EXPECT_EQ(reads.load(), 3);
    EXPECT_EQ(Started(results), FirstN(3, 9));
    EXPECT_EQ(results[0].error, ErrorCode::BUFFER_OVERFLOW);
    EXPECT_EQ(results[1].error, ErrorCode::OK);
    EXPECT_EQ(results[2].error, ErrorCode::OK);
    for (size_t i = 3; i < 9; ++i) {
        EXPECT_EQ(results[i].error, ErrorCode::BUFFER_OVERFLOW) << i;
    }
    EXPECT_EQ(stats.started, 3u);
    EXPECT_EQ(stats.failed, 1u);
}

// The first RPC_FAIL trips the owner, as it stops the owner's read without
// the pool: it is not retried, and the owner's chunks not yet started are not
// sent. The RPC client has already tried to reach the owner, so each further
// chunk would most likely wait as long to fail.
TEST(OffloadReadPoolTest, RpcFailTripsTheOwnerAtOnce) {
    {
        SCOPED_TRACE("one slot");
        CountingReader reader;
        reader.fail = [](const std::string &key, int) {
            return key == "a01" ? ErrorCode::RPC_FAIL : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        auto reads =
            ReadOffloadObjectsPooled(SingleKeyOwners({{"a", 5}, {"b", 4}}), 1,
                                     1, 3, reader.reader(), {}, &stats);
        EXPECT_EQ(reader.order, (std::vector<std::string>{
                                    "a00", "b00", "a01", "b01", "b02", "b03"}));
        EXPECT_EQ(stats.retries, 0u);
        EXPECT_EQ(stats.tripped_owners, 1u);
        const auto rpc_fail = ErrorCode::RPC_FAIL;
        EXPECT_EQ(
            reads["a"].failed_keys,
            (std::unordered_map<std::string, ErrorCode>{{"a01", rpc_fail},
                                                        {"a02", rpc_fail},
                                                        {"a03", rpc_fail},
                                                        {"a04", rpc_fail}}));
        EXPECT_TRUE(reads["b"].failed_keys.empty());
    }
    {
        SCOPED_TRACE("an unreachable owner and several slots");
        // Each slot sends the unreachable owner at most one chunk: its own
        // RPC_FAIL trips the owner before it takes the next chunk.
        constexpr size_t kSlots = 4;
        CountingReader reader;
        reader.fail = [](const std::string &key, int) {
            return key[0] == 'a' ? ErrorCode::RPC_FAIL : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        auto reads =
            ReadOffloadObjectsPooled(SingleKeyOwners({{"a", 8}, {"b", 8}}), 1,
                                     kSlots, 3, reader.reader(), {}, &stats);
        EXPECT_GE(reader.Reads("a"), 1);
        EXPECT_LE(reader.Reads("a"), static_cast<int>(kSlots));
        EXPECT_EQ(reader.Reads("b"), 8);
        EXPECT_EQ(stats.retries, 0u);
        EXPECT_EQ(stats.tripped_owners, 1u);
        EXPECT_EQ(reads["a"].failed_keys.size(), 8u);
        EXPECT_TRUE(reads["b"].failed_keys.empty());
    }
}

// The second chunk of an owner in a row to fail with an error that is not
// key-local trips the owner, whatever the error: an owner that fails fast
// gets a bounded number of chunks. A chunk that reads resets the count.
TEST(OffloadReadPoolTest, TwoFailedChunksInARowTripTheOwner) {
    for (ErrorCode error :
         {ErrorCode::INTERNAL_ERROR, ErrorCode::INVALID_PARAMS,
          ErrorCode::TRANSFER_FAIL}) {
        SCOPED_TRACE(toString(error));
        CountingReader reader;
        reader.fail = [error](const std::string &key, int) {
            return key[0] == 'a' ? error : ErrorCode::OK;
        };
        OffloadReadPoolStats stats;
        auto reads =
            ReadOffloadObjectsPooled(SingleKeyOwners({{"a", 20}, {"b", 5}}), 1,
                                     1, 1, reader.reader(), {}, &stats);
        // A TRANSFER_FAIL is retried once (budget 1); the chunk still counts
        // once.
        std::vector<std::string> order{"a00", "b00", "a01", "b01",
                                       "b02", "b03", "b04"};
        if (error == ErrorCode::TRANSFER_FAIL)
            order.insert(order.begin(), "a00");
        EXPECT_EQ(reader.order, order);
        EXPECT_EQ(stats.tripped_owners, 1u);
        ASSERT_EQ(reads["a"].failed_keys.size(), 20u);
        for (const auto &[key, key_error] : reads["a"].failed_keys) {
            EXPECT_EQ(key_error, error) << key;
        }
        EXPECT_TRUE(reads["b"].failed_keys.empty());
    }
    {
        SCOPED_TRACE("a chunk that reads resets the count");
        CountingReader reader;
        reader.fail = [](const std::string &key, int) {
            return key == "a00" || key == "a02" || key == "a04" || key == "a05"
                       ? ErrorCode::INTERNAL_ERROR
                       : ErrorCode::OK;
        };
        auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 8}}), 1);
        OffloadReadPoolStats stats;
        const auto results =
            RunOffloadReadPool(plan, 1, 0, reader.reader(), {}, &stats);
        EXPECT_EQ(reader.Reads("a"), 6);
        EXPECT_EQ(stats.tripped_owners, 1u);
        EXPECT_EQ(Started(results), FirstN(6, 8));
    }
    {
        SCOPED_TRACE("several slots");
        // With K slots, an owner gets at most K + 1 chunks: the two that trip
        // it and the K - 1 that may be in flight meanwhile.
        constexpr size_t kSlots = 4;
        CountingReader reader;
        reader.fail = [](const std::string &, int) {
            return ErrorCode::INTERNAL_ERROR;
        };
        OffloadReadPoolStats stats;
        auto reads =
            ReadOffloadObjectsPooled(SingleKeyOwners({{"a", 40}, {"b", 40}}), 1,
                                     kSlots, 1, reader.reader(), {}, &stats);
        EXPECT_LE(reader.Reads("a"), static_cast<int>(kSlots + 1));
        EXPECT_LE(reader.Reads("b"), static_cast<int>(kSlots + 1));
        EXPECT_EQ(stats.tripped_owners, 2u);
        EXPECT_EQ(reads["a"].failed_keys.size(), 40u);
        EXPECT_EQ(reads["b"].failed_keys.size(), 40u);
    }
}

// A tripped owner's chunk is not retried even while the budget lasts.
TEST(OffloadReadPoolTest, TrippedOwnersChunkIsNotRetried) {
    auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 4}}), 1);
    Rendezvous both(2);
    Signal tripped;
    std::atomic<int> reads{0};
    OffloadReadPoolStats stats;
    const auto results = RunOffloadReadPool(
        plan, 2, 3,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            if (++reads > 2) return {};
            both.Arrive();
            if (ChunkKey(objects) == "a00") {
                tripped.Raise();
                return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
            }
            tripped.Wait();
            LetTheFailureLand();
            return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
        },
        {}, &stats);
    EXPECT_EQ(reads.load(), 2);
    EXPECT_EQ(stats.retries, 0u);
    EXPECT_EQ(Errors(results),
              (std::vector<ErrorCode>{
                  ErrorCode::OBJECT_HAS_LEASE, ErrorCode::TRANSFER_FAIL,
                  ErrorCode::OBJECT_HAS_LEASE, ErrorCode::OBJECT_HAS_LEASE}));
}

// A master lease that ran out stops the whole call: the keys of the chunks
// read before keep their data, and no further chunk is sent to any owner.
TEST(OffloadReadPoolTest, ExpiredLeaseStopsTheWholeCall) {
    CountingReader reader;
    std::atomic<int> checks{0};
    OffloadReadPoolStats stats;
    auto reads = ReadOffloadObjectsPooled(
        SingleKeyOwners({{"a", 4}, {"b", 4}}), 1, 1, 3, reader.reader(),
        [&checks](const std::string &key) {
            ++checks;
            return key == "b01" ? ErrorCode::LEASE_EXPIRED : ErrorCode::OK;
        },
        &stats);
    EXPECT_EQ(reader.order,
              (std::vector<std::string>{"a00", "b00", "a01", "b01"}));
    EXPECT_EQ(checks.load(), 4);
    EXPECT_EQ(stats.started, 4u);
    EXPECT_EQ(stats.failed, 1u);
    EXPECT_EQ(stats.tripped_owners, 0u);
    EXPECT_TRUE(reads["a"].keys_checked);
    EXPECT_TRUE(reads["b"].keys_checked);
    const auto expired = ErrorCode::LEASE_EXPIRED;
    EXPECT_EQ(reads["a"].failed_keys,
              (std::unordered_map<std::string, ErrorCode>{{"a02", expired},
                                                          {"a03", expired}}));
    EXPECT_EQ(reads["b"].failed_keys,
              (std::unordered_map<std::string, ErrorCode>{
                  {"b01", expired}, {"b02", expired}, {"b03", expired}}));
}

// With several slots too, the expired lease stops every slot: the chunks in
// flight finish and keep their data, and no further chunk is sent. b01's
// read waits until a00, b00 and a01 are being read, so that they are read
// before its check stops the call; reads after the first four wait until it
// has.
TEST(OffloadReadPoolTest, ExpiredLeaseStopsEverySlot) {
    constexpr size_t kSlots = 3;
    Signal b01_checked;
    Signal first_three_read;
    std::mutex mu;
    std::set<std::string> read_keys;
    OffloadReadPoolStats stats;
    auto reads = ReadOffloadObjectsPooled(
        SingleKeyOwners({{"a", 8}, {"b", 8}}), 1, kSlots, 3,
        [&](const std::string &, OffloadReadObjects &objects) -> ReadResult {
            const std::string key = ChunkKey(objects);
            bool three = false;
            {
                std::lock_guard<std::mutex> lock(mu);
                read_keys.insert(key);
                three = read_keys.count("a00") && read_keys.count("b00") &&
                        read_keys.count("a01");
            }
            if (three) first_three_read.Raise();
            if (key == "b01") {
                // The chunks taken before it are being read before the check
                // below stops the call.
                first_three_read.Wait();
            } else if (key != "a00" && key != "b00" && key != "a01") {
                b01_checked.Wait();
                LetTheFailureLand();
            }
            return {};
        },
        [&](const std::string &key) {
            if (key != "b01") return ErrorCode::OK;
            b01_checked.Raise();
            return ErrorCode::LEASE_EXPIRED;
        },
        &stats);
    // The first four, and at most one more chunk per other slot.
    EXPECT_GE(read_keys.size(), 4u);
    EXPECT_LE(read_keys.size(), 4u + kSlots - 1);
    for (const char *key : {"a00", "b00", "a01", "b01"}) {
        EXPECT_TRUE(read_keys.count(key)) << key;
    }
    EXPECT_EQ(stats.started, read_keys.size());
    EXPECT_EQ(stats.retries, 0u);
    for (const auto &[endpoint, read] : reads) {
        for (int i = 0; i < 8; ++i) {
            const std::string key = Key(endpoint, i);
            SCOPED_TRACE(key);
            const auto failed = read.failed_keys.find(key);
            if (read_keys.count(key) && key != "b01") {
                EXPECT_EQ(failed, read.failed_keys.end());
            } else {
                ASSERT_NE(failed, read.failed_keys.end());
                EXPECT_EQ(failed->second, ErrorCode::LEASE_EXPIRED);
            }
        }
    }
}

// A failed read checks its chunk's keys too: once their master lease has run
// out, the chunk is not retried and no further chunk is sent, so a call
// whose reads keep failing after its lease ran out stops at once. Each slot
// reads at most once.
TEST(OffloadReadPoolTest, ExpiredLeaseAfterAFailedReadStopsTheCall) {
    for (size_t slots : {1, 4}) {
        SCOPED_TRACE(slots);
        std::atomic<int> reads{0};
        OffloadReadPoolStats stats;
        auto pooled = ReadOffloadObjectsPooled(
            SingleKeyOwners({{"a", 40}}), 1, slots, 1,
            [&reads](const std::string &, OffloadReadObjects &) -> ReadResult {
                ++reads;
                return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
            },
            [](const std::string &) { return ErrorCode::LEASE_EXPIRED; },
            &stats);
        EXPECT_GE(reads.load(), 1);
        EXPECT_LE(reads.load(), static_cast<int>(slots));
        EXPECT_EQ(stats.retries, 0u);
        EXPECT_EQ(stats.started, static_cast<size_t>(reads.load()));
        ASSERT_EQ(pooled["a"].failed_keys.size(), 40u);
        int transfer_fails = 0;
        for (const auto &[key, error] : pooled["a"].failed_keys) {
            if (error == ErrorCode::TRANSFER_FAIL) {
                ++transfer_fails;
            } else {
                EXPECT_EQ(error, ErrorCode::LEASE_EXPIRED) << key;
            }
        }
        // The keys of a failed read keep its error.
        EXPECT_EQ(transfer_fails, reads.load());
    }
}

// A key-local key-check error fails its key only.
TEST(OffloadReadPoolTest, KeyLocalCheckErrorFailsOnlyItsKey) {
    CountingReader reader;
    auto reads = ReadOffloadObjectsPooled(
        SingleKeyOwners({{"a", 4}}), 1, 1, 0, reader.reader(),
        [](const std::string &key) {
            return key == "a01" ? ErrorCode::OBJECT_NOT_FOUND : ErrorCode::OK;
        });
    EXPECT_EQ(reader.Reads("a"), 4);
    EXPECT_EQ(reads["a"].failed_keys,
              (std::unordered_map<std::string, ErrorCode>{
                  {"a01", ErrorCode::OBJECT_NOT_FOUND}}));
}

TEST(OffloadReadPoolTest, ThrowingReaderFailsOnlyItsChunk) {
    auto plan = PlanOffloadReadChunks(SingleKeyOwners({{"a", 4}}), 1);
    std::vector<OffloadChunkResult> results;
    EXPECT_NO_THROW(
        results = RunOffloadReadPool(
            plan, 2, 1,
            [](const std::string &, OffloadReadObjects &objects) -> ReadResult {
                if (ChunkKey(objects) == "a01") {
                    throw std::runtime_error("boom");
                }
                return {};
            }));
    EXPECT_EQ(Errors(results),
              (std::vector<ErrorCode>{ErrorCode::OK, ErrorCode::INTERNAL_ERROR,
                                      ErrorCode::OK, ErrorCode::OK}));
}

// If a helper thread cannot be started, the threads that did start read
// every chunk: the same result with fewer chunks in flight.
TEST(OffloadReadPoolTest, ThreadStartFailureReadsWithTheThreadsStarted) {
    for (int failing_spawn : {1, 2}) {
        SCOPED_TRACE(failing_spawn);
        auto plan =
            PlanOffloadReadChunks(SingleKeyOwners({{"a", 6}, {"b", 6}}), 1);
        CountingReader reader;
        int spawns = 0;
        OffloadReadPoolStats stats;
        const auto results =
            RunOffloadReadPool(plan, 4, 0, reader.reader(), {}, &stats,
                               [&](std::function<void()> work) -> std::thread {
                                   if (++spawns == failing_spawn)
                                       throw ThreadLimit();
                                   return std::thread(std::move(work));
                               });
        EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 12));
        EXPECT_EQ(spawns, failing_spawn);
        EXPECT_EQ(stats.threads, static_cast<size_t>(failing_spawn));
        ASSERT_EQ(reader.attempts.size(), 12u);
        for (const auto &[key, count] : reader.attempts) {
            EXPECT_EQ(count, 1) << key;
        }
    }
}

// While another owner still has chunks to send, an owner holds at most
// slots - 1 slots: owner a's reads hang until owner b has been read in full,
// which only happens if a slot is left to b. Once b has no chunk left, a may
// use every slot again: its next `slots` reads are all in flight at once.
TEST(OffloadReadPoolTest, HungOwnerLeavesASlotToTheOthers) {
    for (size_t slots : {2, 4}) {
        SCOPED_TRACE(slots);
        auto plan =
            PlanOffloadReadChunks(SingleKeyOwners({{"a", 20}, {"b", 20}}), 1);
        Signal b_done;
        Signal a_is_hung;
        std::atomic<bool> b_finished{false};
        std::atomic<int> b_reads{0};
        std::atomic<int> a_hung{0};
        std::atomic<int> a_hung_peak{0};
        std::atomic<int> a_after{0};
        Rendezvous all_slots_on_a(slots);
        const auto results = RunOffloadReadPool(
            plan, slots, 0,
            [&](const std::string &endpoint,
                OffloadReadObjects &) -> ReadResult {
                if (endpoint == "b") {
                    a_is_hung.Wait();
                    if (++b_reads == 20) {
                        b_finished = true;
                        b_done.Raise();
                    }
                    return {};
                }
                if (!b_finished) {
                    const int now = ++a_hung;
                    int prev = a_hung_peak.load();
                    while (now > prev &&
                           !a_hung_peak.compare_exchange_weak(prev, now)) {
                    }
                    a_is_hung.Raise();
                    b_done.Wait();
                    --a_hung;
                    return {};
                }
                if (++a_after <= static_cast<int>(slots)) {
                    all_slots_on_a.Arrive();
                }
                return {};
            });
        EXPECT_EQ(b_reads.load(), 20);
        EXPECT_GE(a_hung_peak.load(), 1);
        EXPECT_LE(a_hung_peak.load(), static_cast<int>(slots) - 1);
        EXPECT_EQ(Errors(results), Repeat(ErrorCode::OK, 40));
    }
}

// Random plans, slot counts, budgets, read errors, delays and key check
// errors (a fixed seed; the thread timing varies). Invariants:
// - never more than `slots` reads in flight;
// - at most `budget` re-reads, only after TRANSFER_FAIL, and no chunk is
//   read more than twice;
// - a key not reported failed had a last read that returned OK and passed
//   its key check afterwards; a key reported failed with E either had its
//   last read fail with E, failed its check with E, or was never sent;
// - every key of every owner is accounted for, by its own owner;
// - an owner with a read that failed with RPC_FAIL, RPC_TIMEOUT,
//   BUFFER_OVERFLOW or OBJECT_HAS_LEASE is tripped.
TEST(OffloadReadPoolTest, RandomizedRunsKeepTheInvariants) {
    std::mt19937_64 rng(20261210);
    static const ErrorCode kErrors[] = {
        ErrorCode::TRANSFER_FAIL,   ErrorCode::RPC_FAIL,
        ErrorCode::BUFFER_OVERFLOW, ErrorCode::OBJECT_HAS_LEASE,
        ErrorCode::RPC_TIMEOUT,     ErrorCode::FILE_READ_FAIL,
        ErrorCode::INTERNAL_ERROR,  ErrorCode::TRANSFER_FAIL,
        ErrorCode::TRANSFER_FAIL,   ErrorCode::RPC_FAIL};
    for (int iteration = 0; iteration < 150; ++iteration) {
        SCOPED_TRACE("iteration " + std::to_string(iteration));
        const int owner_count = 1 + rng() % 4;
        const size_t slots = 1 + rng() % 6;
        const size_t budget = rng() % 4;
        const uint64_t cap = 1 + rng() % 4;  // keys per chunk (1 byte each)
        const int fail_permille = (rng() % 3 == 0) ? 0 : rng() % 400;
        const int check_permille = (rng() % 2 == 0) ? 0 : rng() % 60;
        Owners owners;
        size_t total_keys = 0;
        for (int o = 0; o < owner_count; ++o) {
            const std::string endpoint(1, static_cast<char>('a' + o));
            const int keys = rng() % 30;
            owners[endpoint] = MakeObjects(endpoint, keys, 1);
            total_keys += keys;
        }
        const uint64_t seed = rng();
        auto pick = [seed](const std::string &key, int attempt, int salt) {
            return std::hash<std::string>{}(key + "#" +
                                            std::to_string(attempt) + "#" +
                                            std::to_string(salt)) ^
                   seed;
        };

        struct KeyState {
            int attempts = 0;
            ErrorCode first = ErrorCode::OK;
            ErrorCode last = ErrorCode::OK;
            bool checked = false;
            ErrorCode check = ErrorCode::OK;
        };
        std::mutex mu;
        std::map<std::string, KeyState> state;
        // Owners with a read that failed with an error that trips them.
        std::set<std::string> tripping;
        std::atomic<int> in_flight{0};
        std::atomic<int> peak{0};
        std::atomic<int> chunk_reads{0};
        const OffloadChunkReader reader =
            [&](const std::string &endpoint,
                OffloadReadObjects &objects) -> ReadResult {
            const int now = ++in_flight;
            int prev = peak.load();
            while (now > prev && !peak.compare_exchange_weak(prev, now)) {
            }
            ++chunk_reads;
            int attempt;
            {
                std::lock_guard<std::mutex> lock(mu);
                attempt = state[ChunkKey(objects)].attempts + 1;
            }
            const uint64_t h = pick(ChunkKey(objects), attempt, 0);
            ErrorCode error = ErrorCode::OK;
            if (static_cast<int>(h % 1000) < fail_permille) {
                error = kErrors[(h >> 20) % 10];
            }
            if ((h >> 40) % 4 == 0) {
                std::this_thread::sleep_for(
                    std::chrono::microseconds((h >> 44) % 100));
            }
            {
                std::lock_guard<std::mutex> lock(mu);
                if (error == ErrorCode::RPC_FAIL ||
                    error == ErrorCode::RPC_TIMEOUT ||
                    error == ErrorCode::BUFFER_OVERFLOW ||
                    error == ErrorCode::OBJECT_HAS_LEASE) {
                    tripping.insert(endpoint);
                }
                for (const auto &object : objects) {
                    EXPECT_EQ(object.first.substr(0, 1), endpoint);
                    auto &key_state = state[object.first];
                    if (++key_state.attempts == 1) key_state.first = error;
                    key_state.last = error;
                    key_state.checked = false;
                }
            }
            --in_flight;
            if (error != ErrorCode::OK) return tl::make_unexpected(error);
            return {};
        };
        const OffloadKeyCheck check = [&](const std::string &key) {
            const uint64_t h = pick(key, 0, 1);
            ErrorCode error = ErrorCode::OK;
            if (static_cast<int>(h % 1000) < check_permille) {
                error = (h >> 20) % 2 ? ErrorCode::LEASE_EXPIRED
                                      : ErrorCode::OBJECT_NOT_FOUND;
            }
            std::lock_guard<std::mutex> lock(mu);
            state[key].checked = true;
            state[key].check = error;
            return error;
        };

        OffloadReadPoolStats stats;
        const auto min_log_level = FLAGS_minloglevel;
        FLAGS_minloglevel = google::GLOG_FATAL;
        const auto reads = ReadOffloadObjectsPooled(owners, cap, slots, budget,
                                                    reader, check, &stats);
        FLAGS_minloglevel = min_log_level;

        EXPECT_LE(peak.load(), static_cast<int>(slots));
        EXPECT_LE(stats.retries, budget);
        EXPECT_GE(stats.tripped_owners, tripping.size());
        EXPECT_EQ(static_cast<size_t>(chunk_reads.load()),
                  stats.started + stats.retries);
        ASSERT_EQ(reads.size(), owners.size());
        size_t seen = 0;
        for (const auto &[endpoint, objects] : owners) {
            const auto &read = reads.at(endpoint);
            EXPECT_TRUE(read.keys_checked);
            for (const auto &failed : read.failed_keys) {
                EXPECT_TRUE(objects.count(failed.first))
                    << failed.first << " is not a key of " << endpoint;
            }
            for (const auto &object : objects) {
                ++seen;
                const std::string &key = object.first;
                const auto it = state.find(key);
                const KeyState key_state =
                    it == state.end() ? KeyState{} : it->second;
                EXPECT_LE(key_state.attempts, 2) << key;
                if (key_state.attempts == 2) {
                    EXPECT_EQ(key_state.first, ErrorCode::TRANSFER_FAIL) << key;
                }
                const auto failed = read.failed_keys.find(key);
                if (failed == read.failed_keys.end()) {
                    EXPECT_GE(key_state.attempts, 1) << key << " never read";
                    EXPECT_EQ(key_state.last, ErrorCode::OK) << key;
                    EXPECT_TRUE(key_state.checked) << key;
                    EXPECT_EQ(key_state.check, ErrorCode::OK) << key;
                } else if (key_state.attempts == 0) {
                    // Not sent: a tripped owner or a stopped call.
                    EXPECT_NE(failed->second, ErrorCode::OK) << key;
                } else if (key_state.last != ErrorCode::OK) {
                    EXPECT_EQ(failed->second, key_state.last) << key;
                } else {
                    EXPECT_TRUE(key_state.checked) << key;
                    EXPECT_NE(key_state.check, ErrorCode::OK) << key;
                    EXPECT_EQ(failed->second, key_state.check) << key;
                }
            }
        }
        EXPECT_EQ(seen, total_keys);
        if (::testing::Test::HasFailure()) break;
    }
}

TEST(OffloadReadPoolTest, EmptyIsNoop) {
    OffloadReadPoolStats stats;
    const auto reads = ReadOffloadObjectsPooled(
        Owners{{"a", {}}}, 1, 4, 1,
        [](const std::string &, OffloadReadObjects &) -> ReadResult {
            ADD_FAILURE() << "reader called with no chunks";
            return {};
        },
        {}, &stats);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_TRUE(reads.at("a").failed_keys.empty());
    EXPECT_EQ(stats.chunks, 0u);
    EXPECT_EQ(stats.started, 0u);
}

// Chunk bytes 0: each owner is one chunk, and the owners are read in
// parallel, all in flight together.
TEST(ReadOffloadObjectsPooledTest, ZeroChunkBytesReadsTheOwnersInParallel) {
    Owners owners;
    for (const char *endpoint : {"a", "b", "c"}) {
        owners[endpoint] = MakeObjects(endpoint, 5, 1 << 20);
    }
    RecordingReader recorder;
    recorder.wait_for_calls = 3;
    OffloadReadPoolStats stats;
    const auto reads = ReadOffloadObjectsPooled(owners, 0, 4, 1,
                                                recorder.reader(), {}, &stats);
    ASSERT_EQ(recorder.calls.size(), 3u);
    EXPECT_EQ(
        std::set<std::set<std::string>>(recorder.calls.begin(),
                                        recorder.calls.end()),
        (std::set<std::set<std::string>>{
            KeysOf(owners["a"]), KeysOf(owners["b"]), KeysOf(owners["c"])}));
    EXPECT_EQ(stats.threads, 3u);
    for (const auto &[endpoint, read] : reads) {
        EXPECT_TRUE(read.failed_keys.empty()) << endpoint;
        EXPECT_FALSE(read.keys_checked) << endpoint;
    }
}

TEST(ReadOffloadObjectsPooledTest, LogsOneSummaryPerCall) {
    FLAGS_logtostderr = true;
    Owners owners;
    owners["owner-x"] = MakeObjects("owner-x/", 6, 1 << 20);
    owners["owner-y"] = MakeObjects("owner-y/", 6, 1 << 20);
    CountingReader reader;
    reader.fail = [](const std::string &key, int) {
        if (key == "owner-x/01") return ErrorCode::BUFFER_OVERFLOW;
        if (key == "owner-y/04") return ErrorCode::FILE_READ_FAIL;
        return ErrorCode::OK;
    };
    testing::internal::CaptureStderr();
    const auto reads =
        ReadOffloadObjectsPooled(owners, 3 << 20, 1, 1, reader.reader());
    const std::string log = testing::internal::GetCapturedStderr();
    size_t summaries = 0;
    for (size_t at = log.find("Offload read pool:"); at != std::string::npos;
         at = log.find("Offload read pool:", at + 1)) {
        ++summaries;
    }
    EXPECT_EQ(summaries, 1u) << log;
    EXPECT_NE(log.find("Offload read pool: 2 owners, 12 keys, 12582912 bytes "
                       "in 4 chunks (cap 3145728 bytes) on 1 threads"),
              std::string::npos)
        << log;
    EXPECT_NE(log.find("2 of 3 sent chunks failed, 1 not sent, 0 retries, 1 "
                       "owners tripped; 9 of 12 keys failed (BUFFER_OVERFLOW: "
                       "6, FILE_READ_FAIL: 3)"),
              std::string::npos)
        << log;
}

// ---- OffloadReadInBackground ----

// The read runs on a thread of its own while the caller works: each side
// waits for the other to have started, which only returns if they run at
// the same time.
TEST(OffloadReadInBackgroundTest, ReadsAlongsideTheCaller) {
    Signal read_started;
    Signal caller_working;
    std::thread::id read_on;
    OffloadReadInBackground<int> read([&]() {
        read_on = std::this_thread::get_id();
        read_started.Raise();
        caller_working.Wait();
        return 42;
    });
    EXPECT_TRUE(read.in_background());
    read_started.Wait();
    caller_working.Raise();
    EXPECT_EQ(read.Join(), 42);
    EXPECT_NE(read_on, std::this_thread::get_id());
}

// If no thread can be started, Join() reads on the calling thread.
TEST(OffloadReadInBackgroundTest, ThreadStartFailureReadsOnJoin) {
    int reads = 0;
    std::thread::id read_on;
    OffloadReadInBackground<int> read(
        [&]() {
            ++reads;
            read_on = std::this_thread::get_id();
            return 7;
        },
        [](std::function<void()>) -> std::thread { throw ThreadLimit(); });
    EXPECT_FALSE(read.in_background());
    EXPECT_EQ(reads, 0);
    EXPECT_EQ(read.Join(), 7);
    EXPECT_EQ(reads, 1);
    EXPECT_EQ(read_on, std::this_thread::get_id());
}

TEST(OffloadReadInBackgroundTest, JoinRethrowsWhatTheReadThrew) {
    OffloadReadInBackground<int> read(
        []() -> int { throw std::runtime_error("boom"); });
    EXPECT_THROW(read.Join(), std::runtime_error);
}

// Join() hands the result over once: a second call throws instead of reading
// again, with or without a thread of its own.
TEST(OffloadReadInBackgroundTest, SecondJoinThrowsWithoutReadingAgain) {
    for (bool background : {true, false}) {
        SCOPED_TRACE(background);
        std::atomic<int> reads{0};
        OffloadReadInBackground<int> read(
            [&reads]() {
                ++reads;
                return 5;
            },
            background ? OffloadThreadSpawner{}
                       : [](std::function<void()>) -> std::thread {
                throw ThreadLimit();
            });
        EXPECT_EQ(read.in_background(), background);
        EXPECT_EQ(read.Join(), 5);
        EXPECT_THROW(read.Join(), std::logic_error);
        EXPECT_EQ(reads.load(), 1);
    }
}

// Without Join(), the destructor still waits for the read, which may refer
// to the caller's frame.
TEST(OffloadReadInBackgroundTest, DestructorWaitsForTheRead) {
    std::atomic<bool> done{false};
    {
        OffloadReadInBackground<int> read([&]() {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
            done = true;
            return 0;
        });
    }
    EXPECT_TRUE(done.load());
}

}  // namespace
}  // namespace mooncake
