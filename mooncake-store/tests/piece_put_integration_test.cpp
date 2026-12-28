#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "dummy_client.h"
#include "real_client.h"
#include "test_server_helpers.h"

#include <async_simple/coro/SyncAwait.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace mooncake::test {
namespace {

using mooncake::testing::InProcMaster;

constexpr size_t kMiB = 1024 * 1024;
constexpr uint64_t kSeed = 20261124;

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* cur = std::getenv(name)) {
            previous_ = cur;
        }
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (previous_) {
            setenv(name_, previous_->c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    const char* name_;
    std::optional<std::string> previous_;
};

class ScopedDummyClientStack {
   public:
    ~ScopedDummyClientStack() {
        if (dummy_) dummy_->tearDownAll();
        if (rpc_server_) rpc_server_->stop();
        if (real_client_) real_client_->tearDownAll();
    }

    void Start(const std::string& master_address) {
        static std::atomic<uint64_t> next_id{0};
        const std::string ipc_path =
            "@piece_put_dummy_" + std::to_string(getpid()) + "_" +
            std::to_string(next_id.fetch_add(1)) + ".sock";

        real_client_ = RealClient::create();
        ASSERT_EQ(real_client_->setup_real(
                      "127.0.0.1:" + std::to_string(getFreeTcpPort()),
                      "P2PHANDSHAKE", 16 * kMiB, 16 * kMiB, "tcp", "",
                      master_address, nullptr, ipc_path),
                  0);

        const int rpc_port = getFreeTcpPort();
        rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            2, rpc_port, "127.0.0.1", std::chrono::seconds(0), true);
        auto* rc = real_client_.get();
        rpc_server_->register_handler<&RealClient::service_ready_internal>(rc);
        rpc_server_->register_handler<&RealClient::ping>(rc);
        rpc_server_->register_handler<&RealClient::map_shm_internal>(rc);
        rpc_server_->register_handler<&RealClient::unmap_shm_internal>(rc);
        rpc_server_
            ->register_handler<&RealClient::unregister_shm_buffer_internal>(rc);
        rpc_server_->register_handler<&RealClient::allocate_buffer_dummy>(rc);
        rpc_server_->register_handler<&RealClient::release_buffer_dummy>(rc);
        rpc_server_->register_handler<&RealClient::batch_put_dummy_helper>(rc);
        rpc_server_
            ->register_handler<&RealClient::batch_get_ranges_dummy_helper>(rc);
        ASSERT_FALSE(rpc_server_->async_start().hasResult());

        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        bool ready = false;
        while (std::chrono::steady_clock::now() < deadline && !ready) {
            coro_rpc::coro_rpc_client probe;
            if (!async_simple::coro::syncAwait(
                    probe.connect("127.0.0.1", std::to_string(rpc_port)))) {
                auto res = async_simple::coro::syncAwait(
                    probe.call_for<&RealClient::service_ready_internal>(
                        std::chrono::seconds(1)));
                ready = res.has_value() && res.value().has_value();
            }
            if (!ready)
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ASSERT_TRUE(ready) << "Dummy RPC server did not become ready";

        dummy_ = std::make_shared<DummyClient>();
        ASSERT_EQ(dummy_->setup_dummy(16 * kMiB, 16 * kMiB,
                                      "127.0.0.1:" + std::to_string(rpc_port),
                                      ipc_path),
                  0);
    }

    const std::shared_ptr<DummyClient>& dummy() const { return dummy_; }

   private:
    std::shared_ptr<RealClient> real_client_;
    std::unique_ptr<coro_rpc::coro_rpc_server> rpc_server_;
    std::shared_ptr<DummyClient> dummy_;
};

struct IntegrationSource {
    std::vector<char> bytes;
    std::shared_ptr<Client> client;
};
struct IntegrationTarget {
    std::unique_ptr<void, decltype(&std::free)> bytes{nullptr, &std::free};
    std::shared_ptr<Client> client;
};

class PiecePutIntegrationTest : public ::testing::Test {
   protected:
    static std::shared_ptr<Client> NewClient() {
        auto c = Client::Create("127.0.0.1:" + std::to_string(getFreeTcpPort()),
                                "P2PHANDSHAKE", "tcp", std::nullopt,
                                master_.master_address());
        return c ? *c : nullptr;
    }

    static void SetUpTestSuite() {
        setenv("MC_STORE_MEMCPY", "0", 1);
        setenv("MC_RPC_PROTOCOL", "tcp", 1);
        setenv("MC_TCP_PROTO", "2", 1);
        setenv("MC_TCP_ENABLE_CONNECTION_POOL", "1", 1);
        unsetenv("MC_USE_TENT");
        unsetenv("MC_USE_TEV1");
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_http_metadata_port(0)
                                      .set_default_kv_lease_ttl(60000)
                                      .build()));
        for (auto& t : targets_) {
            t.bytes.reset(allocate_buffer_allocator_memory(64 * kMiB));
            ASSERT_NE(t.bytes.get(), nullptr);
            std::memset(t.bytes.get(), 0, 64 * kMiB);
            ASSERT_NE((t.client = NewClient()), nullptr);
            ASSERT_TRUE(
                t.client->MountSegment(t.bytes.get(), 64 * kMiB, "tcp"));
        }
        for (auto& s : sources_) {
            s.bytes.resize(8 * kMiB);
            ASSERT_NE((s.client = NewClient()), nullptr);
            ASSERT_TRUE(s.client->RegisterLocalMemory(
                s.bytes.data(), s.bytes.size(), "cpu:0", false, false));
        }
        read_buffer_.resize(kMiB);
        ASSERT_NE((reader_ = NewClient()), nullptr);
        ASSERT_TRUE(reader_->RegisterLocalMemory(
            read_buffer_.data(), read_buffer_.size(), "cpu:0", false, false));
    }

    static void TearDownTestSuite() {
        for (auto& s : sources_) {
            s.client.reset();
            s.bytes.clear();
        }
        reader_.reset();
        read_buffer_.clear();
        for (auto& t : targets_) {
            t.client.reset();
            t.bytes.reset();
        }
        master_.Stop();
    }

    void TearDown() override {
        if (reader_) {
            EXPECT_TRUE(reader_->RemoveAll(true).has_value());
        }
    }

    static char PatternByte(size_t rank, size_t key_idx, size_t byte) {
        return static_cast<char>(
            1 + (kSeed + rank * 17 + key_idx * 7 + byte * 13) % 251);
    }

    static std::pair<size_t, size_t> PartitionRange(size_t rank,
                                                    size_t total_size,
                                                    size_t producers) {
        const size_t base = total_size / producers,
                     rem = total_size % producers;
        return {rank * base + std::min(rank, rem),
                base + (rank < rem ? 1u : 0u)};
    }

    static std::vector<Client::PutItem> MakeProducerItems(
        size_t rank, const std::vector<std::string>& keys, size_t total_size,
        size_t producers, const std::string& write_id) {
        const auto [offset, length] =
            PartitionRange(rank, total_size, producers);
        std::vector<Client::PutItem> items;
        items.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            auto* data = sources_[rank].bytes.data() + i * length;
            for (size_t b = 0; b < length; ++b)
                data[b] = PatternByte(rank, i, b);
            const size_t split = length / 3;
            items.push_back(
                {keys[i],
                 {Slice{data, split}, Slice{data + split, length - split}},
                 {offset, total_size, write_id}});
        }
        return items;
    }

    static std::vector<char> ExpectedBytes(size_t key_idx, size_t total_size,
                                           size_t producers) {
        std::vector<char> out(total_size);
        for (size_t r = 0; r < producers; ++r) {
            const auto [offset, length] =
                PartitionRange(r, total_size, producers);
            for (size_t b = 0; b < length; ++b)
                out[offset + b] = PatternByte(r, key_idx, b);
        }
        return out;
    }

    static void ExpectAllOk(
        const std::vector<tl::expected<void, ErrorCode>>& results,
        size_t expected_size) {
        ASSERT_EQ(results.size(), expected_size);
        for (size_t i = 0; i < results.size(); ++i) {
            ASSERT_TRUE(results[i])
                << "i=" << i << " err=" << toString(results[i].error());
        }
    }

    static void ExpectBytesEqual(std::span<const char> actual,
                                 std::span<const char> expected,
                                 const std::string& label = "") {
        ASSERT_EQ(actual.size(), expected.size()) << label;
        const auto [a_it, e_it] =
            std::mismatch(actual.begin(), actual.end(), expected.begin());
        if (a_it != actual.end()) {
            ADD_FAILURE() << label << " mismatch at byte "
                          << (a_it - actual.begin());
        }
    }

    static void ExpectKeyBytes(const std::string& key, const QueryResult& qr,
                               std::span<const char> expected,
                               std::optional<uint64_t> offset = std::nullopt) {
        ASSERT_LE(expected.size(), read_buffer_.size());
        std::memset(read_buffer_.data(), 0, expected.size());
        std::vector<Slice> slices{{read_buffer_.data(), expected.size()}};
        auto res = offset ? reader_->Get(key, qr, slices, *offset)
                          : reader_->Get(key, qr, slices);
        ASSERT_TRUE(res) << "key=" << key << " err=" << toString(res.error());
        ExpectBytesEqual({read_buffer_.data(), expected.size()}, expected, key);
    }

    static void ExpectKeyBytes(const std::string& key,
                               std::span<const char> expected) {
        auto qr = reader_->Query(key);
        ASSERT_TRUE(qr) << "key=" << key << " err=" << toString(qr.error());
        ExpectKeyBytes(key, *qr, expected);
    }

    inline static InProcMaster master_;
    inline static std::array<IntegrationTarget, 2> targets_;
    inline static std::array<IntegrationSource, 4> sources_;
    inline static std::shared_ptr<Client> reader_;
    inline static std::vector<char> read_buffer_;
};

TEST_F(PiecePutIntegrationTest,
       ConcurrentProducersAssembleAndReadWholeAndSubRanges) {
    constexpr size_t kProducers = 4, kKeys = 8, kTotalSize = 65536 + 13;
    std::vector<std::string> keys;
    for (size_t i = 0; i < kKeys; ++i)
        keys.push_back("piece/c/" + std::to_string(i));

    ReplicateConfig cfg;
    cfg.replica_num = 2;
    std::latch ready(kProducers);
    std::vector<std::thread> threads;
    std::array<std::vector<tl::expected<void, ErrorCode>>, kProducers> outcomes;
    for (size_t r = 0; r < kProducers; ++r) {
        threads.emplace_back([&, r] {
            auto items =
                MakeProducerItems(r, keys, kTotalSize, kProducers, "r1");
            ready.arrive_and_wait();
            outcomes[r] = sources_[r].client->BatchPut(items, cfg);
        });
    }
    for (auto& t : threads) t.join();
    for (size_t r = 0; r < kProducers; ++r)
        ASSERT_NO_FATAL_FAILURE(ExpectAllOk(outcomes[r], kKeys));

    auto exists = reader_->BatchIsExist(keys);
    ASSERT_EQ(exists.size(), kKeys);
    for (const auto& e : exists) ASSERT_TRUE(e && *e);

    for (size_t i = 0; i < kKeys; ++i) {
        const auto expected = ExpectedBytes(i, kTotalSize, kProducers);
        auto qr = reader_->Query(keys[i]);
        ASSERT_TRUE(qr);
        ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(keys[i], *qr, expected));
        ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(
            keys[i], *qr, {expected.data() + 10000, 25000}, 10000));
        if (i == 0) {
            // Parallel multi-range scatter read across producer boundaries.
            ASSERT_FALSE(qr->replicas.empty());
            constexpr size_t kOffA = 1234, kLenA = 8000;
            constexpr size_t kOffB = 40000, kLenB = 12000;
            std::memset(read_buffer_.data(), 0, kLenA + kLenB);
            auto multi = reader_->BatchTransferReadRanges(
                {qr->replicas.front(), qr->replicas.front()},
                {{{read_buffer_.data(), kLenA}},
                 {{read_buffer_.data() + kLenA, kLenB}}},
                {{kOffA}, {kOffB}});
            ASSERT_TRUE(multi.size() == 2u && multi[0] && multi[1]);
            EXPECT_EQ(*multi[0], static_cast<int64_t>(kLenA));
            EXPECT_EQ(*multi[1], static_cast<int64_t>(kLenB));
            ExpectBytesEqual({read_buffer_.data(), kLenA},
                             {expected.data() + kOffA, kLenA}, "scatter_a");
            ExpectBytesEqual({read_buffer_.data() + kLenA, kLenB},
                             {expected.data() + kOffB, kLenB}, "scatter_b");
        }
    }
}

TEST_F(PiecePutIntegrationTest,
       MixedBatchStaysHiddenUntilCompleteAndIsolatesInvalidItems) {
    // Large mixed batch of single-piece, two-piece, and out-of-bounds items.
    constexpr size_t kCount = 70, kSize = 4096;
    std::vector<Client::PutItem> p0_items, p1_items;
    std::vector<std::string> all_keys;
    p0_items.reserve(kCount + 1);
    all_keys.reserve(kCount);

    for (size_t i = 0; i < kCount; ++i) {
        std::string key = "piece/m/" + std::to_string(i);
        all_keys.push_back(key);
        auto* buf0 = sources_[0].bytes.data() + i * kSize;
        std::memset(buf0, static_cast<int>('A' + (i % 26)), kSize);
        if (i % 2 == 0) {
            p0_items.push_back(
                {key, {Slice{buf0, kSize}}, {0, kSize, "single"}});
        } else {
            auto* buf1 = sources_[1].bytes.data() + i * kSize;
            std::memset(buf1, static_cast<int>('a' + (i % 26)), kSize);
            p0_items.push_back(
                {key, {Slice{buf0, kSize / 2}}, {0, kSize, "mixed"}});
            p1_items.push_back(
                {key, {Slice{buf1, kSize / 2}}, {kSize / 2, kSize, "mixed"}});
        }
    }
    p0_items.push_back({"piece/bad_oob",
                        {Slice{sources_[0].bytes.data(), kSize}},
                        {kSize / 2, kSize, "bad"}});

    auto res0 = sources_[0].client->BatchPut(p0_items);
    ASSERT_EQ(res0.size(), kCount + 1);
    for (size_t i = 0; i < kCount; ++i) ASSERT_TRUE(res0[i]) << "i=" << i;
    ASSERT_FALSE(res0[kCount]);
    EXPECT_EQ(res0[kCount].error(), ErrorCode::INVALID_PARAMS);

    auto mid = reader_->BatchProbeKey(all_keys);
    ASSERT_EQ(mid.size(), kCount);
    for (size_t i = 0; i < kCount; ++i)
        ASSERT_TRUE(mid[i] && *mid[i] == (i % 2 == 0));

    ASSERT_NO_FATAL_FAILURE(
        ExpectAllOk(sources_[1].client->BatchPut(p1_items), p1_items.size()));
    auto fin = reader_->BatchIsExist(all_keys);
    ASSERT_EQ(fin.size(), kCount);
    for (const auto& e : fin) ASSERT_TRUE(e && *e);
    auto bad = reader_->IsExist("piece/bad_oob");
    ASSERT_TRUE(bad && !*bad);

    std::vector<char> exp69(kSize, static_cast<char>('a' + (69 % 26)));
    std::fill_n(exp69.begin(), kSize / 2, static_cast<char>('A' + (69 % 26)));
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(all_keys[69], exp69));
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(
        all_keys[68],
        std::vector<char>(kSize, static_cast<char>('A' + (68 % 26)))));
}

TEST_F(PiecePutIntegrationTest,
       DummyClientAssemblesMultiPieceAndIsolatesInvalidItems) {
    ScopedDummyClientStack stack;
    ASSERT_NO_FATAL_FAILURE(stack.Start(master_.master_address()));

    constexpr size_t kHalf = 4096;
    std::vector<char> dummy_buf(kHalf * 2), unreg_buf(kHalf, 0x3C);
    for (size_t i = 0; i < dummy_buf.size(); ++i)
        dummy_buf[i] = static_cast<char>((i * 19 + 3) & 0xFF);
    const bool reg_ok =
        stack.dummy()->register_buffer(dummy_buf.data(), dummy_buf.size()) == 0;
    ASSERT_TRUE(reg_ok);
    auto unreg = [d = stack.dummy()](void* p) {
        EXPECT_EQ(d->unregister_buffer(p), 0);
    };
    std::unique_ptr<void, decltype(unreg)> dummy_reg(dummy_buf.data(), unreg);

    // Mixed batch: piece 0 of multi-piece + standalone peer + 3 invalid items.
    const std::vector<std::string> keys{"piece/d_mixed", "piece/d_oob",
                                        "piece/d_null0", "piece/d_unreg",
                                        "piece/d_good"};
    std::vector<Client::PutItem> batch{
        {keys[0],
         {Slice{dummy_buf.data(), 1024},
          Slice{dummy_buf.data() + 1024, kHalf - 1024}},
         {0, kHalf * 2, "d-r1"}},
        {keys[1], {Slice{dummy_buf.data(), kHalf}}, {kHalf / 2, kHalf, "w1"}},
        {keys[2], {Slice{nullptr, 0}}, {0, kHalf, "w2"}},
        {keys[3], {Slice{unreg_buf.data(), kHalf}}, {0, kHalf, "w3"}},
        {keys[4], {Slice{dummy_buf.data() + kHalf, kHalf}}, {0, kHalf, "w4"}},
    };
    const int invalid = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(stack.dummy()->batch_put(batch),
              (std::vector<int>{0, invalid, invalid, invalid, 0}));

    // Mismatched per-key hints fail upfront even when all items are valid.
    ReplicateConfig bad_hints;
    bad_hints.group_ids = std::vector<std::string>{"only-one"};
    const std::array<Client::PutItem, 2> valid_pair{
        Client::PutItem{"piece/hint_bad_0",
                        {Slice{dummy_buf.data(), kHalf}},
                        {0, kHalf, "h1"}},
        Client::PutItem{"piece/hint_bad_1",
                        {Slice{dummy_buf.data() + kHalf, kHalf}},
                        {0, kHalf, "h2"}},
    };
    EXPECT_EQ(stack.dummy()->batch_put(valid_pair, bad_hints),
              (std::vector<int>{invalid, invalid}));
    auto direct_hint_res = sources_[0].client->BatchPut(
        std::array{
            Client::PutItem{"piece/hint_bad_0",
                            {Slice{sources_[0].bytes.data(), kHalf}},
                            {0, kHalf, "h3"}},
            Client::PutItem{"piece/hint_bad_1",
                            {Slice{sources_[0].bytes.data() + kHalf, kHalf}},
                            {0, kHalf, "h4"}},
        },
        bad_hints);
    ASSERT_EQ(direct_hint_res.size(), 2u);
    EXPECT_EQ(direct_hint_res[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(direct_hint_res[1].error(), ErrorCode::INVALID_PARAMS);

    // Unsupported ReplicateConfig fails uniformly with NOT_SUPPORTED even when
    // paired with an invalid-slice item, without copying into DummyClient SHM.
    ReplicateConfig unsupported_cfg;
    unsupported_cfg.prefer_alloc_in_same_node = true;
    const int not_supported = static_cast<int>(toInt(ErrorCode::NOT_SUPPORTED));
    const std::array<Client::PutItem, 2> mixed_bad_cfg{
        Client::PutItem{
            "piece/cfg_bad_0", {Slice{nullptr, 0}}, {0, kHalf, "c1"}},
        Client::PutItem{"piece/cfg_bad_1",
                        {Slice{dummy_buf.data(), kHalf}},
                        {0, kHalf, "c2"}},
    };
    EXPECT_EQ(stack.dummy()->batch_put(mixed_bad_cfg, unsupported_cfg),
              (std::vector<int>{not_supported, not_supported}));
    auto direct_cfg_res = sources_[0].client->BatchPut(
        std::array{
            Client::PutItem{
                "piece/cfg_bad_0", {Slice{nullptr, 0}}, {0, kHalf, "c3"}},
            Client::PutItem{"piece/cfg_bad_1",
                            {Slice{sources_[0].bytes.data(), kHalf}},
                            {0, kHalf, "c4"}},
        },
        unsupported_cfg);
    ASSERT_EQ(direct_cfg_res.size(), 2u);
    EXPECT_EQ(direct_cfg_res[0].error(), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(direct_cfg_res[1].error(), ErrorCode::NOT_SUPPORTED);

    auto mid = reader_->BatchIsExist(keys);
    ASSERT_EQ(mid.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
        ASSERT_TRUE(mid[i] && *mid[i] == (i == 4u)) << keys[i];
    ASSERT_NO_FATAL_FAILURE(
        ExpectKeyBytes(keys[4], {dummy_buf.data() + kHalf, kHalf}));

    // Direct Client finishes second half of keys[0] -> full object readable.
    auto* direct_buf = sources_[0].bytes.data();
    for (size_t i = 0; i < kHalf; ++i)
        direct_buf[i] = static_cast<char>((i * 23 + 11) & 0xFF);
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(
        sources_[0].client->BatchPut(std::array{Client::PutItem{
            keys[0], {Slice{direct_buf, kHalf}}, {kHalf, kHalf * 2, "d-r1"}}}),
        1u));
    std::vector<char> expected(kHalf * 2);
    std::memcpy(expected.data(), dummy_buf.data(), kHalf);
    std::memcpy(expected.data() + kHalf, direct_buf, kHalf);
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(keys[0], expected));
}

TEST_F(PiecePutIntegrationTest,
       BatchTransferWriteRangesIsolatesPerEntryFailureFromHealthyPeers) {
    constexpr size_t kLen = 4096;
    const std::string healthy_key = "piece/scatter_isolation_healthy";
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(
        sources_[0].client->BatchPut(
            std::array{Client::PutItem{healthy_key,
                                       {Slice{sources_[0].bytes.data(), kLen}},
                                       {0, kLen, "seed"}}}),
        1u));

    auto qr = reader_->Query(healthy_key);
    ASSERT_TRUE(qr && !qr->replicas.empty());
    Replica::Descriptor good_rep = qr->replicas.front();
    Replica::Descriptor bad_rep = good_rep;
    bad_rep.get_memory_descriptor().buffer_descriptor.transport_endpoint_ =
        "127.0.0.1:1";

    std::vector<char> payload(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        payload[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    std::memcpy(sources_[0].bytes.data(), payload.data(), kLen);

    auto res = sources_[0].client->BatchTransferWriteRanges(
        {{good_rep}, {bad_rep}},
        {{{sources_[0].bytes.data(), kLen}},
         {{sources_[0].bytes.data(), kLen}}},
        {{0}, {0}});
    ASSERT_EQ(res.size(), 2u);
    ASSERT_TRUE(res[0].has_value())
        << "Healthy entry was clobbered: " << toString(res[0].error());
    EXPECT_EQ(*res[0], static_cast<int64_t>(kLen));
    EXPECT_FALSE(res[1].has_value());
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(healthy_key, payload));
}

TEST_F(PiecePutIntegrationTest,
       BoundedChunkPiecePutAndRangeReadPreserveExactBytes) {
    // Force chunking every 3 slices so both BatchPut(PiecePut) and
    // BatchTransferReadRanges split across multiple chunks.
    ScopedEnvVar chunk_guard("MC_STORE_BATCH_CHUNK_SLICES", "3");
    auto chunked_writer = NewClient();
    auto chunked_reader = NewClient();
    ASSERT_NE(chunked_writer, nullptr);
    ASSERT_NE(chunked_reader, nullptr);

    constexpr size_t kKeys = 6;
    constexpr size_t kKeyLen = 3072;
    std::vector<char> src(kKeys * kKeyLen);
    std::vector<char> dst(kKeys * kKeyLen, 0);
    for (size_t i = 0; i < src.size(); ++i) {
        src[i] = static_cast<char>(1 + (i * 19 + 5) % 251);
    }
    ASSERT_TRUE(chunked_writer->RegisterLocalMemory(src.data(), src.size(),
                                                    "cpu:0", false, false));
    ASSERT_TRUE(chunked_reader->RegisterLocalMemory(dst.data(), dst.size(),
                                                    "cpu:0", false, false));

    std::vector<std::string> keys;
    std::vector<Client::PutItem> items;
    keys.reserve(kKeys);
    items.reserve(kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("piece/chunked_key_" + std::to_string(i));
        char* base = src.data() + i * kKeyLen;
        // 3 slices per key -> 18 slices total -> 6 chunks of 3 slices.
        items.push_back({keys.back(),
                         {Slice{base, 1024}, Slice{base + 1024, 1024},
                          Slice{base + 2048, 1024}},
                         {0, kKeyLen, "chunked-w"}});
    }
    ASSERT_NO_FATAL_FAILURE(
        ExpectAllOk(chunked_writer->BatchPut(items), kKeys));

    auto queries = chunked_reader->BatchQuery(keys);
    ASSERT_EQ(queries.size(), kKeys);
    std::vector<Replica::Descriptor> replicas;
    std::vector<std::vector<Slice>> read_slices;
    std::vector<std::vector<uint64_t>> read_offsets;
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(queries[i].has_value() && !queries[i]->replicas.empty());
        replicas.push_back(queries[i]->replicas.front());
        char* base = dst.data() + i * kKeyLen;
        read_slices.push_back({Slice{base, 1024}, Slice{base + 1024, 1024},
                               Slice{base + 2048, 1024}});
        read_offsets.push_back({0, 1024, 2048});
    }
    auto read_res = chunked_reader->BatchTransferReadRanges(
        replicas, read_slices, read_offsets);
    ASSERT_EQ(read_res.size(), kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(read_res[i].has_value());
        EXPECT_EQ(*read_res[i], static_cast<int64_t>(kKeyLen));
    }
    EXPECT_EQ(dst, src);
}

TEST_F(PiecePutIntegrationTest, PiecePutWorksWithLocalMemcpyEnabled) {
    ScopedEnvVar memcpy_guard("MC_STORE_MEMCPY", "1");
    const std::string local_endpoint =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto local_client_res =
        Client::Create(local_endpoint, "P2PHANDSHAKE", "tcp", std::nullopt,
                       master_.master_address());
    ASSERT_TRUE(local_client_res.has_value());
    auto local_client = *local_client_res;

    std::unique_ptr<void, decltype(&std::free)> seg_mem(
        allocate_buffer_allocator_memory(16 * kMiB), &std::free);
    ASSERT_NE(seg_mem.get(), nullptr);
    ASSERT_TRUE(local_client->MountSegment(seg_mem.get(), 16 * kMiB, "tcp"));

    constexpr size_t kLen = 4096;
    std::vector<char> payload(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        payload[i] = static_cast<char>((i * 41 + 13) & 0xFF);
    }
    ASSERT_TRUE(local_client->RegisterLocalMemory(payload.data(), kLen, "cpu:0",
                                                  false, false));

    ReplicateConfig cfg;
    cfg.preferred_segment = local_endpoint;
    const std::string key = "piece/local_memcpy_same_process";
    auto res = local_client->BatchPut(
        std::array{Client::PutItem{
            key,
            {Slice{payload.data(), 1024}, Slice{payload.data() + 1024, 3072}},
            {0, kLen, "local-w"}}},
        cfg);
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(res, 1u));
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(key, payload));
}

TEST_F(PiecePutIntegrationTest,
       ChunkedScatterFailureIsolatesHealthyLaterChunks) {
    // Force 1 fragment per scatter chunk so entry 0 (bad) is in chunk 0 and
    // entry 1 (healthy) is in chunk 1. A failure in chunk 0 must NOT clobber
    // entry 1 before chunk 1 is awaited.
    ScopedEnvVar chunk_guard("MC_STORE_BATCH_CHUNK_SLICES", "1");
    auto chunked_writer = NewClient();
    ASSERT_NE(chunked_writer, nullptr);

    constexpr size_t kLen = 4096;
    std::vector<char> src(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        src[i] = static_cast<char>((i * 53 + 17) & 0xFF);
    }
    ASSERT_TRUE(chunked_writer->RegisterLocalMemory(src.data(), kLen, "cpu:0",
                                                    false, false));

    const std::string healthy_key = "piece/chunked_isolation_later_chunk";
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(
        chunked_writer->BatchPut(std::array{Client::PutItem{
            healthy_key, {Slice{src.data(), kLen}}, {0, kLen, "seed-c"}}}),
        1u));

    auto qr = reader_->Query(healthy_key);
    ASSERT_TRUE(qr && !qr->replicas.empty());
    Replica::Descriptor good_rep = qr->replicas.front();
    Replica::Descriptor bad_rep = good_rep;
    bad_rep.get_memory_descriptor().buffer_descriptor.transport_endpoint_ =
        "127.0.0.1:1";

    std::vector<char> updated(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        updated[i] = static_cast<char>((i * 61 + 3) & 0xFF);
    }
    std::memcpy(src.data(), updated.data(), kLen);

    // Put bad_rep in chunk 0 and good_rep in chunk 1.
    auto res = chunked_writer->BatchTransferWriteRanges(
        {{bad_rep}, {good_rep}}, {{{src.data(), kLen}}, {{src.data(), kLen}}},
        {{0}, {0}});
    ASSERT_EQ(res.size(), 2u);
    EXPECT_FALSE(res[0].has_value());
    ASSERT_TRUE(res[1].has_value())
        << "Healthy later chunk was clobbered: " << toString(res[1].error());
    EXPECT_EQ(*res[1], static_cast<int64_t>(kLen));
    ASSERT_NO_FATAL_FAILURE(ExpectKeyBytes(healthy_key, updated));
}

TEST_F(PiecePutIntegrationTest, BatchGetItemsRangedWholeDuplicateAndBounds) {
    // Force chunking every 2 slices to exercise bounded-chunk BatchGet(GetItem)
    // alongside duplicate-key distinct-offset reads and per-item isolation.
    ScopedEnvVar chunk_guard("MC_STORE_BATCH_CHUNK_SLICES", "2");
    auto chunked_reader = NewClient();
    ASSERT_NE(chunked_reader, nullptr);

    constexpr size_t kPieceLen = 2048;
    constexpr size_t kTotalLen = 2 * kPieceLen;
    std::vector<char> src(kTotalLen);
    for (size_t i = 0; i < kTotalLen; ++i) {
        // Non-256-periodic pattern so any src_offset bug fails byte checks.
        src[i] = static_cast<char>((i * 131 + (i >> 8) * 17 + 7) % 251);
    }
    auto writer = NewClient();
    ASSERT_NE(writer, nullptr);
    ASSERT_TRUE(writer->RegisterLocalMemory(src.data(), kTotalLen, "cpu:0",
                                            false, false));

    const std::string key = "piece/batch_get_ranges_key";
    auto w0 = writer->BatchPut(std::array{Client::PutItem{
        key,
        {Slice{src.data(), 1024}, Slice{src.data() + 1024, 1024}},
        {0, kTotalLen, "bgr-w1"}}});
    auto w1 = writer->BatchPut(
        std::array{Client::PutItem{key,
                                   {Slice{src.data() + kPieceLen, kPieceLen}},
                                   {kPieceLen, kTotalLen, "bgr-w1"}}});
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(w0, 1u));
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(w1, 1u));

    constexpr size_t kUnalignedLen = 777;
    constexpr size_t kOobLen = 512;
    std::vector<char> dst(kTotalLen + kPieceLen * 2 + kUnalignedLen + kOobLen,
                          0);
    ASSERT_TRUE(chunked_reader->RegisterLocalMemory(dst.data(), dst.size(),
                                                    "cpu:0", false, false));
    char* dst_whole = dst.data();
    char* dst_part0 = dst_whole + kTotalLen;
    char* dst_part1 = dst_part0 + kPieceLen;
    char* dst_unaligned = dst_part1 + kPieceLen;
    char* dst_oob = dst_unaligned + kUnalignedLen;

    constexpr uint64_t kUnalignedOffset = 1029;
    std::array<Client::GetItem, 8> reqs{{
        // 0: whole-object read (ragged slices)
        {key, {Slice{dst_whole, 1024}, Slice{dst_whole + 1024, 3072}}, 0},
        // 1: duplicate key reading shard 0 (offset 0, 2 slices)
        {key, {Slice{dst_part0, 512}, Slice{dst_part0 + 512, 1536}}, 0},
        // 2: duplicate key reading shard 1 (offset kPieceLen)
        {key, {Slice{dst_part1, kPieceLen}}, kPieceLen},
        // 3: unaligned non-256-multiple offset across 2 slices
        {key,
         {Slice{dst_unaligned, 300}, Slice{dst_unaligned + 300, 477}},
         kUnalignedOffset},
        // 4: out-of-bounds src_offset
        {key, {Slice{dst_oob, kOobLen}}, kTotalLen - 256},
        // 5: uint64 overflow src_offset
        {key,
         {Slice{dst_oob, kOobLen}},
         std::numeric_limits<uint64_t>::max() - 100},
        // 6: empty key
        {"", {Slice{dst_oob, kOobLen}}, 0},
        // 7: missing key
        {"piece/does_not_exist_bgr", {Slice{dst_oob, kOobLen}}, 0},
    }};
    auto got = chunked_reader->BatchGet(reqs);
    ASSERT_EQ(got.size(), reqs.size());
    ASSERT_TRUE(got[0].has_value());
    EXPECT_EQ(*got[0], static_cast<int64_t>(kTotalLen));
    EXPECT_EQ(std::memcmp(dst_whole, src.data(), kTotalLen), 0);

    ASSERT_TRUE(got[1].has_value());
    EXPECT_EQ(*got[1], static_cast<int64_t>(kPieceLen));
    EXPECT_EQ(std::memcmp(dst_part0, src.data(), kPieceLen), 0);

    ASSERT_TRUE(got[2].has_value());
    EXPECT_EQ(*got[2], static_cast<int64_t>(kPieceLen));
    EXPECT_EQ(std::memcmp(dst_part1, src.data() + kPieceLen, kPieceLen), 0);

    ASSERT_TRUE(got[3].has_value());
    EXPECT_EQ(*got[3], static_cast<int64_t>(kUnalignedLen));
    EXPECT_EQ(std::memcmp(dst_unaligned, src.data() + kUnalignedOffset,
                          kUnalignedLen),
              0);

    EXPECT_FALSE(got[4].has_value());
    EXPECT_EQ(got[4].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(got[5].has_value());
    EXPECT_EQ(got[5].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(got[6].has_value());
    EXPECT_EQ(got[6].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(got[7].has_value());
    EXPECT_EQ(got[7].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(PiecePutIntegrationTest, DummyClientBatchGetRangesParity) {
    ScopedDummyClientStack stack;
    ASSERT_NO_FATAL_FAILURE(stack.Start(master_.master_address()));
    auto dummy = stack.dummy();

    constexpr size_t kLen = 4096;
    std::vector<char> src(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        src[i] = static_cast<char>((i * 131 + (i >> 8) * 19 + 9) % 251);
    }
    std::vector<char> dst(kLen, 0);
    std::vector<char> unreg_dst(256, 0);
    ASSERT_EQ(dummy->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(dummy->register_buffer(dst.data(), dst.size()), 0);
    auto unreg = [d = dummy](void* p) {
        EXPECT_EQ(d->unregister_buffer(p), 0);
    };
    std::unique_ptr<void, decltype(unreg)> src_reg(src.data(), unreg);
    std::unique_ptr<void, decltype(unreg)> dst_reg(dst.data(), unreg);

    const std::string key = "piece/dummy_batch_get_ranges";
    auto put_res = dummy->batch_put(std::array{Client::PutItem{
        key,
        {Slice{src.data(), 1024}, Slice{src.data() + 1024, 3072}},
        {0, kLen, "dummy-bgr"}}});
    ASSERT_EQ(put_res.size(), 1u);
    ASSERT_EQ(put_res[0], 0);

    // 0: unaligned ranged read of [137..1673) via 2 slices
    // 1: mid-batch partial slice-prep failure (valid slice 0 + unregistered
    //    slice 1) verifying prepare_item_slices rollback keeps staging aligned
    // 2: ranged read of [2048..4096) via 1 slice (duplicate key)
    // 3..4: invalid empty key & out-of-bounds src_offset
    constexpr uint64_t kDummyUnalignedOff = 137;
    auto get_res = dummy->batch_get_ranges(std::array{
        Client::GetItem{key,
                        {Slice{dst.data(), 512}, Slice{dst.data() + 512, 1024}},
                        kDummyUnalignedOff},
        Client::GetItem{
            key,
            {Slice{dst.data() + 3584, 128}, Slice{unreg_dst.data(), 128}},
            0},
        Client::GetItem{key, {Slice{dst.data() + 1536, 2048}}, 2048},
        Client::GetItem{"", {Slice{dst.data() + 3584, 256}}, 0},
        Client::GetItem{key, {Slice{dst.data() + 3584, 256}}, kLen},
    });
    ASSERT_EQ(get_res.size(), 5u);
    EXPECT_EQ(get_res[0], 1536);
    EXPECT_EQ(std::memcmp(dst.data(), src.data() + kDummyUnalignedOff, 1536),
              0);
    EXPECT_EQ(get_res[1], toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(get_res[2], 2048);
    EXPECT_EQ(std::memcmp(dst.data() + 1536, src.data() + 2048, 2048), 0);
    EXPECT_EQ(get_res[3], toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(get_res[4], toInt(ErrorCode::INVALID_PARAMS));
}

TEST_F(PiecePutIntegrationTest, BatchGetItemsHotCacheRefCountAndSizeMismatch) {
    ScopedEnvVar hc_size("MC_STORE_LOCAL_HOT_CACHE_SIZE", "33554432");
    ScopedEnvVar hc_thresh("MC_STORE_LOCAL_HOT_CACHE_ADMISSION_THRESHOLD", "1");
    auto hc_reader = NewClient();
    ASSERT_NE(hc_reader, nullptr);
    auto cache = hc_reader->GetHotCache();
    ASSERT_NE(cache, nullptr);

    constexpr size_t kLen = 4096;
    std::vector<char> src(kLen);
    for (size_t i = 0; i < kLen; ++i) {
        src[i] = static_cast<char>((i * 131 + (i >> 8) * 23 + 5) % 251);
    }
    auto writer = NewClient();
    ASSERT_NE(writer, nullptr);
    ASSERT_TRUE(
        writer->RegisterLocalMemory(src.data(), kLen, "cpu:0", false, false));

    const std::string k_single = "piece/hc_bgr_single";
    const std::string k_multi = "piece/hc_bgr_multi";
    const std::string k_ranged = "piece/hc_bgr_ranged";
    const std::string k_mismatch = "piece/hc_bgr_mismatch";
    ASSERT_NO_FATAL_FAILURE(ExpectAllOk(
        writer->BatchPut(std::array{
            Client::PutItem{
                k_single, {Slice{src.data(), kLen}}, {0, kLen, "h1"}},
            Client::PutItem{
                k_multi, {Slice{src.data(), kLen}}, {0, kLen, "h2"}},
            Client::PutItem{
                k_ranged, {Slice{src.data(), kLen}}, {0, kLen, "h3"}},
            Client::PutItem{
                k_mismatch, {Slice{src.data(), kLen}}, {0, kLen, "h4"}},
        }),
        4u));

    std::vector<char> dst(kLen, 0);
    ASSERT_TRUE(hc_reader->RegisterLocalMemory(dst.data(), kLen, "cpu:0", false,
                                               false));

    // 1. Multi-slice whole-object read must NOT admit to hot cache (would
    // publish a truncated single slice under the key).
    std::fill(dst.begin(), dst.end(), 0);
    auto multi_res = hc_reader->BatchGet(std::array{Client::GetItem{
        k_multi,
        {Slice{dst.data(), 1024}, Slice{dst.data() + 1024, kLen - 1024}},
        0}});
    ASSERT_EQ(multi_res.size(), 1u);
    ASSERT_TRUE(multi_res[0].has_value());
    EXPECT_EQ(*multi_res[0], static_cast<int64_t>(kLen));
    EXPECT_EQ(dst, src);

    // 2. Ranged read (src_offset > 0) must NOT admit to hot cache.
    std::fill(dst.begin(), dst.end(), 0);
    auto ranged_res = hc_reader->BatchGet(
        std::array{Client::GetItem{k_ranged, {Slice{dst.data(), 1024}}, 137}});
    ASSERT_EQ(ranged_res.size(), 1u);
    ASSERT_TRUE(ranged_res[0].has_value());
    EXPECT_EQ(*ranged_res[0], 1024);
    EXPECT_EQ(std::memcmp(dst.data(), src.data() + 137, 1024), 0);

    // 3. Hot-cache hit on whole-object BatchGet(GetItem) serves cached bytes
    // and releases the block ref_count back to 0.
    HotMemBlock* hit_blk = cache->GetFreeBlock();
    ASSERT_NE(hit_blk, nullptr);
    std::vector<char> cached_bytes(kLen, static_cast<char>(0x5A));
    std::memcpy(hit_blk->addr, cached_bytes.data(), kLen);
    hit_blk->size = kLen;
    hit_blk->key_ = k_single;
    ASSERT_TRUE(cache->PutHotKey(hit_blk));
    EXPECT_EQ(hit_blk->ref_count.load(), 0);

    std::fill(dst.begin(), dst.end(), 0);
    auto hit_res = hc_reader->BatchGet(
        std::array{Client::GetItem{k_single, {Slice{dst.data(), kLen}}, 0}});
    ASSERT_EQ(hit_res.size(), 1u);
    ASSERT_TRUE(hit_res[0].has_value());
    EXPECT_EQ(*hit_res[0], static_cast<int64_t>(kLen));
    EXPECT_EQ(dst, cached_bytes);
    EXPECT_EQ(hit_blk->ref_count.load(), 0);

    // 4. Regression for RedirectToHotCache size-mismatch refcount leak:
    // mismatched hot-cache entry must fall back to remote replica AND release
    // its ref_count back to 0 so the block stays evictable.
    HotMemBlock* mm_blk = cache->GetFreeBlock();
    ASSERT_NE(mm_blk, nullptr);
    std::memset(mm_blk->addr, 0x33, 1024);
    mm_blk->size = 1024;  // Mismatch vs remote 4096-byte object.
    mm_blk->key_ = k_mismatch;
    ASSERT_TRUE(cache->PutHotKey(mm_blk));
    EXPECT_EQ(mm_blk->ref_count.load(), 0);

    std::fill(dst.begin(), dst.end(), 0);
    auto mm_res = hc_reader->BatchGet(
        std::array{Client::GetItem{k_mismatch, {Slice{dst.data(), kLen}}, 0}});
    ASSERT_EQ(mm_res.size(), 1u);
    ASSERT_TRUE(mm_res[0].has_value());
    EXPECT_EQ(*mm_res[0], static_cast<int64_t>(kLen));
    EXPECT_EQ(dst, src);
    EXPECT_EQ(mm_blk->ref_count.load(), 0);

    // Join LocalHotCacheHandler worker deterministically before asserting
    // non-admission of multi-slice and ranged reads.
    hc_reader.reset();
    EXPECT_FALSE(cache->HasHotKey(k_multi));
    EXPECT_FALSE(cache->HasHotKey(k_ranged));
}

}  // namespace
}  // namespace mooncake::test
