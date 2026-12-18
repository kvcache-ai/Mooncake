#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "real_client.h"
#include "master_client.h"
#include "test_server_helpers.h"
#include "weight_residency_planner.h"
#include "transfer_engine_metrics.h"

namespace {
thread_local bool fail_cold_source_allocation = false;
std::atomic<bool> block_cold_source_allocation{false};
std::atomic<bool> cold_source_allocation_entered{false};
std::atomic<bool> release_cold_source_allocation{false};
std::atomic<bool> fail_blocked_cold_source_allocation{false};
std::atomic<bool> block_cold_commit_read{false};
std::atomic<bool> cold_commit_read_entered{false};
std::atomic<bool> release_cold_commit_read{false};
}  // namespace

extern "C" ssize_t __real_pread(int, void*, size_t, off_t);
extern "C" ssize_t __wrap_pread(int fd, void* buffer, size_t size,
                                off_t offset) {
    if (size == 10 * 1024 && offset == 0 && block_cold_commit_read.load()) {
        cold_commit_read_entered.store(true);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!release_cold_commit_read.load() &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return __real_pread(fd, buffer, size, offset);
}

extern "C" int __real_posix_memalign(void**, size_t, size_t);
extern "C" int __wrap_posix_memalign(void** pointer, size_t alignment,
                                     size_t size) {
    if (size == 4 * 1024 * 1024 && block_cold_source_allocation.load()) {
        cold_source_allocation_entered.store(true);
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!release_cold_source_allocation.load() &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        if (fail_blocked_cold_source_allocation.load()) return ENOMEM;
    }
    if (fail_cold_source_allocation && size == 4 * 1024 * 1024) {
        fail_cold_source_allocation = false;
        return ENOMEM;
    }
    return __real_posix_memalign(pointer, alignment, size);
}

namespace mooncake::testing {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* current = std::getenv(name)) {
            previous_ = current;
            had_previous_ = true;
        }
        ::setenv(name, value, 1);
    }

    ~ScopedEnvVar() {
        if (had_previous_) {
            ::setenv(name_.c_str(), previous_.c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    std::string name_;
    std::string previous_;
    bool had_previous_{false};
};

class WeightColdImportE2ETest : public ::testing::Test {
   protected:
    static constexpr size_t kMiB = 1024 * 1024;

    void Start(size_t segment_bytes) {
        auto pattern =
            (std::filesystem::current_path() / "weight-cold-e2e-XXXXXX")
                .string();
        ASSERT_NE(nullptr, ::mkdtemp(pattern.data()));
        directory_ = pattern;
        ASSERT_TRUE(server_.Start(InProcMasterConfigBuilder()
                                      .set_enable_offload(true)
                                      .set_default_kv_lease_ttl(100)
                                      .set_weight_reconciliation_interval_ms(100)
                                      .build()));
        auto ports = getFreeTcpPorts(2);
        ASSERT_EQ(ports.size(), 2u);
        owner_ = std::make_unique<RealClient>();
        ASSERT_EQ(0, owner_->setup_real("127.0.0.1:" + std::to_string(ports[0]),
                                        server_.metadata_url(), segment_bytes,
                                        64 * kMiB, "tcp", "",
                                        server_.master_address(), nullptr, "",
                                        true, directory_.string()));
        source_ = std::make_unique<RealClient>();
        ASSERT_EQ(
            0, source_->setup_real("127.0.0.1:" + std::to_string(ports[1]),
                                   server_.metadata_url(), 0, kMiB, "tcp", "",
                                   server_.master_address()));
    }

    void TearDown() override {
        for (auto* buffer : registered_) {
            EXPECT_EQ(0, source_->unregister_buffer(buffer));
        }
        source_.reset();
        owner_.reset();
        server_.Stop();
        if (!directory_.empty()) std::filesystem::remove_all(directory_);
    }

    void CheckRangedCoverage(bool concurrent_finish) {
        ASSERT_NO_FATAL_FAILURE(Start(64 * kMiB));
        constexpr size_t size = 10 * 1024;
        const auto writer_id = generate_uuid();
        MasterClient writer(writer_id);
        ASSERT_EQ(writer.Connect(server_.master_address()), ErrorCode::OK);
        WeightRevisionIdentity identity{.tenant_id = "default",
                                        .name_space = "range-coverage",
                                        .resource_id = "weights",
                                        .revision = "1",
                                        .weight_generation = 1};
        const std::vector<WeightAffinityMappingEntry> layout{
            {"range-payload", size, "tensor"}};
        auto begin = writer.BeginWeightImport(
            {.identity = identity,
             .expected_payload_count = 1,
             .expected_logical_bytes = size,
             .policy = WeightStoragePolicy{.preferred_residency =
                                               WeightResidencyState::COLD},
             .affinity_summary = {.affinity_count = 1,
                                  .affinity_digest =
                                      ComputeWeightAffinityMappingSha256(
                                          layout)},
             .payload_layout = layout});
        ASSERT_TRUE(begin && *begin);
        ReplicateConfig config;
        config.data_type = ObjectDataType::WEIGHT;
        config.group_ids =
            std::vector<std::string>{(*begin)->manifest.payload_group_id};
        config.residency_affinity_ids = std::vector<std::string>{"tensor"};
        auto replicas = writer.PutStart("range-payload", {size}, config);
        ASSERT_TRUE(replicas);
        ASSERT_EQ(replicas->size(), 1u);
        const auto& disk = replicas->front().get_local_disk_descriptor();
        const auto deadline_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count() +
            30000;
        ColdWriteRequest request{
            writer_id,   disk.client_id,  replicas->front().id,
            "default",   "range-payload", size,
            deadline_ms, std::nullopt};
        request.ranged = true;
        ClientRequester rpc;
        ASSERT_TRUE(rpc.cold_write_begin(disk.transport_endpoint, request));
        payloads_.resize(2);
        payloads_[0].resize(size);
        for (size_t i = 0; i < size; ++i)
            payloads_[0][i] = static_cast<char>(i % 251);
        payloads_[1].assign(size, 'x');
        for (auto& payload : payloads_) {
            ASSERT_EQ(source_->register_buffer(payload.data(), size), 0);
            registered_.push_back(payload.data());
        }
        const auto chunk = [&](size_t offset, size_t count, size_t index = 0) {
            return ColdWriteChunk{
                request, source_->get_hostname(),
                reinterpret_cast<uint64_t>(payloads_[index].data() + offset),
                offset, count};
        };
        ASSERT_TRUE(
            rpc.cold_write_chunk(disk.transport_endpoint, chunk(0, 6 * 1024)));
        ASSERT_TRUE(rpc.cold_write_chunk(disk.transport_endpoint,
                                         chunk(4 * 1024, 4 * 1024)));
        auto incomplete =
            rpc.cold_write_finish(disk.transport_endpoint, request);
        ASSERT_FALSE(incomplete);
        EXPECT_EQ(incomplete.error(), ErrorCode::INVALID_WRITE);
        ASSERT_TRUE(rpc.cold_write_chunk(disk.transport_endpoint,
                                         chunk(4 * 1024, 6 * 1024)));
        if (concurrent_finish) {
            cold_commit_read_entered.store(false);
            release_cold_commit_read.store(false);
            block_cold_commit_read.store(true);
            auto finishing = std::async(std::launch::async, [&] {
                return rpc.cold_write_finish(disk.transport_endpoint, request);
            });
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!cold_commit_read_entered.load() &&
                   std::chrono::steady_clock::now() < deadline)
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            EXPECT_TRUE(cold_commit_read_entered.load());
            auto late = std::async(std::launch::async, [&] {
                ClientRequester other;
                return other.cold_write_chunk(disk.transport_endpoint,
                                              chunk(0, size, 1));
            });
            EXPECT_EQ(late.wait_for(std::chrono::milliseconds(100)),
                      std::future_status::timeout);
            release_cold_commit_read.store(true);
            EXPECT_TRUE(finishing.get());
            EXPECT_FALSE(late.get());
            block_cold_commit_read.store(false);
        } else {
            ASSERT_TRUE(
                rpc.cold_write_finish(disk.transport_endpoint, request));
        }
        std::string actual(size, '\0');
        ASSERT_EQ(source_->register_buffer(actual.data(), size), 0);
        EXPECT_EQ(source_->get_into("range-payload", actual.data(), size),
                  size);
        EXPECT_EQ(actual, payloads_[0]);
        EXPECT_EQ(source_->unregister_buffer(actual.data()), 0);
    }

    void Import(WeightResidencyState target, bool batch, bool local,
                const std::vector<size_t>& sizes, size_t replicas = 1,
                bool paired_affinities = false, bool concurrent = false,
                bool session = false, bool revoke = false,
                bool fail_source_allocation = false,
                size_t shared_replicas = 0) {
        ASSERT_TRUE(owner_);
        const std::string hot_control(64 * 1024, 'h');
        ASSERT_EQ(0, source_->put("hot-control", hot_control));
        WeightRevisionIdentity identity{
            .tenant_id = "default",
            .name_space = "cold-import-e2e",
            .resource_id = "weights",
            .revision =
                ::testing::UnitTest::GetInstance()->current_test_info()->name(),
            .weight_generation = 1};
        std::vector<WeightAffinityMappingEntry> layout;
        std::vector<WeightAffinityUnit> units;
        std::vector<std::string> keys;
        std::vector<void*> addresses;
        std::vector<std::string> affinity_ids;
        uint64_t total = 0;
        payloads_.resize(sizes.size());
        for (size_t index = 0; index < sizes.size(); ++index) {
            const auto key = "payload-" + std::to_string(index);
            const auto affinity =
                "tensor-" +
                std::to_string(paired_affinities ? index / 2 : index);
            keys.push_back(key);
            affinity_ids.push_back(affinity);
            layout.push_back({key, sizes[index], affinity});
            if (!units.empty() && units.back().affinity_id == affinity) {
                units.back().logical_bytes += sizes[index];
            } else {
                units.push_back({affinity, sizes[index]});
            }
            total += sizes[index];
            payloads_[index].assign(sizes[index],
                                    static_cast<char>('a' + index));
            if (session) {
                for (size_t offset = 0; offset < sizes[index]; ++offset)
                    payloads_[index][offset] =
                        static_cast<char>((offset * 17 + index) % 251);
            }
            addresses.push_back(payloads_[index].data());
            ASSERT_EQ(0,
                      source_->register_buffer(addresses.back(), sizes[index]));
            registered_.push_back(addresses.back());
        }
        auto begin = source_->begin_weight_import(
            {.identity = identity,
             .payload_group_id = {},
             .expected_payload_count = sizes.size(),
             .expected_logical_bytes = total,
             .policy = WeightStoragePolicy{.preferred_residency = target},
             .affinity_summary = {.affinity_count = units.size(),
                                  .affinity_digest =
                                      ComputeWeightAffinityMappingSha256(
                                          layout)},
             .payload_layout = layout});
        ASSERT_TRUE(begin && begin->has_value());
        const auto group = (*begin)->manifest.payload_group_id;
        ReplicateConfig config;
        config.replica_num = replicas;
        config.shared_nvme_kv_replica_num = shared_replicas;
        config.data_type = ObjectDataType::WEIGHT;
        auto* writer = local ? owner_.get() : source_.get();
        if (fail_source_allocation) {
            config.group_ids = std::vector<std::string>{group};
            config.residency_affinity_ids =
                std::vector<std::string>{affinity_ids[0]};
            fail_cold_source_allocation = true;
            EXPECT_LT(writer->put_from(keys[0], addresses[0], sizes[0], config),
                      0);
            EXPECT_FALSE(fail_cold_source_allocation);
            EXPECT_LT(source_->get_into(keys[0], addresses[0], sizes[0]), 0);
            config.residency_affinity_ids =
                std::vector<std::string>{affinity_ids[1]};
            EXPECT_EQ(writer->put_from(keys[1], addresses[1], sizes[1], config),
                      0);
            return;
        }
        if (session) {
            config.group_ids = std::vector<std::string>(keys.size(), group);
            config.residency_affinity_ids = affinity_ids;
            auto starts = writer->batch_put_session_start(keys, sizes, config);
            ASSERT_EQ(starts.size(), keys.size());
            for (auto status : starts) ASSERT_EQ(status, 0);
            for (size_t i = 0; i < keys.size(); ++i) {
                const size_t half = sizes[i] / 2;
                auto tail = writer->batch_put_from_multi_buffer_ranges(
                    {keys[i]}, {{static_cast<char*>(addresses[i]) + half}},
                    {{sizes[i] - half}}, {{half}});
                ASSERT_EQ(tail.size(), 1u);
                ASSERT_EQ(tail[0], sizes[i] - half);
                if (target == WeightResidencyState::COLD) {
                    auto overlap = writer->batch_put_from_multi_buffer_ranges(
                        {keys[i]}, {{static_cast<char*>(addresses[i]) + half}},
                        {{sizes[i] - half}}, {{half}});
                    ASSERT_EQ(overlap.size(), 1u);
                    ASSERT_EQ(overlap[0], sizes[i] - half);
                }
                auto invalid = writer->batch_put_from_multi_buffer_ranges(
                    {keys[i]}, {{addresses[i]}}, {{2}}, {{sizes[i] - 1}});
                ASSERT_EQ(invalid.size(), 1u);
                EXPECT_LT(invalid[0], 0);
            }
            if (revoke) {
                auto revoked = writer->batch_put_session_revoke(keys);
                ASSERT_EQ(revoked.size(), keys.size());
                for (auto status : revoked) ASSERT_EQ(status, 0);
                auto late = writer->batch_put_from_multi_buffer_ranges(
                    {keys.front()}, {{addresses.front()}}, {{1}}, {{0}});
                ASSERT_EQ(late.size(), 1u);
                EXPECT_LT(late[0], 0);
                auto other_identity = identity;
                other_identity.resource_id = "revoke-gc-control";
                const std::string other_key = "revoke-gc-control";
                const std::vector<WeightAffinityMappingEntry> other_layout{
                    {other_key, sizes.front(), affinity_ids.front()}};
                auto other_begin = source_->begin_weight_import(
                    {.identity = other_identity,
                     .payload_group_id = {},
                     .expected_payload_count = 1,
                     .expected_logical_bytes = sizes.front(),
                     .policy =
                         WeightStoragePolicy{.preferred_residency =
                                                 WeightResidencyState::COLD},
                     .affinity_summary =
                         {.affinity_count = 1,
                          .affinity_digest =
                              ComputeWeightAffinityMappingSha256(other_layout)},
                     .payload_layout = other_layout});
                ASSERT_TRUE(other_begin && other_begin->has_value());
                auto other_config = config.ForKeySubset({0});
                const auto other_group =
                    (*other_begin)->manifest.payload_group_id;
                other_config.group_ids = std::vector<std::string>{other_group};
                auto other_start = writer->batch_put_session_start(
                    {other_key}, {sizes.front()}, other_config);
                ASSERT_EQ(other_start.size(), 1u);
                ASSERT_EQ(other_start[0], 0);
                auto other_write = writer->batch_put_from_multi_buffer_ranges(
                    {other_key}, {{addresses.front()}}, {{sizes.front()}},
                    {{0}});
                ASSERT_EQ(other_write.size(), 1u);
                ASSERT_EQ(other_write[0], sizes.front());
                auto other_end = writer->batch_put_session_end({other_key});
                ASSERT_EQ(other_end.size(), 1u);
                ASSERT_EQ(other_end[0], 0);
                other_config.data_type = ObjectDataType::METADATA;
                other_config.residency_affinity_ids.reset();
                ASSERT_EQ(0, source_->put(MakeWeightManifestKey(other_identity),
                                          "{}", other_config));
                auto other_commit = source_->commit_weight_import(
                    {.identity = other_identity,
                     .expected_metadata_generation =
                         (*other_begin)->metadata_generation,
                     .manifest = {
                         .manifest_key = MakeWeightManifestKey(other_identity),
                         .manifest_sha256 =
                             "44136fa355b3678a1146ad16f7e8649e94fb4fc21f"
                             "e77e8310c060f61caaff8a",
                         .payload_group_id = other_group,
                         .payload_keys_sha256 =
                             ComputeWeightPayloadKeysSha256({other_key}),
                         .payload_count = 1,
                         .logical_bytes = sizes.front()}});
                ASSERT_TRUE(other_commit && other_commit->has_value());
                auto restarted =
                    writer->batch_put_session_start(keys, sizes, config);
                ASSERT_EQ(restarted.size(), keys.size());
                for (auto status : restarted) ASSERT_EQ(status, 0);
                for (size_t i = 0; i < keys.size(); ++i) {
                    const size_t half = sizes[i] / 2;
                    auto tail = writer->batch_put_from_multi_buffer_ranges(
                        {keys[i]}, {{static_cast<char*>(addresses[i]) + half}},
                        {{sizes[i] - half}}, {{half}});
                    ASSERT_EQ(tail.size(), 1u);
                    ASSERT_EQ(tail[0], sizes[i] - half);
                }
            }
            if (target == WeightResidencyState::COLD) {
                auto holes = writer->batch_put_session_end(keys);
                for (auto status : holes)
                    EXPECT_EQ(status, toInt(ErrorCode::INVALID_WRITE));
            }
            for (size_t i = 0; i < keys.size(); ++i) {
                const size_t half = sizes[i] / 2;
                const size_t quarter = half / 2;
                auto head = writer->batch_put_from_multi_buffer_ranges(
                    {keys[i]},
                    {{static_cast<char*>(addresses[i]) + quarter,
                      addresses[i]}},
                    {{half - quarter, quarter}}, {{quarter, 0}});
                ASSERT_EQ(head.size(), 1u);
                ASSERT_EQ(head[0], half);
            }
            auto ends = writer->batch_put_session_end(keys);
            ASSERT_EQ(ends.size(), keys.size());
            for (auto status : ends) ASSERT_EQ(status, 0);
        } else if (batch) {
            config.group_ids = std::vector<std::string>(keys.size(), group);
            config.residency_affinity_ids = affinity_ids;
            auto result =
                writer->batch_put_from(keys, addresses, sizes, config);
            ASSERT_EQ(result.size(), keys.size());
            if (replicas != 1 || shared_replicas != 0) {
                for (const auto status : result)
                    EXPECT_EQ(status,
                              static_cast<int>(ErrorCode::NOT_SUPPORTED));
                return;
            }
            for (const auto status : result) ASSERT_EQ(status, 0);
        } else {
            std::vector<std::future<int>> writes;
            for (size_t index = 0; index < keys.size(); ++index) {
                config.group_ids = std::vector<std::string>{group};
                config.residency_affinity_ids =
                    std::vector<std::string>{affinity_ids[index]};
                if (concurrent) {
                    writes.push_back(std::async(std::launch::async, [&, index,
                                                                     config] {
                        return writer->put_from(keys[index], addresses[index],
                                                sizes[index], config);
                    }));
                } else {
                    ASSERT_EQ(0, writer->put_from(keys[index], addresses[index],
                                                  sizes[index], config));
                }
            }
            for (auto& write : writes) ASSERT_EQ(0, write.get());
        }
        config.group_ids = std::vector<std::string>{group};
        config.residency_affinity_ids.reset();
        config.data_type = ObjectDataType::METADATA;
        ASSERT_EQ(0,
                  source_->put(MakeWeightManifestKey(identity), "{}", config));
        auto committed = source_->commit_weight_import(
            {.identity = identity,
             .expected_metadata_generation = (*begin)->metadata_generation,
             .manifest = {
                 .manifest_key = MakeWeightManifestKey(identity),
                 .manifest_sha256 = "44136fa355b3678a1146ad16f7e8649e94fb4fc21f"
                                    "e77e8310c060f61caaff8a",
                 .payload_group_id = group,
                 .payload_keys_sha256 = ComputeWeightPayloadKeysSha256(keys),
                 .payload_count = keys.size(),
                 .logical_bytes = total}});
        ASSERT_TRUE(committed && committed->has_value());
        EXPECT_EQ((*committed)->availability, WeightAvailabilityState::READY);
        EXPECT_EQ((*committed)->residency, target);
        EXPECT_FALSE((*committed)->operation_id.has_value());
        EXPECT_TRUE((*committed)->import_layout.empty());
        committed_ = **committed;

        std::vector<std::string> hot_affinities;
        if (target == WeightResidencyState::MIXED) {
            auto plan = PlanMixedWeightResidency(units, 0.5);
            ASSERT_TRUE(plan);
            hot_affinities = plan->hot_affinity_ids;
            EXPECT_DOUBLE_EQ(
                (*committed)->observed_hot_ratio,
                static_cast<double>(plan->hot_logical_bytes) / total);
        }
        auto placements = source_->batch_query(keys);
        ASSERT_EQ(placements.size(), keys.size());
        for (size_t index = 0; index < keys.size(); ++index) {
            ASSERT_TRUE(placements[index]);
            const bool hot =
                std::find(hot_affinities.begin(), hot_affinities.end(),
                          affinity_ids[index]) != hot_affinities.end();
            EXPECT_TRUE(std::any_of(
                placements[index]->replicas.begin(),
                placements[index]->replicas.end(), [hot](const auto& replica) {
                    return hot ? replica.is_memory_replica()
                               : replica.is_local_disk_replica();
                }));
            if (!hot) {
                EXPECT_TRUE(std::none_of(placements[index]->replicas.begin(),
                                         placements[index]->replicas.end(),
                                         [](const auto& replica) {
                                             return replica.is_memory_replica();
                                         }));
            }
            std::string actual(sizes[index], '\0');
            ASSERT_EQ(0,
                      source_->register_buffer(actual.data(), actual.size()));
            EXPECT_EQ(
                static_cast<int64_t>(actual.size()),
                source_->get_into(keys[index], actual.data(), actual.size()));
            EXPECT_EQ(actual, payloads_[index]);
            if (session) {
                auto starts = source_->batch_get_session_start({keys[index]});
                ASSERT_EQ(starts.size(), 1u);
                ASSERT_EQ(starts[0], 0);
                std::fill(actual.begin(), actual.end(), '\0');
                const size_t half = actual.size() / 2;
                auto ranges = source_->batch_get_into_multi_buffer_ranges(
                    {keys[index]}, {{actual.data() + half, actual.data()}},
                    {{actual.size() - half, half}}, {{half, 0}});
                ASSERT_EQ(ranges.size(), 1u);
                EXPECT_EQ(ranges[0], actual.size());
                EXPECT_EQ(actual, payloads_[index]);
                EXPECT_EQ(source_->batch_get_session_end({keys[index]}), 0);
            }
            EXPECT_EQ(0, source_->unregister_buffer(actual.data()));
        }
        auto manifest = source_->batch_query({MakeWeightManifestKey(identity)});
        ASSERT_EQ(manifest.size(), 1u);
        ASSERT_TRUE(manifest.front());
        ASSERT_EQ(manifest.front()->replicas.size(), 1u);
        EXPECT_TRUE(manifest.front()->replicas.front().is_memory_replica());
        std::string control_readback(hot_control.size(), '\0');
        ASSERT_EQ(0, source_->register_buffer(control_readback.data(),
                                              control_readback.size()));
        EXPECT_EQ(static_cast<int64_t>(control_readback.size()),
                  source_->get_into("hot-control", control_readback.data(),
                                    control_readback.size()));
        EXPECT_EQ(control_readback, hot_control);
        EXPECT_EQ(0, source_->unregister_buffer(control_readback.data()));
    }

    ScopedEnvVar offload_heartbeat_env_{
        "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1"};
    std::optional<WeightRevisionMetadata> committed_;
    InProcMaster server_;
    std::unique_ptr<RealClient> owner_;
    std::unique_ptr<RealClient> source_;
    std::filesystem::path directory_;
    std::vector<std::string> payloads_;
    std::vector<void*> registered_;

    void MixedOverlap(bool ranged, bool fail_cold, bool revoke) {
        const char* previous_memcpy = std::getenv("MC_STORE_MEMCPY");
        const auto saved_memcpy =
            previous_memcpy ? std::optional<std::string>(previous_memcpy)
                            : std::nullopt;
        // Observe physical TE completion rather than same-process memcpy.
        ASSERT_EQ(::setenv("MC_STORE_MEMCPY", "0", 1), 0);
        Start(16 * kMiB);
        if (saved_memcpy)
            ASSERT_EQ(::setenv("MC_STORE_MEMCPY", saved_memcpy->c_str(), 1), 0);
        else
            ASSERT_EQ(::unsetenv("MC_STORE_MEMCPY"), 0);
        const std::vector<std::string> keys{"cold-overlap", "hot-overlap"};
        const std::vector<size_t> sizes{24 * kMiB, 8 * kMiB};
        const std::vector<std::string> affinities{"tensor-1", "tensor-0"};
        auto plan = PlanMixedWeightResidency(
            {{affinities[0], sizes[0]}, {affinities[1], sizes[1]}}, 0.5);
        ASSERT_TRUE(plan);
        ASSERT_EQ(plan->hot_affinity_ids,
                  (std::vector<std::string>{affinities[1]}));
        const std::vector<WeightAffinityMappingEntry> layout{
            {keys[0], sizes[0], affinities[0]},
            {keys[1], sizes[1], affinities[1]}};
        WeightRevisionIdentity identity{
            .tenant_id = "default",
            .name_space = "mixed-overlap",
            .resource_id = "weights",
            .revision =
                ::testing::UnitTest::GetInstance()->current_test_info()->name(),
            .weight_generation = 1};
        auto begun = source_->begin_weight_import(
            {.identity = identity,
             .expected_payload_count = keys.size(),
             .expected_logical_bytes = sizes[0] + sizes[1],
             .policy = WeightStoragePolicy{.preferred_residency =
                                               WeightResidencyState::MIXED},
             .affinity_summary = {.affinity_count = 2,
                                  .affinity_digest =
                                      ComputeWeightAffinityMappingSha256(
                                          layout)},
             .payload_layout = layout});
        ASSERT_TRUE(begun && *begun);
        ReplicateConfig config;
        config.data_type = ObjectDataType::WEIGHT;
        config.group_ids =
            std::vector<std::string>(2, (*begun)->manifest.payload_group_id);
        config.residency_affinity_ids = affinities;
        payloads_ = {std::string(sizes[0], 'c'), std::string(sizes[1], 'h')};
        std::vector<void*> addresses{payloads_[0].data(), payloads_[1].data()};
        for (size_t i = 0; i < keys.size(); ++i) {
            ASSERT_EQ(source_->register_buffer(addresses[i], sizes[i]), 0);
            registered_.push_back(addresses[i]);
        }
        if (ranged) {
            auto starts = source_->batch_put_session_start(keys, sizes, config);
            ASSERT_EQ(starts, (std::vector<int>{0, 0}));
        }
        TransferEngineMetrics::enable();
        auto& write_bytes =
            TransferEngineMetrics::instance()
                .forDirection(TransferEngineMetrics::Direction::Write)
                .bytes_total;
        const auto before = write_bytes.value();
        cold_source_allocation_entered.store(false);
        release_cold_source_allocation.store(false);
        fail_blocked_cold_source_allocation.store(fail_cold);
        block_cold_source_allocation.store(true);
        auto writing = std::async(std::launch::async, [&] {
            if (ranged) {
                return source_->batch_put_from_multi_buffer_ranges(
                    keys, {{addresses[0]}, {addresses[1]}},
                    {{sizes[0]}, {sizes[1]}}, {{0}, {0}});
            }
            return source_->batch_put_from(keys, addresses, sizes, config);
        });
        // Phase 1: wait generously for the COLD arm to reach its blocked
        // 4MB source allocation.
        auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!cold_source_allocation_entered.load() &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        EXPECT_TRUE(cold_source_allocation_entered.load());
        // Phase 2: while COLD remains blocked, wait for the HOT arm to finish
        // and publish its completed WRITE bytes.
        deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (write_bytes.value() < before + sizes[1] &&
               std::chrono::steady_clock::now() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        // COLD is blocked before its first chunk; completed WRITE bytes can
        // only come from the HOT arm of this public batch call.
        EXPECT_GE(write_bytes.value(), before + sizes[1]);
        EXPECT_EQ(writing.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
        std::future<std::vector<int>> revoking;
        if (revoke) {
            revoking = std::async(std::launch::async, [&] {
                return source_->batch_put_session_revoke(keys);
            });
            EXPECT_EQ(revoking.wait_for(std::chrono::milliseconds(100)),
                      std::future_status::timeout);
        }
        release_cold_source_allocation.store(true);
        auto results = writing.get();
        block_cold_source_allocation.store(false);
        fail_blocked_cold_source_allocation.store(false);
        ASSERT_EQ(results.size(), 2u);
        EXPECT_EQ(results[1], ranged ? static_cast<int64_t>(sizes[1]) : 0);
        if (fail_cold)
            EXPECT_LT(results[0], 0);
        else
            EXPECT_EQ(results[0], ranged ? static_cast<int64_t>(sizes[0]) : 0);
        if (revoke) {
            EXPECT_EQ(revoking.get(), (std::vector<int>{0, 0}));
            auto late = source_->batch_put_from_multi_buffer_ranges(
                keys, {{addresses[0]}, {addresses[1]}}, {{1}, {1}}, {{0}, {0}});
            for (auto result : late) EXPECT_LT(result, 0);
        } else if (ranged) {
            auto ended = source_->batch_put_session_end(keys);
            EXPECT_EQ(ended, (std::vector<int>{0, 0}));
        }
        if (!revoke) {
            for (size_t i = fail_cold ? 1 : 0; i < keys.size(); ++i) {
                std::string actual(sizes[i], '\0');
                ASSERT_EQ(
                    source_->register_buffer(actual.data(), actual.size()), 0);
                EXPECT_EQ(
                    source_->get_into(keys[i], actual.data(), actual.size()),
                    static_cast<int64_t>(sizes[i]));
                EXPECT_EQ(actual, payloads_[i]);
                EXPECT_EQ(source_->unregister_buffer(actual.data()), 0);
            }
        }
    }
};

TEST_F(WeightColdImportE2ETest, MixedRangedOverlapsHotWhileColdBlocked) {
    MixedOverlap(true, false, false);
}

TEST_F(WeightColdImportE2ETest, OverlappingRangesDoNotCountHolesAsWritten) {
    CheckRangedCoverage(false);
}

TEST_F(WeightColdImportE2ETest, RangedFinishFencesConcurrentChunks) {
    CheckRangedCoverage(true);
}

TEST_F(WeightColdImportE2ETest, MixedRangedColdFailureDrainsBeforeRevoke) {
    MixedOverlap(true, true, true);
}

TEST_F(WeightColdImportE2ETest, MixedRangedRevokeDrainsBothArms) {
    MixedOverlap(true, false, true);
}

TEST_F(WeightColdImportE2ETest, MixedBatchOverlapsHotWhileColdBlocked) {
    MixedOverlap(false, false, false);
}

TEST_F(WeightColdImportE2ETest, MixedBatchColdFailureKeepsHotResult) {
    MixedOverlap(false, true, false);
}

TEST_F(WeightColdImportE2ETest, ColdTokenSurvivesHotColdMigrationRoundTrip) {
    Start(16 * kMiB);
    ASSERT_NO_FATAL_FAILURE(
        Import(WeightResidencyState::COLD, false, false, {4 * kMiB}));
    ASSERT_TRUE(committed_);
    ASSERT_EQ(committed_->committed_cold_replicas.size(), 1u);
    const auto tokens = committed_->committed_cold_replicas;
    for (const auto target :
         {WeightResidencyState::HOT, WeightResidencyState::COLD}) {
        auto view =
            source_->get_weight_revision({.identity = committed_->identity});
        ASSERT_TRUE(view && view->has_value());
        auto operation = source_->start_weight_residency_operation(
            {.identity = committed_->identity,
             .expected_metadata_generation =
                 (*view)->metadata.metadata_generation,
             .target_residency = target});
        ASSERT_TRUE(operation && operation->has_value());
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(60);
        bool completed = false;
        while (std::chrono::steady_clock::now() < deadline) {
            view = source_->get_weight_revision(
                {.identity = committed_->identity});
            ASSERT_TRUE(view && view->has_value());
            if ((*view)->metadata.residency == target &&
                !(*view)->metadata.operation_id) {
                completed = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        ASSERT_TRUE(completed);
        EXPECT_EQ(tokens, (*view)->metadata.committed_cold_replicas);
        auto placement = source_->batch_query({tokens.front().key});
        ASSERT_EQ(placement.size(), 1u);
        ASSERT_TRUE(placement.front());
        const auto& replicas = placement.front()->replicas;
        ASSERT_FALSE(replicas.empty());
        if (target == WeightResidencyState::HOT) {
            EXPECT_TRUE(std::any_of(replicas.begin(), replicas.end(),
                                    [](const auto& replica) {
                                        return replica.is_memory_replica();
                                    }));
        } else {
            EXPECT_TRUE(std::all_of(replicas.begin(), replicas.end(),
                                    [](const auto& replica) {
                                        return replica.is_local_disk_replica();
                                    }));
        }
        std::string actual(payloads_.front().size(), '\0');
        ASSERT_EQ(source_->register_buffer(actual.data(), actual.size()), 0);
        EXPECT_EQ(
            source_->get_into(tokens.front().key, actual.data(), actual.size()),
            static_cast<int64_t>(actual.size()));
        EXPECT_EQ(payloads_.front(), actual);
        EXPECT_EQ(source_->unregister_buffer(actual.data()), 0);
    }
}

TEST_F(WeightColdImportE2ETest,
       ReattachRequiresCommittedReservationAndLiveOwnerFence) {
    Start(16 * kMiB);
    ASSERT_NO_FATAL_FAILURE(
        Import(WeightResidencyState::COLD, false, false, {4 * kMiB}));
    ASSERT_TRUE(committed_);
    ASSERT_EQ(committed_->committed_cold_replicas.size(), 1u);
    const auto token = committed_->committed_cold_replicas.front();
    ColdWriteRequest request{token.writer,
                             token.original_owner,
                             token.reservation,
                             committed_->identity.tenant_id,
                             token.key,
                             token.size,
                             0,
                             token.checksum};
    request.group_id = committed_->manifest.payload_group_id;
    MasterClient rpc(token.writer);
    ASSERT_EQ(rpc.Connect(server_.master_address()), ErrorCode::OK);
    auto before = source_->batch_query({token.key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_TRUE(before.front());
    ASSERT_TRUE(rpc.ReportSsdCapacity(token.current_owner, 2 * token.size - 1));
    ASSERT_TRUE(rpc.ReattachColdWrite(token.current_owner, request));
    ASSERT_TRUE(rpc.ReattachColdWrite(token.current_owner, request));
    auto after = source_->batch_query({token.key});
    ASSERT_EQ(after.size(), 1u);
    ASSERT_TRUE(after.front());
    EXPECT_EQ(after.front()->replicas.size(), before.front()->replicas.size());
    ASSERT_EQ(after.front()->replicas.size(), 1u);
    EXPECT_EQ(after.front()->replicas.front().id,
              before.front()->replicas.front().id);
    auto unchanged =
        source_->get_weight_revision({.identity = committed_->identity});
    ASSERT_TRUE(unchanged && *unchanged);
    EXPECT_EQ((*unchanged)->metadata.metadata_generation,
              committed_->metadata_generation);

    auto rejected = rpc.ReattachColdWrite(token.writer, request);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const auto expect_invalid = [&](const ColdWriteRequest& invalid) {
        auto result = rpc.ReattachColdWrite(token.current_owner, invalid);
        EXPECT_FALSE(result);
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::INVALID_WRITE);
        }
    };
    auto invalid = request;
    ++invalid.size;
    expect_invalid(invalid);
    invalid = request;
    invalid.checksum = token.checksum.value_or(0) + 1;
    expect_invalid(invalid);
    invalid = request;
    invalid.key += "-other";
    expect_invalid(invalid);
    invalid = request;
    invalid.tenant = "other-tenant";
    expect_invalid(invalid);
    invalid = request;
    invalid.group_id += "-other-generation";
    expect_invalid(invalid);
    invalid = request;
    ++invalid.reservation;
    expect_invalid(invalid);
    invalid = request;
    ++invalid.writer.first;
    expect_invalid(invalid);
    invalid = request;
    ++invalid.owner.first;
    expect_invalid(invalid);

    // A second accounting charge would consume the capacity needed here.
    // Leave margin for the fixture's small HOT control/manifest offloads.
    const std::string probe(2 * kMiB, 'p');
    auto probe_identity = committed_->identity;
    probe_identity.revision += "-capacity-probe";
    const std::vector<WeightAffinityMappingEntry> probe_layout{
        {"capacity-probe", probe.size(), "probe-affinity"}};
    auto probe_import = source_->begin_weight_import(
        {.identity = probe_identity,
         .payload_group_id = MakeWeightPayloadGroupId(probe_identity),
         .expected_payload_count = 1,
         .expected_logical_bytes = probe.size(),
         .policy = WeightStoragePolicy{.preferred_residency =
                                           WeightResidencyState::COLD},
         .affinity_summary = {.affinity_count = 1,
                              .affinity_digest =
                                  ComputeWeightAffinityMappingSha256(
                                      probe_layout)},
         .payload_layout = probe_layout});
    ASSERT_TRUE(probe_import && *probe_import);
    ReplicateConfig probe_config;
    probe_config.data_type = ObjectDataType::WEIGHT;
    probe_config.group_ids =
        std::vector<std::string>{(*probe_import)->manifest.payload_group_id};
    probe_config.residency_affinity_ids =
        std::vector<std::string>{"probe-affinity"};
    EXPECT_EQ(source_->put("capacity-probe", probe, probe_config), 0);
    auto aborted = source_->abort_weight_import(
        {.identity = probe_identity,
         .expected_metadata_generation = (*probe_import)->metadata_generation});
    ASSERT_TRUE(aborted && *aborted);

    auto deleted = source_->delete_weight_revision(
        {.identity = committed_->identity,
         .expected_metadata_generation = committed_->metadata_generation});
    ASSERT_TRUE(deleted && *deleted);
    EXPECT_EQ((*deleted)->availability, WeightAvailabilityState::DELETED);
    expect_invalid(request);
    auto absent = source_->batch_query({token.key});
    ASSERT_EQ(absent.size(), 1u);
    EXPECT_FALSE(absent.front());
}

TEST_F(WeightColdImportE2ETest, SourceAllocationFailureCancelsOwnerStream) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, false, {4 * kMiB, 4 * kMiB}, 1,
           false, false, false, false, true);
}

TEST_F(WeightColdImportE2ETest,
       RemoteRangedSessionSupportsMultipleColdObjects) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, false, {12 * kMiB, 12 * kMiB}, 1,
           false, false, true);
}

TEST_F(WeightColdImportE2ETest, RangedSessionRevokeFencesFurtherWrites) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, false, {12 * kMiB}, 1, false,
           false, true, true);
}

TEST_F(WeightColdImportE2ETest, LocalRangedSessionSupportsColdObjects) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, true, {12 * kMiB}, 1, false,
           false, true);
}

TEST_F(WeightColdImportE2ETest, RangedSessionSupportsMixedPlacement) {
    Start(16 * kMiB);
    Import(WeightResidencyState::MIXED, false, false, {8 * kMiB, 24 * kMiB}, 1,
           false, false, true);
}

TEST_F(WeightColdImportE2ETest, RemoteScalarBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, false, {32 * kMiB});
}

TEST_F(WeightColdImportE2ETest, LocalScalarBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, false, true, {32 * kMiB});
}

TEST_F(WeightColdImportE2ETest, RemoteBatchBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, true, false, {32 * kMiB, 32 * kMiB});
}

TEST_F(WeightColdImportE2ETest, MixedBatchOnlyKeepsPlannedAffinitiesHot) {
    Start(16 * kMiB);
    Import(WeightResidencyState::MIXED, true, false, {8 * kMiB, 24 * kMiB});
}

TEST_F(WeightColdImportE2ETest, MixedRemoteScalarBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::MIXED, false, false, {8 * kMiB, 24 * kMiB});
}

TEST_F(WeightColdImportE2ETest, MixedLocalScalarBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::MIXED, false, true, {8 * kMiB, 24 * kMiB});
}

TEST_F(WeightColdImportE2ETest, MixedLocalBatchBypassesHotSegmentCapacity) {
    Start(16 * kMiB);
    Import(WeightResidencyState::MIXED, true, true, {8 * kMiB, 24 * kMiB});
}

TEST_F(WeightColdImportE2ETest, MixedConcurrentHotAndColdWrites) {
    Start(20 * kMiB);
    Import(WeightResidencyState::MIXED, false, false, {8 * kMiB, 24 * kMiB}, 1,
           false, true);
}

TEST_F(WeightColdImportE2ETest, MixedLocalBatchKeepsWholeAffinitiesTogether) {
    Start(20 * kMiB);
    Import(WeightResidencyState::MIXED, true, true,
           {8 * kMiB, 8 * kMiB, 12 * kMiB, 12 * kMiB}, 1, true);
}

TEST_F(WeightColdImportE2ETest,
       ColdImportDoesNotSilentlyDropReplicaRequirements) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, true, false, {32 * kMiB}, 2);
}

TEST_F(WeightColdImportE2ETest,
       ColdImportDoesNotSilentlyDropSharedReplicaRequirements) {
    Start(16 * kMiB);
    Import(WeightResidencyState::COLD, true, false, {32 * kMiB}, 1, false,
           false, false, false, false, 1);
}

}  // namespace
}  // namespace mooncake::testing
