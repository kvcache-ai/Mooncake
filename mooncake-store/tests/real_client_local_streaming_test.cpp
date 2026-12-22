// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "../src/config/client_object_checksum_config.h"
#include "file_storage.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {

class FileStorageShutdownTestPeer {
   public:
    static auto Register(FileStorage& s) { return s.RegisterLocalMemory(); }
    static auto Backend(FileStorage& s) { return s.storage_backend_; }
    static void* StagingBase(FileStorage& s) {
        return s.client_buffer_allocator_->getBase();
    }
    static uint64_t NextBatchId(const FileStorage& s) {
        return s.next_batch_id_.load(std::memory_order_relaxed);
    }
};

class RealClientShutdownTestPeer {
   public:
    static std::shared_ptr<Client> ClientPtr(RealClient& c) {
        return c.client_;
    }
    static tl::expected<int64_t, ErrorCode> ExecuteLocalDiskRangedRead(
        RealClient& c, const std::string& key, void* buffer, size_t dst_offset,
        size_t src_offset, size_t size, uint64_t total_size,
        const std::string& endpoint) {
        Replica::Descriptor replica;
        replica.id = 1;
        replica.status = ReplicaStatus::COMPLETE;
        replica.descriptor_variant =
            LocalDiskDescriptor{UUID{1, 1}, total_size, endpoint};
        RealClient::RangedReadMetadata meta{
            QueryResult(
                std::vector<Replica::Descriptor>{replica},
                std::chrono::steady_clock::now() + std::chrono::seconds(60)),
            replica, total_size};
        return c.execute_ranged_read(key, buffer, dst_offset, src_offset, size,
                                     meta, /*size_is_buffer_capacity=*/false,
                                     /*verify_checksum=*/false);
    }
    static tl::expected<void, ErrorCode> BatchGetIntoOffloadObjectInternal(
        RealClient& c, const std::string& target_rpc_addr,
        std::unordered_map<std::string, std::vector<Slice>>& objects,
        const RealClient::OffloadReadRange* read_range = nullptr) {
        return c.batch_get_into_offload_object_internal(target_rpc_addr,
                                                        objects, read_range);
    }
    static void ConfigureLocalOffloadForTest(RealClient& c,
                                             const FileStorageConfig& cfg) {
        if (c.file_storage_) {
            (void)c.file_storage_->Shutdown();
            c.file_storage_.reset();
        }
        if (c.offload_rpc_server_) {
            c.offload_rpc_server_->stop();
            c.offload_rpc_server_.reset();
        }
        c.offload_rpc_server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
        c.offload_rpc_server_
            ->register_handler<&RealClient::batch_get_offload_object>(&c);
        c.offload_rpc_server_
            ->register_handler<&RealClient::batch_get_offload_object_ranges>(
                &c);
        c.offload_rpc_server_
            ->register_handler<&RealClient::release_offload_buffer>(&c);
        c.offload_rpc_server_->async_start();
        ASSERT_FALSE(c.offload_rpc_server_->get_errc());
        c.local_rpc_addr =
            "127.0.0.1:" + std::to_string(c.offload_rpc_server_->port());
        c.file_storage_ =
            std::make_shared<FileStorage>(cfg, c.client_, c.local_rpc_addr);
        c.local_streaming_enabled_.store(
            c.file_storage_->SupportsLocalStreamingRead(),
            std::memory_order_release);
    }
    static bool IsLocalStreamingEnabledForTest(const RealClient& c) {
        return c.local_streaming_enabled_.load(std::memory_order_acquire);
    }
    static void RefreshLocalStreamingEnabled(RealClient& c) {
        c.local_streaming_enabled_.store(
            c.file_storage_ && c.file_storage_->SupportsLocalStreamingRead(),
            std::memory_order_release);
    }
    static std::string LocalRpcAddr(const RealClient& c) {
        return c.local_rpc_addr;
    }
    static std::shared_ptr<FileStorage>& FileStorageRef(RealClient& c) {
        return c.file_storage_;
    }
    static bool ReleaseOffloadBuffer(RealClient& c, uint64_t batch_id) {
        return c.release_offload_buffer(batch_id);
    }
    static tl::expected<void, ErrorCode> SetupInternal(
        RealClient& c, const ConfigDict& config) {
        return c.setup_internal(config);
    }
};

namespace {
using namespace std::chrono_literals;

class ScopedTestEnvVar {
   public:
    ScopedTestEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* cur = std::getenv(name)) {
            original_ = cur;
        }
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }
    ~ScopedTestEnvVar() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

TEST(RealClientLocalStreamingTest, LocalStreamingEndToEndAndFallbackSemantics) {
    testing::InProcMaster master;
    std::shared_ptr<RealClient> client;
    const auto path =
        std::filesystem::temp_directory_path() /
        ("mooncake_local_stream_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(path);
    struct ScopedCleanup {
        std::shared_ptr<RealClient>& client;
        testing::InProcMaster& master;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (client) (void)client->tearDownAll();
            master.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{client, master, path};

    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    client = RealClient::create();
    ConfigDict config = {
        {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
        {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
        {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "16777216"},
        {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
        {CONFIG_KEY_PROTOCOL, "tcp"},
        {CONFIG_KEY_MASTER_SERVER_ADDR, master.master_address()},
    };
    ASSERT_TRUE(RealClientShutdownTestPeer::SetupInternal(*client, config));

    FileStorageConfig stream_config = FileStorageConfig::FromEnvironment();
    stream_config.storage_filepath = path.string();
    stream_config.local_buffer_size = 2 * 1024 * 1024;
    stream_config.streaming_read.enabled = true;
    stream_config.streaming_read.slot_bytes = 256 * 1024;
    stream_config.streaming_read.slots = 2;
    stream_config.streaming_read.max_chunks = 16;
    stream_config.streaming_read.max_fragments = 24;

    RealClientShutdownTestPeer::ConfigureLocalOffloadForTest(*client,
                                                             stream_config);
    const std::string local_addr =
        RealClientShutdownTestPeer::LocalRpcAddr(*client);
    auto& file_storage = RealClientShutdownTestPeer::FileStorageRef(*client);
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*file_storage));
    auto storage_backend = FileStorageShutdownTestPeer::Backend(*file_storage);
    ASSERT_TRUE(storage_backend->Init());

    const std::string key = "e2e-local-streaming-key";
    std::string payload(3 * 1024 * 1024 + 137, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31) % 251);
    }
    const std::string second_key = "e2e-local-streaming-second";
    std::string second_payload(300 * 1024 + 29, '\0');
    for (size_t i = 0; i < second_payload.size(); ++i) {
        second_payload[i] = static_cast<char>((i * 43 + 11) % 251);
    }
    const std::string holder_key = "e2e-arena-holder-key";
    std::string holder_payload(1920 * 1024, 'H');
    const std::string tail_holder_key = "e2e-arena-tail-holder-key";
    std::string tail_holder_payload(128 * 1024, 'T');
    const std::string fallback_key = "e2e-local-fallback-key";
    std::string fallback_payload(8192, '\0');
    for (size_t i = 0; i < fallback_payload.size(); ++i) {
        fallback_payload[i] = static_cast<char>((i * 17 + 5) % 251);
    }
    const TenantId tenant(
        RealClientShutdownTestPeer::ClientPtr(*client)->tenant_id());
    ASSERT_TRUE(storage_backend->BatchOffload(
        {{tenant.MakeScopedKey(key), {{payload.data(), payload.size()}}},
         {tenant.MakeScopedKey(second_key),
          {{second_payload.data(), second_payload.size()}}},
         {tenant.MakeScopedKey(holder_key),
          {{holder_payload.data(), holder_payload.size()}}},
         {tenant.MakeScopedKey(tail_holder_key),
          {{tail_holder_payload.data(), tail_holder_payload.size()}}},
         {tenant.MakeScopedKey(fallback_key),
          {{fallback_payload.data(), fallback_payload.size()}}}},
        nullptr));

    // 1) Happy path: multi-key + multi-slice local streaming copies >2 MiB +
    // 300 KiB distinct payloads without touching legacy BatchGet batch_ids.
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*file_storage), 1u);
    std::vector<char> out(payload.size(), '\0');
    std::vector<char> second_out(second_payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> req{
        {key, {{out.data(), out.size()}}},
        {second_key,
         {{second_out.data(), 100000},
          {second_out.data() + 100000, 100000},
          {second_out.data() + 200000, second_payload.size() - 200000}}}};
    auto ok = RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
        *client, local_addr, req);
    ASSERT_TRUE(ok.has_value()) << ok.error();
    EXPECT_EQ(std::memcmp(out.data(), payload.data(), payload.size()), 0);
    EXPECT_EQ(std::memcmp(second_out.data(), second_payload.data(),
                          second_payload.size()),
              0);
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*file_storage), 1u);

    // 2) Range read through both batch_get_into_offload_object_internal and
    // execute_ranged_read stays on local streaming and preserves sentinels.
    std::vector<char> range_out(4096, '\0');
    std::unordered_map<std::string, std::vector<Slice>> range_req{
        {key, {{range_out.data(), range_out.size()}}}};
    RealClient::OffloadReadRange read_range{
        1024 * 1024 + 77, static_cast<int64_t>(payload.size())};
    auto range_ok =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, range_req, &read_range);
    ASSERT_TRUE(range_ok.has_value()) << range_ok.error();
    EXPECT_EQ(std::memcmp(range_out.data(), payload.data() + 1024 * 1024 + 77,
                          range_out.size()),
              0);
    std::vector<char> ranged_direct_out(4096 + 64, 'Z');
    auto ranged_direct = RealClientShutdownTestPeer::ExecuteLocalDiskRangedRead(
        *client, key, ranged_direct_out.data(), /*dst_offset=*/32,
        /*src_offset=*/2 * 1024 * 1024 + 19, /*size=*/4096, payload.size(),
        local_addr);
    ASSERT_TRUE(ranged_direct.has_value()) << ranged_direct.error();
    EXPECT_EQ(*ranged_direct, 4096);
    for (size_t i = 0; i < 32; ++i) {
        EXPECT_EQ(ranged_direct_out[i], 'Z');
        EXPECT_EQ(ranged_direct_out[32 + 4096 + i], 'Z');
    }
    EXPECT_EQ(std::memcmp(ranged_direct_out.data() + 32,
                          payload.data() + 2 * 1024 * 1024 + 19, 4096),
              0);
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*file_storage), 1u);

    // 3) Direct hard-error propagation and right-sized slot / full-arena
    // behavior:
    //    a) INVALID_KEY on missing object
    //    b) INVALID_PARAMS on out-of-bounds range
    //    c) Right-sized 8 KiB slot succeeds when 128 KiB (< 256 KiB slot_bytes)
    //       remains free; when 0 bytes remain free, ReadLocalStreaming returns
    //       NO_AVAILABLE_HANDLE and fallback BatchGet returns BUFFER_OVERFLOW.
    std::vector<char> missing_out(64, '\0');
    std::unordered_map<std::string, std::vector<Slice>> missing_req{
        {"missing-key", {{missing_out.data(), missing_out.size()}}}};
    auto missing =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, missing_req);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::INVALID_KEY);

    RealClient::OffloadReadRange oob_range{
        static_cast<uint64_t>(payload.size() - 16),
        static_cast<int64_t>(payload.size())};
    auto oob = RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
        *client, local_addr, range_req, &oob_range);
    ASSERT_FALSE(oob.has_value());
    EXPECT_EQ(oob.error(), ErrorCode::INVALID_PARAMS);

    auto holder_lease =
        file_storage->BatchGet({tenant.MakeScopedKey(holder_key)},
                               {static_cast<int64_t>(holder_payload.size())});
    ASSERT_TRUE(holder_lease.has_value()) << holder_lease.error();
    const uint64_t after_holder_batch_id =
        FileStorageShutdownTestPeer::NextBatchId(*file_storage);
    EXPECT_GT(after_holder_batch_id, 1u);

    // With 128 KiB free (< 256 KiB slot_bytes), an 8 KiB read succeeds via a
    // right-sized 8 KiB streaming slot without touching BatchGet!
    std::vector<char> small_under_pressure(fallback_payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> small_pressure_req{
        {fallback_key,
         {{small_under_pressure.data(), small_under_pressure.size()}}}};
    const int64_t stream_count_before =
        client->get_local_streaming_read_count();
    const int64_t rpc_count_before = client->get_offload_rpc_read_count();
    auto small_pressure_res =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, small_pressure_req);
    ASSERT_TRUE(small_pressure_res.has_value()) << small_pressure_res.error();
    EXPECT_EQ(std::memcmp(small_under_pressure.data(), fallback_payload.data(),
                          fallback_payload.size()),
              0);
    EXPECT_EQ(client->get_local_streaming_read_count(),
              stream_count_before + 1);
    EXPECT_EQ(client->get_offload_rpc_read_count(), rpc_count_before);
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*file_storage),
              after_holder_batch_id);

    // Exhaust the remaining 128 KiB: streaming returns NO_AVAILABLE_HANDLE and
    // fallback BatchGet surfaces BUFFER_OVERFLOW.
    auto tail_lease = file_storage->BatchGet(
        {tenant.MakeScopedKey(tail_holder_key)},
        {static_cast<int64_t>(tail_holder_payload.size())});
    ASSERT_TRUE(tail_lease.has_value()) << tail_lease.error();
    std::vector<char> overflow_out(fallback_payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> overflow_req{
        {fallback_key, {{overflow_out.data(), overflow_out.size()}}}};
    auto overflow_res =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, overflow_req);
    ASSERT_FALSE(overflow_res.has_value());
    EXPECT_EQ(overflow_res.error(), ErrorCode::BUFFER_OVERFLOW);
    EXPECT_TRUE(RealClientShutdownTestPeer::ReleaseOffloadBuffer(
        *client, tail_lease->batch_id));
    EXPECT_TRUE(RealClientShutdownTestPeer::ReleaseOffloadBuffer(
        *client, holder_lease->batch_id));

    // 4) Real legacy fallback on batch_get_into_offload_object_internal
    // (max_fragments exceeded -> NO_AVAILABLE_HANDLE, and destination
    // overlapping staging arena -> NOT_SUPPORTED) AND on execute_ranged_read
    // (when max_chunks is tightened to 2 -> NO_AVAILABLE_HANDLE).
    std::vector<char> fallback_out(fallback_payload.size(), '\0');
    std::vector<Slice> fallback_slices;
    fallback_slices.reserve(32);
    for (size_t i = 0; i < 32; ++i) {
        fallback_slices.push_back({fallback_out.data() + i * 256, 256});
    }
    std::unordered_map<std::string, std::vector<Slice>> fallback_req{
        {fallback_key, std::move(fallback_slices)}};
    const int64_t rpc_before_fallback = client->get_offload_rpc_read_count();
    const int64_t stream_before_fallback =
        client->get_local_streaming_read_count();
    auto fallback_ok =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, fallback_req);
    ASSERT_TRUE(fallback_ok.has_value()) << fallback_ok.error();
    EXPECT_EQ(client->get_local_streaming_read_count(), stream_before_fallback);
    EXPECT_EQ(client->get_offload_rpc_read_count(), rpc_before_fallback + 1);
    EXPECT_EQ(std::memcmp(fallback_out.data(), fallback_payload.data(),
                          fallback_payload.size()),
              0);

    // Destination inside the staging arena returns NOT_SUPPORTED from
    // ReadLocalStreaming and falls back cleanly to restore_offload_objects
    // (copying into the non-overlapping tail of the 2 MiB arena).
    char* arena_tail_dst =
        static_cast<char*>(
            FileStorageShutdownTestPeer::StagingBase(*file_storage)) +
        (2 * 1024 * 1024 - 16384);
    std::memset(arena_tail_dst, 0, fallback_payload.size());
    std::unordered_map<std::string, std::vector<Slice>> arena_overlap_req{
        {fallback_key, {{arena_tail_dst, fallback_payload.size()}}}};
    const int64_t rpc_before_overlap = client->get_offload_rpc_read_count();
    auto arena_overlap_ok =
        RealClientShutdownTestPeer::BatchGetIntoOffloadObjectInternal(
            *client, local_addr, arena_overlap_req);
    ASSERT_TRUE(arena_overlap_ok.has_value()) << arena_overlap_ok.error();
    EXPECT_EQ(client->get_offload_rpc_read_count(), rpc_before_overlap + 1);
    EXPECT_EQ(std::memcmp(arena_tail_dst, fallback_payload.data(),
                          fallback_payload.size()),
              0);

    EXPECT_TRUE(file_storage->Shutdown());
    storage_backend.reset();
    file_storage.reset();
    stream_config.streaming_read.slot_bytes = 64 * 1024;
    stream_config.streaming_read.max_chunks = 2;
    file_storage = std::make_shared<FileStorage>(
        stream_config, RealClientShutdownTestPeer::ClientPtr(*client),
        local_addr);
    RealClientShutdownTestPeer::RefreshLocalStreamingEnabled(*client);
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*file_storage));
    ASSERT_TRUE(FileStorageShutdownTestPeer::Backend(*file_storage)->Init());
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*file_storage), 1u);
    const int64_t rpc_before_ranged_fb = client->get_offload_rpc_read_count();
    const int64_t stream_before_ranged_fb =
        client->get_local_streaming_read_count();
    std::vector<char> ranged_fallback_out(512 * 1024, '\0');
    auto ranged_fb = RealClientShutdownTestPeer::ExecuteLocalDiskRangedRead(
        *client, key, ranged_fallback_out.data(), /*dst_offset=*/0,
        /*src_offset=*/12345, /*size=*/ranged_fallback_out.size(),
        payload.size(), local_addr);
    ASSERT_TRUE(ranged_fb.has_value()) << ranged_fb.error();
    EXPECT_EQ(*ranged_fb, static_cast<int64_t>(ranged_fallback_out.size()));
    EXPECT_EQ(client->get_local_streaming_read_count(),
              stream_before_ranged_fb);
    EXPECT_EQ(client->get_offload_rpc_read_count(), rpc_before_ranged_fb + 1);
    EXPECT_EQ(std::memcmp(ranged_fallback_out.data(), payload.data() + 12345,
                          ranged_fallback_out.size()),
              0);

    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST(RealClientPublicOffloadStreamingTest,
     PublicApiEndToEndOffloadStreamingWithChecksum) {
    ScopedTestEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedTestEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS",
                               "1");
    ScopedTestEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "4194304");
    ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                  "true");
    ScopedTestEnvVar slot_bytes("MOONCAKE_OFFLOAD_STREAM_SLOT_BYTES", "262144");
    ScopedTestEnvVar slots("MOONCAKE_OFFLOAD_STREAM_SLOTS", "2");

    if (ClientObjectChecksumConfig::FromEnvironment().enabled) {
        ASSERT_TRUE(ClientObjectChecksumConfig::IsEnabledAtFirstUse());
    }

    const auto ssd_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_public_stream_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(ssd_dir);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> e2e_client;
    std::vector<char> reg_buf(8 * 1024 * 1024, '\0');
    bool reg_buf_registered = false;
    struct ScopedCleanup {
        std::shared_ptr<RealClient>& client;
        std::vector<char>& reg_buf;
        bool& reg_buf_registered;
        testing::InProcMaster& master;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (client) {
                if (reg_buf_registered) {
                    (void)client->unregister_buffer(reg_buf.data());
                }
                (void)client->tearDownAll();
            }
            master.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{e2e_client, reg_buf, reg_buf_registered, offload_master, ssd_dir};

    ASSERT_TRUE(offload_master.Start(InProcMasterConfigBuilder()
                                         .set_enable_offload(true)
                                         .set_default_kv_lease_ttl(500)
                                         .build()));

    const std::string local_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    e2e_client = RealClient::create();
    ASSERT_EQ(e2e_client->setup_real(
                  local_host, "P2PHANDSHAKE", 32 * 1024 * 1024,
                  32 * 1024 * 1024, "tcp", "", offload_master.master_address(),
                  nullptr, "", /*enable_ssd_offload=*/true, ssd_dir.string()),
              0);

    std::vector<char> val_a(1800 * 1024 + 137);
    std::vector<char> val_b(1800 * 1024 + 59);
    for (size_t i = 0; i < val_a.size(); ++i) {
        val_a[i] = static_cast<char>((i * 37 + 7) % 251);
    }
    for (size_t i = 0; i < val_b.size(); ++i) {
        val_b[i] = static_cast<char>((i * 53 + 19) % 251);
    }
    const std::string key_a = "public_stream_key_a";
    const std::string key_b = "public_stream_key_b";
    ASSERT_EQ(e2e_client->put(key_a, val_a), 0);
    ASSERT_EQ(e2e_client->put(key_b, val_b), 0);

    for (const auto& k : {key_a, key_b}) {
        bool disk_ready = false;
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (std::chrono::steady_clock::now() < deadline && !disk_ready) {
            for (const auto& r : e2e_client->get_replica_desc(k)) {
                if (r.is_local_disk_replica()) {
                    disk_ready = true;
                }
            }
            if (!disk_ready) std::this_thread::sleep_for(50ms);
        }
        ASSERT_TRUE(disk_ready) << "Offload timed out for " << k;

        bool mem_cleared = false;
        const auto clear_deadline = std::chrono::steady_clock::now() + 5s;
        while (std::chrono::steady_clock::now() < clear_deadline) {
            if (e2e_client->batch_replica_clear({k}, local_host).size() == 1) {
                mem_cleared = true;
                break;
            }
            std::this_thread::sleep_for(20ms);
        }
        ASSERT_TRUE(mem_cleared) << "Memory replica clear failed for " << k;
        const auto descs = e2e_client->get_replica_desc(k);
        ASSERT_EQ(descs.size(), 1u);
        ASSERT_TRUE(descs.front().is_local_disk_replica());
    }

    ASSERT_EQ(e2e_client->register_buffer(reg_buf.data(), reg_buf.size()), 0);
    reg_buf_registered = true;
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);
    EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 0);
    auto& e2e_storage = RealClientShutdownTestPeer::FileStorageRef(*e2e_client);
    ASSERT_NE(e2e_storage, nullptr);
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*e2e_storage), 1u);

    // 1) get_into from LOCAL_DISK via local streaming restore.
    ASSERT_EQ(e2e_client->get_into(key_a, reg_buf.data(), val_a.size()),
              static_cast<int64_t>(val_a.size()));
    EXPECT_EQ(std::memcmp(reg_buf.data(), val_a.data(), val_a.size()), 0);
    EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 1);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);

    // 2) batch_get_into reading both keys (> 3.5 MiB total) in one batch.
    std::fill(reg_buf.begin(), reg_buf.end(), '\0');
    char* dst_a = reg_buf.data();
    char* dst_b = reg_buf.data() + 2 * 1024 * 1024;
    auto batch_res = e2e_client->batch_get_into({key_a, key_b}, {dst_a, dst_b},
                                                {val_a.size(), val_b.size()});
    ASSERT_EQ(batch_res,
              (std::vector<int64_t>{static_cast<int64_t>(val_a.size()),
                                    static_cast<int64_t>(val_b.size())}));
    EXPECT_EQ(std::memcmp(dst_a, val_a.data(), val_a.size()), 0);
    EXPECT_EQ(std::memcmp(dst_b, val_b.data(), val_b.size()), 0);
    EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 2);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);

    // 3) batch_get_into_multi_buffers splitting key_b across two registered
    // destination slices.
    std::fill(reg_buf.begin(), reg_buf.end(), '\0');
    const size_t split = 700 * 1024 + 13;
    auto multi_res = e2e_client->batch_get_into_multi_buffers(
        {key_b}, {{reg_buf.data(), reg_buf.data() + split}},
        {{split, val_b.size() - split}}, /*prefer_alloc_in_same_node=*/false);
    ASSERT_EQ(multi_res, (std::vector<int>{static_cast<int>(val_b.size())}));
    EXPECT_EQ(std::memcmp(reg_buf.data(), val_b.data(), val_b.size()), 0);
    EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 3);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);

    // 4) get_into_ranges sub-range read from LOCAL_DISK without touching legacy
    // BatchGet batch_ids.
    std::fill(reg_buf.begin(), reg_buf.end(), 'Q');
    auto range_res = e2e_client->get_into_ranges(
        {reg_buf.data()}, {{key_a, key_b}}, {{{64}, {8192}}},
        {{{512 * 1024 + 11}, {1024 * 1024 + 23}}}, {{{4096}, {4096}}});
    ASSERT_EQ(range_res.size(), 1u);
    ASSERT_EQ(range_res[0].size(), 2u);
    EXPECT_EQ(range_res[0][0], (std::vector<int64_t>{4096}));
    EXPECT_EQ(range_res[0][1], (std::vector<int64_t>{4096}));
    EXPECT_EQ(
        std::memcmp(reg_buf.data() + 64, val_a.data() + 512 * 1024 + 11, 4096),
        0);
    EXPECT_EQ(std::memcmp(reg_buf.data() + 8192,
                          val_b.data() + 1024 * 1024 + 23, 4096),
              0);
    EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 5);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);
    EXPECT_EQ(FileStorageShutdownTestPeer::NextBatchId(*e2e_storage), 1u);

    // 5) When process-wide object checksums are active (MOONCAKE_STORE_CHECKSUM
    // CTest target), verify metadata carries object_checksum and corrupting one
    // payload byte in key_a's .bucket file surfaces CHECKSUM_MISMATCH.
    if (ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        auto core_client = RealClientShutdownTestPeer::ClientPtr(*e2e_client);
        ASSERT_NE(core_client, nullptr);
        auto queried = core_client->Query(key_a);
        ASSERT_TRUE(queried.has_value()) << toString(queried.error());
        ASSERT_TRUE(queried->object_checksum.has_value());

        bool corrupted_bucket = false;
        for (const auto& entry : std::filesystem::directory_iterator(ssd_dir)) {
            if (entry.path().extension() != ".bucket") continue;
            const auto sz = std::filesystem::file_size(entry.path());
            if (sz < val_a.size()) continue;
            std::vector<char> raw(sz);
            const int fd = ::open(entry.path().c_str(), O_RDWR);
            ASSERT_GE(fd, 0);
            ASSERT_EQ(::pread(fd, raw.data(), raw.size(), 0),
                      static_cast<ssize_t>(raw.size()));
            auto it =
                std::search(raw.begin(), raw.end(), val_a.begin(), val_a.end());
            if (it != raw.end()) {
                const off_t flip_off =
                    static_cast<off_t>(std::distance(raw.begin(), it)) +
                    static_cast<off_t>(val_a.size() / 2);
                const char flipped = static_cast<char>(raw[flip_off] ^ 0x5A);
                ASSERT_EQ(::pwrite(fd, &flipped, 1, flip_off), 1);
                corrupted_bucket = true;
            }
            ::close(fd);
            if (corrupted_bucket) break;
        }
        ASSERT_TRUE(corrupted_bucket);
        EXPECT_EQ(e2e_client->get_into(key_a, reg_buf.data(), val_a.size()),
                  static_cast<int64_t>(toInt(ErrorCode::CHECKSUM_MISMATCH)));
        EXPECT_EQ(e2e_client->get_local_streaming_read_count(), 6);
        EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);
    }

    EXPECT_EQ(e2e_client->unregister_buffer(reg_buf.data()), 0);
    reg_buf_registered = false;
    EXPECT_EQ(e2e_client->tearDownAll(), 0);
}

TEST(RealClientPublicOffloadStreamingTest,
     DefaultFlagOffAndInvalidStreamingConfigPreserveDefaultPath) {
    ScopedTestEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedTestEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS",
                               "1");
    ScopedTestEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "4194304");
    ScopedTestEnvVar streaming_off("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                   nullptr);

    const auto base_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_default_off_" + std::to_string(getFreeTcpPort()));
    const auto owner_dir = base_dir / "owner";
    const auto bad_cfg_dir = base_dir / "bad_cfg";
    std::filesystem::create_directories(owner_dir);
    std::filesystem::create_directories(bad_cfg_dir);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> owner_client;
    std::shared_ptr<RealClient> reader_client;
    std::shared_ptr<RealClient> bad_cfg_client;
    std::vector<char> reg_buf(256 * 1024, '\0');
    bool owner_reg = false;
    bool reader_reg = false;
    struct ScopedCleanup {
        std::shared_ptr<RealClient>& owner;
        std::shared_ptr<RealClient>& reader;
        std::shared_ptr<RealClient>& bad_cfg;
        std::vector<char>& buf;
        bool& owner_reg;
        bool& reader_reg;
        testing::InProcMaster& master;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (owner) {
                if (owner_reg) (void)owner->unregister_buffer(buf.data());
                (void)owner->tearDownAll();
            }
            if (reader) {
                if (reader_reg) (void)reader->unregister_buffer(buf.data());
                (void)reader->tearDownAll();
            }
            if (bad_cfg) (void)bad_cfg->tearDownAll();
            master.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{owner_client, reader_client, bad_cfg_client, reg_buf,
              owner_reg,    reader_reg,    offload_master, base_dir};

    ASSERT_TRUE(offload_master.Start(InProcMasterConfigBuilder()
                                         .set_enable_offload(true)
                                         .set_default_kv_lease_ttl(500)
                                         .build()));

    // 1) With flag off (default), owner and remote reader do not touch
    // local_streaming_read_count_, and closing reader's offload_rpc_drain_ does
    // NOT block remote offload reads because local_streaming_enabled_ == false!
    const std::string owner_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    owner_client = RealClient::create();
    ASSERT_EQ(owner_client->setup_real(
                  owner_host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                  16 * 1024 * 1024, "tcp", "", offload_master.master_address(),
                  nullptr, "", /*enable_ssd_offload=*/true, owner_dir.string()),
              0);
    auto& owner_storage =
        RealClientShutdownTestPeer::FileStorageRef(*owner_client);
    ASSERT_NE(owner_storage, nullptr);
    EXPECT_FALSE(owner_storage->SupportsLocalStreamingRead());

    std::vector<char> payload(64 * 1024, 'D');
    const std::string key = "default-off-key";
    ASSERT_EQ(owner_client->put(key, payload), 0);
    const auto deadline = std::chrono::steady_clock::now() + 10s;
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < deadline && !disk_ready) {
        for (const auto& r : owner_client->get_replica_desc(key)) {
            if (r.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) std::this_thread::yield();
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline = std::chrono::steady_clock::now() + 5s;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (owner_client->batch_replica_clear({key}, owner_host).size() == 1) {
            break;
        }
        std::this_thread::yield();
    }

    ASSERT_EQ(owner_client->register_buffer(reg_buf.data(), reg_buf.size()), 0);
    owner_reg = true;
    EXPECT_FALSE(RealClientShutdownTestPeer::IsLocalStreamingEnabledForTest(
        *owner_client));
    ASSERT_EQ(owner_client->get_into(key, reg_buf.data(), payload.size()),
              static_cast<int64_t>(payload.size()));
    EXPECT_EQ(std::memcmp(reg_buf.data(), payload.data(), payload.size()), 0);
    auto owner_ranged = owner_client->get_into_ranges(
        {reg_buf.data()}, {{key}}, {{{0}}}, {{{1024}}}, {{{4096}}});
    ASSERT_EQ(owner_ranged.size(), 1u);
    EXPECT_EQ(owner_ranged[0][0], (std::vector<int64_t>{4096}));
    EXPECT_EQ(owner_client->get_local_streaming_read_count(), 0);
    EXPECT_EQ(owner_client->get_offload_rpc_read_count(), 2);

    const std::string reader_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    reader_client = RealClient::create();
    ASSERT_EQ(reader_client->setup_real(
                  reader_host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                  16 * 1024 * 1024, "tcp", "", offload_master.master_address(),
                  nullptr, "", /*enable_ssd_offload=*/false),
              0);
    ASSERT_EQ(reader_client->register_buffer(reg_buf.data(), reg_buf.size()),
              0);
    reader_reg = true;
    EXPECT_FALSE(RealClientShutdownTestPeer::IsLocalStreamingEnabledForTest(
        *reader_client));
    std::fill(reg_buf.begin(), reg_buf.end(), '\0');
    ASSERT_EQ(reader_client->get_into(key, reg_buf.data(), payload.size()),
              static_cast<int64_t>(payload.size()));
    EXPECT_EQ(std::memcmp(reg_buf.data(), payload.data(), payload.size()), 0);
    auto ranged = reader_client->get_into_ranges(
        {reg_buf.data()}, {{key}}, {{{0}}}, {{{1024}}}, {{{4096}}});
    ASSERT_EQ(ranged.size(), 1u);
    EXPECT_EQ(ranged[0][0], (std::vector<int64_t>{4096}));
    EXPECT_EQ(reader_client->get_local_streaming_read_count(), 0);
    EXPECT_EQ(reader_client->get_offload_rpc_read_count(), 2);
    EXPECT_GT(FileStorageShutdownTestPeer::NextBatchId(*owner_storage), 1u);

    // 2) A bad MOONCAKE_OFFLOAD_STREAM_* config logs an error and disables
    // streaming without failing client setup!
    ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                  "true");
    ScopedTestEnvVar bad_slots("MOONCAKE_OFFLOAD_STREAM_SLOTS", "0");
    const std::string bad_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    bad_cfg_client = RealClient::create();
    ASSERT_EQ(bad_cfg_client->setup_real(
                  bad_host, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, bad_cfg_dir.string()),
              0);
    auto& bad_cfg_storage =
        RealClientShutdownTestPeer::FileStorageRef(*bad_cfg_client);
    ASSERT_NE(bad_cfg_storage, nullptr);
    EXPECT_FALSE(bad_cfg_storage->SupportsLocalStreamingRead());
    EXPECT_FALSE(RealClientShutdownTestPeer::IsLocalStreamingEnabledForTest(
        *bad_cfg_client));
}

TEST(RealClientLocalStreamingDefaultOffTest,
     EmfileDuringStreamingAcquireFallsBackToSequentialRestore) {
    ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                  "true");
    ScopedTestEnvVar one_key_per_bucket("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT",
                                        "1");
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "4194304");

    const auto ssd_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_stream_emfile_" + std::to_string(::getpid()) + "_" +
         std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(ssd_dir);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> client;
    std::vector<char> reg_buf(64 * 1024, '\0');
    bool reg = false;
    struct Cleanup {
        std::shared_ptr<RealClient>& c;
        bool& is_reg;
        std::vector<char>& buf;
        testing::InProcMaster& m;
        const std::filesystem::path& dir;
        ~Cleanup() {
            if (c) {
                if (is_reg) (void)c->unregister_buffer(buf.data());
                (void)c->tearDownAll();
            }
            m.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{client, reg, reg_buf, offload_master, ssd_dir};

    // Pre-seed 10 keys into 10 distinct buckets before setup_real() so
    // ScanMeta() publishes all 10 SSD-only replicas immediately.
    constexpr size_t kNumKeys = 10;
    constexpr size_t kValBytes = 4096;
    std::vector<std::string> keys(kNumKeys);
    std::vector<std::string> expected(kNumKeys);
    {
        FileStorageConfig seed_cfg = FileStorageConfig::FromEnvironment();
        seed_cfg.storage_filepath = ssd_dir.string();
        auto seed_backend = std::make_shared<BucketStorageBackend>(
            seed_cfg, BucketBackendConfig{});
        ASSERT_TRUE(seed_backend->Init());
        for (size_t i = 0; i < kNumKeys; ++i) {
            keys[i] = "emfile-key-" + std::to_string(i);
            expected[i].assign(kValBytes, static_cast<char>('A' + i));
            ASSERT_TRUE(seed_backend->BatchOffload(
                {{TenantId::Default().MakeScopedKey(keys[i]),
                  {{expected[i].data(), expected[i].size()}}}},
                nullptr));
        }
    }

    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));
    client = RealClient::create();
    const std::string host = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(client->setup_real(host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                                 16 * 1024 * 1024, "tcp", "",
                                 offload_master.master_address(), nullptr, "",
                                 /*enable_ssd_offload=*/true, ssd_dir.string()),
              0);
    ASSERT_EQ(client->register_buffer(reg_buf.data(), reg_buf.size()), 0);
    reg = true;
    for (size_t i = 0; i < kNumKeys; ++i) {
        ASSERT_EQ(client->isExist(keys[i]), 1) << keys[i];
    }

    rlimit orig_lim{};
    ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &orig_lim), 0);
    std::vector<int> filler_fds;
    struct FdLimitGuard {
        rlimit orig;
        std::vector<int>& fds;
        ~FdLimitGuard() {
            (void)::setrlimit(RLIMIT_NOFILE, &orig);
            for (int fd : fds) {
                if (fd >= 0) ::close(fd);
            }
        }
    } fd_guard{orig_lim, filler_fds};

    // Leave 6 spare FDs (< 10 simultaneous bucket FDs required by streaming
    // AcquireReadSources, while plenty for loopback RPC/TCP sockets + 1
    // sequential bucket FD in the fallback path).
    while (filler_fds.size() < 64) {
        int fd = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
        if (fd < 0) break;
        filler_fds.push_back(fd);
    }
    ASSERT_GE(filler_fds.size(), 10u);
    const int highest_fd = filler_fds.back();
    for (int i = 0; i < 6; ++i) {
        ::close(filler_fds.back());
        filler_fds.pop_back();
    }
    rlimit tight_lim = orig_lim;
    tight_lim.rlim_cur = static_cast<rlim_t>(highest_fd + 1);
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &tight_lim), 0);

    std::vector<void*> out_ptrs(kNumKeys);
    std::vector<size_t> out_sizes(kNumKeys, kValBytes);
    for (size_t i = 0; i < kNumKeys; ++i) {
        std::memset(reg_buf.data() + i * kValBytes, 0, kValBytes);
        out_ptrs[i] = reg_buf.data() + i * kValBytes;
    }
    auto batch_res = client->batch_get_into(keys, out_ptrs, out_sizes);
    ASSERT_EQ(batch_res.size(), kNumKeys);
    for (size_t i = 0; i < kNumKeys; ++i) {
        ASSERT_EQ(batch_res[i], static_cast<int64_t>(kValBytes)) << keys[i];
        EXPECT_EQ(std::memcmp(reg_buf.data() + i * kValBytes,
                              expected[i].data(), kValBytes),
                  0);
    }
    EXPECT_EQ(client->get_local_streaming_read_count(), 0);
    EXPECT_EQ(client->get_offload_rpc_read_count(), 1);
}

}  // namespace
}  // namespace mooncake
