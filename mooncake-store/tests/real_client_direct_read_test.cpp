#include "real_client.h"

#include <chrono>
#include <future>

#include <gtest/gtest.h>

#include "test_server_helpers.h"

namespace mooncake {

class DirectGpuReadTest : public ::testing::Test {
   protected:
    void SetProtocol(const std::string &protocol) {
        client_.protocol = protocol;
    }

    void RegisterRange(void *buffer, size_t size) {
        std::unique_lock lock(client_.registered_buffer_mutex_);
        client_.registered_buffer_sizes_[buffer] = {size};
        client_.rebuild_writable_buffer_snapshot_locked();
    }

    void MarkCleanupPending(void *buffer) {
        std::unique_lock lock(client_.registered_buffer_mutex_);
        client_.registered_buffer_sizes_.at(buffer).cleanup =
            std::make_shared<RealClient::BufferCleanup>();
        client_.rebuild_writable_buffer_snapshot_locked();
    }

    void SetLocalBufferRegion(void *base, size_t size) {
        std::unique_lock lock(client_.registered_buffer_mutex_);
        client_.local_buffer_region_ =
            RealClient::WritableBufferRegion{.base = base, .size = size};
        client_.rebuild_writable_buffer_snapshot_locked();
    }

    static bool HasWritableSnapshot(const RealClient &client) {
        std::shared_lock lock(client.registered_buffer_mutex_);
        return client.writable_buffer_snapshot_ != nullptr;
    }

    auto GetWritableSnapshot() const {
        return client_.get_writable_buffer_snapshot();
    }

    static Replica::Descriptor MemoryReplica(const std::string &protocol) {
        AllocatedBuffer::Descriptor buffer_descriptor{
            .size_ = 16,
            .buffer_address_ = 0x1000,
            .protocol_ = protocol,
            .transport_endpoint_ = "remote:12345",
        };
        return Replica::Descriptor{
            .id = 1,
            .descriptor_variant =
                MemoryDescriptor{std::move(buffer_descriptor)},
            .status = ReplicaStatus::COMPLETE,
        };
    }

    bool CanUseDirectRead(const std::string &replica_protocol, void *buffer,
                          size_t size) const {
        return client_.can_use_direct_memory_read(
            MemoryReplica(replica_protocol), buffer, size);
    }

    void AddDummyContext(const UUID &client_id) {
        std::unique_lock lock(client_.dummy_client_mutex_);
        client_.shm_contexts_.try_emplace(client_id);
    }

    std::shared_lock<std::shared_mutex> PinDummyMappings() {
        return std::shared_lock(client_.dummy_client_mutex_);
    }

    tl::expected<void, ErrorCode> UnmapDummyContext(const UUID &client_id) {
        return client_.unmap_shm_internal(client_id);
    }

    bool HasDummyContext(const UUID &client_id) {
        std::shared_lock lock(client_.dummy_client_mutex_);
        return client_.shm_contexts_.contains(client_id);
    }

    RealClient client_;
};

TEST_F(DirectGpuReadTest, NvlinkReplicaAcceptsUnregisteredLocalEndpoint) {
    SetProtocol("rdma");
    char buffer[16];

    EXPECT_TRUE(CanUseDirectRead("nvlink", buffer, sizeof(buffer)));
}

TEST_F(DirectGpuReadTest,
       RdmaReplicaRequiresRegisteredDestinationRegardlessOfRequestedProtocol) {
    SetProtocol("nvlink");
    char buffer[16];

    EXPECT_FALSE(CanUseDirectRead("rdma", buffer, sizeof(buffer)));
    RegisterRange(buffer, sizeof(buffer));
    EXPECT_TRUE(CanUseDirectRead("rdma", buffer + 4, 12));
    EXPECT_FALSE(CanUseDirectRead("rdma", buffer + 4, 13));
}

TEST_F(DirectGpuReadTest, OtherReplicaProtocolsKeepStagingFallback) {
    SetProtocol("nvlink");
    char buffer[16];
    RegisterRange(buffer, sizeof(buffer));

    EXPECT_FALSE(CanUseDirectRead("tcp", buffer, sizeof(buffer)));
}

TEST_F(DirectGpuReadTest, DummyBufferAcquiresAdmitConcurrentReaders) {
    const UUID client_id{1, 2};
    AddDummyContext(client_id);
    for (const bool batched : {false, true}) {
        // An existing read pins the mappings. Another acquire must enter
        // without waiting for that reader to finish. No backend is set up,
        // so the actual acquire methods then report a normal missing value.
        auto pin = PinDummyMappings();
        auto read = std::async(std::launch::async, [&] {
            if (batched) {
                auto results =
                    client_.batch_acquire_buffer_dummy({"missing"}, client_id);
                EXPECT_EQ(results.size(), 1u);
                if (results.empty()) {
                    return tl::expected<std::tuple<uint64_t, size_t>,
                                        ErrorCode>(
                        tl::unexpected(ErrorCode::INTERNAL_ERROR));
                }
                return results.front();
            }
            return client_.acquire_buffer_dummy("missing", client_id);
        });
        const auto status = read.wait_for(std::chrono::seconds(2));
        pin.unlock();  // Also let the baseline's exclusive acquire finish.
        const auto result = read.get();
        EXPECT_EQ(status, std::future_status::ready) << "batched=" << batched;
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST_F(DirectGpuReadTest, DummyMappingPinDelaysUnmapUntilReadersFinish) {
    const UUID client_id{3, 4};
    AddDummyContext(client_id);
    auto pin = PinDummyMappings();
    std::promise<void> started;
    auto unmap = std::async(std::launch::async, [&] {
        started.set_value();
        return UnmapDummyContext(client_id);
    });
    started.get_future().wait();
    const auto status = unmap.wait_for(std::chrono::milliseconds(50));
    pin.unlock();
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_TRUE(unmap.get());
    EXPECT_FALSE(HasDummyContext(client_id));
}

TEST_F(DirectGpuReadTest, BufferMutationsInvalidateSnapshotUntilNextRead) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    std::vector<char> first(64), second(64);
    auto client = RealClient::create();
    ASSERT_EQ(client->setup_real("127.0.0.1:0", "P2PHANDSHAKE", 16 << 20,
                                 8 << 20, "tcp", "", master.master_address()),
              0);
    ASSERT_EQ(client->register_buffer(first.data(), first.size()), 0);
    EXPECT_FALSE(HasWritableSnapshot(*client));
    ASSERT_EQ(client->register_buffer(second.data(), second.size()), 0);
    EXPECT_FALSE(HasWritableSnapshot(*client));
    EXPECT_TRUE(client->resolve_writable_buffer_region(first.data()));
    EXPECT_TRUE(HasWritableSnapshot(*client));
    ASSERT_EQ(client->unregister_buffer(first.data()), 0);
    EXPECT_FALSE(HasWritableSnapshot(*client));
    EXPECT_FALSE(client->resolve_writable_buffer_region(first.data()));
    EXPECT_TRUE(client->resolve_writable_buffer_region(second.data()));
    EXPECT_TRUE(HasWritableSnapshot(*client));
    ASSERT_EQ(client->unregister_buffer(second.data()), 0);
}

TEST_F(DirectGpuReadTest,
       WritableBufferSnapshotResolvesDisjointOverlappingAndCleanupRegions) {
    alignas(64) char arena[256] = {};
    char *outer = arena + 16;   // [16, 80)
    char *inner = arena + 24;   // [24, 32) nested inside outer
    char *second = arena + 96;  // [96, 128) disjoint
    char *stale = arena + 144;  // [144, 176) cleanup pending
    char *local = arena + 192;  // [192, 224) local_buffer_region_

    RegisterRange(second, 32);
    RegisterRange(outer, 64);
    RegisterRange(inner, 8);
    RegisterRange(stale, 32);
    MarkCleanupPending(stale);
    SetLocalBufferRegion(local, 32);

    auto snap1 = GetWritableSnapshot();
    auto snap2 = GetWritableSnapshot();
    EXPECT_EQ(snap1.get(), snap2.get());
    ASSERT_EQ(snap1->registered_regions.size(), 3u);

    auto r_inner = client_.resolve_writable_buffer_region(inner + 2);
    ASSERT_TRUE(r_inner.has_value());
    EXPECT_EQ(r_inner->base, inner);
    EXPECT_EQ(r_inner->offset, 2u);

    auto r_outer_tail = client_.resolve_writable_buffer_region(outer + 40);
    ASSERT_TRUE(r_outer_tail.has_value());
    EXPECT_EQ(r_outer_tail->base, outer);
    EXPECT_EQ(r_outer_tail->size, 64u);
    EXPECT_EQ(r_outer_tail->offset, 40u);

    auto r_second = client_.resolve_writable_buffer_region(second + 4);
    ASSERT_TRUE(r_second.has_value());
    EXPECT_EQ(r_second->base, second);
    EXPECT_EQ(r_second->offset, 4u);

    EXPECT_FALSE(client_.resolve_writable_buffer_region(arena + 80));
    EXPECT_FALSE(client_.resolve_writable_buffer_region(stale + 4));

    auto r_local = client_.resolve_writable_buffer_region(local + 8);
    ASSERT_TRUE(r_local.has_value());
    EXPECT_EQ(r_local->base, local);
    EXPECT_EQ(r_local->offset, 8u);
    EXPECT_FALSE(client_.resolve_writable_buffer_region(local + 32));

    // Mutating the registration table publishes a fresh immutable snapshot.
    RegisterRange(arena + 224, 16);
    auto snap3 = GetWritableSnapshot();
    EXPECT_NE(snap3.get(), snap1.get());
    EXPECT_EQ(snap3->registered_regions.size(), 4u);
}

}  // namespace mooncake
