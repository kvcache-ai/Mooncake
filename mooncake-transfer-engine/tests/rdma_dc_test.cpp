// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "transport/rdma_transport/rdma_dc_context.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <infiniband/verbs.h>
#ifdef USE_MLX5DV
#include <infiniband/mlx5dv.h>
#endif
#include <sys/mman.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common.h"
#include "config.h"
#include "rdma_test_peers.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_transport.h"

using namespace mooncake;

namespace {

class EnvVarScope {
   public:
    explicit EnvVarScope(const std::string &name) : name_(name) {
        if (const char *cur = std::getenv(name_.c_str())) {
            original_ = std::string(cur);
        }
    }

    ~EnvVarScope() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    void set(const std::string &value) {
        setenv(name_.c_str(), value.c_str(), 1);
    }

    void unset() { unsetenv(name_.c_str()); }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

class GlobalConfigGuard {
   public:
    GlobalConfigGuard() : saved_(globalConfig()) {}
    ~GlobalConfigGuard() { globalConfig() = saved_; }

   private:
    GlobalConfig saved_;
};

class InMemoryMetadataPlugin : public MetadataStoragePlugin {
   public:
    bool get(const std::string &key, Json::Value &value) override {
        ++get_calls_;
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }

    GetResult getWithStatus(const std::string &key,
                            Json::Value &value) override {
        ++get_calls_;
        auto it = store_.find(key);
        if (it == store_.end()) return GetResult::kNotFound;
        value = it->second;
        return GetResult::kFound;
    }

    bool set(const std::string &key, const Json::Value &value) override {
        store_[key] = value;
        last_key_ = key;
        last_value_ = value;
        return true;
    }

    bool remove(const std::string &key) override {
        store_.erase(key);
        return true;
    }

    const std::string &lastKey() const { return last_key_; }
    const Json::Value &lastValue() const { return last_value_; }
    int getCallCount() const { return get_calls_; }

   private:
    std::map<std::string, Json::Value> store_;
    std::string last_key_;
    Json::Value last_value_;
    int get_calls_{0};
};

class TestableTransferMetadata : public TransferMetadata {
   public:
    explicit TestableTransferMetadata(
        std::shared_ptr<MetadataStoragePlugin> plugin)
        : TransferMetadata(std::move(plugin)) {}
};

ibv_ah *fakeAhHandle(uintptr_t id) { return reinterpret_cast<ibv_ah *>(id); }

std::vector<std::string> discoverUsableDcDevices() {
    std::vector<std::string> result;
#ifndef USE_MLX5DV
    return result;
#else
    int num_devices = 0;
    ibv_device **dev_list = ibv_get_device_list(&num_devices);
    if (!dev_list || num_devices <= 0) {
        if (dev_list) ibv_free_device_list(dev_list);
        return result;
    }

    for (int i = 0; i < num_devices; ++i) {
        if (!mlx5dv_is_supported(dev_list[i])) continue;
        ibv_context *ctx = ibv_open_device(dev_list[i]);
        if (!ctx) continue;

        ibv_device_attr dev_attr = {};
        if (ibv_query_device(ctx, &dev_attr) == 0) {
            bool active_port = false;
            for (uint8_t p = 1; p <= dev_attr.phys_port_cnt; ++p) {
                ibv_port_attr port_attr = {};
                if (ibv_query_port(ctx, p, &port_attr) == 0 &&
                    port_attr.state == IBV_PORT_ACTIVE) {
                    active_port = true;
                    break;
                }
            }
            if (active_port) {
                ibv_pd *pd = ibv_alloc_pd(ctx);
                ibv_cq *cq = ibv_create_cq(ctx, 16, nullptr, nullptr, 0);
                ibv_srq_init_attr srq_attr = {};
                srq_attr.attr.max_wr = 1;
                srq_attr.attr.max_sge = 1;
                ibv_srq *srq = pd ? ibv_create_srq(pd, &srq_attr) : nullptr;
                if (pd && cq && srq) {
                    ibv_qp_init_attr_ex qp_attr = {};
                    qp_attr.qp_type = IBV_QPT_DRIVER;
                    qp_attr.pd = pd;
                    qp_attr.srq = srq;
                    qp_attr.send_cq = cq;
                    qp_attr.recv_cq = cq;
                    qp_attr.comp_mask = IBV_QP_INIT_ATTR_PD;

                    mlx5dv_qp_init_attr dv_attr = {};
                    dv_attr.comp_mask = MLX5DV_QP_INIT_ATTR_MASK_DC;
                    dv_attr.dc_init_attr.dc_type = MLX5DV_DCTYPE_DCT;
                    dv_attr.dc_init_attr.dct_access_key = 0x1122334455667788ULL;

                    ibv_qp *dct = mlx5dv_create_qp(ctx, &qp_attr, &dv_attr);
                    if (dct) {
                        result.emplace_back(ibv_get_device_name(dev_list[i]));
                        ibv_destroy_qp(dct);
                    }
                }
                if (srq) ibv_destroy_srq(srq);
                if (cq) ibv_destroy_cq(cq);
                if (pd) ibv_dealloc_pd(pd);
            }
        }
        ibv_close_device(ctx);
    }

    ibv_free_device_list(dev_list);
    return result;
#endif
}

std::string makeNicMatrixJson(const std::string &dev_name) {
    return "{\"cpu:0\": [[\"" + dev_name + "\"], []]}";
}

void waitTransferDone(TransferEngine &engine, BatchID batch_id,
                      std::chrono::seconds timeout = std::chrono::seconds(10)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    TransferStatus status;
    while (std::chrono::steady_clock::now() < deadline) {
        Status s = engine.getTransferStatus(batch_id, 0, status);
        ASSERT_TRUE(s.ok()) << s.ToString();
        if (status.s == TransferStatusEnum::COMPLETED) {
            const Status free_status = engine.freeBatchID(batch_id);
            ASSERT_TRUE(free_status.ok() ||
                        free_status.IsBatchCleanupDeferred())
                << free_status.ToString();
            return;
        }
        ASSERT_NE(status.s, TransferStatusEnum::FAILED);
        std::this_thread::yield();
    }
    FAIL() << "Timed out waiting for RDMA DC transfer completion";
}

class MappedBuffer {
   public:
    explicit MappedBuffer(size_t size) : size_(size) {
        ptr_ = mmap(nullptr, size_, PROT_READ | PROT_WRITE,
                    MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (ptr_ == MAP_FAILED) ptr_ = nullptr;
    }

    ~MappedBuffer() {
        if (ptr_) munmap(ptr_, size_);
    }

    void *data() const { return ptr_; }
    size_t size() const { return size_; }

   private:
    void *ptr_{nullptr};
    size_t size_{0};
};

}  // namespace

TEST(RdmaDcConfigTest, DefaultsAndValidParsing) {
    GlobalConfigGuard guard;
    EnvVarScope use_dc("MC_USE_RDMA_DC");
    EnvVarScope num_dci("MC_RDMA_DC_NUM_DCI");
    EnvVarScope dci_sel("MC_RDMA_DC_DCI_SELECTION");

    use_dc.unset();
    num_dci.unset();
    dci_sel.unset();

    GlobalConfig cfg;
    EXPECT_FALSE(cfg.use_rdma_dc);
    EXPECT_EQ(cfg.rdma_dc_num_dci, 4u);
    EXPECT_EQ(cfg.rdma_dc_dci_selection, RdmaDcDciSelection::PEER_HASH);

    loadGlobalConfig(cfg);
    EXPECT_FALSE(cfg.use_rdma_dc);
    EXPECT_EQ(cfg.rdma_dc_num_dci, 4u);

    use_dc.set("true");
    num_dci.set("16");
    dci_sel.set("round_robin");
    loadGlobalConfig(cfg);
    EXPECT_TRUE(cfg.use_rdma_dc);
    EXPECT_EQ(cfg.rdma_dc_num_dci, 16u);
    EXPECT_EQ(cfg.rdma_dc_dci_selection, RdmaDcDciSelection::ROUND_ROBIN);

    use_dc.set("0");
    num_dci.set("1");
    dci_sel.set("PEER_HASH");
    loadGlobalConfig(cfg);
    EXPECT_FALSE(cfg.use_rdma_dc);
    EXPECT_EQ(cfg.rdma_dc_num_dci, 1u);
    EXPECT_EQ(cfg.rdma_dc_dci_selection, RdmaDcDciSelection::PEER_HASH);

    num_dci.set("64");
    loadGlobalConfig(cfg);
    EXPECT_EQ(cfg.rdma_dc_num_dci, 64u);
}

TEST(RdmaDcConfigTest, InvalidEnvValuesAreIgnored) {
    EnvVarScope use_dc("MC_USE_RDMA_DC");
    EnvVarScope num_dci("MC_RDMA_DC_NUM_DCI");
    EnvVarScope dci_sel("MC_RDMA_DC_DCI_SELECTION");

    use_dc.set("maybe");
    num_dci.set("0");
    dci_sel.set("random");
    {
        GlobalConfig cfg;
        loadGlobalConfig(cfg);
        EXPECT_FALSE(cfg.use_rdma_dc);
        EXPECT_EQ(cfg.rdma_dc_num_dci, 4u);
        EXPECT_EQ(cfg.rdma_dc_dci_selection, RdmaDcDciSelection::PEER_HASH);
    }

    num_dci.set("65");
    {
        GlobalConfig cfg;
        loadGlobalConfig(cfg);
        EXPECT_EQ(cfg.rdma_dc_num_dci, 4u);
    }

    num_dci.set("8abc");
    {
        GlobalConfig cfg;
        loadGlobalConfig(cfg);
        EXPECT_EQ(cfg.rdma_dc_num_dci, 4u);
    }
}

TEST(RdmaDcMetadataTest, SingleAndMultiProtocolCompatibilityAndRoundTrip) {
    auto plugin = std::make_shared<InMemoryMetadataPlugin>();

    // Case 1: Legacy DeviceDesc (dct_num == 0) omits DCT fields in JSON and
    // decodes back with dct_num == 0, dc_key == 0.
    {
        TransferMetadata::SegmentDesc rc_desc;
        rc_desc.name = "rc_node:1234";
        rc_desc.protocol = "rdma";
        TransferMetadata::DeviceDesc rc_dev;
        rc_dev.name = "mlx5_0";
        rc_dev.lid = 1;
        rc_dev.gid = "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:01";
        rc_desc.devices.push_back(rc_dev);

        TestableTransferMetadata writer(plugin);
        ASSERT_EQ(writer.addLocalSegment(
                      LOCAL_SEGMENT_ID, rc_desc.name,
                      std::make_shared<TransferMetadata::SegmentDesc>(rc_desc)),
                  0);
        ASSERT_EQ(writer.updateLocalSegmentDesc(LOCAL_SEGMENT_ID), 0);

        const Json::Value &rc_json = plugin->lastValue();
        ASSERT_TRUE(rc_json["devices"].isArray());
        ASSERT_EQ(rc_json["devices"].size(), 1u);
        EXPECT_FALSE(rc_json["devices"][0].isMember("dct_num"));
        EXPECT_FALSE(rc_json["devices"][0].isMember("dc_key"));

        TestableTransferMetadata reader(plugin);
        auto decoded_rc = reader.getSegmentDescByName(rc_desc.name, true);
        ASSERT_NE(decoded_rc, nullptr);
        ASSERT_EQ(decoded_rc->devices.size(), 1u);
        EXPECT_EQ(decoded_rc->devices[0].dct_num, 0u);
        EXPECT_EQ(decoded_rc->devices[0].dc_key, 0ULL);
    }

    // Case 2: DC single-protocol round-trip preserves dct_num and 64-bit
    // dc_key.
    {
        TransferMetadata::SegmentDesc dc_desc;
        dc_desc.name = "dc_node:1235";
        dc_desc.protocol = "rdma";
        TransferMetadata::DeviceDesc dc_dev;
        dc_dev.name = "mlx5_0";
        dc_dev.lid = 1;
        dc_dev.gid = "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:01";
        dc_dev.dct_num = 0x1a2b3u;
        dc_dev.dc_key = 0x9988776655443322ULL;
        dc_desc.devices.push_back(dc_dev);

        TestableTransferMetadata writer(plugin);
        ASSERT_EQ(writer.addLocalSegment(
                      LOCAL_SEGMENT_ID, dc_desc.name,
                      std::make_shared<TransferMetadata::SegmentDesc>(dc_desc)),
                  0);
        ASSERT_EQ(writer.updateLocalSegmentDesc(LOCAL_SEGMENT_ID), 0);

        const Json::Value &dc_json = plugin->lastValue();
        ASSERT_TRUE(dc_json["devices"].isArray());
        EXPECT_EQ(dc_json["devices"][0]["dct_num"].asUInt(), 0x1a2b3u);
        EXPECT_EQ(dc_json["devices"][0]["dc_key"].asUInt64(),
                  0x9988776655443322ULL);

        TestableTransferMetadata reader(plugin);
        auto decoded_dc = reader.getSegmentDescByName(dc_desc.name, true);
        ASSERT_NE(decoded_dc, nullptr);
        ASSERT_EQ(decoded_dc->devices.size(), 1u);
        EXPECT_EQ(decoded_dc->devices[0], dc_desc.devices[0]);
    }

#ifdef ENABLE_MULTI_PROTOCOL
    // Case 3: Multi-protocol segment ("rdma,tcp") preserves DCT fields as well.
    {
        TransferMetadata::SegmentDesc mp_desc;
        mp_desc.name = "mp_dc_node:1236";
        mp_desc.protocol = "rdma,tcp";
        TransferMetadata::DeviceDesc mp_dev;
        mp_dev.name = "mlx5_0";
        mp_dev.lid = 2;
        mp_dev.gid = "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:02";
        mp_dev.dct_num = 777u;
        mp_dev.dc_key = 0xdeadbeef01020304ULL;
        mp_desc.devices.push_back(mp_dev);

        TestableTransferMetadata writer(plugin);
        ASSERT_EQ(writer.addLocalSegment(
                      LOCAL_SEGMENT_ID, mp_desc.name,
                      std::make_shared<TransferMetadata::SegmentDesc>(mp_desc)),
                  0);
        ASSERT_EQ(writer.updateLocalSegmentDesc(LOCAL_SEGMENT_ID), 0);

        const Json::Value &mp_json = plugin->lastValue();
        ASSERT_TRUE(mp_json["devices"].isArray());
        EXPECT_EQ(mp_json["devices"][0]["dct_num"].asUInt(), 777u);
        EXPECT_EQ(mp_json["devices"][0]["dc_key"].asUInt64(),
                  0xdeadbeef01020304ULL);

        TestableTransferMetadata reader(plugin);
        auto decoded_mp = reader.getSegmentDescByName(mp_desc.name, true);
        ASSERT_NE(decoded_mp, nullptr);
        ASSERT_EQ(decoded_mp->devices.size(), 1u);
        EXPECT_EQ(decoded_mp->devices[0].dct_num, 777u);
        EXPECT_EQ(decoded_mp->devices[0].dc_key, 0xdeadbeef01020304ULL);
    }
#endif
}

TEST(RdmaDcUnitTest, GidStringParser) {
    ibv_gid gid = {};
    EXPECT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:01:02:03", gid),
              0);
    EXPECT_EQ(gid.raw[10], 0xff);
    EXPECT_EQ(gid.raw[11], 0xff);
    EXPECT_EQ(gid.raw[12], 0x0a);
    EXPECT_EQ(gid.raw[13], 0x01);
    EXPECT_EQ(gid.raw[14], 0x02);
    EXPECT_EQ(gid.raw[15], 0x03);

    EXPECT_EQ(parseRdmaGidString("", gid), ERR_INVALID_ARGUMENT);
    EXPECT_EQ(parseRdmaGidString("00:00:00", gid), ERR_INVALID_ARGUMENT);
    EXPECT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:01:02:1ff", gid),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:01:02:03:04", gid),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:zz:ff:0a:01:02:03", gid),
              ERR_INVALID_ARGUMENT);
}

TEST(RdmaDcUnitTest, GenerateRandomDcKeyIsNonZeroAndVaries) {
    const uint64_t first = generateRandomDcKey();
    EXPECT_NE(first, 0u);
    bool any_different = false;
    for (int i = 0; i < 15; ++i) {
        const uint64_t next = generateRandomDcKey();
        EXPECT_NE(next, 0u);
        if (next != first) any_different = true;
    }
    EXPECT_TRUE(any_different);
}

TEST(RdmaDcUnitTest, SelectDciIndexModes) {
    uint64_t rr = 0;
    const size_t h1 =
        selectDciIndex(RdmaDcDciSelection::PEER_HASH, "hostA@mlx5_0", 4, rr);
    const size_t h2 =
        selectDciIndex(RdmaDcDciSelection::PEER_HASH, "hostA@mlx5_0", 4, rr);
    EXPECT_EQ(h1, h2);
    EXPECT_LT(h1, 4u);
    EXPECT_EQ(rr, 0u);

    std::vector<size_t> seq;
    for (int i = 0; i < 6; ++i) {
        seq.push_back(selectDciIndex(RdmaDcDciSelection::ROUND_ROBIN,
                                     "hostB@mlx5_0", 4, rr));
    }
    EXPECT_EQ(seq, (std::vector<size_t>{0, 1, 2, 3, 0, 1}));

    EXPECT_EQ(selectDciIndex(RdmaDcDciSelection::ROUND_ROBIN, "x", 0, rr), 0u);
}

TEST(RdmaDcUnitTest, PeerCacheDeferredAhDestructionAndGenerationInvalidation) {
    uintptr_t next_id = 100;
    std::vector<uintptr_t> created_ids;
    std::vector<uintptr_t> destroyed_ids;

    DcPeerCache cache(
        [&](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
            uintptr_t id = next_id++;
            created_ids.push_back(id);
            return fakeAhHandle(id);
        },
        [&](ibv_ah *ah) -> int {
            destroyed_ids.push_back(reinterpret_cast<uintptr_t>(ah));
            return 0;
        });

    ibv_gid peer_gid = {};
    ASSERT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:01", peer_gid),
              0);

    DcPeerKey k1{1, "gid1", 1001, 0x1111, 3};
    auto *t1 = cache.getOrResolve("host1@mlx5_0", k1, peer_gid);
    ASSERT_NE(t1, nullptr);
    EXPECT_EQ(created_ids.size(), 1u);
    EXPECT_EQ(cache.activeCount(), 1u);

    // Cache hit with identical key must reuse the same AH.
    auto *t1_again = cache.getOrResolve("host1@mlx5_0", k1, peer_gid);
    EXPECT_EQ(t1_again, t1);
    EXPECT_EQ(created_ids.size(), 1u);

    // Supersede while inflight == 2 -> old AH must NOT be destroyed yet.
    cache.onPost(t1);
    cache.onPost(t1);
    DcPeerKey k2{1, "gid1", 1002, 0x1111, 3};
    auto *t2 = cache.getOrResolve("host1@mlx5_0", k2, peer_gid);
    ASSERT_NE(t2, nullptr);
    EXPECT_NE(t2, t1);
    EXPECT_EQ(created_ids.size(), 2u);
    EXPECT_TRUE(destroyed_ids.empty());
    EXPECT_EQ(cache.retiredCount(), 1u);

    // First completion leaves inflight == 1 -> still alive.
    cache.onComplete(t1);
    EXPECT_TRUE(destroyed_ids.empty());
    EXPECT_EQ(cache.retiredCount(), 1u);

    // Second completion drops inflight to 0 -> retired AH destroyed.
    cache.onComplete(t1);
    ASSERT_EQ(destroyed_ids.size(), 1u);
    EXPECT_EQ(destroyed_ids[0], created_ids[0]);
    EXPECT_EQ(cache.retiredCount(), 0u);

    // Metadata change while inflight == 0 destroys immediately.
    DcPeerKey k3{1, "gid1", 1003, 0x2222, 3};
    auto *t3 = cache.getOrResolve("host1@mlx5_0", k3, peer_gid);
    ASSERT_NE(t3, nullptr);
    ASSERT_EQ(destroyed_ids.size(), 2u);
    EXPECT_EQ(destroyed_ids[1], created_ids[1]);

    // Generation bump retires active entries and defers if inflight > 0.
    cache.onPost(t3);
    cache.syncGeneration(1);
    EXPECT_EQ(cache.observedGeneration(), 1u);
    EXPECT_EQ(cache.activeCount(), 0u);
    EXPECT_EQ(cache.retiredCount(), 1u);
    EXPECT_EQ(destroyed_ids.size(), 2u);

    cache.onComplete(t3);
    ASSERT_EQ(destroyed_ids.size(), 3u);
    EXPECT_EQ(destroyed_ids[2], created_ids[2]);
    EXPECT_EQ(cache.retiredCount(), 0u);
}

TEST(RdmaDcUnitTest, DciRecoveryTableTransitions) {
    DciRecoveryTable table(2, 2);
    EXPECT_TRUE(table.isHealthy(0, 0));
    EXPECT_FALSE(table.hasPendingRecovery(0));

    // Request drain on (worker=0, dci=1). Repeated requests return false.
    EXPECT_TRUE(table.requestDrain(0, 1));
    EXPECT_FALSE(table.requestDrain(0, 1));
    EXPECT_EQ(table.state(0, 1), DciState::NEEDS_DRAIN);
    EXPECT_FALSE(table.isHealthy(0, 1));
    EXPECT_TRUE(table.hasPendingRecovery(0));
    EXPECT_FALSE(table.hasPendingRecovery(1));

    std::vector<int> depths = {2, 2};
    int move_err_calls = 0;
    int reset_calls = 0;
    bool fail_next_reset = false;

    auto get_depth = [&](size_t d) { return depths[d]; };
    auto move_err = [&](size_t d) -> int {
        EXPECT_EQ(d, 1u);
        ++move_err_calls;
        return 0;
    };
    auto reset_rts = [&](size_t d) -> int {
        EXPECT_EQ(d, 1u);
        ++reset_calls;
        return fail_next_reset ? ERR_ENDPOINT : 0;
    };

    // With wr_depth > 0: NEEDS_DRAIN -> move_to_err -> DRAINING.
    EXPECT_EQ(
        table.processWorker(0, 1'000'000ULL, get_depth, move_err, reset_rts),
        0);
    EXPECT_EQ(move_err_calls, 1);
    EXPECT_EQ(reset_calls, 0);
    EXPECT_EQ(table.state(0, 1), DciState::DRAINING);

    // Partial drain: wr_depth == 1 -> stays DRAINING.
    depths[1] = 1;
    EXPECT_EQ(
        table.processWorker(0, 2'000'000ULL, get_depth, move_err, reset_rts),
        0);
    EXPECT_EQ(reset_calls, 0);
    EXPECT_EQ(table.state(0, 1), DciState::DRAINING);

    // Complete drain while reset fails -> returns error and enters BACKOFF.
    depths[1] = 0;
    fail_next_reset = true;
    EXPECT_NE(
        table.processWorker(0, 3'000'000ULL, get_depth, move_err, reset_rts),
        0);
    EXPECT_EQ(reset_calls, 1);
    EXPECT_EQ(table.state(0, 1), DciState::BACKOFF);
    EXPECT_TRUE(table.hasPendingRecovery(0));

    // Before backoff deadline, retry is skipped; after deadline with reset
    // succeeding -> RECOVERING -> HEALTHY.
    fail_next_reset = false;
    EXPECT_EQ(
        table.processWorker(0, 3'000'000ULL + kDefaultDciInitialBackoffNs - 1,
                            get_depth, move_err, reset_rts),
        0);
    EXPECT_EQ(reset_calls, 1);
    EXPECT_EQ(table.state(0, 1), DciState::BACKOFF);

    EXPECT_EQ(table.processWorker(0, 3'000'000ULL + kDefaultDciInitialBackoffNs,
                                  get_depth, move_err, reset_rts),
              0);
    EXPECT_EQ(reset_calls, 2);
    EXPECT_EQ(table.state(0, 1), DciState::HEALTHY);
    EXPECT_FALSE(table.hasPendingRecovery(0));

    // requestDrainAll marks every slot across all workers.
    table.requestDrainAll();
    EXPECT_EQ(table.state(0, 0), DciState::NEEDS_DRAIN);
    EXPECT_EQ(table.state(1, 0), DciState::NEEDS_DRAIN);
    EXPECT_EQ(table.state(1, 1), DciState::NEEDS_DRAIN);
}

TEST(RdmaDcUnitTest, DciRecoveryTableBackoffAndQuarantine) {
    DciRecoveryTable table(1, 2, /*max_attempts=*/3, /*initial_backoff_ns=*/100,
                           /*max_backoff_ns=*/250);

    std::vector<int> depths = {0, 0};
    std::vector<int> reset_counts = {0, 0};
    std::vector<bool> fail_slot = {false, true};

    auto get_depth = [&](size_t d) { return depths[d]; };
    auto move_err = [&](size_t) -> int { return 0; };
    auto reset_rts = [&](size_t d) -> int {
        ++reset_counts[d];
        return fail_slot[d] ? ERR_ENDPOINT : 0;
    };

    ASSERT_TRUE(table.requestDrain(0, 1));
    EXPECT_TRUE(table.isHealthy(0, 0));
    EXPECT_FALSE(table.isHealthy(0, 1));

    // Attempt 1 fails at t=1000 -> BACKOFF until t=1100 (100ns).
    EXPECT_NE(table.processWorker(0, 1000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[1], 1);
    EXPECT_EQ(table.state(0, 1), DciState::BACKOFF);
    EXPECT_TRUE(table.hasPendingRecovery(0));

    // Sibling DCI 0 remains healthy throughout and no retry runs before t=1100.
    EXPECT_EQ(table.processWorker(0, 1050, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(table.processWorker(0, 1099, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[1], 1);
    EXPECT_TRUE(table.isHealthy(0, 0));

    // Attempt 2 fails at t=1100 -> exponential backoff 200ns until t=1300.
    EXPECT_NE(table.processWorker(0, 1100, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[1], 2);
    EXPECT_EQ(table.state(0, 1), DciState::BACKOFF);

    EXPECT_EQ(table.processWorker(0, 1299, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[1], 2);

    // Attempt 3 fails at t=1300 -> reaches max_attempts=3 -> QUARANTINED.
    EXPECT_NE(table.processWorker(0, 1300, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[1], 3);
    EXPECT_EQ(table.state(0, 1), DciState::QUARANTINED);
    EXPECT_TRUE(table.isQuarantined(0, 1));
    EXPECT_FALSE(table.hasPendingRecovery(0));

    // Subsequent ticks and requestDrain() never touch a quarantined DCI again.
    EXPECT_FALSE(table.requestDrain(0, 1));
    EXPECT_EQ(table.processWorker(0, 100000, get_depth, move_err, reset_rts),
              0);
    EXPECT_EQ(reset_counts[1], 3);
    EXPECT_TRUE(table.isHealthy(0, 0));

    // A transient failure on sibling DCI 0 backs off once, then recovers and
    // clears its consecutive-failure counter so a later failure restarts
    // cleanly.
    ASSERT_TRUE(table.requestDrain(0, 0));
    fail_slot[0] = true;
    EXPECT_NE(table.processWorker(0, 2000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(table.state(0, 0), DciState::BACKOFF);
    fail_slot[0] = false;
    EXPECT_EQ(table.processWorker(0, 2100, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(table.state(0, 0), DciState::HEALTHY);
    EXPECT_TRUE(table.isQuarantined(0, 1));

    // Triggering another failure on DCI 0 waits the initial 100ns (not 200ns).
    ASSERT_TRUE(table.requestDrain(0, 0));
    fail_slot[0] = true;
    EXPECT_NE(table.processWorker(0, 3000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[0], 3);
    fail_slot[0] = false;
    EXPECT_EQ(table.processWorker(0, 3099, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[0], 3);
    EXPECT_EQ(table.processWorker(0, 3100, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_counts[0], 4);
    EXPECT_EQ(table.state(0, 0), DciState::HEALTHY);
}

TEST(RdmaDcUnitTest, DciRecoveryTableDrainTransitionFailureBacksOff) {
    DciRecoveryTable table(1, 1, /*max_attempts=*/3, /*initial_backoff_ns=*/100,
                           /*max_backoff_ns=*/250);

    std::vector<int> depths = {1};
    int move_err_calls = 0;
    int reset_calls = 0;
    int move_err_rc = ERR_ENDPOINT;

    auto get_depth = [&](size_t d) { return depths[d]; };
    auto move_err = [&](size_t) -> int {
        ++move_err_calls;
        return move_err_rc;
    };
    auto reset_rts = [&](size_t) -> int {
        ++reset_calls;
        return 0;
    };

    ASSERT_TRUE(table.requestDrain(0, 0));
    EXPECT_EQ(table.state(0, 0), DciState::NEEDS_DRAIN);

    // Transition to ERR fails: the slot must back off instead of entering
    // DRAINING, and report the failure.
    EXPECT_NE(table.processWorker(0, 1000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(move_err_calls, 1);
    EXPECT_EQ(reset_calls, 0);
    EXPECT_EQ(table.state(0, 0), DciState::BACKOFF);
    EXPECT_TRUE(table.hasPendingRecovery(0));

    // Retry waits for the backoff deadline.
    EXPECT_EQ(table.processWorker(0, 1050, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(move_err_calls, 1);
    EXPECT_EQ(table.state(0, 0), DciState::BACKOFF);

    // Second failure doubles the backoff.
    EXPECT_NE(table.processWorker(0, 1100, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(move_err_calls, 2);
    EXPECT_EQ(table.processWorker(0, 1299, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(move_err_calls, 2);

    // Third failure exhausts the bounded attempts and quarantines the slot.
    EXPECT_NE(table.processWorker(0, 1300, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(move_err_calls, 3);
    EXPECT_EQ(table.state(0, 0), DciState::QUARANTINED);
    EXPECT_TRUE(table.isQuarantined(0, 0));
    EXPECT_FALSE(table.hasPendingRecovery(0));
    // Quarantining with outstanding work makes one best-effort reset attempt
    // so the QP flushes those WRs instead of stranding them.
    EXPECT_EQ(reset_calls, 1);

    // Quarantined slots are never touched again.
    EXPECT_EQ(table.processWorker(0, 100000, get_depth, move_err, reset_rts),
              0);
    EXPECT_EQ(move_err_calls, 3);
    EXPECT_EQ(reset_calls, 1);

    // A successful transition still follows the normal DRAINING path.
    DciRecoveryTable table2(1, 1, /*max_attempts=*/3,
                            /*initial_backoff_ns=*/100,
                            /*max_backoff_ns=*/250);
    ASSERT_TRUE(table2.requestDrain(0, 0));
    move_err_rc = 0;
    EXPECT_EQ(table2.processWorker(0, 1000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(table2.state(0, 0), DciState::DRAINING);
    depths[0] = 0;
    EXPECT_EQ(table2.processWorker(0, 2000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_calls, 2);
    EXPECT_EQ(table2.state(0, 0), DciState::HEALTHY);
}

TEST(RdmaDcUnitTest, DciRecoveryTableDrainDuringRecoveryIsNotLost) {
    DciRecoveryTable table(1, 1);

    std::vector<int> depths = {0};
    int reset_calls = 0;
    bool drain_during_reset = true;

    auto get_depth = [&](size_t d) { return depths[d]; };
    auto move_err = [&](size_t) -> int { return 0; };
    auto reset_rts = [&](size_t) -> int {
        ++reset_calls;
        if (drain_during_reset) {
            // A QP_FATAL arrives while the slot is in RECOVERING; the drain
            // must be recorded instead of being dropped by the CAS.
            EXPECT_TRUE(table.requestDrain(0, 0));
            EXPECT_EQ(table.state(0, 0), DciState::NEEDS_DRAIN);
        }
        return 0;
    };

    ASSERT_TRUE(table.requestDrain(0, 0));
    EXPECT_EQ(table.processWorker(0, 1000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_calls, 1);
    // The following successful reset must not publish HEALTHY over the
    // re-armed drain.
    EXPECT_EQ(table.state(0, 0), DciState::NEEDS_DRAIN);
    EXPECT_TRUE(table.hasPendingRecovery(0));

    // The next pass drains and resets the slot into HEALTHY.
    drain_during_reset = false;
    EXPECT_EQ(table.processWorker(0, 2000, get_depth, move_err, reset_rts), 0);
    EXPECT_EQ(reset_calls, 2);
    EXPECT_EQ(table.state(0, 0), DciState::HEALTHY);
    EXPECT_FALSE(table.hasPendingRecovery(0));
}

TEST(RdmaDcUnitTest, PeerCacheFastPathFindActiveAndTargetIdCheck) {
    uintptr_t next_id = 200;
    std::vector<uintptr_t> created_ids;
    std::vector<uintptr_t> destroyed_ids;

    DcPeerCache cache(
        [&](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
            uintptr_t id = next_id++;
            created_ids.push_back(id);
            return fakeAhHandle(id);
        },
        [&](ibv_ah *ah) -> int {
            destroyed_ids.push_back(reinterpret_cast<uintptr_t>(ah));
            return 0;
        });

    ibv_gid peer_gid = {};
    ASSERT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:02", peer_gid),
              0);

    EXPECT_EQ(cache.findActive("host1@mlx5_0", 1), nullptr);

    DcPeerKey k1{1, "gid1", 2001, 0x1111, 3};
    DcPeerTarget *t1 =
        cache.getOrResolve("host1@mlx5_0", k1, peer_gid, nullptr, 1);
    ASSERT_NE(t1, nullptr);
    EXPECT_TRUE(t1->has_target_id);
    EXPECT_EQ(t1->target_id, 1u);
    EXPECT_EQ(cache.findActive("host1@mlx5_0", 1), t1);
    EXPECT_EQ(cache.findActive("host1@mlx5_0", 2), nullptr);
    EXPECT_EQ(cache.findActive("host2@mlx5_0", 1), nullptr);

    // Same key under a different target_id updates target_id without AH
    // rebuild.
    DcPeerTarget *t1_rebound =
        cache.getOrResolve("host1@mlx5_0", k1, peer_gid, nullptr, 2);
    EXPECT_EQ(t1_rebound, t1);
    EXPECT_EQ(created_ids.size(), 1u);
    EXPECT_EQ(cache.findActive("host1@mlx5_0", 2), t1);
    EXPECT_EQ(cache.findActive("host1@mlx5_0", 1), nullptr);

    // invalidatePeer removes from fast path.
    cache.invalidatePeer("host1@mlx5_0");
    EXPECT_EQ(cache.findActive("host1@mlx5_0", 2), nullptr);
    EXPECT_EQ(destroyed_ids.size(), 1u);

    // Default target_id (0 == LOCAL_SEGMENT_ID) matches LOCAL_SEGMENT_ID only.
    DcPeerTarget *t_local = cache.getOrResolve("local@mlx5_0", k1, peer_gid);
    ASSERT_NE(t_local, nullptr);
    EXPECT_EQ(cache.findActive("local@mlx5_0", LOCAL_SEGMENT_ID), t_local);
    EXPECT_EQ(cache.findActive("local@mlx5_0", 99), nullptr);

    // invalidateAll clears active fast-path entries.
    cache.invalidateAll(1);
    EXPECT_EQ(cache.findActive("local@mlx5_0", LOCAL_SEGMENT_ID), nullptr);
}

TEST(RdmaDcUnitTest, PlanDciBatchStripingModes) {
    DciBatchAssignment out[kMaxDciPerWorker];
    const std::vector<std::pair<size_t, int>> avail4 = {
        {1, 16}, {2, 16}, {3, 16}, {0, 16}};

    EXPECT_EQ(planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, nullptr, 4,
                                   8, 64, out, kMaxDciPerWorker),
              0u);
    EXPECT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(), 0,
                             8, 64, out, kMaxDciPerWorker),
        0u);
    EXPECT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(),
                             avail4.size(), 0, 64, out, kMaxDciPerWorker),
        0u);
    EXPECT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(),
                             avail4.size(), 8, 0, out, kMaxDciPerWorker),
        0u);
    EXPECT_EQ(planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN,
                                   avail4.data(), avail4.size(), 8, 64, out, 0),
              0u);

    // PEER_HASH preserves single-DCI affinity on available_dcis[0].
    const std::vector<std::pair<size_t, int>> avail_hash = {
        {2, 8}, {3, 8}, {0, 8}, {1, 8}};
    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::PEER_HASH, avail_hash.data(),
                             avail_hash.size(), 64, 100, out, kMaxDciPerWorker),
        1u);
    EXPECT_EQ(out[0].dci_index, 2u);
    EXPECT_EQ(out[0].start, 0u);
    EXPECT_EQ(out[0].count, 8u);

    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::PEER_HASH, avail_hash.data(),
                             avail_hash.size(), 64, 3, out, kMaxDciPerWorker),
        1u);
    EXPECT_EQ(out[0].dci_index, 2u);
    EXPECT_EQ(out[0].start, 0u);
    EXPECT_EQ(out[0].count, 3u);

    // ROUND_ROBIN stripes evenly across all available DCIs.
    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(),
                             avail4.size(), 10, 64, out, kMaxDciPerWorker),
        4u);
    EXPECT_EQ(out[0].dci_index, 1u);
    EXPECT_EQ(out[0].start, 0u);
    EXPECT_EQ(out[0].count, 3u);
    EXPECT_EQ(out[1].dci_index, 2u);
    EXPECT_EQ(out[1].start, 3u);
    EXPECT_EQ(out[1].count, 3u);
    EXPECT_EQ(out[2].dci_index, 3u);
    EXPECT_EQ(out[2].start, 6u);
    EXPECT_EQ(out[2].count, 2u);
    EXPECT_EQ(out[3].dci_index, 0u);
    EXPECT_EQ(out[3].start, 8u);
    EXPECT_EQ(out[3].count, 2u);

    // Small batch smaller than number of DCIs uses one WR per DCI.
    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(),
                             avail4.size(), 2, 64, out, kMaxDciPerWorker),
        2u);
    EXPECT_EQ(out[0].dci_index, 1u);
    EXPECT_EQ(out[0].start, 0u);
    EXPECT_EQ(out[0].count, 1u);
    EXPECT_EQ(out[1].dci_index, 2u);
    EXPECT_EQ(out[1].start, 1u);
    EXPECT_EQ(out[1].count, 1u);

    // Uneven headroom redistributes remaining slices to unconstrained DCIs.
    const std::vector<std::pair<size_t, int>> avail_uneven = {
        {0, 1}, {1, 16}, {2, 16}, {3, 16}};
    ASSERT_EQ(planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN,
                                   avail_uneven.data(), avail_uneven.size(), 10,
                                   64, out, kMaxDciPerWorker),
              4u);
    EXPECT_EQ(out[0].dci_index, 0u);
    EXPECT_EQ(out[0].start, 0u);
    EXPECT_EQ(out[0].count, 1u);
    EXPECT_EQ(out[1].dci_index, 1u);
    EXPECT_EQ(out[1].start, 1u);
    EXPECT_EQ(out[1].count, 3u);
    EXPECT_EQ(out[2].dci_index, 2u);
    EXPECT_EQ(out[2].start, 4u);
    EXPECT_EQ(out[2].count, 3u);
    EXPECT_EQ(out[3].dci_index, 3u);
    EXPECT_EQ(out[3].start, 7u);
    EXPECT_EQ(out[3].count, 3u);

    // Respects cq_remaining and aggregate wr_avail caps and max_out limit.
    const std::vector<std::pair<size_t, int>> avail2 = {{0, 16}, {1, 16}};
    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail2.data(),
                             avail2.size(), 16, 5, out, kMaxDciPerWorker),
        2u);
    EXPECT_EQ(out[0].count, 3u);
    EXPECT_EQ(out[1].start, 3u);
    EXPECT_EQ(out[1].count, 2u);

    const std::vector<std::pair<size_t, int>> avail_tight = {{0, 2}, {1, 2}};
    ASSERT_EQ(planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN,
                                   avail_tight.data(), avail_tight.size(), 10,
                                   64, out, kMaxDciPerWorker),
              2u);
    EXPECT_EQ(out[0].count, 2u);
    EXPECT_EQ(out[1].start, 2u);
    EXPECT_EQ(out[1].count, 2u);

    ASSERT_EQ(
        planDciBatchStriping(RdmaDcDciSelection::ROUND_ROBIN, avail4.data(),
                             avail4.size(), 10, 64, out, 2),
        2u);
    EXPECT_EQ(out[0].dci_index, 1u);
    EXPECT_EQ(out[0].count, 5u);
    EXPECT_EQ(out[1].dci_index, 2u);
    EXPECT_EQ(out[1].start, 5u);
    EXPECT_EQ(out[1].count, 5u);
}

TEST(RdmaDcUnitTest, PeerCacheBoundedEvictionDefersInflightAh) {
    uintptr_t next_id = 300;
    std::vector<uintptr_t> created_ids;
    std::vector<uintptr_t> destroyed_ids;

    DcPeerCache cache(
        [&](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
            uintptr_t id = next_id++;
            created_ids.push_back(id);
            return fakeAhHandle(id);
        },
        [&](ibv_ah *ah) -> int {
            destroyed_ids.push_back(reinterpret_cast<uintptr_t>(ah));
            return 0;
        },
        /*max_entries=*/2);
    EXPECT_EQ(cache.maxEntries(), 2u);

    ibv_gid peer_gid = {};
    ASSERT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:03", peer_gid),
              0);

    const DcPeerKey kA{1, "gidA", 3001, 0x1111, 3};
    const DcPeerKey kB{1, "gidB", 3002, 0x2222, 3};
    const DcPeerKey kC{1, "gidC", 3003, 0x3333, 3};
    const DcPeerKey kD{1, "gidD", 3004, 0x4444, 3};

    auto *tA = cache.getOrResolve("peerA@mlx5_0", kA, peer_gid, nullptr, 1);
    auto *tB = cache.getOrResolve("peerB@mlx5_0", kB, peer_gid, nullptr, 2);
    ASSERT_NE(tA, nullptr);
    ASSERT_NE(tB, nullptr);
    EXPECT_EQ(cache.activeCount(), 2u);

    // Touch peerA via hot-path lookup so SIEVE preserves it over unvisited
    // peerB, and mark peerB inflight so eviction defers AH destruction.
    EXPECT_EQ(cache.findActive("peerA@mlx5_0", 1), tA);
    cache.onPost(tB);

    auto *tC = cache.getOrResolve("peerC@mlx5_0", kC, peer_gid, nullptr, 3);
    ASSERT_NE(tC, nullptr);
    EXPECT_EQ(cache.activeCount(), 2u);
    EXPECT_EQ(cache.retiredCount(), 1u);
    EXPECT_TRUE(destroyed_ids.empty());
    EXPECT_EQ(cache.findActive("peerB@mlx5_0", 2), nullptr);
    EXPECT_EQ(cache.findActive("peerC@mlx5_0", 3), tC);

    // peerA had its visited bit cleared during the previous sweep, while peerC
    // was touched above, so inserting peerD evicts and destroys peerA
    // immediately (inflight == 0).
    auto *tD = cache.getOrResolve("peerD@mlx5_0", kD, peer_gid, nullptr, 4);
    ASSERT_NE(tD, nullptr);
    EXPECT_EQ(cache.activeCount(), 2u);
    EXPECT_EQ(cache.findActive("peerA@mlx5_0", 1), nullptr);
    EXPECT_EQ(cache.findActive("peerC@mlx5_0", 3), tC);
    EXPECT_EQ(cache.findActive("peerD@mlx5_0", 4), tD);
    ASSERT_EQ(destroyed_ids.size(), 1u);
    EXPECT_EQ(destroyed_ids[0], created_ids[0]);

    // Completing the last inflight WR on retired peerB destroys its AH.
    cache.onComplete(tB);
    EXPECT_EQ(cache.retiredCount(), 0u);
    ASSERT_EQ(destroyed_ids.size(), 2u);
    EXPECT_EQ(destroyed_ids[1], created_ids[1]);
}

TEST(RdmaDcUnitTest, PeerCacheRetiredRemovalUpdatesSwapIndex) {
    uintptr_t next_id = 500;
    std::vector<uintptr_t> created_ids;
    std::vector<uintptr_t> destroyed_ids;

    DcPeerCache cache(
        [&](const DcPeerKey &, const ibv_gid &) -> ibv_ah * {
            uintptr_t id = next_id++;
            created_ids.push_back(id);
            return fakeAhHandle(id);
        },
        [&](ibv_ah *ah) -> int {
            destroyed_ids.push_back(reinterpret_cast<uintptr_t>(ah));
            return 0;
        });

    ibv_gid peer_gid = {};
    ASSERT_EQ(parseRdmaGidString(
                  "00:00:00:00:00:00:00:00:00:00:ff:ff:0a:00:00:04", peer_gid),
              0);

    const DcPeerKey kA{1, "gidA", 5001, 0x1111, 3};
    const DcPeerKey kB{1, "gidB", 5002, 0x2222, 3};
    const DcPeerKey kC{1, "gidC", 5003, 0x3333, 3};
    auto *tA = cache.getOrResolve("peerA@mlx5_0", kA, peer_gid);
    auto *tB = cache.getOrResolve("peerB@mlx5_0", kB, peer_gid);
    auto *tC = cache.getOrResolve("peerC@mlx5_0", kC, peer_gid);
    ASSERT_NE(tA, nullptr);
    ASSERT_NE(tB, nullptr);
    ASSERT_NE(tC, nullptr);
    cache.onPost(tA);
    cache.onPost(tB);
    cache.onPost(tC);

    // Retire all three while they still have an outstanding WR.
    cache.syncGeneration(5);
    ASSERT_EQ(cache.retiredCount(), 3u);
    EXPECT_TRUE(destroyed_ids.empty());

    DcPeerTarget *first = nullptr;
    std::vector<DcPeerTarget *> remaining;
    for (auto *t : {tA, tB, tC}) {
        if (t->retired_index == 0) {
            first = t;
        } else {
            remaining.push_back(t);
        }
    }
    ASSERT_NE(first, nullptr);

    // Completing the entry at index 0 swaps in the last retired entry; the
    // swapped entry's stored index must be updated so its later completion
    // still finds it.
    cache.onComplete(first);
    ASSERT_EQ(destroyed_ids.size(), 1u);
    EXPECT_EQ(cache.retiredCount(), 2u);

    for (auto *t : remaining) {
        cache.onComplete(t);
    }
    EXPECT_EQ(cache.retiredCount(), 0u);
    ASSERT_EQ(destroyed_ids.size(), 3u);
    std::vector<uintptr_t> sorted_destroyed = destroyed_ids;
    std::sort(sorted_destroyed.begin(), sorted_destroyed.end());
    EXPECT_EQ(sorted_destroyed, created_ids);
}

TEST(RdmaDcUnitTest, ContiguousSameTargetPrefixStopsAtTargetChange) {
    Transport::Slice s1{};
    Transport::Slice s2{};
    Transport::Slice s3{};
    Transport::Slice s4{};
    s1.target_id = 10;
    s2.target_id = 10;
    s3.target_id = 20;
    s4.target_id = 10;
    std::vector<Transport::Slice *> slices{&s1, &s2, &s3, &s4};

    EXPECT_EQ(contiguousSameTargetPrefix(slices, static_cast<size_t>(-1)), 2u);
    EXPECT_EQ(contiguousSameTargetPrefix(slices, 1), 1u);
    EXPECT_EQ(contiguousSameTargetPrefix(slices, 2), 2u);
    EXPECT_EQ(contiguousSameTargetPrefix(slices, 3), 2u);
    std::vector<Transport::Slice *> empty;
    EXPECT_EQ(contiguousSameTargetPrefix(empty, 8), 0u);
    EXPECT_EQ(contiguousSameTargetPrefix(slices, 0), 0u);
}

namespace {
std::vector<uintptr_t> *g_destroyed_dci_qps = nullptr;
int fakeDestroyDciQp(ibv_qp *qp) {
    if (g_destroyed_dci_qps) {
        g_destroyed_dci_qps->push_back(reinterpret_cast<uintptr_t>(qp));
    }
    return 0;
}
ibv_qp *fakeQpHandle(uintptr_t id) { return reinterpret_cast<ibv_qp *>(id); }
}  // namespace

TEST(RdmaDcUnitTest, OwnedDciQpReleasesOnPartialInitFailure) {
    std::vector<uintptr_t> destroyed;
    g_destroyed_dci_qps = &destroyed;

    {
        std::vector<std::unique_ptr<OwnedDciQp>> partial_worker_dcis;
        for (size_t d = 0; d < 3; ++d) {
            auto owned = std::make_unique<OwnedDciQp>(fakeQpHandle(500 + d),
                                                      &fakeDestroyDciQp);
            if (d == 2) {
                // Simulate failure after creating the 3rd DCI QP before
                // committing it to worker storage.
                break;
            }
            partial_worker_dcis.push_back(std::move(owned));
        }
        // Only the uncommitted 3rd QP was destroyed on early exit so far.
        ASSERT_EQ(destroyed.size(), 1u);
        EXPECT_EQ(destroyed[0], 502u);

        // Move transfer preserves single ownership without double destruction.
        OwnedDciQp moved(std::move(*partial_worker_dcis[0]));
        EXPECT_FALSE(static_cast<bool>(*partial_worker_dcis[0]));
        EXPECT_EQ(moved.get(), fakeQpHandle(500));
        EXPECT_EQ(destroyed.size(), 1u);
        EXPECT_EQ(moved.reset(), 0);
        EXPECT_EQ(moved.reset(), 0);  // Idempotent on null.
        ASSERT_EQ(destroyed.size(), 2u);
        EXPECT_EQ(destroyed[1], 500u);
    }

    // Remaining committed QPs in partial_worker_dcis are released on teardown.
    ASSERT_EQ(destroyed.size(), 3u);
    EXPECT_EQ(destroyed[2], 501u);
    g_destroyed_dci_qps = nullptr;
}

TEST(RdmaDcUnitTest, ResolveCachedDcPeerInfoIsCacheOnly) {
    GlobalConfigGuard guard;
    globalConfig().metacache = false;

    auto plugin = std::make_shared<InMemoryMetadataPlugin>();
    TestableTransferMetadata meta(plugin);

    // Put a remote segment in backing plugin storage ONLY (not in memory cache)
    // and ensure cache-only lookup does not perform metadata plugin I/O.
    auto uncached_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    uncached_desc->name = "remote_uncached";
    uncached_desc->protocol = "rdma";
    uncached_desc->devices.push_back(
        {"mlx5_0", 1, "gid_remote", {}, 9999, 0x1234});
    ASSERT_EQ(meta.updateSegmentDesc("remote_uncached", *uncached_desc), 0);
    const int calls_before = plugin->getCallCount();

    CachedDcPeerInfo info;
    bool segment_found = true;
    EXPECT_FALSE(resolveCachedDcPeerInfo(meta, 42, "remote_uncached@mlx5_0",
                                         info, &segment_found));
    EXPECT_FALSE(segment_found);
    EXPECT_EQ(plugin->getCallCount(), calls_before);

    // Populate in-memory segment cache directly and verify DC vs RC device
    // resolution works both by SegmentID and by cached server name.
    auto cached_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    cached_desc->name = "peer_cached";
    cached_desc->protocol = "rdma";
    cached_desc->devices.push_back({"mlx5_rc", 1, "gid_rc", {}, 0, 0});
    cached_desc->devices.push_back({"mlx5_dc", 7, "gid_dc", {}, 4321, 0xabcd});
    meta.addLocalSegment(9, "peer_cached", std::move(cached_desc));

    EXPECT_FALSE(resolveCachedDcPeerInfo(meta, 9, "peer_cached@mlx5_rc", info,
                                         &segment_found));
    EXPECT_TRUE(segment_found);
    EXPECT_EQ(plugin->getCallCount(), calls_before);

    EXPECT_TRUE(resolveCachedDcPeerInfo(meta, 9, "peer_cached@mlx5_dc", info,
                                        &segment_found));
    EXPECT_TRUE(segment_found);
    EXPECT_EQ(info.lid, 7u);
    EXPECT_EQ(info.gid, "gid_dc");
    EXPECT_EQ(info.dct_num, 4321u);
    EXPECT_EQ(info.dc_key, 0xabcdULL);

    // Fallback by cached server name when target_id does not match directly.
    CachedDcPeerInfo fallback_info;
    EXPECT_TRUE(resolveCachedDcPeerInfo(meta, 777, "peer_cached@mlx5_dc",
                                        fallback_info, &segment_found));
    EXPECT_TRUE(segment_found);
    EXPECT_EQ(fallback_info.dct_num, 4321u);
    EXPECT_EQ(plugin->getCallCount(), calls_before);
}

TEST(RdmaDcUnitTest, DctRecoveryControllerBackoffAndExhaustion) {
    // Test 1: recreate succeeds once while metadata publication transiently
    // fails -> retry loops ONLY retry publication without tearing down and
    // recreating the healthy DCT.
    DctRecoveryController ctrl(/*max_attempts=*/3, /*initial_backoff_ns=*/100,
                               /*max_backoff_ns=*/250);
    EXPECT_FALSE(ctrl.hasPending());
    EXPECT_EQ(ctrl.step(
                  0, []() { return 0; }, []() { return 0; }),
              DctRecoveryStatus::kIdle);

    int recreate_calls = 0;
    int publish_calls = 0;
    bool fail_recreate = false;
    bool fail_publish = true;
    auto recreate_fn = [&]() -> int {
        ++recreate_calls;
        return fail_recreate ? ERR_CONTEXT : 0;
    };
    auto publish_fn = [&]() -> int {
        ++publish_calls;
        return fail_publish ? ERR_METADATA : 0;
    };

    ctrl.markPending(true, true);
    EXPECT_TRUE(ctrl.hasPending());
    EXPECT_EQ(ctrl.step(1000, recreate_fn, publish_fn),
              DctRecoveryStatus::kPending);
    EXPECT_EQ(recreate_calls, 1);
    EXPECT_EQ(publish_calls, 1);
    EXPECT_FALSE(ctrl.needsRecreate());
    EXPECT_TRUE(ctrl.needsPublish());
    EXPECT_TRUE(ctrl.hasPending());
    EXPECT_EQ(ctrl.consecutiveFailures(), 1u);

    // Within 100ns backoff window, step() returns kWaiting and calls neither.
    EXPECT_EQ(ctrl.step(1099, recreate_fn, publish_fn),
              DctRecoveryStatus::kWaiting);
    EXPECT_EQ(recreate_calls, 1);
    EXPECT_EQ(publish_calls, 1);

    // At t=1100, metadata recovery succeeds; recreate_calls stays at 1.
    fail_publish = false;
    EXPECT_EQ(ctrl.step(1100, recreate_fn, publish_fn),
              DctRecoveryStatus::kRecovered);
    EXPECT_EQ(recreate_calls, 1);
    EXPECT_EQ(publish_calls, 2);
    EXPECT_FALSE(ctrl.hasPending());
    EXPECT_FALSE(ctrl.isExhausted());
    EXPECT_EQ(ctrl.consecutiveFailures(), 0u);

    // Test 2: recreate failure followed by clean recovery resets attempt count.
    ctrl.markPending(true, true);
    fail_recreate = true;
    EXPECT_EQ(ctrl.step(2000, recreate_fn, publish_fn),
              DctRecoveryStatus::kPending);
    EXPECT_TRUE(ctrl.needsRecreate());
    EXPECT_TRUE(ctrl.needsPublish());
    fail_recreate = false;
    EXPECT_EQ(ctrl.step(2050, recreate_fn, publish_fn),
              DctRecoveryStatus::kWaiting);
    EXPECT_EQ(ctrl.step(2100, recreate_fn, publish_fn),
              DctRecoveryStatus::kRecovered);
    EXPECT_FALSE(ctrl.hasPending());
    EXPECT_EQ(ctrl.consecutiveFailures(), 0u);

    // Test 3: repeated publish failures hit kExhausted after max_attempts=3
    // with exponential backoff (100ns, 200ns) and stop calling callbacks.
    recreate_calls = 0;
    publish_calls = 0;
    fail_publish = true;
    ctrl.markPending(true, true);
    EXPECT_EQ(ctrl.step(3000, recreate_fn, publish_fn),
              DctRecoveryStatus::kPending);  // attempt 1 -> backoff 100
    EXPECT_EQ(ctrl.step(3099, recreate_fn, publish_fn),
              DctRecoveryStatus::kWaiting);
    EXPECT_EQ(ctrl.step(3100, recreate_fn, publish_fn),
              DctRecoveryStatus::kPending);  // attempt 2 -> backoff 200
    EXPECT_EQ(ctrl.step(3299, recreate_fn, publish_fn),
              DctRecoveryStatus::kWaiting);
    EXPECT_EQ(ctrl.step(3300, recreate_fn, publish_fn),
              DctRecoveryStatus::kExhausted);  // attempt 3 -> exhausted
    EXPECT_TRUE(ctrl.hasPending());
    EXPECT_TRUE(ctrl.isExhausted());
    EXPECT_EQ(recreate_calls, 1);
    EXPECT_EQ(publish_calls, 3);

    EXPECT_EQ(ctrl.step(100000, recreate_fn, publish_fn),
              DctRecoveryStatus::kExhausted);
    EXPECT_EQ(publish_calls, 3);

    ctrl.reset();
    EXPECT_FALSE(ctrl.hasPending());
    EXPECT_FALSE(ctrl.isExhausted());
}

#ifndef USE_MLX5DV
TEST(RdmaDcBuildModeTest, ConstructReturnsNotImplementedWhenDisabled) {
    auto plugin = std::make_shared<InMemoryMetadataPlugin>();
    auto metadata = std::make_shared<TestableTransferMetadata>(plugin);
    RdmaTransport transport;
    RdmaTransportTestPeer::bindMetadata(transport, metadata,
                                        "dc_disabled_test");
    RdmaContext ctx(transport, "nonexistent-device");
    RdmaDcContext dc(ctx);
    EXPECT_EQ(dc.construct(1, 2), ERR_NOT_IMPLEMENTED);
    EXPECT_FALSE(dc.initialized());
    EXPECT_EQ(dc.getTotalQPNumber(), 0u);
}
#endif

TEST(RdmaDcHardwareTest, LoopbackWriteAndRead) {
    auto devices = discoverUsableDcDevices();
    if (devices.empty()) {
        GTEST_SKIP() << "No active mlx5 RDMA device supporting DC found";
    }

    GlobalConfigGuard guard;
    EnvVarScope use_dc("MC_USE_RDMA_DC");
    EnvVarScope num_dci("MC_RDMA_DC_NUM_DCI");
    use_dc.set("1");
    num_dci.set("4");
    loadGlobalConfig(globalConfig());

    const size_t kHalfSize = 1024 * 1024;
    const size_t kBufSize = kHalfSize * 2;
    MappedBuffer buf(kBufSize);
    ASSERT_NE(buf.data(), nullptr);

    auto engine = std::make_unique<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1"), 0);
    std::string matrix = makeNicMatrixJson(devices[0]);
    void *args[2] = {const_cast<char *>(matrix.c_str()), nullptr};
    Transport *xport = engine->installTransport("rdma", args);
    ASSERT_NE(xport, nullptr);
    auto *rdma = dynamic_cast<RdmaTransport *>(xport);
    ASSERT_NE(rdma, nullptr);
    ASSERT_EQ(engine->registerLocalMemory(buf.data(), buf.size(), "cpu:0"), 0);

    const auto &contexts = rdma->getContextList();
    ASSERT_EQ(contexts.size(), 1u);
    auto ctx = contexts[0];
    ASSERT_TRUE(ctx->dcEnabled());
    ASSERT_NE(ctx->dctNum(), 0u);
    EXPECT_NE(ctx->dcKey(), 0u);

    auto local_desc =
        engine->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_FALSE(local_desc->devices.empty());
    EXPECT_EQ(local_desc->devices[0].dct_num, ctx->dctNum());
    EXPECT_EQ(local_desc->devices[0].dc_key, ctx->dcKey());

    const size_t initial_qps = ctx->getTotalQPNumber();
    EXPECT_EQ(initial_qps,
              1u + static_cast<size_t>(globalConfig().workers_per_ctx) * 4u);

    auto *src = static_cast<uint8_t *>(buf.data());
    auto *dst = src + kHalfSize;
    for (size_t len : {size_t{4}, size_t{4096}, kHalfSize}) {
        for (size_t i = 0; i < len; ++i) {
            src[i] = static_cast<uint8_t>((i * 31 + 7) & 0xff);
            dst[i] = 0;
        }
        auto wbatch = engine->allocateBatchID(1);
        TransferRequest wreq{};
        wreq.opcode = TransferRequest::WRITE;
        wreq.length = len;
        wreq.source = src;
        wreq.target_id = LOCAL_SEGMENT_ID;
        wreq.target_offset = reinterpret_cast<uint64_t>(dst);
        ASSERT_TRUE(engine->submitTransfer(wbatch, {wreq}).ok());
        waitTransferDone(*engine, wbatch);
        EXPECT_EQ(std::memcmp(src, dst, len), 0);

        for (size_t i = 0; i < len; ++i) {
            src[i] = 0;
            dst[i] = static_cast<uint8_t>((i * 17 + 3) & 0xff);
        }
        auto rbatch = engine->allocateBatchID(1);
        TransferRequest rreq{};
        rreq.opcode = TransferRequest::READ;
        rreq.length = len;
        rreq.source = src;
        rreq.target_id = LOCAL_SEGMENT_ID;
        rreq.target_offset = reinterpret_cast<uint64_t>(dst);
        ASSERT_TRUE(engine->submitTransfer(rbatch, {rreq}).ok());
        waitTransferDone(*engine, rbatch);
        EXPECT_EQ(std::memcmp(src, dst, len), 0);
    }

    EXPECT_EQ(ctx->getTotalQPNumber(), initial_qps);
    EXPECT_EQ(ctx->waitingListSize(), 0u);
    EXPECT_EQ(engine->unregisterLocalMemory(buf.data()), 0);
}

TEST(RdmaDcHardwareTest, TwoEngineWriteAndRead) {
    auto devices = discoverUsableDcDevices();
    if (devices.empty()) {
        GTEST_SKIP() << "No active mlx5 RDMA device supporting DC found";
    }

    GlobalConfigGuard guard;
    EnvVarScope use_dc("MC_USE_RDMA_DC");
    EnvVarScope num_dci("MC_RDMA_DC_NUM_DCI");
    use_dc.set("1");
    num_dci.set("2");
    loadGlobalConfig(globalConfig());

    const size_t kBufSize = 256 * 1024;
    MappedBuffer buf_a(kBufSize);
    MappedBuffer buf_b(kBufSize);
    ASSERT_NE(buf_a.data(), nullptr);
    ASSERT_NE(buf_b.data(), nullptr);

    const std::string &dev_a = devices[0];
    const std::string &dev_b = devices.size() > 1 ? devices[1] : devices[0];

    auto engine_a = std::make_unique<TransferEngine>(false);
    auto engine_b = std::make_unique<TransferEngine>(false);
    ASSERT_EQ(engine_a->init(P2PHANDSHAKE, "127.0.0.1"), 0);
    ASSERT_EQ(engine_b->init(P2PHANDSHAKE, "127.0.0.1"), 0);

    std::string mat_a = makeNicMatrixJson(dev_a);
    std::string mat_b = makeNicMatrixJson(dev_b);
    void *args_a[2] = {const_cast<char *>(mat_a.c_str()), nullptr};
    void *args_b[2] = {const_cast<char *>(mat_b.c_str()), nullptr};
    auto *rdma_a = dynamic_cast<RdmaTransport *>(
        engine_a->installTransport("rdma", args_a));
    auto *rdma_b = dynamic_cast<RdmaTransport *>(
        engine_b->installTransport("rdma", args_b));
    ASSERT_NE(rdma_a, nullptr);
    ASSERT_NE(rdma_b, nullptr);

    ASSERT_EQ(engine_a->registerLocalMemory(buf_a.data(), kBufSize, "cpu:0"),
              0);
    ASSERT_EQ(engine_b->registerLocalMemory(buf_b.data(), kBufSize, "cpu:0"),
              0);

    auto ctx_a = rdma_a->getContextList()[0];
    auto ctx_b = rdma_b->getContextList()[0];
    ASSERT_TRUE(ctx_a->dcEnabled());
    ASSERT_TRUE(ctx_b->dcEnabled());
    const size_t qps_a = ctx_a->getTotalQPNumber();
    const size_t qps_b = ctx_b->getTotalQPNumber();

    SegmentHandle seg_b = engine_a->openSegment(engine_b->getLocalIpAndPort());
    ASSERT_GE(seg_b, 0);
    auto remote_desc = engine_a->getMetadata()->getSegmentDescByID(seg_b);
    ASSERT_NE(remote_desc, nullptr);
    ASSERT_FALSE(remote_desc->buffers.empty());
    ASSERT_FALSE(remote_desc->devices.empty());
    EXPECT_NE(ctx_a->dcKey(), 0u);
    EXPECT_NE(ctx_b->dcKey(), 0u);
    EXPECT_NE(ctx_a->dcKey(), ctx_b->dcKey());
    EXPECT_EQ(remote_desc->devices[0].dct_num, ctx_b->dctNum());
    EXPECT_EQ(remote_desc->devices[0].dc_key, ctx_b->dcKey());

    auto *a_bytes = static_cast<uint8_t *>(buf_a.data());
    auto *b_bytes = static_cast<uint8_t *>(buf_b.data());
    for (size_t i = 0; i < 65536; ++i) {
        a_bytes[i] = static_cast<uint8_t>((i ^ 0x5a) & 0xff);
        b_bytes[i] = 0;
    }

    auto wbatch = engine_a->allocateBatchID(1);
    TransferRequest wreq{};
    wreq.opcode = TransferRequest::WRITE;
    wreq.length = 65536;
    wreq.source = a_bytes;
    wreq.target_id = seg_b;
    wreq.target_offset = remote_desc->buffers[0].addr;
    ASSERT_TRUE(engine_a->submitTransfer(wbatch, {wreq}).ok());
    waitTransferDone(*engine_a, wbatch);
    EXPECT_EQ(std::memcmp(a_bytes, b_bytes, 65536), 0);

    for (size_t i = 0; i < 65536; ++i) {
        b_bytes[i] = static_cast<uint8_t>((i * 13 + 9) & 0xff);
        a_bytes[65536 + i] = 0;
    }

    auto rbatch = engine_a->allocateBatchID(1);
    TransferRequest rreq{};
    rreq.opcode = TransferRequest::READ;
    rreq.length = 65536;
    rreq.source = a_bytes + 65536;
    rreq.target_id = seg_b;
    rreq.target_offset = remote_desc->buffers[0].addr;
    ASSERT_TRUE(engine_a->submitTransfer(rbatch, {rreq}).ok());
    waitTransferDone(*engine_a, rbatch);
    EXPECT_EQ(std::memcmp(a_bytes + 65536, b_bytes, 65536), 0);

    EXPECT_EQ(ctx_a->getTotalQPNumber(), qps_a);
    EXPECT_EQ(ctx_b->getTotalQPNumber(), qps_b);
    EXPECT_EQ(ctx_a->waitingListSize(), 0u);
    EXPECT_EQ(ctx_b->waitingListSize(), 0u);

    engine_a->closeSegment(seg_b);
    engine_a->unregisterLocalMemory(buf_a.data());
    engine_b->unregisterLocalMemory(buf_b.data());
}

TEST(RdmaDcHardwareTest, MismatchedDcKeyFailsAndRecovers) {
    const auto devices = discoverUsableDcDevices();
    if (devices.empty()) {
        GTEST_SKIP() << "No usable mlx5 RDMA DC device found";
    }

    GlobalConfigGuard config_guard;
    EnvVarScope use_dc("MC_USE_RDMA_DC");
    EnvVarScope num_dci("MC_RDMA_DC_NUM_DCI");
    EnvVarScope retry_cnt_env("MC_RETRY_CNT");
    EnvVarScope force_tcp("MC_FORCE_TCP");
    EnvVarScope force_shm("MC_FORCE_SHM");
    use_dc.set("true");
    num_dci.set("2");
    retry_cnt_env.set("2");
    force_tcp.unset();
    force_shm.unset();
    loadGlobalConfig(globalConfig());

    MappedBuffer buf(16384);
    ASSERT_NE(buf.data(), nullptr);

    TransferEngine engine(true, std::vector<std::string>{devices[0]});
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "127.0.0.1", "127.0.0.1", 0, "rdma"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(buf.data(), buf.size()), 0);

    auto *rdma = dynamic_cast<RdmaTransport *>(engine.getTransport("rdma"));
    ASSERT_NE(rdma, nullptr);
    ASSERT_FALSE(rdma->getContextList().empty());
    for (const auto &ctx : rdma->getContextList()) {
        ASSERT_NE(ctx, nullptr);
        ASSERT_TRUE(ctx->dcEnabled());
        ASSERT_NE(ctx->dcContext(), nullptr);
    }

    auto meta = engine.getMetadata();
    ASSERT_NE(meta, nullptr);
    auto local_desc = meta->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_FALSE(local_desc->buffers.empty());
    ASSERT_FALSE(local_desc->devices.empty());
    const uint64_t remote_base = local_desc->buffers[0].addr;

    auto *bytes = static_cast<uint8_t *>(buf.data());
    for (size_t i = 0; i < 4096; ++i) {
        bytes[i] = static_cast<uint8_t>((i * 7 + 17) & 0xff);
        bytes[4096 + i] = 0;
    }

    // Baseline 4KB WRITE with valid dc_key succeeds.
    auto b1 = engine.allocateBatchID(1);
    TransferRequest r1{};
    r1.opcode = TransferRequest::WRITE;
    r1.length = 4096;
    r1.source = bytes;
    r1.target_id = LOCAL_SEGMENT_ID;
    r1.target_offset = remote_base + 4096;
    ASSERT_TRUE(engine.submitTransfer(b1, {r1}).ok());
    waitTransferDone(engine, b1);
    EXPECT_EQ(std::memcmp(bytes, bytes + 4096, 4096), 0);

    // Tamper published LOCAL_SEGMENT_ID metadata dc_key and invalidate peer AH
    // caches so the next transfer resolves the mismatched key.
    std::memset(bytes + 4096, 0, 4096);
    std::vector<uint64_t> orig_keys;
    orig_keys.reserve(local_desc->devices.size());
    for (auto &dev : local_desc->devices) {
        ASSERT_NE(dev.dc_key, 0u);
        orig_keys.push_back(dev.dc_key);
        dev.dc_key = (dev.dc_key == 1ULL) ? 2ULL : (dev.dc_key ^ 0x1ULL);
    }
    for (const auto &ctx : rdma->getContextList()) {
        ctx->dcContext()->invalidateAllPeers();
    }

    auto b2 = engine.allocateBatchID(1);
    TransferRequest r2{};
    r2.opcode = TransferRequest::WRITE;
    r2.length = 4096;
    r2.source = bytes;
    r2.target_id = LOCAL_SEGMENT_ID;
    r2.target_offset = remote_base + 4096;
    ASSERT_TRUE(engine.submitTransfer(b2, {r2}).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(15);
    TransferStatus st{};
    while (std::chrono::steady_clock::now() < deadline) {
        Status s = engine.getTransferStatus(b2, 0, st);
        ASSERT_TRUE(s.ok()) << s.ToString();
        if (st.s == TransferStatusEnum::FAILED ||
            st.s == TransferStatusEnum::COMPLETED) {
            break;
        }
        std::this_thread::yield();
    }
    EXPECT_EQ(st.s, TransferStatusEnum::FAILED);
    const Status free_b2 = engine.freeBatchID(b2);
    EXPECT_TRUE(free_b2.ok() || free_b2.IsBatchCleanupDeferred())
        << free_b2.ToString();
    for (size_t i = 4096; i < 8192; ++i) {
        EXPECT_EQ(bytes[i], 0u) << "at offset " << i;
    }

    // Restore original dc_key and invalidate peer caches -> fresh WRITE
    // recovers cleanly.
    for (size_t i = 0; i < local_desc->devices.size(); ++i) {
        local_desc->devices[i].dc_key = orig_keys[i];
    }
    for (const auto &ctx : rdma->getContextList()) {
        ctx->dcContext()->invalidateAllPeers();
    }

    auto b3 = engine.allocateBatchID(1);
    TransferRequest r3{};
    r3.opcode = TransferRequest::WRITE;
    r3.length = 4096;
    r3.source = bytes;
    r3.target_id = LOCAL_SEGMENT_ID;
    r3.target_offset = remote_base + 4096;
    ASSERT_TRUE(engine.submitTransfer(b3, {r3}).ok());
    waitTransferDone(engine, b3);
    EXPECT_EQ(std::memcmp(bytes, bytes + 4096, 4096), 0);

    engine.unregisterLocalMemory(buf.data());
    engine.freeEngine();
}

int main(int argc, char **argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = 1;
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
