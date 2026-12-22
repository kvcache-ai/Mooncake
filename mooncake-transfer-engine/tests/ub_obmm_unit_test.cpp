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

// Hardware-free tests for the OBMM backend of UbTransport. Sparse files stand
// in for /dev/obmm_shmdev* devices: an exporter maps its file, and a reader on
// another "host" maps the same file as its mirror, which is what an imported
// OBMM device exposes. Transports exchange segment descriptors through an
// in-memory metadata store, so the published JSON is decoded as a peer would,
// and deliver handshakes to each other's handshake handler in process.

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "config.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "transport/kunpeng_transport/obmm/obmm_context.h"
#include "transport/kunpeng_transport/ub_transport.h"
#include "ub_allocator.h"

namespace mooncake {

// install() over the injected metadata store instead of a real P2P or etcd
// backend: builds the OBMM topology and contexts and publishes the local
// segment. Handshakes reach the transport through HandshakeNetwork.
class UbObmmTestPeer {
   public:
    static int install(UbTransport& transport, const std::string& server_name,
                       std::shared_ptr<TransferMetadata> metadata) {
        transport.metadata_ = std::move(metadata);
        transport.local_server_name_ = server_name;
        if (int rc = transport.buildObmmTopology()) return rc;
        if (int rc = UbTransport::initializeUbResources(&transport)) return rc;
        if (int rc = transport.allocateLocalSegmentID()) return rc;
        return transport.metadata_->updateLocalSegmentDesc();
    }

    // Enough state for a transport that is never installed to be destroyed.
    static void setMetadata(UbTransport& transport,
                            std::shared_ptr<TransferMetadata> metadata) {
        transport.metadata_ = std::move(metadata);
    }

    // The OBMM context of an installed transport.
    static ObmmContext* context(UbTransport& transport) {
        return static_cast<ObmmContext*>(transport.context_list_.front().get());
    }
    // Whether the transport copies large requests on worker threads, and how
    // many copies it split across them so far.
    static bool hasCopyPool(UbTransport& transport) {
        return context(transport)->copy_pool_ != nullptr;
    }
    static size_t parallelCopies(UbTransport& transport) {
        auto* pool = context(transport)->copy_pool_.get();
        return pool ? pool->jobs() : 0;
    }
};

namespace {

using TransferRequest = Transport::TransferRequest;
using TransferStatus = Transport::TransferStatus;
using TransferStatusEnum = Transport::TransferStatusEnum;

constexpr size_t kDeviceSize = 8 << 20;

class SharedStore : public MetadataStoragePlugin {
   public:
    bool get(const std::string& key, Json::Value& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = store_.find(key);
        if (it == store_.end()) return false;
        value = it->second;
        return true;
    }
    bool set(const std::string& key, const Json::Value& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_[key] = value;
        return true;
    }
    bool remove(const std::string& key) override {
        std::lock_guard<std::mutex> lock(mutex_);
        store_.erase(key);
        return true;
    }

   private:
    std::mutex mutex_;
    std::map<std::string, Json::Value> store_;
};

// Delivers handshakes between the transports of one test, keyed by server
// name, with the outcome TransferMetadata::sendHandshake() reports for the
// reply of the handshake daemon.
class HandshakeNetwork {
   public:
    using HandShakeDesc = TransferMetadata::HandShakeDesc;
    void serve(const std::string& server_name, UbTransport* transport) {
        std::lock_guard<std::mutex> lock(mutex_);
        handlers_[server_name] = transport;
    }
    void stop(const std::string& server_name) {
        std::lock_guard<std::mutex> lock(mutex_);
        handlers_.erase(server_name);
    }
    int send(const std::string& server_name, const HandShakeDesc& local,
             HandShakeDesc& peer) {
        handshakes_.fetch_add(1, std::memory_order_relaxed);
        UbTransport* transport = nullptr;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = handlers_.find(server_name);
            if (it == handlers_.end()) return ERR_METADATA;
            transport = it->second;
        }
        int rc = transport->onSetupConnections(local, peer);
        if (rc && peer.reply_msg.empty()) {
            peer.reply_msg = "Handshake callback failed: " + std::to_string(rc);
        }
        return peer.reply_msg.empty() ? 0 : ERR_METADATA;
    }
    int handshakes() const {
        return handshakes_.load(std::memory_order_relaxed);
    }

   private:
    std::mutex mutex_;
    std::map<std::string, UbTransport*> handlers_;
    std::atomic<int> handshakes_{0};
};

class InProcessUbTransport : public UbTransport {
   public:
    explicit InProcessUbTransport(std::shared_ptr<HandshakeNetwork> network)
        : UbTransport(OBMM_ENDPOINT), network_(std::move(network)) {}
    int sendHandshake(const std::string& peer_server_name,
                      const HandShakeDesc& local_desc,
                      HandShakeDesc& peer_desc) override {
        return network_->send(peer_server_name, local_desc, peer_desc);
    }

   private:
    std::shared_ptr<HandshakeNetwork> network_;
};

class StoreBackedMetadata : public TransferMetadata {
   public:
    explicit StoreBackedMetadata(std::shared_ptr<MetadataStoragePlugin> store)
        : TransferMetadata(std::move(store)) {}
};

class ScopedEnv {
   public:
    ScopedEnv(const char* name, const std::string& value) : name_(name) {
        if (const char* old = std::getenv(name)) saved_ = old;
        setenv(name, value.c_str(), 1);
    }
    ~ScopedEnv() {
        if (saved_.empty()) {
            unsetenv(name_);
        } else {
            setenv(name_, saved_.c_str(), 1);
        }
    }

   private:
    const char* name_;
    std::string saved_;
};

class TempDevice {
   public:
    explicit TempDevice(size_t size = kDeviceSize) {
        char path[] = "/tmp/obmm_shmdev_testXXXXXX";
        int fd = mkstemp(path);
        EXPECT_GE(fd, 0);
        EXPECT_EQ(ftruncate(fd, size), 0);
        close(fd);
        path_ = path;
    }
    ~TempDevice() { unlink(path_.c_str()); }
    const std::string& path() const { return path_; }
    // Shrinks the file: pages of a mapping beyond the new end raise SIGBUS,
    // which is what a reader sees when its exporter loses the memory.
    void truncate(size_t size) const {
        EXPECT_EQ(::truncate(path_.c_str(), size), 0);
    }

    void read(uint64_t offset, void* out, size_t len) const {
        int fd = open(path_.c_str(), O_RDONLY);
        ASSERT_EQ(pread(fd, out, len, offset), static_cast<ssize_t>(len));
        close(fd);
    }

   private:
    std::string path_;
};

std::vector<char> pattern(size_t len, int seed) {
    std::vector<char> out(len);
    for (size_t i = 0; i < len; ++i) out[i] = static_cast<char>(i * 7 + seed);
    return out;
}

// How many mappings of `path` this process holds, from /proc/self/maps: a
// mirror that was released no longer appears there.
size_t mappingCount(const std::string& path) {
    std::ifstream maps("/proc/self/maps");
    size_t count = 0;
    std::string line;
    while (std::getline(maps, line)) {
        if (line.size() > path.size() &&
            line.compare(line.size() - path.size(), path.size(), path) == 0) {
            ++count;
        }
    }
    return count;
}

// One UbTransport running the OBMM backend over a stand-in device. Its pool
// is what the UB allocator hands out for Store: the device after its header
// page, mapped separately from the transport's own mapping.
struct Node {
    Node(std::shared_ptr<SharedStore> store,
         std::shared_ptr<HandshakeNetwork> network,
         const std::string& server_name, const std::string& device)
        : network_(network), server_name_(server_name) {
        ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", device);
        metadata = std::make_shared<StoreBackedMetadata>(std::move(store));
        transport = std::make_unique<InProcessUbTransport>(network);
        install_rc = UbObmmTestPeer::install(*transport, server_name, metadata);
        if (install_rc) return;
        network->serve(server_name, transport.get());
        int fd = open(device.c_str(), O_RDWR);
        EXPECT_GE(fd, 0);
        const size_t size = static_cast<size_t>(lseek(fd, 0, SEEK_END));
        void* base =
            mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        close(fd);
        EXPECT_NE(base, MAP_FAILED);
        if (base == MAP_FAILED) return;
        pool_ = static_cast<char*>(base) + obmm::kDeviceHeaderSize;
        pool_size_ = size - obmm::kDeviceHeaderSize;
    }
    ~Node() {
        network_->stop(server_name_);
        transport.reset();
        if (pool_)
            munmap(pool_ - obmm::kDeviceHeaderSize,
                   pool_size_ + obmm::kDeviceHeaderSize);
    }

    // Memory of the device that peers can reach; the first bytes of the
    // device are its header and are not part of the pool.
    char* pool() const { return pool_; }
    size_t pool_size() const { return pool_size_; }
    // The pool address that lies at `device_offset` in the device.
    char* at(size_t device_offset) const {
        return pool_ + device_offset - obmm::kDeviceHeaderSize;
    }

    int registerBuffer(void* addr, size_t len) {
        return transport->registerLocalMemory(addr, len, "cpu:0", true);
    }

    Status transfer(TransferRequest::OpCode opcode, void* local,
                    Transport::SegmentID target, uint64_t target_addr,
                    size_t len, TransferStatus* out = nullptr) {
        auto batch = transport->allocateBatchID(1);
        TransferRequest req;
        req.opcode = opcode;
        req.source = local;
        req.target_id = target;
        req.target_offset = target_addr;
        req.length = len;
        Status s = transport->submitTransfer(batch, {req});
        TransferStatus status;
        EXPECT_EQ(transport->getTransferStatus(batch, 0, status), Status::OK());
        EXPECT_EQ(transport->freeBatchID(batch), Status::OK());
        if (out) *out = status;
        return s;
    }

    // Submits every request in one batch and returns the status of each.
    std::vector<TransferStatusEnum> transferBatch(
        const std::vector<TransferRequest>& requests,
        Status* submit_status = nullptr) {
        auto batch = transport->allocateBatchID(requests.size());
        Status s = transport->submitTransfer(batch, requests);
        if (submit_status) *submit_status = s;
        std::vector<TransferStatusEnum> result;
        for (size_t i = 0; i < requests.size(); ++i) {
            TransferStatus status;
            EXPECT_EQ(transport->getTransferStatus(batch, i, status),
                      Status::OK());
            result.push_back(status.s);
        }
        EXPECT_EQ(transport->freeBatchID(batch), Status::OK());
        return result;
    }

    std::shared_ptr<TransferMetadata> metadata;
    std::unique_ptr<UbTransport> transport;
    int install_rc = -1;

   private:
    std::shared_ptr<HandshakeNetwork> network_;
    std::string server_name_;
    char* pool_ = nullptr;
    size_t pool_size_ = 0;
};

TransferRequest makeRequest(TransferRequest::OpCode opcode, void* local,
                            Transport::SegmentID target, uint64_t target_addr,
                            size_t len) {
    TransferRequest req;
    req.opcode = opcode;
    req.source = local;
    req.target_id = target;
    req.target_offset = target_addr;
    req.length = len;
    return req;
}

class UbObmmTest : public ::testing::Test {
   protected:
    void SetUp() override {
        saved_config_ = globalConfig();
        globalConfig().te_metadata_refresh_interval_seconds = 0;
    }
    void TearDown() override { globalConfig() = saved_config_; }

    std::shared_ptr<SharedStore> store_ = std::make_shared<SharedStore>();
    std::shared_ptr<HandshakeNetwork> network_ =
        std::make_shared<HandshakeNetwork>();

   private:
    GlobalConfig saved_config_;
};

TEST(ObmmSegmentTokenTest, RoundTripsAndRejectsMalformedTokens) {
    ObmmSegmentToken token{"/dev/obmm_shmdev12", 6291456};
    auto parsed = ObmmSegmentToken::parse(token.encode());
    ASSERT_TRUE(parsed.has_value());
    EXPECT_EQ(parsed->device, "/dev/obmm_shmdev12");
    EXPECT_EQ(parsed->offset, 6291456u);

    for (const char* bad :
         {"", "local", "obmm:", "obmm::12", "obmm:/dev/x",
          "obmm:/dev/x:", "obmm:/dev/x:12a", "urma:/dev/x:1"}) {
        SCOPED_TRACE(bad);
        EXPECT_FALSE(ObmmSegmentToken::parse(bad).has_value());
    }
}

TEST(ObmmPeerMapTest, ParsesInlineEntries) {
    auto map = ObmmPeerMap::parseInline(
        "10.0.0.1:/dev/obmm_shmdev2=/dev/obmm_shmdev10,"
        "10.0.0.3:/dev/obmm_shmdev4=/dev/obmm_shmdev11");
    ASSERT_TRUE(map.has_value());
    EXPECT_EQ(map->size(), 2u);
    EXPECT_EQ(map->mirrorFor("10.0.0.1", "/dev/obmm_shmdev2"),
              "/dev/obmm_shmdev10");
    EXPECT_EQ(map->mirrorFor("10.0.0.3", "/dev/obmm_shmdev4"),
              "/dev/obmm_shmdev11");
    EXPECT_FALSE(map->mirrorFor("10.0.0.1", "/dev/obmm_shmdev4").has_value());

    for (const char* bad : {"10.0.0.1", "10.0.0.1:/dev/a", ":/dev/a=/dev/b",
                            "10.0.0.1:=/dev/b", "10.0.0.1:/dev/a="}) {
        SCOPED_TRACE(bad);
        EXPECT_FALSE(ObmmPeerMap::parseInline(bad).has_value());
    }
}

TEST(ObmmPeerMapTest, JsonKeepsOnlyRowsForTheLocalReader) {
    const std::string json = R"({
        "10.0.0.1": {"/dev/obmm_shmdev2": {"10.0.0.2": "/dev/obmm_shmdev10",
                                           "10.0.0.3": "/dev/obmm_shmdev6"}},
        "10.0.0.2": {"/dev/obmm_shmdev3": {"10.0.0.1": "/dev/obmm_shmdev11"}}
    })";
    auto on_2 = ObmmPeerMap::parseJson(json, "10.0.0.2");
    ASSERT_TRUE(on_2.has_value());
    EXPECT_EQ(on_2->size(), 1u);
    EXPECT_EQ(on_2->mirrorFor("10.0.0.1", "/dev/obmm_shmdev2"),
              "/dev/obmm_shmdev10");

    auto on_1 = ObmmPeerMap::parseJson(json, "10.0.0.1");
    ASSERT_TRUE(on_1.has_value());
    EXPECT_EQ(on_1->mirrorFor("10.0.0.2", "/dev/obmm_shmdev3"),
              "/dev/obmm_shmdev11");

    EXPECT_FALSE(ObmmPeerMap::parseJson("[1]", "10.0.0.1").has_value());
    EXPECT_FALSE(ObmmPeerMap::parseJson(R"({"h": {"/dev/a": {"r": 3}}})", "r")
                     .has_value());
}

TEST(UbBackendSelectionTest, ReadsMcUbBackend) {
    UB_ENDPOINT_TYPE type = OBMM_ENDPOINT;
    {
        ScopedEnv env("MC_UB_BACKEND", "");
        ASSERT_TRUE(ubEndpointTypeFromEnv(type));
        EXPECT_EQ(type, URMA_ENDPOINT);
    }
    {
        ScopedEnv env("MC_UB_BACKEND", "obmm");
        ASSERT_TRUE(ubEndpointTypeFromEnv(type));
        EXPECT_EQ(type, OBMM_ENDPOINT);
    }
    {
        ScopedEnv env("MC_UB_BACKEND", "urma");
        ASSERT_TRUE(ubEndpointTypeFromEnv(type));
        EXPECT_EQ(type, URMA_ENDPOINT);
    }
    ScopedEnv env("MC_UB_BACKEND", "shm");
    EXPECT_FALSE(ubEndpointTypeFromEnv(type));
}

TEST(ObmmCopyPoolTest, ParallelCopyMatchesInput) {
    ObmmCopyPool pool(4);
    for (size_t len :
         {size_t{1}, size_t{3}, size_t{4096 + 5}, size_t{1 << 20}}) {
        SCOPED_TRACE(len);
        auto src = pattern(len, 3);
        std::vector<char> dst(len, 0);
        EXPECT_TRUE(pool.copy(dst.data(), src.data(), len, src.data(), len));
        EXPECT_EQ(dst, src);
    }
}

TEST_F(UbObmmTest, InstallRequiresDevicePath) {
    unsetenv("MC_UB_OBMM_DEV_PATH");
    auto metadata = std::make_shared<StoreBackedMetadata>(store_);
    UbTransport transport(OBMM_ENDPOINT);
    std::string name = "10.0.0.1:12001";
    EXPECT_EQ(transport.install(name, metadata, std::make_shared<Topology>()),
              ERR_INVALID_ARGUMENT);
}

TEST_F(UbObmmTest, InstallFailsWhenDeviceIsMissing) {
    Node node(store_, network_, "10.0.0.1:12001",
              "/tmp/obmm_shmdev_does_not_exist");
    EXPECT_NE(node.install_rc, 0);
}

TEST_F(UbObmmTest, NegativeCopyThreadsFallsBackToDefault) {
    TempDevice dev;
    ScopedEnv threads("MC_UB_OBMM_COPY_THREADS", "-1");
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    EXPECT_EQ(node.install_rc, 0);
}

TEST_F(UbObmmTest, UnknownTargetFailsTheTransfer) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);
    std::vector<char> payload(4096, 6);
    ASSERT_EQ(node.registerBuffer(payload.data(), payload.size()), 0);

    TransferStatus status;
    Status submit = node.transfer(TransferRequest::WRITE, payload.data(),
                                  static_cast<Transport::SegmentID>(123456), 0,
                                  payload.size(), &status);
    EXPECT_EQ(submit, Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

TEST_F(UbObmmTest, InstallPublishesObmmSegment) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);
    ASSERT_NE(node.pool(), nullptr);

    // The pool lies behind the header page of the device.
    ASSERT_EQ(node.registerBuffer(node.pool() + (2 << 20), 1 << 20), 0);
    std::vector<char> dram(4096);
    ASSERT_EQ(node.registerBuffer(dram.data(), dram.size()), 0);

    // A peer decodes the published JSON.
    StoreBackedMetadata reader(store_);
    auto desc = reader.getSegmentDesc("10.0.0.1:12001");
    ASSERT_NE(desc, nullptr);
    EXPECT_EQ(desc->protocol, "ub");
    EXPECT_TRUE(ObmmContext::isObmmSegment(*desc));
    ASSERT_EQ(desc->buffers.size(), 2u);
    auto token = ObmmSegmentToken::parse(desc->buffers[0].tseg.at(0));
    ASSERT_TRUE(token.has_value());
    EXPECT_EQ(token->device, dev.path());
    EXPECT_EQ(token->offset, (uint64_t{2} << 20) + obmm::kDeviceHeaderSize);
    EXPECT_EQ(desc->buffers[1].tseg.at(0), "local");
}

TEST_F(UbObmmTest, LocalCopyBetweenDramAndPool) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);
    char* pool = node.pool();
    ASSERT_EQ(node.registerBuffer(node.pool(), node.pool_size()), 0);
    auto src = pattern(64 << 10, 1);
    ASSERT_EQ(node.registerBuffer(src.data(), src.size()), 0);

    TransferStatus status;
    ASSERT_EQ(node.transfer(
                  TransferRequest::WRITE, src.data(), LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(pool) + 4096, src.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(status.transferred_bytes, src.size());
    std::vector<char> on_device(src.size());
    dev.read(obmm::kDeviceHeaderSize + 4096, on_device.data(),
             on_device.size());
    EXPECT_EQ(on_device, src);
}

// Two hosts: B exports a pool, A reaches it through its mirror. The stand-in
// mirror is the exporter's file, which is what an imported device maps.
TEST_F(UbObmmTest, CrossNodeWriteAndReadThroughMirror) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);

    const uint64_t kOffset = 3 << 20;
    char* b_buffer = b.pool() + kOffset;
    ASSERT_EQ(b.registerBuffer(b_buffer, 1 << 20), 0);

    auto payload = pattern(200 << 10, 9);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const uint64_t target_addr = reinterpret_cast<uint64_t>(b_buffer) + 512;

    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         target_addr, payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(std::memcmp(b_buffer + 512, payload.data(), payload.size()), 0);

    std::vector<char> back(payload.size(), 0);
    ASSERT_EQ(a.registerBuffer(back.data(), back.size()), 0);
    ASSERT_EQ(a.transfer(TransferRequest::READ, back.data(), target,
                         target_addr, back.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(back, payload);
}

TEST_F(UbObmmTest, ParallelCopyAboveThreshold) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    ScopedEnv threshold("MC_UB_OBMM_PARALLEL_THRESHOLD", "4096");
    ScopedEnv threads("MC_UB_OBMM_COPY_THREADS", "3");
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);

    auto payload = pattern(3 << 20, 5);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         reinterpret_cast<uint64_t>(b.pool()), payload.size(),
                         &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    std::vector<char> on_device(payload.size());
    dev_b.read(obmm::kDeviceHeaderSize, on_device.data(), on_device.size());
    EXPECT_EQ(on_device, payload);
}

TEST_F(UbObmmTest, MissingMirrorFailsTheTransfer) {
    TempDevice dev_a, dev_b;
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);

    std::vector<char> payload(4096, 1);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

TEST_F(UbObmmTest, OutOfRangeAndDramTargetsFail) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    char* b_buffer = b.pool() + (1 << 20);
    ASSERT_EQ(b.registerBuffer(b_buffer, 1 << 20), 0);
    std::vector<char> b_dram(4096);
    ASSERT_EQ(b.registerBuffer(b_dram.data(), b_dram.size()), 0);

    std::vector<char> payload(8192, 2);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");

    // Runs 4 KiB past the end of the exported buffer.
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b_buffer) + (1 << 20) - 4096,
               payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);

    // DRAM of another host is not reachable through OBMM.
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b_dram.data()), 4096, &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

TEST_F(UbObmmTest, RejectsSegmentsOfTheUrmaBackend) {
    TempDevice dev;
    Node a(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(a.install_rc, 0);
    std::vector<char> payload(4096, 3);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);

    auto urma_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    urma_desc->name = "10.0.0.9:12001";
    urma_desc->protocol = "ub";
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = 0x100000;
    buffer.length = 4096;
    buffer.tseg.push_back("00AA");
    urma_desc->buffers.push_back(buffer);
    urma_desc->rebuildBufferRangeIndex();
    const Transport::SegmentID kUrmaPeer = 77;
    a.metadata->addLocalSegment(kUrmaPeer, urma_desc->name,
                                std::move(urma_desc));

    TransferStatus status;
    Status s = a.transfer(TransferRequest::WRITE, payload.data(), kUrmaPeer,
                          0x100000, 4096, &status);
    EXPECT_TRUE(s.IsInvalidArgument()) << s.ToString();
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

// After the exporter restarts and re-exports at another offset, the reader
// must follow the republished descriptor instead of the cached mapping.
TEST_F(UbObmmTest, FollowsRepublishedSegment) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    ASSERT_EQ(a.install_rc, 0);
    std::vector<char> payload(4096);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);

    uint64_t buffer_addr = 0;
    {
        Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
        ASSERT_EQ(b.install_rc, 0);
        buffer_addr = reinterpret_cast<uint64_t>(b.pool());
        ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
        auto target = a.transport->getSegmentID("10.0.0.2:12001");
        payload.assign(payload.size(), 'x');
        TransferStatus status;
        a.transfer(TransferRequest::WRITE, payload.data(), target, buffer_addr,
                   payload.size(), &status);
        ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    }

    // The restarted exporter registers the same virtual address range, but
    // now backed by the device at offset 4 MiB.
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(b.install_rc, 0);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>(
        *b.metadata->getSegmentDescByID(LOCAL_SEGMENT_ID));
    TransferMetadata::BufferDesc moved;
    moved.name = "cpu:0";
    moved.addr = buffer_addr;
    moved.length = 1 << 20;
    moved.tseg.push_back(ObmmSegmentToken{dev_b.path(), 4 << 20}.encode());
    desc->buffers = {moved};
    desc->rebuildBufferRangeIndex();
    ASSERT_EQ(b.metadata->addLocalSegment(LOCAL_SEGMENT_ID, "10.0.0.2:12001",
                                          std::move(desc)),
              0);
    ASSERT_EQ(b.metadata->updateLocalSegmentDesc(), 0);

    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    ASSERT_NE(a.metadata->getSegmentDescByID(target, /*force_update=*/true),
              nullptr);
    payload.assign(payload.size(), 'y');
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target, buffer_addr,
               payload.size(), &status);
    ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);

    std::vector<char> at_old(4096), at_new(4096);
    dev_b.read(obmm::kDeviceHeaderSize, at_old.data(), at_old.size());
    dev_b.read(4 << 20, at_new.data(), at_new.size());
    EXPECT_EQ(at_old, std::vector<char>(4096, 'x'));
    EXPECT_EQ(at_new, std::vector<char>(4096, 'y'));
}

TEST_F(UbObmmTest, ConcurrentWritersToDisjointRanges) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");

    constexpr int kThreads = 8;
    constexpr size_t kChunk = 256 << 10;
    std::vector<std::vector<char>> payloads;
    for (int i = 0; i < kThreads; ++i) {
        payloads.push_back(pattern(kChunk, i));
        ASSERT_EQ(a.registerBuffer(payloads[i].data(), kChunk), 0);
    }
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            for (int round = 0; round < 20; ++round) {
                TransferStatus status;
                a.transfer(TransferRequest::WRITE, payloads[i].data(), target,
                           reinterpret_cast<uint64_t>(b.pool()) + i * kChunk,
                           kChunk, &status);
                if (status.s != TransferStatusEnum::COMPLETED) ++failures;
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(failures.load(), 0);
    for (int i = 0; i < kThreads; ++i) {
        EXPECT_EQ(
            std::memcmp(b.pool() + i * kChunk, payloads[i].data(), kChunk), 0);
    }
}

// The local segment copies to raw addresses, so both sides must lie inside
// registered memory.
TEST_F(UbObmmTest, LocalSegmentRejectsUnregisteredRanges) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);
    std::vector<char> src(8192, 4), dst(8192, 0), outside(8192, 0);
    ASSERT_EQ(node.registerBuffer(src.data(), src.size()), 0);
    ASSERT_EQ(node.registerBuffer(dst.data(), 4096), 0);

    TransferStatus status;
    // Runs past the end of the registered destination.
    node.transfer(TransferRequest::WRITE, src.data(), LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(dst.data()), 8192, &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(dst[4096], 0);
    // Destination never registered.
    node.transfer(TransferRequest::WRITE, src.data(), LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(outside.data()), 4096, &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(outside[0], 0);
    // In range on both sides.
    node.transfer(TransferRequest::WRITE, src.data(), LOCAL_SEGMENT_ID,
                  reinterpret_cast<uint64_t>(dst.data()), 4096, &status);
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(dst[0], 4);
}

// Descriptors come from peers. A device a peer names is opened only through
// the mirror the deployment configured, even when the peer claims this host.
TEST_F(UbObmmTest, IgnoresDevicesThePeerMapDoesNotList) {
    TempDevice dev_a, dev_b, victim;
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.1:12002", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);

    // B republishes its buffer as living in a device it does not own.
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>(
        *b.metadata->getSegmentDescByID(LOCAL_SEGMENT_ID));
    desc->buffers.at(0).tseg = {ObmmSegmentToken{victim.path(), 0}.encode()};
    desc->rebuildBufferRangeIndex();
    ASSERT_EQ(b.metadata->addLocalSegment(LOCAL_SEGMENT_ID, "10.0.0.1:12002",
                                          std::move(desc)),
              0);
    ASSERT_EQ(b.metadata->updateLocalSegmentDesc(), 0);

    std::vector<char> payload(4096, 'z');
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.1:12002");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    std::vector<char> victim_bytes(4096);
    victim.read(0, victim_bytes.data(), victim_bytes.size());
    EXPECT_EQ(victim_bytes, std::vector<char>(4096, 0));
}

// OBMM posts only after the whole batch is sliced. When a later task fails
// at submit, the earlier task, already fully sliced, must still be copied and
// reported complete while only the failing task fails. Small slices and a
// tiny post watermark make the first task span many slices.
TEST_F(UbObmmTest, SubmitFailurePostsEarlierCompleteTasks) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    globalConfig().slice_size = 4096;
    globalConfig().fragment_limit = 0;
    globalConfig().max_wr = 1;
    globalConfig().num_jetty_per_ep = 1;
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");

    auto ok = pattern(64 << 10, 1);
    std::vector<char> unregistered(4096, 2);
    ASSERT_EQ(a.registerBuffer(ok.data(), ok.size()), 0);
    const uint64_t base = reinterpret_cast<uint64_t>(b.pool());
    // The second request fails at submit, after the first was fully sliced.
    Status submit;
    auto statuses = a.transferBatch(
        {makeRequest(TransferRequest::WRITE, ok.data(), target, base,
                     ok.size()),
         makeRequest(TransferRequest::WRITE, unregistered.data(), target,
                     base + ok.size(), unregistered.size())},
        &submit);
    EXPECT_TRUE(submit.IsAddressNotRegistered()) << submit.ToString();
    ASSERT_EQ(statuses.size(), 2u);
    EXPECT_EQ(statuses[0], TransferStatusEnum::COMPLETED);
    EXPECT_EQ(statuses[1], TransferStatusEnum::FAILED);
    EXPECT_EQ(std::memcmp(b.pool(), ok.data(), ok.size()), 0);
}

// A peer's buffer is checked against the size of the mirror actually mapped
// here, so a buffer published as running past the mirror's end is rejected
// instead of faulting. MC_UB_OBMM_DEV_SIZE only sizes the exported device.
TEST_F(UbObmmTest, RejectsBuffersBeyondTheMirror) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    // B republishes its pool as twice the size of the device.
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>(
        *b.metadata->getSegmentDescByID(LOCAL_SEGMENT_ID));
    desc->buffers.at(0).length = 2 * kDeviceSize;
    desc->rebuildBufferRangeIndex();
    ASSERT_EQ(b.metadata->addLocalSegment(LOCAL_SEGMENT_ID, "10.0.0.2:12001",
                                          std::move(desc)),
              0);
    ASSERT_EQ(b.metadata->updateLocalSegmentDesc(), 0);

    ScopedEnv size("MC_UB_OBMM_DEV_SIZE", std::to_string(4 * kDeviceSize));
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    ASSERT_EQ(a.install_rc, 0);
    std::vector<char> payload(4096, 5);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()) + kDeviceSize + 4096,
               payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

// A mirror the deployment pointed at the wrong device fails the exporter
// handshake, so nothing is copied into the memory it maps.
TEST_F(UbObmmTest, MirrorOfAnotherSizedDeviceFailsTheHandshake) {
    TempDevice dev_a, dev_b, wrong_mirror(kDeviceSize / 2);
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + wrong_mirror.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);

    std::vector<char> payload(4096, 'm');
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    std::vector<char> mirror_bytes(4096);
    wrong_mirror.read(0, mirror_bytes.data(), mirror_bytes.size());
    EXPECT_EQ(mirror_bytes, std::vector<char>(4096, 0));
}

// Without a reachable exporter the mirror cannot be checked, so the transfer
// fails instead of trusting the static map.
TEST_F(UbObmmTest, UnreachableExporterFailsTheTransfer) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
    network_->stop("10.0.0.2:12001");

    std::vector<char> payload(4096, 'u');
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
}

// The handshake daemon rejects a URMA peer up front, with a reason the peer
// logs, before it looks up any device.
TEST_F(UbObmmTest, HandshakeRejectsAPeerOfTheUrmaBackend) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);

    TransferMetadata::HandShakeDesc peer, local;
    peer.local_nic_path = "10.0.0.2:12001@urma0";
    peer.peer_nic_path = "10.0.0.1:12001@" + dev.path();
    EXPECT_EQ(node.transport->onSetupConnections(peer, local),
              ERR_REJECT_HANDSHAKE);
    EXPECT_NE(local.reply_msg.find("UB backend mismatch"), std::string::npos)
        << local.reply_msg;
}

// A URMA transport rejects an OBMM peer the same way. No URMA device is
// needed: the backend check runs before any device lookup.
TEST_F(UbObmmTest, UrmaHandshakeRejectsAPeerOfTheObmmBackend) {
    UbTransport urma(URMA_ENDPOINT);
    UbObmmTestPeer::setMetadata(urma,
                                std::make_shared<StoreBackedMetadata>(store_));
    TransferMetadata::HandShakeDesc peer, local;
    peer.payload = R"({"ub_backend":"obmm"})";
    peer.local_nic_path = "10.0.0.2:12001@/dev/obmm_shmdev1";
    peer.peer_nic_path = "10.0.0.1:12001@urma0";
    EXPECT_EQ(urma.onSetupConnections(peer, local), ERR_REJECT_HANDSHAKE);
    EXPECT_FALSE(ObmmContext::isObmmHandshake(local));
    EXPECT_FALSE(local.reply_msg.empty());
}

// The exporter confirms only the device it exports and reports its size.
TEST_F(UbObmmTest, HandshakeChecksTheRequestedDevice) {
    TempDevice dev;
    Node node(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(node.install_rc, 0);

    TransferMetadata::HandShakeDesc peer, local;
    peer.payload = R"({"ub_backend":"obmm"})";
    peer.local_nic_path = "10.0.0.2:12001@/dev/obmm_shmdev9";
    peer.peer_nic_path = "10.0.0.1:12001@/dev/obmm_shmdev_other";
    EXPECT_EQ(node.transport->onSetupConnections(peer, local),
              ERR_REJECT_HANDSHAKE);
    EXPECT_FALSE(local.reply_msg.empty());

    TransferMetadata::HandShakeDesc ok;
    peer.peer_nic_path = "10.0.0.1:12001@" + dev.path();
    ASSERT_EQ(node.transport->onSetupConnections(peer, ok), 0);
    EXPECT_TRUE(ok.reply_msg.empty());
    EXPECT_TRUE(ObmmContext::isObmmHandshake(ok));
    EXPECT_NE(ok.payload.find(std::to_string(kDeviceSize)), std::string::npos)
        << ok.payload;
}

// The backend is told apart by UB's own fields: the device eid of a segment
// and the payload of a handshake.
TEST(ObmmBackendMarkerTest, ReadsEidAndHandshakePayload) {
    TransferMetadata::SegmentDesc desc;
    desc.protocol = "ub";
    TransferMetadata::DeviceDesc device;
    device.name = "urma0";
    device.eid = "0000:0000:0000:0000:0000:0000:0100:0000";
    desc.devices.push_back(device);
    EXPECT_FALSE(ObmmContext::isObmmSegment(desc));
    device.name = "/dev/obmm_shmdev1";
    device.eid = "obmm:/dev/obmm_shmdev1";
    desc.devices.push_back(device);
    EXPECT_TRUE(ObmmContext::isObmmSegment(desc));
    desc.protocol = "rdma";
    EXPECT_FALSE(ObmmContext::isObmmSegment(desc));

    TransferMetadata::HandShakeDesc handshake;
    EXPECT_FALSE(ObmmContext::isObmmHandshake(handshake));
    handshake.payload = "not json";
    EXPECT_FALSE(ObmmContext::isObmmHandshake(handshake));
    handshake.payload = R"({"ub_backend":"urma"})";
    EXPECT_FALSE(ObmmContext::isObmmHandshake(handshake));
    handshake.payload = R"({"ub_backend":"obmm","device_size":1})";
    EXPECT_TRUE(ObmmContext::isObmmHandshake(handshake));
}

// installTransport("ub") constructs UbTransport() and relies on install() to
// reject an unknown MC_UB_BACKEND.
TEST_F(UbObmmTest, DefaultConstructedTransportRejectsAnUnknownBackend) {
    ScopedEnv backend("MC_UB_BACKEND", "shm");
    UbTransport transport;
    std::string name = "10.0.0.1:12001";
    EXPECT_EQ(
        transport.install(name, std::make_shared<StoreBackedMetadata>(store_),
                          std::make_shared<Topology>()),
        ERR_INVALID_ARGUMENT);
}

// Store allocates protocol "ub" memory with ub_allocate_memory(); under the
// OBMM backend that memory comes from the exported device.
TEST(UbAllocatorObmmTest, AllocatesFromTheExportedDevice) {
    TempDevice dev;
    ScopedEnv backend("MC_UB_BACKEND", "obmm");
    ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", dev.path());

    char* first = static_cast<char*>(ub_allocate_memory(4096, 1 << 20));
    ASSERT_NE(first, nullptr);
    char* second = static_cast<char*>(ub_allocate_memory(2 << 20, 2 << 20));
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(second) % (2 << 20), 0u);
    EXPECT_TRUE(second >= first + (1 << 20) || second + (2 << 20) <= first);

    // The first bytes of the device hold its header, which names this
    // process as the owner; the first allocation follows it.
    obmm::DeviceHeader header{};
    dev.read(0, &header, sizeof(header));
    EXPECT_TRUE(obmm::validDeviceHeader(header));
    EXPECT_EQ(header.pid, getpid());
    auto data = pattern(4096, 9);
    std::memcpy(first, data.data(), data.size());
    std::vector<char> on_device(data.size());
    dev.read(obmm::kDeviceHeaderSize, on_device.data(), on_device.size());
    EXPECT_EQ(on_device, data);

    // No DRAM fallback once the device is full.
    EXPECT_EQ(ub_allocate_memory(4096, kDeviceSize), nullptr);

    // Freed ranges coalesce, so the whole device can be handed out again.
    ub_free_memory(first);
    ub_free_memory(second);
    void* whole =
        ub_allocate_memory(4096, kDeviceSize - obmm::kDeviceHeaderSize);
    EXPECT_NE(whole, nullptr);
    ub_free_memory(whole);
}

TEST(UbAllocatorObmmTest, FailsWithoutADevicePath) {
    ScopedEnv backend("MC_UB_BACKEND", "obmm");
    ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", "");
    EXPECT_EQ(ub_allocate_memory(4096, 4096), nullptr);
}

// The Store path end to end: memory from ub_allocate_memory() is published
// with its device offset and a peer writes it through its mirror, although
// the allocator, the transport and the peer each map the device separately.
TEST_F(UbObmmTest, PeerReachesMemoryFromTheUbAllocator) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);

    char* segment = nullptr;
    {
        ScopedEnv backend("MC_UB_BACKEND", "obmm");
        ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", dev_b.path());
        // Skip a range first so the segment does not start at offset 0.
        void* skipped = ub_allocate_memory(4096, 1 << 20);
        ASSERT_NE(skipped, nullptr);
        segment = static_cast<char*>(ub_allocate_memory(4096, 1 << 20));
        ub_free_memory(skipped);
    }
    ASSERT_NE(segment, nullptr);
    ASSERT_EQ(b.registerBuffer(segment, 1 << 20), 0);

    StoreBackedMetadata reader(store_);
    auto desc = reader.getSegmentDesc("10.0.0.2:12001");
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 1u);
    auto token = ObmmSegmentToken::parse(desc->buffers[0].tseg.at(0));
    ASSERT_TRUE(token.has_value());
    // The skipped range and the segment follow the device header.
    EXPECT_EQ(token->offset, (uint64_t{1} << 20) + obmm::kDeviceHeaderSize);

    auto payload = pattern(8192, 4);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    EXPECT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         reinterpret_cast<uint64_t>(segment) + 4096,
                         payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(std::memcmp(segment + 4096, payload.data(), payload.size()), 0);
    ub_free_memory(segment);
}

// A reader on the same host reaches the device another process exports
// through the peer map entry that names it as its own mirror; a device is
// never opened because a peer merely names it.
TEST_F(UbObmmTest, SameHostPeerIsReachedThroughThePeerMap) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.1:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.1:12002", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);

    auto payload = pattern(8192, 7);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.1:12002");
    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         reinterpret_cast<uint64_t>(b.pool() + 4096),
                         payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(std::memcmp(b.pool() + 4096, payload.data(), payload.size()), 0);
    // The header of the peer's device is not part of its buffers.
    EXPECT_EQ(network_->handshakes(), 1);
}

// A device belongs to one process. A second process that names the same
// device in MC_UB_OBMM_DEV_PATH gets an error from the allocator and from
// the transport instead of memory that overlaps the owner's, and the header
// of the owner stays untouched. The second process is a forked child, so
// that the first one keeps its flock.
TEST_F(UbObmmTest, SecondProcessCannotExportTheDevice) {
    TempDevice dev;
    Node owner(store_, network_, "10.0.0.1:12001", dev.path());
    ASSERT_EQ(owner.install_rc, 0);
    void* allocation = nullptr;
    {
        ScopedEnv backend("MC_UB_BACKEND", "obmm");
        ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", dev.path());
        allocation = ub_allocate_memory(4096, 1 << 20);
    }
    ASSERT_NE(allocation, nullptr);

    const pid_t child = fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
        ScopedEnv backend("MC_UB_BACKEND", "obmm");
        ScopedEnv dev_path("MC_UB_OBMM_DEV_PATH", dev.path());
        bool rejected = ub_allocate_memory(4096, 1 << 20) == nullptr;
        UbTransport transport(OBMM_ENDPOINT);
        std::string name = "10.0.0.1:12002";
        rejected &= transport.install(
                        name, std::make_shared<StoreBackedMetadata>(store_),
                        std::make_shared<Topology>()) != 0;
        _exit(rejected ? 0 : 1);
    }
    int status = 0;
    ASSERT_EQ(waitpid(child, &status, 0), child);
    EXPECT_TRUE(WIFEXITED(status)) << status;
    EXPECT_EQ(WEXITSTATUS(status), 0);

    obmm::DeviceHeader header{};
    dev.read(0, &header, sizeof(header));
    ASSERT_TRUE(obmm::validDeviceHeader(header));
    EXPECT_EQ(header.pid, getpid());
    ub_free_memory(allocation);
}

// After the exporter restarts, a reader that still holds the old descriptor
// must not read or write the memory it names: the device header tells that
// the exporter changed, the copies fail, and the next transfer follows the
// descriptor the restarted exporter published, without a forced refresh.
TEST_F(UbObmmTest, StaleDescriptorFailsAfterExporterRestart) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    ASSERT_EQ(a.install_rc, 0);
    auto payload = pattern(64 << 10, 1);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);

    uint64_t buffer_addr = 0;
    {
        Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
        ASSERT_EQ(b.install_rc, 0);
        buffer_addr = reinterpret_cast<uint64_t>(b.pool());
        ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
        auto target = a.transport->getSegmentID("10.0.0.2:12001");
        std::fill(payload.begin(), payload.end(), 'x');
        TransferStatus status;
        ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                             buffer_addr, payload.size(), &status),
                  Status::OK());
        ASSERT_EQ(status.s, TransferStatusEnum::COMPLETED);
    }

    // The restarted exporter publishes the same address range, now backed
    // by the device at offset 4 MiB.
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(b.install_rc, 0);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>(
        *b.metadata->getSegmentDescByID(LOCAL_SEGMENT_ID));
    TransferMetadata::BufferDesc moved;
    moved.name = "cpu:0";
    moved.addr = buffer_addr;
    moved.length = 1 << 20;
    moved.tseg.push_back(ObmmSegmentToken{dev_b.path(), 4 << 20}.encode());
    desc->buffers = {moved};
    desc->rebuildBufferRangeIndex();
    ASSERT_EQ(b.metadata->addLocalSegment(LOCAL_SEGMENT_ID, "10.0.0.2:12001",
                                          std::move(desc)),
              0);
    ASSERT_EQ(b.metadata->updateLocalSegmentDesc(), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const size_t kOldOffset = obmm::kDeviceHeaderSize;

    // WRITE through the stale descriptor: fails and leaves the old memory.
    std::fill(payload.begin(), payload.end(), 'y');
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target, buffer_addr,
               payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    std::vector<char> bytes(4096);
    dev_b.read(kOldOffset, bytes.data(), bytes.size());
    EXPECT_EQ(bytes, std::vector<char>(4096, 'x'));
    dev_b.read(4 << 20, bytes.data(), bytes.size());
    EXPECT_EQ(bytes, std::vector<char>(4096, 0));

    // READ through the stale descriptor: fails and leaves the buffer alone.
    std::vector<char> back(payload.size(), 'r');
    ASSERT_EQ(a.registerBuffer(back.data(), back.size()), 0);
    a.transfer(TransferRequest::READ, back.data(), target, buffer_addr,
               back.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(back, std::vector<char>(payload.size(), 'r'));

    // The transfers after that follow the republished descriptor.
    auto fresh = pattern(64 << 10, 2);
    std::memcpy(b.at(4 << 20), fresh.data(), fresh.size());
    ASSERT_EQ(a.transfer(TransferRequest::READ, back.data(), target,
                         buffer_addr, back.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(back, fresh);

    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         buffer_addr, payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    dev_b.read(4 << 20, bytes.data(), bytes.size());
    EXPECT_EQ(bytes, std::vector<char>(4096, 'y'));
    dev_b.read(kOldOffset, bytes.data(), bytes.size());
    EXPECT_EQ(bytes, std::vector<char>(4096, 'x'));
}

// A mirror of another device of the same size passes the size check of the
// handshake; its header, which carries the boot ID of another exporter,
// does not.
TEST_F(UbObmmTest, MirrorOfAnotherDeviceOfTheSameSizeIsRejected) {
    TempDevice dev_a, dev_b, dev_c;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_c.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    Node c(store_, network_, "10.0.0.3:12001", dev_c.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(c.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
    const size_t mappings = mappingCount(dev_c.path());

    std::vector<char> payload(4096, 'm');
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    std::vector<char> mirror_bytes(4096);
    dev_c.read(obmm::kDeviceHeaderSize, mirror_bytes.data(),
               mirror_bytes.size());
    EXPECT_EQ(mirror_bytes, std::vector<char>(4096, 0));
    // The mirror is not kept after the rejected handshake.
    EXPECT_EQ(mappingCount(dev_c.path()), mappings);
}

// The exporter loses the memory behind a mirror while the reader copies
// from it. The copy fails instead of ending the reader with SIGBUS, and
// the mapping is dropped.
TEST_F(UbObmmTest, LostMirrorMemoryFailsTheCopy) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    ScopedEnv threads("MC_UB_OBMM_COPY_THREADS", "1");
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto payload = pattern(200 << 10, 4);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const uint64_t dest = reinterpret_cast<uint64_t>(b.pool()) + (2 << 20);
    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target, dest,
                         payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);

    // Everything past the header page of the exporter's device is gone.
    dev_b.truncate(obmm::kDeviceHeaderSize);
    a.transfer(TransferRequest::WRITE, payload.data(), target, dest,
               payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    std::vector<char> back(payload.size(), 'r');
    ASSERT_EQ(a.registerBuffer(back.data(), back.size()), 0);
    a.transfer(TransferRequest::READ, back.data(), target, dest, back.size(),
               &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(back, std::vector<char>(payload.size(), 'r'));
}

// The same with the copy split across the copy threads: a fault in a worker
// thread fails the copy as well.
TEST_F(UbObmmTest, LostMirrorMemoryFailsTheParallelCopy) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    ScopedEnv threads("MC_UB_OBMM_COPY_THREADS", "4");
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto payload = pattern(3 << 20, 6);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const uint64_t dest = reinterpret_cast<uint64_t>(b.pool()) + (1 << 20);
    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target, dest,
                         payload.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    size_t jobs = UbObmmTestPeer::parallelCopies(*a.transport);
    EXPECT_EQ(jobs, 1u);

    dev_b.truncate(1 << 20);
    a.transfer(TransferRequest::WRITE, payload.data(), target, dest,
               payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(UbObmmTestPeer::parallelCopies(*a.transport), jobs + 1);
}

// Copies in progress do not hold the registration lock: a registration
// submitted while four threads copy completes without waiting for them.
TEST_F(UbObmmTest, RegistrationIsNotHeldUpByCopies) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");

    constexpr int kThreads = 4;
    constexpr size_t kChunk = 512 << 10;
    std::vector<std::vector<char>> payloads;
    for (int i = 0; i < kThreads; ++i) {
        payloads.push_back(pattern(kChunk, i));
        ASSERT_EQ(a.registerBuffer(payloads[i].data(), kChunk), 0);
    }
    std::atomic<bool> stop{false};
    std::atomic<int> failures{0};
    std::vector<std::thread> threads;
    // Bounded, so that a registration that waits for the traffic (what the
    // copy lock used to cause) ends the test with a failure, not a hang.
    constexpr int kRounds = 4000;
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            for (int round = 0; round < kRounds; ++round) {
                if (stop.load(std::memory_order_relaxed)) return;
                TransferStatus status;
                a.transfer(TransferRequest::WRITE, payloads[i].data(), target,
                           reinterpret_cast<uint64_t>(b.pool()) + i * kChunk,
                           kChunk, &status);
                if (status.s != TransferStatusEnum::COMPLETED) ++failures;
            }
        });
    }
    std::vector<char> late(4096);
    const auto begin = std::chrono::steady_clock::now();
    ASSERT_EQ(a.registerBuffer(late.data(), late.size()), 0);
    const auto elapsed = std::chrono::steady_clock::now() - begin;
    stop.store(true, std::memory_order_relaxed);
    for (auto& thread : threads) thread.join();
    EXPECT_EQ(failures.load(), 0);
    // With the lock held for the whole copy this waited for the traffic to
    // end, around ten seconds.
    EXPECT_LT(elapsed, std::chrono::seconds(2))
        << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed)
               .count()
        << " ms";
}

// With the default settings a request of at least 1 MiB is copied by the
// copy threads although it was cut into slices of slice_size.
TEST_F(UbObmmTest, DefaultSettingsSplitLargeRequestsAcrossCopyThreads) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), b.pool_size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    ASSERT_TRUE(UbObmmTestPeer::hasCopyPool(*a.transport));
    ASSERT_LT(globalConfig().slice_size, size_t{1} << 20);

    auto small = pattern(64 << 10, 1);
    auto large = pattern(3 << 20, 2);
    ASSERT_EQ(a.registerBuffer(small.data(), small.size()), 0);
    ASSERT_EQ(a.registerBuffer(large.data(), large.size()), 0);
    const uint64_t base = reinterpret_cast<uint64_t>(b.pool());
    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, small.data(), target, base,
                         small.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(UbObmmTestPeer::parallelCopies(*a.transport), 0u);

    ASSERT_EQ(a.transfer(TransferRequest::WRITE, large.data(), target,
                         base + (1 << 20), large.size(), &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(UbObmmTestPeer::parallelCopies(*a.transport), 1u);
    std::vector<char> on_device(large.size());
    dev_b.read(obmm::kDeviceHeaderSize + (1 << 20), on_device.data(),
               on_device.size());
    EXPECT_EQ(on_device, large);
}

// A submit to an address outside every buffer of the target refreshes the
// descriptor at most once per cooldown, so repeated submits cost a bounded
// number of handshakes.
TEST_F(UbObmmTest, RepeatedSubmitsToAnUncoveredAddressHandshakeOnce) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    // The exporter registers the first MiB of its device only.
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
    auto payload = pattern(4096, 3);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    ASSERT_EQ(network_->handshakes(), 0);

    const uint64_t uncovered = reinterpret_cast<uint64_t>(b.pool()) + (6 << 20);
    for (int i = 0; i < 20; ++i) {
        TransferStatus status;
        a.transfer(TransferRequest::WRITE, payload.data(), target, uncovered,
                   payload.size(), &status);
        EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    }
    // One handshake for the cached descriptor, and at most one for the
    // descriptor the first submit fetched: before, every submit fetched the
    // descriptor and asked again.
    EXPECT_LE(network_->handshakes(), 2);
}

// A handshake that fails releases the mirror it was for, so the deployment
// can unimport the device; once the exporter answers again, the next
// transfer maps it anew and completes.
TEST_F(UbObmmTest, FailedHandshakeReleasesTheMirror) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
    auto payload = pattern(4096, 8);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const size_t before = mappingCount(dev_b.path());

    network_->stop("10.0.0.2:12001");
    TransferStatus status;
    a.transfer(TransferRequest::WRITE, payload.data(), target,
               reinterpret_cast<uint64_t>(b.pool()), payload.size(), &status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(mappingCount(dev_b.path()), before);

    network_->serve("10.0.0.2:12001", b.transport.get());
    bool completed = false;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!completed && std::chrono::steady_clock::now() < deadline) {
        // A target that could not be resolved is tried again after the
        // cooldown; polling keeps the test free of fixed sleeps.
        a.transfer(TransferRequest::WRITE, payload.data(), target,
                   reinterpret_cast<uint64_t>(b.pool()), payload.size(),
                   &status);
        completed = status.s == TransferStatusEnum::COMPLETED;
    }
    EXPECT_TRUE(completed);
    EXPECT_EQ(std::memcmp(b.pool(), payload.data(), payload.size()), 0);
}

// A mirror that no transfer used for the idle time is unmapped.
TEST_F(UbObmmTest, ReleasesMirrorsThatStayIdle) {
    TempDevice dev_a, dev_b;
    ScopedEnv peer_map("MC_UB_OBMM_PEER_MAP",
                       "10.0.0.2:" + dev_b.path() + "=" + dev_b.path());
    ScopedEnv idle("MC_UB_OBMM_MAPPING_IDLE_SECONDS", "1");
    Node a(store_, network_, "10.0.0.1:12001", dev_a.path());
    Node b(store_, network_, "10.0.0.2:12001", dev_b.path());
    ASSERT_EQ(a.install_rc, 0);
    ASSERT_EQ(b.install_rc, 0);
    ASSERT_EQ(b.registerBuffer(b.pool(), 1 << 20), 0);
    auto payload = pattern(4096, 9);
    ASSERT_EQ(a.registerBuffer(payload.data(), payload.size()), 0);
    auto target = a.transport->getSegmentID("10.0.0.2:12001");
    const size_t before = mappingCount(dev_b.path());

    TransferStatus status;
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         reinterpret_cast<uint64_t>(b.pool()), payload.size(),
                         &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(mappingCount(dev_b.path()), before + 1);

    // The sweep runs at the start of a submit; this one copies DRAM only.
    std::vector<char> local(4096, 1), received(4096, 0);
    ASSERT_EQ(a.registerBuffer(local.data(), local.size()), 0);
    ASSERT_EQ(a.registerBuffer(received.data(), received.size()), 0);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (mappingCount(dev_b.path()) != before &&
           std::chrono::steady_clock::now() < deadline) {
        a.transfer(TransferRequest::WRITE, local.data(), LOCAL_SEGMENT_ID,
                   reinterpret_cast<uint64_t>(received.data()), local.size(),
                   &status);
    }
    EXPECT_EQ(mappingCount(dev_b.path()), before);

    // The mirror is mapped again when a transfer needs it.
    ASSERT_EQ(a.transfer(TransferRequest::WRITE, payload.data(), target,
                         reinterpret_cast<uint64_t>(b.pool()), payload.size(),
                         &status),
              Status::OK());
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(mappingCount(dev_b.path()), before + 1);
}

}  // namespace
}  // namespace mooncake
