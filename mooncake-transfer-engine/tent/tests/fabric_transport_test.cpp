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

// End-to-end tests for the TENT fabric transport on libfabric's tcp;ofi_rxm
// provider, so they run on any Linux host with libfabric installed. A forked
// server process registers a buffer; the client WRITEs a pattern into it and
// READs it back over the fabric transport only. Set
// MC_FABRIC_TEST_PROVIDER=efa to run the same cases on EFA hardware.

#include <gtest/gtest.h>
#include <rdma/fabric.h>
#include <rdma/fi_endpoint.h>
#include <rdma/fi_eq.h>
#include <rdma/fi_errno.h>
#include <rdma/fi_rma.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/common/utils/os.h"
#include "tent/transfer_engine.h"
#include "tent/transport/fabric/fabric_transport.h"

namespace mooncake {
namespace tent {

// Keep the real registration, planner, posting and completion accounting.
// Only provider handles and worker scheduling are test-owned.
class FabricContextTestPeer {
   public:
    static void configure(FabricContext& context, fid_domain* domain,
                          fid_ep* ep, fid_av* av, fid_cq* cq) {
        context.domain_ = domain;
        context.ep_ = ep;
        context.av_ = av;
        context.cq_ = cq;
        context.credits_ = 8;
        context.name_ = "fake-fabric-nic";
    }

    static void progress(FabricContext& context) {
        {
            std::lock_guard<std::mutex> guard(context.queue_mutex_);
            context.pending_.insert(context.pending_.end(),
                                    context.queue_.begin(),
                                    context.queue_.end());
            context.queue_.clear();
            context.queue_nonempty_.store(false, std::memory_order_release);
        }
        context.postPending(getCurrentTimeInNano());
        context.pollCompletions();
    }
};

class FabricTransportTestPeer {
   public:
    static std::shared_ptr<FabricLocalBuffer> buffer(FabricTransport& transport,
                                                     uint64_t addr) {
        std::shared_lock<std::shared_mutex> guard(transport.buffers_mutex_);
        auto it = transport.buffers_.find(addr);
        return it == transport.buffers_.end() ? nullptr : it->second;
    }

    static void configure(FabricTransport& transport,
                          std::shared_ptr<ControlService> metadata,
                          std::unique_ptr<FabricContext> context) {
        transport.metadata_ = std::move(metadata);
        transport.contexts_.push_back(std::move(context));
        transport.profile_ = findFabricProfile("tcp");
        transport.slice_size_ = 4096;
        // Report active reservations immediately; no timing-based test gate.
        transport.params_.quiesce_timeout_ms = 0;
        transport.installed_ = true;
    }

    static void close(FabricTransport& transport) {
        transport.closeContexts();
        transport.installed_ = false;
        transport.metadata_.reset();
    }
};

namespace {

// A READ is accepted at post time, but DMA and its CQ entry are withheld until
// the test explicitly enables completion. No transport method is mocked.
class FakeFabricProvider {
   public:
    static constexpr size_t kLength = 4096;
    std::vector<uint8_t> local = std::vector<uint8_t>(kLength, 0);
    std::vector<uint8_t> remote = std::vector<uint8_t>(kLength, 0x5a);
    std::function<bool()> on_insert;
    std::function<bool()> on_register;
    bool completions_enabled = false;
    bool removal_succeeded = false;
    size_t posts_after_remove_ok = 0;

    FakeFabricProvider() {
        fid_ops_.size = sizeof(fid_ops_);
        fid_ops_.close = [](fid*) { return 0; };
        mr_ops_.size = sizeof(mr_ops_);
        mr_ops_.reg = registerMemory;
        av_ops_.size = sizeof(av_ops_);
        av_ops_.insert = insertAddress;
        rma_ops_.size = sizeof(rma_ops_);
        rma_ops_.read = postRead;
        cq_ops_.size = sizeof(cq_ops_);
        cq_ops_.read = readCompletion;
        domain_.fid.fclass = FI_CLASS_DOMAIN;
        domain_.fid.context = this;
        domain_.fid.ops = &fid_ops_;
        domain_.mr = &mr_ops_;
        ep_.fid.fclass = FI_CLASS_EP;
        ep_.fid.context = this;
        ep_.fid.ops = &fid_ops_;
        ep_.rma = &rma_ops_;
        av_.fid.fclass = FI_CLASS_AV;
        av_.fid.context = this;
        av_.fid.ops = &fid_ops_;
        av_.ops = &av_ops_;
        cq_.fid.fclass = FI_CLASS_CQ;
        cq_.fid.context = this;
        cq_.fid.ops = &fid_ops_;
        cq_.ops = &cq_ops_;
        for (size_t i = 0; i < mrs_.size(); ++i) {
            auto& mr = mrs_[i];
            mr.fid.fclass = FI_CLASS_MR;
            mr.fid.context = this;
            mr.fid.ops = &fid_ops_;
            mr.mem_desc = &mr;
            mr.key = 17 + i;
        }
    }

    std::unique_ptr<FabricContext> makeContext() {
        auto context = std::make_unique<FabricContext>();
        FabricContextTestPeer::configure(*context, &domain_, &ep_, &av_, &cq_);
        return context;
    }

   private:
    struct PendingRead {
        void* local;
        size_t length;
        void* context;
    };

    static int registerMemory(fid* domain, const void* buffer, size_t length,
                              uint64_t access, uint64_t offset, uint64_t,
                              uint64_t flags, fid_mr** mr, void*) {
        auto& self = *static_cast<FakeFabricProvider*>(domain->context);
        const uint64_t required =
            FI_READ | FI_WRITE | FI_REMOTE_READ | FI_REMOTE_WRITE;
        if (buffer != self.local.data() || length != kLength ||
            access != required || offset != 0 || flags != 0)
            return -FI_EINVAL;
        const size_t index = self.next_mr_.fetch_add(1);
        if (index >= self.mrs_.size()) return -FI_ENOSPC;
        if (self.on_register && !self.on_register()) return -FI_ECANCELED;
        *mr = &self.mrs_[index];
        return 0;
    }

    static int insertAddress(fid_av* av, const void*, size_t count,
                             fi_addr_t* address, uint64_t flags, void*) {
        auto& self = *static_cast<FakeFabricProvider*>(av->fid.context);
        if (count != 1 || flags != 0) return -FI_EINVAL;
        if (self.on_insert && !self.on_insert()) return -FI_ECANCELED;
        *address = 1;
        return 1;
    }

    static ssize_t postRead(fid_ep* ep, void* buffer, size_t length, void* desc,
                            fi_addr_t peer, uint64_t address, uint64_t key,
                            void* context) {
        auto& self = *static_cast<FakeFabricProvider*>(ep->fid.context);
        const bool known_desc = std::any_of(
            self.mrs_.begin(), self.mrs_.end(),
            [desc](const fid_mr& mr) { return desc == mr.mem_desc; });
        if (buffer != self.local.data() || length != kLength || !known_desc ||
            peer != 1 ||
            address != reinterpret_cast<uint64_t>(self.remote.data()) ||
            key != 41)
            return -FI_EINVAL;
        if (self.removal_succeeded) ++self.posts_after_remove_ok;
        self.reads_.push_back({buffer, length, context});
        return 0;
    }

    static ssize_t readCompletion(fid_cq* cq, void* buffer, size_t count) {
        auto& self = *static_cast<FakeFabricProvider*>(cq->fid.context);
        if (!self.completions_enabled || self.reads_.empty()) return -FI_EAGAIN;
        if (!count) return -FI_EINVAL;
        const auto read = self.reads_.front();
        self.reads_.erase(self.reads_.begin());
        std::memcpy(read.local, self.remote.data(), read.length);
        static_cast<fi_cq_entry*>(buffer)->op_context = read.context;
        return 1;
    }

    fi_ops fid_ops_{};
    fi_ops_mr mr_ops_{};
    fi_ops_av av_ops_{};
    fi_ops_rma rma_ops_{};
    fi_ops_cq cq_ops_{};
    fid_domain domain_{};
    fid_ep ep_{};
    fid_av av_{};
    fid_cq cq_{};
    std::array<fid_mr, 3> mrs_{};
    std::atomic<size_t> next_mr_{0};
    std::vector<PendingRead> reads_;
};

class FabricBufferLifetimeTest : public ::testing::Test {
   protected:
    void SetUp() override {
        metadata_ =
            std::make_shared<ControlService>("p2p", "P2PHANDSHAKE", nullptr);
        auto context = provider_.makeContext();
        context_ = context.get();
        FabricTransportTestPeer::configure(transport_, metadata_,
                                           std::move(context));
        source_.addr = reinterpret_cast<uint64_t>(provider_.local.data());
        source_.length = FakeFabricProvider::kLength;
        source_.location = "cpu:0";
        ASSERT_TRUE(transport_.addMemoryBuffer(source_, MemoryOptions{}).ok());
        ASSERT_TRUE(transport_.tracksLocalBuffer(source_));

        FabricPeerAttr peer;
        peer.provider = "tcp";
        peer.virt_addr = true;
        peer.nics.push_back({"fake-fabric-nic", "fake-peer-address", -1});
        FabricBufferAttr buffer;
        buffer.chunks.push_back(
            {0, FakeFabricProvider::kLength, {0}, {41}, {}});
        ASSERT_TRUE(metadata_->segmentManager()
                        .updateLocal([&](SegmentDesc& desc) -> Status {
                            desc.type = SegmentType::Memory;
                            auto& memory =
                                std::get<MemorySegmentDesc>(desc.detail);
                            memory.transport_attrs[static_cast<int>(FABRIC)] =
                                encodeFabricPeerAttr(peer);
                            BufferDesc target;
                            target.addr = reinterpret_cast<uint64_t>(
                                provider_.remote.data());
                            target.length = FakeFabricProvider::kLength;
                            target.location = "cpu:0";
                            target.transports.push_back(FABRIC);
                            target.transport_attrs[FABRIC] =
                                encodeFabricBufferAttr(buffer);
                            memory.buffers = {target};
                            return Status::OK();
                        })
                        .ok());
        ASSERT_TRUE(transport_.allocateSubBatch(batch_, 1).ok());
    }

    void TearDown() override {
        FabricTransportTestPeer::close(transport_);
        if (batch_) {
            EXPECT_TRUE(transport_.freeSubBatch(batch_).ok());
        }
    }

    Request readRequest() {
        Request request{};
        request.opcode = Request::READ;
        request.source = provider_.local.data();
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset =
            reinterpret_cast<uint64_t>(provider_.remote.data());
        request.length = FakeFabricProvider::kLength;
        return request;
    }

    void completeRead() {
        provider_.completions_enabled = true;
        FabricContextTestPeer::progress(*context_);
        TransferStatus status;
        ASSERT_TRUE(transport_.getTransferStatus(batch_, 0, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_EQ(status.transferred_bytes, FakeFabricProvider::kLength);
        EXPECT_EQ(provider_.local, provider_.remote);
    }

    void checkRegistrationRace(bool retire_before_commit);

    FakeFabricProvider provider_;
    FabricTransport transport_;
    std::shared_ptr<ControlService> metadata_;
    FabricContext* context_ = nullptr;
    BufferDesc source_;
    Transport::SubBatchRef batch_ = nullptr;
};

TEST_F(FabricBufferLifetimeTest, PlanningCannotPostAfterSuccessfulRemove) {
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> resume;
    auto resume_future = resume.get_future().share();
    provider_.on_insert = [&] {
        // fi_av_insert is after buffer lookup but before task commit/post.
        entered.set_value();
        const auto resumed = resume_future.wait_for(std::chrono::seconds(5));
        EXPECT_EQ(resumed, std::future_status::ready);
        return resumed == std::future_status::ready;
    };
    auto submit = std::async(std::launch::async, [&] {
        return transport_.submitTransferTasks(batch_, {readRequest()});
    });
    const auto reached = entered_future.wait_for(std::chrono::seconds(5));
    if (reached != std::future_status::ready) {
        resume.set_value();
        const auto status = submit.get();
        FAIL() << "planner did not reach the AV gate: " << status.ToString();
    }
    const auto removed = transport_.removeMemoryBuffer(source_);
    provider_.removal_succeeded = removed.ok();
    resume.set_value();
    const auto submitted = submit.get();
    provider_.on_insert = {};
    if (removed.ok()) {
        EXPECT_FALSE(submitted.ok())
            << "remove returned OK while a planner could still accept a READ";
        EXPECT_EQ(batch_->size(), 0u);
    }
    FabricContextTestPeer::progress(*context_);
    EXPECT_EQ(provider_.posts_after_remove_ok, 0u)
        << "provider DMA posted after local memory was reported reusable";
    if (submitted.ok()) completeRead();
    EXPECT_TRUE(transport_.removeMemoryBuffer(source_).ok());
}

TEST_F(FabricBufferLifetimeTest, RetiringBufferRejectsNewRegistration) {
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {readRequest()}).ok());
    FabricContextTestPeer::progress(*context_);
    EXPECT_FALSE(transport_.removeMemoryBuffer(source_).ok());

    Transport::SubBatchRef next = nullptr;
    ASSERT_TRUE(transport_.allocateSubBatch(next, 1).ok());
    EXPECT_FALSE(transport_.submitTransferTasks(next, {readRequest()}).ok());
    EXPECT_EQ(next->size(), 0u);
    EXPECT_TRUE(transport_.freeSubBatch(next).ok());
    provider_.on_register = [] {
        ADD_FAILURE() << "a retiring address must not reach MR registration";
        return true;
    };
    EXPECT_FALSE(transport_.addMemoryBuffer(source_, MemoryOptions{}).ok())
        << "registration must not bypass a retiring active generation";
    provider_.on_register = {};

    completeRead();
    EXPECT_TRUE(transport_.removeMemoryBuffer(source_).ok());
    EXPECT_TRUE(transport_.addMemoryBuffer(source_, MemoryOptions{}).ok());
}

TEST_F(FabricBufferLifetimeTest, CompletionReleasesReservationOnlyOnce) {
    const auto buffer =
        FabricTransportTestPeer::buffer(transport_, source_.addr);
    ASSERT_NE(buffer, nullptr);
    ASSERT_TRUE(transport_.submitTransferTasks(batch_, {readRequest()}).ok());
    completeRead();
    EXPECT_EQ(buffer->active.load(), 0u)
        << "completion must release the reservation before the batch is freed";
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    EXPECT_EQ(buffer->active.load(), 0u)
        << "destroying a completed task must not decrement active again";
    EXPECT_TRUE(transport_.removeMemoryBuffer(source_).ok());
}

TEST_F(FabricBufferLifetimeTest, BatchRollbackReleasesAllReservations) {
    ASSERT_TRUE(transport_.freeSubBatch(batch_).ok());
    ASSERT_TRUE(transport_.allocateSubBatch(batch_, 2).ok());
    const auto buffer =
        FabricTransportTestPeer::buffer(transport_, source_.addr);
    ASSERT_NE(buffer, nullptr);
    size_t resolved_peers = 0;
    provider_.on_insert = [&] {
        ++resolved_peers;
        EXPECT_EQ(buffer->active.load(), 1u);
        return true;
    };
    auto invalid = readRequest();
    invalid.target_offset += 2 * FakeFabricProvider::kLength;
    const auto submitted =
        transport_.submitTransferTasks(batch_, {readRequest(), invalid});
    provider_.on_insert = {};
    EXPECT_TRUE(submitted.IsNeedsRefreshCache()) << submitted.ToString();
    EXPECT_EQ(resolved_peers, 1u);
    EXPECT_EQ(buffer->active.load(), 0u);
    EXPECT_EQ(batch_->size(), 0u);
    EXPECT_EQ(context_->inflight(), 0u);
    provider_.completions_enabled = true;
    FabricContextTestPeer::progress(*context_);
    EXPECT_EQ(provider_.local,
              std::vector<uint8_t>(FakeFabricProvider::kLength, 0));
    EXPECT_TRUE(transport_.removeMemoryBuffer(source_).ok());
}

void FabricBufferLifetimeTest::checkRegistrationRace(
    bool retire_before_commit) {
    ASSERT_TRUE(transport_.removeMemoryBuffer(source_).ok());
    std::promise<void> entered;
    auto entered_future = entered.get_future();
    std::promise<void> resume;
    auto resume_future = resume.get_future().share();
    std::atomic<int> registrations{0};
    provider_.on_register = [&] {
        if (registrations.fetch_add(1) != 0) return true;
        entered.set_value();
        const auto resumed = resume_future.wait_for(std::chrono::seconds(5));
        EXPECT_EQ(resumed, std::future_status::ready);
        return resumed == std::future_status::ready;
    };
    auto first_desc = source_;
    auto first = std::async(std::launch::async, [&] {
        return transport_.addMemoryBuffer(first_desc, MemoryOptions{});
    });
    const auto reached = entered_future.wait_for(std::chrono::seconds(5));
    if (reached != std::future_status::ready) {
        resume.set_value();
        const auto status = first.get();
        FAIL() << "registration did not reach MR gate: " << status.ToString();
    }
    EXPECT_TRUE(transport_.addMemoryBuffer(source_, MemoryOptions{}).ok());
    const auto admitted =
        FabricTransportTestPeer::buffer(transport_, source_.addr);
    EXPECT_TRUE(transport_.submitTransferTasks(batch_, {readRequest()}).ok());
    if (retire_before_commit) {
        EXPECT_FALSE(transport_.removeMemoryBuffer(source_).ok());
    }
    resume.set_value();
    const auto committed = first.get();
    provider_.on_register = {};
    if (retire_before_commit) {
        EXPECT_FALSE(committed.ok());
        EXPECT_EQ(FabricTransportTestPeer::buffer(transport_, source_.addr),
                  nullptr)
            << "late registration must not reopen a retiring address";
    } else {
        EXPECT_TRUE(committed.ok());
        EXPECT_EQ(FabricTransportTestPeer::buffer(transport_, source_.addr),
                  admitted)
            << "late registration must reuse the admitted generation";
        for (const auto* desc : {&source_, &first_desc}) {
            const auto encoded = desc->transport_attrs.find(FABRIC);
            ASSERT_NE(encoded, desc->transport_attrs.end());
            FabricBufferAttr attr;
            ASSERT_TRUE(
                decodeFabricBufferAttr(encoded->second, desc->length, attr)
                    .ok());
            ASSERT_EQ(attr.chunks.size(), 1u);
            // Setup consumes key 17; the paused registration gets 18.
            EXPECT_EQ(attr.chunks.front().keys, std::vector<uint64_t>{19})
                << "both registrations must advertise the winning MR";
        }
        EXPECT_FALSE(transport_.removeMemoryBuffer(source_).ok())
            << "late registration must not replace the active generation";
    }
    completeRead();
    EXPECT_TRUE(transport_.removeMemoryBuffer(source_).ok());
}

TEST_F(FabricBufferLifetimeTest, ConcurrentRegistrationKeepsActiveGeneration) {
    checkRegistrationRace(false);
}

TEST_F(FabricBufferLifetimeTest, LateRegistrationCannotReopenRetiringAddress) {
    checkRegistrationRace(true);
}

constexpr size_t kBufferLength = 64 * 1024 * 1024;

// The server is a fork()ed child of a process that has already initialized
// CUDA. With FI_HMEM, the EFA provider's shm path cudaHostRegister()s its
// regions, which fails in such a child, so same-host ops on hosts without
// device RDMA write never progress. Keep them on the EFA device instead.
const bool kEfaShmOff = [] {
    setenv("FI_EFA_ENABLE_SHM_TRANSFER", "0", 0);
    return true;
}();

// Transport provider name and the libfabric provider string behind it.
std::string testProvider() {
    const char* env = std::getenv("MC_FABRIC_TEST_PROVIDER");
    return env && *env ? env : "tcp";
}

std::string libfabricProvider() {
    const std::string provider = testProvider();
    return provider == "tcp" ? "tcp;ofi_rxm" : provider;
}

bool providerAvailable() {
    struct fi_info* hints = fi_allocinfo();
    hints->ep_attr->type = FI_EP_RDM;
    hints->caps = FI_RMA;
    hints->fabric_attr->prov_name = strdup(libfabricProvider().c_str());
    struct fi_info* info = nullptr;
    int rc = fi_getinfo(fi_version(), nullptr, nullptr, 0, hints, &info);
    fi_freeinfo(hints);
    if (info) fi_freeinfo(info);
    return rc == 0;
}

// Providers that run RMA in software need the target to make progress, so
// stopping the target process withholds completions.
bool targetDrivenProgress() { return testProvider() == "tcp"; }

// The first non-loopback domain, so a test can pin both sides to one NIC.
std::string firstDomain() {
    struct fi_info* hints = fi_allocinfo();
    hints->ep_attr->type = FI_EP_RDM;
    hints->caps = FI_RMA;
    hints->fabric_attr->prov_name = strdup(libfabricProvider().c_str());
    struct fi_info* info = nullptr;
    std::string name;
    if (fi_getinfo(fi_version(), nullptr, nullptr, 0, hints, &info) == 0) {
        for (auto* cur = info; cur; cur = cur->next) {
            if (!cur->domain_attr || !cur->domain_attr->name) continue;
            if (name.empty() || name == "lo") name = cur->domain_attr->name;
        }
    }
    fi_freeinfo(hints);
    if (info) fi_freeinfo(info);
    return name;
}

using ConfigTweak = std::function<void(Config&)>;

std::shared_ptr<Config> makeFabricConfig(uint64_t max_mr_size,
                                         const ConfigTweak& tweak = {}) {
    auto config = std::make_shared<Config>();
    config->set("metadata_type", "p2p");
    config->set("metadata_servers", "P2PHANDSHAKE");
    ConfigHelper::forceFabric(*config, testProvider());
    config->set("transports/fabric/slice_size", 256 * 1024);
    config->set("transports/fabric/max_mr_size", max_mr_size);
    config->set("transports/fabric/post_timeout_ms", 5000);
    config->set("transports/fabric/op_timeout_ms", 3000);
    if (tweak) tweak(*config);
    return config;
}

TransferStatusEnum batchStatus(TransferEngine& engine, BatchID batch) {
    TransferStatus status;
    if (!engine.getTransferStatus(batch, status).ok())
        return TransferStatusEnum::FAILED;
    return status.s;
}

int waitBatch(TransferEngine& engine, BatchID batch, int timeout_ms = 20000) {
    TransferStatus status;
    for (int i = 0; i < timeout_ms; ++i) {
        auto result = engine.getTransferStatus(batch, status);
        if (!result.ok() || status.s == TransferStatusEnum::FAILED) return -1;
        if (status.s == TransferStatusEnum::COMPLETED) return 1;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return 0;
}

uint8_t pattern(size_t i, size_t seed) {
    return static_cast<uint8_t>((i * 7 + seed * 131 + (i >> 12)) & 0xff);
}

struct Server {
    pid_t pid = -1;
    int stop_fd = -1;
    std::string segment;

    ~Server() { stop(); }

    // Returns false if the child could not start a fabric engine.
    bool start(uint64_t max_mr_size, const ConfigTweak& tweak = {}) {
        int ready[2], stop_pipe[2];
        if (pipe(ready) || pipe(stop_pipe)) return false;
        pid = fork();
        if (pid < 0) return false;
        if (pid == 0) {
            close(ready[0]);
            close(stop_pipe[1]);
            TransferEngine server(makeFabricConfig(max_mr_size, tweak));
            if (!server.available()) _exit(2);
            std::vector<uint8_t> buffer(kBufferLength, 0);
            if (!server.registerLocalMemory(buffer.data(), kBufferLength).ok())
                _exit(3);
            const std::string name = server.getSegmentName();
            uint32_t len = name.size();
            if (write(ready[1], &len, sizeof(len)) != sizeof(len)) _exit(4);
            if (write(ready[1], name.data(), len) != (ssize_t)len) _exit(5);
            char c;
            (void)!read(stop_pipe[0], &c, 1);
            (void)server.unregisterLocalMemory(buffer.data(), kBufferLength);
            _exit(0);
        }
        close(ready[1]);
        close(stop_pipe[0]);
        stop_fd = stop_pipe[1];
        uint32_t len = 0;
        bool ok = read(ready[0], &len, sizeof(len)) == sizeof(len);
        if (ok) {
            segment.resize(len);
            ok = read(ready[0], segment.data(), len) == (ssize_t)len;
        }
        close(ready[0]);
        return ok;
    }

    // A stopped server withholds completions from software providers.
    void pause() {
        if (pid > 0) ::kill(pid, SIGSTOP);
    }
    void resume() {
        if (pid > 0) ::kill(pid, SIGCONT);
    }

    int stop() {
        if (pid <= 0) return 0;
        resume();
        close(stop_fd);
        int status = 0;
        waitpid(pid, &status, 0);
        pid = -1;
        return status;
    }

    void kill() {
        if (pid <= 0) return;
        ::kill(pid, SIGKILL);
        int status = 0;
        waitpid(pid, &status, 0);
        close(stop_fd);
        pid = -1;
    }
};

class FabricTransportTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (!providerAvailable())
            GTEST_SKIP() << "libfabric provider " << libfabricProvider()
                         << " not available";
    }

    // Starts the server and a client engine with a registered buffer, and
    // opens the server segment. Chunk sizes may differ on the two sides.
    void connect(uint64_t server_mr, uint64_t client_mr,
                 const ConfigTweak& tweak = {}) {
        ASSERT_TRUE(server_.start(server_mr, tweak))
            << "fabric server did not start";
        client_ = std::make_unique<TransferEngine>(
            makeFabricConfig(client_mr, tweak));
        ASSERT_TRUE(client_->available());
        buffer_.assign(kBufferLength, 0);
        ASSERT_TRUE(
            client_->registerLocalMemory(buffer_.data(), kBufferLength).ok());
        Status result;
        for (int i = 0; i < 100; ++i) {
            result = client_->openSegment(segment_, server_.segment);
            if (result.ok()) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_TRUE(result.ok()) << result.ToString();
        SegmentInfo info;
        ASSERT_TRUE(client_->getSegmentInfo(segment_, info).ok());
        ASSERT_FALSE(info.buffers.empty());
        remote_base_ = info.buffers[0].base;
    }

    void TearDown() override {
        if (client_) {
            if (segment_) (void)client_->closeSegment(segment_);
            (void)client_->unregisterLocalMemory(buffer_.data(), kBufferLength);
            client_.reset();
        }
        server_.stop();
    }

    Request makeRequest(Request::OpCode op, size_t local, size_t remote,
                        size_t length) {
        Request request{};
        request.opcode = op;
        request.source = buffer_.data() + local;
        request.target_id = segment_;
        request.target_offset = remote_base_ + remote;
        request.length = length;
        request.transport_hint = FABRIC;
        return request;
    }

    BatchID submit(const std::vector<Request>& requests) {
        BatchID batch = client_->allocateBatch(requests.size());
        EXPECT_TRUE(client_->submitTransfer(batch, requests).ok());
        return batch;
    }

    // Polls until the batch leaves PENDING or timeout_ms passes.
    TransferStatusEnum settle(BatchID batch, int timeout_ms) {
        auto status = batchStatus(*client_, batch);
        for (int i = 0; i < timeout_ms; ++i) {
            if (status == TransferStatusEnum::COMPLETED ||
                status == TransferStatusEnum::FAILED)
                break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            status = batchStatus(*client_, batch);
        }
        return status;
    }

    int run(const std::vector<Request>& requests) {
        BatchID batch = client_->allocateBatch(requests.size());
        auto status = client_->submitTransfer(batch, requests);
        if (!status.ok()) {
            (void)client_->freeBatch(batch);
            return -2;
        }
        int done = waitBatch(*client_, batch);
        (void)client_->freeBatch(batch);
        return done;
    }

    // WRITE n slices [local_off + i*stride) -> [remote_off + i*stride), READ
    // them back into the upper half of the local buffer and compare.
    void roundTrip(size_t local_off, size_t remote_off, size_t length,
                   size_t count, size_t stride) {
        const size_t readback = kBufferLength / 2;
        ASSERT_LE(local_off + count * stride, readback);
        std::vector<Request> writes, reads;
        for (size_t t = 0; t < count; ++t) {
            uint8_t* src = buffer_.data() + local_off + t * stride;
            for (size_t i = 0; i < length; ++i) src[i] = pattern(i, t);
            writes.push_back(makeRequest(Request::WRITE, local_off + t * stride,
                                         remote_off + t * stride, length));
            reads.push_back(makeRequest(Request::READ,
                                        readback + local_off + t * stride,
                                        remote_off + t * stride, length));
        }
        ASSERT_EQ(run(writes), 1);
        ASSERT_EQ(run(reads), 1);
        for (size_t t = 0; t < count; ++t) {
            EXPECT_EQ(
                std::memcmp(buffer_.data() + local_off + t * stride,
                            buffer_.data() + readback + local_off + t * stride,
                            length),
                0)
                << "slice " << t;
        }
    }

    Server server_;
    std::unique_ptr<TransferEngine> client_;
    std::vector<uint8_t> buffer_;
    SegmentID segment_ = 0;
    uint64_t remote_base_ = 0;
};

TEST_F(FabricTransportTest, SameAddressDifferentLengthPreservesRegistration) {
    connect(0, 0);
    auto status =
        client_->registerLocalMemory(buffer_.data(), kBufferLength / 2);
    EXPECT_FALSE(status.ok()) << status.ToString();
    SegmentInfo info;
    ASSERT_TRUE(client_->getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    ASSERT_EQ(info.buffers.size(), 1u);
    EXPECT_EQ(info.buffers.front().length, kBufferLength);
    roundTrip(0, 0, 4096, 1, 4096);
}

TEST_F(FabricTransportTest, WriteThenRead) {
    connect(0, 0);
    roundTrip(0, 0, 4 * 1024 * 1024, 8, 4 * 1024 * 1024);
}

TEST_F(FabricTransportTest, SmallUnalignedTransfers) {
    connect(0, 0);
    roundTrip(3, 1001, 1, 4, 4099);
    roundTrip(17, 5, 777, 16, 8191);
}

// Registrations split into chunks of different sizes on each side, so slices
// must be cut at both chunk boundaries.
TEST_F(FabricTransportTest, TransfersStraddleChunks) {
    connect(3 * 1024 * 1024, 5 * 1024 * 1024);
    roundTrip(1024 * 1024 - 100, 2 * 1024 * 1024 + 7, 9 * 1024 * 1024 + 3, 2,
              11 * 1024 * 1024);
}

TEST_F(FabricTransportTest, LoopbackToOwnSegment) {
    connect(0, 0);
    const size_t length = 1024 * 1024;
    for (size_t i = 0; i < length; ++i) buffer_[i] = pattern(i, 9);
    Request request{};
    request.opcode = Request::WRITE;
    request.source = buffer_.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset =
        reinterpret_cast<uint64_t>(buffer_.data()) + 8 * 1024 * 1024;
    request.length = length;
    request.transport_hint = FABRIC;
    ASSERT_EQ(run({request}), 1);
    EXPECT_EQ(
        std::memcmp(buffer_.data(), buffer_.data() + 8 * 1024 * 1024, length),
        0);
}

TEST_F(FabricTransportTest, UnregisteredTargetIsRejected) {
    connect(0, 0);
    auto request = makeRequest(Request::WRITE, 0, kBufferLength - 10, 100);
    EXPECT_NE(run({request}), 1);
}

// Some providers (tcp) fail ops to a dead peer; others (efa) never return
// them. Then the ops go overdue, and new ops to that peer fail unposted.
TEST_F(FabricTransportTest, PeerLossFails) {
    connect(0, 0, [](Config& config) {
        config.set("transports/fabric/op_timeout_ms", uint64_t(1000));
        config.set("transports/fabric/quiesce_timeout_ms", uint64_t(1000));
        config.set("max_failover_attempts", 0);
    });
    roundTrip(0, 0, 64 * 1024, 1, 64 * 1024);
    server_.kill();
    std::vector<Request> requests;
    for (size_t t = 0; t < 4; ++t)
        requests.push_back(makeRequest(Request::WRITE, t * 1024 * 1024,
                                       t * 1024 * 1024, 1024 * 1024));
    BatchID batch = client_->allocateBatch(requests.size());
    if (!client_->submitTransfer(batch, requests).ok()) {
        (void)client_->freeBatch(batch);
        return;
    }
    const auto status = settle(batch, 5000);
    if (status == TransferStatusEnum::PENDING) {
        // Not freed: the batch stays pending until the provider returns
        // its ops.
        const int result = run({makeRequest(Request::WRITE, 0, 0, 4096)});
        EXPECT_TRUE(result == -1 || result == -2) << "result " << result;
        return;
    }
    EXPECT_EQ(status, TransferStatusEnum::FAILED);
    (void)client_->freeBatch(batch);
}

// Pins both sides to one NIC with the given op limits.
ConfigTweak oneNic(size_t max_posted_ops, uint64_t op_timeout_ms,
                   uint64_t post_timeout_ms,
                   uint64_t quiesce_timeout_ms = 20000) {
    const std::string domain = firstDomain();
    return [=](Config& config) {
        config.set("transports/fabric/devices",
                   std::vector<std::string>{domain});
        config.set("transports/fabric/max_posted_ops", max_posted_ops);
        config.set("transports/fabric/op_timeout_ms", op_timeout_ms);
        config.set("transports/fabric/post_timeout_ms", post_timeout_ms);
        config.set("transports/fabric/quiesce_timeout_ms", quiesce_timeout_ms);
        // Nothing to fail over to; the engine would refetch the metadata
        // of the stopped server first and wait for the RPC to time out.
        config.set("max_failover_attempts", 0);
    };
}

// With one credit held by an op that does not complete, a queued op still
// fails once its post deadline passes, and the held op completes later.
TEST_F(FabricTransportTest, QueuedOpFailsWhileCreditIsHeld) {
    if (!targetDrivenProgress())
        GTEST_SKIP() << "needs a provider driven by target progress";
    connect(0, 0, oneNic(1, 60000, 500));
    roundTrip(0, 0, 4096, 1, 4096);
    server_.pause();
    BatchID held = submit({makeRequest(Request::WRITE, 0, 0, 64 * 1024)});
    BatchID queued =
        submit({makeRequest(Request::WRITE, 1 << 20, 1 << 20, 64 * 1024)});
    EXPECT_EQ(settle(queued, 5000), TransferStatusEnum::FAILED);
    EXPECT_EQ(batchStatus(*client_, held), TransferStatusEnum::PENDING);
    server_.resume();
    EXPECT_EQ(settle(held, 10000), TransferStatusEnum::COMPLETED);
    (void)client_->freeBatch(held);
    (void)client_->freeBatch(queued);
}

// An op past op_timeout_ms keeps its task pending, so the engine cannot
// fail it over, and keeps its buffer from being unregistered while the
// provider may still write into it. New ops to that peer fail unposted.
TEST_F(FabricTransportTest, OverdueOpHoldsTaskAndBuffer) {
    if (!targetDrivenProgress())
        GTEST_SKIP() << "needs a provider driven by target progress";
    connect(0, 0, oneNic(0, 200, 5000));
    const size_t length = 64 * 1024;
    for (size_t i = 0; i < length; ++i) buffer_[i] = pattern(i, 5);
    ASSERT_EQ(run({makeRequest(Request::WRITE, 0, 0, length)}), 1);

    std::vector<uint8_t> scratch(1 << 20, 0);
    ASSERT_TRUE(
        client_->registerLocalMemory(scratch.data(), scratch.size()).ok());
    Request read = makeRequest(Request::READ, 0, 0, length);
    read.source = scratch.data();

    server_.pause();
    BatchID overdue = submit({read});
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    EXPECT_EQ(batchStatus(*client_, overdue), TransferStatusEnum::PENDING);
    EXPECT_EQ(run({makeRequest(Request::WRITE, 0, 4096, 4096)}), -1);

    std::atomic<bool> unregistered{false};
    std::thread unregister([&] {
        EXPECT_TRUE(
            client_->unregisterLocalMemory(scratch.data(), scratch.size())
                .ok());
        unregistered.store(true);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    EXPECT_FALSE(unregistered.load());

    server_.resume();
    EXPECT_EQ(settle(overdue, 10000), TransferStatusEnum::COMPLETED);
    unregister.join();
    EXPECT_TRUE(unregistered.load());
    EXPECT_EQ(std::memcmp(scratch.data(), buffer_.data(), length), 0);
    (void)client_->freeBatch(overdue);
    // The peer is usable again once its overdue op has returned.
    EXPECT_EQ(run({makeRequest(Request::WRITE, 0, 4096, 4096)}), 1);
}

// A timed-out unregister keeps the tracker registration for a retry. The
// retry must find the retired buffer and wait for the same in-flight op.
TEST_F(FabricTransportTest, OverdueOpUnregisterRetryStillWaits) {
    if (!targetDrivenProgress())
        GTEST_SKIP() << "needs a provider driven by target progress";
    connect(0, 0, oneNic(0, 200, 5000, 100));
    const size_t length = 64 * 1024;
    for (size_t i = 0; i < length; ++i) buffer_[i] = pattern(i, 5);
    ASSERT_EQ(run({makeRequest(Request::WRITE, 0, 0, length)}), 1);

    for (auto permission : {kGlobalReadWrite, kLocalReadWrite}) {
        SCOPED_TRACE(static_cast<int>(permission));
        std::vector<uint8_t> scratch(1 << 20, 0);
        auto register_scratch = [&] {
            return client_->registerLocalMemory(scratch.data(), scratch.size(),
                                                permission);
        };
        ASSERT_TRUE(register_scratch().ok());
        Request read = makeRequest(Request::READ, 0, 0, length);
        read.source = scratch.data();

        // Keep a completed generation alive so the retry cannot just wait for
        // the first retired entry at this address.
        BatchID completed = submit({read});
        ASSERT_EQ(settle(completed, 5000), TransferStatusEnum::COMPLETED);
        ASSERT_TRUE(
            client_->unregisterLocalMemory(scratch.data(), scratch.size())
                .ok());
        ASSERT_TRUE(register_scratch().ok());
        std::memset(scratch.data(), 0, scratch.size());

        server_.pause();
        BatchID overdue = submit({read});
        std::this_thread::sleep_for(std::chrono::milliseconds(1000));
        EXPECT_EQ(batchStatus(*client_, overdue), TransferStatusEnum::PENDING);

        auto status =
            client_->unregisterLocalMemory(scratch.data(), scratch.size());
        EXPECT_FALSE(status.ok()) << status.ToString();
        status = client_->unregisterLocalMemory(scratch.data(), scratch.size());
        EXPECT_FALSE(status.ok()) << status.ToString();

        server_.resume();
        EXPECT_EQ(settle(overdue, 10000), TransferStatusEnum::COMPLETED);
        ASSERT_TRUE(
            client_->unregisterLocalMemory(scratch.data(), scratch.size())
                .ok());
        EXPECT_EQ(std::memcmp(scratch.data(), buffer_.data(), length), 0);
        (void)client_->freeBatch(completed);
        (void)client_->freeBatch(overdue);
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
