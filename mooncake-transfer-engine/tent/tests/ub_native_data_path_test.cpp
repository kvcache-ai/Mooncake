// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "tent/runtime/segment_manager.h"
#include "tent/runtime/segment_registry.h"
#include "tent/transport/ub/buffers.h"
#include "tent/transport/ub/context.h"
#include "tent/transport/ub/endpoint_store.h"
#include "tent/transport/ub/quota.h"
#include "tent/transport/ub/rail_monitor.h"
#include "tent/transport/ub/topology_attrs.h"
#include "tent/transport/ub/ub_transport.h"
#include "tent/transport/ub/workers.h"

namespace mooncake::tent::ub {

class UbWorkersTestPeer {
   public:
    static void failSecondEnqueue() {
        UbWorkers::fail_second_enqueue_for_test_ = true;
    }
};

namespace {

class FakeContext final : public Context {
   public:
    explicit FakeContext(DeviceInfo info) : info_(std::move(info)) {}
    bool valid() const noexcept override { return valid_; }
    const DeviceInfo& deviceInfo() const noexcept override { return info_; }
    int asyncFd() const noexcept override { return -1; }
    void close() { valid_ = false; }

   private:
    DeviceInfo info_;
    bool valid_{true};
};

class FakeJfc final : public Jfc {
   public:
    bool valid() const noexcept override { return valid_; }
    int eventFd() const noexcept override { return -1; }

    void push(Completion completion) {
        std::lock_guard<std::mutex> lock(mutex_);
        completions_.push_back(completion);
    }
    void poll(size_t maximum, std::vector<Completion>& output) {
        std::lock_guard<std::mutex> lock(mutex_);
        while (!completions_.empty() && output.size() < maximum) {
            output.push_back(completions_.front());
            completions_.pop_front();
        }
    }
    void close() { valid_ = false; }

   private:
    std::mutex mutex_;
    std::deque<Completion> completions_;
    bool valid_{true};
};

SegmentDescriptor makeDescriptor(uint64_t address, uint64_t length) {
    return SegmentDescriptor{
        SegmentDescriptor::kSchemaVersion, 1, 16,
        std::to_string(address) + ":" + std::to_string(length)};
}

bool parseDescriptor(const SegmentDescriptor& descriptor, uint64_t& address,
                     uint64_t& length) {
    const auto colon = descriptor.hex.find(':');
    if (descriptor.schema_version != SegmentDescriptor::kSchemaVersion ||
        descriptor.urma_api_version != 1 || descriptor.urma_abi_size != 16 ||
        colon == std::string::npos) {
        return false;
    }
    try {
        address = std::stoull(descriptor.hex.substr(0, colon));
        length = std::stoull(descriptor.hex.substr(colon + 1));
        return length != 0;
    } catch (...) {
        return false;
    }
}

class FakeLocalSegment final : public LocalSegment {
   public:
    FakeLocalSegment(uint64_t address, uint64_t length)
        : address_(address),
          length_(length),
          descriptor_(makeDescriptor(address, length)) {}
    bool valid() const noexcept override { return valid_; }
    uint64_t address() const noexcept override { return address_; }
    uint64_t length() const noexcept override { return length_; }
    const SegmentDescriptor& descriptor() const noexcept override {
        return descriptor_;
    }
    void close() { valid_ = false; }

   private:
    uint64_t address_;
    uint64_t length_;
    SegmentDescriptor descriptor_;
    bool valid_{true};
};

class FakeRemoteSegment final : public RemoteSegment {
   public:
    FakeRemoteSegment(uint64_t address, uint64_t length,
                      SegmentDescriptor descriptor)
        : address_(address),
          length_(length),
          descriptor_(std::move(descriptor)) {}
    bool valid() const noexcept override { return valid_; }
    uint64_t address() const noexcept override { return address_; }
    uint64_t length() const noexcept override { return length_; }
    const SegmentDescriptor& descriptor() const noexcept override {
        return descriptor_;
    }
    void close() { valid_ = false; }

   private:
    uint64_t address_;
    uint64_t length_;
    SegmentDescriptor descriptor_;
    bool valid_{true};
};

class FakeJetty final : public Jetty {
   public:
    FakeJetty(uint32_t id, std::shared_ptr<FakeJfc> jfc)
        : id_(id), jfc_(std::move(jfc)) {}
    bool valid() const noexcept override { return valid_; }
    uint32_t id() const noexcept override { return id_; }
    uint32_t uasid() const noexcept override { return 0; }
    std::shared_ptr<FakeJfc> jfc() const { return jfc_; }
    bool bound() const { return bound_; }
    void bind() { bound_ = true; }
    void unbind() { bound_ = false; }
    void close() {
        valid_ = false;
        bound_ = false;
    }

   private:
    uint32_t id_;
    std::shared_ptr<FakeJfc> jfc_;
    bool valid_{true};
    bool bound_{false};
};

class FakeUrmaAdapter final : public UrmaAdapter {
   public:
    explicit FakeUrmaAdapter(DeviceInfo device) : device_(std::move(device)) {}

    bool available() const noexcept override { return true; }
    uint32_t nativeApiVersion() const noexcept override { return 1; }
    size_t nativeSegmentDescriptorSize() const noexcept override { return 16; }
    Status initialize() override {
        initialized_ = true;
        return Status::OK();
    }
    Status shutdown() override {
        if (fail_next_shutdown_.exchange(false, std::memory_order_acq_rel)) {
            return Status::InternalError("injected adapter shutdown failure");
        }
        initialized_ = false;
        return Status::OK();
    }
    Status discoverDevices(std::vector<DeviceInfo>& devices) override {
        if (!initialized_) return Status::InvalidArgument("not initialized");
        devices = {device_};
        return Status::OK();
    }
    Status openContext(const DeviceInfo& device, ContextPtr& context) override {
        if (!initialized_ || device.topology_name != device_.topology_name) {
            return Status::DeviceNotFound("fake device missing");
        }
        context = std::make_shared<FakeContext>(device);
        return Status::OK();
    }
    Status closeContext(ContextPtr& context) override {
        if (auto fake = std::dynamic_pointer_cast<FakeContext>(context)) {
            fake->close();
        }
        context.reset();
        return Status::OK();
    }
    Status createJfc(const ContextPtr&, const JfcOptions&,
                     JfcPtr& jfc) override {
        jfc = std::make_shared<FakeJfc>();
        return Status::OK();
    }
    Status deleteJfc(JfcPtr& jfc) override {
        if (auto fake = std::dynamic_pointer_cast<FakeJfc>(jfc)) fake->close();
        jfc.reset();
        return Status::OK();
    }
    Status registerLocalSegment(const ContextPtr&, uint64_t address,
                                size_t length, const SegmentOptions& options,
                                LocalSegmentPtr& segment) override {
        if (length == 0) return Status::InvalidArgument("empty segment");
        last_registered_access_.store(options.access,
                                      std::memory_order_release);
        segment = std::make_shared<FakeLocalSegment>(address, length);
        return Status::OK();
    }
    Status unregisterLocalSegment(LocalSegmentPtr& segment) override {
        if (auto fake = std::dynamic_pointer_cast<FakeLocalSegment>(segment)) {
            fake->close();
        }
        segment.reset();
        return Status::OK();
    }
    Status importRemoteSegment(const ContextPtr&,
                               const SegmentDescriptor& descriptor,
                               const SegmentOptions&,
                               RemoteSegmentPtr& segment) override {
        uint64_t address = 0;
        uint64_t length = 0;
        if (!parseDescriptor(descriptor, address, length)) {
            return Status::InvalidArgument("bad descriptor");
        }
        segment =
            std::make_shared<FakeRemoteSegment>(address, length, descriptor);
        return Status::OK();
    }
    Status unimportRemoteSegment(RemoteSegmentPtr& segment) override {
        if (auto fake = std::dynamic_pointer_cast<FakeRemoteSegment>(segment)) {
            fake->close();
        }
        segment.reset();
        return Status::OK();
    }
    Status createJetty(const ContextPtr&, const JfcPtr& jfc,
                       const JettyOptions&, JettyPtr& jetty) override {
        auto fake_jfc = std::dynamic_pointer_cast<FakeJfc>(jfc);
        if (!fake_jfc) return Status::InvalidArgument("bad JFC");
        jetty = std::make_shared<FakeJetty>(next_jetty_id_++, fake_jfc);
        return Status::OK();
    }
    Status deleteJetty(JettyPtr& jetty) override {
        if (auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty)) {
            fake->close();
        }
        jetty.reset();
        return Status::OK();
    }
    Status bindJetty(const JettyPtr& jetty, const RemoteJettyInfo&) override {
        auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty);
        if (!fake || !fake->valid())
            return Status::InvalidArgument("bad Jetty");
        fake->bind();
        return Status::OK();
    }
    Status unbindJetty(const JettyPtr& jetty) override {
        if (auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty)) {
            fake->unbind();
        }
        return Status::OK();
    }
    Status resetJetty(const JettyPtr&) override {
        if (fail_resets_.load(std::memory_order_acquire)) {
            return Status::RdmaError("injected Jetty reset failure");
        }
        return Status::OK();
    }
    Status quiesceJetty(const JettyPtr& jetty, uint32_t timeout_ms,
                        std::vector<Completion>& completions) override {
        completions.clear();
        auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty);
        if (!fake || !fake->valid() || timeout_ms == 0) {
            return Status::InvalidArgument("bad Jetty quiesce");
        }
        if (fail_next_quiesce_.exchange(false, std::memory_order_acq_rel)) {
            return Status::RdmaError("injected quiesce failure");
        }
        const bool drop_completion = drop_next_quiesced_completion_.exchange(
            false, std::memory_order_acq_rel);
        std::lock_guard<std::mutex> lock(pending_mutex_);
        if (!quiesce_drops_completions_.load(std::memory_order_acquire)) {
            auto it = pending_.begin();
            while (it != pending_.end()) {
                if (it->jetty_id != fake->id()) {
                    ++it;
                    continue;
                }
                if (!drop_completion) {
                    completions.push_back(
                        Completion{CompletionCategory::ENDPOINT_ERROR, 0,
                                   it->request.token, 0, fake->id()});
                }
                it = pending_.erase(it);
            }
        }
        quiesce_calls_.fetch_add(1, std::memory_order_relaxed);
        return Status::OK();
    }
    Status post(const JettyPtr& jetty, const std::vector<WorkRequest>& requests,
                size_t& posted_count) override {
        posted_count = 0;
        auto fake = std::dynamic_pointer_cast<FakeJetty>(jetty);
        if (!fake || !fake->valid() || !fake->bound()) {
            return Status::InvalidArgument("unbound Jetty");
        }
        for (const auto& request : requests) {
            if (!request.local_segment || !request.remote_segment ||
                request.token == 0 || request.length == 0) {
                return Status::InvalidArgument("bad WR");
            }
            const auto category = next_completion_.exchange(
                CompletionCategory::SUCCESS, std::memory_order_acq_rel);
            if (hold_next_completion_.exchange(false,
                                               std::memory_order_acq_rel)) {
                std::lock_guard<std::mutex> lock(pending_mutex_);
                pending_.push_back(Pending{fake->id(), request});
                ++posted_count;
                continue;
            }
            if (category == CompletionCategory::SUCCESS) {
                if (request.operation == Operation::WRITE) {
                    std::memcpy(
                        reinterpret_cast<void*>(request.remote_address),
                        reinterpret_cast<const void*>(request.local_address),
                        request.length);
                } else {
                    std::memcpy(
                        reinterpret_cast<void*>(request.local_address),
                        reinterpret_cast<const void*>(request.remote_address),
                        request.length);
                }
            }
            fake->jfc()->push(
                Completion{category, 0, request.token,
                           category == CompletionCategory::SUCCESS
                               ? static_cast<uint32_t>(request.length)
                               : 0,
                           fake->id()});
            ++posted_count;
        }
        return Status::OK();
    }
    Status poll(const JfcPtr& jfc, size_t maximum,
                std::vector<Completion>& completions) override {
        completions.clear();
        auto fake = std::dynamic_pointer_cast<FakeJfc>(jfc);
        if (!fake || !fake->valid()) return Status::InvalidArgument("bad JFC");
        fake->poll(maximum, completions);
        return Status::OK();
    }

    void failNextCompletion(CompletionCategory category) {
        next_completion_.store(category, std::memory_order_release);
    }
    void holdNextCompletion() {
        hold_next_completion_.store(true, std::memory_order_release);
    }
    void dropNextQuiescedCompletion() {
        drop_next_quiesced_completion_.store(true, std::memory_order_release);
    }
    void failNextQuiesce() {
        fail_next_quiesce_.store(true, std::memory_order_release);
    }
    void dropQuiesceCompletions() {
        quiesce_drops_completions_.store(true, std::memory_order_release);
    }
    void failResets() { fail_resets_.store(true, std::memory_order_release); }
    void allowResets() { fail_resets_.store(false, std::memory_order_release); }
    void failNextShutdown() {
        fail_next_shutdown_.store(true, std::memory_order_release);
    }
    size_t pendingCount() const {
        std::lock_guard<std::mutex> lock(pending_mutex_);
        return pending_.size();
    }
    uint64_t quiesceCalls() const {
        return quiesce_calls_.load(std::memory_order_relaxed);
    }
    uint32_t lastRegisteredAccess() const {
        return last_registered_access_.load(std::memory_order_acquire);
    }

   private:
    struct Pending {
        uint32_t jetty_id{0};
        WorkRequest request;
    };

    DeviceInfo device_;
    bool initialized_{false};
    uint32_t next_jetty_id_{1};
    std::atomic<CompletionCategory> next_completion_{
        CompletionCategory::SUCCESS};
    std::atomic<bool> hold_next_completion_{false};
    std::atomic<bool> drop_next_quiesced_completion_{false};
    std::atomic<bool> fail_next_quiesce_{false};
    std::atomic<bool> quiesce_drops_completions_{false};
    std::atomic<bool> fail_resets_{false};
    std::atomic<bool> fail_next_shutdown_{false};
    mutable std::mutex pending_mutex_;
    std::vector<Pending> pending_;
    std::atomic<uint64_t> quiesce_calls_{0};
    std::atomic<uint32_t> last_registered_access_{0};
};

class NullRegistry final : public SegmentRegistry {
   public:
    Status getSegmentDesc(SegmentDescRef&, const std::string&) override {
        return Status::InvalidEntry("not used");
    }
    Status putSegmentDesc(SegmentDescRef&) override { return Status::OK(); }
    Status deleteSegmentDesc(const std::string&) override {
        return Status::OK();
    }
};

DeviceInfo fakeDevice() {
    DeviceInfo info;
    info.topology_name = "ub:fake0:eid0";
    info.native_device_name = "fake0";
    info.native_device_path = "/fake/fake0";
    info.eid_index = 0;
    info.eid = "0001:0000:0000:0000:0000:0000:0000:0000";
    info.active = true;
    info.capabilities.max_jfc = 4;
    info.capabilities.max_jetty = 64;
    return info;
}

std::shared_ptr<Topology> fakeTopology(bool discovery_active = true) {
    auto topology = std::make_shared<Topology>();
    Topology::NicEntry nic{.name = "ub:fake0:eid0",
                           .pci_bus_id = "0000:00:00.0",
                           .type = Topology::NIC_UB,
                           .numa_node = 0};
    auto device = fakeDevice();
    device.active = discovery_active;
    encodeTopologyDeviceAttributes(device, 0, nic.device_attrs);
    topology->nic_list_.push_back(std::move(nic));
    Topology::MemEntry memory;
    memory.name = kWildcardLocation;
    memory.type = Topology::MEM_HOST;
    memory.numa_node = -1;
    memory.device_list[0].push_back(0);
    topology->mem_list_.push_back(std::move(memory));
    return topology;
}

TEST(UbNativeDataPathTest, LocalBuffersRequestProviderLocalOnlyAccess) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ASSERT_TRUE(adapter->initialize().ok());
    auto context = std::make_shared<UbContext>(0, fakeDevice(), adapter);
    ASSERT_TRUE(context->initialize(1, JfcOptions{}).ok());
    UbBufferManager buffers(adapter, {context});

    std::array<char, 64> storage{};
    BufferDesc descriptor{};
    descriptor.addr = reinterpret_cast<uint64_t>(storage.data());
    descriptor.length = storage.size();
    descriptor.location = kWildcardLocation;
    MemoryOptions options;
    options.perm = kLocalReadWrite;

    ASSERT_TRUE(buffers.addBuffer(descriptor, options).ok());
    EXPECT_EQ(adapter->lastRegisteredAccess(), SEGMENT_ACCESS_LOCAL_ONLY);

    EXPECT_TRUE(buffers.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbNativeDataPathTest,
     MissingCompletionIsFencedBeforeRetryAndEventuallyCompletes) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ASSERT_TRUE(adapter->initialize().ok());
    auto context = std::make_shared<UbContext>(0, fakeDevice(), adapter);
    ASSERT_TRUE(context->initialize(1, JfcOptions{}).ok());
    std::vector<UbContextPtr> contexts{context};
    auto topology = fakeTopology();
    UbBufferManager buffers(adapter, contexts);

    std::array<char, 64> source{};
    std::array<char, 64> target{};
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i + 1);
    }
    BufferDesc source_desc{};
    source_desc.addr = reinterpret_cast<uint64_t>(source.data());
    source_desc.length = source.size();
    source_desc.location = kWildcardLocation;
    BufferDesc target_desc{};
    target_desc.addr = reinterpret_cast<uint64_t>(target.data());
    target_desc.length = target.size();
    target_desc.location = kWildcardLocation;
    MemoryOptions options;
    options.perm = kGlobalReadWrite;
    ASSERT_TRUE(buffers.addBuffer(source_desc, options).ok());
    ASSERT_TRUE(buffers.addBuffer(target_desc, options).ok());

    SegmentManager manager(std::make_unique<NullRegistry>());
    ASSERT_TRUE(manager
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.name = "local";
                        segment.type = SegmentType::Memory;
                        segment.detail = MemorySegmentDesc{};
                        auto& memory =
                            std::get<MemorySegmentDesc>(segment.detail);
                        memory.topology = *topology;
                        memory.buffers = {source_desc, target_desc};
                        return Status::OK();
                    })
                    .ok());

    EndpointStore endpoints(adapter, 16, 1);
    RailMonitor rails;
    QuotaManager quota;
    UbParams params;
    params.worker_count = 1;
    params.poller_count = 1;
    params.slice_size = 16;
    params.max_retries = 1;
    params.slice_timeout_ms = 20;

    EndpointResolver resolver = [&](const EndpointResolveRequest& request,
                                    std::shared_ptr<UbEndpoint>& endpoint) {
        UbEndpointKey key{request.local_context->topologyId(),
                          request.remote_segment_id, request.remote_topology_id,
                          "local@ub:fake0:eid0"};
        auto status =
            endpoints.getOrCreate(key, request.local_context, endpoint);
        if (!status.ok() || endpoint->ready()) return status;
        UbBootstrapDesc peer;
        peer.local_eid = fakeDevice().eid;
        peer.endpoint_generation = 100;
        peer.jetty_ids = {777};
        return endpoint->bind(peer);
    };
    UbWorkers workers(adapter, contexts, topology, &manager, &buffers, &rails,
                      &quota, params, std::move(resolver),
                      [&](const std::shared_ptr<UbEndpoint>& endpoint) {
                          (void)endpoints.retire(endpoint);
                      });
    ASSERT_TRUE(workers.start().ok());

    Request invalid_batch_request{};
    invalid_batch_request.opcode = Request::WRITE;
    invalid_batch_request.source = source.data();
    invalid_batch_request.target_id = LOCAL_SEGMENT_ID;
    invalid_batch_request.target_offset =
        reinterpret_cast<uint64_t>(target.data());
    invalid_batch_request.length = 16;
    auto valid_task = UbTask::create(invalid_batch_request);
    auto valid_slice = valid_task->addSlice(UbSliceSpec{
        source.data(), reinterpret_cast<uint64_t>(target.data()), 16, 0, 1});
    ASSERT_NE(valid_slice, nullptr);
    ASSERT_TRUE(valid_task->seal());
    auto unsealed_task = UbTask::create(invalid_batch_request);
    ASSERT_NE(unsealed_task->addSlice(UbSliceSpec{
                  source.data(), reinterpret_cast<uint64_t>(target.data()), 16,
                  0, 1}),
              nullptr);

    EXPECT_FALSE(workers.submitBatch({valid_task, unsealed_task}).ok());
    EXPECT_EQ(workers.queuedCount(), 0U);
    EXPECT_EQ(workers.inflightCount(), 0U);
    EXPECT_EQ(valid_slice->snapshot().state, UbSliceState::kInitial);

    auto rollback_task = UbTask::create(invalid_batch_request);
    auto rollback_slice = rollback_task->addSlice(UbSliceSpec{
        source.data(), reinterpret_cast<uint64_t>(target.data()), 16, 0, 1});
    ASSERT_NE(rollback_slice, nullptr);
    ASSERT_TRUE(rollback_task->seal());

    // Both slices are marked queued and the first is inserted before the
    // second enqueue throws.
    UbWorkersTestPeer::failSecondEnqueue();
    EXPECT_TRUE(
        workers.submitBatch({valid_task, rollback_task}).IsInternalError());
    EXPECT_EQ(workers.queuedCount(), 0U);
    EXPECT_EQ(workers.inflightCount(), 0U);
    EXPECT_EQ(valid_slice->snapshot().state, UbSliceState::kCanceled);
    EXPECT_EQ(rollback_slice->snapshot().state, UbSliceState::kCanceled);

    adapter->holdNextCompletion();
    adapter->dropNextQuiescedCompletion();

    Request request{};
    request.opcode = Request::WRITE;
    request.source = source.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(target.data());
    request.length = source.size();
    auto task = UbTask::create(request);
    for (size_t offset = 0; offset < request.length; offset += 16) {
        ASSERT_NE(task->addSlice(UbSliceSpec{
                      source.data() + offset,
                      reinterpret_cast<uint64_t>(target.data() + offset), 16,
                      offset, 1}),
                  nullptr);
    }
    ASSERT_TRUE(task->seal());
    ASSERT_TRUE(workers.submit(task).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (task->transferStatus().s == PENDING &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(task->transferStatus().s, COMPLETED);
    EXPECT_EQ(task->transferStatus().transferred_bytes, source.size());
    EXPECT_EQ(source, target);
    EXPECT_GT(rails.aggregateBandwidth(), 0.0);
    EXPECT_GE(rails.stats(UbPostPath{0, LOCAL_SEGMENT_ID, 0, 1}).timeouts, 1U);
    EXPECT_EQ(adapter->pendingCount(), 0U);
    EXPECT_GE(adapter->quiesceCalls(), 1U);

    EXPECT_TRUE(workers.stop().ok());
    EXPECT_TRUE(endpoints.clear().ok());
    EXPECT_TRUE(buffers.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbNativeDataPathTest,
     ProviderLostCompletionIsReclaimedAfterSuccessfulFence) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ASSERT_TRUE(adapter->initialize().ok());
    auto context = std::make_shared<UbContext>(0, fakeDevice(), adapter);
    ASSERT_TRUE(context->initialize(1, JfcOptions{}).ok());
    std::vector<UbContextPtr> contexts{context};
    auto topology = fakeTopology();
    UbBufferManager buffers(adapter, contexts);

    std::array<char, 64> source{};
    std::array<char, 64> target{};
    std::array<char, 64> recovered{};
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i + 1);
    }
    BufferDesc source_desc{};
    source_desc.addr = reinterpret_cast<uint64_t>(source.data());
    source_desc.length = source.size();
    source_desc.location = kWildcardLocation;
    BufferDesc target_desc{};
    target_desc.addr = reinterpret_cast<uint64_t>(target.data());
    target_desc.length = target.size();
    target_desc.location = kWildcardLocation;
    BufferDesc recovered_desc{};
    recovered_desc.addr = reinterpret_cast<uint64_t>(recovered.data());
    recovered_desc.length = recovered.size();
    recovered_desc.location = kWildcardLocation;
    MemoryOptions options;
    options.perm = kGlobalReadWrite;
    ASSERT_TRUE(buffers.addBuffer(source_desc, options).ok());
    ASSERT_TRUE(buffers.addBuffer(target_desc, options).ok());
    ASSERT_TRUE(buffers.addBuffer(recovered_desc, options).ok());

    SegmentManager manager(std::make_unique<NullRegistry>());
    ASSERT_TRUE(
        manager
            .updateLocal([&](SegmentDesc& segment) {
                segment.name = "local";
                segment.type = SegmentType::Memory;
                segment.detail = MemorySegmentDesc{};
                auto& memory = std::get<MemorySegmentDesc>(segment.detail);
                memory.topology = *topology;
                memory.buffers = {source_desc, target_desc, recovered_desc};
                return Status::OK();
            })
            .ok());

    EndpointStore endpoints(adapter, 16, 1);
    RailMonitor rails;
    QuotaManager quota;
    UbParams params;
    params.worker_count = 1;
    params.poller_count = 1;
    params.slice_size = 16;
    params.max_retries = 1;
    params.slice_timeout_ms = 20;

    std::shared_ptr<UbEndpoint> fenced_endpoint;
    EndpointResolver resolver = [&](const EndpointResolveRequest& request,
                                    std::shared_ptr<UbEndpoint>& endpoint) {
        UbEndpointKey key{request.local_context->topologyId(),
                          request.remote_segment_id, request.remote_topology_id,
                          "local@ub:fake0:eid0"};
        auto status =
            endpoints.getOrCreate(key, request.local_context, endpoint);
        if (!status.ok()) return status;
        if (!fenced_endpoint) fenced_endpoint = endpoint;
        if (endpoint->ready()) return status;
        UbBootstrapDesc peer;
        peer.local_eid = fakeDevice().eid;
        peer.endpoint_generation = 100;
        peer.jetty_ids = {777};
        return endpoint->bind(peer);
    };
    UbWorkers workers(adapter, contexts, topology, &manager, &buffers, &rails,
                      &quota, params, std::move(resolver),
                      [&](const std::shared_ptr<UbEndpoint>& endpoint) {
                          (void)endpoints.retire(endpoint);
                      });
    ASSERT_TRUE(workers.start().ok());
    adapter->holdNextCompletion();
    adapter->dropQuiesceCompletions();

    Request request{};
    request.opcode = Request::WRITE;
    request.source = source.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(target.data());
    request.length = source.size();
    auto task = UbTask::create(request);
    for (size_t offset = 0; offset < request.length; offset += 16) {
        ASSERT_NE(task->addSlice(UbSliceSpec{
                      source.data() + offset,
                      reinterpret_cast<uint64_t>(target.data() + offset), 16,
                      offset, 1}),
                  nullptr);
    }
    ASSERT_TRUE(task->seal());
    ASSERT_TRUE(workers.submit(task).ok());

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (task->transferStatus().s == PENDING &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(task->transferStatus().s, COMPLETED);
    EXPECT_EQ(task->transferStatus().transferred_bytes, source.size());
    EXPECT_EQ(source, target);
    EXPECT_GE(rails.stats(UbPostPath{0, LOCAL_SEGMENT_ID, 0, 1}).timeouts, 1U);
    EXPECT_GE(adapter->quiesceCalls(), 1U);

    EXPECT_EQ(workers.inflightCount(), 0U);
    EXPECT_EQ(quota.activeReservationCount(), 0U);
    ASSERT_NE(fenced_endpoint, nullptr);
    EXPECT_EQ(fenced_endpoint->outstandingWrs(), 0U);
    EXPECT_EQ(fenced_endpoint->outstandingBytes(), 0U);

    Request followup{};
    followup.opcode = Request::WRITE;
    followup.source = source.data();
    followup.target_id = LOCAL_SEGMENT_ID;
    followup.target_offset = reinterpret_cast<uint64_t>(recovered.data());
    followup.length = source.size();
    auto followup_task = UbTask::create(followup);
    for (size_t offset = 0; offset < followup.length; offset += 16) {
        ASSERT_NE(followup_task->addSlice(UbSliceSpec{
                      source.data() + offset,
                      reinterpret_cast<uint64_t>(recovered.data() + offset), 16,
                      offset, 1}),
                  nullptr);
    }
    ASSERT_TRUE(followup_task->seal());
    ASSERT_TRUE(workers.submit(followup_task).ok());

    const auto followup_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (followup_task->transferStatus().s == PENDING &&
           std::chrono::steady_clock::now() < followup_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(followup_task->transferStatus().s, COMPLETED);
    EXPECT_EQ(followup_task->transferStatus().transferred_bytes, source.size());
    EXPECT_EQ(recovered, source);

    EXPECT_TRUE(workers.stop().ok());
    EXPECT_TRUE(endpoints.clear().ok());
    EXPECT_TRUE(buffers.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbNativeDataPathTest, EndpointStoreNeverReusesRetiredGeneration) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ASSERT_TRUE(adapter->initialize().ok());
    auto context = std::make_shared<UbContext>(0, fakeDevice(), adapter);
    ASSERT_TRUE(context->initialize(1, JfcOptions{}).ok());
    EndpointStore store(adapter, 2, 1);
    UbEndpointKey key{0, 9, 0, "peer@ub:fake0:eid0"};
    std::array<std::shared_ptr<UbEndpoint>, 8> concurrent;
    std::array<Status, 8> statuses;
    std::vector<std::thread> threads;
    for (size_t i = 0; i < concurrent.size(); ++i) {
        threads.emplace_back([&, i] {
            statuses[i] = store.getOrCreate(key, context, concurrent[i]);
        });
    }
    for (auto& thread : threads) thread.join();
    for (size_t i = 0; i < concurrent.size(); ++i) {
        ASSERT_TRUE(statuses[i].ok());
        EXPECT_EQ(concurrent[i], concurrent[0]);
    }
    auto first = concurrent[0];
    const uint64_t old_generation = first->generation();
    EXPECT_TRUE(store.retire(key, old_generation));
    std::shared_ptr<UbEndpoint> replacement;
    ASSERT_TRUE(store.getOrCreate(key, context, replacement).ok());
    EXPECT_GT(replacement->generation(), old_generation);
    EXPECT_FALSE(store.retire(key, old_generation));
    EXPECT_EQ(store.get(key), replacement);
    EXPECT_TRUE(store.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbNativeDataPathTest,
     EndpointStoreDoesNotReplaceEndpointWhenCleanupCannotComplete) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    ASSERT_TRUE(adapter->initialize().ok());
    auto context = std::make_shared<UbContext>(0, fakeDevice(), adapter);
    ASSERT_TRUE(context->initialize(1, JfcOptions{}).ok());
    EndpointStore store(adapter, 1, 1);
    UbEndpointKey key{0, 9, 0, "peer@ub:fake0:eid0"};
    std::shared_ptr<UbEndpoint> endpoint;
    ASSERT_TRUE(store.getOrCreate(key, context, endpoint).ok());
    UbBootstrapDesc peer;
    peer.local_eid = fakeDevice().eid;
    peer.endpoint_generation = 100;
    peer.jetty_ids = {777};
    ASSERT_TRUE(endpoint->bind(peer).ok());

    adapter->failResets();
    std::vector<Completion> completions;
    EXPECT_FALSE(endpoint->quiesce(20, completions).ok());

    std::shared_ptr<UbEndpoint> replacement;
    const auto status = store.getOrCreate(key, context, replacement);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(replacement, nullptr);
    EXPECT_EQ(store.size(), 0U);

    adapter->allowResets();
    EXPECT_TRUE(store.clear().ok());
    EXPECT_TRUE(context->shutdown().ok());
    EXPECT_TRUE(adapter->shutdown().ok());
}

TEST(UbNativeDataPathTest, UbTransportRunsSelfReadWriteOverNativeControlPlane) {
    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    // A serialized discovery snapshot is informational. Current local
    // discovery and runtime path health remain the scheduling authorities.
    auto topology = fakeTopology(false);
    auto control = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(control->start(port).ok());
    const std::string segment_name =
        "127.0.0.1:" + std::to_string(static_cast<unsigned>(port));
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.name = segment_name;
                        segment.rpc_server_addr = segment_name;
                        segment.machine_id = "fake-machine";
                        segment.type = SegmentType::Memory;
                        segment.detail = MemorySegmentDesc{};
                        std::get<MemorySegmentDesc>(segment.detail).topology =
                            *topology;
                        return Status::OK();
                    })
                    .ok());

    auto config = std::make_shared<Config>();
    config->set("transports/ub/enable", true);
    config->set("transports/ub/worker_count", 1);
    config->set("transports/ub/poller_count", 1);
    config->set("transports/ub/jfc_per_context", 1);
    config->set("transports/ub/jetty_per_endpoint", 1);
    config->set("transports/ub/max_endpoints", 16);
    config->set("transports/ub/slice_size", 16);
    config->set("transports/ub/max_slices_per_task", 8);
    config->set("transports/ub/max_retries", 1);
    config->set("transports/ub/slice_timeout_ms", 1000);
    config->set("transports/ub/endpoint_cooldown_ms", 100);

    UbTransport transport(adapter);
    std::string mutable_segment_name = segment_name;
    ASSERT_TRUE(
        transport.install(mutable_segment_name, control, topology, config)
            .ok());
    EXPECT_STREQ(transport.getName(), "ub");
    EXPECT_TRUE(transport.supportsCancellation());
    EXPECT_FALSE(transport.supportNotification());
    EXPECT_TRUE(transport.capabilities().dram_to_dram);

    std::array<char, 64> source{};
    std::array<char, 64> target{};
    std::array<char, 144> oversized_source{};
    std::array<char, 144> oversized_target{};
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(100 - i);
    }
    const auto expected = source;
    BufferDesc source_desc{};
    source_desc.addr = reinterpret_cast<uint64_t>(source.data());
    source_desc.length = source.size();
    source_desc.location = kWildcardLocation;
    BufferDesc target_desc{};
    target_desc.addr = reinterpret_cast<uint64_t>(target.data());
    target_desc.length = target.size();
    target_desc.location = kWildcardLocation;
    BufferDesc oversized_source_desc{};
    oversized_source_desc.addr =
        reinterpret_cast<uint64_t>(oversized_source.data());
    oversized_source_desc.length = oversized_source.size();
    oversized_source_desc.location = kWildcardLocation;
    BufferDesc oversized_target_desc{};
    oversized_target_desc.addr =
        reinterpret_cast<uint64_t>(oversized_target.data());
    oversized_target_desc.length = oversized_target.size();
    oversized_target_desc.location = kWildcardLocation;
    MemoryOptions options;
    options.perm = kGlobalReadWrite;
    std::vector<BufferDesc> descriptors{
        source_desc, target_desc, oversized_source_desc, oversized_target_desc};
    ASSERT_TRUE(transport.addMemoryBuffer(descriptors, options).ok());
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        std::get<MemorySegmentDesc>(segment.detail).buffers =
                            descriptors;
                        return Status::OK();
                    })
                    .ok());

    Transport::SubBatchRef rejected_batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(rejected_batch, 1).ok());
    Request oversized_request{};
    oversized_request.opcode = Request::WRITE;
    oversized_request.source = oversized_source.data();
    oversized_request.target_id = LOCAL_SEGMENT_ID;
    oversized_request.target_offset =
        reinterpret_cast<uint64_t>(oversized_target.data());
    oversized_request.length = oversized_source.size();
    EXPECT_TRUE(
        transport.submitTransferTasks(rejected_batch, {oversized_request})
            .IsInvalidArgument());
    EXPECT_TRUE(transport.freeSubBatch(rejected_batch).ok());

    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 3).ok());
    Request request{};
    request.opcode = Request::WRITE;
    request.source = source.data();
    request.target_id = LOCAL_SEGMENT_ID;
    request.target_offset = reinterpret_cast<uint64_t>(target.data());
    request.length = source.size();
    ASSERT_TRUE(transport.submitTransferTasks(batch, {request}).ok());

    TransferStatus transfer{PENDING, 0};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (transfer.s == PENDING &&
           std::chrono::steady_clock::now() < deadline) {
        ASSERT_TRUE(transport.getTransferStatus(batch, 0, transfer).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(transfer.s, COMPLETED);
    EXPECT_EQ(transfer.transferred_bytes, source.size());
    EXPECT_EQ(source, target);
    EXPECT_GT(transport.getEstimatedBandwidth(), 0.0);

    ASSERT_EQ(batch->size(), 1U);
    auto single_slice_request = request;
    single_slice_request.length = 16;
    UbWorkersTestPeer::failSecondEnqueue();
    EXPECT_TRUE(transport
                    .submitTransferTasks(
                        batch, {single_slice_request, single_slice_request})
                    .IsInternalError());
    EXPECT_EQ(batch->size(), 1U);
    transfer = TransferStatus{PENDING, 0};
    ASSERT_TRUE(transport.getTransferStatus(batch, 0, transfer).ok());
    EXPECT_EQ(transfer.s, COMPLETED);
    EXPECT_EQ(transfer.transferred_bytes, source.size());

    source.fill(0);
    Request read_request = request;
    read_request.opcode = Request::READ;
    ASSERT_TRUE(transport.submitTransferTasks(batch, {read_request}).ok());
    EXPECT_EQ(batch->size(), 2U);
    transfer = TransferStatus{PENDING, 0};
    const auto read_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (transfer.s == PENDING &&
           std::chrono::steady_clock::now() < read_deadline) {
        ASSERT_TRUE(transport.getTransferStatus(batch, 1, transfer).ok());
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(transfer.s, COMPLETED);
    EXPECT_EQ(transfer.transferred_bytes, source.size());
    EXPECT_EQ(source, expected);

    std::vector<NicLoadStats> nic_stats;
    ASSERT_TRUE(transport.getNicLoadStats(nic_stats).ok());
    ASSERT_EQ(nic_stats.size(), 1U);
    EXPECT_EQ(nic_stats.front().device_name, "ub:fake0:eid0");
    EXPECT_EQ(nic_stats.front().inflight_bytes, 0U);
    EXPECT_GT(nic_stats.front().ewma_bandwidth_bps, 0.0);

    ASSERT_TRUE(transport.freeSubBatch(batch).ok());
    EXPECT_EQ(batch, nullptr);

    // A failed device fence must make uninstall retryable without destroying
    // pollers, registered memory, or the held WR token.
    Transport::SubBatchRef draining_batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(draining_batch, 1).ok());
    adapter->holdNextCompletion();
    ASSERT_TRUE(transport.submitTransferTasks(draining_batch, {request}).ok());
    const auto posted_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (adapter->pendingCount() == 0 &&
           std::chrono::steady_clock::now() < posted_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(adapter->pendingCount(), 1U);
    adapter->failNextQuiesce();
    EXPECT_FALSE(transport.uninstall().ok());
    EXPECT_EQ(adapter->pendingCount(), 1U);
    adapter->failNextShutdown();
    EXPECT_FALSE(transport.uninstall().ok());
    EXPECT_EQ(adapter->pendingCount(), 0U);
    EXPECT_TRUE(transport.freeSubBatch(draining_batch).ok());
    EXPECT_TRUE(transport.uninstall().ok());
}

TEST(UbNativeDataPathTest,
     ChunkedSubmitRespectsSliceCapWarmupAndBatchIsolation) {
    struct ScopedMaxSegSize {
        explicit ScopedMaxSegSize(const char* value) {
            const char* existing = std::getenv("MC_MAX_SEG_SIZE");
            if (existing != nullptr) {
                had_previous = true;
                previous = existing;
            }
            setenv("MC_MAX_SEG_SIZE", value, 1);
        }
        ~ScopedMaxSegSize() {
            if (had_previous) {
                setenv("MC_MAX_SEG_SIZE", previous.c_str(), 1);
            } else {
                unsetenv("MC_MAX_SEG_SIZE");
            }
        }
        bool had_previous{false};
        std::string previous;
    } env_guard("24");

    auto adapter = std::make_shared<FakeUrmaAdapter>(fakeDevice());
    auto topology = fakeTopology(false);
    auto control = std::make_shared<ControlService>("p2p", "", nullptr);
    uint16_t port = 0;
    ASSERT_TRUE(control->start(port).ok());
    const std::string segment_name =
        "127.0.0.1:" + std::to_string(static_cast<unsigned>(port));
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        segment.name = segment_name;
                        segment.rpc_server_addr = segment_name;
                        segment.machine_id = "fake-machine";
                        segment.type = SegmentType::Memory;
                        segment.detail = MemorySegmentDesc{};
                        std::get<MemorySegmentDesc>(segment.detail).topology =
                            *topology;
                        return Status::OK();
                    })
                    .ok());

    auto config = std::make_shared<Config>();
    config->set("transports/ub/enable", true);
    config->set("transports/ub/worker_count", 1);
    config->set("transports/ub/poller_count", 1);
    config->set("transports/ub/jfc_per_context", 1);
    config->set("transports/ub/jetty_per_endpoint", 1);
    config->set("transports/ub/max_endpoints", 16);
    config->set("transports/ub/slice_size", 16);
    config->set("transports/ub/max_slices_per_task", 4);
    config->set("transports/ub/max_retries", 0);
    config->set("transports/ub/slice_timeout_ms", 1000);
    config->set("transports/ub/endpoint_cooldown_ms", 100);

    UbTransport transport(adapter);
    std::string mutable_segment_name = segment_name;
    ASSERT_TRUE(
        transport.install(mutable_segment_name, control, topology, config)
            .ok());

    std::array<char, 64> source{};
    std::array<char, 64> target{};
    std::array<char, 32> unregistered_local{};
    std::array<char, 32> unregistered_remote{};
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i + 1);
    }

    EXPECT_TRUE(transport.warmupMemory(source.data(), 24));
    EXPECT_FALSE(transport.warmupMemory(source.data(), 25));

    BufferDesc source_desc{};
    source_desc.addr = reinterpret_cast<uint64_t>(source.data());
    source_desc.length = source.size();
    source_desc.location = kWildcardLocation;
    BufferDesc target_desc{};
    target_desc.addr = reinterpret_cast<uint64_t>(target.data());
    target_desc.length = target.size();
    target_desc.location = kWildcardLocation;
    MemoryOptions options;
    options.perm = kGlobalReadWrite;
    std::vector<BufferDesc> descriptors{source_desc, target_desc};
    ASSERT_TRUE(transport.addMemoryBuffer(descriptors, options).ok());
    ASSERT_TRUE(control->segmentManager()
                    .updateLocal([&](SegmentDesc& segment) {
                        std::get<MemorySegmentDesc>(segment.detail).buffers =
                            descriptors;
                        return Status::OK();
                    })
                    .ok());

    // 64 bytes / 16-byte slices = 4 (within max_slices_per_task=4), but chunk
    // seams at 24 and 48 split it into 5 slices -> rejected synchronously.
    Transport::SubBatchRef batch = nullptr;
    ASSERT_TRUE(transport.allocateSubBatch(batch, 6).ok());
    Request split_overflow{};
    split_overflow.opcode = Request::WRITE;
    split_overflow.source = source.data();
    split_overflow.target_id = LOCAL_SEGMENT_ID;
    split_overflow.target_offset = reinterpret_cast<uint64_t>(target.data());
    split_overflow.length = 64;
    EXPECT_TRUE(transport.submitTransferTasks(batch, {split_overflow})
                    .IsInvalidArgument());
    EXPECT_EQ(batch->size(), 0U);

    // A mixed batch containing an unregistered local or remote request must
    // still complete the valid sibling request instead of failing the batch.
    Request valid_write{};
    valid_write.opcode = Request::WRITE;
    valid_write.source = source.data();
    valid_write.target_id = LOCAL_SEGMENT_ID;
    valid_write.target_offset = reinterpret_cast<uint64_t>(target.data());
    valid_write.length = 32;  // crosses the 24-byte seam -> 3 slices <= 4

    Request bad_local = valid_write;
    bad_local.source = unregistered_local.data();

    Request bad_remote = valid_write;
    bad_remote.target_offset =
        reinterpret_cast<uint64_t>(unregistered_remote.data());

    ASSERT_TRUE(
        transport
            .submitTransferTasks(batch, {valid_write, bad_local, bad_remote})
            .ok());
    ASSERT_EQ(batch->size(), 3U);

    auto waitTask = [&](int task_id) {
        TransferStatus status{PENDING, 0};
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (status.s == PENDING &&
               std::chrono::steady_clock::now() < deadline) {
            EXPECT_TRUE(
                transport.getTransferStatus(batch, task_id, status).ok());
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return status;
    };

    const auto good_status = waitTask(0);
    const auto bad_local_status = waitTask(1);
    const auto bad_remote_status = waitTask(2);
    EXPECT_EQ(good_status.s, COMPLETED);
    EXPECT_EQ(good_status.transferred_bytes, 32U);
    for (size_t i = 0; i < 32; ++i) {
        EXPECT_EQ(target[i], source[i]) << "offset " << i;
    }
    EXPECT_EQ(bad_local_status.s, FAILED);
    EXPECT_EQ(bad_remote_status.s, FAILED);

    EXPECT_TRUE(transport.freeSubBatch(batch).ok());
    EXPECT_TRUE(transport.uninstall().ok());
}

}  // namespace
}  // namespace mooncake::tent::ub
