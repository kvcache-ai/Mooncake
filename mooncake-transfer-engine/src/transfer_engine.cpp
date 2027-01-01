// Copyright 2024 KVCache.AI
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

#include <chrono>
#include <condition_variable>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <optional>
#include <thread>
#include <unordered_map>
#ifdef USE_CUDA
#include <cuda_runtime_api.h>
#endif
#include "error.h"
#include "batch_submit.h"
#include "integer_parser.h"

namespace mooncake {
namespace {

bool isTransferEngineEnvEnabled(const char* name) {
    const char* value = std::getenv(name);
    if (value == nullptr) return false;
    return std::strcmp(value, "0") != 0 && std::strcmp(value, "false") != 0 &&
           std::strcmp(value, "off") != 0 && std::strcmp(value, "no") != 0;
}

// Producer events are only ordered by TENT transports; the classic engine
// would silently drop the dependency.
template <typename Requests>
bool hasProducerEvent(const Requests& entries) {
    for (const auto& entry : entries) {
        if (entry.producer_event) return true;
    }
    return false;
}

}  // namespace
}  // namespace mooncake

#ifndef USE_TENT
#include "transfer_engine.h"
#include "show_links.h"
#include "transfer_engine_impl.h"
#include "graceful_shutdown.h"
#include <mutex>
#include <utility>

namespace mooncake {
namespace {

class TransferEngineShutdownToken : public ShutdownToken {
   public:
    explicit TransferEngineShutdownToken(TransferEngine* engine)
        : engine_(engine) {}

    void shutdown() override {
        TransferEngine* engine = nullptr;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            engine = engine_;
            engine_ = nullptr;
        }
        if (engine) engine->freeEngine();
    }

    void detach() override {
        std::lock_guard<std::mutex> lock(mutex_);
        engine_ = nullptr;
    }

   private:
    std::mutex mutex_;
    TransferEngine* engine_;
};

std::shared_ptr<ShutdownToken> registerTransferEngineShutdownToken(
    TransferEngine* engine) {
    auto token = std::make_shared<TransferEngineShutdownToken>(engine);
    registerTokenForShutdown(token);
    return token;
}

void detachShutdownToken(std::shared_ptr<ShutdownToken>& token) {
    if (!token) return;
    token->detach();
    token.reset();
}

}  // namespace

TransferEngine::TransferEngine(bool auto_discover)
    : impl_(std::make_shared<TransferEngineImpl>(auto_discover)),
      batch_submit_executor_(std::make_shared<BatchSubmitExecutor>()) {}

TransferEngine::TransferEngine(bool auto_discover,
                               const std::vector<std::string>& filter)
    : impl_(std::make_shared<TransferEngineImpl>(auto_discover, filter)),
      batch_submit_executor_(std::make_shared<BatchSubmitExecutor>()) {}

TransferEngine::TransferEngine(TransferEngine&& other) noexcept
    : impl_(std::move(other.impl_)),
      prepared_lifetime_(std::move(other.prepared_lifetime_)),
      batch_submit_executor_(std::move(other.batch_submit_executor_)),
      impl_tent_(std::move(other.impl_tent_)),
      metadata_conn_string_(std::move(other.metadata_conn_string_)),
      use_tent_(other.use_tent_) {
    const bool shutdown_enabled = static_cast<bool>(other.shutdown_token_);
    detachShutdownToken(other.shutdown_token_);
    if (shutdown_enabled) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
        installGracefulShutdownHandlers();
    }
}

TransferEngine& TransferEngine::operator=(TransferEngine&& other) noexcept {
    if (this == &other) return *this;
    freeEngine();
    impl_ = std::move(other.impl_);
    prepared_lifetime_ = std::move(other.prepared_lifetime_);
    batch_submit_executor_ = std::move(other.batch_submit_executor_);
    impl_tent_ = std::move(other.impl_tent_);
    tent_device_filter_ = std::move(other.tent_device_filter_);
    metadata_conn_string_ = std::move(other.metadata_conn_string_);
    use_tent_ = other.use_tent_;
    const bool shutdown_enabled = static_cast<bool>(other.shutdown_token_);
    detachShutdownToken(other.shutdown_token_);
    if (shutdown_enabled) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
        installGracefulShutdownHandlers();
    }
    return *this;
}

TransferEngine::~TransferEngine() { freeEngine(); }

int TransferEngine::init(const std::string& metadata_conn_string,
                         const std::string& local_server_name,
                         const std::string& ip_or_host_name,
                         uint64_t rpc_port) {
    const int result = impl_->init(metadata_conn_string, local_server_name,
                                   ip_or_host_name, rpc_port);
    if (result == 0) metadata_conn_string_ = metadata_conn_string;
    return result;
}

int TransferEngine::init(const std::string& metadata_conn_string,
                         const std::string& local_server_name,
                         const std::string& ip_or_host_name, uint64_t rpc_port,
                         const std::string& protocol) {
    if (protocol == "mnnvl" || protocol == "nvlink_host")
        return ERR_NOT_IMPLEMENTED;
    impl_->applyProtocolHint(protocol);
    return init(metadata_conn_string, local_server_name, ip_or_host_name,
                rpc_port);
}

int TransferEngine::freeEngine() {
    if (batch_submit_executor_) batch_submit_executor_->shutdown();
    metadata_conn_string_.clear();
    detachShutdownToken(shutdown_token_);
    if (impl_) {
        if (impl_.use_count() == 1) impl_->freeEngine();
        impl_.reset();
    }
    return 0;
}

Transport* TransferEngine::installTransport(const std::string& proto,
                                            void** args) {
    return impl_->installTransport(proto, args);
}

int TransferEngine::uninstallTransport(const std::string& proto) {
    return impl_->uninstallTransport(proto);
}

std::string TransferEngine::getLocalIpAndPort() {
    return impl_->getLocalIpAndPort();
}

int TransferEngine::getRpcPort() { return impl_->getRpcPort(); }

SegmentHandle TransferEngine::openSegment(const std::string& segment_name) {
    return impl_->openSegment(segment_name);
}

Status TransferEngine::CheckSegmentStatus(SegmentID sid) {
    return impl_->CheckSegmentStatus(sid);
}

int TransferEngine::closeSegment(SegmentHandle handle) {
    return impl_->closeSegment(handle);
}

int TransferEngine::removeLocalSegment(const std::string& segment_name) {
    return impl_->removeLocalSegment(segment_name);
}

int TransferEngine::enableMemoryRegistrationReuse() {
    return impl_->enableMemoryRegistrationReuse();
}

int TransferEngine::registerLocalMemory(void* addr, size_t length,
                                        const std::string& location,
                                        bool remote_accessible,
                                        bool update_metadata) {
    return impl_->registerLocalMemory(addr, length, location, remote_accessible,
                                      update_metadata);
}

int TransferEngine::registerLocalMemory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible, bool update_metadata, bool require_remote_export,
    uint64_t allocation_base, size_t allocation_length) {
    // The classic engine has no export path; the recorded extent only means
    // something to a transport that publishes a fabric handle.
    (void)allocation_base;
    (void)allocation_length;
    if (require_remote_export) return ERR_NOT_IMPLEMENTED;
    return impl_->registerLocalMemory(addr, length, location, remote_accessible,
                                      update_metadata);
}

int TransferEngine::unregisterLocalMemory(void* addr, bool update_metadata) {
    return impl_->unregisterLocalMemory(addr, update_metadata);
}

void* TransferEngine::allocateSharedMemory(size_t length) {
    return impl_->allocateSharedMemory(length);
}

void* TransferEngine::allocateSharedMemory(size_t length,
                                           const SharedMemoryOptions& opt) {
    return impl_->allocateSharedMemory(length, opt);
}

int TransferEngine::freeSharedMemory(void* addr) {
    return impl_->freeSharedMemory(addr);
}

Status TransferEngine::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->submitTransfer(batch_id, entries);
}

Status TransferEngine::submitScatterTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->submitTransfer(batch_id, entries);
}

Status TransferEngine::submitTransferWithNotify(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    TransferMetadata::NotifyDesc notify_msg) {
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->submitTransferWithNotify(batch_id, entries, notify_msg);
}

#ifdef ENABLE_MULTI_PROTOCOL
// Multi-protocol API (only available when ENABLE_MULTI_PROTOCOL is defined)
int TransferEngine::mp_registerLocalMemory(
    std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
        buffer_map) {
    return impl_->mp_registerLocalMemory(buffer_map);
}

int TransferEngine::mp_unregisterLocalMemory(
    std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
        buffer_map) {
    return impl_->mp_unregisterLocalMemory(buffer_map);
}

Status TransferEngine::mp_submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    std::string& proto) {
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->mp_submitTransfer(batch_id, entries, proto);
}

Status TransferEngine::mp_submitTransferWithNotify(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    TransferMetadata::NotifyDesc notify_msg, std::string& proto) {
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->mp_submitTransferWithNotify(batch_id, entries, notify_msg,
                                              proto);
}
#endif

int TransferEngine::registerLocalMemoryBatch(
    const std::vector<BufferEntry>& buffer_list, const std::string& location) {
    return impl_->registerLocalMemoryBatch(buffer_list, location);
}

int TransferEngine::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    return impl_->unregisterLocalMemoryBatch(addr_list);
}

BatchID TransferEngine::allocateBatchID(size_t batch_size) {
    return impl_->allocateBatchID(batch_size);
}

Status TransferEngine::freeBatchID(BatchID batch_id) {
    return impl_->freeBatchID(batch_id);
}

Status TransferEngine::cancelBatch(BatchID batch_id) {
    return impl_->cancelBatch(batch_id);
}

int TransferEngine::getNotifies(
    std::vector<TransferMetadata::NotifyDesc>& notifies) {
    return impl_->getNotifies(notifies);
}

int TransferEngine::sendNotifyByID(SegmentID target_id,
                                   TransferMetadata::NotifyDesc notify_msg) {
    return impl_->sendNotifyByID(target_id, notify_msg);
}

int TransferEngine::sendNotifyByName(std::string remote_agent,
                                     TransferMetadata::NotifyDesc notify_msg) {
    return impl_->sendNotifyByName(std::move(remote_agent), notify_msg);
}

PeerLiveness TransferEngine::probePeerAliveByID(SegmentID target_id) {
    return impl_->probePeerAliveByID(target_id) == 0
               ? PeerLiveness::Alive
               : PeerLiveness::Unreachable;
}

Status TransferEngine::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus& status) {
    return impl_->getTransferStatus(batch_id, task_id, status);
}

Status TransferEngine::getTaskCongestionState(
    BatchID batch_id, size_t task_id, TaskCongestionState& state) const {
    return impl_->getTaskCongestionState(batch_id, task_id, state);
}

Status TransferEngine::getTaskCongestionDetail(
    BatchID batch_id, size_t task_id, TaskCongestionDetail& detail) const {
    return impl_->getTaskCongestionDetail(batch_id, task_id, detail);
}

Status TransferEngine::getBatchTransferStatus(BatchID batch_id,
                                              TransferStatus& status) {
    return impl_->getBatchTransferStatus(batch_id, status);
}

Status TransferEngine::waitBatchOnStream(BatchID, void*) {
    return Status::NotImplemented("waitBatchOnStream requires TENT");
}

int TransferEngine::completionFd() const { return impl_->completionFd(); }

Status TransferEngine::enableBatchCompletionNotification(BatchID batch_id) {
    return impl_->enableBatchCompletionNotification(batch_id);
}

Status TransferEngine::drainCompletions(std::vector<BatchCompletion>& out) {
    return impl_->drainCompletions(out);
}

Status TransferEngine::getNicLoadStats(std::vector<NicLoadStats>& stats) const {
    stats.clear();
    return Status::OK();
}

Transport* TransferEngine::getTransport(const std::string& proto) {
    return impl_->getTransport(proto);
}

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
device::P2pTransport* TransferEngine::getOrCreateP2pTransport(int num_ranks) {
    return impl_->getOrCreateP2pTransport(num_ranks);
}

device::RdmaTransport* TransferEngine::getOrCreateRdmaTransport(
    const std::vector<std::string>& device_filter) {
    return impl_->getOrCreateRdmaTransport(device_filter);
}
#endif

#ifdef USE_NCCL_DEVICE
device::NcclTransport* TransferEngine::getOrCreateNcclTransport() {
    return impl_->getOrCreateNcclTransport();
}
#endif

bool TransferEngine::isTcpOnly() const { return impl_->isTcpOnly(); }

int TransferEngine::syncSegmentCache(const std::string& segment_name) {
    return impl_->syncSegmentCache(segment_name);
}

std::shared_ptr<TransferMetadata> TransferEngine::getMetadata() {
    return impl_->getMetadata();
}

bool TransferEngine::checkOverlap(void* addr, uint64_t length) {
    return impl_->checkOverlap(addr, length);
}

void TransferEngine::setAutoDiscover(bool auto_discover) {
    impl_->setAutoDiscover(auto_discover);
}

void TransferEngine::setAutoDiscover(const AutoDiscoverConfig& config) {
    impl_->setAutoDiscover(config);
}

void TransferEngine::setRdmaNotifyEnabled(bool enabled) {
    impl_->setRdmaNotifyEnabled(enabled);
}

void* TransferEngine::getBaseAddr() { return impl_->getBaseAddr(); }

void TransferEngine::setWhitelistFilters(std::vector<std::string>&& filters) {
    impl_->setWhitelistFilters(std::move(filters));
}

int TransferEngine::numContexts() const { return impl_->numContexts(); }

std::shared_ptr<Topology> TransferEngine::getLocalTopology() {
    return impl_->getLocalTopology();
}

std::string TransferEngine::getLocalTopologyString() {
    auto topo = impl_->getLocalTopology();
    return topo ? topo->toString() : "{}";
}

void TransferEngine::enableGracefulShutdown() {
    if (!shutdown_token_) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
    }
    installGracefulShutdownHandlers();
}

std::string TransferEngine::showLinks(bool json) const {
    if (!impl_) return "{}";
    return json ? buildShowLinksJson(impl_.get())
                : buildShowLinksReadable(impl_.get());
}

}  // namespace mooncake
#else
#include "error.h"
#include "transfer_engine.h"
#include "transfer_engine_impl.h"
#include "tent/transfer_engine.h"
#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/runtime/topology.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "topology.h"
#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || defined(USE_MEMFABRIC)
#include "config.h"
#endif

#include <mutex>
#include <utility>
#include "graceful_shutdown.h"
#include "show_links.h"

namespace mooncake {
namespace {

#ifdef USE_TENT
std::optional<tent::Request::OpCode> toTentOpcode(
    TransferRequest::OpCode opcode);
std::optional<tent::IntentType> toTentIntent(int intent_type);
#endif

int tentToClassicError(tent::Status::Code code) {
    using Code = tent::Status::Code;
    // Integer-returning classic APIs use ERR_*, whose values do not match
    // TENT's status codes even after negation.
    switch (code) {
        case Code::kOk:
            return 0;
        case Code::kInvalidArgument:
        case Code::kInvalidEntry:
            return ERR_INVALID_ARGUMENT;
        case Code::kTooManyRequests:
            return ERR_TOO_MANY_REQUESTS;
        case Code::kAddressNotRegistered:
            return ERR_ADDRESS_NOT_REGISTERED;
        case Code::kDeviceNotFound:
            return ERR_DEVICE_NOT_FOUND;
        case Code::kInvalidMetadataType:
        case Code::kNeedsRefreshCache:
        case Code::kMetadataError:
            return ERR_METADATA;
        case Code::kRpcServiceError:
        case Code::kRpcConnectionError:
            return ERR_SOCKET;
        case Code::kMalformedJson:
            return ERR_MALFORMED_JSON;
        case Code::kNotImplemented:
            return ERR_NOT_IMPLEMENTED;
        default:
            // Broad transport/internal errors and future codes have no exact
            // classic equivalent; keep them negative without guessing a cause.
            return ERR_CONTEXT;
    }
}

class TentCompatibilityTransport final : public Transport {
   public:
    BatchID allocateBatchID(size_t) override { return INVALID_BATCH_ID; }

    Status freeBatchID(BatchID) override {
        return Status::NotImplemented(
            "TENT compatibility transport does not free batches");
    }

    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest>&) override {
        return Status::NotImplemented(
            "TENT compatibility transport does not submit transfers");
    }

    Status getTransferStatus(BatchID, size_t, TransferStatus&) override {
        return Status::NotImplemented(
            "TENT compatibility transport does not report transfer status");
    }

    Status submitTransferTask(const std::vector<TransferTask*>&) override {
        return Status::NotImplemented(
            "TENT compatibility transport does not submit transfer tasks");
    }

   private:
    int registerLocalMemory(void*, size_t, const std::string&, bool,
                            bool) override {
        return ERR_NOT_IMPLEMENTED;
    }

    int unregisterLocalMemory(void*, bool) override {
        return ERR_NOT_IMPLEMENTED;
    }

    int registerLocalMemoryBatch(const std::vector<BufferEntry>&,
                                 const std::string&) override {
        return ERR_NOT_IMPLEMENTED;
    }

    int unregisterLocalMemoryBatch(const std::vector<void*>&) override {
        return ERR_NOT_IMPLEMENTED;
    }

    const char* getName() const override { return "tent_compat"; }
};

class TransferEngineShutdownToken : public ShutdownToken {
   public:
    explicit TransferEngineShutdownToken(TransferEngine* engine)
        : engine_(engine) {}

    void shutdown() override {
        TransferEngine* engine = nullptr;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            engine = engine_;
            engine_ = nullptr;
        }
        if (engine) engine->freeEngine();
    }

    void detach() override {
        std::lock_guard<std::mutex> lock(mutex_);
        engine_ = nullptr;
    }

   private:
    std::mutex mutex_;
    TransferEngine* engine_;
};

std::shared_ptr<ShutdownToken> registerTransferEngineShutdownToken(
    TransferEngine* engine) {
    auto token = std::make_shared<TransferEngineShutdownToken>(engine);
    registerTokenForShutdown(token);
    return token;
}

void detachShutdownToken(std::shared_ptr<ShutdownToken>& token) {
    if (!token) return;
    token->detach();
    token.reset();
}

}  // namespace

TransferEngine::TransferEngine(bool auto_discover) {
    if (isTransferEngineEnvEnabled("MC_USE_TENT") ||
        isTransferEngineEnvEnabled("MC_USE_TEV1")) {
        use_tent_ = true;
    }
    if (!use_tent_) {
        impl_ = std::make_shared<TransferEngineImpl>(auto_discover);
        batch_submit_executor_ = std::make_shared<BatchSubmitExecutor>();
    }
}

Status TransferEngine::submitScatterTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    if (use_tent_) {
        std::vector<mooncake::tent::Request> requests;
        requests.reserve(entries.size());
        for (const auto& item : entries) {
            mooncake::tent::Request req;
            req.opcode =
                static_cast<mooncake::tent::Request::OpCode>(item.opcode);
            req.length = item.length;
            req.source = item.source;
            req.target_id = item.target_id;
            req.target_offset = item.target_offset;
            req.transport_hint =
                mooncake::tent::c_to_transport_hint(item.transport_hint);
            req.producer_event = item.producer_event;
            requests.push_back(req);
        }
        auto status = impl_tent_->submitTransferRequiringPostSubmitCancellation(
            batch_id, requests);
        if (status.ok()) return Status::OK();
        if (status.IsNotImplemented())
            return Status::NotImplemented(status.message());
        return Status::Context(status.ToString());
    }
    if (hasProducerEvent(entries))
        return Status::NotImplemented("producer_event requires TENT");
    return impl_->submitTransfer(batch_id, entries);
}

TransferEngine::TransferEngine(bool auto_discover,
                               const std::vector<std::string>& filter) {
    if (isTransferEngineEnvEnabled("MC_USE_TENT") ||
        isTransferEngineEnvEnabled("MC_USE_TEV1")) {
        use_tent_ = true;
    }
    if (use_tent_) {
        tent_device_filter_ = filter;
    } else {
        impl_ = std::make_shared<TransferEngineImpl>(auto_discover, filter);
        batch_submit_executor_ = std::make_shared<BatchSubmitExecutor>();
    }
}

TransferEngine::TransferEngine(TransferEngine&& other) noexcept
    : impl_(std::move(other.impl_)),
      prepared_lifetime_(std::move(other.prepared_lifetime_)),
      batch_submit_executor_(std::move(other.batch_submit_executor_)),
      impl_tent_(std::move(other.impl_tent_)),
      tent_compat_transport_(std::move(other.tent_compat_transport_)),
      shutdown_token_(nullptr),
      tent_device_filter_(std::move(other.tent_device_filter_)),
      tent_rdma_notify_enabled_(other.tent_rdma_notify_enabled_),
      metadata_conn_string_(std::move(other.metadata_conn_string_)),
      use_tent_(other.use_tent_) {
    const bool shutdown_enabled = static_cast<bool>(other.shutdown_token_);
    detachShutdownToken(other.shutdown_token_);
    if (shutdown_enabled) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
        installGracefulShutdownHandlers();
    }
}

TransferEngine& TransferEngine::operator=(TransferEngine&& other) noexcept {
    if (this == &other) return *this;
    freeEngine();
    impl_ = std::move(other.impl_);
    prepared_lifetime_ = std::move(other.prepared_lifetime_);
    batch_submit_executor_ = std::move(other.batch_submit_executor_);
    impl_tent_ = std::move(other.impl_tent_);
    tent_compat_transport_ = std::move(other.tent_compat_transport_);
    tent_device_filter_ = std::move(other.tent_device_filter_);
    tent_rdma_notify_enabled_ = other.tent_rdma_notify_enabled_;
    metadata_conn_string_ = std::move(other.metadata_conn_string_);
    use_tent_ = other.use_tent_;
    const bool shutdown_enabled = static_cast<bool>(other.shutdown_token_);
    detachShutdownToken(other.shutdown_token_);
    if (shutdown_enabled) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
        installGracefulShutdownHandlers();
    }
    return *this;
}

TransferEngine::~TransferEngine() { freeEngine(); }

static std::pair<std::string, std::string> parseConnectionStringInternal(
    const std::string& conn_string) {
    std::pair<std::string, std::string> result;
    std::string proto = "etcd";
    std::string domain;
    std::size_t pos = conn_string.find("://");

    if (pos != std::string::npos) {
        proto = conn_string.substr(0, pos);
        domain = conn_string.substr(pos + 3);
    } else if (conn_string == P2PHANDSHAKE) {
        proto = "";
        domain = P2PHANDSHAKE;
    } else {
        domain = conn_string;
    }

    result.first = proto;
    result.second = domain;
    return result;
}

std::shared_ptr<mooncake::tent::Config> TransferEngine::buildTentConfig(
    const std::string& metadata_conn_string,
    const std::string& local_server_name) const {
    auto config = std::make_shared<mooncake::tent::Config>();
    if (!local_server_name.empty())
        config->set("local_segment_name", local_server_name);
    if (metadata_conn_string == P2PHANDSHAKE) {
        config->set("metadata_type", "p2p");
    } else {
        auto [type, servers] =
            parseConnectionStringInternal(metadata_conn_string);
        if (!type.empty()) config->set("metadata_type", type);
        if (!servers.empty()) config->set("metadata_servers", servers);
    }
    if (!tent_device_filter_.empty()) {
        config->set("topology/rdma_whitelist", tent_device_filter_);
    }
    if (tent_rdma_notify_enabled_) {
        config->set("transports/rdma/endpoint/enable_notifications",
                    *tent_rdma_notify_enabled_);
    }
    return config;
}

int TransferEngine::init(const std::string& metadata_conn_string,
                         const std::string& local_server_name,
                         const std::string& ip_or_host_name,
                         uint64_t rpc_port) {
    return init(metadata_conn_string, local_server_name, ip_or_host_name,
                rpc_port, "");
}

int TransferEngine::init(const std::string& metadata_conn_string,
                         const std::string& local_server_name,
                         const std::string& ip_or_host_name, uint64_t rpc_port,
                         const std::string& protocol) {
    const bool mnnvl_protocol =
        protocol == "mnnvl" || protocol == "nvlink_host";
    if (mnnvl_protocol && !use_tent_) {
        LOG(ERROR) << "protocol=" << protocol
                   << " requires MC_USE_TENT=1 (TENT MNNVL/Fabric engine)";
        return ERR_NOT_IMPLEMENTED;
    }
    if (!use_tent_) {
        impl_->applyProtocolHint(protocol);
        const int result = impl_->init(metadata_conn_string, local_server_name,
                                       ip_or_host_name, rpc_port);
        if (result == 0) metadata_conn_string_ = metadata_conn_string;
        return result;
    } else {
        auto config = buildTentConfig(metadata_conn_string, local_server_name);
        if (mnnvl_protocol) {
            // Protocol setup only: install MNNVL and give it the fabric EGM
            // allocation mode. Strictness is per buffer, requested by the
            // caller through registerLocalMemory(..., require_remote_export),
            // so an engine that also serves plain traffic keeps its other
            // transports, failover and dispatch settings.
            config->set("transports/mnnvl/enable", true);
            config->set("transports/mnnvl/egm", true);
            config->set("transports/nvlink/handle_type", "fabric");
        }
        if (protocol == "tcp") {
            mooncake::tent::ConfigHelper::forceTcp(*config);
            if (!std::getenv("MC_FORCE_TCP")) {
                LOG(INFO) << "protocol=tcp, forcing TENT memory transfers to "
                             "use TCP";
            }
        }
        if (protocol == "efa") {
            if (std::getenv("MC_FORCE_TCP")) {
                mooncake::tent::ConfigHelper::forceTcp(*config);
                LOG(INFO) << "MC_FORCE_TCP overrides protocol=efa, forcing "
                             "TENT TCP";
            } else {
#ifdef USE_FABRIC
                mooncake::tent::ConfigHelper::forceFabric(*config, "efa");
                if (!tent_device_filter_.empty()) {
                    config->set("transports/fabric/devices",
                                tent_device_filter_);
                }
                LOG(INFO) << "protocol=efa, requiring TENT Fabric EFA";
#else
                LOG(ERROR) << "protocol=efa requires a TENT build with Fabric";
                return ERR_NOT_IMPLEMENTED;
#endif
            }
        }
#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
        // Store still constructs TENT through this classic init() shim, not
        // tent::TransferEngine(Config) directly. Copy Dummy-real flags until
        // Store creates the native engine itself.
        if (globalConfig().ascend_agent_mode) {
            config->set("transports/ascend_direct/agent_mode", true);
        }
        if (globalConfig().ascend_standalone_pairwise) {
            config->set("transports/ascend_direct/standalone_pairwise", true);
        }
        if (globalConfig().ascend_store_te_init) {
            config->set("transports/ascend_direct/store_te_init", true);
            if (globalConfig().ascend_use_fabric_mem) {
                config->set("transports/ascend_direct/fabric_mem", true);
            }
        }
#endif
#ifdef USE_MEMFABRIC
        config->set("transports/memfabric/store_te_init",
                    globalConfig().ascend_store_te_init);
#endif
        impl_tent_ = std::make_shared<mooncake::tent::TransferEngine>(config);
        if (!impl_tent_->available()) return ERR_CONTEXT;
        metadata_conn_string_ = metadata_conn_string;
        return 0;
    }
}

int TransferEngine::freeEngine() {
    if (batch_submit_executor_) batch_submit_executor_->shutdown();
    metadata_conn_string_.clear();
    detachShutdownToken(shutdown_token_);
    {
        std::lock_guard<std::mutex> lock(tent_compat_transport_mutex_);
        tent_compat_transport_.reset();
    }
    if (!use_tent_ && impl_) {
        if (impl_.use_count() == 1) impl_->freeEngine();
        impl_.reset();
    } else {
        impl_tent_.reset();
    }
    return 0;
}

Transport* TransferEngine::installTransport(const std::string& proto,
                                            void** args) {
    if (use_tent_) {
        (void)proto;
        (void)args;
        std::call_once(tent_compat_log_once_, [] {
            LOG(INFO) << "installTransport is a compatibility no-op for TENT";
        });
        std::lock_guard<std::mutex> lock(tent_compat_transport_mutex_);
        if (!tent_compat_transport_) {
            tent_compat_transport_ =
                std::make_unique<TentCompatibilityTransport>();
        }
        return tent_compat_transport_.get();
    } else {
        return impl_->installTransport(proto, args);
    }
}

int TransferEngine::uninstallTransport(const std::string& proto) {
    if (use_tent_)
        return 0;
    else
        return impl_->uninstallTransport(proto);
}

std::string TransferEngine::getLocalIpAndPort() {
    if (use_tent_) {
        // Store handshake and openSegment must use the advertised segment
        // name, not a reconstructed host:port that can disagree with it.
        auto name = impl_tent_->getSegmentName();
        if (!name.empty()) {
            return name;
        }
        return impl_tent_->getRpcServerAddress() + ":" +
               std::to_string(impl_tent_->getRpcServerPort());
    } else
        return impl_->getLocalIpAndPort();
}

int TransferEngine::getRpcPort() {
    if (use_tent_) {
        return impl_tent_->getRpcServerPort();
    } else
        return impl_->getRpcPort();
}

SegmentHandle TransferEngine::openSegment(const std::string& segment_name) {
    if (use_tent_) {
        SegmentHandle handle;
        auto status = impl_tent_->openSegment(handle, segment_name);
        if (!status.ok())
            return static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT);
        return handle;
    } else
        return impl_->openSegment(segment_name);
}

Status TransferEngine::CheckSegmentStatus(SegmentID sid) {
    if (use_tent_) {
        // TENT owns its segment cache, so actively probe the peer instead of
        // reporting OK unconditionally. Returning OK here left classic callers
        // (e.g. the Python wrapper's handle_map_) holding a dead peer's cached
        // handle forever, because they only evict the handle on a non-OK
        // status. A stale/unknown handle or an unreachable peer makes
        // probePeerAliveByID fail (invalid handle, empty RPC address, or RPC
        // error); surface that as a non-OK status so the caller closes and
        // re-opens the segment on the next transfer. Refs #3995
        // (P0-stale-handle).
        auto probe_status = impl_tent_->probePeerAliveByID(sid);
        if (probe_status.ok()) return Status::OK();
        return Status::Endpoint(std::string(probe_status.message()));
    } else
        return impl_->CheckSegmentStatus(sid);
}

int TransferEngine::closeSegment(SegmentHandle handle) {
    if (use_tent_) {
        auto status = impl_tent_->closeSegment(handle);
        return tentToClassicError(status.code());
    } else
        return impl_->closeSegment(handle);
}

int TransferEngine::removeLocalSegment(const std::string& segment_name) {
    if (use_tent_)
        return 0;
    else
        return impl_->removeLocalSegment(segment_name);
}

int TransferEngine::enableMemoryRegistrationReuse() {
    if (use_tent_) return ERR_NOT_IMPLEMENTED;
    return impl_->enableMemoryRegistrationReuse();
}

int TransferEngine::registerLocalMemory(void* addr, size_t length,
                                        const std::string& location,
                                        bool remote_accessible,
                                        bool update_metadata) {
    return registerLocalMemory(addr, length, location, remote_accessible,
                               update_metadata,
                               /*require_remote_export=*/false,
                               /*allocation_base=*/0,
                               /*allocation_length=*/0);
}

int TransferEngine::registerLocalMemory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible, bool update_metadata, bool require_remote_export,
    uint64_t allocation_base, size_t allocation_length) {
    if (use_tent_) {
        if (!impl_tent_ || !impl_tent_->available()) return ERR_CONTEXT;
        mooncake::tent::MemoryOptions option;
        if (require_remote_export) {
            // MNNVL is the only transport that publishes an export; pinning
            // the range to it keeps the selector from inventing a route that
            // cannot carry the other side.
            option.type = mooncake::tent::MNNVL;
            option.require_remote_export = true;
            // The allocator's recorded mapping extent, when the caller has it.
            option.allocation_base = allocation_base;
            option.allocation_length = allocation_length;
        }
        option.perm = remote_accessible ? mooncake::tent::kGlobalReadWrite
                                        : mooncake::tent::kLocalReadWrite;
        if (!location.empty() && location != kWildcardLocation)
            option.location = location;
        auto status = impl_tent_->registerLocalMemory(addr, length, option);
        return tentToClassicError(status.code());
    } else {
        if (require_remote_export) return ERR_NOT_IMPLEMENTED;
        return impl_->registerLocalMemory(addr, length, location,
                                          remote_accessible, update_metadata);
    }
}

int TransferEngine::unregisterLocalMemory(void* addr, bool update_metadata) {
    if (use_tent_) {
        auto status = impl_tent_->unregisterLocalMemory(addr);
        return tentToClassicError(status.code());
    } else
        return impl_->unregisterLocalMemory(addr, update_metadata);
}

void* TransferEngine::allocateSharedMemory(size_t length) {
    if (use_tent_) {
        LOG(WARNING) << "allocateSharedMemory is classic TE only; use TENT "
                        "allocateLocalMemory with SHM enabled";
        return nullptr;
    }
    return impl_->allocateSharedMemory(length);
}

void* TransferEngine::allocateSharedMemory(size_t length,
                                           const SharedMemoryOptions& opt) {
    if (use_tent_) {
        LOG(WARNING) << "allocateSharedMemory is classic TE only; use TENT "
                        "allocateLocalMemory with SHM enabled";
        return nullptr;
    }
    return impl_->allocateSharedMemory(length, opt);
}

int TransferEngine::freeSharedMemory(void* addr) {
    if (use_tent_) return ERR_NOT_IMPLEMENTED;
    return impl_->freeSharedMemory(addr);
}

int TransferEngine::registerLocalMemoryBatch(
    const std::vector<BufferEntry>& buffer_list, const std::string& location) {
    if (use_tent_) {
        mooncake::tent::MemoryOptions option;
        if (!location.empty() && location != kWildcardLocation)
            option.location = location;
        std::vector<void*> addr_list;
        std::vector<size_t> size_list;
        for (auto& buffer : buffer_list) {
            addr_list.push_back(buffer.addr);
            size_list.push_back(buffer.length);
        }
        auto status =
            impl_tent_->registerLocalMemory(addr_list, size_list, option);
        return tentToClassicError(status.code());
    } else {
        return impl_->registerLocalMemoryBatch(buffer_list, location);
    }
}

int TransferEngine::unregisterLocalMemoryBatch(
    const std::vector<void*>& addr_list) {
    if (use_tent_) {
        auto status = impl_tent_->unregisterLocalMemory(addr_list);
        return tentToClassicError(status.code());
    } else {
        return impl_->unregisterLocalMemoryBatch(addr_list);
    }
}

BatchID TransferEngine::allocateBatchID(size_t batch_size) {
    if (use_tent_) {
        const auto batch_id = impl_tent_->allocateBatch(batch_size);
        return batch_id == 0 ? INVALID_BATCH_ID : batch_id;
    } else {
        return impl_->allocateBatchID(batch_size);
    }
}

Status TransferEngine::freeBatchID(BatchID batch_id) {
    if (use_tent_) {
        auto status = impl_tent_->freeBatch(batch_id);
        if (!status.ok())
            return Status::Context(status.ToString());
        else
            return Status::OK();
    } else {
        return impl_->freeBatchID(batch_id);
    }
}

Status TransferEngine::cancelBatch(BatchID batch_id) {
    if (use_tent_)
        return Status::NotImplemented(
            "TransferEngine::cancelBatch is not supported with TENT");
    return impl_->cancelBatch(batch_id);
}

static Status convertTentRequests(const std::vector<TransferRequest>& entries,
                                  std::vector<tent::Request>& requests) {
    requests.reserve(entries.size());
    for (auto& item : entries) {
        mooncake::tent::Request req;
        auto opcode = toTentOpcode(item.opcode);
        auto intent = toTentIntent(item.intent_type);
        if (!opcode || !intent)
            return Status::InvalidArgument("invalid TENT transfer request");
        req.opcode = *opcode;
        req.length = item.length;
        req.source = item.source;
        req.target_id = item.target_id;
        req.target_offset = item.target_offset;
        req.priority = item.priority;
        req.transport_hint =
            mooncake::tent::c_to_transport_hint(item.transport_hint);
        req.intent_type = *intent;
        req.producer_event = item.producer_event;
        requests.push_back(req);
    }
    return Status::OK();
}

Status TransferEngine::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    if (use_tent_) {
        std::vector<mooncake::tent::Request> requests;
        auto converted = convertTentRequests(entries, requests);
        if (!converted.ok()) return converted;
        auto status = impl_tent_->submitTransfer(batch_id, requests);
        if (!status.ok())
            return Status::Context(status.ToString());
        else
            return Status::OK();
    } else {
        if (hasProducerEvent(entries))
            return Status::NotImplemented("producer_event requires TENT");
        return impl_->submitTransfer(batch_id, entries);
    }
}

Status TransferEngine::submitTransferWithNotify(
    BatchID batch_id, const std::vector<TransferRequest>& entries,
    TransferMetadata::NotifyDesc notify_msg) {
    if (use_tent_) {
        std::vector<mooncake::tent::Request> requests;
        auto converted = convertTentRequests(entries, requests);
        if (!converted.ok()) return converted;
        mooncake::tent::Notification notifi;
        notifi.name = notify_msg.name;
        notifi.msg = notify_msg.notify_msg;
        auto status = impl_tent_->submitTransfer(batch_id, requests, notifi);
        if (!status.ok())
            return Status::Context(status.ToString());
        else
            return Status::OK();
    } else {
        if (hasProducerEvent(entries))
            return Status::NotImplemented("producer_event requires TENT");
        return impl_->submitTransferWithNotify(batch_id, entries, notify_msg);
    }
}

int TransferEngine::getNotifies(
    std::vector<TransferMetadata::NotifyDesc>& notifies) {
    if (use_tent_) {
        std::vector<mooncake::tent::Notification> notifi_list;
        auto status = impl_tent_->receiveNotification(notifi_list);
        for (auto& entry : notifi_list) {
            TransferMetadata::NotifyDesc desc;
            desc.name = entry.name;
            desc.notify_msg = entry.msg;
            notifies.push_back(desc);
        }
        return tentToClassicError(status.code());
    } else
        return impl_->getNotifies(notifies);
}

int TransferEngine::sendNotifyByID(SegmentID target_id,
                                   TransferMetadata::NotifyDesc notify_msg) {
    if (use_tent_) {
        mooncake::tent::Notification notifi;
        notifi.name = notify_msg.name;
        notifi.msg = notify_msg.notify_msg;
        auto status = impl_tent_->sendNotification(target_id, notifi);
        return tentToClassicError(status.code());
    } else
        return impl_->sendNotifyByID(target_id, notify_msg);
}

int TransferEngine::sendNotifyByName(std::string remote_agent,
                                     TransferMetadata::NotifyDesc notify_msg) {
    if (use_tent_) {
        mooncake::tent::Notification notifi;
        notifi.name = notify_msg.name;
        notifi.msg = notify_msg.notify_msg;
        SegmentHandle handle;
        auto status = impl_tent_->openSegment(handle, remote_agent);
        if (!status.ok()) return tentToClassicError(status.code());
        status = impl_tent_->sendNotification(handle, notifi);
        // openSegment may return a handle already held by a transfer caller.
        // Keep the cached mapping until that caller closes it explicitly.
        return tentToClassicError(status.code());
    } else
        return impl_->sendNotifyByName(std::move(remote_agent), notify_msg);
}

PeerLiveness TransferEngine::probePeerAliveByID(SegmentID target_id) {
    if (use_tent_) {
        auto status = impl_tent_->probePeerAliveByID(target_id);
        return status.ok() ? PeerLiveness::Alive : PeerLiveness::Unreachable;
    }
    return impl_->probePeerAliveByID(target_id) == 0
               ? PeerLiveness::Alive
               : PeerLiveness::Unreachable;
}

Status TransferEngine::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus& status) {
    if (use_tent_) {
        mooncake::tent::TransferStatus tent_status;
        auto s = impl_tent_->getTransferStatus(batch_id, task_id, tent_status);
        status.s = (TransferStatusEnum)(int)tent_status.s;
        status.transferred_bytes = tent_status.transferred_bytes;
        if (!s.ok())
            return Status::Context(s.ToString());
        else
            return Status::OK();
    } else {
        return impl_->getTransferStatus(batch_id, task_id, status);
    }
}

template <typename Output>
static Status unsupportedTaskCongestionQuery(BatchID batch_id, Output& output,
                                             const Output& reset) {
    output = reset;
    if (batch_id == 0 || batch_id == static_cast<BatchID>(-1))
        return Status::InvalidArgument("Invalid Batch ID");
    return Status::NotImplemented(
        "Task congestion queries are not supported by the TENT backend");
}

Status TransferEngine::getTaskCongestionState(
    BatchID batch_id, size_t task_id, TaskCongestionState& state) const {
    if (use_tent_)
        return unsupportedTaskCongestionQuery(batch_id, state,
                                              TaskCongestionState::kUnknown);
    return impl_->getTaskCongestionState(batch_id, task_id, state);
}

Status TransferEngine::getTaskCongestionDetail(
    BatchID batch_id, size_t task_id, TaskCongestionDetail& detail) const {
    if (use_tent_)
        return unsupportedTaskCongestionQuery(batch_id, detail,
                                              TaskCongestionDetail{});
    return impl_->getTaskCongestionDetail(batch_id, task_id, detail);
}

Status TransferEngine::getBatchTransferStatus(BatchID batch_id,
                                              TransferStatus& status) {
    if (use_tent_) {
        mooncake::tent::TransferStatus tent_status;
        auto s = impl_tent_->getTransferStatus(batch_id, tent_status);
        status.s = (TransferStatusEnum)(int)tent_status.s;
        status.transferred_bytes = tent_status.transferred_bytes;
        if (!s.ok())
            return Status::Context(s.ToString());
        else
            return Status::OK();
    } else
        return impl_->getBatchTransferStatus(batch_id, status);
}

Status TransferEngine::waitBatchOnStream(BatchID batch_id, void* stream) {
    if (!use_tent_ || !impl_tent_) {
        return Status::NotImplemented("waitBatchOnStream requires TENT");
    }
    auto status = impl_tent_->waitBatchOnStream(batch_id, stream);
    if (status.ok()) return Status::OK();
    if (status.IsInvalidArgument())
        return Status::InvalidArgument(status.message());
    if (status.IsNotImplemented())
        return Status::NotImplemented(status.message());
    return Status::Context(status.ToString());
}

int TransferEngine::completionFd() const {
    // TENT batches do not use classic BatchDesc, so the eventfd stays off
    // until that runtime publishes through its own progress path.
    if (use_tent_) return -1;
    return impl_->completionFd();
}

Status TransferEngine::enableBatchCompletionNotification(BatchID batch_id) {
    if (use_tent_) {
        return Status::CompletionNotificationUnsupported(
            "completion notification is not available for the TENT runtime");
    }
    return impl_->enableBatchCompletionNotification(batch_id);
}

Status TransferEngine::drainCompletions(std::vector<BatchCompletion>& out) {
    if (use_tent_) {
        out.clear();
        return Status::CompletionNotificationUnsupported(
            "completion eventfd is not available for the TENT runtime");
    }
    return impl_->drainCompletions(out);
}

Status TransferEngine::getNicLoadStats(std::vector<NicLoadStats>& stats) const {
    stats.clear();
    if (use_tent_) {
        std::vector<mooncake::tent::NicLoadStats> tent_stats;
        auto status = impl_tent_->getNicLoadStats(tent_stats);
        if (!status.ok()) return Status::Context(status.ToString());
        stats.reserve(tent_stats.size());
        for (const auto& stat : tent_stats) {
            NicLoadStats load_stats;
            load_stats.device_name = stat.device_name;
            load_stats.inflight_bytes = stat.inflight_bytes;
            load_stats.ewma_bandwidth_bps = stat.ewma_bandwidth_bps;
            stats.push_back(load_stats);
        }
    }
    return Status::OK();
}

Transport* TransferEngine::getTransport(const std::string& proto) {
    if (use_tent_) {
        // TENT selects transports internally; installTransport() returns a
        // compatibility handle only for classic null-checking callers.
        return nullptr;
    }
    return impl_->getTransport(proto);
}

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
device::P2pTransport* TransferEngine::getOrCreateP2pTransport(int num_ranks) {
    if (use_tent_) return nullptr;
    return impl_->getOrCreateP2pTransport(num_ranks);
}

device::RdmaTransport* TransferEngine::getOrCreateRdmaTransport(
    const std::vector<std::string>& device_filter) {
    if (use_tent_) return nullptr;
    return impl_->getOrCreateRdmaTransport(device_filter);
}
#endif

#ifdef USE_NCCL_DEVICE
device::NcclTransport* TransferEngine::getOrCreateNcclTransport() {
    if (use_tent_) return nullptr;
    return impl_->getOrCreateNcclTransport();
}
#endif

bool TransferEngine::isTcpOnly() const {
    if (use_tent_)
        // TENT already rejects TCP loopback transfers when MC_STORE_MEMCPY
        // is disabled, so auto-enabling memcpy is unnecessary in TENT mode.
        return false;
    else
        return impl_->isTcpOnly();
}

int TransferEngine::syncSegmentCache(const std::string& segment_name) {
    if (use_tent_)
        return 0;
    else
        return impl_->syncSegmentCache(segment_name);
}

std::shared_ptr<TransferMetadata> TransferEngine::getMetadata() {
    if (use_tent_) {
        LOG(WARNING) << "API deprecated in Mooncake TENT";
        return nullptr;
    } else
        return impl_->getMetadata();
}

bool TransferEngine::checkOverlap(void* addr, uint64_t length) {
    if (!use_tent_) return impl_->checkOverlap(addr, length);
    return false;
}

void TransferEngine::setAutoDiscover(bool auto_discover) {
    if (!use_tent_) impl_->setAutoDiscover(auto_discover);
}

void TransferEngine::setAutoDiscover(const AutoDiscoverConfig& config) {
    if (!use_tent_) impl_->setAutoDiscover(config);
}

void TransferEngine::setRdmaNotifyEnabled(bool enabled) {
    if (!use_tent_) {
        impl_->setRdmaNotifyEnabled(enabled);
        return;
    }
    if (impl_tent_) {
        LOG(ERROR) << "setRdmaNotifyEnabled() must be called before "
                      "init(); ignoring it";
        return;
    }
    tent_rdma_notify_enabled_ = enabled;
}

void TransferEngine::setWhitelistFilters(std::vector<std::string>&& filters) {
    if (!use_tent_) {
        impl_->setWhitelistFilters(std::move(filters));
    } else if (!impl_tent_) {
        tent_device_filter_ = std::move(filters);
    } else {
        LOG(WARNING) << "Cannot change the TENT RDMA device filter after init";
    }
}

int TransferEngine::numContexts() const {
    if (use_tent_)
        return 1;  // placeholder
    else
        return impl_->numContexts();
}

std::shared_ptr<Topology> TransferEngine::getLocalTopology() {
    if (use_tent_) {
        // Classic Topology only supports a 2-tier priority matrix. Prefer
        // getLocalTopologyString() for the full TENT nics/mems (rank0/1/2)
        // representation. This method still projects into the classic format
        // for existing C++ callers.
        auto classic = std::make_shared<Topology>();
        if (!impl_tent_ || !impl_tent_->available()) return classic;
        auto tent_topo = impl_tent_->getLocalTopology();
        if (!tent_topo) return classic;

        Json::Value root(Json::objectValue);
        for (size_t mi = 0; mi < tent_topo->getMemCount(); ++mi) {
            const auto* mem =
                tent_topo->getMemEntry(static_cast<tent::Topology::MemID>(mi));
            if (!mem) continue;
            if (mem->name.empty() || mem->name == tent::kWildcardLocation) {
                continue;
            }
            Json::Value preferred(Json::arrayValue);
            Json::Value avail(Json::arrayValue);
            for (auto id : mem->device_list[0]) {
                preferred.append(tent_topo->getNicName(id));
            }
            for (size_t rank = 1; rank < tent::Topology::DevicePriorityRanks;
                 ++rank) {
                for (auto id : mem->device_list[rank]) {
                    avail.append(tent_topo->getNicName(id));
                }
            }
            Json::Value entry(Json::arrayValue);
            entry.append(preferred);
            entry.append(avail);
            root[mem->name] = entry;
        }

        Json::StreamWriterBuilder builder;
        builder["indentation"] = "";
        const std::string json = Json::writeString(builder, root);
        if (classic->parse(json)) {
            LOG(WARNING) << "Failed to translate TENT topology to classic "
                            "priority matrix";
            classic->clear();
        }
        return classic;
    } else {
        return impl_->getLocalTopology();
    }
}

std::string TransferEngine::getLocalTopologyString() {
    if (use_tent_) {
        if (!impl_tent_ || !impl_tent_->available()) return "{}";
        return impl_tent_->getLocalTopologyString();
    }
    auto topo = impl_ ? impl_->getLocalTopology() : nullptr;
    return topo ? topo->toString() : "{}";
}

void* TransferEngine::getBaseAddr() {
    if (use_tent_) {
        // TENT version does not support CXL base address
        return nullptr;
    } else
        return impl_->getBaseAddr();
}

void TransferEngine::enableGracefulShutdown() {
    if (!shutdown_token_) {
        shutdown_token_ = registerTransferEngineShutdownToken(this);
    }
    installGracefulShutdownHandlers();
}

std::string TransferEngine::showLinks(bool json) const {
    if (use_tent_ || !impl_) {
        return json ? "{}" : "(TENT mode or not initialized)";
    }
    return json ? buildShowLinksJson(impl_.get())
                : buildShowLinksReadable(impl_.get());
}

}  // namespace mooncake
#endif

namespace mooncake {

void TransferEngine::releaseFailedRegistrationBuffer(OwnedBuffer buffer) {
    if (!use_tent_ && impl_)
        impl_->releaseFailedRegistrationBuffer(std::move(buffer));
}

bool TransferEngine::isBatchSubmitEligible(size_t count) const {
#ifdef USE_TENT
    if (use_tent_)
        return impl_tent_ && impl_tent_->isBatchSubmitEligible(count);
#endif
    return impl_ && batch_submit_executor_ &&
           batch_submit_executor_->eligible(count);
}

struct TransferEngine::TESubBatchAdapter {
    using Executor = BatchSubmitExecutor;
    TransferEngine& engine;
    const std::vector<TransferRequest>& requests;
    BatchID sub_batch_id = INVALID_BATCH_ID;
    ~TESubBatchAdapter() {
        if (allocated()) {
            try {
                release();
            } catch (...) {
                LOG(WARNING) << "Synchronous batch cleanup threw";
            }
        }
    }
    bool allocated() const {
        return sub_batch_id != INVALID_BATCH_ID && sub_batch_id != 0;
    }
    Executor::Result allocate() {
        sub_batch_id = engine.allocateBatchID(requests.size());
        return allocated() ? Executor::Result::OK()
                           : Executor::Result::Error(
                                 "Could not allocate synchronous batch");
    }
    Executor::Result submit() {
        auto status = engine.submitTransfer(sub_batch_id, requests);
        return status.ok() ? Executor::Result::OK()
                           : Executor::Result::SubmitError(status.ToString());
    }
    SubBatchProgress poll() {
        TransferStatus status{};
        auto polled = engine.getBatchTransferStatus(sub_batch_id, status);
        if (!polled.ok()) return {true, false, polled.ToString(), false, true};
        return {status.s != TransferStatusEnum::WAITING &&
                    status.s != TransferStatusEnum::PENDING,
                status.s == TransferStatusEnum::COMPLETED,
                {},
                status.s == TransferStatusEnum::FAILED ||
                    status.s == TransferStatusEnum::TIMEOUT};
    }
    SubBatchProgress collect(std::span<uint8_t> output) {
        bool terminal = true, success = true, retryable = true, failed = false;
        for (size_t i = 0; i < output.size(); ++i) {
            TransferStatus status{};
            auto polled = engine.getTransferStatus(sub_batch_id, i, status);
            if (!polled.ok())
                return {true, false, polled.ToString(), false, true};
            auto state = status.s;
            output[i] = static_cast<uint8_t>(state);
            terminal &= state != TransferStatusEnum::WAITING &&
                        state != TransferStatusEnum::PENDING;
            // MC_SLICE_TIMEOUT can turn WAITING into TIMEOUT while the
            // transport still owns the buffers.
            if (state == TransferStatusEnum::TIMEOUT) {
                const auto& task =
                    Transport::toBatchDesc(sub_batch_id).task_list[i];
                terminal &=
                    __atomic_load_n(&task.is_finished, __ATOMIC_ACQUIRE);
            }
            success &= state == TransferStatusEnum::COMPLETED;
            failed |= state == TransferStatusEnum::FAILED ||
                      state == TransferStatusEnum::TIMEOUT;
            retryable &= state == TransferStatusEnum::COMPLETED ||
                         state == TransferStatusEnum::FAILED ||
                         state == TransferStatusEnum::TIMEOUT;
        }
        return {terminal, success, {}, failed && retryable};
    }
    void complete(std::span<uint8_t> output) {
        std::fill(output.begin(), output.end(),
                  static_cast<uint8_t>(TransferStatusEnum::COMPLETED));
    }
    void wait(uint64_t) { std::this_thread::yield(); }
    // Classic TE has no batch cancellation API. Continue polling within the
    // shared drain deadline and report any transfer still in flight.
    void cancel() {}
    Executor::Result release() {
        const auto id = sub_batch_id;
        sub_batch_id = INVALID_BATCH_ID;
        auto status = engine.freeBatchID(id);
        return status.ok() || status.IsBatchCleanupDeferred()
                   ? Executor::Result::OK()
                   : Executor::Result::Error(status.ToString());
    }
};

bool TransferEngine::supportsParallelBatchSubmit(SegmentID peer) const {
#ifdef USE_TENT
    if (use_tent_)
        return impl_tent_ && impl_tent_->supportsParallelBatchSubmit(peer);
#endif
    return impl_ && impl_->supportsParallelBatchSubmit(peer);
}

#ifdef USE_TENT
namespace {
tent::TransferEngine::SubBatchRequestBuilder tentBatchBuilder(
    const TransferEngine::SubBatchRequestBuilder& builder) {
    return [&builder](size_t begin, size_t end) {
        auto entries = builder(begin, end);
        std::vector<tent::Request> converted;
        converted.reserve(entries.size());
        for (const auto& entry : entries) {
            if ((entry.opcode != TransferRequest::READ &&
                 entry.opcode != TransferRequest::WRITE) ||
                entry.intent_type < 0 ||
                entry.intent_type >
                    static_cast<int>(tent::IntentType::STAGING_INTERNAL) ||
                entry.transport_hint < 0 ||
                entry.transport_hint >= tent::kSupportedTransportTypes)
                throw std::invalid_argument(
                    "Unsupported synchronous batch request");
            tent::Request request;
            request.opcode = static_cast<tent::Request::OpCode>(entry.opcode);
            request.source = entry.source;
            request.target_id = entry.target_id;
            request.target_offset = entry.target_offset;
            request.length = entry.length;
            request.priority = entry.priority;
            request.intent_type =
                static_cast<tent::IntentType>(entry.intent_type);
            request.transport_hint =
                static_cast<tent::TransportType>(entry.transport_hint);
            request.producer_event = entry.producer_event;
            converted.push_back(std::move(request));
        }
        return converted;
    };
}
}  // namespace
#endif

Status TransferEngine::runParentBatch(
    size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo& info, BatchSubmitExecutor* executor) {
    using Executor = BatchSubmitExecutor;
    info = {};
    if (states.size() != count)
        return Status::InvalidArgument("Output status count differs");
    std::fill(states.begin(), states.end(),
              static_cast<uint8_t>(TransferStatusEnum::CANCELED));
    if (!count) return Status::OK();
    const size_t ranges =
        executor ? std::min(count, executor->config().threads) : 1;
#ifdef USE_CUDA
    int device = -1;
    if (executor && cudaGetDevice(&device) != cudaSuccess) {
        device = -1;
        (void)cudaGetLastError();
    }
#endif
    // Keep request storage alive until every accepted range has returned.
    std::vector<std::vector<TransferRequest>> storage(ranges);
    auto work = [&](Executor::Range range, Executor::ParentBatch& parent) {
#ifdef USE_CUDA
        if (device >= 0 && cudaSetDevice(device) != cudaSuccess)
            throw std::runtime_error("Could not bind batch CUDA device");
#endif
        auto& requests = storage[range.index];
        requests = builder(range.begin, range.end);
        if (requests.size() != range.end - range.begin)
            throw std::invalid_argument("Invalid sub-batch request count");
        TESubBatchAdapter adapter{*this, requests};
        return runSubBatch(adapter, parent, range);
    };
    Executor::Result result;
    if (executor) {
        result = executor->execute(count, deadline, work, states, &info);
    } else {
        Executor::ParentBatch parent{1, deadline, states, work};
        parent.run({0, 0, count});
        result = parent.summarize(info);
    }
    if (info.error_stage == BatchTransferStage::None) return Status::OK();
    return Status::Context(result.error);
}

std::optional<Status> TransferEngine::tryParallelBatchTransfer(
    SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo* out_info) {
    BatchTransferInfo ignored;
    auto& info = out_info ? *out_info : ignored;
    info = {};
    if (!isBatchSubmitEligible(count)) return std::nullopt;
#ifdef USE_TENT
    if (use_tent_) {
        auto status = impl_tent_->tryParallelBatchTransfer(
            peer, count, tentBatchBuilder(builder), deadline, states, &info);
        if (!status) return std::nullopt;
        return status->ok() ? Status::OK()
                            : Status::Context(status->ToString());
    }
#endif
    if (!supportsParallelBatchSubmit(peer)) {
        VLOG(1) << "Parallel batch admission declined: peer=" << peer
                << " descriptors=" << count;
        return std::nullopt;
    }
    VLOG(1) << "Parallel batch admitted: peer=" << peer
            << " descriptors=" << count;
    return runParentBatch(count, builder, deadline, states, info,
                          batch_submit_executor_.get());
}

Status TransferEngine::transferSyncBatch(
    SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
    std::chrono::steady_clock::time_point deadline, std::span<uint8_t> states,
    BatchTransferInfo* out_info) {
    BatchTransferInfo ignored;
    auto& info = out_info ? *out_info : ignored;
#ifdef USE_TENT
    if (use_tent_) {
        auto status = impl_tent_->transferSyncBatch(
            peer, count, tentBatchBuilder(builder), deadline, states, &info);
        return status.ok() ? Status::OK() : Status::Context(status.ToString());
    }
#endif
    return runParentBatch(count, builder, deadline, states, info, nullptr);
}

namespace {

#ifdef USE_TENT
std::optional<tent::Request::OpCode> toTentOpcode(
    TransferRequest::OpCode opcode);
std::optional<tent::IntentType> toTentIntent(int intent_type);
#endif

#ifdef USE_TENT
std::optional<tent::Request::OpCode> toTentOpcode(
    TransferRequest::OpCode opcode) {
    switch (opcode) {
        case TransferRequest::READ:
            return tent::Request::READ;
        case TransferRequest::WRITE:
            return tent::Request::WRITE;
        default:
            return std::nullopt;
    }
}

// NOTE: This handles raw int values 0-6 including CHECKPOINT (4),
// WEIGHT_LOADING (5), STAGING_INTERNAL (6) for forward compatibility.
// The store-layer ToTentIntent in transfer_task.cpp only handles
// TransferIntent enum values (0-3).
std::optional<tent::IntentType> toTentIntent(int intent_type) {
    switch (intent_type) {
        case transfer_intent_values::kUnspecified:
            return tent::IntentType::INTENT_UNSPEC;
        case transfer_intent_values::kForegroundGet:
            return tent::IntentType::FOREGROUND_GET;
        case transfer_intent_values::kBackgroundPrefetch:
            return tent::IntentType::BACKGROUND_PREFETCH;
        case transfer_intent_values::kMigration:
            return tent::IntentType::MIGRATION;
        case 4:
            return tent::IntentType::CHECKPOINT;
        case 5:
            return tent::IntentType::WEIGHT_LOADING;
        case 6:
            return tent::IntentType::STAGING_INTERNAL;
        default:
            return std::nullopt;
    }
}
#endif

}  // namespace

struct TransferEngine::PreparedBatch::State {
    std::shared_ptr<PreparedLifetime> lifetime;
    std::shared_ptr<TransferEngineImpl> classic;
    std::shared_ptr<MultiTransport::PreparedTransfer> plan;
#ifdef USE_TENT
    std::shared_ptr<tent::TransferEngine> tent_engine;
    std::shared_ptr<tent::TransferEngineImpl::PreparedSubmit> tent_plan;
#endif
    // Serializes posts, polls and release on this handle only.
    std::mutex mutex;
    BatchID id = INVALID_BATCH_ID;
    int last_status = -1;
    bool in_flight = false;
    bool submitting = false;
    bool failed = false;
    bool replayable = true;

    bool belongsTo(const TransferEngine& engine) const {
        if (!Transport::isValidBatchID(id)) return false;
#ifdef USE_TENT
        if (engine.use_tent_)
            return tent_engine && tent_engine == engine.impl_tent_;
#endif
        return classic && classic == engine.impl_;
    }

    int poll() {
        if (submitting) return 0;
        if (!in_flight) return last_status;
#ifdef USE_TENT
        if (tent_engine)
            last_status = tent_engine->impl_->pollPreparedBatch(
                id, *tent_plan, failed, replayable);
        else
#endif
        {
            last_status = classic->pollPreparedBatch(id, *plan, failed);
            replayable = plan->replayable;
        }
        if (last_status == -2) failed = true;
        in_flight = last_status == 0 || last_status == -2;
        return last_status;
    }

    Status release() {
        Status result;
#ifdef USE_TENT
        if (tent_engine) {
            auto rc = tent_engine->freeBatch(id);
            if (!rc.ok()) return Status::Context(rc.ToString());
            tent_plan.reset();
            tent_engine.reset();
        } else
#endif
        {
            result = classic->freePreparedBatch(id, plan);
            if (!result.ok() && !result.IsBatchCleanupDeferred()) return result;
            plan.reset();
            classic.reset();
        }
        id = INVALID_BATCH_ID;
        lifetime.reset();
        return result;
    }

    // The last owner may disappear on a Python GC or transport callback
    // thread. Do not block it waiting for a peer. A single worker progresses
    // all abandoned batches, even when TENT's progress worker is disabled.
    struct Cleanup {
        std::mutex mutex;
        std::condition_variable ready;
        std::vector<std::unique_ptr<State>> pending;
        bool stopping = false;
        std::thread worker{[this] { run(); }};

        ~Cleanup() {
            {
                std::lock_guard lock(mutex);
                stopping = true;
            }
            ready.notify_one();
            worker.join();
        }

        void run() {
            std::vector<std::unique_ptr<State>> work;
            std::unique_lock lock(mutex);
            for (;;) {
                if (work.empty()) {
                    ready.wait(lock,
                               [&] { return stopping || !pending.empty(); });
                    if (stopping && pending.empty()) return;
                } else {
                    ready.wait_for(lock, std::chrono::milliseconds(10), [&] {
                        return stopping || !pending.empty();
                    });
                }
                for (auto& item : pending) work.push_back(std::move(item));
                pending.clear();
                const bool shutdown = stopping;
                lock.unlock();
                // At process exit hand any unfinished work back to the
                // native deferred-free path. A stuck peer must not hang exit.
                std::erase_if(work, [shutdown](const auto& item) {
                    return item->tryCleanup(shutdown);
                });
                if (shutdown) return;
                lock.lock();
            }
        }
    };

    // Classic already has a deferred poller. Keep the engine itself pinned
    // until that thread releases its copy of the plan. The final engine
    // reference must be dropped outside its own cleanup thread.
    std::weak_ptr<MultiTransport::PreparedTransfer> deferred_plan;
    bool tryCleanup(bool shutdown = false) {
        if (!Transport::isValidBatchID(id)) return deferred_plan.expired();
        if (in_flight && !shutdown) {
            poll();
            if (in_flight) return false;
        }
        auto rc = release();
        if (rc.ok() || rc.IsBatchCleanupDeferred()) return true;
        LOG_EVERY_N(ERROR, 100) << "Prepared batch cleanup: " << rc.ToString();
        return false;
    }

    static void dispose(State* ptr) {
        std::unique_ptr<State> state(ptr);
        if (!Transport::isValidBatchID(state->id)) return;
        if (!state->in_flight && state->tryCleanup()) return;
        if (state->in_flight && state->classic) {
            auto rc = state->classic->freePreparedBatch(state->id, state->plan);
            if (rc.ok()) return;
            if (rc.IsBatchCleanupDeferred()) {
                state->deferred_plan = state->plan;
                state->plan.reset();
                state->id = INVALID_BATCH_ID;
            }
        }
        static Cleanup cleanup;
        {
            std::lock_guard lock(cleanup.mutex);
            cleanup.pending.push_back(std::move(state));
        }
        cleanup.ready.notify_one();
    }
};

Status TransferEngine::prepareBatch(std::vector<TransferRequest> requests,
                                    PreparedBatch& handle) {
    if (handle.state_) {
        std::lock_guard<std::mutex> guard(handle.state_->mutex);
        if (Transport::isValidBatchID(handle.state_->id))
            return Status::InvalidArgument(
                "Prepared batch handle is already in use");
    }
    if ((!use_tent_ && (!impl_ || !impl_->getMetadata())) ||
        (use_tent_ && !impl_tent_))
        return Status::InvalidArgument("Transfer engine is not initialized");
    for (const auto& req : requests) {
        if ((req.opcode != TransferRequest::READ &&
             req.opcode != TransferRequest::WRITE) ||
            !req.source || !req.length ||
            req.length - 1 >
                UINTPTR_MAX - reinterpret_cast<uintptr_t>(req.source) ||
            req.length - 1 > UINT64_MAX - req.target_offset)
            return Status::InvalidArgument(
                "Invalid prepared transfer range or opcode");
    }
    if (!use_tent_ && hasProducerEvent(requests))
        return Status::NotImplemented("producer_event requires TENT");

    auto owned = std::make_unique<PreparedBatch::State>();
    auto state = std::shared_ptr<PreparedBatch::State>(
        owned.release(), PreparedBatch::State::dispose);
    state->lifetime = prepared_lifetime_;
    state->id = allocateBatchID(requests.size());
    if (!Transport::isValidBatchID(state->id))
        return Status::Context("Cannot allocate prepared batch");
#ifdef USE_TENT
    if (use_tent_) {
        state->tent_engine = impl_tent_;
        std::vector<tent::Request> converted;
        auto status = convertTentRequests(requests, converted);
        if (!status.ok()) return status;
        auto rc = impl_tent_->impl_->prepareReusableBatch(state->id, converted,
                                                          state->tent_plan);
        if (!rc.ok()) return Status::Context(rc.ToString());
    } else
#endif
    {
        state->classic = impl_;
        state->plan = std::make_shared<MultiTransport::PreparedTransfer>();
        state->plan->requests = std::move(requests);
        auto status = impl_->prepareBatch(state->id, *state->plan);
        if (!status.ok()) return status;
    }
    handle.state_ = std::move(state);
    return Status::OK();
}

Status TransferEngine::submitPreparedBatch(const PreparedBatch& handle,
                                           bool* needs_poll) {
    if (needs_poll) *needs_poll = false;
    // Pin before unlocking. A callback may drop or replace the caller's
    // last handle while the backend is publishing work.
    auto state = handle.state_;
    if (!state) return Status::InvalidArgument("Invalid prepared batch");
    {
        std::lock_guard guard(state->mutex);
        if (!state->belongsTo(*this))
            return Status::InvalidArgument("Invalid prepared batch");
        if (state->in_flight)
            return Status::BatchBusy(
                "Prepared batch has an outstanding submission");
        if (!state->replayable)
            return Status::InvalidArgument("Prepared batch must be released");
        state->in_flight = state->submitting = true;
    }
    Status status;
    try {
#ifdef USE_TENT
        if (state->tent_engine) {
            auto rc = state->tent_engine->impl_->submitPreparedBatch(
                state->id, *state->tent_plan);
            if (!rc.ok()) status = Status::Context(rc.ToString());
        } else
#endif
            status =
                state->classic->submitPreparedBatch(state->id, *state->plan);
    } catch (const std::exception& e) {
        status = Status::Context(e.what());
    } catch (...) {
        status = Status::Context("Prepared submission failed");
    }
    std::lock_guard guard(state->mutex);
    state->failed = !status.ok();
    state->submitting = false;
    // A failed submit may have published a prefix. Distinguish it from
    // both a rejected second submission and a failure with no work left.
    if (state->failed && state->poll() == -2 && needs_poll) *needs_poll = true;
    return status;
}

int TransferEngine::checkPreparedBatchStatus(const PreparedBatch& handle) {
    auto state = handle.state_;
    if (!state) return -1;
    std::lock_guard guard(state->mutex);
    return state->belongsTo(*this) ? state->poll() : -1;
}

Status TransferEngine::freePreparedBatch(const PreparedBatch& handle) {
    auto state = handle.state_;
    if (!state) return Status::InvalidArgument("Invalid prepared batch");
    std::lock_guard guard(state->mutex);
    if (!state->belongsTo(*this))
        return Status::InvalidArgument("Invalid prepared batch");
    if (state->in_flight)
        return Status::BatchBusy(
            "Poll prepared batch to completion before release");
    return state->release();
}

int TransferEngine::getSegmentBuffers(SegmentHandle handle,
                                      std::vector<SegmentBufferInfo>& buffers) {
    buffers.clear();
#ifdef USE_TENT
    if (use_tent_) {
        tent::SegmentInfo info;
        if (!impl_tent_->getSegmentInfo(handle, info).ok()) return ERR_METADATA;
        if (info.type != tent::SegmentInfo::Memory) return ERR_NOT_IMPLEMENTED;
        buffers.reserve(info.buffers.size());
        for (const auto& entry : info.buffers) {
            buffers.push_back({entry.base, entry.length, entry.location});
        }
        return 0;
    }
#endif
    auto desc = impl_->getMetadata()->getSegmentDescByID(handle);
    if (!desc) return ERR_METADATA;
    if (desc->protocol == "nvmeof") return ERR_NOT_IMPLEMENTED;
    buffers.reserve(desc->buffers.size());
    for (const auto& entry : desc->buffers) {
        buffers.push_back({entry.addr, entry.length, entry.name});
    }
    return 0;
}

class TransferEngine::ScatterTransferOperation::Impl {
   public:
    struct Backend {
        std::shared_ptr<TransferEngineImpl> legacy;
#ifdef USE_TENT
        std::shared_ptr<mooncake::tent::TransferEngine> tent;
#endif
    };

    Impl(TransferEngine& engine, Backend backend,
         const std::vector<ScatterTransferRange>& ranges)
        : backend_(std::move(backend)) {
        callbacks_.reserve(ranges.size());
        size_t fragment_count = 0;
        for (const auto& range : ranges) {
            callbacks_.push_back(range.on_fragment_complete);
            fragment_count += range.lengths.size();
        }
        requests_.reserve(fragment_count);
        request_fragments_.reserve(fragment_count);
        build(engine, ranges);
    }

    ~Impl() { wait(); }

    Status wait() {
        while (!completed_) {
            poll();
            if (!completed_) std::this_thread::sleep_for(kPollInterval);
        }
        return aggregate_status_;
    }

    Status waitFor(std::chrono::nanoseconds timeout) {
        const auto now = std::chrono::steady_clock::now();
        const auto until_max =
            std::chrono::steady_clock::time_point::max() - now;
        const auto max_timeout =
            std::chrono::duration_cast<std::chrono::nanoseconds>(until_max);
        auto deadline = now;
        if (timeout > std::chrono::nanoseconds::zero()) {
            deadline = timeout >= max_timeout
                           ? std::chrono::steady_clock::time_point::max()
                           : now + timeout;
        }
        while (!completed_) {
            poll();
            if (completed_) break;
            if (std::chrono::steady_clock::now() >= deadline)
                return Status::Clock("scatter transfer wait timed out");
            std::this_thread::sleep_for(kPollInterval);
        }
        return aggregate_status_;
    }

   private:
    static constexpr auto kPollInterval = std::chrono::microseconds(10);

    bool useTent() const {
#ifdef USE_TENT
        return static_cast<bool>(backend_.tent);
#else
        return false;
#endif
    }

    int closeSegment(SegmentHandle handle) {
#ifdef USE_TENT
        if (backend_.tent)
            return tentToClassicError(
                backend_.tent->closeSegment(handle).code());
#endif
        return backend_.legacy->closeSegment(handle);
    }

    Status getStatus(BatchID batch_id, size_t task_id, TransferStatus& status) {
#ifdef USE_TENT
        if (backend_.tent) {
            mooncake::tent::TransferStatus tent_status;
            auto result = backend_.tent->getTransferStatus(batch_id, task_id,
                                                           tent_status);
            if (!result.ok()) return Status::Context(result.ToString());
            status.s = static_cast<TransferStatusEnum>(tent_status.s);
            status.transferred_bytes = tent_status.transferred_bytes;
            return Status::OK();
        }
#endif
        return backend_.legacy->getTransferStatus(batch_id, task_id, status);
    }

    Status freeBatch(BatchID batch_id) {
#ifdef USE_TENT
        if (backend_.tent) {
            auto result = backend_.tent->freeBatch(batch_id);
            return result.ok() ? Status::OK()
                               : Status::Context(result.ToString());
        }
#endif
        return backend_.legacy->freeBatchID(batch_id);
    }

    void remember(const Status& status) {
        if (aggregate_status_.ok() && !status.ok()) aggregate_status_ = status;
    }

    Status closeSegments(Status status) {
        for (const auto& entry : segment_handles_) {
            if (entry.second ==
                static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT))
                continue;
            if (closeSegment(entry.second) != 0 && status.ok())
                status =
                    Status::Context("failed to close scatter transfer segment");
        }
        segment_handles_.clear();
        return status;
    }

    void finish() {
        aggregate_status_ = closeSegments(aggregate_status_);
        completed_ = true;
        callbacks_.clear();
        requests_.clear();
#ifdef USE_TENT
        tent_requests_.clear();
#endif
        request_fragments_.clear();
        done_.clear();
        task_sizes_.clear();
        backend_ = {};
    }

    void complete(size_t range_index, size_t fragment_index,
                  const Status& status) {
        remember(status);
        const auto& callback = callbacks_[range_index];
        if (!callback) return;
        try {
            callback(fragment_index, status);
        } catch (...) {
            LOG(ERROR) << "scatter transfer callback failed";
            remember(Status::Context("scatter transfer callback failed"));
        }
    }

    void completeRequest(size_t request_index, const Status& status) {
        const auto [range_index, fragment_index] =
            request_fragments_[request_index];
        done_[request_index] = true;
        complete(range_index, fragment_index, status);
    }

    void failPending(const Status& status) {
        for (size_t i = 0; i < request_fragments_.size(); ++i) {
            if (!done_[i]) completeRequest(i, status);
        }
        remaining_ = 0;
    }

    void requestAbort(const Status& status) {
        remember(status);
        if (abort_requested_) return;
        abort_requested_ = true;
#ifdef USE_TENT
        if (!backend_.tent) return;
        for (size_t i = 0; i < requests_.size(); ++i) {
            if (done_[i]) continue;
            auto cancel_status = backend_.tent->cancelTransfer(batch_id_, i);
            if (!cancel_status.ok() && !cancel_status.IsNotImplemented()) {
                LOG(WARNING) << "failed to cancel scatter transfer task " << i
                             << ": " << cancel_status.ToString();
            }
        }
#endif
    }

    bool legacyBatchPhysicallyDrained() {
        if (useTent() || batch_id_ == INVALID_BATCH_ID) return false;
        auto& batch = Transport::toBatchDesc(batch_id_);
        for (auto& task : batch.task_list) {
            if (__atomic_load_n(&task.is_finished, __ATOMIC_ACQUIRE)) continue;
            const auto slice_count =
                __atomic_load_n(&task.slice_count, __ATOMIC_ACQUIRE);
            const auto success_count =
                __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
            const auto failure_count =
                __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
            if (legacy_submit_failed_ && slice_count == 0) {
                __atomic_store_n(&task.is_finished, true, __ATOMIC_RELEASE);
                continue;
            }
            if (slice_count == 0 || success_count > slice_count ||
                failure_count > slice_count - success_count)
                return false;
            if (success_count + failure_count != slice_count) return false;
#ifdef USE_EVENT_DRIVEN_COMPLETION
            // The completion thread publishes is_finished only after its final
            // access to the batch. Slice counters can become complete earlier.
            return false;
#endif
        }
#ifndef USE_EVENT_DRIVEN_COMPLETION
        for (auto& task : batch.task_list)
            __atomic_store_n(&task.is_finished, true, __ATOMIC_RELEASE);
#endif
        return true;
    }

    bool finishDrainedLegacyFailure(const Status& status) {
        if (!legacyBatchPhysicallyDrained()) return false;
        remember(status);
        size_t request_index = 0;
        for (size_t task_id = 0; task_id < task_sizes_.size(); ++task_id) {
            const size_t request_start = request_index;
            request_index += task_sizes_[task_id];
            if (done_[request_start]) continue;

            std::vector<TransferStatusEnum> request_statuses;
            auto detail_status = backend_.legacy->getScatterRequestStatuses(
                batch_id_, task_id, request_statuses);
            if (!detail_status.ok() ||
                request_statuses.size() != task_sizes_[task_id]) {
                remember(detail_status.ok()
                             ? Status::Context(
                                   "invalid grouped scatter status count")
                             : detail_status);
                continue;
            }
            for (size_t i = request_start; i < request_index; ++i) {
                const auto fragment_status =
                    request_statuses[i - request_start] ==
                            TransferStatusEnum::COMPLETED
                        ? Status::OK()
                        : Status::Socket("scatter transfer fragment failed");
                completeRequest(i, fragment_status);
            }
        }
        // Fragment callbacks may inspect state associated with the live batch.
        // Resolve every callback before releasing that batch.
        failPending(status);
        auto free_status = freeBatch(batch_id_);
        if (!free_status.ok() && !free_status.IsBatchCleanupDeferred()) {
            remember(free_status);
            return false;
        }
        batch_id_ = INVALID_BATCH_ID;
        finish();
        return true;
    }

    void build(TransferEngine& engine,
               const std::vector<ScatterTransferRange>& ranges) {
        for (size_t range_index = 0; range_index < ranges.size();
             ++range_index) {
            const auto& range = ranges[range_index];
            const size_t fragment_count = range.local_offsets.size();
            SegmentHandle* segment_handle = nullptr;
            if (range.remote_offsets.size() != fragment_count ||
                range.lengths.size() != fragment_count ||
                range.local_buffer == nullptr || range.remote_segment.empty()) {
                const auto status =
                    Status::InvalidArgument("invalid scatter transfer range");
                remember(status);
                for (size_t i = 0; i < fragment_count; ++i)
                    complete(range_index, i, status);
                continue;
            }

            for (size_t fragment_index = 0; fragment_index < fragment_count;
                 ++fragment_index) {
                const size_t length = range.lengths[fragment_index];
                const size_t local_offset = range.local_offsets[fragment_index];
                const size_t remote_offset =
                    range.remote_offsets[fragment_index];
                if (local_offset > range.local_capacity ||
                    length > range.local_capacity - local_offset ||
                    remote_offset > range.remote_size ||
                    length > range.remote_size - remote_offset ||
                    range.remote_base_offset >
                        std::numeric_limits<uint64_t>::max() - remote_offset ||
                    length > std::numeric_limits<uint64_t>::max() -
                                 (range.remote_base_offset + remote_offset)) {
                    complete(range_index, fragment_index,
                             Status::InvalidArgument(
                                 "invalid scatter transfer fragment"));
                    continue;
                }

                if (length == 0) {
                    complete(range_index, fragment_index, Status::OK());
                    continue;
                }

                if (!segment_handle) {
                    auto [segment, inserted] = segment_handles_.emplace(
                        range.remote_segment,
                        static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT));
                    if (inserted) {
#ifdef USE_TENT
                        if (useTent()) {
                            tent::SegmentID segment_id;
                            auto status = backend_.tent->openSegment(
                                segment_id, range.remote_segment);
                            if (status.ok()) segment->second = segment_id;
                        } else
#endif
                        {
                            segment->second =
                                engine.openSegment(range.remote_segment);
                        }
                    }
                    segment_handle = &segment->second;
                }
                if (*segment_handle ==
                    static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT)) {
                    complete(range_index, fragment_index,
                             Status::InvalidArgument(
                                 "failed to open scatter transfer segment"));
                    continue;
                }

#ifdef USE_TENT
                std::optional<tent::Request::OpCode> tent_opcode;
                std::optional<tent::IntentType> tent_intent;
                if (useTent()) {
                    tent_opcode = toTentOpcode(range.opcode);
                    tent_intent = toTentIntent(range.intent_type);
                    if (!tent_opcode || !tent_intent) {
                        complete(range_index, fragment_index,
                                 Status::InvalidArgument(
                                     "invalid TENT scatter transfer request"));
                        continue;
                    }
                }
#endif
                TransferRequest req{
                    .opcode = range.opcode,
                    .source =
                        static_cast<char*>(range.local_buffer) + local_offset,
                    .target_id = *segment_handle,
                    .target_offset = range.remote_base_offset + remote_offset,
                    .length = length,
                    .task_group_id = 1,
                };
                req.intent_type = range.intent_type;
                requests_.push_back(req);
#ifdef USE_TENT
                if (useTent()) {
                    tent::Request tent_request;
                    tent_request.opcode = *tent_opcode;
                    tent_request.source = req.source;
                    tent_request.target_id = req.target_id;
                    tent_request.target_offset = req.target_offset;
                    tent_request.length = req.length;
                    tent_request.intent_type = *tent_intent;
                    tent_requests_.push_back(tent_request);
                }
#endif
                request_fragments_.emplace_back(range_index, fragment_index);
            }
        }

        if (requests_.empty()) {
            finish();
            return;
        }

        done_.assign(requests_.size(), false);
        Status submit_status = Status::OK();
        if (useTent()) {
            task_sizes_.assign(requests_.size(), 1);
#ifdef USE_TENT
            batch_id_ = backend_.tent->allocateBatch(requests_.size());
            if (batch_id_ == 0) {
                batch_id_ = INVALID_BATCH_ID;
                submit_status = Status::InvalidArgument(
                    "failed to allocate TENT scatter transfer batch");
            } else {
                auto status =
                    backend_.tent
                        ->submitTransferRequiringPostSubmitCancellation(
                            batch_id_, tent_requests_);
                if (!status.ok()) {
                    if (status.IsNotImplemented())
                        submit_status =
                            Status::NotImplemented(status.message());
                    else
                        submit_status = Status::Context(status.ToString());
                }
            }
#endif
        } else {
            MultiTransport::ScatterSubmission submission;
            submit_status =
                backend_.legacy->submitScatter(requests_, submission);
            batch_id_ = submission.batch_id;
            task_sizes_ = std::move(submission.task_sizes);
        }
        remaining_ = task_sizes_.size();
        if (batch_id_ == INVALID_BATCH_ID) {
            failPending(submit_status.ok()
                            ? Status::InvalidArgument(
                                  "failed to allocate scatter transfer batch")
                            : submit_status);
            finish();
            return;
        }

        if (submit_status.ok()) return;

#ifdef USE_TENT
        if (backend_.tent) {
            // TENT prepare failures publish no task slots, while committed
            // submissions publish all slots and report transport failures in
            // task status. On a live batch, task 0 being out of range thus
            // identifies the unpublished case.
            mooncake::tent::TransferStatus status;
            auto probe = backend_.tent->getTransferStatus(batch_id_, 0, status);
            if (probe.ok() || !probe.IsInvalidArgument()) {
                requestAbort(submit_status);
                return;
            }
            remember(submit_status);
            remember(freeBatch(batch_id_));
            batch_id_ = INVALID_BATCH_ID;
            failPending(submit_status);
            finish();
            return;
        }
#endif

        requestAbort(submit_status);
        legacy_submit_failed_ = true;
        // Published tasks own the exact fragment results, even when submit
        // itself reports an error. Poll them to physical completion.
        if (!task_sizes_.empty()) return;
        remember(freeBatch(batch_id_));
        batch_id_ = INVALID_BATCH_ID;
        failPending(submit_status);
        finish();
    }

    void poll() {
        size_t request_index = 0;
        for (size_t task_id = 0; task_id < task_sizes_.size(); ++task_id) {
            const size_t request_start = request_index;
            request_index += task_sizes_[task_id];
            if (done_[request_start]) continue;
            TransferStatus status;
            auto result = getStatus(batch_id_, task_id, status);
            if (!result.ok()) {
                requestAbort(result);
                if (finishDrainedLegacyFailure(result)) return;
                continue;
            }

            if (!useTent() && status.s == TransferStatusEnum::FAILED &&
                task_sizes_[task_id] > 1) {
                std::vector<TransferStatusEnum> request_statuses;
                auto detail_status = backend_.legacy->getScatterRequestStatuses(
                    batch_id_, task_id, request_statuses);
                if (detail_status.ok() &&
                    request_statuses.size() == task_sizes_[task_id]) {
                    for (size_t i = request_start; i < request_index; ++i) {
                        const auto fragment_status =
                            request_statuses[i - request_start] ==
                                    TransferStatusEnum::COMPLETED
                                ? Status::OK()
                                : Status::Socket(
                                      "scatter transfer fragment failed");
                        if (!fragment_status.ok())
                            requestAbort(fragment_status);
                        completeRequest(i, fragment_status);
                    }
                    --remaining_;
                    continue;
                }
                remember(detail_status.ok()
                             ? Status::Context(
                                   "invalid grouped scatter status count")
                             : detail_status);
            }

            Status fragment_status;
            if (status.s == TransferStatusEnum::COMPLETED) {
                fragment_status = Status::OK();
            } else if (status.s == TransferStatusEnum::WAITING ||
                       status.s == TransferStatusEnum::PENDING) {
                continue;
            } else if (status.s == TransferStatusEnum::TIMEOUT) {
                fragment_status =
                    Status::Socket("scatter transfer fragment timed out");
                requestAbort(fragment_status);
                if (!useTent()) {
                    if (finishDrainedLegacyFailure(fragment_status)) return;
                    continue;
                }
            } else {
                fragment_status =
                    Status::Socket("scatter transfer fragment failed");
            }
            if (!fragment_status.ok()) requestAbort(fragment_status);
            for (size_t i = request_start; i < request_index; ++i)
                completeRequest(i, fragment_status);
            --remaining_;
        }
        assert(request_index == requests_.size());

        if (remaining_ != 0) return;
        auto free_status = freeBatch(batch_id_);
        if (!free_status.ok() && !free_status.IsBatchCleanupDeferred())
            remember(free_status);
        batch_id_ = INVALID_BATCH_ID;
        finish();
    }

    Backend backend_;
    std::vector<TransferRequest> requests_;
#ifdef USE_TENT
    std::vector<tent::Request> tent_requests_;
#endif
    std::vector<std::pair<size_t, size_t>> request_fragments_;
    std::vector<std::function<void(size_t, const Status&)>> callbacks_;
    std::unordered_map<std::string, SegmentHandle> segment_handles_;
    std::vector<uint8_t> done_;
    std::vector<size_t> task_sizes_;
    BatchID batch_id_ = INVALID_BATCH_ID;
    size_t remaining_ = 0;
    Status aggregate_status_;
    bool abort_requested_ = false;
    // A failed submit with zero slices is unpublished because the Transport
    // contract forbids publishing slices after submitTransferTask() returns.
    bool legacy_submit_failed_ = false;
    bool completed_ = false;
};

TransferEngine::ScatterTransferOperation::ScatterTransferOperation(
    std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {}

TransferEngine::ScatterTransferOperation::ScatterTransferOperation(
    ScatterTransferOperation&&) noexcept = default;

TransferEngine::ScatterTransferOperation&
TransferEngine::ScatterTransferOperation::operator=(
    ScatterTransferOperation&&) noexcept = default;

TransferEngine::ScatterTransferOperation::~ScatterTransferOperation() = default;

Status TransferEngine::ScatterTransferOperation::wait() {
    return impl_
               ? impl_->wait()
               : Status::InvalidArgument("invalid scatter transfer operation");
}

Status TransferEngine::ScatterTransferOperation::waitFor(
    std::chrono::nanoseconds timeout) {
    return impl_
               ? impl_->waitFor(timeout)
               : Status::InvalidArgument("invalid scatter transfer operation");
}

TransferEngine::ScatterTransferOperation TransferEngine::submitScatter(
    const std::vector<ScatterTransferRange>& ranges) {
    ScatterTransferOperation::Impl::Backend backend;
    backend.legacy = impl_;
#ifdef USE_TENT
    backend.tent = impl_tent_;
#endif

    return ScatterTransferOperation(
        std::make_unique<ScatterTransferOperation::Impl>(
            *this, std::move(backend), ranges));
}

Status TransferEngine::transferScatter(
    const std::vector<ScatterTransferRange>& ranges) {
    auto operation = submitScatter(ranges);
    return operation.wait();
}

int TransferEngine::quiesce() {
#ifdef USE_TENT
    if (use_tent_ && impl_tent_ && impl_tent_->available())
        return tentToClassicError(impl_tent_->quiesce().code());
#endif
    return ERR_NOT_IMPLEMENTED;
}

int TransferEngine::drainLocalMemoryRange(void* addr, size_t length) {
#ifdef USE_TENT
    if (use_tent_ && impl_tent_ && impl_tent_->available())
        return tentToClassicError(
            impl_tent_->drainLocalMemoryRange(addr, length).code());
#endif
    return ERR_NOT_IMPLEMENTED;
}

}  // namespace mooncake
