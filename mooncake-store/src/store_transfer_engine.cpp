#include "store_transfer_engine.h"

#include <utility>

#include "error.h"
#include "topology.h"
#ifdef USE_TENT
#include "tent/transfer_engine.h"
#endif

namespace mooncake {
namespace {

#ifdef USE_TENT
int TentStatusToClassicError(tent::Status::Code code) {
    using Code = tent::Status::Code;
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
            return ERR_CONTEXT;
    }
}
#endif

}  // namespace

StoreTransferEngine StoreTransferEngine::FromClassic(
    std::shared_ptr<TransferEngine> engine) {
    StoreTransferEngine handle;
    handle.classic_ = std::move(engine);
    return handle;
}

StoreTransferEngine StoreTransferEngine::FromTent(
    std::shared_ptr<tent::TransferEngine> engine) {
    StoreTransferEngine handle;
#ifdef USE_TENT
    handle.tent_ = std::move(engine);
#else
    (void)engine;
#endif
    return handle;
}

bool StoreTransferEngine::isUsingTent() const noexcept {
    if (tent_) return true;
    return classic_ != nullptr && classic_->isUsingTent();
}

bool StoreTransferEngine::available() const {
    if (classic_) return true;
#ifdef USE_TENT
    if (tent_) return tent_->available();
#endif
    return false;
}

std::shared_ptr<tent::TransferEngine> StoreTransferEngine::tentEngine() const {
#ifdef USE_TENT
    if (tent_) return tent_;
    if (classic_) return classic_->getTentEngine();
#endif
    return nullptr;
}

std::string StoreTransferEngine::getLocalIpAndPort() const {
    if (classic_) return classic_->getLocalIpAndPort();
#ifdef USE_TENT
    if (tent_) {
        auto name = tent_->getSegmentName();
        if (!name.empty()) {
            return name;
        }
        return tent_->getRpcServerAddress() + ":" +
               std::to_string(tent_->getRpcServerPort());
    }
#endif
    return {};
}

std::string StoreTransferEngine::getMetadataConnectionString() const {
    if (classic_) return classic_->getMetadataConnectionString();
    return {};
}

bool StoreTransferEngine::isTcpOnly() const {
    if (classic_) return classic_->isTcpOnly();
    // Native TENT matches TransferEngine::isTcpOnly() in TENT mode.
    return false;
}

int StoreTransferEngine::registerLocalMemory(void* addr, size_t length,
                                             const std::string& location,
                                             bool remote_accessible,
                                             bool update_metadata) const {
    if (classic_) {
        return classic_->registerLocalMemory(
            addr, length, location, remote_accessible, update_metadata);
    }
#ifdef USE_TENT
    if (tent_) {
        tent::MemoryOptions option;
        option.perm =
            remote_accessible ? tent::kGlobalReadWrite : tent::kLocalReadWrite;
        if (!location.empty() && location != kWildcardLocation) {
            option.location = location;
        }
        auto status = tent_->registerLocalMemory(addr, length, option);
        return TentStatusToClassicError(status.code());
    }
#endif
    return ERR_INVALID_ARGUMENT;
}

int StoreTransferEngine::unregisterLocalMemory(void* addr,
                                               bool update_metadata) const {
    if (classic_) {
        return classic_->unregisterLocalMemory(addr, update_metadata);
    }
#ifdef USE_TENT
    if (tent_) {
        auto status = tent_->unregisterLocalMemory(addr);
        return TentStatusToClassicError(status.code());
    }
#endif
    return ERR_INVALID_ARGUMENT;
}

std::shared_ptr<Topology> StoreTransferEngine::getLocalTopology() const {
    if (classic_) return classic_->getLocalTopology();
#ifdef USE_TENT
    if (tent_) {
        if (!tent_->available()) {
            return std::make_shared<Topology>();
        }
        auto tent_topo = tent_->getLocalTopology();
        if (!tent_topo) {
            return std::make_shared<Topology>();
        }
        return convertTentTopologyToClassic(*tent_topo);
    }
#endif
    return nullptr;
}

int StoreTransferEngine::getSegmentBuffers(
    SegmentHandle handle, std::vector<SegmentBufferInfo>& buffers) const {
    buffers.clear();
    if (classic_) {
        return classic_->getSegmentBuffers(handle, buffers);
    }
#ifdef USE_TENT
    if (tent_) {
        tent::SegmentInfo info;
        if (!tent_->getSegmentInfo(handle, info).ok()) {
            return ERR_METADATA;
        }
        if (info.type != tent::SegmentInfo::Memory) {
            return ERR_NOT_IMPLEMENTED;
        }
        buffers.reserve(info.buffers.size());
        for (const auto& entry : info.buffers) {
            buffers.push_back({entry.base, entry.length, entry.location});
        }
        return 0;
    }
#endif
    return ERR_INVALID_ARGUMENT;
}

void* StoreTransferEngine::getBaseAddr() const {
    if (classic_) return classic_->getBaseAddr();
    return nullptr;
}

}  // namespace mooncake
