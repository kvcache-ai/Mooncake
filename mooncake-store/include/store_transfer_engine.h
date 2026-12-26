#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "transfer_engine.h"

namespace mooncake {

// Thin value handle unifying a classic TransferEngine (which may itself wrap
// TENT under MC_USE_TENT=1) and a directly injected native
// tent::TransferEngine inside Mooncake Store.
class StoreTransferEngine {
   public:
    StoreTransferEngine() = default;

    static StoreTransferEngine FromClassic(
        std::shared_ptr<TransferEngine> engine);
    static StoreTransferEngine FromTent(
        std::shared_ptr<tent::TransferEngine> engine);

    [[nodiscard]] bool valid() const noexcept {
        return classic_ != nullptr || tent_ != nullptr;
    }
    explicit operator bool() const noexcept { return valid(); }

    [[nodiscard]] bool hasClassicEngine() const noexcept {
        return classic_ != nullptr;
    }

    [[nodiscard]] bool isNativeTent() const noexcept {
        return classic_ == nullptr && tent_ != nullptr;
    }

    [[nodiscard]] bool isUsingTent() const noexcept;
    [[nodiscard]] bool available() const;

    [[nodiscard]] const std::shared_ptr<TransferEngine>& classicEngine()
        const noexcept {
        return classic_;
    }

    // Returns the active tent::TransferEngine for both native TENT and classic
    // MC_USE_TENT=1 modes; returns nullptr for pure classic mode.
    [[nodiscard]] std::shared_ptr<tent::TransferEngine> tentEngine() const;

    [[nodiscard]] std::string getLocalIpAndPort() const;
    [[nodiscard]] std::string getMetadataConnectionString() const;
    [[nodiscard]] bool isTcpOnly() const;

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location = kWildcardLocation,
                            bool remote_accessible = true,
                            bool update_metadata = true) const;
    int unregisterLocalMemory(void* addr, bool update_metadata = true) const;
    [[nodiscard]] std::shared_ptr<Topology> getLocalTopology() const;
    int getSegmentBuffers(SegmentHandle handle,
                          std::vector<SegmentBufferInfo>& buffers) const;
    [[nodiscard]] void* getBaseAddr() const;

    void reset() noexcept {
        classic_.reset();
        tent_.reset();
    }

   private:
    std::shared_ptr<TransferEngine> classic_;
    std::shared_ptr<tent::TransferEngine> tent_;
};

}  // namespace mooncake
