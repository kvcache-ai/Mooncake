#pragma once

#include "transfer_engine.h"

#ifdef USE_TENT
#include "tent/transfer_engine.h"
#endif

namespace mooncake {

inline bool IsTransferEngineReady(TransferEngine& engine) {
#ifdef USE_TENT
    if (engine.isUsingTent()) {
        const auto tent_engine = engine.getTentEngine();
        return tent_engine && tent_engine->available();
    }
#endif
    return static_cast<bool>(engine.getMetadata());
}

}  // namespace mooncake
