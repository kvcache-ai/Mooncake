// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <glog/logging.h>

#include "memory_engine_server_mf.h"

namespace mooncake::mf {

MemoryEngineServerMf::~MemoryEngineServerMf() { Stop(); }

Status MemoryEngineServerMf::Start(const std::string &url) {
    if (url.empty() || url.find('\0') != std::string::npos) {
        return Status::InvalidArgument("Invalid ConfigStore URL.");
    }
    if (mHandle) {
        return mUrl == url ? Status::OK()
                           : Status::Context(
                                 "ConfigStore is running on a different URL.");
    }

    mApi = ConfigStoreApi::Load();
    if (!mApi) {
        return Status::Context("Failed to load the MemFabric ConfigStore API.");
    }
    mUrl = url;
    mHandle = mApi->CreateServer(mUrl.c_str());
    if (!mHandle) {
        LOG(ERROR) << "Failed to start the MemFabric ConfigStore server.";
        Stop();
        return Status::Endpoint("Failed to start ConfigStore.");
    }
    return Status::OK();
}

void MemoryEngineServerMf::Stop() {
    if (mHandle) {
        mApi->DestroyServer(mHandle, mUrl.c_str());
        mHandle = nullptr;
    }
    mUrl.clear();
    mApi.reset();
}

}  // namespace mooncake::mf
