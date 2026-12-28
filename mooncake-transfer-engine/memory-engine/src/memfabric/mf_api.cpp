// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <dlfcn.h>

#include <glog/logging.h>

#include "mf_api.h"

namespace mooncake::mf {
namespace {

template <typename Function>
bool Resolve(const SmemLibrary &library, const char *name, Function &function) {
    function = reinterpret_cast<Function>(dlsym(library.get(), name));
    if (function) {
        return true;
    }
    LOG(ERROR) << "Failed to resolve " << name
               << " in libmf_smem.so: " << dlerror() << ".";
    return false;
}

SmemLibrary OpenLibrary() {
    SmemLibrary library(dlopen("libmf_smem.so", RTLD_NOW | RTLD_GLOBAL));
    if (!library) {
        LOG(ERROR) << "Failed to open libmf_smem.so: " << dlerror() << ".";
    }
    return library;
}

}  // namespace

void SmemLibraryCloser::operator()(void *library) const {
    if (dlclose(library) != 0) {
        LOG(WARNING) << "Failed to close libmf_smem.so: " << dlerror() << ".";
    }
}

std::optional<BmApi> BmApi::Load() {
    BmApi api;
    api.mLibrary = OpenLibrary();
    if (!api.mLibrary) {
        return std::nullopt;
    }

    bool loaded = true;
    auto bind = [&](const char *name, auto &function) {
        if (!Resolve(api.mLibrary, name, function)) {
            loaded = false;
        }
    };
    bind("smem_bm_config_init", api.ConfigInit);
    bind("smem_bm_init", api.Init);
    bind("smem_bm_uninit", api.Uninit);
    bind("smem_bm_create2", api.Create);
    bind("smem_bm_destroy", api.Destroy);
    bind("smem_bm_join", api.Join);
    bind("smem_bm_leave", api.Leave);
    bind("smem_bm_ptr_by_mem_type", api.GetGvaByRank);
    bind("smem_bm_gva_to_va", api.GvaToVa);
    bind("smem_bm_get_rank_id", api.GetLocalRank);
    bind("smem_bm_copy_batch", api.BatchCopy);
    bind("smem_bm_register_user_mem", api.RegisterMemory);
    bind("smem_bm_unregister_user_mem", api.UnregisterMemory);
    if (!loaded) {
        return std::nullopt;
    }
    return api;
}

std::optional<ConfigStoreApi> ConfigStoreApi::Load() {
    ConfigStoreApi api;
    api.mLibrary = OpenLibrary();
    if (!api.mLibrary) {
        return std::nullopt;
    }
    if (!Resolve(api.mLibrary, "smem_config_store_create_server",
                 api.CreateServer) ||
        !Resolve(api.mLibrary, "smem_config_store_destroy_server",
                 api.DestroyServer)) {
        return std::nullopt;
    }
    return api;
}

}  // namespace mooncake::mf
