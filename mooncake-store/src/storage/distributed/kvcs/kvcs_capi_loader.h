#pragma once

#include <kvcs_capi.h>
#include <optional>

#ifdef MOONCAKE_KVCS_DLOPEN
#include <dlfcn.h>
#include <glog/logging.h>
#include <initializer_list>
#include <memory>
#include <string>
#endif

namespace mooncake {

struct KvcsApi {
#ifdef MOONCAKE_KVCS_DLOPEN
    // Keep the library open until the driver has destroyed its SDK client.
    struct Close {
        void operator()(void* handle) const { dlclose(handle); }
    };
    std::unique_ptr<void, Close> library;
    const char* missing = nullptr;

    explicit KvcsApi(void* handle) : library(handle) {}

    template <typename Fn>
    Fn Bind(const char* name) {
        auto fn = reinterpret_cast<Fn>(dlsym(library.get(), name));
        if (!fn) missing = name;
        return fn;
    }

    static std::optional<KvcsApi> Load(
        std::initializer_list<const char*> sonames = {"libkvcs.so.1",
                                                      "libkvcs.so.0"}) {
        std::string errors;
        for (const char* soname : sonames) {
            if (auto* handle = dlopen(soname, RTLD_NOW | RTLD_LOCAL)) {
                KvcsApi api(handle);
                if (!api.missing) return api;
                errors.append(soname).append(" missing ").append(api.missing);
            } else {
                errors.append(dlerror());
            }
            errors += '\n';
        }
        LOG(ERROR) << "Cannot load the KVCS low-level SDK (>= 0.6.0): "
                   << errors;
        return std::nullopt;
    }

#define KVCS_BIND(member, fn) decltype(&fn) member = Bind<decltype(&fn)>(#fn)
#else
    static std::optional<KvcsApi> Load() { return KvcsApi{}; }
#define KVCS_BIND(member, fn) static constexpr auto member = &fn
#endif
    KVCS_BIND(create, kvcs_ll_create);
    KVCS_BIND(destroy, kvcs_ll_client_destroy);
    KVCS_BIND(mp_stat, kvcs_ll_mp_stat);
    KVCS_BIND(batch_put, kvcs_ll_batch_put);
    KVCS_BIND(batch_get_into, kvcs_ll_batch_get_into);
    KVCS_BIND(batch_delete, kvcs_ll_batch_delete);
#undef KVCS_BIND
};

}  // namespace mooncake
