#include "storage/external/external_store_backend.h"

#include <dlfcn.h>
#include <glog/logging.h>

#include <limits>
#include <utility>

#include "device/accelerator_registry.h"

namespace mooncake {
namespace {

ErrorCode ToError(int32_t status) {
    switch (status) {
        case MC_STORE_OK:
            return ErrorCode::OK;
        case MC_STORE_MISSING:
            return ErrorCode::OBJECT_NOT_FOUND;
        case MC_STORE_INVALID:
            return ErrorCode::INVALID_PARAMS;
        case MC_STORE_UNSUPPORTED:
            return ErrorCode::NOT_SUPPORTED;
        case MC_STORE_UNAVAILABLE:
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        case MC_STORE_INTERNAL:
            return ErrorCode::INTERNAL_ERROR;
        default:
            return ErrorCode::TRANSFER_FAIL;
    }
}

tl::expected<void, ErrorCode> Checked(int32_t status) {
    if (auto error = ToError(status); error != ErrorCode::OK)
        return tl::unexpected(error);
    return {};
}
mc_store_string View(const std::string& value) {
    return {value.data(), value.size()};
}
}  // namespace

struct ExternalStoreBackend::Task {
    Task(SubmitEntry submit, size_t count)
        : submit(submit),
          entries(count, mc_store_result{MC_STORE_INTERNAL, 0}) {}
    void* handle = nullptr;
    SubmitEntry submit;
    std::vector<mc_store_result> entries;
};

ExternalStoreBackend::~ExternalStoreBackend() { (void)Shutdown(); }

tl::expected<std::shared_ptr<ExternalStoreBackend>, ErrorCode>
ExternalStoreBackend::Open(const std::string& plugin_path,
                           const std::string& config_path,
                           const TenantId& tenant) {
    if (plugin_path.find('/') == std::string::npos ||
        plugin_path.find('\0') != std::string::npos || config_path.empty() ||
        config_path.find('\0') != std::string::npos) {
        LOG(ERROR) << "External store requires a plugin path and config_path";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto backend =
        std::shared_ptr<ExternalStoreBackend>(new ExternalStoreBackend);
    backend->library_ = dlopen(plugin_path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!backend->library_) {
        LOG(ERROR) << "Cannot load " << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto get_api = reinterpret_cast<decltype(&mooncake_external_store_get_api)>(
        dlsym(backend->library_, "mooncake_external_store_get_api"));
    if (!get_api) {
        LOG(ERROR) << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto* api = get_api();
    if (!api || !api->create || !api->destroy || !api->register_memory ||
        !api->unregister_memory || !api->exists_async || !api->get_async ||
        !api->get_ranges_async || !api->put_async || !api->put_ranges_async ||
        !api->remove_async || !api->wait) {
        LOG(ERROR) << plugin_path << " has an incomplete external store API";
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    backend->api_ = api;
    char detail[512]{};
    const auto status =
        api->create(View(tenant.value()), config_path.c_str(),
                    &backend->instance_, detail, sizeof(detail));
    detail[sizeof(detail) - 1] = '\0';
    if (status != MC_STORE_OK || !backend->instance_) {
        LOG(ERROR) << "External store initialization failed: " << plugin_path
                   << " status=" << status << " " << detail;
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    }
    LOG(INFO) << "Initialized external store: " << plugin_path;
    return backend;
}

tl::expected<void, ErrorCode> ExternalStoreBackend::Shutdown() {
    if (!library_) return {};
    const auto status = instance_ ? api_->destroy(instance_) : MC_STORE_OK;
    instance_ = nullptr;
    dlclose(library_);
    library_ = nullptr;
    api_ = nullptr;
    if (status != MC_STORE_OK)
        LOG(ERROR) << "External store shutdown failed: " << status;
    return Checked(status);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchExistsAsync(const std::vector<ObjectKey>& keys) {
    return Submit(&mc_store_plugin::exists_async, keys);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchRemoveAsync(const std::vector<ObjectKey>& keys) {
    return Submit(&mc_store_plugin::remove_async, keys);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchGetAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices) {
    return Submit(&mc_store_plugin::get_async, keys, &slices);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchPutAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources) {
    return Submit(&mc_store_plugin::put_async, keys, &sources);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchGetRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<size_t>>& offsets) {
    return Submit(&mc_store_plugin::get_ranges_async, keys, &slices, &offsets);
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::BatchPutRangesAsync(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& sources,
    const std::vector<std::vector<size_t>>& target_offsets) {
    return Submit(&mc_store_plugin::put_ranges_async, keys, &sources,
                  &target_offsets);
}

tl::expected<void, ErrorCode> ExternalStoreBackend::RegisterMemory(
    void* addr, size_t size, const std::string& /*location*/) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    device::PointerInfo info;
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    auto device = runtime.FindDeviceForPointer(addr, &info);
    return Checked(api_->register_memory(
        instance_, addr, size, device ? MC_STORE_DEVICE : MC_STORE_HOST,
        info.device_id));
}

tl::expected<void, ErrorCode> ExternalStoreBackend::UnregisterMemory(
    void* addr) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    return Checked(api_->unregister_memory(instance_, addr));
}

tl::expected<ExternalStoreBackend::TaskHandle, ErrorCode>
ExternalStoreBackend::Submit(SubmitEntry submit,
                             const std::vector<ObjectKey>& keys,
                             const std::vector<std::vector<Slice>>* slices,
                             const std::vector<std::vector<size_t>>* offsets) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if ((slices && keys.size() != slices->size()) ||
        (offsets && keys.size() != offsets->size()))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    std::vector<mc_store_object> objects;
    std::vector<mc_store_slice> descriptors;
    size_t count = 0;
    if (slices) {
        for (const auto& group : *slices) count += group.size();
        descriptors.reserve(count);
    }
    objects.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        objects.push_back({View(keys[i]), nullptr, 0});
        if (!slices) continue;
        const auto& group = (*slices)[i];
        // An invalid range list is an empty IO descriptor for this key.
        if (group.empty() || (offsets && (*offsets)[i].size() != group.size()))
            continue;
        const size_t start = descriptors.size();
        for (size_t j = 0; j < group.size(); ++j)
            descriptors.push_back(
                {group[j].ptr, group[j].size, offsets ? (*offsets)[i][j] : 0});
        objects.back().slices = descriptors.data() + start;
        objects.back().slice_count = group.size();
    }
    auto task = std::make_unique<Task>(submit, keys.size());
    if (objects.empty()) return task.release();
    const auto status = (api_->*submit)(instance_, objects.data(),
                                        objects.size(), &task->handle);
    if (status != MC_STORE_OK || !task->handle) {
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    }
    return task.release();
}

std::vector<tl::expected<void, ErrorCode>> ExternalStoreBackend::Wait(
    TaskHandle handle, TaskOutput& output) {
    std::unique_ptr<Task> task(static_cast<Task*>(handle));
    const size_t count = task->entries.size();
    output = {};
    int32_t status = MC_STORE_OK;
    if (task->handle) {
        status =
            api_->wait(instance_, task->handle, task->entries.data(), count);
    }
    const bool query = task->submit == &mc_store_plugin::exists_async;
    const bool read = task->submit == &mc_store_plugin::get_async ||
                      task->submit == &mc_store_plugin::get_ranges_async;
    auto& sizes = query ? output.object_sizes : output.actual_sizes;
    if (query) output.exists.resize(count);
    if (query || read) sizes.resize(count);
    std::vector<tl::expected<void, ErrorCode>> results(count);
    for (size_t i = 0; i < count; ++i) {
        const auto& entry = task->entries[i];
        if (status == MC_STORE_OK && query && entry.status == MC_STORE_MISSING)
            continue;
        results[i] = Checked(status == MC_STORE_OK ? entry.status : status);
        if (!results[i]) continue;
        if (query) output.exists[i] = 1;
        if (!sizes.empty()) {
            if (entry.actual_size > std::numeric_limits<size_t>::max())
                results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            else
                sizes[i] = entry.actual_size;
        }
    }
    return results;
}
}  // namespace mooncake
