#include "storage/external/external_store_backend.h"

#include <dlfcn.h>
#include <glog/logging.h>

#include <limits>
#include <utility>

#include "device/accelerator_registry.h"
#include "storage/external/external_store_plugin.h"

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

class PluginExternalStoreBackend final : public ExternalStoreBackend {
   public:
    ExternalStoreCapabilities Capabilities() const override {
        return capabilities_;
    }
    ~PluginExternalStoreBackend() override { (void)Shutdown(); }
    tl::expected<void, ErrorCode> Init(const Options& options,
                                       const TenantId& tenant) override;
    tl::expected<void, ErrorCode> Shutdown() override;
    tl::expected<TaskHandle, ErrorCode> BatchExistsAsync(
        const std::vector<ObjectKey>& keys) override {
        return Submit(&mc_store_plugin::exists_async, keys);
    }
    tl::expected<TaskHandle, ErrorCode> BatchRemoveAsync(
        const std::vector<ObjectKey>& keys) override {
        return Submit(&mc_store_plugin::remove_async, keys);
    }
    tl::expected<TaskHandle, ErrorCode> BatchGetAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets) override {
        return Submit(&mc_store_plugin::get_async, keys, &targets);
    }
    tl::expected<TaskHandle, ErrorCode> BatchPutAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources) override {
        return Submit(&mc_store_plugin::put_async, keys, &sources);
    }
    tl::expected<TaskHandle, ErrorCode> BatchGetRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& targets,
        const std::vector<std::vector<size_t>>& source_offsets) override {
        if (!capabilities_.supports_range_read)
            return tl::unexpected(ErrorCode::NOT_SUPPORTED);
        return Submit(&mc_store_plugin::get_ranges_async, keys, &targets,
                      &source_offsets);
    }
    tl::expected<TaskHandle, ErrorCode> BatchPutRangesAsync(
        const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>& sources,
        const std::vector<std::vector<size_t>>& target_offsets) override {
        if (!capabilities_.supports_range_write)
            return tl::unexpected(ErrorCode::NOT_SUPPORTED);
        return Submit(&mc_store_plugin::put_ranges_async, keys, &sources,
                      &target_offsets);
    }
    std::vector<tl::expected<void, ErrorCode>> Wait(
        TaskHandle task, TaskOutput& output) override;
    tl::expected<void, ErrorCode> RegisterMemory(
        void* addr, size_t size, const std::string& location) override;
    tl::expected<void, ErrorCode> UnregisterMemory(void* addr) override;

   private:
    // Table members identify operations even when a plugin shares a callback.
    using SubmitEntry = mc_store_batch_fn mc_store_plugin::*;
    struct Task {
        Task(SubmitEntry submit, size_t count)
            : submit(submit),
              entries(count, mc_store_result{MC_STORE_INTERNAL, 0}) {}
        void* handle = nullptr;
        SubmitEntry submit;
        std::vector<mc_store_result> entries;
        std::vector<size_t> capacities;
    };
    ExternalStoreCapabilities capabilities_;
    void* library_ = nullptr;
    const mc_store_plugin* api_ = nullptr;
    void* instance_ = nullptr;
    tl::expected<TaskHandle, ErrorCode> Submit(
        SubmitEntry submit, const std::vector<ObjectKey>& keys,
        const std::vector<std::vector<Slice>>* slices = nullptr,
        const std::vector<std::vector<size_t>>* offsets = nullptr);
};

tl::expected<void, ErrorCode> PluginExternalStoreBackend::Init(
    const Options& options, const TenantId& tenant) {
    auto path = options.find("plugin_path");
    auto config = options.find("config_path");
    if (path == options.end() || config == options.end())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    const auto& plugin_path = path->second;
    const auto& config_path = config->second;
    if (plugin_path.find('/') == std::string::npos ||
        plugin_path.find('\0') != std::string::npos || config_path.empty() ||
        config_path.find('\0') != std::string::npos) {
        LOG(ERROR) << "External store requires a plugin path and config_path";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    library_ = dlopen(plugin_path.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!library_) {
        LOG(ERROR) << "Cannot load " << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto get_api = reinterpret_cast<decltype(&mooncake_external_store_get_api)>(
        dlsym(library_, "mooncake_external_store_get_api"));
    if (!get_api) {
        LOG(ERROR) << plugin_path << ": " << dlerror();
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto* api = get_api();
    constexpr size_t minimum_size =
        offsetof(mc_store_plugin, wait) + sizeof(mc_store_plugin::wait);
    if (!api || api->abi_version != MC_STORE_ABI_VERSION ||
        api->struct_size < minimum_size) {
        LOG(ERROR) << plugin_path << " requires external store plugin ABI v1";
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const auto flags = api->capabilities;
    capabilities_ = {
        .supports_device_memory = (flags & MC_STORE_CAP_DEVICE_MEMORY) != 0,
        .supports_range_read = (flags & MC_STORE_CAP_RANGE_READ) != 0,
        .supports_range_write = (flags & MC_STORE_CAP_RANGE_WRITE) != 0,
    };
    if (!api->create || !api->destroy || !api->exists_async ||
        !api->get_async || !api->put_async || !api->remove_async ||
        !api->wait || (!api->register_memory != !api->unregister_memory) ||
        (capabilities_.supports_range_read && !api->get_ranges_async) ||
        (capabilities_.supports_range_write && !api->put_ranges_async)) {
        LOG(ERROR) << plugin_path << " has an incomplete external store API";
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    api_ = api;
    char detail[512]{};
    const auto status = api->create(View(tenant.value()), config_path.c_str(),
                                    &instance_, detail, sizeof(detail));
    detail[sizeof(detail) - 1] = '\0';
    if (status != MC_STORE_OK || !instance_) {
        LOG(ERROR) << "External store initialization failed: " << plugin_path
                   << " status=" << status << " " << detail;
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    }
    LOG(INFO) << "Initialized external store: " << plugin_path;
    return {};
}

tl::expected<void, ErrorCode> PluginExternalStoreBackend::Shutdown() {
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

tl::expected<void, ErrorCode> PluginExternalStoreBackend::RegisterMemory(
    void* addr, size_t size, const std::string& /*location*/) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (!api_->register_memory) return {};
    device::PointerInfo info;
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    auto device = runtime.FindDeviceForPointer(addr, &info);
    if (device && !capabilities_.supports_device_memory) return {};
    return Checked(api_->register_memory(
        instance_, addr, size, device ? MC_STORE_DEVICE : MC_STORE_HOST,
        info.device_id));
}

tl::expected<void, ErrorCode> PluginExternalStoreBackend::UnregisterMemory(
    void* addr) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (!api_->unregister_memory) return {};
    if (!capabilities_.supports_device_memory) {
        auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
        if (runtime.FindDeviceForPointer(addr)) return {};
    }
    return Checked(api_->unregister_memory(instance_, addr));
}

tl::expected<PluginExternalStoreBackend::TaskHandle, ErrorCode>
PluginExternalStoreBackend::Submit(
    SubmitEntry submit, const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>* slices,
    const std::vector<std::vector<size_t>>* offsets) {
    if (!instance_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if ((slices && keys.size() != slices->size()) ||
        (offsets && keys.size() != offsets->size()))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    const bool read = submit == &mc_store_plugin::get_async ||
                      submit == &mc_store_plugin::get_ranges_async;
    auto task = std::make_unique<Task>(submit, keys.size());
    if (read) task->capacities.resize(keys.size());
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
        constexpr auto kMaxRead =
            static_cast<size_t>(std::numeric_limits<int64_t>::max());
        size_t capacity = 0;
        for (size_t j = 0; j < group.size(); ++j) {
            if (read && group[j].size > kMaxRead - capacity)
                return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
            capacity += group[j].size;
            descriptors.push_back(
                {group[j].ptr, group[j].size, offsets ? (*offsets)[i][j] : 0});
        }
        if (read) task->capacities[i] = capacity;
        objects.back().slices = descriptors.data() + start;
        objects.back().slice_count = group.size();
    }
    if (objects.empty()) return task.release();
    const auto status = (api_->*submit)(instance_, objects.data(),
                                        objects.size(), &task->handle);
    if (status != MC_STORE_OK || !task->handle) {
        return tl::unexpected(status == MC_STORE_OK ? ErrorCode::INTERNAL_ERROR
                                                    : ToError(status));
    }
    return task.release();
}

std::vector<tl::expected<void, ErrorCode>> PluginExternalStoreBackend::Wait(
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
    const bool ranged = task->submit == &mc_store_plugin::get_ranges_async;
    const bool read = ranged || task->submit == &mc_store_plugin::get_async;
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
            else if (read &&
                     (entry.actual_size > task->capacities[i] ||
                      (ranged && entry.actual_size != task->capacities[i])))
                results[i] = tl::unexpected(ErrorCode::INVALID_READ);
            else
                sizes[i] = entry.actual_size;
        }
    }
    return results;
}

}  // namespace

tl::expected<std::shared_ptr<ExternalStoreBackend>, ErrorCode>
CreateExternalStoreBackend(const std::string& type,
                           const ExternalStoreBackend::Options& options,
                           const TenantId& tenant) {
    std::shared_ptr<ExternalStoreBackend> backend;
    if (type == "plugin") {
        backend = std::make_shared<PluginExternalStoreBackend>();
    } else {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    auto initialized = backend->Init(options, tenant);
    if (!initialized) return tl::unexpected(initialized.error());
    return backend;
}

}  // namespace mooncake
