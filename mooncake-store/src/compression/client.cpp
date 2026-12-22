#include "pyclient.h"

#ifdef MOONCAKE_STORE_COMPRESSION
#include "compression/block_codec.h"
#include "device/accelerator_registry.h"
#endif

namespace mooncake {
#ifdef MOONCAKE_STORE_COMPRESSION
namespace {
int64_t DecodeHandle(const std::shared_ptr<BufferHandle> &handle,
                     compression::Backend backend, void *buffer,
                     size_t capacity) {
    if (!handle) return toInt(ErrorCode::OBJECT_NOT_FOUND);
    auto devices = device::GetAcceleratorRegistry().RuntimeAccelerators();
    if ((!buffer && capacity) ||
        (buffer && devices.FindDeviceForPointer(buffer)) ||
        devices.FindDeviceForPointer(handle->ptr()))
        return toInt(ErrorCode::INVALID_PARAMS);
    auto result = compression::DecodeInto(
        {static_cast<const char *>(handle->ptr()), handle->size()}, backend,
        buffer, capacity);
    if (!result) return toInt(result.error());
    return static_cast<int64_t>(*result);
}
}  // namespace
#endif

int64_t PyClient::get_compressed_into(const std::string &key, void *buffer,
                                      size_t capacity,
                                      const std::string &backend) {
#ifdef MOONCAKE_STORE_COMPRESSION
    auto engine = compression::compression_backend(backend);
    return DecodeHandle(get_buffer(compression::compressed_storage_key(key)),
                        engine, buffer, capacity);
#else
    return toInt(ErrorCode::NOT_SUPPORTED);
#endif
}

std::vector<int64_t> PyClient::batch_get_compressed_into(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &capacities, const std::string &backend) {
#ifdef MOONCAKE_STORE_COMPRESSION
    if (keys.size() != buffers.size() || keys.size() != capacities.size())
        throw std::invalid_argument("KV batch length mismatch");
    auto engine = compression::compression_backend(backend);
    if (keys.empty()) return {};
    std::vector<std::string> physical;
    physical.reserve(keys.size());
    for (const auto &key : keys)
        physical.push_back(compression::compressed_storage_key(key));
    auto handles = batch_get_buffer(physical);
    if (handles.size() != keys.size())
        return std::vector<int64_t>(keys.size(),
                                    toInt(ErrorCode::INTERNAL_ERROR));
    std::vector<int64_t> results;
    results.reserve(keys.size());
    for (size_t index = 0; index < keys.size(); ++index)
        results.push_back(DecodeHandle(handles[index], engine, buffers[index],
                                       capacities[index]));
    return results;
#else
    return std::vector<int64_t>(keys.size(), toInt(ErrorCode::NOT_SUPPORTED));
#endif
}
}  // namespace mooncake
