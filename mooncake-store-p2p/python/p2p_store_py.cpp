#include <nanobind/nanobind.h>
#include <nanobind/stl/map.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/pair.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/vector.h>
#include <numa.h>

#include "client/p2p_client_config_builder.h"
#include "client/p2p_dummy_client.h"
#include "client/p2p_pyclient.h"
#include "client/p2p_real_client.h"
#include "client/shm_helper.h"
#include "common.h"
#include "common/types.h"
#include "python_buffer.h"

#include <cstdlib>  // for atexit
#include <cstdint>
#include <cstring>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <unordered_map>

#include "p2p_store_py_internal.h"

namespace py = nanobind;

namespace mooncake {

namespace {

using ConfigDict = std::unordered_map<std::string, std::string>;

inline std::span<const char> ContiguousBufferSpan(const Py_buffer& info) {
    if (info.len > 0 && !PyBuffer_IsContiguous(&info, 'C')) {
        throw py::value_error(
            "value must be a C-contiguous buffer (bytes, bytearray, "
            "or a contiguous array); got a strided view");
    }
    return {static_cast<const char*>(info.buf), static_cast<size_t>(info.len)};
}

py::tuple TensorShapeTuple(const TensorMetadata& metadata) {
    std::vector<int64_t> shape_vec;
    shape_vec.reserve(metadata.header.ndim);
    for (int i = 0; i < metadata.header.ndim; i++) {
        shape_vec.push_back(metadata.layout.local_shape.dims[i]);
    }
    return py::tuple(py::cast(shape_vec));
}

py::object BufferToTensor(BufferHandle* buffer_handle, char* usr_buffer,
                          int64_t data_length) {
    if (!buffer_handle && !usr_buffer) return py::none();
    if (buffer_handle && usr_buffer) return py::none();

    bool take_ownership = !!buffer_handle;
    size_t total_length;
    char* exported_data;
    if (buffer_handle) {
        total_length = buffer_handle->size();
        if (total_length < sizeof(TensorMetadata)) {
            LOG(ERROR) << "Invalid data format: insufficient data for metadata";
            return py::none();
        }

        // Allocate memory to copy data out (array_creators usually take
        // ownership or we need a clean buffer)
        exported_data = new char[total_length];
        if (!exported_data) return py::none();

        memcpy(exported_data, buffer_handle->ptr(), total_length);
    } else {
        exported_data = usr_buffer;
        if (data_length < 0) {
            LOG(ERROR) << "Get tensor into failed with error code: "
                       << data_length;
            return py::none();
        }
        total_length = static_cast<size_t>(data_length);
        if (total_length < sizeof(TensorMetadata)) {
            LOG(ERROR) << "Invalid data format: insufficient data for metadata";
            return py::none();
        }
    }
    TensorMetadata metadata;
    memcpy(&metadata, exported_data, sizeof(TensorMetadata));

    auto parsed = ParseTensorMetadata(exported_data, total_length);
    if (!parsed.has_value()) {
        if (take_ownership) {
            delete[] exported_data;
        }
        LOG(ERROR) << "Invalid tensor metadata";
        return py::none();
    }

    int ndim = metadata.header.ndim;
    if (ndim < 0 || ndim > static_cast<int>(kMaxTensorDims)) {
        if (take_ownership) {
            delete[] exported_data;
        }
        LOG(ERROR) << "Invalid tensor metadata: ndim=" << ndim
                   << ", max supported=" << kMaxTensorDims;
        return py::none();
    }

    TensorDtype dtype_enum = static_cast<TensorDtype>(metadata.header.dtype);
    size_t tensor_size = parsed->data_bytes;
    size_t data_offset = parsed->data_offset;

    if (dtype_enum == TensorDtype::UNKNOWN) {
        if (take_ownership) {
            delete[] exported_data;
        }
        LOG(ERROR) << "Invalid tensor data or unknown dtype";
        return py::none();
    }

    int dtype_index = static_cast<int>(dtype_enum);
    if (dtype_index < 0 ||
        dtype_index >= static_cast<int>(array_creators.size())) {
        if (take_ownership) {
            delete[] exported_data;
        }
        LOG(ERROR) << "Unsupported dtype enum: " << dtype_index;
        return py::none();
    }

    std::unique_ptr<char[]> exported_data_guard(take_ownership ? exported_data
                                                               : nullptr);
    try {
        if (tensor_size == 0) {
            py::object dtype = tensor_dtype_to_torch_dtype(dtype_enum);
            if (dtype.is_none()) {
                LOG(ERROR) << "Unsupported dtype enum: " << dtype_index;
                return py::none();
            }
            py::object tensor = torch_module().attr("empty")(
                TensorShapeTuple(metadata), py::arg("dtype") = dtype);
            return tensor;
        }

        // Construct numpy array
        py::object np_array = array_creators[dtype_index](
            exported_data, data_offset, tensor_size, take_ownership);
        exported_data_guard.release();

        // Reshape
        if (ndim > 0) {
            np_array = np_array.attr("reshape")(TensorShapeTuple(metadata));
        }

        // Convert to torch tensor
        py::object tensor = torch_module().attr("from_numpy")(np_array);

        // Handle BFloat16/Float16 view checks
        if (dtype_enum == TensorDtype::BFLOAT16) {
            tensor = tensor.attr("view")(torch_module().attr("bfloat16"));
        } else if (dtype_enum == TensorDtype::FLOAT16) {
            tensor = tensor.attr("view")(torch_module().attr("float16"));
        } else if (dtype_enum == TensorDtype::FLOAT8_E4M3) {
            tensor = tensor.attr("view")(torch_module().attr("float8_e4m3fn"));
        } else if (dtype_enum == TensorDtype::FLOAT8_E5M2) {
            tensor = tensor.attr("view")(torch_module().attr("float8_e5m2"));
        }
        return tensor;

    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to convert buffer to tensor: " << e.what();
        return py::none();
    }
}

std::vector<std::vector<void*>> CastAddrs2Ptrs(
    const std::vector<std::vector<uintptr_t>>& all_buffer_ptrs) {
    std::vector<std::vector<void*>> all_buffers;
    all_buffers.reserve(all_buffer_ptrs.size());
    for (auto& buffer_ptrs : all_buffer_ptrs) {
        std::vector<void*> ptrs;
        ptrs.reserve(buffer_ptrs.size());
        for (uintptr_t ptr : buffer_ptrs) {
            ptrs.push_back(reinterpret_cast<void*>(ptr));
        }
        all_buffers.emplace_back(std::move(ptrs));
    }
    return all_buffers;
}

// Helper function to convert ErrorCode to Python return value
// ErrorCode values are already negative, so just cast to int
inline int ToPyRet(ErrorCode error_code) {
    return static_cast<int>(error_code);
}

}  // namespace

// Python-specific wrapper functions that handle the GIL and return Python
// types.
class MooncakeStorePyWrapper {
   public:
    std::shared_ptr<PyClient> store_{nullptr};
    bool use_dummy_client_{false};

    MooncakeStorePyWrapper() = default;

    // Helper to initialize real client and register it
    std::shared_ptr<RealClient> init_real_client() {
        auto real_client = RealClient::create();
        use_dummy_client_ = false;
        store_ = real_client;
        ResourceTracker::get_instance().register_instance(
            std::dynamic_pointer_cast<PyClient>(store_));
        return real_client;
    }

    bool is_client_initialized() const {
        return store_ && store_->is_initialized();
    }

    std::string get_tp_key_name(const std::string& base_key, int rank) {
        return base_key + "_tp_" + std::to_string(rank);
    }

    py::bytes get(const std::string& key,
                  const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized()) {
            LOG(ERROR) << "Client is not initialized";
            return py::bytes("\\0", 0);
        }

        const auto NULL_STRING = py::bytes("\\0", 0);

        {
            auto client = store_;
            if (auto dummy = std::dynamic_pointer_cast<DummyClient>(client)) {
                // Dummy get copies the RPC payload into Python bytes.
                // Prefer get_into for performance-sensitive reads.
                py::gil_scoped_release release_gil;
                auto data = dummy->get(key, config_opt);
                py::gil_scoped_acquire acquire_gil;
                if (!data) return NULL_STRING;
                return py::bytes(data->data(), data->size());
            } else {
                py::gil_scoped_release release_gil;
                auto buffer_handle = client->get_buffer(key, config_opt);
                if (!buffer_handle) {
                    py::gil_scoped_acquire acquire_gil;
                    return NULL_STRING;
                }

                py::gil_scoped_acquire acquire_gil;
                return py::bytes((char*)buffer_handle->ptr(),
                                 buffer_handle->size());
            }
        }
    }

    std::vector<py::bytes> get_batch(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (keys.empty()) return {};

        const py::bytes empty_value("", 0);
        if (!is_client_initialized()) {
            LOG(ERROR) << "get_batch: client is not initialized";
            return std::vector<py::bytes>(keys.size(), empty_value);
        }

        {
            auto client = store_;
            py::gil_scoped_release release_gil;
            if (auto dummy = std::dynamic_pointer_cast<DummyClient>(client)) {
                // Dummy get_batch copies each RPC payload into Python bytes.
                // Prefer batch_get_into for performance-sensitive reads.
                auto data = dummy->get_batch(keys, config_opt);
                py::gil_scoped_acquire acquire_gil;
                if (data.size() != keys.size()) {
                    LOG(ERROR) << "Dummy get_batch expected " << keys.size()
                               << " results, got " << data.size();
                    return std::vector<py::bytes>(keys.size(), empty_value);
                }
                std::vector<py::bytes> results;
                results.reserve(keys.size());
                for (const auto& item : data) {
                    results.emplace_back(
                        item ? py::bytes(item->data(), item->size())
                             : empty_value);
                }
                return results;
            }
            auto batch_data = client->batch_get_buffer(keys, config_opt);
            py::gil_scoped_acquire acquire_gil;
            if (batch_data.size() != keys.size()) {
                LOG(ERROR) << "get_batch: expected " << keys.size()
                           << " results, got " << batch_data.size();
                return std::vector<py::bytes>(keys.size(), empty_value);
            }

            std::vector<py::bytes> results;
            results.reserve(batch_data.size());

            for (const auto& data : batch_data) {
                results.emplace_back(
                    data ? py::bytes((char*)data->ptr(), data->size())
                         : empty_value);
            }

            return results;
        }
    }

    py::object get_tensor_with_tp(
        const std::string& key, int tp_rank = 0, int tp_size = 1,
        int split_dim = 0,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (tp_size <= 1) return get_tensor(key, config_opt);
        return get_tensor(get_tp_key_name(key, tp_rank), config_opt);
    }

    py::list batch_get_tensor_with_tp(
        const std::vector<std::string>& base_keys, int tp_rank = 0,
        int tp_size = 1,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (tp_size <= 1) return batch_get_tensor(base_keys, config_opt);

        std::vector<std::string> shard_keys;
        shard_keys.reserve(base_keys.size());
        for (const auto& key : base_keys) {
            shard_keys.push_back(get_tp_key_name(key, tp_rank));
        }
        return batch_get_tensor(shard_keys, config_opt);
    }

    py::object get_tensor(
        const std::string& key,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << "Client not initialized or Dummy client not "
                          "supported for tensors";
            return py::none();
        }

        std::shared_ptr<BufferHandle> buffer_handle;
        {
            auto client = store_;
            py::gil_scoped_release release_gil;
            buffer_handle = client->get_buffer(key, config_opt);
        }
        // Metadata parsing must happen with GIL held
        return BufferToTensor(buffer_handle.get(), NULL, 0);
    }

    py::list batch_get_tensor(
        const std::vector<std::string>& keys,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << "Client not initialized or Dummy client not "
                          "supported for tensors";
            py::list empty;
            for (size_t i = 0; i < keys.size(); ++i) empty.append(py::none());
            return empty;
        }

        std::vector<std::shared_ptr<BufferHandle>> buffer_handles;
        {
            auto client = store_;
            py::gil_scoped_release release_gil;
            buffer_handles = client->batch_get_buffer(keys, config_opt);
        }

        py::list results_list;
        for (const auto& handle : buffer_handles) {
            results_list.append(BufferToTensor(handle.get(), NULL, 0));
        }
        return results_list;
    }

    py::object get_tensor_into(
        const std::string& key, uintptr_t buffer_ptr, size_t size,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized()) {
            LOG(ERROR) << "Client is not initialized";
            return py::none();
        }
        if (use_dummy_client_) {
            LOG(ERROR) << "get_tensor is not supported for dummy client now";
            return py::none();
        }

        if (buffer_ptr == 0) {
            LOG(ERROR) << "Buffer pointer cannot be null";
            return py::none();
        }

        char* buffer = reinterpret_cast<char*>(buffer_ptr);

        int64_t total_length;
        {
            auto client = store_;
            py::gil_scoped_release release_gil;
            total_length = client->get_into(key, buffer, size, config_opt);
        }

        return BufferToTensor(NULL, buffer, total_length);
    }

    py::list batch_get_tensor_into(
        const std::vector<std::string>& keys,
        const std::vector<uintptr_t>& buffer_ptrs,
        const std::vector<size_t>& sizes,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        auto invalid_params = [&keys]() {
            py::list empty_list;
            for (size_t i = 0; i < keys.size(); ++i) {
                empty_list.append(ToPyRet(ErrorCode::INVALID_PARAMS));
            }
            return empty_list;
        };

        if (!is_client_initialized()) {
            LOG(ERROR) << "Client is not initialized";
            return invalid_params();
        }
        if (use_dummy_client_) {
            LOG(ERROR) << "batch_get_tensor is not supported for dummy client "
                          "now";
            return invalid_params();
        }
        if (keys.size() != buffer_ptrs.size() || keys.size() != sizes.size()) {
            LOG(ERROR) << "Size mismatch: keys, buffer_ptrs, and sizes must "
                          "have the same length";
            return invalid_params();
        }
        for (uintptr_t ptr : buffer_ptrs) {
            if (ptr == 0) {
                LOG(ERROR) << "Buffer pointer cannot be null";
                return invalid_params();
            }
        }

        std::vector<void*> buffers;
        buffers.reserve(buffer_ptrs.size());
        for (uintptr_t ptr : buffer_ptrs) {
            buffers.push_back(reinterpret_cast<void*>(ptr));
        }

        // Phase 1: Batch Get Buffers (GIL Released)
        std::vector<int64_t> total_lengths;
        {
            auto client = store_;
            py::gil_scoped_release release_gil;
            // This internal call already handles logging for query failures
            total_lengths =
                client->batch_get_into(keys, buffers, sizes, config_opt);
        }

        if (total_lengths.size() != keys.size()) {
            LOG(ERROR) << "Unexpected batch_get_into result count "
                       << total_lengths.size() << ", expected " << keys.size();
            return invalid_params();
        }

        py::list results_list;
        for (size_t i = 0; i < total_lengths.size(); i++) {
            const auto& buffer = buffers[i];
            const auto total_length = total_lengths[i];
            results_list.append(
                BufferToTensor(NULL, static_cast<char*>(buffer), total_length));
        }
        return results_list;
    }

    py::object get_tensor_with_tp_into(
        const std::string& key, uintptr_t buffer_ptr, size_t size,
        int tp_rank = 0, int tp_size = 1, int split_dim = 0,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized()) {
            LOG(ERROR) << "Client is not initialized";
            return py::none();
        }

        if (use_dummy_client_) {
            LOG(ERROR)
                << "get_tensor_into is not supported for dummy client now";
            return py::none();
        }

        if (tp_size <= 1) {
            return get_tensor_into(key, buffer_ptr, size, config_opt);
        }

        // Construct the specific key for this rank: e.g., "key_tp_0"
        std::string tp_key = get_tp_key_name(key, tp_rank);

        // Delegate to the standard get_tensor_into method
        return get_tensor_into(tp_key, buffer_ptr, size, config_opt);
    }

    py::list batch_get_tensor_with_tp_into(
        const std::vector<std::string>& base_keys,
        const std::vector<uintptr_t>& buffer_ptrs,
        const std::vector<size_t>& sizes, int tp_rank = 0, int tp_size = 1,
        const std::optional<ReadConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized()) {
            LOG(ERROR) << "Client is not initialized";
            py::list empty_list;
            for (size_t i = 0; i < base_keys.size(); ++i) {
                empty_list.append(py::none());
            }
            return empty_list;
        }

        if (use_dummy_client_) {
            LOG(ERROR) << "batch_get_tensor_with_tp_into is not supported for "
                          "dummy client";
            py::list empty_list;
            for (size_t i = 0; i < base_keys.size(); ++i) {
                empty_list.append(py::none());
            }
            return empty_list;
        }

        // If tp_size is 1, it's just a normal batch_get_tensor_into
        if (tp_size <= 1) {
            return batch_get_tensor_into(base_keys, buffer_ptrs, sizes,
                                         config_opt);
        }

        // Generate the specific shard keys for the given tp_rank
        std::vector<std::string> shard_keys;
        shard_keys.reserve(base_keys.size());
        for (const auto& key : base_keys) {
            shard_keys.push_back(get_tp_key_name(key, tp_rank));
        }

        // Use the existing batch_get_tensor_into to fetch all shards at once
        return batch_get_tensor_into(shard_keys, buffer_ptrs, sizes,
                                     config_opt);
    }

    int put_tensor(const std::string& key, const py::object& tensor,
                   const std::optional<WriteConfig>& config = std::nullopt) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << "Client not initialized or Dummy client not "
                          "supported for tensors";
            return ToPyRet(ErrorCode::INVALID_PARAMS);
        }
        // Tensor inspection can call back into Python and replace the store.
        auto client = store_;
        auto info = ExtractTensorInfo(tensor, key);
        auto results =
            batch_put_tensor_infos_impl(client, {&key, 1}, {&info, 1}, config);
        if (results.size() != 1) {
            LOG(ERROR) << "put returned unexpected result count for key "
                       << key;
            return ToPyRet(ErrorCode::RPC_FAIL);
        }
        return results.front();
    }

    int put_tensor_with_tp(
        const std::string& key, const py::object& tensor, int tp_size,
        int split_dim,
        const std::optional<WriteConfig>& config_opt = std::nullopt) {
        if (tp_size <= 1) return put_tensor(key, tensor, config_opt);
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << "Client not initialized or Dummy client not "
                          "supported for tensors";
            return ToPyRet(ErrorCode::INVALID_PARAMS);
        }
        auto client = store_;
        try {
            std::vector<std::string> tp_keys;
            tp_keys.reserve(tp_size);
            for (int rank = 0; rank < tp_size; ++rank) {
                tp_keys.push_back(get_tp_key_name(key, rank));
            }
            auto infos = BuildTpShardInfos(
                tensor, tp_size, split_dim,
                [this, &key](int rank) { return get_tp_key_name(key, rank); });
            if (!infos.has_value()) {
                LOG_EVERY_N(ERROR, 100)
                    << "Failed to prepare TP shards, key=" << key
                    << ", tp_size=" << tp_size << ", split_dim=" << split_dim
                    << ", error=" << ErrorCode::INVALID_PARAMS;
                return ToPyRet(ErrorCode::INVALID_PARAMS);
            }
            auto results = batch_put_tensor_infos_impl(client, tp_keys, *infos,
                                                       config_opt);
            for (int ret : results) {
                if (ret != 0) return ret;
            }
            return 0;

        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "TP tensor put failed, key=" << key
                << ", tp_size=" << tp_size << ", split_dim=" << split_dim
                << ", error=" << ErrorCode::INVALID_PARAMS << ": " << e.what();
            return ToPyRet(ErrorCode::INVALID_PARAMS);
        }
    }

    std::vector<int> batch_put_tensor(
        const std::vector<std::string>& keys, const py::list& tensors_list,
        const std::optional<WriteConfig>& config_opt = std::nullopt) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << __func__ << " requires an initialized Real client";
            return std::vector<int>(keys.size(),
                                    ToPyRet(ErrorCode::INVALID_PARAMS));
        }

        auto client = store_;
        if (keys.size() != tensors_list.size() || keys.empty()) {
            if (!keys.empty()) LOG(ERROR) << "Size mismatch in batch_put";
            return std::vector<int>(keys.size(),
                                    ToPyRet(ErrorCode::INVALID_PARAMS));
        }
        std::vector<PyTensorInfo> infos(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            infos[i] = ExtractTensorInfo(tensors_list[i], keys[i]);
        }
        return batch_put_tensor_infos_impl(client, keys, infos, config_opt);
    }

    std::vector<int> batch_put_tensor_infos_impl(
        const std::shared_ptr<PyClient>& client,
        std::span<const std::string> keys, std::span<const PyTensorInfo> infos,
        const std::optional<WriteConfig>& config_opt) {
        if (keys.size() != infos.size()) {
            LOG(ERROR)
                << "put: keys and tensor infos must have the same length";
            return std::vector<int>(keys.size(),
                                    ToPyRet(ErrorCode::INVALID_PARAMS));
        }

        std::vector<int> results(keys.size(), 0);

        std::vector<std::string> valid_keys;
        std::vector<std::span<const char>> metadata;
        std::vector<std::span<const char>> values;
        std::vector<size_t> original_indices;
        valid_keys.reserve(keys.size());
        metadata.reserve(keys.size());
        values.reserve(keys.size());
        original_indices.reserve(keys.size());

        // Keep the owners in infos alive until the synchronous copy completes.
        for (size_t i = 0; i < infos.size(); ++i) {
            const auto& info = infos[i];
            if (!info.valid() ||
                info.metadata.header.data_offset != sizeof(info.metadata)) {
                LOG(ERROR) << "Invalid tensor metadata for " << keys[i];
                results[i] = ToPyRet(ErrorCode::INVALID_PARAMS);
                continue;
            }
            if (info.tensor_size != 0 &&
                py::cast<std::string>(info.owner.attr("device").attr("type")) !=
                    "cpu") {
                LOG(ERROR) << "Tensor for " << keys[i] << " must be on the CPU";
                results[i] = ToPyRet(ErrorCode::INVALID_PARAMS);
                continue;
            }

            valid_keys.push_back(keys[i]);
            metadata.emplace_back(reinterpret_cast<const char*>(&info.metadata),
                                  sizeof(info.metadata));
            values.emplace_back(reinterpret_cast<const char*>(info.data_ptr),
                                info.tensor_size);
            original_indices.push_back(i);
        }

        if (!valid_keys.empty()) {
            auto real_client = std::static_pointer_cast<RealClient>(client);
            py::gil_scoped_release release_gil;
            auto writes = real_client->batch_put_with_metadata(
                valid_keys, metadata, values, config_opt);
            if (writes.size() != original_indices.size()) {
                LOG(ERROR) << "Batch tensor put returned " << writes.size()
                           << " results for " << original_indices.size()
                           << " valid inputs";
                for (size_t index : original_indices) {
                    results[index] = ToPyRet(ErrorCode::INTERNAL_ERROR);
                }
                return results;
            }
            for (size_t i = 0; i < writes.size(); ++i) {
                results[original_indices[i]] = writes[i];
            }
        }

        return results;
    }

    std::vector<int> batch_put_tensor_with_tp(
        const std::vector<std::string>& base_keys, const py::list& tensors_list,
        int tp_size, int split_dim,
        const std::optional<WriteConfig>& config_opt = std::nullopt) {
        if (tp_size <= 1) {
            return batch_put_tensor(base_keys, tensors_list, config_opt);
        }
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << __func__ << " requires an initialized Real client";
            return std::vector<int>(base_keys.size(),
                                    ToPyRet(ErrorCode::INVALID_PARAMS));
        }

        auto client = store_;
        if (base_keys.size() != tensors_list.size() || base_keys.empty()) {
            if (!base_keys.empty()) LOG(ERROR) << "Size mismatch in batch_put";
            return std::vector<int>(base_keys.size(),
                                    ToPyRet(ErrorCode::INVALID_PARAMS));
        }
        std::vector<std::string> all_chunk_keys;
        std::vector<PyTensorInfo> all_chunk_infos;
        std::vector<size_t> processed_indices;
        std::vector<int> final_results(base_keys.size(),
                                       ToPyRet(ErrorCode::INVALID_PARAMS));
        try {
            for (size_t i = 0; i < base_keys.size(); ++i) {
                py::object tensor = tensors_list[i];
                if (tensor.is_none() ||
                    !py::cast<py::tuple>(tensor.attr("shape"))) {
                    LOG_EVERY_N(ERROR, 100)
                        << "Invalid tensor in TP batch, index=" << i
                        << ", key=" << base_keys[i] << ", tp_size=" << tp_size
                        << ", split_dim=" << split_dim
                        << ", error=" << ErrorCode::INVALID_PARAMS;
                    final_results[i] = ToPyRet(ErrorCode::INVALID_PARAMS);
                    continue;
                }

                auto infos = BuildTpShardInfos(tensor, tp_size, split_dim,
                                               [this, &base_keys, i](int rank) {
                                                   return get_tp_key_name(
                                                       base_keys[i], rank);
                                               });
                if (!infos.has_value()) {
                    LOG_EVERY_N(ERROR, 100)
                        << "Failed to prepare TP shards in batch, index=" << i
                        << ", key=" << base_keys[i] << ", tp_size=" << tp_size
                        << ", split_dim=" << split_dim
                        << ", error=" << ErrorCode::INVALID_PARAMS;
                    final_results[i] = ToPyRet(ErrorCode::INVALID_PARAMS);
                    continue;
                }

                processed_indices.push_back(i);
                for (int rank = 0; rank < tp_size; ++rank) {
                    all_chunk_keys.push_back(
                        get_tp_key_name(base_keys[i], rank));
                    all_chunk_infos.push_back((*infos)[rank]);
                }
            }

            if (all_chunk_keys.empty()) return final_results;

            std::vector<int> chunk_results = batch_put_tensor_infos_impl(
                client, all_chunk_keys, all_chunk_infos, config_opt);
            if (chunk_results.size() != all_chunk_keys.size()) {
                LOG(ERROR) << "Batch put with TP returned "
                           << chunk_results.size() << " results, expected "
                           << all_chunk_keys.size();
                for (size_t index : processed_indices) {
                    final_results[index] = ToPyRet(ErrorCode::INTERNAL_ERROR);
                }
                return final_results;
            }

            for (size_t i = 0; i < processed_indices.size(); ++i) {
                size_t original_idx = processed_indices[i];
                bool all_ok = true;
                for (int j = 0; j < tp_size; ++j) {
                    int res = chunk_results[i * tp_size + j];
                    if (res != 0) {
                        final_results[original_idx] = res;
                        all_ok = false;
                        break;
                    }
                }
                if (all_ok) {
                    final_results[original_idx] = 0;
                }
            }

        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "Batch TP tensor put failed, keys=" << base_keys.size()
                << ", tp_size=" << tp_size << ", split_dim=" << split_dim
                << ": " << e.what();
        }

        return final_results;
    }

    int save_tensor_to_safetensor(const std::string& key,
                                  py::object file_name_obj = py::none()) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << __func__ << " requires an initialized Real client";
            return ToPyRet(ErrorCode::INVALID_PARAMS);
        }

        py::object tensor = get_tensor(key);
        if (tensor.is_none()) {
            LOG(ERROR) << "Failed to fetch tensor for key: " << key;
            return ToPyRet(ErrorCode::FILE_NOT_FOUND);
        }

        try {
            std::string resolved_file_name =
                file_name_obj.is_none() ? key
                                        : py::cast<std::string>(file_name_obj);
            auto safetensors_torch = py::module_::import_("safetensors.torch");
            py::dict payload;
            payload[py::str(key.data(), key.size())] = tensor;
            safetensors_torch.attr("save_file")(payload, resolved_file_name);
            return 0;
        } catch (const py::python_error& e) {
            LOG(ERROR) << "Failed to save safetensor, key=" << key
                       << ", error=" << ErrorCode::INVALID_PARAMS << ": "
                       << e.what();
            return ToPyRet(ErrorCode::INVALID_PARAMS);
        }
    }

    py::object load_tensor_from_safetensor(py::object key_obj,
                                           const std::string& file_name) {
        if (!is_client_initialized() || use_dummy_client_) {
            LOG(ERROR) << __func__ << " requires an initialized Real client";
            return py::none();
        }

        auto client = store_;
        try {
            auto safetensors_torch = py::module_::import_("safetensors.torch");
            auto loaded = py::cast<py::dict>(
                safetensors_torch.attr("load_file")(file_name));
            if (py::len(loaded) == 0) {
                LOG(ERROR) << "No tensors found in safetensor file: "
                           << file_name;
                return py::none();
            }

            std::string target_store_key =
                key_obj.is_none() ? file_name : py::cast<std::string>(key_obj);

            py::object selected_dict_key;
            if (!key_obj.is_none()) {
                py::str desired_key(target_store_key.data(),
                                    target_store_key.size());
                if (py::cast<bool>(loaded.attr("__contains__")(desired_key))) {
                    selected_dict_key = desired_key;
                } else {
                    py::list dict_keys(loaded.attr("keys")());
                    selected_dict_key = dict_keys[0];
                    LOG(WARNING)
                        << "Key " << target_store_key
                        << " not found in safetensor file; using first entry";
                }
            } else {
                py::list dict_keys(loaded.attr("keys")());
                selected_dict_key = dict_keys[0];
            }

            py::object tensor = loaded[selected_dict_key];
            if (store_ != client) {
                LOG(ERROR) << "Client changed while loading safetensor file: "
                           << file_name;
                return py::none();
            }
            int rc = put_tensor(target_store_key, tensor);
            if (rc != 0) {
                LOG(ERROR) << "Failed to store tensor for key "
                           << target_store_key << ", rc=" << rc;
                return py::none();
            }

            return tensor;
        } catch (const py::python_error& e) {
            LOG(ERROR) << "Failed to load safetensor, file=" << file_name
                       << ": " << e.what();
            return py::none();
        }
    }
};

class MooncakeHostMemAllocatorPyWrapper {
   public:
    // Only support ShmHelper for now
    ShmHelper* shm_helper_ = nullptr;

    MooncakeHostMemAllocatorPyWrapper() {
        shm_helper_ = ShmHelper::get_instance();
    }
    ~MooncakeHostMemAllocatorPyWrapper() { shm_helper_ = nullptr; }
};

using StoreBinding = py::class_<MooncakeStorePyWrapper>;

static void BindTypes(py::module_& m) {
    static PyType_Slot buffer_handle_slots[] = {
        {Py_bf_getbuffer,
         reinterpret_cast<void*>(
             +[](PyObject* self, Py_buffer* view, int flags) {
                 auto* buffer = py::inst_ptr<BufferHandle>(self);
                 const int status = fill_byte_buffer(self, view, buffer->ptr(),
                                                     buffer->size(), flags);
                 if (status == 0 && view->format &&
                     std::numeric_limits<char>::is_signed) {
                     static char signed_byte_format[] = "b";
                     view->format = signed_byte_format;
                 }
                 return status;
             })},
        {0, nullptr},
    };
    py::class_<BufferHandle>(m, "BufferHandle",
                             py::type_slots(buffer_handle_slots))
        .def("ptr",
             [](const BufferHandle& self) {
                 return reinterpret_cast<uintptr_t>(self.ptr());
             })
        .def("size", &BufferHandle::size)
        .def("__len__", &BufferHandle::size);

    py::class_<MooncakeHostMemAllocatorPyWrapper>(m, "MooncakeHostMemAllocator")
        .def(py::init<>())
        .def("alloc",
             [](MooncakeHostMemAllocatorPyWrapper& self, size_t size) {
                 py::gil_scoped_release release;
                 void* ptr = self.shm_helper_->allocate(size);
                 return reinterpret_cast<uintptr_t>(ptr);
             })
        .def("free",
             [](MooncakeHostMemAllocatorPyWrapper& self, uintptr_t ptr) {
                 py::gil_scoped_release release;
                 return self.shm_helper_->free(reinterpret_cast<void*>(ptr));
             });

    py::enum_<P2PClientSelectionStrategy>(m, "P2PClientSelectionStrategy")
        .value("ORDERED", P2PClientSelectionStrategy::ORDERED)
        .value("RANDOM", P2PClientSelectionStrategy::RANDOM)
        .value("CAPACITY_PRIORITY",
               P2PClientSelectionStrategy::CAPACITY_PRIORITY);

    py::class_<P2PReadRouteConfig>(m, "P2PReadRouteConfig")
        .def(py::init<>())
        .def_rw("max_candidates", &P2PReadRouteConfig::max_candidates)
        .def_rw("tag_filters", &P2PReadRouteConfig::tag_filters)
        .def_rw("priority_limit", &P2PReadRouteConfig::priority_limit);

    py::enum_<TransferDirectionMode>(m, "TransferDirectionMode")
        .value("REVERSE", TransferDirectionMode::REVERSE)
        .value("FORWARD", TransferDirectionMode::FORWARD);

    py::class_<P2PWriteRouteConfig>(m, "P2PWriteRouteConfig")
        .def(py::init<>())  // Default constructor
        .def_rw("max_candidates", &P2PWriteRouteConfig::max_candidates)
        .def_rw("strategy", &P2PWriteRouteConfig::strategy)
        .def_rw("remote_weight", &P2PWriteRouteConfig::remote_weight)
        .def_rw("local_write_waterline",
                &P2PWriteRouteConfig::local_write_waterline)
        .def_rw("top_tier_only", &P2PWriteRouteConfig::top_tier_only)
        .def_rw("early_return", &P2PWriteRouteConfig::early_return)
        .def_rw("tag_filters", &P2PWriteRouteConfig::tag_filters)
        .def_rw("priority_limit", &P2PWriteRouteConfig::priority_limit)
        .def("__str__", [](const P2PWriteRouteConfig& config) {
            std::ostringstream oss;
            oss << config;
            return oss.str();
        });
    py::class_<P2PRouteDescriptor>(m, "P2PRouteDescriptor")
        .def_ro("client_id", &P2PRouteDescriptor::client_id)
        .def_ro("segment_id", &P2PRouteDescriptor::segment_id)
        .def_ro("ip_address", &P2PRouteDescriptor::ip_address)
        .def_ro("rpc_port", &P2PRouteDescriptor::rpc_port)
        .def_ro("object_size", &P2PRouteDescriptor::object_size);
}

static void BindStoreMethods(py::module_& m, StoreBinding& store) {
    store
        .def(
            "setup_dummy",
            [](MooncakeStorePyWrapper& self, size_t mem_pool_size,
               size_t local_buffer_size, const std::string& server_address,
               uint16_t dummy_heartbeat_rpc_port) {
                auto& resource_tracker = ResourceTracker::get_instance();
                self.use_dummy_client_ = true;
                auto dummy_client = std::make_shared<DummyClient>();
                resource_tracker.register_instance(
                    std::static_pointer_cast<PyClient>(dummy_client));
                auto [ip, port] = parseHostNameWithPort(server_address);
                auto config = P2PClientConfigBuilder::build_dummy(
                    mem_pool_size, local_buffer_size, server_address,
                    "@mooncake_client_" + std::to_string(port) + ".sock",
                    dummy_heartbeat_rpc_port);
                auto ret = dummy_client->setup(config);
                self.store_ = dummy_client;
                if (ret != 0) {
                    LOG(ERROR) << "Dummy setup failed: " << ret;
                }
                return ret;
            },
            py::arg("mem_pool_size"), py::arg("local_buffer_size"),
            py::arg("server_address"), py::arg("dummy_heartbeat_rpc_port") = 0)
        .def("alloc_from_mem_pool",
             [](MooncakeStorePyWrapper& self, size_t size) {
                 if (!self.is_client_initialized()) {
                     LOG(ERROR)
                         << "alloc_from_mem_pool: client is not initialized";
                     return uint64_t{0};
                 }
                 auto client = self.store_;
                 py::gil_scoped_release release;
                 return client->alloc_from_mem_pool(size);
             })
        .def("get", &mooncake::MooncakeStorePyWrapper::get, py::arg("key"),
             py::arg("config") = py::none(),
             "Return bytes. Dummy RPC adds a payload copy. For performance, "
             "use get_into with a registered destination.")
        .def("get_batch", &mooncake::MooncakeStorePyWrapper::get_batch,
             py::arg("keys"), py::arg("config") = py::none(),
             "Return bytes in key order. Dummy RPC adds payload copies. For "
             "performance, use batch_get_into with registered destinations.")
        .def(
            "get_buffer",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               const std::optional<ReadConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "get_buffer: client is not initialized";
                    return std::shared_ptr<BufferHandle>{};
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->get_buffer(key, config);
            },
            py::arg("key"), py::arg("config") = py::none(),
            py::rv_policy::take_ownership)
        .def(
            "batch_get_buffer",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::optional<ReadConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_get_buffer: client is not initialized";
                    return std::vector<std::shared_ptr<BufferHandle>>(
                        keys.size());
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_get_buffer(keys, config);
            },
            py::arg("keys"), py::arg("config") = py::none(),
            py::rv_policy::take_ownership)
        .def(
            "remove",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               bool force) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "remove: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->remove(key, force);
            },
            py::arg("key"), py::arg("force") = false,
            "Remove a key from its known owners and the serving instance. "
            "Local-only and degraded modes remove only local replicas. "
            "P2P ignores force param.")
        .def(
            "remove_by_regex",
            [](MooncakeStorePyWrapper& self, const std::string& str,
               bool force) -> long {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "remove_by_regex: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->remove_by_regex(str, force);
            },
            py::arg("regex_pattern"), py::arg("force") = false,
            "Remove keys containing an regex match. An empty pattern matches "
            "every key. Local-only and degraded modes remove only local keys. "
            "Return the sum of distinct keys removed per instance, or a "
            "negative error code without rollback. P2P ignores force param. "
            "Avoid concurrent writes to matching keys.")
        .def(
            "remove_all",
            [](MooncakeStorePyWrapper& self, bool force) -> long {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "remove_all: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->remove_all(force);
            },
            py::arg("force") = false,
            "Remove all keys from registered storage instances and the "
            "serving instance. Local-only and degraded modes remove only "
            "local keys. Return the sum of distinct key counts per instance "
            "or a negative error code. P2P ignores force param.")
        .def(
            "remove_all_local",
            [](MooncakeStorePyWrapper& self) -> long {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "remove_all_local: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->remove_all_local();
            },
            "Remove all keys from the serving storage instance and return "
            "the distinct key count or a negative error code. This method "
            "takes no force argument.")
        .def(
            "remove_local",
            [](MooncakeStorePyWrapper& self, const std::string& key) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "remove_local: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->remove_local(key);
            },
            py::arg("key"),
            "Remove a key from all tiers of the serving storage instance. "
            "This method takes no force argument.")
        .def(
            "batch_remove",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys, bool force) {
                if (keys.empty()) return std::vector<int>{};
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_remove: client is not initialized";
                    return std::vector<int>(keys.size(),
                                            ToPyRet(ErrorCode::INVALID_PARAMS));
                }

                auto client = self.store_;
                py::gil_scoped_release release;
                std::vector<int> results;
                results.reserve(keys.size());
                for (const auto& key : keys) {
                    results.push_back(client->remove(key, force));
                }
                return results;
            },
            py::arg("keys"), py::arg("force") = false,
            "Batch remove objects by keys. Returns a list of status codes "
            "(0=success, negative=error code) for each key.")
        .def("is_exist",
             [](MooncakeStorePyWrapper& self, const std::string& key) {
                 if (!self.is_client_initialized()) {
                     LOG(ERROR) << "is_exist: client is not initialized";
                     return ToPyRet(ErrorCode::INVALID_PARAMS);
                 }
                 auto client = self.store_;
                 py::gil_scoped_release release;
                 return client->is_exist(key);
             })
        .def(
            "batch_is_exist",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_is_exist: client is not initialized";
                    return std::vector<int>(keys.size(),
                                            ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_is_exist(keys);
            },
            py::arg("keys"),
            "Check if multiple objects exist. Returns list of results: 1 if "
            "exists, 0 if not exists, -1 if error")
        .def("close",
             [](MooncakeStorePyWrapper& self) {
                 if (!self.store_) return 0;
                 auto client = std::move(self.store_);
                 py::gil_scoped_release release;
                 int rc = client->tear_down_all();
                 if (rc != 0) LOG(ERROR) << "Store close failed: " << rc;
                 client.reset();
                 return rc;
             })
        .def("get_size",
             [](MooncakeStorePyWrapper& self, const std::string& key) {
                 if (!self.is_client_initialized()) {
                     LOG(ERROR) << "get_size: client is not initialized";
                     return static_cast<int64_t>(
                         ToPyRet(ErrorCode::INVALID_PARAMS));
                 }
                 auto client = self.store_;
                 py::gil_scoped_release release;
                 return client->get_size(key);
             })
        .def(
            "get_tensor_with_tp", &MooncakeStorePyWrapper::get_tensor_with_tp,
            py::arg("key"), py::arg("tp_rank") = 0, py::arg("tp_size") = 1,
            py::arg("split_dim") = 0, py::arg("config") = py::none(),
            "Get a PyTorch tensor from the store, optionally sliced for Tensor "
            "Parallelism.\n"
            "Args:\n"
            "  key: The key of the tensor.\n"
            "  tp_rank: The current tensor parallel rank (default 0).\n"
            "  tp_size: The total tensor parallel size (default 1).\n"
            "  split_dim: The dimension to split the tensor along "
            "(default 0).\n"
            "  config: Optional read configuration; omit for defaults.")
        .def("batch_get_tensor_with_tp",
             &MooncakeStorePyWrapper::batch_get_tensor_with_tp,
             py::arg("base_keys"), py::arg("tp_rank") = 0,
             py::arg("tp_size") = 1, py::arg("config") = py::none(),
             "Get a batch of PyTorch tensor shards from the store for a given "
             "Tensor Parallel rank.")
        .def("get_tensor", &MooncakeStorePyWrapper::get_tensor, py::arg("key"),
             py::arg("config") = py::none(),
             "Get a PyTorch tensor from the store")
        // Writes emit every shard. Keep tp_rank in the Python signatures.
        .def(
            "put_tensor_with_tp",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               const py::object& tensor, int /*tp_rank*/, int tp_size,
               int split_dim) {
                return self.put_tensor_with_tp(key, tensor, tp_size, split_dim);
            },
            py::arg("key"), py::arg("tensor"), py::arg("tp_rank") = 0,
            py::arg("tp_size") = 1, py::arg("split_dim") = 0,
            "Put a PyTorch tensor into the store, split into shards for "
            "tensor parallelism.\n"
            "The tensor is chunked immediately and stored as separate keys "
            "(e.g., key_tp_0).")
        .def(
            "batch_put_tensor_with_tp",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& base_keys,
               const py::list& tensors_list, int /*tp_rank*/, int tp_size,
               int split_dim) {
                return self.batch_put_tensor_with_tp(base_keys, tensors_list,
                                                     tp_size, split_dim);
            },
            py::arg("base_keys"), py::arg("tensors_list"),
            py::arg("tp_rank") = 0, py::arg("tp_size") = 1,
            py::arg("split_dim") = 0,
            "Put a batch of PyTorch tensors into the store, splitting each "
            "into shards for tensor parallelism.")
        .def(
            "put_tensor",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               const py::object& tensor) {
                return self.put_tensor(key, tensor);
            },
            py::arg("key"), py::arg("tensor"),
            "Put a PyTorch tensor into the store")
        .def("batch_get_tensor", &MooncakeStorePyWrapper::batch_get_tensor,
             py::arg("keys"), py::arg("config") = py::none(),
             "Get a batch of PyTorch tensors from the store")
        .def(
            "batch_put_tensor",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const py::list& tensors_list) {
                return self.batch_put_tensor(keys, tensors_list);
            },
            py::arg("keys"), py::arg("tensors_list"),
            "Put a batch of PyTorch tensors into the store")
        .def("save_tensor_to_safetensor",
             &MooncakeStorePyWrapper::save_tensor_to_safetensor, py::arg("key"),
             py::arg("file_name").none() = py::none(),
             "Export a tensor stored under the given key into a safetensors "
             "file. "
             "If file_name is not provided, the key will be used as the "
             "filename.")
        .def("load_tensor_from_safetensor",
             &MooncakeStorePyWrapper::load_tensor_from_safetensor,
             py::arg("key").none() = py::none(), py::arg("file_name"),
             "Load a tensor from a safetensors file and store it back in "
             "Mooncake.\n"
             "If the 'key' parameter is not provided, the file_name is used as "
             "the store key.\n"
             "If the provided key is not found in the safetensor file, the "
             "first tensor in the file is used and a warning is logged.")
        .def("pub_tensor", &MooncakeStorePyWrapper::put_tensor, py::arg("key"),
             py::arg("tensor"), py::arg("config") = py::none(),
             "Publish a PyTorch tensor with configurable replication settings")
        .def("batch_pub_tensor", &MooncakeStorePyWrapper::batch_put_tensor,
             py::arg("keys"), py::arg("tensors_list"),
             py::arg("config") = py::none(),
             "Publish a batch of PyTorch tensors into the store with "
             "configurable replication settings")
        .def(
            "pub_tensor_with_tp",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               const py::object& tensor,
               const std::optional<WriteConfig>& config, int /*tp_rank*/,
               int tp_size, int split_dim) {
                return self.put_tensor_with_tp(key, tensor, tp_size, split_dim,
                                               config);
            },
            py::arg("key"), py::arg("tensor"), py::arg("config") = py::none(),
            py::arg("tp_rank") = 0, py::arg("tp_size") = 1,
            py::arg("split_dim") = 0,
            "Publish a PyTorch tensor into the store with configurable "
            "replication settings, split into shards for "
            "tensor parallelism.\n"
            "The tensor is chunked immediately and stored as separate keys "
            "(e.g., key_tp_0).")
        .def(
            "batch_pub_tensor_with_tp",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& base_keys,
               const py::list& tensors_list,
               const std::optional<WriteConfig>& config, int /*tp_rank*/,
               int tp_size, int split_dim) {
                return self.batch_put_tensor_with_tp(
                    base_keys, tensors_list, tp_size, split_dim, config);
            },
            py::arg("base_keys"), py::arg("tensors_list"),
            py::arg("config") = py::none(), py::arg("tp_rank") = 0,
            py::arg("tp_size") = 1, py::arg("split_dim") = 0,
            "Publish a batch of PyTorch tensors into the store with "
            "configurable replication settings, splitting each "
            "into shards for tensor parallelism.")
        .def("get_tensor_into", &MooncakeStorePyWrapper::get_tensor_into,
             py::arg("key"), py::arg("buffer_ptr"), py::arg("size"),
             py::arg("config") = py::none(),
             "Get tensor directly into a pre-allocated buffer")
        .def("batch_get_tensor_into",
             &MooncakeStorePyWrapper::batch_get_tensor_into, py::arg("keys"),
             py::arg("buffer_ptrs"), py::arg("sizes"),
             py::arg("config") = py::none(),
             "Get tensors directly into pre-allocated buffers for "
             "multiple "
             "keys")
        .def(
            "get_tensor_with_tp_into",
            &MooncakeStorePyWrapper::get_tensor_with_tp_into, py::arg("key"),
            py::arg("buffer_ptr"), py::arg("size"), py::arg("tp_rank") = 0,
            py::arg("tp_size") = 1, py::arg("split_dim") = 0,
            py::arg("config") = py::none(),
            "Get a PyTorch tensor from the store directly into a pre-allocated "
            "buffer, optionally sliced for Tensor Parallelism.\n"
            "Args:\n"
            "  key: The key of the tensor.\n"
            "  buffer_ptr: The buffer pointer pre-allocated for tensor.\n"
            "  size: The size of buffer.\n"
            "  tp_rank: The current tensor parallel rank (default 0).\n"
            "  tp_size: The total tensor parallel size (default 1).\n"
            "  split_dim: The dimension to split the tensor along"
            "(default 0).\n"
            "  config: Optional read configuration; omit for defaults.")
        .def(
            "batch_get_tensor_with_tp_into",
            &MooncakeStorePyWrapper::batch_get_tensor_with_tp_into,
            py::arg("base_keys"), py::arg("buffer_ptrs"), py::arg("sizes"),
            py::arg("tp_rank") = 0, py::arg("tp_size") = 1,
            py::arg("config") = py::none(),
            "Get a batch of PyTorch tensor shards from the store directly into "
            "pre-allocated buffers for a given Tensor Parallel rank.")
        .def(
            "register_buffer",
            [](MooncakeStorePyWrapper& self, uintptr_t buffer_ptr,
               size_t size) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "register_buffer: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                // Register memory buffer for RDMA operations
                void* buffer = reinterpret_cast<void*>(buffer_ptr);
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->register_buffer(buffer, size);
            },
            py::arg("buffer_ptr"), py::arg("size"),
            "Register a memory buffer for direct access operations")
        .def(
            "unregister_buffer",
            [](MooncakeStorePyWrapper& self, uintptr_t buffer_ptr) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR)
                        << "unregister_buffer: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                // Unregister memory buffer
                void* buffer = reinterpret_cast<void*>(buffer_ptr);
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->unregister_buffer(buffer);
            },
            py::arg("buffer_ptr"),
            "Unregister a previously registered memory "
            "buffer for direct access operations")
        .def(
            "get_into",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               uintptr_t buffer_ptr, size_t size,
               const std::optional<ReadConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "get_into: client is not initialized";
                    return static_cast<int64_t>(
                        ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                // Get data directly into user-provided buffer
                void* buffer = reinterpret_cast<void*>(buffer_ptr);
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->get_into(key, buffer, size, config);
            },
            py::arg("key"), py::arg("buffer_ptr"), py::arg("size"),
            py::arg("config") = py::none(),
            "Get object data directly into a pre-allocated buffer")
        .def(
            "batch_get_into",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::vector<uintptr_t>& buffer_ptrs,
               const std::vector<size_t>& sizes,
               const std::optional<ReadConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_get_into: client is not initialized";
                    return std::vector<int64_t>(
                        keys.size(), ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                std::vector<void*> buffers;
                buffers.reserve(buffer_ptrs.size());
                for (uintptr_t ptr : buffer_ptrs) {
                    buffers.push_back(reinterpret_cast<void*>(ptr));
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_get_into(keys, buffers, sizes, config);
            },
            py::arg("keys"), py::arg("buffer_ptrs"), py::arg("sizes"),
            py::arg("config") = py::none(),
            "Get object data directly into pre-allocated buffers for "
            "multiple "
            "keys")
        .def(
            "put_from",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               uintptr_t buffer_ptr, size_t size,
               const std::optional<WriteConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "put_from: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                // Put data directly from user-provided buffer
                void* buffer = reinterpret_cast<void*>(buffer_ptr);
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->put_from(key, buffer, size, config);
            },
            py::arg("key"), py::arg("buffer_ptr"), py::arg("size"),
            py::arg("config") = py::none(),
            "Put object data directly from a pre-allocated buffer")
        .def(
            "put_from_with_metadata",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               uintptr_t buffer_ptr, uintptr_t metadata_buffer_ptr, size_t size,
               size_t metadata_size, const std::optional<WriteConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR)
                        << "put_from_with_metadata: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                // Put data directly from user-provided buffer with
                // metadata
                void* buffer = reinterpret_cast<void*>(buffer_ptr);
                void* metadata_buffer =
                    reinterpret_cast<void*>(metadata_buffer_ptr);
                if (self.use_dummy_client_) {
                    LOG(ERROR)
                        << "put_from_with_metadata is not supported for dummy "
                           "client now";
                    return -1;
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->put_from_with_metadata(
                    key, buffer, metadata_buffer, size, metadata_size, config);
            },
            py::arg("key"), py::arg("buffer_ptr"),
            py::arg("metadata_buffer_ptr"), py::arg("size"),
            py::arg("metadata_size"), py::arg("config") = py::none(),
            "Put object data directly from a pre-allocated buffer with "
            "metadata")
        .def(
            "batch_put_from",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::vector<uintptr_t>& buffer_ptrs,
               const std::vector<size_t>& sizes,
               const std::optional<WriteConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_put_from: client is not initialized";
                    return std::vector<int>(keys.size(),
                                            ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                std::vector<void*> buffers;
                buffers.reserve(buffer_ptrs.size());
                for (uintptr_t ptr : buffer_ptrs) {
                    buffers.push_back(reinterpret_cast<void*>(ptr));
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_put_from(keys, buffers, sizes, config);
            },
            py::arg("keys"), py::arg("buffer_ptrs"), py::arg("sizes"),
            py::arg("config") = py::none(),
            "Put object data directly from pre-allocated buffers for "
            "multiple "
            "keys")
        .def(
            "put",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               py::handle buf, const std::optional<WriteConfig>& config) {
                PythonBuffer buffer(buf);
                const auto& info = buffer.view();
                const auto value = ContiguousBufferSpan(info);
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "put: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->put(key, value, config);
            },
            py::arg("key"), py::arg("value"), py::arg("config") = py::none())
        .def(
            "put_parts",
            [](MooncakeStorePyWrapper& self, const std::string& key,
               py::args parts, const std::optional<WriteConfig>& config) {
                // 1) Python buffer → span
                std::vector<PythonBuffer> infos;
                std::vector<std::span<const char>> spans;
                infos.reserve(parts.size());
                spans.reserve(parts.size());

                for (auto obj : parts) {
                    infos.emplace_back(obj);
                    const auto& info = infos.back().view();
                    if (info.ndim != 1 || info.itemsize != 1)
                        throw std::runtime_error(
                            "parts must be 1-D bytes-like");

                    spans.emplace_back(ContiguousBufferSpan(info));
                }

                // 2) Call C++ function
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "put_parts: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release unlock;
                return client->put_parts(key, spans, config);
            },
            py::arg("key"), py::arg("parts"), py::arg("config") = py::none())
        .def(
            "put_batch",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::vector<py::object>& buffers,
               const std::optional<WriteConfig>& config) {
                // Convert pybuffers to spans without copying
                std::vector<PythonBuffer> infos;
                std::vector<std::span<const char>> spans;
                infos.reserve(buffers.size());
                spans.reserve(buffers.size());

                for (const auto& buf : buffers) {
                    infos.emplace_back(buf);
                    spans.emplace_back(
                        ContiguousBufferSpan(infos.back().view()));
                }

                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "put_batch: client is not initialized";
                    return ToPyRet(ErrorCode::INVALID_PARAMS);
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->put_batch(keys, spans, config);
            },
            py::arg("keys"), py::arg("values"), py::arg("config") = py::none())
        .def(
            "get_service_state",
            [](MooncakeStorePyWrapper& self) {
                if (!self.is_client_initialized() || self.use_dummy_client_) {
                    LOG(ERROR) << "get_service_state requires an initialized "
                                  "Real client";
                    return std::string{};
                }
                auto client = std::static_pointer_cast<RealClient>(self.store_);
                return client->get_service_state();
            },
            "Return the local Real client's service state, or an empty string "
            "if unavailable. Works with HTTP disabled.")
        .def("get_hostname",
             [](MooncakeStorePyWrapper& self) {
                 if (!self.is_client_initialized()) {
                     LOG(ERROR) << "get_hostname: client is not initialized";
                     return std::string{};
                 }
                 return self.store_->get_hostname();
             })
        .def(
            "batch_put_from_multi_buffers",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::vector<std::vector<uintptr_t>>& all_buffer_ptrs,
               const std::vector<std::vector<size_t>>& all_sizes,
               const std::optional<WriteConfig>& config) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_put_from_multi_buffers: client is "
                                  "not initialized";
                    return std::vector<int>(keys.size(),
                                            ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                if (self.use_dummy_client_) {
                    LOG(ERROR)
                        << "batch_put_from_multi_buffers is not supported for "
                           "dummy client now";
                    return std::vector<int>{};
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_put_from_multi_buffers(
                    keys, CastAddrs2Ptrs(all_buffer_ptrs), all_sizes, config);
            },
            py::arg("keys"), py::arg("all_buffer_ptrs"), py::arg("all_sizes"),
            py::arg("config") = py::none(),
            "Put object data directly from multiple pre-allocated buffers for "
            "multiple "
            "keys")
        .def(
            "batch_get_into_multi_buffers",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys,
               const std::vector<std::vector<uintptr_t>>& all_buffer_ptrs,
               const std::vector<std::vector<size_t>>& all_sizes,
               bool aggregate_same_segment_task = false,
               const std::optional<ReadConfig>& config = std::nullopt) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "batch_get_into_multi_buffers: client is "
                                  "not initialized";
                    return std::vector<int>(keys.size(),
                                            ToPyRet(ErrorCode::INVALID_PARAMS));
                }
                if (self.use_dummy_client_) {
                    LOG(ERROR)
                        << "batch_get_into_multi_buffers is not supported for "
                           "dummy client now";
                    return std::vector<int>{};
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_get_into_multi_buffers(
                    keys, CastAddrs2Ptrs(all_buffer_ptrs), all_sizes,
                    aggregate_same_segment_task, config);
            },
            py::arg("keys"), py::arg("all_buffer_ptrs"), py::arg("all_sizes"),
            py::arg("aggregate_same_segment_task") = false,
            py::arg("config") = py::none(),
            "Get object data directly into multiple pre-allocated buffers for "
            "multiple "
            "keys")
        .def(
            "get_replica_desc",
            [](MooncakeStorePyWrapper& self, const std::string& key) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR) << "get_replica_desc: client is not initialized";
                    return std::vector<ObjectDescriptor>{};
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->get_replica_desc(key);
            },
            py::arg("key"))
        .def(
            "batch_get_replica_desc",
            [](MooncakeStorePyWrapper& self,
               const std::vector<std::string>& keys) {
                if (!self.is_client_initialized()) {
                    LOG(ERROR)
                        << "batch_get_replica_desc: client is not initialized";
                    return std::map<std::string,
                                    std::vector<ObjectDescriptor>>{};
                }
                auto client = self.store_;
                py::gil_scoped_release release;
                return client->batch_get_replica_desc(keys);
            },
            py::arg("keys"));

    // Expose NUMA binding as a module-level function (no self required)
    m.def(
        "bind_to_numa_node",
        [](int node) {
            if (numa_available() < 0) {
                LOG(WARNING)
                    << "NUMA is not available on this system; binding skipped";
                return;
            }

            int max_node = numa_max_node();
            if (node < 0 || node > max_node) {
                LOG(WARNING) << "Invalid NUMA node: " << node
                             << ". Valid range: 0-" << max_node;
            }

            if (numa_run_on_node(node) != 0) {
                LOG(WARNING) << "numa_run_on_node failed for node " << node;
            }

            // Prefer this NUMA node for future allocations but allow fallback
            numa_set_bind_policy(0);  // non-strict binding
            numa_set_preferred(node);
        },
        py::arg("node"),
        "Bind the current thread and memory allocation preference to the "
        "specified NUMA node");

    store
        .def(
            "setup_p2p_real_client",
            [](MooncakeStorePyWrapper& self, const std::string& local_hostname,
               const std::string& metadata_server,
               const std::string& tiered_backend_config_json =
                   P2PClientConfigBuilder::DEFAULT_TIERED_BACKEND_CONFIG_PATH,
               size_t local_buffer_size = 1024 * 1024 * 16,
               const std::string& protocol = "tcp",
               const std::string& rdma_devices = "",
               const std::string& master_server_addr = "127.0.0.1:50051",
               uint16_t client_rpc_port = 12345,
               uint32_t client_rpc_thread_num = 16,
               size_t route_cache_max_memory = 0,
               uint64_t route_cache_ttl_ms = 60 * 1000,
               const std::string& local_transfer_mode = "te",
               size_t local_io_worker_num = 32, uint16_t http_port = 9003,
               bool enable_http_server = true,
               size_t async_sender_thread_count = 4,
               size_t async_max_batch_size = 2000,
               size_t async_route_queue_size = 0,
               uint32_t p2p_key_lease_duration_ms = 5000,
               uint32_t p2p_key_lease_scan_interval_ms = 1000,
               const std::string& p2p_transfer_direction_mode = "reverse",
               const py::object& engine = py::none(),
               const std::string& runtime_config = "",
               bool enable_metric_collection = true,
               uint64_t metric_report_interval_seconds = 60,
               uint16_t heartbeat_rpc_port = 0, bool start_local_only = false,
               size_t te_async_poll_worker_num = 32,
               size_t business_coro_worker_num = 32,
               int32_t heartbeat_rpc_timeout_ms = 1000) {
                std::shared_ptr<TransferEngine> transfer_engine;
                if (!engine.is_none()) {
                    transfer_engine =
                        py::cast<std::shared_ptr<TransferEngine>>(engine);
                }

                py::gil_scoped_release release;
                auto config = P2PClientConfigBuilder::build_p2p_real_client(
                    local_hostname, metadata_server, protocol,
                    rdma_devices.empty()
                        ? std::optional<std::string>(std::nullopt)
                        : std::optional<std::string>(rdma_devices),
                    master_server_addr, tiered_backend_config_json,
                    local_buffer_size, transfer_engine, "", client_rpc_port,
                    client_rpc_thread_num, route_cache_max_memory,
                    route_cache_ttl_ms, local_transfer_mode,
                    local_io_worker_num, http_port, enable_http_server, {},
                    async_sender_thread_count, async_max_batch_size,
                    async_route_queue_size, p2p_key_lease_duration_ms,
                    p2p_key_lease_scan_interval_ms, p2p_transfer_direction_mode,
                    runtime_config, enable_metric_collection,
                    metric_report_interval_seconds, DEFAULT_CLUSTER_ID, "", 0,
                    4, 1, "", heartbeat_rpc_port, te_async_poll_worker_num,
                    start_local_only, business_coro_worker_num,
                    heartbeat_rpc_timeout_ms);

                if (!config) {
                    LOG(ERROR) << "Store setup configuration failed: "
                               << config.error();
                    return ToPyRet(config.error());
                }
                std::shared_ptr<RealClient> real_client;
                {
                    py::gil_scoped_acquire acquire;
                    real_client = self.init_real_client();
                }
                auto result = real_client->setup(*config);
                if (result != 0) {
                    LOG(ERROR) << "Store native setup failed: " << result;
                }
                return result;
            },
            py::arg("local_hostname"), py::arg("metadata_server"),
            py::arg("tiered_backend_config_json"), py::arg("local_buffer_size"),
            py::arg("protocol"), py::arg("rdma_devices"),
            py::arg("master_server_addr"), py::arg("client_rpc_port") = 12345,
            py::arg("client_rpc_thread_num") = 16,
            py::arg("route_cache_max_memory") = 0,
            py::arg("route_cache_ttl_ms") = 60 * 1000,
            py::arg("local_transfer_mode") = "te",
            py::arg("local_io_worker_num") = 32, py::arg("http_port") = 9003,
            py::arg("enable_http_server") = true,
            py::arg("async_sender_thread_count") = 4,
            py::arg("async_max_batch_size") = 2000,
            py::arg("async_route_queue_size") = 0,
            py::arg("p2p_key_lease_duration_ms") = 5000,
            py::arg("p2p_key_lease_scan_interval_ms") = 1000,
            py::arg("p2p_transfer_direction_mode") = "reverse",
            py::arg("engine").none() = py::none(),
            py::arg("runtime_config") = "",
            py::arg("enable_metric_collection") = true,
            py::arg("metric_report_interval_seconds") = 60,
            py::arg("heartbeat_rpc_port") = 0,
            py::arg("start_local_only") = false,
            py::arg("te_async_poll_worker_num") = 32,
            py::arg("business_coro_worker_num") = 32,
            py::arg("heartbeat_rpc_timeout_ms") = 1000,
            "Setup the store in P2P architecture. start_local_only skips "
            "Master "
            "connection and heartbeat until an explicit POST /register.")
        .def(
            "setup_p2p_real_client",
            [](MooncakeStorePyWrapper& self, const py::dict& config_dict) {
                auto real_client = self.init_real_client();
                ConfigDict config;
                for (auto item : config_dict) {
                    auto key = py::cast<std::string>(py::str(item.first));
                    auto value = py::cast<std::string>(py::str(item.second));
                    config[std::move(key)] = std::move(value);
                }

                py::gil_scoped_release release;
                auto p2p_config =
                    P2PClientConfigBuilder::build_p2p_real_client(config);
                if (!p2p_config) {
                    LOG(ERROR) << "P2P setup configuration failed: "
                               << p2p_config.error();
                    return ToPyRet(p2p_config.error());
                }
                auto result = real_client->setup(*p2p_config);
                if (result != 0) {
                    LOG(ERROR) << "Store native setup failed: " << result;
                }
                return result;
            },
            py::arg("config"),
            "Setup the store in P2P mode with a configuration dictionary.\n"
            "Supported keys:\n"
            "  start_local_only: Start without joining Master; join later via "
            "POST /register (default false).\n"
            "  local_hostname (required): Local hostname.\n"
            "  metadata_server (required): Metadata server address.\n"
            "  protocol: Transfer protocol (default 'tcp').\n"
            "  rdma_devices: RDMA device list.\n"
            "  master_server_addr: Master server address (default "
            "'127.0.0.1:50051').\n"
            "  local_buffer_size: Local buffer size (default 16MB).\n"
            "  tiered_backend_config: DataManager JSON config path or "
            "content.\n"
            "  client_rpc_port: P2P RPC port (default 12345).\n"
            "  rpc_thread_num: P2P RPC thread count (default 2).\n"
            "  route_cache_max_memory_bytes: Route cache max memory in bytes "
            "(default 0, disabled).\n"
            "  route_cache_ttl_ms: Route cache TTL in ms.\n"
            "  local_transfer_mode: Local transfer mode, 'te' or 'memcpy' "
            "(default 'te').\n"
            "  local_io_worker_num: Local I/O worker count "
            "for TE and memcpy (default 32, 0 defers until Wait).\n"
            "  te_async_poll_worker_num: TE batch poll worker count "
            "(default 32; 0 = sync TE wait).\n"
            "  business_coro_worker_num: Business coroutine worker count "
            "(default 32; 0 = hardware_concurrency, minimum 1; independent of "
            "TE polling).\n"
            "  async_sender_thread_count: Async route sender thread count "
            "(default 4).\n"
            "  async_max_batch_size: Async route max batch size (default "
            "2000).\n"
            "  async_route_queue_size: Async route queue size (default 0).\n"
            "  ipc_socket_path: IPC socket path.\n"
            "  http_port: Native client HTTP port (default 9003).\n"
            "  enable_http_server: Enable native client HTTP (default true).\n"
            "  p2p_key_lease_duration_ms: Key lease duration (default 5000; "
            "0 uses the built-in default).\n"
            "  p2p_key_lease_scan_interval_ms: Lease scan interval (default "
            "1000; 0 uses the built-in default).\n"
            "  p2p_transfer_direction_mode: 'reverse' or 'forward' "
            "(default 'reverse').\n"
            "  runtime_config: JSON text or path; empty uses "
            "MC_RUNTIME_CONFIG.\n"
            "  enable_metric_collection: Collect client metrics (default "
            "true).\n"
            "  metric_report_interval_seconds: Report interval (default 60; "
            "0 disables periodic reporting).\n"
            "  redis_cluster_id: Cluster ID for redis:// and etcd:// master "
            "discovery. Must match the master's --cluster_id.\n"
            "  redis_username / redis_password: Redis authentication.\n"
            "  redis_db_index: Redis database index (default 0).\n"
            "  redis_master_view_ttl_sec: Master view TTL (default 4).\n"
            "  redis_heartbeat_interval_sec: Redis heartbeat interval "
            "(default 1).\n"
            "  heartbeat_rpc_port: Dedicated heartbeat RPC port on the master "
            "(0 uses the main RPC port, default 0).\n"
            "  heartbeat_rpc_timeout_ms: Client heartbeat connection/request "
            "timeout in milliseconds (positive, default 1000).");
}

NB_MODULE(_store_p2p, m) {
    BindTypes(m);

    StoreBinding store(m, "MooncakeDistributedStore");
    store.def(py::init<>());

    BindStoreMethods(m, store);
}

}  // namespace mooncake
