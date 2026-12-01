#pragma once

#include <glog/logging.h>
#include <nanobind/nanobind.h>
#include <nanobind/stl/string.h>

#include <cstddef>
#include <cstdint>
#include <exception>
#include <iterator>
#include <string>

#include "p2p_tensor_utils.h"

namespace py = nanobind;

namespace mooncake {

// TODO(v6 S1-06C): Use the versioned metadata helpers for tensor validation
// and extraction when P2P switches to the Store tensor format.
struct PyTensorInfo {
    uintptr_t data_ptr;
    size_t tensor_size;
    TensorMetadata metadata;
    py::object owner;

    // Check validity
    bool valid() const {
        // Basic size check
        if (tensor_size == 0 || data_ptr == 0) {
            return false;
        }

        // Validate metadata
        // Check dtype is within valid range (0 to TensorDtype::NR_DTYPES,
        // excluding UNKNOWN=-1)
        if (metadata.dtype < 0 ||
            metadata.dtype >= static_cast<int32_t>(TensorDtype::NR_DTYPES)) {
            return false;
        }

        // Check ndim is within valid range (0 to shape array size)
        const int kMaxDims = std::size(metadata.shape);
        if (metadata.ndim < 0 || metadata.ndim > kMaxDims) {
            return false;
        }

        // Validate shape array
        // For valid dimensions (0 to ndim-1), shape should be >= 0
        for (int i = 0; i < metadata.ndim; ++i) {
            if (metadata.shape[i] <= 0) {
                return false;  // Invalid dimension size
            }
        }

        // For padding dimensions (ndim to kMaxDims-1), shape should be -1
        // (placeholder)
        for (int i = metadata.ndim; i < kMaxDims; ++i) {
            if (metadata.shape[i] != -1) {
                return false;  // Padding dimensions should be -1
            }
        }

        return true;
    }
};

inline PyTensorInfo extract_tensor_info(const py::object& tensor,
                                        const std::string& key_name = "") {
    PyTensorInfo info = {0, 0, {}, py::none()};
    if (py::cast<std::string>(tensor.attr("__class__").attr("__name__"))
            .find("Tensor") == std::string::npos) {
        LOG(ERROR) << "Input " << (key_name.empty() ? "" : "for " + key_name)
                   << " is not a PyTorch tensor";
        return info;
    }

    try {
        info.owner = tensor;
        info.data_ptr = py::cast<uintptr_t>(tensor.attr("data_ptr")());
        size_t numel = py::cast<size_t>(tensor.attr("numel")());
        size_t element_size = py::cast<size_t>(tensor.attr("element_size")());
        info.tensor_size = numel * element_size;

        py::object shape_obj = tensor.attr("shape");

        TensorDtype dtype_enum = get_tensor_dtype(tensor.attr("dtype"));
        if (dtype_enum == TensorDtype::UNKNOWN) {
            LOG(ERROR) << "Unsupported tensor dtype"
                       << (key_name.empty() ? "" : " for " + key_name);
            return {0, 0, {}, py::none()};
        }

        py::tuple shape_tuple = py::cast<py::tuple>(shape_obj);
        int32_t ndim = static_cast<int32_t>(shape_tuple.size());

        if (ndim > 4) {
            LOG(ERROR) << "Tensor has more than 4 dimensions: " << ndim;
            return {0, 0, {}, py::none()};
        }

        info.metadata.dtype = static_cast<int32_t>(dtype_enum);
        info.metadata.ndim = ndim;

        for (int i = 0; i < 4; i++) {
            info.metadata.shape[i] =
                (i < ndim) ? py::cast<int64_t>(shape_tuple[i]) : -1;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "Error extracting tensor info: " << e.what();
        return {0, 0, {}, py::none()};
    }

    return info;
}

}  // namespace mooncake
