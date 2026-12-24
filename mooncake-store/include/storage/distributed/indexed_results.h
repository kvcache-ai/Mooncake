#pragma once

#include <cstddef>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

template <typename T>
void SetIndexedErrors(const std::vector<size_t>& indexes,
                      std::vector<tl::expected<T, ErrorCode>>& results,
                      ErrorCode error) {
    for (size_t index : indexes) {
        results[index] = tl::make_unexpected(error);
    }
}

template <typename T, typename U, typename Convert>
void ScatterIndexedResults(const std::vector<size_t>& indexes,
                           std::vector<U> values,
                           std::vector<tl::expected<T, ErrorCode>>& results,
                           Convert&& convert) {
    if (values.size() != indexes.size()) {
        SetIndexedErrors(indexes, results, ErrorCode::INTERNAL_ERROR);
        return;
    }
    for (size_t i = 0; i < values.size(); ++i) {
        results[indexes[i]] = convert(std::move(values[i]), i);
    }
}

template <typename T>
void ScatterIndexedResults(const std::vector<size_t>& indexes,
                           std::vector<tl::expected<T, ErrorCode>> values,
                           std::vector<tl::expected<T, ErrorCode>>& results) {
    ScatterIndexedResults(
        indexes, std::move(values), results,
        [](tl::expected<T, ErrorCode> result, size_t) { return result; });
}

}  // namespace mooncake
