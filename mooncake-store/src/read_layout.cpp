#include "read_layout.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "pyclient.h"

namespace mooncake {
namespace {
bool AddOverflows(size_t a, size_t b) {
    return b > std::numeric_limits<size_t>::max() - a;
}
}  // namespace

tl::expected<ReadLayoutComponent, ErrorCode> ReadLayoutComponent::Create(
    size_t base, size_t stride, size_t bytes, size_t offset) {
    if (AddOverflows(base, bytes) || AddOverflows(offset, bytes)) {
        return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
    }
    return ReadLayoutComponent(base, stride, bytes, offset);
}

ReadLayoutDescriptor::ReadLayoutDescriptor(
    std::vector<std::string> keys, std::vector<size_t> rows,
    ReadKeyMapping mapping, std::vector<ReadLayoutComponent> components)
    : keys_(std::move(keys)),
      rows_(std::move(rows)),
      key_mapping_(mapping),
      components_(std::move(components)) {}

tl::expected<ReadLayoutDescriptor, ErrorCode> ReadLayoutDescriptor::Create(
    std::vector<std::string> keys, std::vector<size_t> rows,
    ReadKeyMapping mapping, std::vector<ReadLayoutComponent> components) {
    if (mapping != ReadKeyMapping::PER_ROW &&
        mapping != ReadKeyMapping::PER_ROW_COMPONENT) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!components.empty()) {
        const bool per_row = mapping == ReadKeyMapping::PER_ROW;
        const size_t width = per_row ? 1 : components.size();
        if (rows.size() > std::numeric_limits<size_t>::max() / width) {
            return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
        }
        if (keys.size() != rows.size() * width) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        constexpr auto max_bytes =
            static_cast<size_t>(std::numeric_limits<int>::max());
        size_t row_bytes = 0;
        const auto [first, last] =
            std::minmax_element(rows.begin(), rows.end());
        for (const auto& component : components) {
            // The session range API reports an int byte count per key.
            if (component.byte_count > max_bytes - row_bytes) {
                return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
            }
            if (per_row) row_bytes += component.byte_count;
            if (rows.empty()) continue;

            // A nonnegative stride makes the extrema sufficient to validate
            // every selected address, even for a zero-byte component.
            if (component.destination_base == 0 &&
                (*first == 0 || component.destination_stride == 0)) {
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            const size_t available = std::numeric_limits<size_t>::max() -
                                     component.destination_base -
                                     component.byte_count;
            if (component.destination_stride != 0 &&
                *last > available / component.destination_stride) {
                return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
            }
        }
    }
    return ReadLayoutDescriptor(std::move(keys), std::move(rows), mapping,
                                std::move(components));
}

tl::expected<std::vector<std::vector<int>>, ErrorCode> ReadIntoLayouts(
    PyClient& client,
    const std::vector<std::shared_ptr<const ReadLayoutDescriptor>>& layouts) {
    size_t count = 0;
    for (const auto& layout : layouts) {
        if (!layout) return tl::unexpected(ErrorCode::INVALID_PARAMS);
        if (!layout->components().empty()) {
            if (AddOverflows(count, layout->keys().size())) {
                return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
            }
            count += layout->keys().size();
        }
    }
    std::vector<std::vector<int>> layout_results(layouts.size());
    if (!count) return layout_results;

    const bool single_layout = layouts.size() == 1;
    std::vector<std::string> merged_keys;
    std::vector<std::vector<void*>> addresses;
    std::vector<std::vector<size_t>> sizes, offsets;
    if (!single_layout) merged_keys.reserve(count);
    addresses.reserve(count);
    sizes.reserve(count);
    offsets.reserve(count);
    for (const auto& layout : layouts) {
        const auto& components = layout->components();
        if (components.empty()) continue;
        if (!single_layout) {
            merged_keys.insert(merged_keys.end(), layout->keys().begin(),
                               layout->keys().end());
        }
        const bool per_row = layout->key_mapping() == ReadKeyMapping::PER_ROW;
        for (size_t row : layout->rows()) {
            if (per_row) {
                addresses.emplace_back();
                sizes.emplace_back();
                offsets.emplace_back();
                addresses.back().reserve(components.size());
                sizes.back().reserve(components.size());
                offsets.back().reserve(components.size());
            }
            for (const auto& component : components) {
                auto* address =
                    reinterpret_cast<void*>(component.destination_base +
                                            row * component.destination_stride);
                if (per_row) {
                    addresses.back().push_back(address);
                    sizes.back().push_back(component.byte_count);
                    offsets.back().push_back(component.source_offset);
                } else {
                    addresses.push_back({address});
                    sizes.push_back({component.byte_count});
                    offsets.push_back({component.source_offset});
                }
            }
        }
    }
    // Preserve duplicate keys and explicit zero-byte entries. The backend must
    // still check sessions, leases, and source bounds for these entries.
    const auto& keys = single_layout ? layouts.front()->keys() : merged_keys;
    auto results = client.batch_get_into_multi_buffer_ranges(keys, addresses,
                                                             sizes, offsets);
    if (results.size() != count) {
        LOG(ERROR) << "Read layout result count mismatch: expected=" << count
                   << ", got=" << results.size();
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (single_layout) {
        layout_results.front() = std::move(results);
        return layout_results;
    }
    size_t position = 0;
    for (size_t i = 0; i < layouts.size(); ++i) {
        const auto& layout = *layouts[i];
        if (layout.components().empty()) continue;
        const size_t end = position + layout.keys().size();
        layout_results[i].assign(results.begin() + position,
                                 results.begin() + end);
        position = end;
    }
    return layout_results;
}
}  // namespace mooncake
