#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {
class PyClient;

enum class ReadKeyMapping { PER_ROW, PER_ROW_COMPONENT };

struct ReadLayoutComponent {
    const size_t destination_base;
    const size_t destination_stride;
    const size_t byte_count;
    const size_t source_offset;

    static tl::expected<ReadLayoutComponent, ErrorCode> Create(size_t base,
                                                               size_t stride,
                                                               size_t bytes,
                                                               size_t offset);

   private:
    ReadLayoutComponent(size_t base, size_t stride, size_t bytes, size_t offset)
        : destination_base(base),
          destination_stride(stride),
          byte_count(bytes),
          source_offset(offset) {}
};

// Addresses do not own memory. The caller owns registration, session lifetime,
// nonoverlapping destinations, and synchronization with consumers/client close.
class ReadLayoutDescriptor {
   public:
    static tl::expected<ReadLayoutDescriptor, ErrorCode> Create(
        std::vector<std::string> keys, std::vector<size_t> rows,
        ReadKeyMapping mapping, std::vector<ReadLayoutComponent> components);

    const std::vector<std::string>& keys() const { return keys_; }
    const std::vector<size_t>& rows() const { return rows_; }
    ReadKeyMapping key_mapping() const { return key_mapping_; }
    const std::vector<ReadLayoutComponent>& components() const {
        return components_;
    }

   private:
    ReadLayoutDescriptor(std::vector<std::string> keys,
                         std::vector<size_t> rows, ReadKeyMapping mapping,
                         std::vector<ReadLayoutComponent> components);

    std::vector<std::string> keys_;
    std::vector<size_t> rows_;
    const ReadKeyMapping key_mapping_;
    std::vector<ReadLayoutComponent> components_;
};

// Synchronous adapter to the existing range path. Returns per-layout, per-key
// byte counts or negative error codes, preserving empty/skipped layouts.
// Failure may partially modify destinations; completion follows the backend.
tl::expected<std::vector<std::vector<int>>, ErrorCode> ReadIntoLayouts(
    PyClient& client,
    const std::vector<std::shared_ptr<const ReadLayoutDescriptor>>& layouts);
}  // namespace mooncake
