#include "read_layout.h"
#include "dummy_client.h"

#include <gtest/gtest.h>
#include <climits>
#include <limits>

namespace mooncake {
namespace {
using Results = std::vector<std::vector<int>>;
using Buffers = std::vector<std::vector<void*>>;
using Ranges = std::vector<std::vector<size_t>>;

// Record the expanded request. The TCP tests check the actual data transfer.
struct LayoutBackend : DummyClient {
    int calls = 0;
    std::vector<std::string> keys;
    Buffers buffers;
    Ranges sizes, offsets;
    std::vector<int> reply;

    std::vector<int> batch_get_into_multi_buffer_ranges(
        const std::vector<std::string>& request_keys,
        const Buffers& destinations, const Ranges& lengths,
        const Ranges& source_offsets) override {
        ++calls;
        keys = request_keys;
        buffers = destinations;
        sizes = lengths;
        offsets = source_offsets;
        return reply;
    }
};

class ReadLayout : public ::testing::Test {
   protected:
    LayoutBackend backend;
    unsigned char dst[64] = {};
    const size_t base = reinterpret_cast<size_t>(dst);

    ReadLayoutComponent Component(size_t address, size_t bytes = 8,
                                  size_t offset = 0) {
        return ReadLayoutComponent::Create(address, 8, bytes, offset).value();
    }

    std::shared_ptr<const ReadLayoutDescriptor> Layout(
        std::vector<std::string> keys, std::vector<size_t> rows,
        std::vector<ReadLayoutComponent> components,
        ReadKeyMapping mapping = ReadKeyMapping::PER_ROW) {
        return std::make_shared<const ReadLayoutDescriptor>(
            ReadLayoutDescriptor::Create(std::move(keys), std::move(rows),
                                         mapping, std::move(components))
                .value());
    }
};

TEST_F(ReadLayout, ReorderedDuplicateKeysAndComponents) {
    auto layout = Layout({"a", "a"}, {7, 2},
                         {Component(base, 4), Component(base + 4, 4, 4)});
    backend.reply = {8, 8};
    EXPECT_EQ(ReadIntoLayouts(backend, {layout}), (Results{{8, 8}}));
    EXPECT_EQ(backend.keys, layout->keys());
    EXPECT_EQ(backend.buffers,
              (Buffers{{dst + 56, dst + 60}, {dst + 16, dst + 20}}));
    EXPECT_EQ(backend.sizes, (Ranges{{4, 4}, {4, 4}}));
    EXPECT_EQ(backend.offsets, (Ranges{{0, 4}, {0, 4}}));
}

TEST_F(ReadLayout, SeparateKeysAndMultipleLayouts) {
    auto layout = Layout({"a", "b", "c", "d"}, {1, 0},
                         {Component(base, 4), Component(base + 4, 4, 1)},
                         ReadKeyMapping::PER_ROW_COMPONENT);
    auto other = Layout({"a"}, {3}, {Component(base)});
    backend.reply = {4, 4, 4, 4, 8};
    EXPECT_EQ(ReadIntoLayouts(backend, {layout, other}),
              (Results{{4, 4, 4, 4}, {8}}));
    EXPECT_EQ(backend.calls, 1);
    EXPECT_EQ(backend.keys,
              (std::vector<std::string>{"a", "b", "c", "d", "a"}));
    EXPECT_EQ(backend.buffers,
              (Buffers{{dst + 8}, {dst + 12}, {dst}, {dst + 4}, {dst + 24}}));
    EXPECT_EQ(backend.sizes, (Ranges{{4}, {4}, {4}, {4}, {8}}));
    EXPECT_EQ(backend.offsets, (Ranges{{0}, {1}, {0}, {1}, {0}}));
}

TEST_F(ReadLayout, EmptyAndZeroByteEntries) {
    auto empty = Layout({"unused"}, {}, {});
    EXPECT_EQ(ReadIntoLayouts(backend, {}), Results{});
    EXPECT_EQ(ReadIntoLayouts(backend, {empty}), Results{{}});
    EXPECT_EQ(backend.calls, 0);
    auto zero = Layout({"a"}, {0}, {Component(base, 0)});
    auto no_rows = Layout({}, {}, zero->components());
    backend.reply = {0};
    EXPECT_EQ(ReadIntoLayouts(backend, {empty, zero, no_rows, empty}),
              (Results{{}, {0}, {}, {}}));
    EXPECT_EQ(backend.calls, 1);
    EXPECT_EQ(backend.keys, zero->keys());
    EXPECT_EQ(backend.sizes, Ranges{{0}});
}

TEST_F(ReadLayout, InvalidArgumentsBeforeAnyRead) {
    const auto invalid = tl::unexpected(ErrorCode::INVALID_PARAMS);
    const auto overflow = tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
    EXPECT_EQ(ReadIntoLayouts(backend, {nullptr}), invalid);
    const auto null = ReadLayoutComponent::Create(0, 0, 0, 0).value();
    for (auto mapping :
         {ReadKeyMapping::PER_ROW, ReadKeyMapping::PER_ROW_COMPONENT}) {
        EXPECT_EQ(ReadLayoutDescriptor::Create({"a"}, {0}, mapping, {null}),
                  invalid);
    }
    const auto per_row = ReadKeyMapping::PER_ROW;
    const auto max = std::numeric_limits<size_t>::max();
    EXPECT_EQ(ReadLayoutDescriptor::Create({"a"}, {0}, per_row, {Component(0)}),
              invalid);
    EXPECT_EQ(
        ReadLayoutDescriptor::Create({"a"}, {0, 1}, per_row, {Component(base)}),
        invalid);
    EXPECT_EQ(ReadLayoutComponent::Create(64, 8, 8, max), overflow);
    EXPECT_EQ(
        ReadLayoutDescriptor::Create({"a"}, {max}, per_row, {Component(base)}),
        overflow);
    EXPECT_EQ(ReadLayoutDescriptor::Create(
                  {"a"}, {0}, per_row,
                  {Component(base, INT_MAX), Component(base, 1)}),
              overflow);
    EXPECT_EQ(backend.calls, 0);
}

TEST_F(ReadLayout, ShortReadsAndFailuresAreReturned) {
    auto layout = Layout({"a"}, {0}, {Component(base)});
    backend.reply = {7};
    EXPECT_EQ(ReadIntoLayouts(backend, {layout}), Results{{7}});
    auto other = Layout({"b"}, {1}, layout->components(),
                        ReadKeyMapping::PER_ROW_COMPONENT);
    const int error = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    backend.reply = {error, 8};
    EXPECT_EQ(ReadIntoLayouts(backend, {layout, other}),
              (Results{{error}, {8}}));
    EXPECT_EQ(backend.keys, (std::vector<std::string>{"a", "b"}));
}

TEST_F(ReadLayout, ResultCountMismatchReturnsError) {
    auto layout = Layout({"a"}, {0}, {Component(base)});
    for (const auto& reply : Results{{}, {8, 0}}) {
        backend.reply = reply;
        EXPECT_EQ(ReadIntoLayouts(backend, {layout}),
                  tl::unexpected(ErrorCode::INTERNAL_ERROR));
    }
}
}  // namespace
}  // namespace mooncake
