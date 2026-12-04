// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#include "ssd_read_pipeline.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <numeric>
#include <tuple>
#include <utility>

namespace mooncake::ssd_offload {
namespace {

constexpr uint64_t kMaxFileOffset = std::numeric_limits<int64_t>::max();

bool ValidShape(size_t slot_bytes, size_t alignment) {
    return alignment != 0 && (alignment & (alignment - 1)) == 0 &&
           slot_bytes != 0 && slot_bytes % alignment == 0 &&
           slot_bytes <= kMaxFileOffset;
}

bool Add(uint64_t& total, uint64_t amount) {
    if (amount > std::numeric_limits<uint64_t>::max() - total) return false;
    total += amount;
    return true;
}

size_t RequiredBufferEnd(const ReadChunk& chunk) {
    if (chunk.fragments.empty()) {
        return chunk.payload_offset + chunk.payload_bytes;
    }
    const auto& last = chunk.fragments.back();
    return last.buffer_offset + static_cast<size_t>(last.destination.length);
}

bool DisjointDestinations(std::vector<DestinationSlice>& destinations) {
    std::sort(destinations.begin(), destinations.end(),
              [](const auto& left, const auto& right) {
                  return std::tie(left.destination_index, left.offset) <
                         std::tie(right.destination_index, right.offset);
              });
    for (size_t i = 1; i < destinations.size(); ++i) {
        const auto& previous = destinations[i - 1];
        const auto& current = destinations[i];
        if (previous.destination_index == current.destination_index &&
            current.offset < previous.offset + previous.length)
            return false;
    }
    return true;
}

}  // namespace

PlanResult BuildReadPlan(const ObjectRead& object, PlanOptions options) {
    auto fail = [](Error error) { return PlanResult{error, {}}; };
    if (!ValidShape(options.slot_bytes, options.alignment) ||
        options.max_chunks == 0 || options.max_fragments == 0)
        return fail(Error::kInvalidArgument);

    std::vector<DestinationSlice> destinations;
    uint64_t range_bytes = 0;
    for (const auto& destination : object.destinations) {
        if (destination.length == 0) continue;
        if (destination.length > UINT64_MAX - destination.offset)
            return fail(Error::kOverflow);
        if (destinations.size() == options.max_fragments)
            return fail(Error::kPlanLimit);
        if (!Add(range_bytes, destination.length))
            return fail(Error::kOverflow);
        destinations.push_back(destination);
    }
    if (!DisjointDestinations(destinations))
        return fail(Error::kInvalidArgument);
    if (object.source_offset > object.object_bytes ||
        range_bytes > object.object_bytes - object.source_offset)
        return fail(Error::kInvalidArgument);

    ReadPlan plan;
    plan.slot_bytes = options.slot_bytes;
    plan.alignment = options.alignment;
    plan.payload_bytes = range_bytes;
    if (range_bytes == 0) return {Error::kOk, std::move(plan)};

    if (object.value_file_offset > kMaxFileOffset ||
        object.source_offset > kMaxFileOffset - object.value_file_offset)
        return fail(Error::kOverflow);
    uint64_t position = object.value_file_offset + object.source_offset;
    if (range_bytes > kMaxFileOffset - position) return fail(Error::kOverflow);

    size_t fragment_count = 0;
    uint64_t remaining = range_bytes;
    uint64_t source_offset = object.source_offset;
    size_t destination_cursor = 0;
    uint64_t destination_consumed = 0;
    while (remaining != 0) {
        if (plan.chunks.size() == options.max_chunks)
            return fail(Error::kPlanLimit);
        const uint64_t file_offset =
            position & ~(static_cast<uint64_t>(options.alignment) - 1);
        const size_t head = static_cast<size_t>(position - file_offset);
        const size_t payload = static_cast<size_t>(
            std::min<uint64_t>(remaining, options.slot_bytes - head));
        const size_t used = head + payload;
        const size_t read_bytes =
            (used / options.alignment + (used % options.alignment != 0)) *
            options.alignment;
        if (read_bytes > kMaxFileOffset - file_offset ||
            !Add(plan.io_bytes, read_bytes))
            return fail(Error::kOverflow);
        ReadChunk chunk{source_offset, file_offset, read_bytes,
                        head,          payload,     {}};
        size_t fragment_remaining = payload;
        size_t buffer_offset = head;
        while (fragment_remaining != 0) {
            const auto& destination = object.destinations[destination_cursor];
            const uint64_t available =
                destination.length - destination_consumed;
            if (available == 0) {
                ++destination_cursor;
                destination_consumed = 0;
                continue;
            }
            const auto length = static_cast<size_t>(
                std::min<uint64_t>(fragment_remaining, available));
            auto fragment_destination = destination;
            fragment_destination.offset += destination_consumed;
            fragment_destination.length = length;
            if (fragment_count == options.max_fragments)
                return fail(Error::kPlanLimit);
            ++fragment_count;
            chunk.fragments.push_back({buffer_offset, fragment_destination});
            buffer_offset += length;
            fragment_remaining -= length;
            destination_consumed += length;
        }
        plan.chunks.push_back(std::move(chunk));
        remaining -= payload;
        position += payload;
        source_offset += payload;
    }
    return {Error::kOk, std::move(plan)};
}

Error CoalesceReadPlan(ReadPlan& plan, std::vector<size_t>& chunk_sources,
                       uint64_t max_gap_bytes) {
    if (!ValidShape(plan.slot_bytes, plan.alignment) ||
        plan.chunks.size() != chunk_sources.size()) {
        return Error::kInvalidArgument;
    }
    if (plan.chunks.size() <= 1) return Error::kOk;

    std::vector<size_t> order(plan.chunks.size());
    std::iota(order.begin(), order.end(), 0);
    std::stable_sort(order.begin(), order.end(), [&](size_t a, size_t b) {
        if (chunk_sources[a] != chunk_sources[b]) {
            return chunk_sources[a] < chunk_sources[b];
        }
        return plan.chunks[a].file_offset < plan.chunks[b].file_offset;
    });

    std::vector<ReadChunk> merged_chunks;
    std::vector<size_t> merged_sources;
    merged_chunks.reserve(plan.chunks.size());
    merged_sources.reserve(chunk_sources.size());

    uint64_t new_io_bytes = 0;
    size_t cur_source = chunk_sources[order[0]];
    ReadChunk cur_chunk = std::move(plan.chunks[order[0]]);

    for (size_t idx = 1; idx < order.size(); ++idx) {
        const size_t next_source = chunk_sources[order[idx]];
        ReadChunk& next_chunk = plan.chunks[order[idx]];
        if (cur_chunk.read_bytes > kMaxFileOffset - cur_chunk.file_offset ||
            next_chunk.read_bytes > kMaxFileOffset - next_chunk.file_offset) {
            return Error::kOverflow;
        }
        const uint64_t cur_end = cur_chunk.file_offset + cur_chunk.read_bytes;
        const uint64_t next_end =
            next_chunk.file_offset + next_chunk.read_bytes;
        const bool can_coalesce =
            next_source == cur_source && next_chunk.file_offset >= cur_end &&
            (next_chunk.file_offset - cur_end) <= max_gap_bytes &&
            (next_end - cur_chunk.file_offset) <= plan.slot_bytes &&
            next_chunk.payload_bytes <=
                std::numeric_limits<size_t>::max() - cur_chunk.payload_bytes;
        if (can_coalesce) {
            const size_t delta = static_cast<size_t>(next_chunk.file_offset -
                                                     cur_chunk.file_offset);
            cur_chunk.read_bytes =
                static_cast<size_t>(next_end - cur_chunk.file_offset);
            cur_chunk.payload_bytes += next_chunk.payload_bytes;
            cur_chunk.fragments.reserve(cur_chunk.fragments.size() +
                                        next_chunk.fragments.size());
            for (auto& fragment : next_chunk.fragments) {
                fragment.buffer_offset += delta;
                cur_chunk.fragments.push_back(fragment);
            }
            continue;
        }
        if (!Add(new_io_bytes, cur_chunk.read_bytes)) return Error::kOverflow;
        merged_chunks.push_back(std::move(cur_chunk));
        merged_sources.push_back(cur_source);
        cur_source = next_source;
        cur_chunk = std::move(next_chunk);
    }

    if (!Add(new_io_bytes, cur_chunk.read_bytes)) return Error::kOverflow;
    merged_chunks.push_back(std::move(cur_chunk));
    merged_sources.push_back(cur_source);

    plan.chunks = std::move(merged_chunks);
    chunk_sources = std::move(merged_sources);
    plan.io_bytes = new_io_bytes;
    return Error::kOk;
}

ReadPipeline::ReadPipeline(ReadPlan plan, std::vector<SlotBuffer> buffers,
                           PipelineDriver& driver)
    : plan_(std::move(plan)), driver_(driver) {
    for (const auto buffer : buffers) slots_.push_back({buffer});
}

Error ReadPipeline::Validate() const {
    if (!ValidShape(plan_.slot_bytes, plan_.alignment))
        return Error::kInvalidArgument;
    uint64_t payload_bytes = 0, io_bytes = 0;
    for (const auto& chunk : plan_.chunks) {
        if (chunk.read_bytes == 0 || chunk.read_bytes > plan_.slot_bytes ||
            chunk.read_bytes % plan_.alignment != 0 ||
            chunk.file_offset % plan_.alignment != 0 ||
            chunk.file_offset > kMaxFileOffset ||
            chunk.read_bytes > kMaxFileOffset - chunk.file_offset ||
            chunk.payload_bytes == 0 || chunk.fragments.empty() ||
            chunk.payload_offset > chunk.read_bytes ||
            chunk.payload_bytes > chunk.read_bytes - chunk.payload_offset)
            return Error::kInvalidArgument;
        size_t cursor = chunk.payload_offset;
        size_t fragment_payload_sum = 0;
        for (size_t i = 0; i < chunk.fragments.size(); ++i) {
            const auto& fragment = chunk.fragments[i];
            const auto& destination = fragment.destination;
            const bool valid_offset =
                i == 0 ? (fragment.buffer_offset == chunk.payload_offset)
                       : (fragment.buffer_offset >= cursor);
            if (!valid_offset || fragment.buffer_offset > chunk.read_bytes ||
                destination.length == 0 ||
                destination.length > UINT64_MAX - destination.offset ||
                destination.length >
                    chunk.read_bytes - fragment.buffer_offset ||
                destination.length > chunk.payload_bytes - fragment_payload_sum)
                return Error::kInvalidArgument;
            const size_t len = static_cast<size_t>(destination.length);
            cursor = fragment.buffer_offset + len;
            fragment_payload_sum += len;
        }
        if (fragment_payload_sum != chunk.payload_bytes ||
            !Add(payload_bytes, chunk.payload_bytes) ||
            !Add(io_bytes, chunk.read_bytes))
            return Error::kInvalidArgument;
    }
    if (payload_bytes != plan_.payload_bytes || io_bytes != plan_.io_bytes)
        return Error::kInvalidArgument;
    if (plan_.chunks.empty()) return Error::kOk;
    if (slots_.empty()) return Error::kInvalidArgument;
    for (size_t i = 0; i < slots_.size(); ++i) {
        const auto& buffer = slots_[i].buffer;
        const auto base = reinterpret_cast<uintptr_t>(buffer.data);
        if (!buffer.data || buffer.capacity < plan_.slot_bytes ||
            base % plan_.alignment != 0 ||
            plan_.slot_bytes > std::numeric_limits<uintptr_t>::max() - base)
            return Error::kInvalidArgument;
        for (size_t j = 0; j < i; ++j) {
            const auto other =
                reinterpret_cast<uintptr_t>(slots_[j].buffer.data);
            if (base < other + plan_.slot_bytes &&
                other < base + plan_.slot_bytes)
                return Error::kInvalidArgument;
        }
    }
    return Error::kOk;
}

Error ReadPipeline::Start() {
    if (state_ != PipelineState::kReady) return Error::kInvalidState;
    const auto validation = Validate();
    if (validation != Error::kOk) {
        Abort(validation);
        return validation;
    }
    state_ = PipelineState::kRunning;
    Pump();
    return error_;
}

SlotToken ReadPipeline::Token(size_t slot_index) const {
    const auto& slot = slots_[slot_index];
    return {slot_index, slot.generation, slot.chunk_index};
}

bool ReadPipeline::Matches(const SlotToken& token, SlotStage stage) const {
    if (token.slot_index >= slots_.size()) return false;
    const auto& slot = slots_[token.slot_index];
    return slot.stage == stage && slot.generation == token.generation &&
           slot.chunk_index == token.chunk_index;
}

void ReadPipeline::Pump() {
    for (size_t i = 0; i < slots_.size() && state_ == PipelineState::kRunning &&
                       next_chunk_ < plan_.chunks.size();
         ++i) {
        auto& slot = slots_[i];
        if (slot.stage != SlotStage::kFree) continue;
        if (slot.generation == UINT64_MAX) {
            Abort(Error::kOverflow);
            break;
        }
        ++slot.generation;
        slot.chunk_index = next_chunk_++;
        slot.stage = SlotStage::kReading;
        ++inflight_;
        if (!driver_.SubmitRead(Token(i), plan_.chunks[slot.chunk_index],
                                slot.buffer)) {
            Release(i);
            Abort(Error::kIoError);
        }
    }
    UpdateTerminal();
}

void ReadPipeline::Abort(Error error) {
    if (error_ != Error::kOk) return;
    error_ = error;
    state_ = PipelineState::kDraining;
    UpdateTerminal();
}

void ReadPipeline::Release(size_t slot_index) {
    slots_[slot_index].stage = SlotStage::kFree;
    --inflight_;
}

void ReadPipeline::UpdateTerminal() {
    if (inflight_ != 0) return;
    if (error_ != Error::kOk) {
        state_ = PipelineState::kFailed;
    } else if (state_ == PipelineState::kRunning &&
               completed_chunks_ == plan_.chunks.size()) {
        state_ = PipelineState::kSucceeded;
    }
}

Error ReadPipeline::ReadDrained(const SlotToken& token, size_t bytes_read,
                                Error result) {
    if (!Matches(token, SlotStage::kReading)) return Error::kStaleEvent;
    auto& slot = slots_[token.slot_index];
    const auto& chunk = plan_.chunks[slot.chunk_index];
    if (state_ == PipelineState::kDraining) {
        Release(token.slot_index);
    } else if (result != Error::kOk || bytes_read < RequiredBufferEnd(chunk) ||
               bytes_read > chunk.read_bytes) {
        Release(token.slot_index);
        Abort(Error::kIoError);
    } else {
        slot.stage = SlotStage::kWriting;
        if (!driver_.SubmitWrite(token, chunk, slot.buffer)) {
            Release(token.slot_index);
            Abort(Error::kTransferError);
        }
    }
    Pump();
    return Error::kOk;
}

Error ReadPipeline::WriteDrained(const SlotToken& token, Error result) {
    if (!Matches(token, SlotStage::kWriting)) return Error::kStaleEvent;
    if (result == Error::kOk) {
        ++completed_chunks_;
    }
    Release(token.slot_index);
    if (result != Error::kOk) Abort(Error::kTransferError);
    Pump();
    return Error::kOk;
}

}  // namespace mooncake::ssd_offload
