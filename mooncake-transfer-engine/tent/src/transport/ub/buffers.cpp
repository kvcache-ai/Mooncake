// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "tent/transport/ub/buffers.h"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <limits>
#include <mutex>

#include <unistd.h>
#include <unordered_set>

#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake::tent::ub {
namespace {

using json = nlohmann::json;

bool checkedEnd(uint64_t base, uint64_t length, uint64_t& end) {
    if (length > std::numeric_limits<uint64_t>::max() - base) return false;
    end = base + length;
    return true;
}

uint64_t generationSeed() {
    const auto wall = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    const auto steady = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
    const uint64_t seed =
        (wall ^ (steady << 17) ^ (steady >> 11)) & 0x7fffffffffffffffULL;
    return seed == 0 ? 1 : seed;
}

// Like Classic UB, inspect kernel page size only when a split is needed.
// Check each seam's mapping, not just the mapping at the buffer base.
std::vector<HugePageMapping> hugeMappings(uint64_t base, uint64_t end) {
    const auto base_page_size = sysconf(_SC_PAGESIZE);
    std::vector<HugePageMapping> mappings;
    std::ifstream smaps("/proc/self/smaps");
    std::string line;
    unsigned long long start = 0, finish = 0, kb = 0;
    while (std::getline(smaps, line)) {
        unsigned long long next_start = 0, next_finish = 0;
        if (std::sscanf(line.c_str(), "%llx-%llx", &next_start, &next_finish) ==
            2) {
            if (next_start >= end) break;
            start = next_start;
            finish = next_finish;
        } else if (finish > base &&
                   std::sscanf(line.c_str(), "KernelPageSize: %llu kB", &kb) ==
                       1 &&
                   base_page_size > 0 &&
                   kb * 1024 > static_cast<uint64_t>(base_page_size)) {
            mappings.push_back({start, finish, kb * 1024});
        }
    }
    return mappings;
}

bool validChunkLayout(const UbBufferMetadata& metadata) {
    uint64_t end = 0;
    if (!metadata.generation || !metadata.length || metadata.chunks.empty() ||
        !checkedEnd(metadata.base, metadata.length, end))
        return false;
    uint64_t offset = 0;
    for (const auto& chunk : metadata.chunks) {
        if (chunk.offset != offset || !chunk.length ||
            chunk.length > metadata.length - offset)
            return false;
        offset += chunk.length;
    }
    return offset == metadata.length;
}

Status encodeSegments(const std::vector<UbBufferSegmentMetadata>& descriptors,
                      json& segments) {
    if (descriptors.empty()) {
        return Status::InvalidArgument("Missing UB segment metadata" LOC_MARK);
    }
    segments = json::array();
    std::unordered_set<Topology::NicID> topology_ids;
    for (const auto& segment : descriptors) {
        if (segment.topology_id < 0 || segment.device_name.empty() ||
            segment.eid.empty() || segment.descriptor.hex.empty() ||
            segment.descriptor.urma_abi_size == 0 ||
            !topology_ids.insert(segment.topology_id).second) {
            return Status::InvalidArgument(
                "Incomplete UB segment metadata" LOC_MARK);
        }
        segments.push_back(
            {{"topology_id", segment.topology_id},
             {"device_name", segment.device_name},
             {"eid", segment.eid},
             {"eid_index", segment.eid_index},
             {"descriptor",
              {{"schema_version", segment.descriptor.schema_version},
               {"urma_api_version", segment.descriptor.urma_api_version},
               {"urma_abi_size", segment.descriptor.urma_abi_size},
               {"hex", segment.descriptor.hex}}}});
    }
    return Status::OK();
}

Status decodeSegments(const json& items,
                      std::vector<UbBufferSegmentMetadata>& segments) {
    if (!items.is_array() || items.empty()) {
        return Status::InvalidMetadataType(
            "Missing UB segment metadata" LOC_MARK);
    }
    std::unordered_set<Topology::NicID> topology_ids;
    for (const auto& item : items) {
        UbBufferSegmentMetadata segment;
        segment.topology_id = item.at("topology_id").get<int>();
        segment.device_name = item.at("device_name").get<std::string>();
        segment.eid = item.at("eid").get<std::string>();
        segment.eid_index = item.at("eid_index").get<int>();
        const auto& descriptor = item.at("descriptor");
        segment.descriptor.schema_version =
            descriptor.at("schema_version").get<uint32_t>();
        segment.descriptor.urma_api_version =
            descriptor.at("urma_api_version").get<uint32_t>();
        segment.descriptor.urma_abi_size =
            descriptor.at("urma_abi_size").get<uint32_t>();
        segment.descriptor.hex = descriptor.at("hex").get<std::string>();
        if (segment.topology_id < 0 || segment.device_name.empty() ||
            segment.eid.empty() || segment.descriptor.hex.empty() ||
            segment.descriptor.schema_version !=
                SegmentDescriptor::kSchemaVersion ||
            segment.descriptor.urma_abi_size == 0 ||
            !topology_ids.insert(segment.topology_id).second) {
            return Status::InvalidMetadataType(
                "Invalid UB segment descriptor envelope" LOC_MARK);
        }
        segments.push_back(std::move(segment));
    }
    return Status::OK();
}

}  // namespace

Status planBufferChunks(uint64_t base, uint64_t length,
                        uint64_t max_segment_size,
                        const std::vector<HugePageMapping>& huge_mappings,
                        std::vector<PlannedChunk>& chunks) {
    chunks.clear();
    uint64_t end = 0;
    if (length == 0 || max_segment_size == 0 ||
        !checkedEnd(base, length, end)) {
        return Status::InvalidArgument(
            "Invalid UB buffer chunk planning range" LOC_MARK);
    }
    auto mapping = huge_mappings.begin();
    for (uint64_t cursor = base; cursor < end;) {
        uint64_t seam = cursor + std::min(max_segment_size, end - cursor);
        if (seam < end) {
            while (mapping != huge_mappings.end() && mapping->end <= seam)
                ++mapping;
            if (mapping != huge_mappings.end() && mapping->base < seam &&
                mapping->page_size > 0) {
                seam -= (seam - mapping->base) % mapping->page_size;
                if (seam <= cursor) {
                    return Status::InvalidArgument(
                        "MC_MAX_SEG_SIZE cannot form a HugeTLB-aligned UB "
                        "chunk" LOC_MARK);
                }
            }
        }
        chunks.push_back({cursor, seam - cursor});
        cursor = seam;
    }
    return Status::OK();
}

const UbBufferChunkMetadata* UbBufferMetadata::findChunk(uint64_t address,
                                                         size_t size) const {
    if (address < base) return nullptr;
    const uint64_t offset = address - base;
    auto it = std::upper_bound(
        chunks.begin(), chunks.end(), offset,
        [](uint64_t value, const auto& chunk) { return value < chunk.offset; });
    if (it == chunks.begin()) return nullptr;
    --it;
    const auto within = offset - it->offset;
    return within < it->length && size <= it->length - within ? &*it : nullptr;
}

Status encodeBufferMetadata(const UbBufferMetadata& metadata,
                            std::string& encoded) {
    if (!validChunkLayout(metadata)) {
        return Status::InvalidArgument(
            "Invalid UB buffer chunk layout" LOC_MARK);
    }
    const bool chunked = metadata.chunks.size() > 1;
    json value{
        {"schema_version", chunked ? UbBufferMetadata::kChunkedSchemaVersion
                                   : UbBufferMetadata::kSchemaVersion},
        {"generation", metadata.generation},
        {"base", metadata.base},
        {"length", metadata.length},
        {"location", metadata.location},
        {"permission", static_cast<int>(metadata.permission)}};
    if (!chunked) {
        CHECK_STATUS(encodeSegments(metadata.chunks.front().segments,
                                    value["segments"]));
    } else {
        auto& chunks = value["chunks"] = json::array();
        for (const auto& chunk : metadata.chunks) {
            json segments;
            CHECK_STATUS(encodeSegments(chunk.segments, segments));
            chunks.push_back({{"offset", chunk.offset},
                              {"length", chunk.length},
                              {"segments", std::move(segments)}});
        }
    }
    encoded = value.dump();
    return Status::OK();
}

Status decodeBufferMetadata(std::string_view encoded,
                            UbBufferMetadata& metadata) {
    try {
        const auto value = json::parse(encoded);
        const auto& version = value.at("schema_version");
        const bool chunked = version == UbBufferMetadata::kChunkedSchemaVersion;
        if (!version.is_number_unsigned() ||
            (!chunked && version != UbBufferMetadata::kSchemaVersion)) {
            return Status::InvalidMetadataType(
                "Unsupported UB buffer metadata version" LOC_MARK);
        }
        UbBufferMetadata parsed;
        if (!value.at("generation").is_number_unsigned() ||
            !value.at("base").is_number_unsigned() ||
            !value.at("length").is_number_unsigned()) {
            return Status::InvalidMetadataType(
                "Invalid UB buffer range or generation" LOC_MARK);
        }
        parsed.generation = value.at("generation").get<uint64_t>();
        parsed.base = value.at("base").get<uint64_t>();
        parsed.length = value.at("length").get<uint64_t>();
        parsed.location = value.value("location", "");
        const int permission = value.at("permission").get<int>();
        if (permission < static_cast<int>(kLocalReadWrite) ||
            permission > static_cast<int>(kGlobalReadWrite)) {
            return Status::InvalidMetadataType(
                "Invalid UB buffer permission" LOC_MARK);
        }
        parsed.permission = static_cast<Permission>(permission);
        if (!chunked) {
            UbBufferChunkMetadata chunk{0, parsed.length, {}};
            CHECK_STATUS(decodeSegments(value.at("segments"), chunk.segments));
            parsed.chunks.push_back(std::move(chunk));
        } else {
            const auto& chunks = value.at("chunks");
            if (!chunks.is_array() || chunks.size() < 2) {
                return Status::InvalidMetadataType(
                    "Missing UB chunks" LOC_MARK);
            }
            for (const auto& item : chunks) {
                const auto& offset = item.at("offset");
                const auto& length = item.at("length");
                if (!offset.is_number_unsigned() ||
                    !length.is_number_unsigned()) {
                    return Status::InvalidMetadataType(
                        "Invalid UB chunk boundary" LOC_MARK);
                }
                UbBufferChunkMetadata chunk{
                    offset.get<uint64_t>(), length.get<uint64_t>(), {}};
                CHECK_STATUS(
                    decodeSegments(item.at("segments"), chunk.segments));
                parsed.chunks.push_back(std::move(chunk));
            }
        }
        if (!validChunkLayout(parsed)) {
            return Status::InvalidMetadataType(
                "Invalid UB buffer chunk layout" LOC_MARK);
        }
        metadata = std::move(parsed);
        return Status::OK();
    } catch (const std::exception& error) {
        return Status::MalformedJson(std::string("Malformed UB metadata: ") +
                                     error.what() + LOC_MARK);
    }
}

Status decodeBufferMetadata(const BufferDesc& desc,
                            UbBufferMetadata& metadata) {
    auto attr = desc.transport_attrs.find(TransportType::UB);
    if (attr == desc.transport_attrs.end()) {
        return Status::NeedsRefreshCache(
            "Remote buffer has no UB metadata" LOC_MARK);
    }
    CHECK_STATUS(decodeBufferMetadata(attr->second, metadata));
    if (metadata.base != desc.addr || metadata.length != desc.length) {
        return Status::NeedsRefreshCache(
            "Remote UB metadata does not match BufferDesc" LOC_MARK);
    }
    return Status::OK();
}

UbBufferManager::UbBufferManager(std::shared_ptr<UrmaAdapter> adapter,
                                 std::vector<UbContextPtr> contexts,
                                 uint64_t max_segment_size)
    : adapter_(std::move(adapter)),
      contexts_(std::move(contexts)),
      max_segment_size_(max_segment_size ? max_segment_size
                                         : kDefaultMaxSegmentSize) {
    next_generation_.store(generationSeed(), std::memory_order_relaxed);
    for (const auto& context : contexts_) {
        if (context) context_by_topology_id_[context->topologyId()] = context;
    }
}

UbBufferManager::~UbBufferManager() { (void)clear(); }

bool UbBufferManager::AddressRange::contains(uint64_t address,
                                             size_t size) const {
    uint64_t this_end = 0;
    uint64_t query_end = 0;
    return checkedEnd(base, length, this_end) &&
           checkedEnd(address, static_cast<uint64_t>(size), query_end) &&
           address >= base && query_end <= this_end;
}

size_t UbBufferManager::ImportKeyHash::operator()(
    const ImportKey& key) const noexcept {
    size_t seed = std::hash<int>{}(key.local_topology_id);
    auto combine = [&seed](size_t value) {
        seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2);
    };
    combine(std::hash<SegmentID>{}(key.remote_segment_id));
    combine(std::hash<int>{}(key.remote_topology_id));
    combine(std::hash<uint64_t>{}(key.buffer_base));
    combine(std::hash<uint64_t>{}(key.generation));
    combine(std::hash<uint64_t>{}(key.chunk_offset));
    return seed;
}

uint32_t UbBufferManager::segmentAccess(Permission permission) {
    switch (permission) {
        case kGlobalReadOnly:
            return SEGMENT_ACCESS_READ;
        case kLocalReadWrite:
            return SEGMENT_ACCESS_LOCAL_ONLY;
        case kGlobalReadWrite:
        default:
            return SEGMENT_ACCESS_READ | SEGMENT_ACCESS_WRITE;
    }
}

bool UbBufferManager::permissionAllows(Permission permission,
                                       Request::OpCode opcode) {
    if (permission == kLocalReadWrite) return false;
    return opcode == Request::READ || permission == kGlobalReadWrite;
}

UbContextPtr UbBufferManager::findContext(Topology::NicID topology_id) const {
    auto it = context_by_topology_id_.find(topology_id);
    return it == context_by_topology_id_.end() ? nullptr : it->second;
}

Status UbBufferManager::addBufferInternal(BufferDesc& desc,
                                          const MemoryOptions& options) {
    if (desc.length == 0 || contexts_.empty()) {
        return Status::InvalidArgument(
            "Cannot register an empty UB buffer or without contexts" LOC_MARK);
    }
    AddressRange range{desc.addr, desc.length};
    uint64_t end = 0;
    if (!checkedEnd(range.base, range.length, end)) {
        return Status::InvalidArgument("UB buffer address overflow" LOC_MARK);
    }

    LocalRecord record;
    record.generation =
        next_generation_.fetch_add(1, std::memory_order_relaxed);
    if (record.generation == 0) {
        record.generation =
            next_generation_.fetch_add(1, std::memory_order_relaxed);
    }

    UbBufferMetadata metadata;
    metadata.generation = record.generation;
    metadata.base = desc.addr;
    metadata.length = desc.length;
    metadata.location = desc.location;
    metadata.permission = options.perm;

    const auto huge_mappings = range.length > max_segment_size_
                                   ? hugeMappings(range.base, end)
                                   : std::vector<HugePageMapping>{};
    std::vector<PlannedChunk> planned;
    CHECK_STATUS(planBufferChunks(range.base, range.length, max_segment_size_,
                                  huge_mappings, planned));
    record.chunks.reserve(planned.size());
    metadata.chunks.reserve(planned.size());
    for (const auto& chunk : planned) {
        record.chunks.push_back({{chunk.base, chunk.length}, {}});
        metadata.chunks.push_back({chunk.base - range.base, chunk.length, {}});
    }

    auto rollback = [&](Status status) {
        (void)unregisterRecord(record);
        retainPendingRecord(record);
        return status;
    };
    SegmentOptions segment_options;
    segment_options.access = segmentAccess(options.perm);
    for (size_t i = 0; i < record.chunks.size(); ++i) {
        auto& chunk = record.chunks[i];
        for (const auto& context : contexts_) {
            if (!context || !context->active()) continue;
            auto& segment = chunk.segments[context->topologyId()];
            auto status = adapter_->registerLocalSegment(
                context->handle(), chunk.range.base, chunk.range.length,
                segment_options, segment);
            if (!status.ok()) return rollback(status);
            if (!segment) {
                return rollback(Status::InternalError(
                    "URMA adapter returned no registered segment" LOC_MARK));
            }
            metadata.chunks[i].segments.push_back(UbBufferSegmentMetadata{
                context->topologyId(), context->deviceInfo().native_device_name,
                context->deviceInfo().eid,
                static_cast<int>(context->deviceInfo().eid_index),
                segment->descriptor()});
        }
        if (chunk.segments.empty()) {
            return rollback(Status::DeviceNotFound(
                "No active UB context accepted the buffer" LOC_MARK));
        }
    }

    std::string encoded;
    auto status = encodeBufferMetadata(metadata, encoded);
    if (!status.ok()) return rollback(status);

    {
        std::unique_lock<std::shared_mutex> lock(local_mutex_);
        auto next = local_buffers_.lower_bound(range);
        if ((next != local_buffers_.end() && next->first.base < end) ||
            (next != local_buffers_.begin() &&
             std::prev(next)->first.base + std::prev(next)->first.length >
                 range.base)) {
            lock.unlock();
            return rollback(Status::InvalidArgument(
                "Overlapping UB buffer registration" LOC_MARK));
        }
        local_buffers_.emplace(range, std::move(record));
    }
    desc.transport_attrs[TransportType::UB] = std::move(encoded);
    if (std::find(desc.transports.begin(), desc.transports.end(),
                  TransportType::UB) == desc.transports.end()) {
        desc.transports.push_back(TransportType::UB);
    }
    return Status::OK();
}

Status UbBufferManager::addBuffer(BufferDesc& desc,
                                  const MemoryOptions& options) {
    return addBufferInternal(desc, options);
}

Status UbBufferManager::addBuffers(std::vector<BufferDesc>& descs,
                                   const MemoryOptions& options) {
    std::vector<BufferDesc*> added;
    added.reserve(descs.size());
    for (auto& desc : descs) {
        auto status = addBufferInternal(desc, options);
        if (!status.ok()) {
            for (auto it = added.rbegin(); it != added.rend(); ++it) {
                (void)removeBuffer(**it);
            }
            return status;
        }
        added.push_back(&desc);
    }
    return Status::OK();
}

Status UbBufferManager::unregisterSegment(LocalSegmentPtr& segment) {
    auto status = adapter_->unregisterLocalSegment(segment);
    if (status.ok() && segment) {
        return Status::InternalError(
            "URMA adapter retained a local segment after successful "
            "unregister" LOC_MARK);
    }
    return status;
}

Status UbBufferManager::unregisterRecord(LocalRecord& record) {
    Status first_error = Status::OK();
    record.retiring = true;
    for (auto& chunk : record.chunks) {
        for (auto it = chunk.segments.begin(); it != chunk.segments.end();) {
            auto& segment = it->second;
            if (segment) {
                auto status = unregisterSegment(segment);
                if (!status.ok() && first_error.ok()) first_error = status;
            }
            if (segment) {
                ++it;
            } else {
                it = chunk.segments.erase(it);
            }
        }
    }
    std::erase_if(record.chunks,
                  [](const auto& chunk) { return chunk.segments.empty(); });
    return first_error;
}

void UbBufferManager::retainPendingRecord(LocalRecord& record) {
    if (record.chunks.empty()) return;
    std::unique_lock<std::shared_mutex> lock(local_mutex_);
    for (auto& chunk : record.chunks) {
        for (auto& [_, segment] : chunk.segments) {
            pending_local_segments_.push_back(std::move(segment));
        }
    }
    record.chunks.clear();
}

Status UbBufferManager::removeBuffer(BufferDesc& desc) {
    Status status = Status::OK();
    bool removed = false;
    {
        std::unique_lock<std::shared_mutex> lock(local_mutex_);
        auto it = local_buffers_.find(AddressRange{desc.addr, desc.length});
        if (it != local_buffers_.end()) {
            status = unregisterRecord(it->second);
            if (status.ok() && it->second.chunks.empty()) {
                local_buffers_.erase(it);
                removed = true;
            }
        } else {
            // Idempotent retry after a previously successful removal.
            removed = true;
        }
    }
    if (!status.ok()) return status;
    if (!removed) {
        return Status::InternalError(
            "UB local record still owns segments after unregister" LOC_MARK);
    }
    desc.transport_attrs.erase(TransportType::UB);
    desc.transports.erase(std::remove(desc.transports.begin(),
                                      desc.transports.end(), TransportType::UB),
                          desc.transports.end());
    return Status::OK();
}

Status UbBufferManager::clear() {
    Status first_error = Status::OK();
    {
        std::unique_lock<std::shared_mutex> lock(local_mutex_);
        for (auto it = local_buffers_.begin(); it != local_buffers_.end();) {
            auto status = unregisterRecord(it->second);
            if (!status.ok() && first_error.ok()) first_error = status;
            if (status.ok() && it->second.chunks.empty()) {
                it = local_buffers_.erase(it);
            } else {
                ++it;
            }
        }
        for (auto it = pending_local_segments_.begin();
             it != pending_local_segments_.end();) {
            auto status = unregisterSegment(*it);
            if (!status.ok() && first_error.ok()) first_error = status;
            if (*it) {
                ++it;
            } else {
                it = pending_local_segments_.erase(it);
            }
        }
    }

    {
        std::unique_lock<std::shared_mutex> lock(import_mutex_);
        for (auto it = imports_.begin(); it != imports_.end();) {
            auto status = adapter_->unimportRemoteSegment(it->second);
            if (!status.ok()) {
                if (first_error.ok()) first_error = status;
                ++it;
            } else if (it->second) {
                if (first_error.ok()) {
                    first_error = Status::InternalError(
                        "URMA adapter retained a remote segment after "
                        "successful unimport" LOC_MARK);
                }
                ++it;
            } else {
                it = imports_.erase(it);
            }
        }
        for (auto it = pending_remote_segments_.begin();
             it != pending_remote_segments_.end();) {
            auto status = adapter_->unimportRemoteSegment(*it);
            if (!status.ok()) {
                if (first_error.ok()) first_error = status;
                ++it;
            } else if (*it) {
                if (first_error.ok()) {
                    first_error = Status::InternalError(
                        "URMA adapter retained a pending remote segment after "
                        "successful unimport" LOC_MARK);
                }
                ++it;
            } else {
                it = pending_remote_segments_.erase(it);
            }
        }
    }
    return first_error;
}

const UbBufferManager::LocalRecord* UbBufferManager::findLocalRecord(
    uint64_t address, size_t length) const {
    auto it = local_buffers_.upper_bound(
        AddressRange{address, std::numeric_limits<uint64_t>::max()});
    if (it == local_buffers_.begin()) return nullptr;
    --it;
    return length != 0 && !it->second.retiring &&
                   it->first.contains(address, length)
               ? &it->second
               : nullptr;
}

Status UbBufferManager::localChunkEnds(uint64_t address, size_t length,
                                       std::vector<uint64_t>& ends) const {
    ends.clear();
    std::shared_lock<std::shared_mutex> lock(local_mutex_);
    const auto* record = findLocalRecord(address, length);
    if (!record) {
        return Status::AddressNotRegistered(
            "Local UB range is not within one registered buffer" LOC_MARK);
    }
    for (const auto& chunk : record->chunks) {
        const auto end = chunk.range.base + chunk.range.length;
        if (end <= address) continue;
        ends.push_back(end);
        if (end >= address + length) break;
    }
    return Status::OK();
}

Status UbBufferManager::findLocal(uint64_t address, size_t length,
                                  Topology::NicID local_topology_id,
                                  LocalSegmentRef& result) const {
    std::shared_lock<std::shared_mutex> lock(local_mutex_);
    const auto* record = findLocalRecord(address, length);
    if (!record) {
        return Status::AddressNotRegistered(
            "Local UB range is not within one registered buffer" LOC_MARK);
    }
    auto it = std::upper_bound(record->chunks.begin(), record->chunks.end(),
                               address, [](uint64_t value, const auto& chunk) {
                                   return value < chunk.range.base;
                               });
    const auto& chunk = *std::prev(it);
    if (!chunk.range.contains(address, length)) {
        return Status::AddressNotRegistered(
            "Local UB range crosses a chunk boundary" LOC_MARK);
    }
    auto segment = chunk.segments.find(local_topology_id);
    if (segment == chunk.segments.end()) {
        return Status::AddressNotRegistered(
            "Local UB chunk is not registered on selected device" LOC_MARK);
    }
    result = LocalSegmentRef{findContext(local_topology_id), segment->second,
                             record->generation, chunk.range.base,
                             chunk.range.length};
    return Status::OK();
}

Status UbBufferManager::importRemote(SegmentID remote_segment_id,
                                     Topology::NicID local_topology_id,
                                     Topology::NicID remote_topology_id,
                                     const BufferDesc& remote_buffer,
                                     Request::OpCode opcode, uint64_t address,
                                     size_t length,
                                     ImportedSegmentRef& result) {
    UbBufferMetadata metadata;
    CHECK_STATUS(decodeBufferMetadata(remote_buffer, metadata));
    return importRemote(remote_segment_id, local_topology_id,
                        remote_topology_id, metadata, opcode, address, length,
                        result);
}

Status UbBufferManager::importRemote(SegmentID remote_segment_id,
                                     Topology::NicID local_topology_id,
                                     Topology::NicID remote_topology_id,
                                     const UbBufferMetadata& metadata,
                                     Request::OpCode opcode, uint64_t address,
                                     size_t length,
                                     ImportedSegmentRef& result) {
    const auto* chunk = metadata.findChunk(address, length);
    if (!chunk) {
        return Status::InvalidArgument(
            "Remote UB slice is not within one registered chunk" LOC_MARK);
    }
    if (!permissionAllows(metadata.permission, opcode)) {
        return Status::InvalidArgument(
            "Remote UB buffer permission rejects the operation" LOC_MARK);
    }

    auto descriptor = std::find_if(
        chunk->segments.begin(), chunk->segments.end(),
        [remote_topology_id](const UbBufferSegmentMetadata& segment) {
            return segment.topology_id == remote_topology_id;
        });
    if (descriptor == chunk->segments.end()) {
        return Status::NeedsRefreshCache(
            "Remote UB buffer lacks selected device descriptor" LOC_MARK);
    }
    auto context = findContext(local_topology_id);
    if (!context || !context->active()) {
        return Status::DeviceNotFound(
            "Selected local UB context is unavailable" LOC_MARK);
    }

    ImportKey key{local_topology_id, remote_segment_id,   remote_topology_id,
                  metadata.base,     metadata.generation, chunk->offset};
    RemoteSegmentPtr imported;
    {
        // Serialize the provider import with the second cache lookup. This
        // avoids creating a duplicate handle that has no cache key capable of
        // retaining it when an immediate rollback fails.
        std::unique_lock<std::shared_mutex> lock(import_mutex_);
        auto current = imports_.find(key);
        if (current == imports_.end()) {
            SegmentOptions options;
            options.access = segmentAccess(metadata.permission);
            auto import_status = adapter_->importRemoteSegment(
                context->handle(), descriptor->descriptor, options, imported);
            if (!import_status.ok()) {
                if (imported) {
                    (void)adapter_->unimportRemoteSegment(imported);
                    if (imported) {
                        pending_remote_segments_.push_back(std::move(imported));
                    }
                }
                return import_status;
            }
            if (!imported) {
                return Status::InternalError(
                    "URMA adapter returned no remote segment after successful "
                    "import" LOC_MARK);
            }
            current = imports_.emplace(key, imported).first;
        } else {
            imported = current->second;
        }

        for (auto iter = imports_.begin(); iter != imports_.end();) {
            const auto& candidate = iter->first;
            const bool stale =
                candidate.local_topology_id == local_topology_id &&
                candidate.remote_segment_id == remote_segment_id &&
                candidate.remote_topology_id == remote_topology_id &&
                candidate.buffer_base == metadata.base &&
                candidate.generation != metadata.generation;
            if (!stale) {
                ++iter;
                continue;
            }
            auto status = adapter_->unimportRemoteSegment(iter->second);
            if (!status.ok()) {
                // The old generation may still be retained by an in-flight
                // WR. Keep it cached for a later import/clear retry, but do
                // not fail the current request after its new generation was
                // imported successfully.
                ++iter;
            } else if (iter->second) {
                // Treat an adapter that reports success without releasing the
                // handle conservatively: retain ownership and retry later.
                ++iter;
            } else {
                iter = imports_.erase(iter);
            }
        }
    }
    result = ImportedSegmentRef{context,
                                imported,
                                metadata.generation,
                                metadata.base + chunk->offset,
                                chunk->length,
                                remote_topology_id};
    return Status::OK();
}

size_t UbBufferManager::localBufferCount() const {
    std::shared_lock<std::shared_mutex> lock(local_mutex_);
    return local_buffers_.size();
}

size_t UbBufferManager::importedSegmentCount() const {
    std::shared_lock<std::shared_mutex> lock(import_mutex_);
    return imports_.size();
}

}  // namespace mooncake::tent::ub
