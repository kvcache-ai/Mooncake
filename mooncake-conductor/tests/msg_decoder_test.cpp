// Tests for the current vLLM, SGLang and Mooncake publisher map protocols.

#include <gtest/gtest.h>
#include <msgpack.hpp>

#include <array>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

#include "conductor/zmq/msg_decoder.h"
#include "conductor/kvevent/object_key_parser.h"
#include "test_fixtures.h"

namespace {

using mooncake::conductor::kvevent::MemcacheKeyParseStatus;
using mooncake::conductor::kvevent::ParsedSglangObjectKey;
using mooncake::conductor::kvevent::ParseMemcacheObjectKey;
using mooncake::conductor::kvevent::ParseSglangObjectKey;
using mooncake::conductor::kvevent::ParseVllmObjectKey;
using mooncake::conductor::kvevent::ValidateMemcacheSeqHash;
using mooncake::conductor::test::LoadJsonFixture;
using mooncake::conductor::zmq::DecodeMemcacheEventBatch;
using mooncake::conductor::zmq::DecodeMooncakeEventBatch;
using mooncake::conductor::zmq::DecodeSglangEventBatch;
using mooncake::conductor::zmq::DecodeVllmEventBatch;
using mooncake::conductor::zmq::MemcacheClearedEvent;
using mooncake::conductor::zmq::MemcacheRemovedEvent;
using mooncake::conductor::zmq::MemcacheStoredEvent;
using mooncake::conductor::zmq::MooncakeClearedEvent;
using mooncake::conductor::zmq::MooncakeEventFields;
using mooncake::conductor::zmq::MooncakeRemovedEvent;
using mooncake::conductor::zmq::MooncakeStoredEvent;
using mooncake::conductor::zmq::SglangClearedEvent;
using mooncake::conductor::zmq::SglangEventBatch;
using mooncake::conductor::zmq::SglangRemovedEvent;
using mooncake::conductor::zmq::SglangStoredEvent;
using mooncake::conductor::zmq::VllmClearedEvent;
using mooncake::conductor::zmq::VllmRemovedEvent;
using mooncake::conductor::zmq::VllmStoredEvent;

using Packer = msgpack::packer<std::stringstream>;

constexpr int64_t kMooncakeTimestamp = 1700000000123LL;
constexpr int64_t kMooncakeDpRank = 2;
constexpr uint64_t kProjectedHash = 0x18191a1b1c1d1e1fULL;

std::string BytesFromHex(std::string_view hex) {
    if (hex.size() % 2 != 0) {
        throw std::invalid_argument("hex input must have an even length");
    }
    const auto nibble = [](char value) -> uint8_t {
        if (value >= '0' && value <= '9') {
            return static_cast<uint8_t>(value - '0');
        }
        if (value >= 'a' && value <= 'f') {
            return static_cast<uint8_t>(value - 'a' + 10);
        }
        if (value >= 'A' && value <= 'F') {
            return static_cast<uint8_t>(value - 'A' + 10);
        }
        throw std::invalid_argument("invalid hex digit");
    };

    std::string bytes;
    bytes.reserve(hex.size() / 2);
    for (size_t index = 0; index < hex.size(); index += 2) {
        bytes.push_back(static_cast<char>((nibble(hex[index]) << 4) |
                                          nibble(hex[index + 1])));
    }
    return bytes;
}

template <typename PackEvents>
std::string PackVllmBatch(uint32_t event_count, PackEvents pack_events,
                          std::optional<int64_t> dp_rank = 3) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_array(3);
    packer.pack_double(1.25);
    packer.pack_array(event_count);
    pack_events(packer);
    if (dp_rank.has_value()) {
        packer.pack(*dp_rank);
    } else {
        packer.pack_nil();
    }
    return buffer.str();
}

template <typename PackEvents>
std::string PackMooncakeBatch(
    uint32_t event_count, PackEvents pack_events,
    std::optional<int64_t> dp_rank = kMooncakeDpRank) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_array(3);
    packer.pack(kMooncakeTimestamp);
    packer.pack_array(event_count);
    pack_events(packer);
    if (dp_rank.has_value()) {
        packer.pack(*dp_rank);
    } else {
        packer.pack_nil();
    }
    return buffer.str();
}

void PackBinary(Packer& packer, const std::vector<uint8_t>& bytes) {
    packer.pack_bin(bytes.size());
    packer.pack_bin_body(reinterpret_cast<const char*>(bytes.data()),
                         bytes.size());
}

// SGLang's EventBatch stays a positional [ts, events, attn_dp_rank] array while
// each event is a tagged map, so the envelope is packed separately from events.
template <typename PackEvents>
std::string PackSglangBatch(uint32_t event_count, PackEvents pack_events,
                            std::optional<int64_t> dp_rank = 4) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_array(3);
    packer.pack_double(12.5);
    packer.pack_array(event_count);
    pack_events(packer);
    if (dp_rank.has_value()) {
        packer.pack(*dp_rank);
    } else {
        packer.pack_nil();
    }
    return buffer.str();
}

// BlockStored as the current publisher emits it: parent_block_hash, token_ids
// and lora_id have no upstream default and are always present, while medium,
// cache_salt and session_id are omitted when left at None.
void PackSglangStored(Packer& packer, int64_t block_hash = -1,
                      bool include_medium = true) {
    packer.pack_map(include_medium ? 7 : 6);
    packer.pack("type");
    packer.pack("BlockStored");
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_int64(block_hash);
    packer.pack("parent_block_hash");
    packer.pack_nil();
    packer.pack("token_ids");
    packer.pack_array(2);
    packer.pack_int32(1);
    packer.pack_int32(2);
    packer.pack("block_size");
    packer.pack_int64(2);
    packer.pack("lora_id");
    packer.pack_nil();
    if (include_medium) {
        packer.pack("medium");
        packer.pack("GPU");
    }
}

void PackSglangRemoved(Packer& packer, int64_t block_hash = -1,
                       bool include_medium = true) {
    packer.pack_map(include_medium ? 3 : 2);
    packer.pack("type");
    packer.pack("BlockRemoved");
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_int64(block_hash);
    if (include_medium) {
        packer.pack("medium");
        packer.pack("GPU");
    }
}

void PackSglangCleared(Packer& packer) {
    packer.pack_map(1);
    packer.pack("type");
    packer.pack("AllBlocksCleared");
}

void PackVllmStored(Packer& packer, bool include_unknown = false,
                    std::optional<std::string> layout = std::nullopt) {
    packer.pack_map(8 + include_unknown + layout.has_value());
    packer.pack("type");
    packer.pack("BlockStored");
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_uint64(42);
    packer.pack("parent_block_hash");
    packer.pack_nil();
    packer.pack("token_ids");
    packer.pack_array(2);
    packer.pack_int32(1);
    packer.pack_int32(2);
    packer.pack("block_size");
    packer.pack_int64(2);
    packer.pack("lora_id");
    packer.pack_nil();
    packer.pack("medium");
    packer.pack("GPU");
    packer.pack("lora_name");
    packer.pack_nil();
    if (layout) {
        packer.pack("kv_cache_layout");
        packer.pack(*layout);
    }
    if (include_unknown) {
        packer.pack("future_store_metadata");
        packer.pack_map(1);
        packer.pack("version");
        packer.pack_int64(2);
    }
}

void PackVllmRemoved(Packer& packer) {
    packer.pack_map(4);
    packer.pack("type");
    packer.pack("BlockRemoved");
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_uint64(42);
    packer.pack("medium");
    packer.pack("GPU");
    packer.pack("group_idx");
    packer.pack_int64(0);
}

void PackVllmCleared(Packer& packer) {
    packer.pack_map(1);
    packer.pack("type");
    packer.pack("AllBlocksCleared");
}

void PackMooncakeCommon(Packer& packer, uint64_t event_id,
                        std::string_view event_type,
                        std::string_view legacy_type, std::string_view medium) {
    packer.pack("event_id");
    packer.pack_uint64(event_id);
    packer.pack("timestamp");
    packer.pack(kMooncakeTimestamp);
    packer.pack("event_type");
    packer.pack(std::string(event_type));
    packer.pack("type");
    packer.pack(std::string(legacy_type));
    packer.pack("model_name");
    packer.pack("model-a");
    packer.pack("block_size");
    packer.pack_int64(16);
    packer.pack("additional_salt");
    packer.pack_nil();
    packer.pack("lora_name");
    packer.pack_nil();
    packer.pack("tenant_id");
    packer.pack("tenant-a");
    packer.pack("backend_id");
    packer.pack("backend-a");
    packer.pack("medium");
    if (medium.empty()) {
        packer.pack_nil();
    } else {
        packer.pack(std::string(medium));
    }
    packer.pack("dp_rank");
    packer.pack(kMooncakeDpRank);
}

void PackMooncakeObject(Packer& packer, std::string_view object_key) {
    packer.pack("group_id");
    packer.pack("0");
    packer.pack("object_key");
    packer.pack(std::string(object_key));
    packer.pack("connector_block_hash");
    packer.pack(
        "000102030405060708090a0b0c0d0e0f"
        "101112131415161718191a1b1c1d1e1f");
    packer.pack("cache_prefix");
    packer.pack("prefix-a");
    packer.pack("tp_rank");
    packer.pack_int64(1);
    packer.pack("head_or_tp_rank");
    packer.pack_int64(1);
    packer.pack("pcp_rank");
    packer.pack_int64(0);
    packer.pack("dcp_rank");
    packer.pack_int64(0);
    packer.pack("pp_rank");
    packer.pack_int64(3);
    packer.pack("layer_id");
    packer.pack_int64(31);
    packer.pack("seq_hashes");
    packer.pack_array(1);
    packer.pack_uint64(kProjectedHash);
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_uint64(kProjectedHash);
}

void PackMooncakeStored(Packer& packer, bool include_unknown = false) {
    // Default publisher configuration emits legacy compatibility fields and
    // all connector metadata represented by this deterministic context.
    packer.pack_map(include_unknown ? 29 : 28);
    PackMooncakeCommon(packer, 7, "stored", "BlockStored", "cpu");
    PackMooncakeObject(packer, "object-a");
    packer.pack("base_block_idx");
    packer.pack_nil();
    packer.pack("parent_hash");
    packer.pack_nil();
    packer.pack("token_ids");
    packer.pack_nil();
    packer.pack("parent_block_hash");
    packer.pack_nil();
    if (include_unknown) {
        packer.pack("future_connector_metadata");
        packer.pack_true();
    }
}

void PackMooncakeRemoved(Packer& packer) {
    packer.pack_map(25);
    PackMooncakeCommon(packer, 8, "removed", "BlockRemoved", "disk");
    PackMooncakeObject(packer, "object-a");
    packer.pack("base_block_idx");
    packer.pack_nil();
}

void PackMooncakeCleared(Packer& packer, bool include_unknown = false) {
    packer.pack_map(include_unknown ? 13 : 12);
    PackMooncakeCommon(packer, 9, "cleared", "AllBlocksCleared", "");
    if (include_unknown) {
        packer.pack("future_clear_metadata");
        packer.pack("ignored");
    }
}

template <typename Event>
const Event* GetEvent(const mooncake::conductor::zmq::DecodedEvent<
                      mooncake::conductor::zmq::VllmEvent>& decoded) {
    if (!decoded.event.has_value()) {
        return nullptr;
    }
    return std::get_if<Event>(&*decoded.event);
}

template <typename Event>
const Event* GetEvent(const mooncake::conductor::zmq::DecodedEvent<
                      mooncake::conductor::zmq::MooncakeEvent>& decoded) {
    if (!decoded.event.has_value()) {
        return nullptr;
    }
    return std::get_if<Event>(&*decoded.event);
}

void ExpectMooncakeCommon(const MooncakeEventFields& fields, uint64_t event_id,
                          std::string_view medium) {
    EXPECT_EQ(fields.event_id, event_id);
    EXPECT_EQ(fields.timestamp_milliseconds, kMooncakeTimestamp);
    ASSERT_TRUE(fields.model_name.has_value());
    EXPECT_EQ(*fields.model_name, "model-a");
    ASSERT_TRUE(fields.block_size.has_value());
    EXPECT_EQ(*fields.block_size, 16);
    EXPECT_FALSE(fields.additional_salt.has_value());
    EXPECT_FALSE(fields.lora_name.has_value());
    EXPECT_EQ(fields.tenant_id, "tenant-a");
    EXPECT_EQ(fields.backend_id, "backend-a");
    if (medium.empty()) {
        EXPECT_FALSE(fields.medium.has_value());
    } else {
        ASSERT_TRUE(fields.medium.has_value());
        EXPECT_EQ(*fields.medium, medium);
    }
    EXPECT_EQ(fields.data_parallel_rank, kMooncakeDpRank);
}

void ExpectErrorContains(const std::string& error, std::string_view expected) {
    EXPECT_NE(error.find(expected), std::string::npos) << error;
}

TEST(DecodeVllmEventBatch, OptionalDeploymentFieldPreservesLegacyStoredFields) {
    for (auto layout :
         {std::optional<std::string>{},
          std::optional<std::string>{"{\"format\":\"ascend-store-v1\"}"}}) {
        const auto payload = PackVllmBatch(
            1, [&](Packer& packer) { PackVllmStored(packer, true, layout); });
        const auto result =
            DecodeVllmEventBatch(payload.data(), payload.size());
        ASSERT_TRUE(result.ok) << result.error;
        const auto* stored = GetEvent<VllmStoredEvent>(result.batch.events[0]);
        ASSERT_NE(stored, nullptr) << result.batch.events[0].error;
        EXPECT_EQ(stored->kv_cache_layout, layout);
        EXPECT_EQ(stored->block_size, 2);
        EXPECT_EQ(std::get<uint64_t>(stored->block_hashes.at(0)), 42u);
    }
}

TEST(DecodeVllmEventBatch, DecodesCanonicalMsgspecProducerFixture) {
    // Captured from vLLM's msgspec encoder in distributed/kv_events.py.
    const std::string payload = BytesFromHex(
        "93cb3ff40000000000009389a474797065ab426c6f636b53746f726564ac626c"
        "6f636b5f686173686573912ab1706172656e745f626c6f636b5f68617368c0a9"
        "746f6b656e5f696473920102aa626c6f636b5f73697a6502a76c6f72615f6964"
        "c0a66d656469756da3475055a96c6f72615f6e616d65c0a967726f75705f6964"
        "780084a474797065ac426c6f636b52656d6f766564ac626c6f636b5f68617368"
        "6573912aa66d656469756da3475055a967726f75705f6964780081a474797065"
        "b0416c6c426c6f636b73436c656172656403");

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_DOUBLE_EQ(result.batch.timestamp_seconds, 1.25);
    ASSERT_TRUE(result.batch.data_parallel_rank.has_value());
    EXPECT_EQ(*result.batch.data_parallel_rank, 3);
    ASSERT_EQ(result.batch.events.size(), 3u);

    const auto* stored = GetEvent<VllmStoredEvent>(result.batch.events[0]);
    ASSERT_NE(stored, nullptr) << result.batch.events[0].error;
    ASSERT_EQ(stored->block_hashes.size(), 1u);
    ASSERT_TRUE(std::holds_alternative<uint64_t>(stored->block_hashes[0]));
    EXPECT_EQ(std::get<uint64_t>(stored->block_hashes[0]), 42u);
    EXPECT_FALSE(stored->parent_block_hash.has_value());
    ASSERT_TRUE(stored->token_ids.has_value());
    EXPECT_EQ(*stored->token_ids, (std::vector<int32_t>{1, 2}));
    EXPECT_EQ(stored->block_size, 2);
    EXPECT_FALSE(stored->lora_id.has_value());
    ASSERT_TRUE(stored->medium.has_value());
    EXPECT_EQ(*stored->medium, "GPU");
    EXPECT_FALSE(stored->lora_name.has_value());
    ASSERT_TRUE(stored->group_idx.has_value());
    EXPECT_EQ(*stored->group_idx, 0);

    const auto* removed = GetEvent<VllmRemovedEvent>(result.batch.events[1]);
    ASSERT_NE(removed, nullptr) << result.batch.events[1].error;
    ASSERT_EQ(removed->block_hashes.size(), 1u);
    EXPECT_EQ(std::get<uint64_t>(removed->block_hashes[0]), 42u);
    ASSERT_TRUE(removed->medium.has_value());
    EXPECT_EQ(*removed->medium, "GPU");
    ASSERT_TRUE(removed->group_idx.has_value());
    EXPECT_EQ(*removed->group_idx, 0);

    EXPECT_NE(GetEvent<VllmClearedEvent>(result.batch.events[2]), nullptr)
        << result.batch.events[2].error;
}

TEST(DecodeVllmEventBatch, PreservesIntegerAndBinaryHashesAndNullableFields) {
    std::vector<uint8_t> full_hash(32);
    for (size_t index = 0; index < full_hash.size(); ++index) {
        full_hash[index] = static_cast<uint8_t>(index);
    }
    const std::string payload = PackVllmBatch(
        1,
        [&](Packer& packer) {
            packer.pack_map(13);
            packer.pack("type");
            packer.pack("BlockStored");
            packer.pack("block_hashes");
            packer.pack_array(2);
            packer.pack_uint64(std::numeric_limits<uint64_t>::max());
            PackBinary(packer, full_hash);
            packer.pack("parent_block_hash");
            PackBinary(packer, full_hash);
            packer.pack("token_ids");
            packer.pack_nil();
            packer.pack("block_size");
            packer.pack_int64(16);
            packer.pack("lora_id");
            packer.pack_nil();
            packer.pack("medium");
            packer.pack_nil();
            packer.pack("lora_name");
            packer.pack_nil();
            packer.pack("extra_keys");
            packer.pack_array(2);
            packer.pack_nil();
            packer.pack_array(1);
            packer.pack("future-key");
            packer.pack("group_idx");
            packer.pack_nil();
            packer.pack("kv_cache_spec_kind");
            packer.pack("full");
            packer.pack("kv_cache_spec_sliding_window");
            packer.pack_nil();
            packer.pack("future_store_metadata");
            packer.pack_true();
        },
        std::nullopt);

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_FALSE(result.batch.data_parallel_rank.has_value());
    ASSERT_EQ(result.batch.events.size(), 1u);
    const auto* stored = GetEvent<VllmStoredEvent>(result.batch.events[0]);
    ASSERT_NE(stored, nullptr) << result.batch.events[0].error;
    ASSERT_EQ(stored->block_hashes.size(), 2u);
    EXPECT_EQ(std::get<uint64_t>(stored->block_hashes[0]),
              std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(std::get<std::vector<uint8_t>>(stored->block_hashes[1]),
              full_hash);
    ASSERT_TRUE(stored->parent_block_hash.has_value());
    EXPECT_EQ(std::get<std::vector<uint8_t>>(*stored->parent_block_hash),
              full_hash);
    EXPECT_FALSE(stored->token_ids.has_value());
    EXPECT_FALSE(stored->medium.has_value());
    EXPECT_TRUE(stored->extra_keys_present);
    EXPECT_FALSE(stored->group_idx.has_value());
    ASSERT_TRUE(stored->kv_cache_spec_kind.has_value());
    EXPECT_EQ(*stored->kv_cache_spec_kind, "full");
    EXPECT_FALSE(stored->kv_cache_spec_sliding_window.has_value());
}

TEST(DecodeMooncakeEventBatch, DecodesDeterministicPublisherMapFixture) {
    const std::string payload = PackMooncakeBatch(3, [](Packer& packer) {
        PackMooncakeStored(packer);
        PackMooncakeRemoved(packer);
        PackMooncakeCleared(packer);
    });

    const auto result =
        DecodeMooncakeEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_EQ(result.batch.timestamp_milliseconds, kMooncakeTimestamp);
    ASSERT_TRUE(result.batch.data_parallel_rank.has_value());
    EXPECT_EQ(*result.batch.data_parallel_rank, kMooncakeDpRank);
    ASSERT_EQ(result.batch.events.size(), 3u);

    const auto* stored = GetEvent<MooncakeStoredEvent>(result.batch.events[0]);
    ASSERT_NE(stored, nullptr) << result.batch.events[0].error;
    ExpectMooncakeCommon(stored->fields, 7, "cpu");
    ASSERT_TRUE(stored->object.group_id.has_value());
    EXPECT_EQ(*stored->object.group_id, "0");
    ASSERT_TRUE(stored->object.object_key.has_value());
    EXPECT_EQ(*stored->object.object_key, "object-a");
    ASSERT_TRUE(stored->object.connector_block_hash.has_value());
    EXPECT_EQ(*stored->object.connector_block_hash,
              "000102030405060708090a0b0c0d0e0f"
              "101112131415161718191a1b1c1d1e1f");
    ASSERT_TRUE(stored->object.cache_prefix.has_value());
    EXPECT_EQ(*stored->object.cache_prefix, "prefix-a");
    EXPECT_EQ(stored->object.seq_hashes,
              (std::vector<uint64_t>{kProjectedHash}));
    ASSERT_TRUE(stored->object.legacy_block_hashes.has_value());
    EXPECT_EQ(*stored->object.legacy_block_hashes, stored->object.seq_hashes);
    ASSERT_TRUE(stored->object.tp_rank.has_value());
    EXPECT_EQ(*stored->object.tp_rank, 1);
    ASSERT_TRUE(stored->object.head_or_tp_rank.has_value());
    EXPECT_EQ(*stored->object.head_or_tp_rank, 1);
    ASSERT_TRUE(stored->object.pcp_rank.has_value());
    EXPECT_EQ(*stored->object.pcp_rank, 0);
    ASSERT_TRUE(stored->object.dcp_rank.has_value());
    EXPECT_EQ(*stored->object.dcp_rank, 0);
    ASSERT_TRUE(stored->object.pp_rank.has_value());
    EXPECT_EQ(*stored->object.pp_rank, 3);
    ASSERT_TRUE(stored->object.layer_id.has_value());
    EXPECT_EQ(*stored->object.layer_id, 31);
    EXPECT_FALSE(stored->object.base_block_idx.has_value());
    EXPECT_FALSE(stored->parent_hash.has_value());
    EXPECT_FALSE(stored->token_ids.has_value());

    const auto* removed =
        GetEvent<MooncakeRemovedEvent>(result.batch.events[1]);
    ASSERT_NE(removed, nullptr) << result.batch.events[1].error;
    ExpectMooncakeCommon(removed->fields, 8, "disk");
    ASSERT_TRUE(removed->object.object_key.has_value());
    EXPECT_EQ(*removed->object.object_key, "object-a");
    EXPECT_EQ(removed->object.seq_hashes,
              (std::vector<uint64_t>{kProjectedHash}));
    EXPECT_FALSE(removed->object.base_block_idx.has_value());

    const auto* cleared =
        GetEvent<MooncakeClearedEvent>(result.batch.events[2]);
    ASSERT_NE(cleared, nullptr) << result.batch.events[2].error;
    ExpectMooncakeCommon(cleared->fields, 9, "");
}

TEST(DecodeMooncakeEventBatch, AcceptsUnknownKeysAndNullableBatchDpRank) {
    const std::string payload = PackMooncakeBatch(
        2,
        [](Packer& packer) {
            PackMooncakeStored(packer, true);
            PackMooncakeCleared(packer, true);
        },
        std::nullopt);

    const auto result =
        DecodeMooncakeEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    EXPECT_FALSE(result.batch.data_parallel_rank.has_value());
    ASSERT_EQ(result.batch.events.size(), 2u);
    EXPECT_NE(GetEvent<MooncakeStoredEvent>(result.batch.events[0]), nullptr)
        << result.batch.events[0].error;
    EXPECT_NE(GetEvent<MooncakeClearedEvent>(result.batch.events[1]), nullptr)
        << result.batch.events[1].error;
}

TEST(DecodeVllmEventBatch, RejectsMalformedEnvelopeMetadata) {
    struct Case {
        std::string name;
        std::string payload;
        std::string error;
    };
    std::vector<Case> cases;

    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_map(0);
        cases.push_back(
            {"map root", buffer.str(), "three-element array envelope"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(2);
        packer.pack_double(1.25);
        packer.pack_array(0);
        cases.push_back({"two elements", buffer.str(), "three-element"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(4);
        packer.pack_double(1.25);
        packer.pack_array(0);
        packer.pack_nil();
        packer.pack_nil();
        cases.push_back({"four elements", buffer.str(), "three-element"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_int64(1);
        packer.pack_array(0);
        packer.pack_nil();
        cases.push_back(
            {"integer timestamp", buffer.str(), "timestamp must be a float"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_double(std::numeric_limits<double>::infinity());
        packer.pack_array(0);
        packer.pack_nil();
        cases.push_back(
            {"non-finite timestamp", buffer.str(), "must be finite"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_double(1.25);
        packer.pack("not-events");
        packer.pack_nil();
        cases.push_back(
            {"events not array", buffer.str(), "events must be an array"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_double(1.25);
        packer.pack_array(0);
        packer.pack_int64(-1);
        cases.push_back({"negative DP", buffer.str(), "non-negative or nil"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_double(1.25);
        packer.pack_array(0);
        packer.pack("rank");
        cases.push_back({"string DP", buffer.str(), "data_parallel_rank"});
    }

    for (const auto& test : cases) {
        SCOPED_TRACE(test.name);
        const auto result =
            DecodeVllmEventBatch(test.payload.data(), test.payload.size());
        EXPECT_FALSE(result.ok);
        ExpectErrorContains(result.error, test.error);
        EXPECT_TRUE(result.batch.events.empty());
    }
}

TEST(DecodeMooncakeEventBatch, RejectsMalformedEnvelopeMetadata) {
    struct Case {
        std::string name;
        std::string payload;
        std::string error;
    };
    std::vector<Case> cases;

    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack("not-an-envelope");
        cases.push_back(
            {"string root", buffer.str(), "three-element array envelope"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(2);
        packer.pack(kMooncakeTimestamp);
        packer.pack_array(0);
        cases.push_back({"two elements", buffer.str(), "three-element"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(4);
        packer.pack(kMooncakeTimestamp);
        packer.pack_array(0);
        packer.pack_nil();
        packer.pack_nil();
        cases.push_back({"four elements", buffer.str(), "three-element"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_double(1.25);
        packer.pack_array(0);
        packer.pack_nil();
        cases.push_back({"float timestamp", buffer.str(),
                         "timestamp must be a non-negative integer"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack_int64(-1);
        packer.pack_array(0);
        packer.pack_nil();
        cases.push_back({"negative timestamp", buffer.str(),
                         "timestamp must be a non-negative integer"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack(kMooncakeTimestamp);
        packer.pack_map(0);
        packer.pack_nil();
        cases.push_back(
            {"events not array", buffer.str(), "events must be an array"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack(kMooncakeTimestamp);
        packer.pack_array(0);
        packer.pack_int64(-1);
        cases.push_back({"negative DP", buffer.str(), "non-negative or nil"});
    }
    {
        std::stringstream buffer;
        Packer packer(buffer);
        packer.pack_array(3);
        packer.pack(kMooncakeTimestamp);
        packer.pack_array(0);
        packer.pack_false();
        cases.push_back({"boolean DP", buffer.str(), "data_parallel_rank"});
    }

    for (const auto& test : cases) {
        SCOPED_TRACE(test.name);
        const auto result =
            DecodeMooncakeEventBatch(test.payload.data(), test.payload.size());
        EXPECT_FALSE(result.ok);
        ExpectErrorContains(result.error, test.error);
        EXPECT_TRUE(result.batch.events.empty());
    }
}

TEST(DecodeVllmEventBatch,
     RejectsPositionalDuplicateMissingWrongTypeAndUnknownTagLocally) {
    const std::string payload = PackVllmBatch(6, [](Packer& packer) {
        packer.pack_array(1);
        packer.pack("BlockStored");

        packer.pack_map(2);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("type");
        packer.pack("BlockStored");

        packer.pack_map(1);
        packer.pack("unrecognized_type");
        packer.pack("BlockStored");

        packer.pack_map(1);
        packer.pack("type");
        packer.pack_int64(7);

        packer.pack_map(1);
        packer.pack("type");
        packer.pack("BlockUpdated");

        PackVllmCleared(packer);
    });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 6u);
    const std::array<std::string_view, 5> errors = {
        "expected event map", "duplicate recognized key: type",
        "missing required key: type", "invalid type: expected string",
        "unknown vLLM event tag"};
    for (size_t index = 0; index < errors.size(); ++index) {
        SCOPED_TRACE(index);
        EXPECT_FALSE(result.batch.events[index].ok());
        ExpectErrorContains(result.batch.events[index].error, errors[index]);
    }
    EXPECT_NE(GetEvent<VllmClearedEvent>(result.batch.events[5]), nullptr)
        << result.batch.events[5].error;
}

TEST(DecodeVllmEventBatch,
     RejectsStoreOnlyRecognizedFieldsOnRemovedAndAllowsUnknownKeys) {
    constexpr std::array<std::string_view, 9> kStoreOnlyFields = {
        "parent_block_hash",   "token_ids",
        "block_size",          "lora_id",
        "lora_name",           "extra_keys",
        "kv_cache_spec_kind",  "kv_cache_spec_sliding_window",
        "lookahead_token_ids",
    };
    const std::string payload =
        PackVllmBatch(kStoreOnlyFields.size() + 1, [&](Packer& packer) {
            for (std::string_view field : kStoreOnlyFields) {
                packer.pack_map(5);
                packer.pack("type");
                packer.pack("BlockRemoved");
                packer.pack("block_hashes");
                packer.pack_array(1);
                packer.pack_uint64(42);
                packer.pack("medium");
                packer.pack("GPU");
                packer.pack("group_idx");
                packer.pack_int64(0);
                packer.pack(std::string(field));
                packer.pack_nil();
            }

            packer.pack_map(5);
            packer.pack("type");
            packer.pack("BlockRemoved");
            packer.pack("block_hashes");
            packer.pack_array(1);
            packer.pack_uint64(42);
            packer.pack("medium");
            packer.pack("GPU");
            packer.pack("group_idx");
            packer.pack_int64(0);
            packer.pack("future_remove_metadata");
            packer.pack_map(1);
            packer.pack("version");
            packer.pack_int64(2);
        });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), kStoreOnlyFields.size() + 1);
    for (size_t index = 0; index < kStoreOnlyFields.size(); ++index) {
        SCOPED_TRACE(index);
        EXPECT_FALSE(result.batch.events[index].ok());
        ExpectErrorContains(result.batch.events[index].error,
                            "BlockRemoved contains recognized key: " +
                                std::string(kStoreOnlyFields[index]));
    }
    EXPECT_NE(GetEvent<VllmRemovedEvent>(result.batch.events.back()), nullptr)
        << result.batch.events.back().error;
}

// Packs a two-block BlockStored event; pack_lookahead appends the
// lookahead_token_ids value, or nothing when it is null.
void PackVllmLookaheadStored(
    Packer& packer, const std::vector<int32_t>& token_ids,
    const std::function<void(Packer&)>& pack_lookahead) {
    packer.pack_map(pack_lookahead ? 9 : 8);
    packer.pack("type");
    packer.pack("BlockStored");
    packer.pack("block_hashes");
    packer.pack(std::vector<uint64_t>{42, 43});
    packer.pack("parent_block_hash");
    packer.pack_nil();
    packer.pack("token_ids");
    packer.pack(token_ids);
    packer.pack("block_size");
    packer.pack_int64(2);
    packer.pack("lora_id");
    packer.pack_nil();
    packer.pack("medium");
    packer.pack("GPU");
    packer.pack("lora_name");
    packer.pack_nil();
    if (pack_lookahead) {
        packer.pack("lookahead_token_ids");
        pack_lookahead(packer);
    }
}

TEST(DecodeVllmEventBatch, ReportsHashLookaheadLength) {
    using Lookahead = std::vector<std::vector<int32_t>>;
    const std::vector<int32_t> tokens = {1, 2, 3, 4};
    const auto nil = [](Packer& packer) { packer.pack_nil(); };
    const std::string payload = PackVllmBatch(4, [&](Packer& packer) {
        PackVllmLookaheadStored(packer, tokens,
                                [](Packer& p) { p.pack(Lookahead{{3}, {5}}); });
        PackVllmLookaheadStored(packer, tokens, [](Packer& p) {
            p.pack(Lookahead{{3, 4, 5}, {5, 6, 7}});
        });
        PackVllmLookaheadStored(packer, tokens, nil);
        PackVllmLookaheadStored(packer, tokens, nullptr);
    });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    const std::vector<size_t> expected = {1, 3, 0, 0};
    ASSERT_EQ(result.batch.events.size(), expected.size());
    for (size_t index = 0; index < expected.size(); ++index) {
        SCOPED_TRACE(index);
        const auto* stored =
            GetEvent<VllmStoredEvent>(result.batch.events[index]);
        ASSERT_NE(stored, nullptr) << result.batch.events[index].error;
        EXPECT_EQ(stored->hash_lookahead_tokens, expected[index]);
    }
}

TEST(DecodeVllmEventBatch, RejectsInvalidLookaheadTokensLocally) {
    using Lookahead = std::vector<std::vector<int32_t>>;
    const std::vector<int32_t> tokens = {1, 2, 3, 4};
    const std::string payload = PackVllmBatch(3, [&](Packer& packer) {
        PackVllmLookaheadStored(packer, tokens,
                                [](Packer& p) { p.pack_int64(1); });
        PackVllmLookaheadStored(packer, tokens, [](Packer& p) {
            p.pack(std::vector<int32_t>{3, 5});
        });
        PackVllmLookaheadStored(
            packer, tokens, [](Packer& p) { p.pack(Lookahead{{3}, {5, 6}}); });
    });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    const std::array<std::string_view, 3> errors = {
        "invalid lookahead_token_ids: expected array or nil",
        "invalid lookahead_token_ids: element 0: expected array",
        "invalid lookahead_token_ids: entries differ in length"};
    ASSERT_EQ(result.batch.events.size(), errors.size());
    for (size_t index = 0; index < errors.size(); ++index) {
        SCOPED_TRACE(index);
        EXPECT_FALSE(result.batch.events[index].ok());
        ExpectErrorContains(result.batch.events[index].error, errors[index]);
    }
}

TEST(DecodeVllmEventBatch,
     RejectsInvalidExtraKeysEntriesAndCardinalityLocally) {
    const std::string payload = PackVllmBatch(3, [](Packer& packer) {
        const auto pack_stored_prefix = [&](uint32_t block_count) {
            packer.pack_map(9);
            packer.pack("type");
            packer.pack("BlockStored");
            packer.pack("block_hashes");
            packer.pack_array(block_count);
            for (uint32_t index = 0; index < block_count; ++index) {
                packer.pack_uint64(42 + index);
            }
            packer.pack("parent_block_hash");
            packer.pack_nil();
            packer.pack("token_ids");
            packer.pack_nil();
            packer.pack("block_size");
            packer.pack_int64(16);
            packer.pack("lora_id");
            packer.pack_nil();
            packer.pack("medium");
            packer.pack("GPU");
            packer.pack("lora_name");
            packer.pack_nil();
            packer.pack("extra_keys");
        };

        pack_stored_prefix(1);
        packer.pack_array(1);
        packer.pack("not-an-extra-key-tuple");

        pack_stored_prefix(2);
        packer.pack_array(1);
        packer.pack_nil();

        PackVllmCleared(packer);
    });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 3u);
    EXPECT_FALSE(result.batch.events[0].ok());
    ExpectErrorContains(result.batch.events[0].error,
                        "invalid extra_keys: element 0: expected array or nil");
    EXPECT_FALSE(result.batch.events[1].ok());
    ExpectErrorContains(
        result.batch.events[1].error,
        "invalid extra_keys: expected one entry per block hash");
    EXPECT_NE(GetEvent<VllmClearedEvent>(result.batch.events[2]), nullptr)
        << result.batch.events[2].error;
}

TEST(DecodeMooncakeEventBatch,
     RejectsPositionalDuplicateMissingWrongTypeAndUnknownTagLocally) {
    const std::string payload = PackMooncakeBatch(6, [](Packer& packer) {
        packer.pack_array(1);
        packer.pack("BlockStoreEvent");

        packer.pack_map(2);
        packer.pack("event_type");
        packer.pack("stored");
        packer.pack("event_type");
        packer.pack("stored");

        packer.pack_map(1);
        packer.pack("unrecognized_event_type");
        packer.pack("stored");

        packer.pack_map(1);
        packer.pack("event_type");
        packer.pack_int64(7);

        packer.pack_map(1);
        packer.pack("event_type");
        packer.pack("updated");

        PackMooncakeCleared(packer);
    });

    const auto result =
        DecodeMooncakeEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 6u);
    const std::array<std::string_view, 5> errors = {
        "expected event map", "duplicate recognized key: event_type",
        "missing required key: event_type",
        "invalid event_type: expected string", "unknown Mooncake event tag"};
    for (size_t index = 0; index < errors.size(); ++index) {
        SCOPED_TRACE(index);
        EXPECT_FALSE(result.batch.events[index].ok());
        ExpectErrorContains(result.batch.events[index].error, errors[index]);
    }
    EXPECT_NE(GetEvent<MooncakeClearedEvent>(result.batch.events[5]), nullptr)
        << result.batch.events[5].error;
}

TEST(DecodeVllmEventBatch, MalformedMiddleAndFinalEventsRemainIsolated) {
    const std::string middle = PackVllmBatch(3, [](Packer& packer) {
        PackVllmStored(packer, true);
        packer.pack_map(4);
        packer.pack("type");
        packer.pack("BlockRemoved");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_uint64(42);
        packer.pack("medium");
        packer.pack("GPU");
        packer.pack("medium");
        packer.pack("CPU");
        PackVllmRemoved(packer);
    });
    const auto middle_result =
        DecodeVllmEventBatch(middle.data(), middle.size());
    ASSERT_TRUE(middle_result.ok) << middle_result.error;
    ASSERT_EQ(middle_result.batch.events.size(), 3u);
    EXPECT_NE(GetEvent<VllmStoredEvent>(middle_result.batch.events[0]), nullptr)
        << middle_result.batch.events[0].error;
    EXPECT_FALSE(middle_result.batch.events[1].ok());
    ExpectErrorContains(middle_result.batch.events[1].error,
                        "duplicate recognized key: medium");
    EXPECT_NE(GetEvent<VllmRemovedEvent>(middle_result.batch.events[2]),
              nullptr)
        << middle_result.batch.events[2].error;

    const std::string final = PackVllmBatch(2, [](Packer& packer) {
        PackVllmStored(packer);
        packer.pack_map(2);
        packer.pack("type");
        packer.pack("BlockRemoved");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_uint64(42);
    });
    const auto final_result = DecodeVllmEventBatch(final.data(), final.size());
    ASSERT_TRUE(final_result.ok) << final_result.error;
    ASSERT_EQ(final_result.batch.events.size(), 2u);
    EXPECT_NE(GetEvent<VllmStoredEvent>(final_result.batch.events[0]), nullptr)
        << final_result.batch.events[0].error;
    EXPECT_FALSE(final_result.batch.events[1].ok());
    ExpectErrorContains(final_result.batch.events[1].error,
                        "missing required key: medium");
}

TEST(DecodeMooncakeEventBatch, MalformedMiddleAndFinalEventsRemainIsolated) {
    const std::string middle = PackMooncakeBatch(3, [](Packer& packer) {
        PackMooncakeStored(packer, true);
        packer.pack_map(2);
        packer.pack("event_type");
        packer.pack("removed");
        packer.pack("event_type");
        packer.pack("removed");
        PackMooncakeRemoved(packer);
    });
    const auto middle_result =
        DecodeMooncakeEventBatch(middle.data(), middle.size());
    ASSERT_TRUE(middle_result.ok) << middle_result.error;
    ASSERT_EQ(middle_result.batch.events.size(), 3u);
    EXPECT_NE(GetEvent<MooncakeStoredEvent>(middle_result.batch.events[0]),
              nullptr)
        << middle_result.batch.events[0].error;
    EXPECT_FALSE(middle_result.batch.events[1].ok());
    ExpectErrorContains(middle_result.batch.events[1].error,
                        "duplicate recognized key: event_type");
    EXPECT_NE(GetEvent<MooncakeRemovedEvent>(middle_result.batch.events[2]),
              nullptr)
        << middle_result.batch.events[2].error;

    const std::string final = PackMooncakeBatch(2, [](Packer& packer) {
        PackMooncakeStored(packer);
        packer.pack_map(1);
        packer.pack("event_type");
        packer.pack("stored");
    });
    const auto final_result =
        DecodeMooncakeEventBatch(final.data(), final.size());
    ASSERT_TRUE(final_result.ok) << final_result.error;
    ASSERT_EQ(final_result.batch.events.size(), 2u);
    EXPECT_NE(GetEvent<MooncakeStoredEvent>(final_result.batch.events[0]),
              nullptr)
        << final_result.batch.events[0].error;
    EXPECT_FALSE(final_result.batch.events[1].ok());
    ExpectErrorContains(final_result.batch.events[1].error,
                        "missing required key: event_id");
}

TEST(DecodeVllmEventBatch, RejectsWrongRecognizedHashTypeLocally) {
    const std::string payload = PackVllmBatch(2, [](Packer& packer) {
        packer.pack_map(8);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(-1);
        packer.pack("parent_block_hash");
        packer.pack_nil();
        packer.pack("token_ids");
        packer.pack_nil();
        packer.pack("block_size");
        packer.pack_int64(16);
        packer.pack("lora_id");
        packer.pack_nil();
        packer.pack("medium");
        packer.pack("GPU");
        packer.pack("lora_name");
        packer.pack_nil();
        PackVllmCleared(packer);
    });

    const auto result = DecodeVllmEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 2u);
    EXPECT_FALSE(result.batch.events[0].ok());
    ExpectErrorContains(result.batch.events[0].error,
                        "expected unsigned integer or binary hash");
    EXPECT_NE(GetEvent<VllmClearedEvent>(result.batch.events[1]), nullptr)
        << result.batch.events[1].error;
}

TEST(DecodeMooncakeEventBatch, RejectsWrongRecognizedFieldTypeLocally) {
    const std::string payload = PackMooncakeBatch(2, [](Packer& packer) {
        packer.pack_map(12);
        packer.pack("event_id");
        packer.pack_uint64(9);
        packer.pack("timestamp");
        packer.pack(kMooncakeTimestamp);
        packer.pack("event_type");
        packer.pack("cleared");
        packer.pack("type");
        packer.pack("AllBlocksCleared");
        packer.pack("model_name");
        packer.pack("model-a");
        packer.pack("block_size");
        packer.pack_int64(16);
        packer.pack("additional_salt");
        packer.pack_nil();
        packer.pack("lora_name");
        packer.pack_nil();
        packer.pack("tenant_id");
        packer.pack("tenant-a");
        packer.pack("backend_id");
        packer.pack("backend-a");
        packer.pack("medium");
        packer.pack_int64(7);
        packer.pack("dp_rank");
        packer.pack(kMooncakeDpRank);
        PackMooncakeCleared(packer);
    });

    const auto result =
        DecodeMooncakeEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 2u);
    EXPECT_FALSE(result.batch.events[0].ok());
    ExpectErrorContains(result.batch.events[0].error,
                        "invalid medium: expected string");
    EXPECT_NE(GetEvent<MooncakeClearedEvent>(result.batch.events[1]), nullptr)
        << result.batch.events[1].error;
}

TEST(MessagePackEnvelope, RejectsEmptyGarbageAndTrailingBytes) {
    const auto empty_vllm = DecodeVllmEventBatch(nullptr, 0);
    EXPECT_FALSE(empty_vllm.ok);
    ExpectErrorContains(empty_vllm.error, "empty payload");

    const char garbage[] = "\xc1not-msgpack";
    const auto garbage_mooncake =
        DecodeMooncakeEventBatch(garbage, sizeof(garbage) - 1);
    EXPECT_FALSE(garbage_mooncake.ok);
    ExpectErrorContains(garbage_mooncake.error,
                        "failed to decode Mooncake envelope");

    std::string trailing = PackVllmBatch(0, [](Packer&) {});
    trailing.push_back('\0');
    const auto trailing_vllm =
        DecodeVllmEventBatch(trailing.data(), trailing.size());
    EXPECT_FALSE(trailing_vllm.ok);
    ExpectErrorContains(trailing_vllm.error, "trailing bytes");
}

TEST(DecodeSglangEventBatch, AcceptsOmittedMediumAndBigramTokens) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_array(3);
    // msgpack-c 6 packs an integral double as an integer, which the decoder
    // rejects as a timestamp; keep a fractional value.
    packer.pack_double(1.5);
    packer.pack_array(2);
    // Omitting medium is normal: omit_defaults drops fields left at None.
    packer.pack_map(6);
    packer.pack("type");
    packer.pack("BlockStored");
    packer.pack("block_hashes");
    packer.pack_array(1);
    packer.pack_int64(7);
    packer.pack("parent_block_hash");
    packer.pack_nil();
    packer.pack("token_ids");
    packer.pack_array(1);
    packer.pack_array(2);
    packer.pack_int32(11);
    packer.pack_int32(12);
    packer.pack("block_size");
    packer.pack_int64(2);
    packer.pack("lora_id");
    packer.pack_nil();
    PackSglangRemoved(packer, 7, /*include_medium=*/false);
    packer.pack_int64(0);

    const std::string payload = buffer.str();
    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_TRUE(result.batch.events[0].ok()) << result.batch.events[0].error;
    const auto* stored =
        std::get_if<SglangStoredEvent>(&*result.batch.events[0].event);
    ASSERT_NE(stored, nullptr);
    ASSERT_TRUE(stored->token_ids.has_value());
    EXPECT_EQ(*stored->token_ids, (std::vector<int32_t>{11, 12}));
    EXPECT_FALSE(stored->medium.has_value());
    ASSERT_TRUE(result.batch.events[1].ok()) << result.batch.events[1].error;
    const auto* removed =
        std::get_if<SglangRemovedEvent>(&*result.batch.events[1].event);
    ASSERT_NE(removed, nullptr);
    EXPECT_FALSE(removed->medium.has_value());
}

// The obsolete tagged-array event shape is a rejected input, not a supported
// compatibility path: there is no format switch and no auto-dispatch.
TEST(DecodeSglangEventBatch, RejectsLegacyTaggedArrayEvents) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_array(3);
    packer.pack_double(1.5);
    packer.pack_array(1);
    packer.pack_array(3);
    packer.pack("BlockRemoved");
    packer.pack_array(1);
    packer.pack_int64(-1);
    packer.pack("GPU");
    packer.pack_int64(0);

    const std::string payload = buffer.str();
    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    // The envelope stays valid, so the rejection is event-local: a malformed
    // event never discards its valid siblings.
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 1u);
    EXPECT_FALSE(result.batch.events[0].ok());
    ExpectErrorContains(result.batch.events[0].error, "expected event map");
}

TEST(DecodeSglangEventBatch, RejectsUnsignedHashOutsideSignedWireRange) {
    const std::string payload = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(2);
        packer.pack("type");
        packer.pack("BlockRemoved");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_uint64(std::numeric_limits<uint64_t>::max());
    });
    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 1u);
    EXPECT_FALSE(result.batch.events[0].ok());
    ExpectErrorContains(result.batch.events[0].error,
                        "expected signed 64-bit hash");
}

// Golden payloads encoded by the upstream msgspec definitions.  This is the
// check that the decoder accepts what the publisher actually emits rather than
// what the hand-written packers above assume.
TEST(DecodeSglangEventBatch, DecodesUpstreamGeneratedGoldenPayloads) {
    const Json::Value fixture =
        LoadJsonFixture("sglang_map_event_vectors.json");
    const Json::Value& cases = fixture["cases"];
    ASSERT_TRUE(cases.isArray());
    ASSERT_GT(cases.size(), 0u);

    for (const auto& test_case : cases) {
        const std::string name = test_case["name"].asString();
        SCOPED_TRACE(name);
        const std::string payload =
            BytesFromHex(test_case["payload_hex"].asString());
        const auto result =
            DecodeSglangEventBatch(payload.data(), payload.size());
        ASSERT_TRUE(result.ok) << result.error;

        const Json::Value& expected = test_case["expected"];
        EXPECT_DOUBLE_EQ(result.batch.timestamp_seconds,
                         expected["ts"].asDouble());
        if (expected["attn_dp_rank"].isNull()) {
            EXPECT_FALSE(result.batch.data_parallel_rank.has_value());
        } else {
            ASSERT_TRUE(result.batch.data_parallel_rank.has_value());
            EXPECT_EQ(*result.batch.data_parallel_rank,
                      expected["attn_dp_rank"].asInt64());
        }

        const Json::Value& expected_events = expected["events"];
        ASSERT_EQ(result.batch.events.size(), expected_events.size());
        for (Json::ArrayIndex index = 0; index < expected_events.size();
             ++index) {
            const Json::Value& expected_event = expected_events[index];
            const auto& decoded = result.batch.events[index];
            ASSERT_TRUE(decoded.ok()) << decoded.error;
            const std::string type = expected_event["type"].asString();

            // Signed wire hashes are recorded as decimal strings and must
            // arrive as the same 64-bit pattern in uint64.
            const auto expect_hashes =
                [&](const std::vector<uint64_t>& actual) {
                    const Json::Value& hashes = expected_event["block_hashes"];
                    ASSERT_EQ(actual.size(), hashes.size());
                    for (Json::ArrayIndex i = 0; i < hashes.size(); ++i) {
                        EXPECT_EQ(actual[i], static_cast<uint64_t>(std::stoll(
                                                 hashes[i].asString())));
                    }
                };

            if (type == "BlockStored") {
                const auto* stored =
                    std::get_if<SglangStoredEvent>(&*decoded.event);
                ASSERT_NE(stored, nullptr);
                expect_hashes(stored->block_hashes);
                if (expected_event["parent_block_hash"].isNull()) {
                    EXPECT_FALSE(stored->parent_block_hash.has_value());
                } else {
                    ASSERT_TRUE(stored->parent_block_hash.has_value());
                    EXPECT_EQ(
                        *stored->parent_block_hash,
                        static_cast<uint64_t>(std::stoll(
                            expected_event["parent_block_hash"].asString())));
                }
                EXPECT_EQ(stored->block_size,
                          expected_event["block_size"].asInt64());
                ASSERT_TRUE(stored->token_ids.has_value());
                ASSERT_EQ(stored->token_ids->size(),
                          expected_event["token_ids"].size());
                for (Json::ArrayIndex i = 0;
                     i < expected_event["token_ids"].size(); ++i) {
                    EXPECT_EQ((*stored->token_ids)[i],
                              expected_event["token_ids"][i].asInt());
                }
                if (expected_event["lora_id"].isNull()) {
                    EXPECT_FALSE(stored->lora_id.has_value());
                } else {
                    ASSERT_TRUE(stored->lora_id.has_value());
                    EXPECT_EQ(*stored->lora_id,
                              expected_event["lora_id"].asInt64());
                }
                // An absent key in the fixture means omit_defaults dropped it.
                if (expected_event.isMember("medium")) {
                    ASSERT_TRUE(stored->medium.has_value());
                    EXPECT_EQ(*stored->medium,
                              expected_event["medium"].asString());
                } else {
                    EXPECT_FALSE(stored->medium.has_value());
                }
                if (expected_event.isMember("cache_salt")) {
                    ASSERT_TRUE(stored->cache_salt.has_value());
                    EXPECT_EQ(*stored->cache_salt,
                              expected_event["cache_salt"].asString());
                } else {
                    EXPECT_FALSE(stored->cache_salt.has_value());
                }
            } else if (type == "BlockRemoved") {
                const auto* removed =
                    std::get_if<SglangRemovedEvent>(&*decoded.event);
                ASSERT_NE(removed, nullptr);
                expect_hashes(removed->block_hashes);
                if (expected_event.isMember("medium")) {
                    ASSERT_TRUE(removed->medium.has_value());
                    EXPECT_EQ(*removed->medium,
                              expected_event["medium"].asString());
                } else {
                    EXPECT_FALSE(removed->medium.has_value());
                }
            } else {
                ASSERT_EQ(type, "AllBlocksCleared");
                EXPECT_NE(std::get_if<SglangClearedEvent>(&*decoded.event),
                          nullptr);
            }
        }
    }
}

TEST(DecodeSglangEventBatch, AcceptsShuffledKeysAndSkipsUnknownFields) {
    const std::string payload = PackSglangBatch(1, [](Packer& packer) {
        // Map key order is not significant, and a field added by a newer
        // publisher must remain skippable.
        packer.pack_map(8);
        packer.pack("lora_id");
        packer.pack_nil();
        packer.pack("future_field");
        packer.pack("ignored");
        packer.pack("block_size");
        packer.pack_int64(4);
        packer.pack("token_ids");
        packer.pack_array(1);
        packer.pack_int32(5);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("parent_block_hash");
        packer.pack_int64(-2);
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(9);
        packer.pack("cache_salt");
        packer.pack("salt-a");
    });

    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_TRUE(result.batch.events[0].ok()) << result.batch.events[0].error;
    const auto* stored =
        std::get_if<SglangStoredEvent>(&*result.batch.events[0].event);
    ASSERT_NE(stored, nullptr);
    EXPECT_EQ(stored->block_size, 4);
    ASSERT_TRUE(stored->parent_block_hash.has_value());
    EXPECT_EQ(*stored->parent_block_hash,
              std::numeric_limits<uint64_t>::max() - 1);
    ASSERT_TRUE(stored->cache_salt.has_value());
    EXPECT_EQ(*stored->cache_salt, "salt-a");
}

TEST(DecodeSglangEventBatch, ValidatesThenDiscardsSessionId) {
    const std::string payload = PackSglangBatch(2, [](Packer& packer) {
        packer.pack_map(7);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(3);
        packer.pack("parent_block_hash");
        packer.pack_nil();
        packer.pack("token_ids");
        packer.pack_array(1);
        packer.pack_int32(1);
        packer.pack("block_size");
        packer.pack_int64(1);
        packer.pack("lora_id");
        packer.pack_nil();
        packer.pack("session_id");
        packer.pack("session-a");

        // A malformed session_id is still reported rather than ignored.
        packer.pack_map(7);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(3);
        packer.pack("parent_block_hash");
        packer.pack_nil();
        packer.pack("token_ids");
        packer.pack_array(1);
        packer.pack_int32(1);
        packer.pack("block_size");
        packer.pack_int64(1);
        packer.pack("lora_id");
        packer.pack_nil();
        packer.pack("session_id");
        packer.pack_int64(7);
    });

    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 2u);
    ASSERT_TRUE(result.batch.events[0].ok()) << result.batch.events[0].error;
    EXPECT_FALSE(result.batch.events[1].ok());
    ExpectErrorContains(result.batch.events[1].error, "invalid session_id");
}

TEST(DecodeSglangEventBatch, RejectsDuplicateAndMissingRecognizedKeys) {
    const std::string duplicate = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(3);
        packer.pack("type");
        packer.pack("BlockRemoved");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(1);
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(2);
    });
    const auto duplicate_result =
        DecodeSglangEventBatch(duplicate.data(), duplicate.size());
    ASSERT_TRUE(duplicate_result.ok) << duplicate_result.error;
    EXPECT_FALSE(duplicate_result.batch.events[0].ok());
    ExpectErrorContains(duplicate_result.batch.events[0].error,
                        "duplicate recognized key: block_hashes");

    // lora_id has no upstream default, so its absence is a protocol error even
    // though the field is nullable.
    const std::string missing = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(5);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(1);
        packer.pack("parent_block_hash");
        packer.pack_nil();
        packer.pack("token_ids");
        packer.pack_array(0);
        packer.pack("block_size");
        packer.pack_int64(1);
    });
    const auto missing_result =
        DecodeSglangEventBatch(missing.data(), missing.size());
    ASSERT_TRUE(missing_result.ok) << missing_result.error;
    EXPECT_FALSE(missing_result.batch.events[0].ok());
    ExpectErrorContains(missing_result.batch.events[0].error,
                        "missing required key: lora_id");
}

TEST(DecodeSglangEventBatch, RejectsCacheContentKeysOnRemovedAndCleared) {
    const std::string removed = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(3);
        packer.pack("type");
        packer.pack("BlockRemoved");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(1);
        packer.pack("token_ids");
        packer.pack_array(0);
    });
    const auto removed_result =
        DecodeSglangEventBatch(removed.data(), removed.size());
    ASSERT_TRUE(removed_result.ok) << removed_result.error;
    EXPECT_FALSE(removed_result.batch.events[0].ok());
    ExpectErrorContains(removed_result.batch.events[0].error,
                        "BlockRemoved contains recognized key: token_ids");

    const std::string cleared = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(2);
        packer.pack("type");
        packer.pack("AllBlocksCleared");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(1);
    });
    const auto cleared_result =
        DecodeSglangEventBatch(cleared.data(), cleared.size());
    ASSERT_TRUE(cleared_result.ok) << cleared_result.error;
    EXPECT_FALSE(cleared_result.batch.events[0].ok());
    ExpectErrorContains(cleared_result.batch.events[0].error,
                        "AllBlocksCleared contains recognized key");
}

TEST(DecodeSglangEventBatch, KeepsValidSiblingsWhenOneEventIsInvalid) {
    const std::string payload = PackSglangBatch(3, [](Packer& packer) {
        PackSglangStored(packer, 5);
        packer.pack_map(2);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_size");
        packer.pack_int64(0);
        PackSglangCleared(packer);
    });

    const auto result = DecodeSglangEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(result.ok) << result.error;
    ASSERT_EQ(result.batch.events.size(), 3u);
    EXPECT_TRUE(result.batch.events[0].ok()) << result.batch.events[0].error;
    EXPECT_FALSE(result.batch.events[1].ok());
    EXPECT_TRUE(result.batch.events[2].ok()) << result.batch.events[2].error;
}

TEST(DecodeSglangEventBatch, RejectsNonPositiveBlockSizeAndUnknownType) {
    const std::string bad_size = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(6);
        packer.pack("type");
        packer.pack("BlockStored");
        packer.pack("block_hashes");
        packer.pack_array(1);
        packer.pack_int64(1);
        packer.pack("parent_block_hash");
        packer.pack_nil();
        packer.pack("token_ids");
        packer.pack_array(0);
        packer.pack("block_size");
        packer.pack_int64(0);
        packer.pack("lora_id");
        packer.pack_nil();
    });
    const auto size_result =
        DecodeSglangEventBatch(bad_size.data(), bad_size.size());
    ASSERT_TRUE(size_result.ok) << size_result.error;
    EXPECT_FALSE(size_result.batch.events[0].ok());
    ExpectErrorContains(size_result.batch.events[0].error,
                        "invalid block_size");

    const std::string unknown = PackSglangBatch(1, [](Packer& packer) {
        packer.pack_map(1);
        packer.pack("type");
        packer.pack("BlockUpdated");
    });
    const auto unknown_result =
        DecodeSglangEventBatch(unknown.data(), unknown.size());
    ASSERT_TRUE(unknown_result.ok) << unknown_result.error;
    EXPECT_FALSE(unknown_result.batch.events[0].ok());
    ExpectErrorContains(unknown_result.batch.events[0].error,
                        "unknown SGLang event type: BlockUpdated");
}

TEST(SglangObjectKeyParser, CanonicalizesPhysicalComponents) {
    const std::string hash =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    ParsedSglangObjectKey key_k;
    ParsedSglangObjectKey key_v;
    ASSERT_TRUE(
        ParseSglangObjectKey("backend_model_" + hash + "_0_k", &key_k).empty());
    ASSERT_TRUE(
        ParseSglangObjectKey("backend_model_" + hash + "_0_v", &key_v).empty());
    EXPECT_EQ(key_k.logical_key, key_v.logical_key);
    EXPECT_EQ(key_k.full_hash, hash);
    EXPECT_EQ(key_k.prefix.value, key_v.prefix.value);
    EXPECT_EQ(key_k.component_suffix, "_0_k");
    EXPECT_EQ(key_v.component_suffix, "_0_v");
}

TEST(VllmObjectKeyParser, AcceptsOptionalHexPrefixAndRejectsMalformedKeys) {
    const std::string hash = "0123456789abcdef000000000000002a";
    ParsedSglangObjectKey parsed;
    ASSERT_TRUE(ParseVllmObjectKey(
                    "model-a@tp_rank:0@pcp0@dcp0@pp_rank:0@0x" + hash, &parsed)
                    .empty());
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002aULL);

    EXPECT_FALSE(ParseVllmObjectKey("model-a@tp_rank:0@pcp0", &parsed).empty());
}

TEST(VllmObjectKeyParser, PreservesMultiSegmentCachePrefix) {
    const std::string hash = "0123456789abcdef000000000000002a";
    ParsedSglangObjectKey parsed;
    ASSERT_TRUE(
        ParseVllmObjectKey(
            "prefix-a@prefix-b@model-a@tp_rank:0@pcp0@dcp0@pp_rank:0@" + hash,
            &parsed)
            .empty());
    EXPECT_EQ(parsed.namespace_prefix, "prefix-a@prefix-b");
    EXPECT_EQ(parsed.full_hash, hash);
}

TEST(VllmObjectKeyParser, AcceptsCurrentAscendCacheMetadataLayouts) {
    const std::string hash = "0123456789abcdef000000000000002e";
    ParsedSglangObjectKey parsed;

    ASSERT_TRUE(
        ParseVllmObjectKey("model-a@pcp1@dcp2@head_or_tp_rank:3@pp_rank:0@"
                           "group:0@cache_role:kv@cache_family:default@" +
                               hash,
                           &parsed)
            .empty());
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002eULL);

    ASSERT_TRUE(
        ParseVllmObjectKey("model-a@pcp1@dcp2@head_or_tp_rank:3@group:0@"
                           "cache_role:kv@cache_family:c2@layer_id:7@" +
                               hash,
                           &parsed)
            .empty());
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002eULL);

    const std::string key =
        "model-a@dcp:2@head_or_tp_rank:3@pp_rank:0@group:0@"
        "cache_role:kv@cache_family:default@" +
        hash;
    ASSERT_TRUE(ParseVllmObjectKey(key, &parsed).empty());
    EXPECT_EQ(parsed.logical_key, key);
    EXPECT_EQ(parsed.namespace_prefix, "model-a");
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002eULL);
}

TEST(VllmObjectKeyParser, PreservesAscendModelPrefixAcrossRankLayouts) {
    const std::string hash = "0123456789abcdef000000000000002e";
    for (const auto* ranks : {"pcp1@dcp2", "pcp:1@dcp:2", "dcp:2"}) {
        SCOPED_TRACE(ranks);
        const auto key = std::string("tenant@model@v2@") + ranks +
                         "@head_or_tp_rank:3@pp_rank:0@group:0@"
                         "cache_role:kv@cache_family:default@" +
                         hash;
        ParsedSglangObjectKey parsed;
        const auto error = ParseVllmObjectKey(key, &parsed);
        EXPECT_TRUE(error.empty()) << error;
        EXPECT_EQ(parsed.namespace_prefix, "tenant@model@v2");
        EXPECT_EQ(parsed.logical_key, key);
        EXPECT_EQ(parsed.full_hash, hash);
        EXPECT_EQ(parsed.prefix.value, 46u);
    }
}

TEST(VllmObjectKeyParser, RejectsMalformedAscendRankPairs) {
    const std::string suffix =
        "@head_or_tp_rank:0@pp_rank:0@group:0@cache_role:kv@"
        "cache_family:default@0123456789abcdef";
    for (const auto* ranks :
         {"pcp0@dcp:1", "pcp:0@dcp1", "pcp:x@dcp:1", "pcp:0@dcp:-1", "dcp1"}) {
        SCOPED_TRACE(ranks);
        ParsedSglangObjectKey parsed;
        EXPECT_FALSE(
            ParseVllmObjectKey(std::string("model@") + ranks + suffix, &parsed)
                .empty());
    }
}

TEST(VllmObjectKeyParser, AcceptsAscendMetadataAcrossRankLayouts) {
    const std::string hash(64, 'a');
    for (const auto* ranks : {"pcp0@dcp0", "pcp:0@dcp:0", "dcp:0"}) {
        const auto prefix =
            std::string("model-a@") + ranks + "@head_or_tp_rank:0@pp_rank:0@";
        for (const auto& tail : {
                 "group:1@cache_role:kv@cache_family:default@" + hash,
                 "group:0@cache_role:mtp@cache_family:default@" + hash,
                 "group:0@cache_role:kv@cache_family:c2@" + hash,
                 "group:0@cache_role:kv@cache_family:default@layer_id:1@" +
                     hash,
                 "group:0@cache_role:kv@cache_family:default@" + hash + "@1",
             }) {
            SCOPED_TRACE(prefix + tail);
            ParsedSglangObjectKey parsed;
            ASSERT_TRUE(ParseVllmObjectKey(prefix + tail, &parsed).empty());
            EXPECT_EQ(parsed.full_hash, hash);
            EXPECT_EQ(parsed.logical_key, prefix + tail);
        }
        for (const auto* invalid :
             {"group:x@", "cache_role:@", "cache_family:@", "layer_id:-1@"}) {
            SCOPED_TRACE(prefix + invalid);
            ParsedSglangObjectKey parsed;
            EXPECT_FALSE(
                ParseVllmObjectKey(prefix + invalid + hash, &parsed).empty());
        }
    }
}

TEST(VllmObjectKeyParser, AcceptsCompactAscendLayerwiseLayouts) {
    const std::string hash = "0123456789abcdef000000000000002f";
    ParsedSglangObjectKey parsed;

    ASSERT_TRUE(ParseVllmObjectKey("model-a@" + hash + "@3", &parsed).empty());
    EXPECT_EQ(parsed.namespace_prefix, "model-a");
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002fULL);

    ASSERT_TRUE(
        ParseVllmObjectKey("model-a@7@" + hash + "@3", &parsed).empty());
    EXPECT_EQ(parsed.namespace_prefix, "model-a@7");
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 0x000000000000002fULL);
}

TEST(VllmObjectKeyParser, AcceptsHybridLayerwiseGroupAndRankNamespaces) {
    const auto head = "model-a@mooncake_hybrid_v1:" + std::string(64, 'a');
    const std::string hash = "0123456789abcdef000000000000002f";
    ParsedSglangObjectKey parsed;
    ASSERT_TRUE(
        ParseVllmObjectKey(head + "@group:2@block:128@" + hash + "@3", &parsed)
            .empty());
    EXPECT_EQ(parsed.full_hash, hash);
    EXPECT_EQ(parsed.prefix.value, 47u);
    for (const auto& tail : {"@group:2@block:0@", "@group:-1@block:128@"})
        EXPECT_FALSE(
            ParseVllmObjectKey(head + tail + hash + "@3", &parsed).empty());
    EXPECT_FALSE(
        ParseVllmObjectKey(head + "@group:2@block:128@" + hash + "@-1", &parsed)
            .empty());
}

TEST(VllmObjectKeyParser, RejectsMalformedNumericMetadata) {
    const std::string hash = "0123456789abcdef000000000000002e";
    ParsedSglangObjectKey parsed;
    const std::array<std::string, 6> malformed = {
        "model-a@pcp-x@dcp0@head_or_tp_rank:0@pp_rank:0@" + hash,
        "model-a@pcp0@dcp-1@head_or_tp_rank:0@pp_rank:0@" + hash,
        "model-a@pcp0@dcp0@head_or_tp_rank:x@pp_rank:0@" + hash,
        "model-a@pcp0@dcp0@head_or_tp_rank:0@pp_rank:-1@" + hash,
        "model-a@pcp0@dcp0@head_or_tp_rank:0@group:x@" + hash,
        "model-a@pcp0@dcp0@head_or_tp_rank:0@layer_id:x@" + hash,
    };
    for (const auto& key : malformed) {
        SCOPED_TRACE(key);
        EXPECT_FALSE(ParseVllmObjectKey(key, &parsed).empty());
    }
}

template <typename PackEvents>
std::string PackMemcacheBatch(uint32_t event_count, PackEvents pack_events,
                              bool include_extra_top_key = false) {
    std::stringstream buffer;
    Packer packer(buffer);
    packer.pack_map(include_extra_top_key ? 2 : 1);
    if (include_extra_top_key) {
        packer.pack("schema_version");
        packer.pack(1);
    }
    packer.pack("events");
    packer.pack_array(event_count);
    pack_events(packer);
    return buffer.str();
}

void PackMemcacheCommonFields(Packer& packer, uint64_t event_id,
                              int64_t timestamp, const char* event_type,
                              const char* tenant_id = "default",
                              const char* backend_id = "10.0.0.1",
                              const char* medium = "cpu",
                              std::optional<int64_t> dp_rank = std::nullopt) {
    packer.pack("event_id");
    packer.pack(event_id);
    packer.pack("timestamp");
    packer.pack(timestamp);
    packer.pack("event_type");
    packer.pack(event_type);
    packer.pack("model_name");
    packer.pack("qwen2.5");
    packer.pack("block_size");
    packer.pack(16);
    packer.pack("additional_salt");
    packer.pack_nil();
    packer.pack("lora_name");
    packer.pack_nil();
    packer.pack("tenant_id");
    packer.pack(tenant_id);
    packer.pack("medium");
    if (medium != nullptr) {
        packer.pack(medium);
    } else {
        packer.pack_nil();
    }
    packer.pack("backend_id");
    packer.pack(backend_id);
    packer.pack("dp_rank");
    if (dp_rank.has_value()) {
        packer.pack(*dp_rank);
    } else {
        packer.pack_nil();
    }
}

TEST(MemcacheDecoderTest, DecodesStoredRemovedClearedWithUint64AndNilDpRank) {
    const std::string payload = PackMemcacheBatch(
        3,
        [](Packer& packer) {
            // Event 0: stored with uint64 seq_hashes, nil dp_rank, empty tenant
            packer.pack_map(16);
            PackMemcacheCommonFields(packer, 0, 1700000000001LL, "stored", "",
                                     "10.0.0.1", "cpu", std::nullopt);
            packer.pack("seq_hashes");
            packer.pack_array(1);
            packer.pack(kProjectedHash);
            packer.pack("object_keys");
            packer.pack_array(1);
            packer.pack("qwen2.5@0123456789abcdef18191a1b1c1d1e1f@0");
            packer.pack("base_block_idx");
            packer.pack_nil();
            packer.pack("parent_hash");
            packer.pack_nil();
            packer.pack("token_ids");
            packer.pack_nil();

            // Event 1: removed with distinct timestamp, empty backend_id,
            // explicit dp_rank, and unknown future field
            packer.pack_map(15);
            PackMemcacheCommonFields(packer, 1, 1700000000099LL, "removed",
                                     "tenant-a", "", "disk", 2);
            packer.pack("seq_hashes");
            packer.pack_array(0);
            packer.pack("object_keys");
            packer.pack_array(1);
            packer.pack("qwen2.5@partial@req1@0@4@128@0");
            packer.pack("base_block_idx");
            packer.pack_nil();
            packer.pack("future_field");
            packer.pack("ignored");

            // Event 2: cleared with nil medium
            packer.pack_map(11);
            PackMemcacheCommonFields(packer, 2, 1700000000250LL, "cleared",
                                     "default", "10.0.0.2", nullptr,
                                     std::nullopt);
        },
        /*include_extra_top_key=*/true);

    const auto decoded =
        DecodeMemcacheEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(decoded.ok) << decoded.error;
    ASSERT_EQ(decoded.batch.events.size(), 3u);

    ASSERT_TRUE(decoded.batch.events[0].ok()) << decoded.batch.events[0].error;
    const auto& stored =
        std::get<MemcacheStoredEvent>(*decoded.batch.events[0].event);
    EXPECT_EQ(stored.fields.event_id, 0u);
    EXPECT_EQ(stored.fields.timestamp_milliseconds, 1700000000001LL);
    EXPECT_EQ(stored.fields.tenant_id, "default");
    EXPECT_EQ(stored.fields.backend_id, "10.0.0.1");
    EXPECT_EQ(stored.fields.medium, "cpu");
    EXPECT_FALSE(stored.fields.data_parallel_rank.has_value());
    EXPECT_FALSE(stored.object.group_id.has_value());
    ASSERT_EQ(stored.object.seq_hashes.size(), 1u);
    EXPECT_EQ(stored.object.seq_hashes[0], kProjectedHash);
    ASSERT_EQ(stored.object.object_keys.size(), 1u);
    EXPECT_EQ(stored.object.object_keys[0],
              "qwen2.5@0123456789abcdef18191a1b1c1d1e1f@0");

    ASSERT_TRUE(decoded.batch.events[1].ok()) << decoded.batch.events[1].error;
    const auto& removed =
        std::get<MemcacheRemovedEvent>(*decoded.batch.events[1].event);
    EXPECT_EQ(removed.fields.timestamp_milliseconds, 1700000000099LL);
    EXPECT_EQ(removed.fields.tenant_id, "tenant-a");
    EXPECT_EQ(removed.fields.backend_id, "");
    EXPECT_EQ(removed.fields.data_parallel_rank, 2);
    EXPECT_TRUE(removed.object.seq_hashes.empty());
    ASSERT_EQ(removed.object.object_keys.size(), 1u);

    ASSERT_TRUE(decoded.batch.events[2].ok()) << decoded.batch.events[2].error;
    const auto& cleared =
        std::get<MemcacheClearedEvent>(*decoded.batch.events[2].event);
    EXPECT_EQ(cleared.fields.timestamp_milliseconds, 1700000000250LL);
    EXPECT_EQ(cleared.fields.backend_id, "10.0.0.2");
    EXPECT_FALSE(cleared.fields.medium.has_value());
}

TEST(MemcacheDecoderTest, DecodesHexStringSeqHashesAndParentHash) {
    const std::string full_hex =
        "000102030405060708090a0b0c0d0e0f101112131415161718191A1B1C1D1E1F";
    const std::string payload = PackMemcacheBatch(1, [&](Packer& packer) {
        packer.pack_map(15);
        PackMemcacheCommonFields(packer, 7, 1700000000500LL, "stored");
        packer.pack("seq_hashes");
        packer.pack_array(3);
        packer.pack(full_hex);
        packer.pack("0x" + full_hex);
        packer.pack("0X1a2b");
        packer.pack("object_keys");
        packer.pack_array(1);
        packer.pack("qwen2.5@" + full_hex + "@0");
        packer.pack("parent_hash");
        packer.pack("0x0000000000000042");
        packer.pack("token_ids");
        packer.pack_array(2);
        packer.pack(10);
        packer.pack(20);
    });

    const auto decoded =
        DecodeMemcacheEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(decoded.ok) << decoded.error;
    ASSERT_EQ(decoded.batch.events.size(), 1u);
    ASSERT_TRUE(decoded.batch.events[0].ok()) << decoded.batch.events[0].error;
    const auto& stored =
        std::get<MemcacheStoredEvent>(*decoded.batch.events[0].event);
    ASSERT_EQ(stored.object.seq_hashes.size(), 3u);
    EXPECT_EQ(stored.object.seq_hashes[0], kProjectedHash);
    EXPECT_EQ(stored.object.seq_hashes[1], kProjectedHash);
    EXPECT_EQ(stored.object.seq_hashes[2], 0x1a2bULL);
    EXPECT_EQ(stored.parent_hash, 0x42ULL);
    ASSERT_TRUE(stored.token_ids.has_value());
    EXPECT_EQ(*stored.token_ids, (std::vector<int32_t>{10, 20}));
}

TEST(MemcacheDecoderTest, IsolatesMalformedEventsAndPreservesValidSiblings) {
    const std::string payload = PackMemcacheBatch(6, [](Packer& packer) {
        // 0: unknown event_type
        packer.pack_map(11);
        PackMemcacheCommonFields(packer, 1, 100, "evicted");
        // 1: valid stored
        packer.pack_map(13);
        PackMemcacheCommonFields(packer, 2, 101, "stored");
        packer.pack("seq_hashes");
        packer.pack_array(1);
        packer.pack(kProjectedHash);
        packer.pack("object_keys");
        packer.pack_array(1);
        packer.pack("qwen2.5@0123456789abcdef18191a1b1c1d1e1f@0");
        // 2: bad hex in seq_hashes
        packer.pack_map(13);
        PackMemcacheCommonFields(packer, 3, 102, "stored");
        packer.pack("seq_hashes");
        packer.pack_array(1);
        packer.pack("not-hex!");
        packer.pack("object_keys");
        packer.pack_array(1);
        packer.pack("qwen2.5@0123456789abcdef18191a1b1c1d1e1f@0");
        // 3: negative dp_rank
        packer.pack_map(11);
        PackMemcacheCommonFields(packer, 4, 103, "cleared", "default",
                                 "10.0.0.1", "cpu", -1);
        // 4: cleared with object-only key
        packer.pack_map(12);
        PackMemcacheCommonFields(packer, 5, 104, "cleared");
        packer.pack("object_keys");
        packer.pack_array(1);
        packer.pack("k");
        // 5: valid cleared
        packer.pack_map(11);
        PackMemcacheCommonFields(packer, 6, 105, "cleared");
    });

    const auto decoded =
        DecodeMemcacheEventBatch(payload.data(), payload.size());
    ASSERT_TRUE(decoded.ok) << decoded.error;
    ASSERT_EQ(decoded.batch.events.size(), 6u);
    EXPECT_FALSE(decoded.batch.events[0].ok());
    EXPECT_TRUE(decoded.batch.events[1].ok());
    EXPECT_FALSE(decoded.batch.events[2].ok());
    EXPECT_FALSE(decoded.batch.events[3].ok());
    EXPECT_FALSE(decoded.batch.events[4].ok());
    EXPECT_TRUE(decoded.batch.events[5].ok());
}

TEST(MemcacheDecoderTest, RejectsInvalidEnvelopes) {
    // Array envelope (Mooncake/vLLM style)
    {
        std::stringstream buf;
        Packer p(buf);
        p.pack_array(3);
        p.pack(100);
        p.pack_array(0);
        p.pack_nil();
        const auto s = buf.str();
        EXPECT_FALSE(DecodeMemcacheEventBatch(s.data(), s.size()).ok);
    }
    // Map missing "events"
    {
        std::stringstream buf;
        Packer p(buf);
        p.pack_map(1);
        p.pack("other");
        p.pack_array(0);
        const auto s = buf.str();
        EXPECT_FALSE(DecodeMemcacheEventBatch(s.data(), s.size()).ok);
    }
    // Non-array "events"
    {
        std::stringstream buf;
        Packer p(buf);
        p.pack_map(1);
        p.pack("events");
        p.pack_map(0);
        const auto s = buf.str();
        EXPECT_FALSE(DecodeMemcacheEventBatch(s.data(), s.size()).ok);
    }
    // Trailing bytes after valid map
    {
        std::string s = PackMemcacheBatch(0, [](Packer&) {});
        s.push_back('\x00');
        EXPECT_FALSE(DecodeMemcacheEventBatch(s.data(), s.size()).ok);
    }
    // Empty payload
    EXPECT_FALSE(DecodeMemcacheEventBatch("", 0).ok);
}

TEST(MemcacheObjectKeyParser, ParsesPoolKeyLayerPoolKeyAndLegacyKeys) {
    const std::string hash =
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    // Whole-block PoolKey (@dcp:<N> without @pcp)
    {
        const auto res = ParseMemcacheObjectKey(
            "qwen2.5@dcp:0@head_or_tp_rank:1@pp_rank:0@group:0@"
            "cache_role:kv@cache_family:default@" +
            hash);
        ASSERT_EQ(res.status, MemcacheKeyParseStatus::kOk) << res.error;
        EXPECT_EQ(res.parsed.full_hash, hash);
        EXPECT_EQ(res.parsed.prefix.value, kProjectedHash);
    }

    // LayerPoolKey (@layer_id:<N>, no @pp_rank)
    {
        const auto res = ParseMemcacheObjectKey(
            "qwen2.5@dcp:2@head_or_tp_rank:3@group:0@cache_role:kv@"
            "cache_family:default@layer_id:15@" +
            hash);
        ASSERT_EQ(res.status, MemcacheKeyParseStatus::kOk) << res.error;
        EXPECT_EQ(res.parsed.full_hash, hash);
        EXPECT_EQ(res.parsed.prefix.value, kProjectedHash);
    }

    // Colon-labelled @pcp:<N>@dcp:<N> preserves model namespace_prefix
    {
        const auto res = ParseMemcacheObjectKey(
            "tenant@qwen2.5@pcp:1@dcp:2@head_or_tp_rank:0@pp_rank:0@group:0@"
            "cache_role:kv@cache_family:default@" +
            hash);
        ASSERT_EQ(res.status, MemcacheKeyParseStatus::kOk) << res.error;
        EXPECT_EQ(res.parsed.namespace_prefix, "tenant@qwen2.5");
        EXPECT_EQ(res.parsed.full_hash, hash);
        EXPECT_EQ(res.parsed.prefix.value, kProjectedHash);
    }

    // Legacy @pcp<N>@dcp<N> fallback
    {
        const auto res = ParseMemcacheObjectKey(
            "qwen2.5@pcp1@dcp2@head_or_tp_rank:0@pp_rank:0@group:0@"
            "cache_role:kv@cache_family:default@" +
            hash);
        ASSERT_EQ(res.status, MemcacheKeyParseStatus::kOk) << res.error;
        EXPECT_EQ(res.parsed.full_hash, hash);
        EXPECT_EQ(res.parsed.prefix.value, kProjectedHash);
    }
}

TEST(MemcacheObjectKeyParser, ParsesGvaKeysWithGroupPpAndCpSuffixes) {
    const std::string hash =
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const std::string layout_digest(64, 'f');

    const std::vector<std::string> keys = {
        "qwen2.5@" + hash + "@0",
        "qwen2.5@1@" + hash + "@3",
        "qwen2.5@pp2@" + hash + "@0",
        "qwen2.5@1@pp2@" + hash + "@3",
        "qwen2.5@" + hash + "@0@layout:memcache-cp-v2:" + layout_digest,
        "qwen2.5@1@pp2@" + hash + "@3@layout:memcache-cp-v2:" + layout_digest +
            "@pcp_size:2@pcp_rank:1",
        "qwen2.5@1@pp2@" + hash + "@3@layout:memcache-cp-v2:" + layout_digest +
            "@dcp_size:4@dcp_rank:2",
        "qwen2.5@1@pp2@" + hash + "@3@layout:memcache-cp-v2:" + layout_digest +
            "@pcp_size:2@pcp_rank:1@dcp_size:4@dcp_rank:2",
    };

    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        const auto res = ParseMemcacheObjectKey(key);
        ASSERT_EQ(res.status, MemcacheKeyParseStatus::kOk) << res.error;
        EXPECT_EQ(res.parsed.full_hash, hash);
        EXPECT_EQ(res.parsed.prefix.value, kProjectedHash);
    }
}

TEST(MemcacheObjectKeyParser,
     IgnoresPartialKeysAndRejectsMalformedOrConflicts) {
    const std::string hash =
        "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";

    // Request-private @partial@ keys are silently ignored.
    EXPECT_EQ(ParseMemcacheObjectKey("qwen2.5@partial@req1@0@4@128@0").status,
              MemcacheKeyParseStatus::kIgnored);
    EXPECT_EQ(ParseMemcacheObjectKey("qwen2.5@partial@req1@0@4@128@pp1@0@"
                                     "layout:ns@dcp_size:2@dcp_rank:0")
                  .status,
              MemcacheKeyParseStatus::kIgnored);

    // Malformed keys return kError.
    const std::vector<std::string> malformed = {
        "",
        "@" + hash + "@0",
        "qwen2.5@not-a-hash@0",
        "qwen2.5@" + hash + "@rankx",
        "qwen2.5@dcp:x@head_or_tp_rank:0@" + hash,
        "qwen2.5@pcp:x@dcp:0@head_or_tp_rank:0@" + hash,
        "qwen2.5@pcp0@dcp:1@head_or_tp_rank:0@" + hash,
        "qwen2.5@dcp:0@head_or_tp_rank:0@layer_id:x@" + hash,
        "qwen2.5@" + hash + "@0@dcp_size:0@dcp_rank:0",
        "qwen2.5@" + hash + "@0@pcp_size:2",
        "qwen2.5@" + hash + "@0@dcp_rank:0",
        "qwen2.5@group:0@" + hash + "@0",
    };
    for (const auto& key : malformed) {
        SCOPED_TRACE(key);
        const auto res = ParseMemcacheObjectKey(key);
        EXPECT_EQ(res.status, MemcacheKeyParseStatus::kError);
        EXPECT_FALSE(res.error.empty());
    }

    // seq_hashes cross-check accepts empty or matching, rejects conflict or
    // mismatched cardinality.
    const mooncake::conductor::prefixindex::ProjectedPrefix prefix{
        kProjectedHash};
    EXPECT_EQ(ValidateMemcacheSeqHash({}, 0, 1, prefix), "");
    EXPECT_EQ(ValidateMemcacheSeqHash({kProjectedHash}, 0, 1, prefix), "");
    EXPECT_FALSE(
        ValidateMemcacheSeqHash({kProjectedHash + 1}, 0, 1, prefix).empty());
    EXPECT_FALSE(
        ValidateMemcacheSeqHash({kProjectedHash, kProjectedHash}, 0, 1, prefix)
            .empty());
}

}  // namespace
