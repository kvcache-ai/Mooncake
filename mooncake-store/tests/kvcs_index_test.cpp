#include "kvcs_index.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <limits>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <unordered_set>

namespace mooncake {
namespace {

const TenantId kTenant{"tenant-a"};
const TenantId kOtherTenant{"tenant-b"};
const std::string kBackend = "backend-a";
const std::string kOtherBackend = "backend-b";

std::vector<std::string> MakeKeys(size_t count,
                                  const std::string& prefix = "key-") {
    std::vector<std::string> keys;
    keys.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(prefix + std::to_string(i));
    }
    return keys;
}

std::unordered_set<std::string> ScanAll(const KvcsIndex& index,
                                        const TenantId& tenant,
                                        const std::string& backend,
                                        size_t limit) {
    KvcsIndex::Cursor cursor;
    std::unordered_set<std::string> keys;
    const size_t max_calls = index.Size() + 2;
    for (size_t call = 0; call < max_calls; ++call) {
        const auto items = index.Scan(tenant, backend, cursor, limit);
        EXPECT_LE(items.size(), limit);
        if (items.empty()) {
            return keys;
        }
        for (const auto& item : items) {
            EXPECT_TRUE(keys.insert(item.key).second);
            EXPECT_GT(item.entry.object_size, 0);
            EXPECT_GT(item.entry.registration_seq, 0);
        }
    }
    ADD_FAILURE() << "Scan did not finish";
    return keys;
}

TEST(KvcsIndexTest, DuplicatePrefixesStillRespectTheWireByteBudget) {
    KvcsIndex index;
    const std::vector<std::string> prefixes(1025, std::string(1024, 'p'));
    const auto result = index.RegisterKeyPrefixes(kTenant, kBackend, prefixes);
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    const std::vector<std::string> valid{prefixes.front()};
    EXPECT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, valid));
}

TEST(KvcsIndexTest, EntryStoresLayoutInTwentyFourBytes) {
    EXPECT_EQ(sizeof(KvcsIndexEntry), 24);
    EXPECT_TRUE(std::is_trivially_copyable_v<KvcsIndexEntry>);
    EXPECT_THROW(KvcsIndex(0), std::invalid_argument);
}

TEST(KvcsIndexTest, RegistersCompactLayoutsAndRejectsInvalidBatches) {
    KvcsIndex index;
    const std::array<std::string, 3> keys{"inline", "sharded", "unknown"};
    const std::array<uint64_t, 3> sizes{3, 17, 8};
    const std::array<uint64_t, 3> invalid_chunks{3, 18, 0};
    EXPECT_FALSE(
        index.Register(kTenant, kBackend, keys, sizes, invalid_chunks));
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    const std::array<uint64_t, 3> chunks{3, 4, 0};
    const auto registered =
        index.Register(kTenant, kBackend, keys, sizes, chunks);
    ASSERT_TRUE(registered);
    const auto looked_up = index.Lookup(kTenant, kBackend, keys);
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(looked_up[i]);
        EXPECT_EQ(looked_up[i]->object_size, sizes[i]);
        EXPECT_EQ(looked_up[i]->chunk_size, chunks[i]);
        EXPECT_EQ(looked_up[i]->registration_seq,
                  (*registered)[i].registration_seq);
    }
}

TEST(KvcsIndexTest, TenantAndBackendIsolation) {
    KvcsIndex index;
    const std::vector<std::string> keys{"same-key"};
    const std::vector<uint64_t> sizes{10};
    const std::vector<uint64_t> other_sizes{20};
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    ASSERT_TRUE(index.BindTenant(kTenant, kBackend));
    ASSERT_TRUE(index.BindTenant(kTenant, kBackend));
    const auto rebound = index.BindTenant(kTenant, kOtherBackend);
    ASSERT_FALSE(rebound);
    EXPECT_EQ(rebound.error(), ErrorCode::INVALID_PARAMS);
    const auto first = index.Register(kTenant, kBackend, keys, sizes);
    const auto second =
        index.Register(kOtherTenant, kOtherBackend, keys, other_sizes);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_GT(second->front().registration_seq,
              first->front().registration_seq);
    EXPECT_EQ(index.Size(), 2);
    EXPECT_EQ(index.BackendForTenant(kTenant), kBackend);
    EXPECT_EQ(index.BackendForTenant(kOtherTenant), kOtherBackend);
    EXPECT_EQ(index.Lookup(kTenant, kBackend, keys).front()->object_size, 10);
    EXPECT_EQ(
        index.Lookup(kOtherTenant, kOtherBackend, keys).front()->object_size,
        20);
    EXPECT_FALSE(index.Lookup(kTenant, kOtherBackend, keys).front());
    EXPECT_FALSE(index.Lookup(kOtherTenant, kBackend, keys).front());
    EXPECT_FALSE(index.Lookup(TenantId{"unknown"}, kBackend, keys).front());
    const auto rejected =
        index.Register(kTenant, kOtherBackend, keys, other_sizes);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    const std::vector<KvcsIndexItem> items{{keys[0], first->front()}};
    EXPECT_EQ(
        index.RemoveIfUnchanged(kTenant, kOtherBackend, index.Epoch(), items),
        0);
    EXPECT_EQ(index.RemoveIfUnchanged(kOtherTenant, kOtherBackend,
                                      index.Epoch(), items),
              0);
    KvcsIndex::Cursor cursor;
    EXPECT_TRUE(index.Scan(kTenant, kOtherBackend, cursor, 10).empty());
    EXPECT_EQ(index.Size(), 2);
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 1).size(), 1);
    EXPECT_EQ(ScanAll(index, kOtherTenant, kOtherBackend, 1).size(), 1);
}

TEST(KvcsIndexTest, ValidatesEntireBatchBeforeWritingOrBinding) {
    KvcsIndex index;
    const std::vector<std::string> keys{"existing", "new"};
    const std::vector<uint64_t> short_sizes{1};
    const auto unbound = index.Register(kTenant, kBackend, keys, short_sizes);
    ASSERT_FALSE(unbound);
    EXPECT_EQ(unbound.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.Size(), 0);
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    const auto original = index.Register(kTenant, kBackend,
                                         std::span(keys).first(1), short_sizes);
    ASSERT_TRUE(original);
    const std::vector<uint64_t> zero_sizes{2, 0};
    for (const auto& sizes : {short_sizes, zero_sizes}) {
        const auto result = index.Register(kTenant, kBackend, keys, sizes);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        const auto found = index.Lookup(kTenant, kBackend, keys);
        ASSERT_TRUE(found[0]);
        EXPECT_EQ(found[0]->object_size, 1);
        EXPECT_EQ(found[0]->registration_seq,
                  original->front().registration_seq);
        EXPECT_FALSE(found[1]);
        EXPECT_EQ(index.Size(), 1);
    }
    const std::vector<uint64_t> long_sizes{2, 3};
    const auto too_many_sizes =
        index.Register(kTenant, kBackend, std::span(keys).first(1), long_sizes);
    ASSERT_FALSE(too_many_sizes);
    EXPECT_EQ(too_many_sizes.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(index.Size(), 1);
    EXPECT_TRUE(index.Register(kTenant, kBackend, {}, {}));
    EXPECT_TRUE(index.Lookup(kTenant, kBackend, {}).empty());
    EXPECT_FALSE(index.BindTenant(kTenant, ""));
    EXPECT_FALSE(index.BindTenant(TenantId{"_invalid"}, kBackend));
}

TEST(KvcsIndexTest, ReregistrationRefreshesTokenAndRejectsStaleDeletion) {
    KvcsIndex index;
    const std::vector<std::string> keys{"key"};
    const std::vector<uint64_t> sizes{10};
    const std::vector<uint64_t> new_sizes{20};
    const auto first = index.Register(kTenant, kBackend, keys, sizes);
    const auto second = index.Register(kTenant, kBackend, keys, new_sizes);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    EXPECT_GT(second->front().registration_seq,
              first->front().registration_seq);
    EXPECT_EQ(index.Size(), 1);
    const std::vector<KvcsIndexItem> stale{{keys[0], first->front()}};
    const std::vector<KvcsIndexItem> current{{keys[0], second->front()},
                                             {keys[0], second->front()}};
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), stale),
              0);
    const auto found = index.Lookup(kTenant, kBackend, keys);
    ASSERT_TRUE(found[0]);
    EXPECT_EQ(found[0]->object_size, 20);
    EXPECT_EQ(found[0]->registration_seq, second->front().registration_seq);
    EXPECT_EQ(
        index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), current), 1);
    EXPECT_EQ(index.Size(), 0);
    EXPECT_FALSE(index.Lookup(kTenant, kBackend, keys)[0]);
    const auto third = index.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(third);
    EXPECT_GT(third->front().registration_seq,
              second->front().registration_seq);
    EXPECT_EQ(
        index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), current), 0);
}

TEST(KvcsIndexTest, DuplicateKeysReceiveDistinctGlobalSequences) {
    KvcsIndex index;
    const std::vector<std::string> keys{"key", "key", "other"};
    const std::vector<uint64_t> sizes{1, 2, 3};
    const auto entries = index.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(entries);
    ASSERT_EQ(entries->size(), 3);
    EXPECT_GT((*entries)[0].registration_seq, 0);
    EXPECT_GT((*entries)[1].registration_seq, (*entries)[0].registration_seq);
    EXPECT_GT((*entries)[2].registration_seq, (*entries)[1].registration_seq);
    EXPECT_EQ(index.Size(), 2);
    const auto lookup = index.Lookup(kTenant, kBackend, keys);
    ASSERT_TRUE(lookup[0]);
    ASSERT_TRUE(lookup[1]);
    EXPECT_EQ(lookup[0]->registration_seq, (*entries)[1].registration_seq);
    EXPECT_EQ(lookup[1]->object_size, 2);
}

TEST(KvcsIndexTest, OldEpochCannotDeleteAfterRestartWithReusedSequence) {
    KvcsIndex previous;
    KvcsIndex restarted;
    EXPECT_NE(previous.Epoch(), restarted.Epoch());
    const std::vector<std::string> keys{"key"};
    const std::vector<uint64_t> sizes{10};
    const auto old = previous.Register(kTenant, kBackend, keys, sizes);
    const auto current = restarted.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(old);
    ASSERT_TRUE(current);
    ASSERT_EQ(old->front().registration_seq, current->front().registration_seq);
    const std::vector<KvcsIndexItem> items{{keys[0], old->front()}};
    EXPECT_EQ(
        restarted.RemoveIfUnchanged(kTenant, kBackend, previous.Epoch(), items),
        0);
    EXPECT_EQ(restarted.Size(), 1);
    EXPECT_EQ(restarted.RemoveIfUnchanged(kTenant, kBackend, restarted.Epoch(),
                                          items),
              1);
}

TEST(KvcsIndexTest, ExplicitRemoveAndClearAreTenantLocal) {
    KvcsIndex index;
    const auto keys = MakeKeys(2000);
    const std::vector<uint64_t> sizes(keys.size(), 10);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
    ASSERT_TRUE(index.Register(kOtherTenant, kBackend, keys, sizes));
    const std::vector<std::string> removed{keys[0], keys[0], "missing"};
    EXPECT_EQ(index.Remove(kTenant, removed), 1);
    EXPECT_EQ(index.Remove(kTenant, removed), 0);
    EXPECT_EQ(index.Remove(TenantId{"unknown"}, removed), 0);
    EXPECT_EQ(index.Clear(kTenant), keys.size() - 1);
    EXPECT_EQ(index.Clear(kTenant), 0);
    EXPECT_EQ(index.Clear(TenantId{"unknown"}), 0);
    EXPECT_EQ(index.Size(), keys.size());
    EXPECT_EQ(index.BackendForTenant(kTenant), kBackend);
    EXPECT_FALSE(index.BindTenant(kTenant, kOtherBackend));
    EXPECT_EQ(ScanAll(index, kOtherTenant, kBackend, 13).size(), keys.size());
    auto tenants = index.Tenants();
    std::sort(tenants.begin(), tenants.end());
    auto expected = std::vector<TenantId>{kTenant, kOtherTenant};
    std::sort(expected.begin(), expected.end());
    EXPECT_EQ(tenants, expected);
}

TEST(KvcsIndexTest, PreservesArbitraryLogicalKeyBytes) {
    KvcsIndex index(1);
    std::string all_bytes;
    for (unsigned i = 0; i < 256; ++i) {
        all_bytes.push_back(static_cast<char>(i));
    }
    const std::vector<std::string> keys{
        "", "key", std::string("key\0suffix", 10), "a/b:c", all_bytes};
    const std::vector<uint64_t> sizes{1, 2, 3, 4, 5};
    const auto registered = index.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(registered);
    const auto found = index.Lookup(kTenant, kBackend, keys);
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(found[i]);
        EXPECT_EQ(found[i]->object_size, sizes[i]);
        EXPECT_EQ(found[i]->registration_seq,
                  (*registered)[i].registration_seq);
    }
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 1),
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
}

TEST(KvcsIndexTest, BatchedScanCoversStableTablesWithoutStarvation) {
    for (const size_t shards : {size_t{1}, KvcsIndex::kShardCount}) {
        KvcsIndex index(shards);
        const auto keys = MakeKeys(2500);
        const std::vector<uint64_t> sizes(keys.size(), 10);
        ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
        const std::unordered_set<std::string> expected(keys.begin(),
                                                       keys.end());
        for (const size_t limit : {1, 7, 257, 5000}) {
            EXPECT_EQ(ScanAll(index, kTenant, kBackend, limit), expected);
        }
        KvcsIndex::Cursor cursor;
        EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 0).empty());
        EXPECT_EQ(cursor.shard, 0);
        EXPECT_EQ(index.Scan(kTenant, kBackend, cursor, 1).size(), 1);
        cursor.shard = std::numeric_limits<size_t>::max();
        EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 1).empty());
    }
}

TEST(KvcsIndexTest, ScanCanDeleteEveryReturnedBatch) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(1000);
    const std::vector<uint64_t> sizes(keys.size(), 10);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
    KvcsIndex::Cursor cursor;
    std::unordered_set<std::string> scanned;
    for (size_t call = 0; call <= keys.size(); ++call) {
        const auto items = index.Scan(kTenant, kBackend, cursor, 3);
        if (items.empty()) {
            break;
        }
        for (const auto& item : items) {
            EXPECT_TRUE(scanned.insert(item.key).second);
        }
        EXPECT_EQ(
            index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), items),
            items.size());
    }
    EXPECT_EQ(scanned.size(), keys.size());
    EXPECT_EQ(index.Size(), 0);
}

TEST(KvcsIndexTest, ClearEndsActiveShardAndResetStartsFreshSweep) {
    KvcsIndex index(1);
    const auto original = MakeKeys(100);
    ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                               std::vector<uint64_t>(original.size(), 10)));
    KvcsIndex::Cursor cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 7).size(), 7);
    EXPECT_EQ(index.Clear(kTenant), original.size());
    const auto keys = MakeKeys(8192, "replacement-");
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 20)));
    EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 17).empty());
    EXPECT_EQ(cursor.shard, 1);
    cursor = {};
    const auto first = index.Scan(kTenant, kBackend, cursor, 17);
    ASSERT_EQ(first.size(), 17);
    EXPECT_EQ(first.front().key, keys.front());
    cursor = {};
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 23),
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
}

TEST(KvcsIndexTest, ScanCoversOriginalKeysOnceDespiteRehashAndDeletedNext) {
    for (const bool delete_next : {false, true}) {
        KvcsIndex index(1);
        const auto original = MakeKeys(100);
        ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                                   std::vector<uint64_t>(original.size(), 10)));
        KvcsIndex::Cursor cursor;
        std::unordered_set<std::string> scanned;
        const auto first = index.Scan(kTenant, kBackend, cursor, 7);
        ASSERT_EQ(first.size(), 7);
        for (const auto& item : first) {
            EXPECT_TRUE(scanned.insert(item.key).second);
        }
        if (delete_next) {
            EXPECT_EQ(index.Remove(kTenant, std::span(original).subspan(7, 1)),
                      1);
        }
        const auto added = MakeKeys(8192, "added-");
        ASSERT_TRUE(index.Register(kTenant, kBackend, added,
                                   std::vector<uint64_t>(added.size(), 20)));
        bool finished = false;
        for (size_t call = 0; call < original.size(); ++call) {
            const auto items = index.Scan(kTenant, kBackend, cursor, 17);
            EXPECT_LE(items.size(), 17);
            if (items.empty()) {
                finished = true;
                break;
            }
            for (const auto& item : items) {
                EXPECT_TRUE(scanned.insert(item.key).second);
                EXPECT_EQ(item.entry.object_size, 10);
            }
        }
        EXPECT_TRUE(finished);
        std::unordered_set<std::string> expected(original.begin(),
                                                 original.end());
        if (delete_next) {
            expected.erase(original[7]);
        }
        EXPECT_EQ(scanned, expected);
        EXPECT_EQ(ScanAll(index, kTenant, kBackend, 23).size(), index.Size());
    }
}

TEST(KvcsIndexTest, EachShardFreezesItsBoundaryWhenEntered) {
    constexpr size_t kShards = 4;
    KvcsIndex index(kShards);
    const auto original = MakeKeys(512);
    ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                               std::vector<uint64_t>(original.size(), 10)));
    KvcsIndex::Cursor cursor;
    const auto first = index.Scan(kTenant, kBackend, cursor, 1);
    ASSERT_EQ(first.size(), 1);
    ASSERT_EQ(cursor.shard, 0);
    std::unordered_set<std::string> scanned{first.front().key};
    const auto added = MakeKeys(2048, "added-");
    ASSERT_TRUE(index.Register(kTenant, kBackend, added,
                               std::vector<uint64_t>(added.size(), 20)));
    std::unordered_set<std::string> expected(original.begin(), original.end());
    for (const auto& key : added) {
        if (std::hash<std::string>{}(key) % kShards != 0) {
            expected.insert(key);
        }
    }
    bool finished = false;
    for (size_t call = 0; call < original.size() + added.size(); ++call) {
        const auto items = index.Scan(kTenant, kBackend, cursor, 257);
        EXPECT_LE(items.size(), 257);
        if (items.empty()) {
            finished = true;
            break;
        }
        for (const auto& item : items) {
            EXPECT_TRUE(scanned.insert(item.key).second);
        }
    }
    EXPECT_TRUE(finished);
    EXPECT_EQ(scanned, expected);
    EXPECT_EQ(cursor.shard, kShards);
}

TEST(KvcsIndexTest, DeletingFrozenStopDoesNotIncludeAppendedKeys) {
    for (const bool conditional : {false, true}) {
        KvcsIndex index(1);
        const auto keys = MakeKeys(6);
        const auto registered = index.Register(
            kTenant, kBackend, keys, std::vector<uint64_t>(keys.size(), 10));
        ASSERT_TRUE(registered);
        KvcsIndex::Cursor cursor;
        ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 2).size(), 2);
        const auto added = MakeKeys(100, "added-");
        ASSERT_TRUE(index.Register(kTenant, kBackend, added,
                                   std::vector<uint64_t>(added.size(), 20)));
        for (size_t i = keys.size(); i-- > 3;) {
            if (conditional) {
                const std::array<KvcsIndexItem, 1> items{
                    {{keys[i], (*registered)[i]}}};
                EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend,
                                                  index.Epoch(), items),
                          1);
            } else {
                EXPECT_EQ(index.Remove(kTenant, std::span(keys).subspan(i, 1)),
                          1);
            }
        }
        const auto last = index.Scan(kTenant, kBackend, cursor, 256);
        ASSERT_EQ(last.size(), 1);
        EXPECT_EQ(last.front().key, keys[2]);
        EXPECT_EQ(cursor.shard, 1);
        EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 256).empty());
    }
}

TEST(KvcsIndexTest, DeletingOnlyRemainingBoundaryEndsShard) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(2);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 10)));
    KvcsIndex::Cursor cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 1).size(), 1);
    EXPECT_EQ(index.Remove(kTenant, std::span(keys).last(1)), 1);
    EXPECT_EQ(index.Remove(kTenant, std::span(keys).first(1)), 1);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 20)));
    EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 10).empty());
    cursor = {};
    EXPECT_EQ(index.Scan(kTenant, kBackend, cursor, 10).size(), keys.size());
}

TEST(KvcsIndexTest, ReregistrationKeepsOrderAndRejectsOldScannedToken) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(10);
    const auto registered = index.Register(
        kTenant, kBackend, keys, std::vector<uint64_t>(keys.size(), 10));
    ASSERT_TRUE(registered);
    KvcsIndex::Cursor cursor;
    const auto first = index.Scan(kTenant, kBackend, cursor, 3);
    ASSERT_EQ(first.size(), 3);
    const auto refreshed = index.Register(
        kTenant, kBackend, keys, std::vector<uint64_t>(keys.size(), 20),
        std::vector<uint64_t>(keys.size(), 4));
    ASSERT_TRUE(refreshed);
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), first),
              0);
    const auto remaining = index.Scan(kTenant, kBackend, cursor, 100);
    ASSERT_EQ(remaining.size(), keys.size() - first.size());
    for (size_t i = 0; i < remaining.size(); ++i) {
        EXPECT_EQ(remaining[i].key, keys[i + first.size()]);
        EXPECT_EQ(remaining[i].entry.registration_seq,
                  (*refreshed)[i + first.size()].registration_seq);
        EXPECT_EQ(remaining[i].entry.chunk_size, 4);
    }
    EXPECT_EQ(index.Size(), keys.size());
}

TEST(KvcsIndexTest, ConditionalDeletionRepairsNextAndRejectsReregisteredToken) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(10);
    const auto registered = index.Register(
        kTenant, kBackend, keys, std::vector<uint64_t>(keys.size(), 10));
    ASSERT_TRUE(registered);
    KvcsIndex::Cursor cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 3).size(), 3);
    const std::array<KvcsIndexItem, 1> next{{{keys[3], (*registered)[3]}}};
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), next),
              1);
    ASSERT_TRUE(index.Register(kTenant, kBackend, std::span(keys).subspan(3, 1),
                               std::array<uint64_t, 1>{20}));
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), next),
              0);
    const auto remaining = index.Scan(kTenant, kBackend, cursor, 100);
    ASSERT_EQ(remaining.size(), 6);
    for (size_t i = 0; i < remaining.size(); ++i) {
        EXPECT_EQ(remaining[i].key, keys[i + 4]);
    }
    EXPECT_EQ(index.Size(), keys.size());
}

TEST(KvcsIndexTest, CursorRejectsStateFromDestroyedIndexAndConflictingCursor) {
    const auto keys = MakeKeys(10);
    const std::vector<uint64_t> sizes(keys.size(), 10);
    KvcsIndex::Cursor cursor;
    {
        KvcsIndex previous(1);
        ASSERT_TRUE(previous.Register(kTenant, kBackend, keys, sizes));
        ASSERT_EQ(previous.Scan(kTenant, kBackend, cursor, 3).size(), 3);
    }
    KvcsIndex index(1);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
    const auto restarted = index.Scan(kTenant, kBackend, cursor, 3);
    ASSERT_EQ(restarted.size(), 3);
    EXPECT_EQ(restarted.front().key, keys.front());
    KvcsIndex::Cursor conflicting;
    EXPECT_THROW(index.Scan(kTenant, kBackend, conflicting, 3),
                 std::logic_error);
    cursor = {};
    EXPECT_EQ(index.Scan(kTenant, kBackend, conflicting, 3).size(), 3);
}

TEST(KvcsIndexTest, ResetAndAbandonedCursorsDoNotRetainScanState) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(10);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 10)));
    for (size_t round = 0; round < 20; ++round) {
        KvcsIndex::Cursor cursor;
        const auto first = index.Scan(kTenant, kBackend, cursor, 3);
        ASSERT_EQ(first.size(), 3);
        cursor = {};
        const auto restarted = index.Scan(kTenant, kBackend, cursor, 3);
        ASSERT_EQ(restarted.size(), first.size());
        for (size_t i = 0; i < first.size(); ++i) {
            EXPECT_EQ(restarted[i].key, first[i].key);
        }
    }
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 2).size(), keys.size());
}

TEST(KvcsIndexTest, ActiveCursorsAreTenantLocalAndValidateTenantSwitch) {
    KvcsIndex index(1);
    const auto keys = MakeKeys(10);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 10)));
    ASSERT_TRUE(index.Register(kOtherTenant, kOtherBackend, keys,
                               std::vector<uint64_t>(keys.size(), 20)));
    KvcsIndex::Cursor cursor;
    KvcsIndex::Cursor other_cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 3).size(), 3);
    ASSERT_EQ(index.Scan(kOtherTenant, kOtherBackend, other_cursor, 3).size(),
              3);
    EXPECT_EQ(index.Clear(kTenant), keys.size());
    EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 3).empty());
    const auto remaining =
        index.Scan(kOtherTenant, kOtherBackend, other_cursor, 20);
    ASSERT_EQ(remaining.size(), 7);
    for (size_t i = 0; i < remaining.size(); ++i) {
        EXPECT_EQ(remaining[i].key, keys[i + 3]);
        EXPECT_EQ(remaining[i].entry.object_size, 20);
    }
    cursor = {};
    ASSERT_EQ(index.Scan(kOtherTenant, kOtherBackend, cursor, 3).size(), 3);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 30)));
    const auto switched = index.Scan(kTenant, kBackend, cursor, 3);
    ASSERT_EQ(switched.size(), 3);
    EXPECT_EQ(switched.front().key, keys.front());
    EXPECT_EQ(switched.front().entry.object_size, 30);
}

TEST(KvcsIndexTest, ConcurrentMutationsCannotStarveFrozenSweep) {
    KvcsIndex index(1);
    const auto original = MakeKeys(4096);
    ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                               std::vector<uint64_t>(original.size(), 10)));
    KvcsIndex::Cursor cursor;
    std::unordered_set<std::string> scanned;
    const auto first = index.Scan(kTenant, kBackend, cursor, 7);
    ASSERT_EQ(first.size(), 7);
    for (const auto& item : first) {
        EXPECT_TRUE(scanned.insert(item.key).second);
    }
    std::barrier start(2);
    std::atomic<bool> valid{true};
    std::thread writer([&] {
        start.arrive_and_wait();
        for (size_t round = 0; round < 128; ++round) {
            const auto added =
                MakeKeys(64, "added-" + std::to_string(round) + "-");
            const auto registered =
                index.Register(kTenant, kBackend, added,
                               std::vector<uint64_t>(added.size(), 20));
            if (!registered ||
                index.Remove(kTenant, std::span(added).first(32)) != 32) {
                valid.store(false);
            }
            const std::array<std::string, 1> key{original[7 + round * 2]};
            if (index.Remove(kTenant, key) != 1) {
                valid.store(false);
            }
            if (round == 0) {
                start.arrive_and_wait();
            }
        }
    });
    start.arrive_and_wait();
    start.arrive_and_wait();
    bool finished = false;
    for (size_t call = 0; call < original.size(); ++call) {
        const auto items = index.Scan(kTenant, kBackend, cursor, 7);
        if (items.empty()) {
            finished = true;
            break;
        }
        for (const auto& item : items) {
            EXPECT_TRUE(scanned.insert(item.key).second);
            EXPECT_EQ(item.entry.object_size, 10);
        }
    }
    writer.join();
    EXPECT_TRUE(valid.load());
    EXPECT_TRUE(finished);
    std::unordered_set<std::string> deleted;
    for (size_t round = 0; round < 128; ++round) {
        deleted.insert(original[7 + round * 2]);
    }
    for (const auto& key : original) {
        if (!deleted.contains(key)) {
            EXPECT_TRUE(scanned.contains(key)) << key;
        }
    }
    EXPECT_EQ(cursor.shard, 1);
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 257).size(), index.Size());
}

TEST(KvcsIndexTest, ConcurrentRegistrationAndConditionalDeletion) {
    KvcsIndex index;
    constexpr size_t kThreads = 8;
    constexpr size_t kRounds = 300;
    std::barrier start(static_cast<std::ptrdiff_t>(kThreads));
    std::vector<std::thread> threads;
    std::atomic<bool> valid{true};
    std::array<std::vector<uint64_t>, kThreads> sequences;
    for (size_t worker = 0; worker < kThreads; ++worker) {
        threads.emplace_back([&, worker] {
            const TenantId tenant(worker % 2 == 0 ? "tenant-a" : "tenant-b");
            const std::array<std::string, 1> keys{"shared-key"};
            const std::array<uint64_t, 1> sizes{worker + 1};
            start.arrive_and_wait();
            for (size_t round = 0; round < kRounds; ++round) {
                const auto result =
                    index.Register(tenant, kBackend, keys, sizes);
                if (!result) {
                    valid.store(false);
                    return;
                }
                const auto entry = result->front();
                sequences[worker].push_back(entry.registration_seq);
                const auto found = index.Lookup(tenant, kBackend, keys);
                if (found[0] &&
                    found[0]->registration_seq < entry.registration_seq) {
                    valid.store(false);
                }
                const std::array<KvcsIndexItem, 1> stale{{{keys[0], entry}}};
                index.RemoveIfUnchanged(tenant, kBackend, index.Epoch(), stale);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    EXPECT_TRUE(valid.load());
    std::unordered_set<uint64_t> unique;
    uint64_t highest = 0;
    for (const auto& worker_sequences : sequences) {
        EXPECT_TRUE(
            std::is_sorted(worker_sequences.begin(), worker_sequences.end()));
        for (uint64_t sequence : worker_sequences) {
            EXPECT_GT(sequence, 0);
            EXPECT_TRUE(unique.insert(sequence).second);
            highest = std::max(highest, sequence);
        }
    }
    EXPECT_EQ(unique.size(), kThreads * kRounds);
    const std::array<std::string, 1> keys{"shared-key"};
    const std::array<uint64_t, 1> sizes{42};
    const auto final = index.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(final);
    EXPECT_GT(final->front().registration_seq, highest);
    const std::array<KvcsIndexItem, 1> stale{{{keys[0], {1, highest}}}};
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), stale),
              0);
    const auto found = index.Lookup(kTenant, kBackend, keys);
    ASSERT_TRUE(found[0]);
    EXPECT_EQ(found[0]->registration_seq, final->front().registration_seq);
    const auto remaining = index.Size();
    EXPECT_EQ(index.Clear(kTenant) + index.Clear(kOtherTenant), remaining);
    EXPECT_EQ(index.Size(), 0);
}

TEST(KvcsIndexTest, PrefixRoundTripPreservesAllBytesAndSeparatesMarkers) {
    for (const size_t shards : {size_t{1}, size_t{17}}) {
        KvcsIndex index(shards);
        std::string all_bytes;
        for (unsigned i = 0; i < 256; ++i) {
            all_bytes.push_back(static_cast<char>(i));
        }
        const std::vector<std::string> prefixes{
            "model-a@", "model-b@", std::string("nul\0@", 5),
            std::string(5, static_cast<char>(0xff))};
        ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
        // Raw keys resembling either encoding must not alias compressed keys.
        const std::vector<std::string> keys{"",
                                            "x",
                                            "same",
                                            "model-a@",
                                            "model-a@" + all_bytes,
                                            "model-a@same",
                                            "model-b@same",
                                            prefixes[2] + "same",
                                            prefixes[3] + "same",
                                            prefixes[2] + all_bytes,
                                            prefixes[3] + all_bytes,
                                            std::string("\0\0\0\1same", 8),
                                            std::string("\0\0\0\2same", 8),
                                            std::string("\0\0\0\3same", 8),
                                            std::string("\0\0\0\4same", 8),
                                            std::string("\0\0\0\0", 4),
                                            all_bytes,
                                            "model-b",
                                            "model-c@same"};
        const std::vector<uint64_t> sizes(keys.size(), 10);
        const auto registered = index.Register(kTenant, kBackend, keys, sizes);
        ASSERT_TRUE(registered);
        size_t expected_bytes = 0;
        for (size_t i = 0; i < keys.size(); ++i) {
            size_t stored_size = 4 + keys[i].size();
            for (const auto& prefix : prefixes) {
                if (keys[i].starts_with(prefix)) {
                    stored_size -= prefix.size();
                    break;
                }
            }
            expected_bytes += stored_size;
        }
        const auto stats = index.GetKeyStorageStats();
        EXPECT_EQ(stats.key_bytes, expected_bytes);
        EXPECT_GE(stats.key_capacity_bytes, stats.key_bytes);
        EXPECT_EQ(stats.prefix_count, prefixes.size());
        EXPECT_EQ(stats.prefix_bytes, 5 + 5 + 8 + 8);
        const auto found = index.Lookup(kTenant, kBackend, keys);
        for (size_t i = 0; i < keys.size(); ++i) {
            ASSERT_TRUE(found[i]);
            EXPECT_EQ(found[i]->registration_seq,
                      (*registered)[i].registration_seq);
        }
        EXPECT_EQ(ScanAll(index, kTenant, kBackend, 2),
                  (std::unordered_set<std::string>(keys.begin(), keys.end())));
        EXPECT_EQ(index.Remove(kTenant, keys), keys.size());
        EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 0);
    }
}

TEST(KvcsIndexTest, LatePrefixesRefreshRawNodesWithoutDuplicatesOrReordering) {
    KvcsIndex index(1);
    const std::vector<std::string> keys{"model-z@old", "model-z@tail"};
    const std::vector<uint64_t> sizes(keys.size(), 10);
    const auto original = index.Register(kTenant, kBackend, keys, sizes);
    ASSERT_TRUE(original);
    const auto raw_bytes = index.GetKeyStorageStats().key_bytes;
    KvcsIndex::Cursor cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 1).front().key, keys[0]);
    const std::array<std::string, 1> prefixes{"model-z@"};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
    for (const auto& found : index.Lookup(kTenant, kBackend, keys)) {
        ASSERT_TRUE(found);
        EXPECT_EQ(found->object_size, 10);
    }
    const auto refreshed = index.Register(
        kTenant, kBackend, keys, std::vector<uint64_t>(keys.size(), 20));
    ASSERT_TRUE(refreshed);
    EXPECT_EQ(index.Size(), keys.size());
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, raw_bytes);
    EXPECT_EQ(index.Scan(kTenant, kBackend, cursor, 10).front().key, keys[1]);
    const std::array<KvcsIndexItem, 1> stale{{{keys[0], original->front()}}};
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), stale),
              0);
    const std::array<KvcsIndexItem, 1> current{{{keys[0], refreshed->front()}}};
    EXPECT_EQ(
        index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), current), 1);
    EXPECT_EQ(index.Remove(kTenant, std::span(keys).last(1)), 1);
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 4 + 3 + 4 + 4);
    // Inserting an earlier sorted prefix must not change existing IDs.
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-a@"}));
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 1),
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
}

TEST(KvcsIndexTest, ShardSnapshotCoversMixedEncodingsAfterDictionaryGrowth) {
    KvcsIndex index(1);
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-z@"}));
    const std::vector<std::string> original{"model-z@old", "model-a@raw"};
    ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                               std::vector<uint64_t>(original.size(), 10)));
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-a@"}));
    for (const auto& entry : index.Lookup(kTenant, kBackend, original)) {
        ASSERT_TRUE(entry);
    }
    const std::vector<std::string> added{"model-a@new", "model-z@new"};
    ASSERT_TRUE(index.Register(kTenant, kBackend, added,
                               std::vector<uint64_t>(added.size(), 20)));
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-b@"}));
    auto keys = original;
    keys.insert(keys.end(), added.begin(), added.end());
    for (const auto& entry : index.Lookup(kTenant, kBackend, keys)) {
        ASSERT_TRUE(entry);
    }
    KvcsIndex::Cursor cursor;
    const auto items = index.Scan(kTenant, kBackend, cursor, 10);
    ASSERT_EQ(items.size(), keys.size());
    EXPECT_EQ(index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), items),
              keys.size());
    EXPECT_EQ(index.Size(), 0);
}

TEST(KvcsIndexTest, PrefixBatchesValidateBeforeBindingAndPublishAtomically) {
    KvcsIndex index(1);
    for (const std::vector<std::string> invalid :
         {std::vector<std::string>{"valid@", ""},
          std::vector<std::string>{"valid@", "abcd"},
          std::vector<std::string>{"valid@", "valid@long"},
          std::vector<std::string>{"valid@long", "valid@"}}) {
        const auto result =
            index.RegisterKeyPrefixes(kTenant, kBackend, invalid);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(index.BackendForTenant(kTenant));
        EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 0);
    }
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        TenantId{"_invalid"}, kBackend, std::array<std::string, 1>{"valid@"}));
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, "", std::array<std::string, 1>{"valid@"}));
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 2>{"model@long", "other@"}));
    for (const std::vector<std::string> invalid :
         {std::vector<std::string>{"newprefix@", "model@"},
          std::vector<std::string>{"newprefix@", "other@long"}}) {
        EXPECT_FALSE(index.RegisterKeyPrefixes(kTenant, kBackend, invalid));
        EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 2);
    }
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend,
        std::array<std::string, 3>{"other@", "model@long", "other@"}));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 2);
    EXPECT_EQ(index.GetKeyStorageStats().prefix_bytes, 16);
    const std::array<std::string, 1> keys{"newprefix@key"};
    ASSERT_TRUE(
        index.Register(kTenant, kBackend, keys, std::array<uint64_t, 1>{1}));
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 4 + keys[0].size());
}

TEST(KvcsIndexTest, PrefixDictionariesAreTenantAndBackendLocal) {
    KvcsIndex index(1);
    const std::array<std::string, 1> prefixes{"shared@"};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
    EXPECT_FALSE(index.RegisterKeyPrefixes(kTenant, kOtherBackend, prefixes));
    EXPECT_EQ(index.BackendForTenant(kTenant), kBackend);
    const std::array<std::string, 1> keys{"shared@key"};
    const std::array<uint64_t, 1> sizes{10};
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys, sizes));
    ASSERT_TRUE(index.Register(kOtherTenant, kOtherBackend, keys, sizes));
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 7 + 4 + keys[0].size());
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 1);
    EXPECT_FALSE(index.Lookup(kTenant, kOtherBackend, keys)[0]);
    EXPECT_EQ(ScanAll(index, kOtherTenant, kOtherBackend, 1).count(keys[0]), 1);
    ASSERT_TRUE(
        index.RegisterKeyPrefixes(kOtherTenant, kOtherBackend, prefixes));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 2);
    EXPECT_EQ(index.GetKeyStorageStats().prefix_bytes, 14);
    EXPECT_EQ(index.Remove(kTenant, keys), 1);
    ASSERT_TRUE(index.Lookup(kOtherTenant, kOtherBackend, keys)[0]);
}

TEST(KvcsIndexTest, PrefixCountBudgetsIncludeExistingButNotDuplicates) {
    KvcsIndex index(1);
    auto prefixes = MakeKeys(4096, "prefix-");
    // A delimiter prevents numeric IDs from overlapping (1 versus 10).
    for (auto& prefix : prefixes) {
        prefix += '@';
    }
    auto too_many = prefixes;
    too_many.push_back("extra@");
    EXPECT_FALSE(index.RegisterKeyPrefixes(kTenant, kBackend, too_many));
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend,
                                          std::span(prefixes).first(4095)));
    const std::array<std::string, 2> last{prefixes[0], prefixes.back()};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, last));
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 4096);
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 2>{prefixes[0], "extra@"}));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 4096);
    const auto keys = std::vector<std::string>{
        prefixes[0] + "one", prefixes[255] + "two", prefixes.back() + "three"};
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 1)));
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 4 * 3 + 3 + 3 + 5);
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 1),
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kOtherTenant, kBackend, std::array<std::string, 1>{"extra@"}));
}

TEST(KvcsIndexTest, PrefixByteBudgetsValidateWholeBatchAndTenantTotal) {
    constexpr size_t kBudget = 1024 * 1024;
    KvcsIndex index(1);
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, kBackend,
        std::array<std::string, 1>{std::string(kBudget + 1, 'a')}));
    const std::array<std::string, 2> over_batch{
        std::string(kBudget / 2, 'a'), std::string(kBudget / 2 + 1, 'b')};
    EXPECT_FALSE(index.RegisterKeyPrefixes(kTenant, kBackend, over_batch));
    EXPECT_FALSE(index.BackendForTenant(kTenant));
    const std::array<std::string, 1> first{std::string(kBudget - 5, 'a')};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, first));
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 2>{"bbbbb", "cccccc"}));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 1);
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 2>{"bbbbb", "bbbbb"}));
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, first));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_bytes, kBudget);
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"ccccc"}));
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 2);
    EXPECT_FALSE(index.RegisterKeyPrefixes(kOtherTenant, kBackend, over_batch));
    EXPECT_FALSE(index.BackendForTenant(kOtherTenant));
    ASSERT_TRUE(index.RegisterKeyPrefixes(kOtherTenant, kBackend, first));
}

TEST(KvcsIndexTest, PrefixLimitsDoNotLimitDataKeyLengths) {
    KvcsIndex index(1);
    const std::array<std::string, 1> prefixes{"model@"};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
    const std::string suffix(1024 * 1024 + 1, 's');
    const std::array<std::string, 2> keys{prefixes[0] + suffix, suffix};
    ASSERT_TRUE(
        index.Register(kTenant, kBackend, keys, std::array<uint64_t, 2>{1, 1}));
    EXPECT_EQ(index.GetKeyStorageStats().key_bytes, 8 + 2 * suffix.size());
    EXPECT_EQ(ScanAll(index, kTenant, kBackend, 1),
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
}

TEST(KvcsIndexTest, ClearKeepsAppendOnlyDictionaryAndCompressedScanDeletion) {
    KvcsIndex index(1);
    const std::array<std::string, 1> prefixes{"model-z@"};
    ASSERT_TRUE(index.RegisterKeyPrefixes(kTenant, kBackend, prefixes));
    const auto original = MakeKeys(300, prefixes[0]);
    ASSERT_TRUE(index.Register(kTenant, kBackend, original,
                               std::vector<uint64_t>(original.size(), 10)));
    KvcsIndex::Cursor cursor;
    ASSERT_EQ(index.Scan(kTenant, kBackend, cursor, 3).size(), 3);
    EXPECT_EQ(index.Clear(kTenant), original.size());
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 1);
    EXPECT_EQ(index.GetKeyStorageStats().prefix_bytes, prefixes[0].size());
    EXPECT_FALSE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-z@long"}));
    ASSERT_TRUE(index.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{"model-a@"}));
    auto keys = MakeKeys(300, "model-a@");
    keys.insert(keys.end(), original.begin(), original.end());
    ASSERT_TRUE(index.Register(kTenant, kBackend, keys,
                               std::vector<uint64_t>(keys.size(), 20)));
    EXPECT_TRUE(index.Scan(kTenant, kBackend, cursor, 10).empty());
    cursor = {};
    std::unordered_set<std::string> scanned;
    bool finished = false;
    for (size_t call = 0; call < keys.size() + 2; ++call) {
        const auto items = index.Scan(kTenant, kBackend, cursor, 7);
        if (items.empty()) {
            finished = true;
            break;
        }
        for (const auto& item : items) {
            EXPECT_TRUE(scanned.insert(item.key).second);
        }
        EXPECT_EQ(
            index.RemoveIfUnchanged(kTenant, kBackend, index.Epoch(), items),
            items.size());
    }
    EXPECT_TRUE(finished);
    EXPECT_EQ(scanned,
              (std::unordered_set<std::string>(keys.begin(), keys.end())));
    EXPECT_EQ(index.Size(), 0);
    EXPECT_EQ(index.GetKeyStorageStats().prefix_count, 2);
}

TEST(KvcsIndexTest, SampleKeyStorageMeasures173To68BytesNotRss) {
    KvcsIndex raw(1);
    KvcsIndex compressed(17);
    const std::string prefix(109, 'p');
    const std::array<std::string, 1> keys{prefix + std::string(64, 's')};
    const std::array<uint64_t, 1> sizes{122880};
    ASSERT_EQ(keys[0].size(), 173);
    ASSERT_TRUE(compressed.RegisterKeyPrefixes(
        kTenant, kBackend, std::array<std::string, 1>{prefix}));
    ASSERT_TRUE(raw.Register(kTenant, kBackend, keys, sizes));
    ASSERT_TRUE(compressed.Register(kTenant, kBackend, keys, sizes));
    const auto baseline = raw.GetKeyStorageStats();
    const auto optimized = compressed.GetKeyStorageStats();
    EXPECT_EQ(baseline.key_bytes, 177);  // The raw marker is included.
    EXPECT_EQ(baseline.prefix_bytes, 0);
    EXPECT_EQ(optimized.key_bytes, 68);
    EXPECT_EQ(optimized.prefix_bytes, 109);
    EXPECT_EQ(optimized.prefix_count, 1);
    EXPECT_GE(optimized.key_capacity_bytes, optimized.key_bytes);
}

TEST(KvcsIndexTest, ConcurrentPrefixPublicationAndDataPathsKeepUniqueKeys) {
    for (const size_t shards : {size_t{1}, size_t{17}}) {
        KvcsIndex index(shards);
        constexpr size_t kRounds = 128;
        constexpr size_t kWorkers = 4;
        auto prefixes = MakeKeys(kRounds, "model-");
        for (auto& prefix : prefixes) {
            prefix += '@';
        }
        const std::array<std::string, 1> shared{"model-0@shared"};
        std::vector<std::string> shared_batch;
        for (const auto& prefix : prefixes) {
            shared_batch.push_back(prefix + "batch");
        }
        const std::vector<uint64_t> batch_sizes(shared_batch.size(), 1);
        ASSERT_TRUE(index.Register(kTenant, kBackend, shared,
                                   std::array<uint64_t, 1>{1}));
        std::barrier start(static_cast<std::ptrdiff_t>(kWorkers + 2));
        std::atomic<bool> valid{true};
        std::vector<std::thread> threads;
        for (size_t publisher = 0; publisher < 2; ++publisher) {
            threads.emplace_back([&] {
                start.arrive_and_wait();
                for (const auto& prefix : prefixes) {
                    const std::array<std::string, 1> batch{prefix};
                    if (!index.RegisterKeyPrefixes(kTenant, kBackend, batch)) {
                        valid.store(false);
                    }
                }
            });
        }
        for (size_t worker = 0; worker < kWorkers; ++worker) {
            threads.emplace_back([&, worker] {
                start.arrive_and_wait();
                // Shared multi-key batches race publication and newer writers;
                // a dictionary loaded once before the batch can create aliases.
                if (!index.Register(kTenant, kBackend, shared_batch,
                                    batch_sizes)) {
                    valid.store(false);
                }
                for (size_t round = 0; round < kRounds; ++round) {
                    const std::array<std::string, 1> keys{
                        prefixes[round] + std::to_string(worker)};
                    const std::array<uint64_t, 1> sizes{round + 1};
                    const auto registered =
                        index.Register(kTenant, kBackend, keys, sizes);
                    const auto found = index.Lookup(kTenant, kBackend, keys);
                    if (!registered || !found[0] ||
                        found[0]->registration_seq !=
                            registered->front().registration_seq) {
                        valid.store(false);
                    }
                    if (round % 2 == 0 && registered) {
                        const std::array<KvcsIndexItem, 1> items{
                            {{keys[0], registered->front()}}};
                        if (index.RemoveIfUnchanged(
                                kTenant, kBackend, index.Epoch(), items) != 1) {
                            valid.store(false);
                        }
                    } else if (index.Remove(kTenant, keys) != 1) {
                        valid.store(false);
                    }
                    if (!index.Register(kTenant, kBackend, keys, sizes) ||
                        !index.Register(kTenant, kBackend, shared, sizes) ||
                        !index.Lookup(kTenant, kBackend, shared)[0]) {
                        valid.store(false);
                    }
                }
            });
        }
        for (auto& thread : threads) {
            thread.join();
        }
        EXPECT_TRUE(valid.load());
        EXPECT_EQ(index.Size(), kWorkers * kRounds + kRounds + 1);
        for (const auto& found :
             index.Lookup(kTenant, kBackend, shared_batch)) {
            EXPECT_TRUE(found);
        }
        EXPECT_EQ(ScanAll(index, kTenant, kBackend, 17).size(), index.Size());
        EXPECT_EQ(index.GetKeyStorageStats().prefix_count, kRounds);
    }
}

}  // namespace
}  // namespace mooncake
