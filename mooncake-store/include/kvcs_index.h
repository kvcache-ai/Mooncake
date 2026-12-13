#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

struct KvcsIndexEntry {
    uint64_t object_size;
    uint64_t registration_seq;
    uint64_t chunk_size = 0;
};
static_assert(sizeof(KvcsIndexEntry) == 24);

struct KvcsIndexItem {
    std::string key;
    KvcsIndexEntry entry;
};

class KvcsIndex {
    struct ScanState;

   public:
    static constexpr size_t kShardCount = 1024;

    struct Cursor {
        size_t shard = 0;

       private:
        friend class KvcsIndex;
        std::shared_ptr<ScanState> state;
    };

    explicit KvcsIndex(size_t shard_count = kShardCount);

    UUID Epoch() const;
    tl::expected<void, ErrorCode> BindTenant(const TenantId& tenant,
                                             const std::string& backend_id);
    std::optional<std::string> BackendForTenant(const TenantId& tenant) const;
    std::vector<TenantId> Tenants() const;

    // IDs remain stable across Clear; distinct prefixes cannot overlap.
    tl::expected<void, ErrorCode> RegisterKeyPrefixes(
        const TenantId& tenant, const std::string& backend_id,
        std::span<const std::string> prefixes);

    struct KeyStorageStats {
        size_t key_bytes = 0;
        size_t key_capacity_bytes = 0;
        size_t prefix_bytes = 0;
        size_t prefix_count = 0;
    };
    // Per-shard string accounting, not allocator usage or an atomic snapshot.
    KeyStorageStats GetKeyStorageStats() const;

    tl::expected<std::vector<KvcsIndexEntry>, ErrorCode> Register(
        const TenantId& tenant, const std::string& backend_id,
        std::span<const std::string> keys, std::span<const uint64_t> sizes,
        std::span<const uint64_t> chunk_sizes = {});
    std::vector<std::optional<KvcsIndexEntry>> Lookup(
        const TenantId& tenant, const std::string& backend_id,
        std::span<const std::string> keys) const;
    size_t RemoveIfUnchanged(const TenantId& tenant,
                             const std::string& backend_id, UUID epoch,
                             std::span<const KvcsIndexItem> items);
    size_t Remove(const TenantId& tenant, std::span<const std::string> keys);
    size_t Clear(const TenantId& tenant);
    std::vector<KvcsIndexItem> Scan(const TenantId& tenant,
                                    const std::string& backend_id,
                                    Cursor& cursor, size_t limit) const;
    size_t Size() const;

   private:
    struct PrefixDictionary;
    struct StoredEntry;
    using Node = std::pair<const std::string, StoredEntry>;

    struct StoredEntry {
        KvcsIndexEntry entry;
        Node* previous = nullptr;
        Node* next = nullptr;
    };
    static_assert(sizeof(StoredEntry) ==
                  sizeof(KvcsIndexEntry) + 2 * sizeof(Node*));
    using Entries = std::unordered_map<std::string, StoredEntry>;

    struct ScanState {
        UUID epoch;
        TenantId tenant;
        size_t shard;
        Node* next;
        Node* stop;
    };

    struct TenantEntries {
        Entries entries;
        // Covers all stored IDs; readers borrow under the shard lock.
        std::shared_ptr<const PrefixDictionary> dictionary;
        Node* head = nullptr;
        Node* tail = nullptr;
        std::weak_ptr<ScanState> scan;
    };

    struct Shard {
        mutable std::shared_mutex mutex;
        std::unordered_map<TenantId, TenantEntries, TenantIdHash> tenants;
    };

    struct PrefixDictionary {
        // ID n refers to by_id[n - 1]; strings are stored only once.
        std::vector<std::string> by_id;
        std::vector<uint32_t> sorted_ids;
        size_t prefix_bytes = 0;
    };

    struct TenantContext {
        explicit TenantContext(std::string backend_id)
            : backend(std::move(backend_id)) {}
        const std::string backend;
        // Publication never takes a shard lock or waits under tenants_mutex_.
        std::mutex prefixes_mutex;
        std::shared_ptr<const PrefixDictionary> LoadPrefixes() const {
            return std::atomic_load_explicit(&prefixes_,
                                             std::memory_order_acquire);
        }
        void PublishPrefixes(
            std::shared_ptr<const PrefixDictionary> dictionary) {
            std::atomic_store_explicit(&prefixes_, std::move(dictionary),
                                       std::memory_order_release);
        }

       private:
        std::shared_ptr<const PrefixDictionary> prefixes_;
    };

    static void Erase(TenantEntries& table, Entries::iterator it);
    static std::string EncodeKey(const std::string& key,
                                 const PrefixDictionary* dictionary);
    static std::string DecodeKey(const std::string& key,
                                 const PrefixDictionary* dictionary);
    static Entries::iterator FindEntry(Entries& entries, const std::string& key,
                                       const std::string& encoded);
    static Entries::const_iterator FindEntry(const Entries& entries,
                                             const std::string& key,
                                             const std::string& encoded);
    static tl::expected<std::shared_ptr<const PrefixDictionary>, ErrorCode>
    ExtendDictionary(std::shared_ptr<const PrefixDictionary> current,
                     std::span<const std::string_view> prefixes);
    std::shared_ptr<TenantContext> ContextForTenant(
        const TenantId& tenant) const;
    tl::expected<std::shared_ptr<TenantContext>, ErrorCode> BindContext(
        const TenantId& tenant, const std::string& backend_id);
    size_t ShardFor(const std::string& key) const;
    tl::expected<uint64_t, ErrorCode> NextSequence();

    const UUID epoch_;
    const size_t shard_count_;
    std::unique_ptr<Shard[]> shards_;
    mutable std::shared_mutex tenants_mutex_;
    std::unordered_map<TenantId, std::shared_ptr<TenantContext>, TenantIdHash>
        backends_;
    std::atomic<uint64_t> registration_seq_{0};
    std::atomic<size_t> size_{0};
};

}  // namespace mooncake
