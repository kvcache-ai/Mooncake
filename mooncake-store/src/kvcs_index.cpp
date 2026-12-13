#include "kvcs_index.h"

#include <algorithm>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <utility>

namespace mooncake {
namespace {

constexpr size_t kPrefixIdBytes = 4;
constexpr size_t kMaxPrefixCount = 4096;
constexpr size_t kMaxPrefixBytes = 1024 * 1024;

uint32_t PrefixId(const std::string& key) {
    uint32_t id = 0;
    for (size_t i = 0; i < kPrefixIdBytes; ++i) {
        id = (id << 8) | static_cast<unsigned char>(key[i]);
    }
    return id;
}

// std::string_view comparison uses unsigned byte ordering, including NUL.
bool ByteLess(std::string_view lhs, std::string_view rhs) {
    return lhs.compare(rhs) < 0;
}

}  // namespace

KvcsIndex::KvcsIndex(size_t shard_count)
    : epoch_(generate_uuid()),
      shard_count_(shard_count),
      shards_(std::make_unique<Shard[]>(shard_count)) {
    if (shard_count == 0) {
        throw std::invalid_argument("KVCS index requires at least one shard");
    }
}

UUID KvcsIndex::Epoch() const { return epoch_; }

tl::expected<std::shared_ptr<KvcsIndex::TenantContext>, ErrorCode>
KvcsIndex::BindContext(const TenantId& tenant, const std::string& backend_id) {
    if (!tenant.IsValid() || backend_id.empty()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (auto context = ContextForTenant(tenant)) {
        if (context->backend != backend_id) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        return context;
    }
    auto candidate = std::make_shared<TenantContext>(backend_id);
    std::unique_lock lock(tenants_mutex_);
    const auto [it, inserted] = backends_.try_emplace(tenant, candidate);
    if (it->second->backend != backend_id) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return it->second;
}

tl::expected<void, ErrorCode> KvcsIndex::BindTenant(
    const TenantId& tenant, const std::string& backend_id) {
    const auto context = BindContext(tenant, backend_id);
    if (!context) {
        return tl::unexpected(context.error());
    }
    return {};
}

std::shared_ptr<KvcsIndex::TenantContext> KvcsIndex::ContextForTenant(
    const TenantId& tenant) const {
    std::shared_lock lock(tenants_mutex_);
    const auto it = backends_.find(tenant);
    return it == backends_.end() ? nullptr : it->second;
}

std::optional<std::string> KvcsIndex::BackendForTenant(
    const TenantId& tenant) const {
    const auto context = ContextForTenant(tenant);
    if (!context) {
        return std::nullopt;
    }
    return context->backend;
}

std::vector<TenantId> KvcsIndex::Tenants() const {
    std::shared_lock lock(tenants_mutex_);
    std::vector<TenantId> tenants;
    tenants.reserve(backends_.size());
    for (const auto& [tenant, backend] : backends_) {
        tenants.push_back(tenant);
    }
    return tenants;
}

tl::expected<std::shared_ptr<const KvcsIndex::PrefixDictionary>, ErrorCode>
KvcsIndex::ExtendDictionary(std::shared_ptr<const PrefixDictionary> current,
                            std::span<const std::string_view> prefixes) {
    auto next = current ? std::make_shared<PrefixDictionary>(*current)
                        : std::make_shared<PrefixDictionary>();
    for (const auto prefix : prefixes) {
        if (current) {
            const auto it = std::lower_bound(
                current->sorted_ids.begin(), current->sorted_ids.end(), prefix,
                [&](uint32_t id, std::string_view value) {
                    return ByteLess(current->by_id[id - 1], value);
                });
            if (it != current->sorted_ids.end() &&
                current->by_id[*it - 1] == prefix) {
                continue;
            }
        }
        if (next->by_id.size() == kMaxPrefixCount ||
            prefix.size() > kMaxPrefixBytes - next->prefix_bytes) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        next->by_id.emplace_back(prefix);
        next->prefix_bytes += prefix.size();
        next->sorted_ids.push_back(static_cast<uint32_t>(next->by_id.size()));
    }
    if (current && next->by_id.size() == current->by_id.size()) {
        return current;
    }
    std::sort(next->sorted_ids.begin(), next->sorted_ids.end(),
              [&](uint32_t lhs, uint32_t rhs) {
                  return ByteLess(next->by_id[lhs - 1], next->by_id[rhs - 1]);
              });
    for (size_t i = 1; i < next->sorted_ids.size(); ++i) {
        const auto& previous = next->by_id[next->sorted_ids[i - 1] - 1];
        const auto& prefix = next->by_id[next->sorted_ids[i] - 1];
        if (prefix.starts_with(previous)) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    return std::shared_ptr<const PrefixDictionary>(std::move(next));
}

tl::expected<void, ErrorCode> KvcsIndex::RegisterKeyPrefixes(
    const TenantId& tenant, const std::string& backend_id,
    std::span<const std::string> prefixes) {
    if (!tenant.IsValid() || backend_id.empty() ||
        prefixes.size() > kMaxPrefixCount) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<std::string_view> unique;
    unique.reserve(prefixes.size());
    size_t batch_bytes = 0;
    for (const auto& prefix : prefixes) {
        if (prefix.size() <= kPrefixIdBytes ||
            prefix.size() > kMaxPrefixBytes - batch_bytes) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        batch_bytes += prefix.size();
        unique.push_back(prefix);
    }
    std::sort(unique.begin(), unique.end(), ByteLess);
    unique.erase(std::unique(unique.begin(), unique.end()), unique.end());
    // Validate the entire batch before even a new backend binding is visible.
    const auto initial = ExtendDictionary(nullptr, unique);
    if (!initial) {
        return tl::unexpected(initial.error());
    }
    auto context = ContextForTenant(tenant);
    if (!context) {
        auto candidate = std::make_shared<TenantContext>(backend_id);
        candidate->PublishPrefixes(*initial);
        std::unique_lock lock(tenants_mutex_);
        const auto [it, inserted] = backends_.try_emplace(tenant, candidate);
        if (inserted) {
            return {};
        }
        context = it->second;
    }
    if (context->backend != backend_id) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::lock_guard lock(context->prefixes_mutex);
    const auto next = ExtendDictionary(context->LoadPrefixes(), unique);
    if (!next) {
        return tl::unexpected(next.error());
    }
    context->PublishPrefixes(*next);
    return {};
}

std::string KvcsIndex::EncodeKey(const std::string& key,
                                 const PrefixDictionary* dictionary) {
    uint32_t id = 0;
    size_t prefix_size = 0;
    if (dictionary) {
        // Nonoverlapping sorted prefixes need only one predecessor check.
        auto it = std::upper_bound(
            dictionary->sorted_ids.begin(), dictionary->sorted_ids.end(), key,
            [&](std::string_view value, uint32_t candidate) {
                return ByteLess(value, dictionary->by_id[candidate - 1]);
            });
        if (it != dictionary->sorted_ids.begin()) {
            const auto candidate = *--it;
            const auto& prefix = dictionary->by_id[candidate - 1];
            if (key.starts_with(prefix)) {
                id = candidate;
                prefix_size = prefix.size();
            }
        }
    }
    std::string encoded(kPrefixIdBytes, '\0');
    for (size_t i = 0; i < kPrefixIdBytes; ++i) {
        encoded[i] =
            static_cast<char>((id >> (8 * (kPrefixIdBytes - i - 1))) & 0xff);
    }
    encoded.append(key, prefix_size, std::string::npos);
    return encoded;
}

std::string KvcsIndex::DecodeKey(const std::string& key,
                                 const PrefixDictionary* dictionary) {
    const auto id = PrefixId(key);
    std::string decoded = id == 0 ? std::string{} : dictionary->by_id[id - 1];
    decoded.append(key, kPrefixIdBytes, std::string::npos);
    return decoded;
}

KvcsIndex::Entries::iterator KvcsIndex::FindEntry(Entries& entries,
                                                  const std::string& key,
                                                  const std::string& encoded) {
    auto it = entries.find(encoded);
    if (it == entries.end() && PrefixId(encoded) != 0) {
        it = entries.find(EncodeKey(key, nullptr));
    }
    return it;
}

KvcsIndex::Entries::const_iterator KvcsIndex::FindEntry(
    const Entries& entries, const std::string& key,
    const std::string& encoded) {
    auto it = entries.find(encoded);
    if (it == entries.end() && PrefixId(encoded) != 0) {
        it = entries.find(EncodeKey(key, nullptr));
    }
    return it;
}

size_t KvcsIndex::ShardFor(const std::string& key) const {
    return std::hash<std::string>{}(key) % shard_count_;
}

tl::expected<uint64_t, ErrorCode> KvcsIndex::NextSequence() {
    auto previous = registration_seq_.load(std::memory_order_relaxed);
    while (previous != std::numeric_limits<uint64_t>::max()) {
        if (registration_seq_.compare_exchange_weak(
                previous, previous + 1, std::memory_order_relaxed)) {
            return previous + 1;
        }
    }
    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
}

tl::expected<std::vector<KvcsIndexEntry>, ErrorCode> KvcsIndex::Register(
    const TenantId& tenant, const std::string& backend_id,
    std::span<const std::string> keys, std::span<const uint64_t> sizes,
    std::span<const uint64_t> chunk_sizes) {
    if (keys.size() != sizes.size() ||
        (!chunk_sizes.empty() && chunk_sizes.size() != sizes.size())) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (size_t i = 0; i < sizes.size(); ++i) {
        if (sizes[i] == 0 ||
            (!chunk_sizes.empty() && chunk_sizes[i] > sizes[i]))
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto bound = BindContext(tenant, backend_id);
    if (!bound) {
        return tl::unexpected(bound.error());
    }
    const auto& context = *bound;
    std::vector<KvcsIndexEntry> entries;
    entries.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto& shard = shards_[ShardFor(keys[i])];
        std::unique_lock lock(shard.mutex);
        // A pre-lock snapshot could miss an already inserted encoded key.
        const auto dictionary = context->LoadPrefixes();
        const auto sequence = NextSequence();
        if (!sequence) {
            return tl::unexpected(sequence.error());
        }
        const KvcsIndexEntry entry{sizes[i], *sequence,
                                   chunk_sizes.empty() ? 0 : chunk_sizes[i]};
        auto& table = shard.tenants[tenant];
        table.dictionary = dictionary;
        auto encoded = EncodeKey(keys[i], dictionary.get());
        auto it = FindEntry(table.entries, keys[i], encoded);
        if (it == table.entries.end()) {
            it = table.entries
                     .try_emplace(std::move(encoded), StoredEntry{entry})
                     .first;
            auto* node = &*it;
            node->second.previous = table.tail;
            if (table.tail) {
                table.tail->second.next = node;
            } else {
                table.head = node;
            }
            table.tail = node;
            size_.fetch_add(1, std::memory_order_relaxed);
        } else {
            it->second.entry = entry;
        }
        entries.push_back(entry);
    }
    return entries;
}

std::vector<std::optional<KvcsIndexEntry>> KvcsIndex::Lookup(
    const TenantId& tenant, const std::string& backend_id,
    std::span<const std::string> keys) const {
    std::vector<std::optional<KvcsIndexEntry>> entries(keys.size());
    const auto context = ContextForTenant(tenant);
    if (!context || context->backend != backend_id) {
        return entries;
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& shard = shards_[ShardFor(keys[i])];
        std::shared_lock lock(shard.mutex);
        const auto table = shard.tenants.find(tenant);
        if (table == shard.tenants.end()) {
            continue;
        }
        const auto it =
            FindEntry(table->second.entries, keys[i],
                      EncodeKey(keys[i], table->second.dictionary.get()));
        if (it != table->second.entries.end()) {
            entries[i] = it->second.entry;
        }
    }
    return entries;
}

void KvcsIndex::Erase(TenantEntries& table, Entries::iterator it) {
    auto* node = &*it;
    auto* previous = node->second.previous;
    auto* next = node->second.next;
    if (const auto scan = table.scan.lock()) {
        if (scan->next == node) {
            scan->next = node == scan->stop ? nullptr : next;
        }
        if (scan->stop == node) {
            scan->stop = scan->next ? previous : nullptr;
        }
    }
    if (previous) {
        previous->second.next = next;
    } else {
        table.head = next;
    }
    if (next) {
        next->second.previous = previous;
    } else {
        table.tail = previous;
    }
    table.entries.erase(it);
}

size_t KvcsIndex::RemoveIfUnchanged(const TenantId& tenant,
                                    const std::string& backend_id, UUID epoch,
                                    std::span<const KvcsIndexItem> items) {
    const auto context = ContextForTenant(tenant);
    if (epoch != epoch_ || !context || context->backend != backend_id) {
        return 0;
    }
    size_t removed = 0;
    for (const auto& item : items) {
        auto& shard = shards_[ShardFor(item.key)];
        std::unique_lock lock(shard.mutex);
        const auto table = shard.tenants.find(tenant);
        if (table == shard.tenants.end()) {
            continue;
        }
        const auto it =
            FindEntry(table->second.entries, item.key,
                      EncodeKey(item.key, table->second.dictionary.get()));
        if (it == table->second.entries.end() ||
            it->second.entry.registration_seq != item.entry.registration_seq) {
            continue;
        }
        Erase(table->second, it);
        if (table->second.entries.empty()) {
            shard.tenants.erase(table);
        }
        size_.fetch_sub(1, std::memory_order_relaxed);
        ++removed;
    }
    return removed;
}

size_t KvcsIndex::Remove(const TenantId& tenant,
                         std::span<const std::string> keys) {
    const auto context = ContextForTenant(tenant);
    if (!context) {
        return 0;
    }
    size_t removed = 0;
    for (const auto& key : keys) {
        auto& shard = shards_[ShardFor(key)];
        std::unique_lock lock(shard.mutex);
        const auto table = shard.tenants.find(tenant);
        if (table == shard.tenants.end()) {
            continue;
        }
        const auto it =
            FindEntry(table->second.entries, key,
                      EncodeKey(key, table->second.dictionary.get()));
        if (it == table->second.entries.end()) {
            continue;
        }
        Erase(table->second, it);
        if (table->second.entries.empty()) {
            shard.tenants.erase(table);
        }
        size_.fetch_sub(1, std::memory_order_relaxed);
        ++removed;
    }
    return removed;
}

size_t KvcsIndex::Clear(const TenantId& tenant) {
    size_t removed = 0;
    for (size_t i = 0; i < shard_count_; ++i) {
        auto& shard = shards_[i];
        std::unique_lock lock(shard.mutex);
        const auto table = shard.tenants.find(tenant);
        if (table == shard.tenants.end()) {
            continue;
        }
        const auto count = table->second.entries.size();
        if (const auto scan = table->second.scan.lock()) {
            scan->next = nullptr;
            scan->stop = nullptr;
        }
        shard.tenants.erase(table);
        size_.fetch_sub(count, std::memory_order_relaxed);
        removed += count;
    }
    return removed;
}

std::vector<KvcsIndexItem> KvcsIndex::Scan(const TenantId& tenant,
                                           const std::string& backend_id,
                                           Cursor& cursor, size_t limit) const {
    std::vector<KvcsIndexItem> items;
    if (limit == 0 || cursor.shard >= shard_count_) {
        return items;
    }
    const auto context = ContextForTenant(tenant);
    if (!context || context->backend != backend_id) {
        cursor.shard = shard_count_;
        cursor.state.reset();
        return items;
    }
    constexpr size_t kLockBatchLimit = 256;
    while (items.size() < limit && cursor.shard < shard_count_) {
        const auto batch_size = std::min(limit - items.size(), kLockBatchLimit);
        const auto required_capacity = items.size() + batch_size;
        if (required_capacity > items.capacity()) {
            const auto capacity = items.capacity();
            items.reserve(
                std::max(required_capacity,
                         capacity + std::min(capacity, limit - capacity)));
        }
        auto& shard = shards_[cursor.shard];
        std::unique_lock lock(shard.mutex);
        if (cursor.state &&
            (cursor.state->epoch != epoch_ || cursor.state->tenant != tenant ||
             cursor.state->shard != cursor.shard)) {
            cursor.state.reset();
        }
        const auto table = shard.tenants.find(tenant);
        if (table == shard.tenants.end() ||
            (cursor.state && !cursor.state->next)) {
            ++cursor.shard;
            cursor.state.reset();
            continue;
        }
        auto& entries = table->second;
        const auto* dictionary = entries.dictionary.get();
        const auto active = entries.scan.lock();
        if (active && active != cursor.state) {
            throw std::logic_error(
                "KVCS shard already has an active scan cursor");
        }
        if (!cursor.state) {
            cursor.state = std::make_shared<ScanState>(ScanState{
                epoch_, tenant, cursor.shard, entries.head, entries.tail});
            entries.scan = cursor.state;
        }
        auto& state = *cursor.state;
        // Map node addresses survive rehash; the frozen stop excludes appends.
        for (size_t count = 0; count < batch_size && state.next; ++count) {
            auto* node = state.next;
            items.push_back(
                {DecodeKey(node->first, dictionary), node->second.entry});
            state.next = node == state.stop ? nullptr : node->second.next;
        }
        if (!state.next) {
            ++cursor.shard;
            cursor.state.reset();
        }
    }
    return items;
}

KvcsIndex::KeyStorageStats KvcsIndex::GetKeyStorageStats() const {
    KeyStorageStats stats;
    std::vector<std::shared_ptr<TenantContext>> contexts;
    {
        std::shared_lock lock(tenants_mutex_);
        contexts.reserve(backends_.size());
        for (const auto& [tenant, context] : backends_) {
            contexts.push_back(context);
        }
    }
    for (const auto& context : contexts) {
        if (const auto dictionary = context->LoadPrefixes()) {
            stats.prefix_bytes += dictionary->prefix_bytes;
            stats.prefix_count += dictionary->by_id.size();
        }
    }
    for (size_t i = 0; i < shard_count_; ++i) {
        const auto& shard = shards_[i];
        std::shared_lock lock(shard.mutex);
        for (const auto& [tenant, table] : shard.tenants) {
            for (const auto& node : table.entries) {
                stats.key_bytes += node.first.size();
                stats.key_capacity_bytes += node.first.capacity();
            }
        }
    }
    return stats;
}

size_t KvcsIndex::Size() const { return size_.load(std::memory_order_relaxed); }

}  // namespace mooncake
