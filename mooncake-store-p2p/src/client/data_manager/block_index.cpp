#include "client/data_manager/block_index.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <exception>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <string_view>
#include <unordered_map>
#include <utility>

#include <glog/logging.h>

#include "client/data_manager/frequency_sketch.h"
#include "common/utils.h"

namespace mooncake {
namespace {

enum class Ordering { LRU, MULTI_LRU, TINY_LFU_LRU };

std::optional<Ordering> OrderingFromType(std::string_view type) {
    if (type == "lru") return Ordering::LRU;
    if (type == "multi_lru") return Ordering::MULTI_LRU;
    if (type == "tinylfu_lru") return Ordering::TINY_LFU_LRU;
    return std::nullopt;
}

BandThresholds ResolveThresholds(const BlockIndexConfig& config) {
    BandThresholds thresholds;
    if (config.band_warm_threshold > 0) {
        thresholds.warm = config.band_warm_threshold;
    }
    if (config.band_hot_threshold > 0) {
        thresholds.hot = config.band_hot_threshold;
    }
    if (config.band_veryhot_threshold > 0) {
        thresholds.very_hot = config.band_veryhot_threshold;
    }
    return thresholds;
}

/**
 * One container owns each immutable entry and its ordering links. unordered_map
 * keeps node addresses stable across rehashes, so intrusive chains need neither
 * a second map nor separately allocated list nodes.
 *
 * Membership changes and accesses take ordering_mu_ before one shard's mutex.
 * Lookup, Stats and SnapshotShard take only a shard shared lock and never
 * inspect links. Selection and background reordering need only ordering_mu_:
 * all nodes and their immutable entries remain stable under that lock.
 */
class OrderedBlockIndex : public BlockIndex {
   public:
    OrderedBlockIndex(const BlockIndexConfig& config, const UUID& tiler_id)
        : max_victim_candidates_(config.max_victim_candidates),
          max_load_factor_(config.max_load_factor),
          tiler_id_(tiler_id),
          thresholds_(ResolveThresholds(config)) {
        shards_.reserve(config.shard_count);
        for (size_t i = 0; i < config.shard_count; ++i) {
            auto shard = std::make_unique<Shard>();
            shard->entries.max_load_factor(max_load_factor_);
            shards_.push_back(std::move(shard));
        }
    }

    tl::expected<ImmutableBlock, ErrorCode> insert(
        CompletedBlock&& block,
        const BlockRegistrationHandle& registration) final {
        // Consume before validation, including failures before entry creation.
        CompletedBlock owned = std::move(block);
        if (!owned) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        if (!registration)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

        try {
            // Keep an owner outside the lock scope even while emplace is
            // constructing a map node: a failed allocation must never perform
            // the physical free while holding an index lock.
            auto entry = make_entry_(std::move(owned), registration, tiler_id_);
            const RegistrationId registration_id = registration.id();
            const size_t shard_id = shard_for(registration_id);
            auto& shard = *shards_[shard_id];
            {
                auto order_lock = lock_ordering_();
                std::unique_lock<std::shared_mutex> shard_lock(shard.mu);
                if (shard.entries.find(registration_id) !=
                    shard.entries.end()) {
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_ALREADY_EXISTS);
                }
                // Interleave per-shard sequences for unique tiler-local ids.
                const size_t shard_count = shards_.size();
                if (shard.next_block_sequence == 0 ||
                    shard.next_block_sequence >
                        (std::numeric_limits<uint64_t>::max() - shard_id) /
                            shard_count) {
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
                entry->block.id.local_id =
                    shard.next_block_sequence * shard_count + shard_id;
                auto [it, inserted] =
                    shard.entries.try_emplace(registration_id, entry);
                // The duplicate was checked while holding the same lock.
                (void)inserted;
                Node& node = it->second;
                // No allocations follow emplace: publication and attachment
                // either both succeed or leave the shard entirely unchanged.
                link_mru_(node, record_touch_(node));
                ++shard.next_block_sequence;
                shard.indexed_bytes += entry->block.size_bytes;
            }
            return ImmutableBlock(std::move(entry));
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "BlockIndex::insert failed, tiler=" << tiler_id_
                << ", key=" << registration.key()
                << ", error=" << ErrorCode::INTERNAL_ERROR << ": " << e.what();
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        } catch (...) {
            LOG_EVERY_N(ERROR, 100)
                << "BlockIndex::insert unknown exception, tiler=" << tiler_id_
                << ", key=" << registration.key()
                << ", error=" << ErrorCode::INTERNAL_ERROR;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    std::optional<ImmutableBlock> lookup(
        const BlockRegistrationHandle& registration) const final {
        if (!registration) return std::nullopt;
        const RegistrationId id = registration.id();
        const auto& shard = *shards_[shard_for(id)];
        BlockEntryPtr entry;
        {
            std::shared_lock<std::shared_mutex> lock(shard.mu);
            const auto it = shard.entries.find(id);
            if (it == shard.entries.end()) return std::nullopt;
            entry = it->second.entry;
        }
        return ImmutableBlock(std::move(entry));
    }

    BlockEntryPtr erase(const BlockRegistrationHandle& registration,
                        std::optional<BlockId> expected_id) final {
        if (!registration) return nullptr;
        return erase_by_id(registration.id(), expected_id);
    }

    BlockEntryPtr erase_by_id(RegistrationId registration_id,
                              std::optional<BlockId> expected_id) final {
        auto& shard = *shards_[shard_for(registration_id)];
        BlockEntryPtr detached;
        {
            auto order_lock = lock_ordering_();
            std::unique_lock<std::shared_mutex> shard_lock(shard.mu);
            auto it = shard.entries.find(registration_id);
            if (it == shard.entries.end()) return nullptr;
            Node& node = it->second;
            if (expected_id && !(node.entry->block.id == *expected_id)) {
                return nullptr;
            }
            unlink_(node);
            detached = std::move(node.entry);
            shard.indexed_bytes -= detached->block.size_bytes;
            shard.entries.erase(it);
        }
        return detached;
    }

    void on_access(const BlockToken& token) final {
        if (!(token.tiler_id == tiler_id_)) return;
        auto& shard = *shards_[shard_for(token.registration_id)];
        auto order_lock = lock_ordering_();
        std::unique_lock<std::shared_mutex> shard_lock(shard.mu);
        const auto it = shard.entries.find(token.registration_id);
        if (it == shard.entries.end()) return;
        Node& node = it->second;
        if (!(node.entry->block.id == token.block_id)) return;
        // Validate before recording frequency: a delayed access must not heat
        // the newer block that replaced the one its token names.
        const size_t band = record_touch_(node);
        unlink_(node);
        link_mru_(node, band);
    }

    std::vector<BlockToken> select_victims(size_t target_bytes) final {
        std::vector<BlockToken> victims;
        if (target_bytes == 0) return victims;
        size_t collected = 0;
        auto order_lock = lock_ordering_();
        for (size_t band = 0; band < tails_.size(); ++band) {
            for (const Node* node = tails_[band]; node; node = node->previous) {
                const Block& block = node->entry->block;
                BlockToken token;
                token.key = block.key;
                token.registration_id = block.registration.id();
                token.registration = block.registration.downgrade();
                token.tiler_id = tiler_id_;
                token.block_id = block.id;
                token.size_bytes = block.size_bytes;
                victims.push_back(std::move(token));
                // Subtract from the remaining target to avoid overflowing the
                // byte sum when selecting very large blocks.
                if (block.size_bytes >= target_bytes - collected ||
                    victims.size() >= max_victim_candidates_) {
                    return victims;
                }
                collected += block.size_bytes;
            }
        }
        return victims;
    }

    std::vector<BlockEntryPtr> snapshot_shard(size_t shard_id) const final {
        std::vector<BlockEntryPtr> out;
        if (shard_id >= shards_.size()) return out;
        const auto& shard = *shards_[shard_id];
        std::shared_lock<std::shared_mutex> lock(shard.mu);
        out.reserve(shard.entries.size());
        for (const auto& [id, node] : shard.entries) {
            out.push_back(node.entry);
        }
        return out;
    }

    std::vector<BlockEntryPtr> drain() final {
        std::vector<BlockEntryPtr> out;
        for (auto& shard : shards_) {
            EntryMap taken;
            taken.max_load_factor(max_load_factor_);
            {
                auto order_lock = lock_ordering_();
                std::unique_lock<std::shared_mutex> shard_lock(shard->mu);
                for (auto& [id, node] : shard->entries) unlink_(node);
                taken.swap(shard->entries);
                shard->indexed_bytes = 0;
            }
            // Reserve and destruction both happen outside the locks. Concurrent
            // inserts into a drained shard belong to the next drain operation.
            out.reserve(out.size() + taken.size());
            for (auto& [id, node] : taken) {
                out.push_back(std::move(node.entry));
            }
        }
        return out;
    }

    size_t shard_count() const final { return shards_.size(); }

    BlockIndexStats stats() const final {
        BlockIndexStats stats;
        for (const auto& shard : shards_) {
            std::shared_lock<std::shared_mutex> lock(shard->mu);
            stats.entry_count += shard->entries.size();
            stats.indexed_bytes += shard->indexed_bytes;
        }
        return stats;
    }

    UUID tiler_id() const final { return tiler_id_; }

    size_t shard_for(RegistrationId id) const final {
        return RegistrationIdHash{}(id) % shards_.size();
    }

   protected:
    struct Node {
        explicit Node(BlockEntryPtr value) : entry(std::move(value)) {}
        BlockEntryPtr entry;
        uint64_t access_count = 0;
        size_t band = 0;
        Node* previous = nullptr;  // toward the band's MRU
        Node* next = nullptr;      // toward the band's LRU
    };

    size_t band_for_(uint64_t frequency) const noexcept {
        return static_cast<size_t>(BandOf(frequency, thresholds_));
    }

    // Keep the ordering lock for the entire traversal, including any moves.
    [[nodiscard]] std::lock_guard<std::mutex> lock_ordering_() {
        return std::lock_guard<std::mutex>(ordering_mu_);
    }

    Node* band_head_(size_t band) noexcept { return heads_[band]; }

    void move_to_lru_(Node& node, size_t band) noexcept {
        unlink_(node);
        node.band = band;
        node.next = nullptr;
        node.previous = tails_[band];
        if (node.previous) node.previous->next = &node;
        if (!heads_[band]) heads_[band] = &node;
        tails_[band] = &node;
    }

   private:
    // Hooks run under ordering_mu_ and must not allocate or throw. Record
    // one touch per successful insertion or validated access.
    virtual size_t record_touch_(Node& node) noexcept = 0;
    virtual void before_unlink_(const Node&) noexcept {}

    using EntryMap =
        std::unordered_map<RegistrationId, Node, RegistrationIdHash>;
    struct Shard {
        mutable std::shared_mutex mu;
        EntryMap entries;
        uint64_t next_block_sequence = 1;
        size_t indexed_bytes = 0;
    };

    void link_mru_(Node& node, size_t band) noexcept {
        node.band = band;
        node.previous = nullptr;
        node.next = heads_[band];
        if (node.next) node.next->previous = &node;
        if (!tails_[band]) tails_[band] = &node;
        heads_[band] = &node;
    }

    void unlink_(Node& node) noexcept {
        before_unlink_(node);
        if (node.previous) {
            node.previous->next = node.next;
        } else {
            heads_[node.band] = node.next;
        }
        if (node.next) {
            node.next->previous = node.previous;
        } else {
            tails_[node.band] = node.previous;
        }
        node.previous = nullptr;
        node.next = nullptr;
    }

    const size_t max_victim_candidates_;
    const float max_load_factor_;
    const UUID tiler_id_;
    const BandThresholds thresholds_;
    std::mutex ordering_mu_;
    std::array<Node*, NUM_HEAT_BANDS> heads_{};
    std::array<Node*, NUM_HEAT_BANDS> tails_{};
    std::vector<std::unique_ptr<Shard>> shards_;
};

class LruBlockIndex final : public OrderedBlockIndex {
   public:
    using OrderedBlockIndex::OrderedBlockIndex;

   private:
    size_t record_touch_(Node&) noexcept override {
        return static_cast<size_t>(HeatBand::COLD);
    }
};

class MultiLruBlockIndex final : public OrderedBlockIndex {
   public:
    using OrderedBlockIndex::OrderedBlockIndex;

   private:
    size_t record_touch_(Node& node) noexcept override {
        if (node.access_count < std::numeric_limits<uint64_t>::max()) {
            ++node.access_count;
        }
        return band_for_(node.access_count);
    }
};

class TinyLfuLruBlockIndex final : public OrderedBlockIndex {
   public:
    TinyLfuLruBlockIndex(const BlockIndexConfig& config, const UUID& tiler_id,
                         size_t capacity)
        : OrderedBlockIndex(config, tiler_id),
          sketch_(resolve_sketch_capacity_(config, capacity)) {}

    Clock::time_point maintain_if_due(const Clock& clock) override {
        if (clock.now() < scan_.next_scan) return scan_.next_scan;

        const auto interval = scan_decayed_bands_();
        scan_.next_scan = clock.now() + interval;
        return scan_.next_scan;
    }

   private:
    static constexpr size_t SCAN_BATCH_SIZE = 32;
    static constexpr auto SCAN_LOCK_BUDGET = std::chrono::microseconds(10);
    static constexpr auto IDLE_POLL_INTERVAL = std::chrono::milliseconds(20);
    static constexpr auto SCAN_INTERVAL = std::chrono::milliseconds(1);
    static constexpr auto CATCH_UP_INTERVAL = std::chrono::microseconds(250);

    static size_t resolve_sketch_capacity_(const BlockIndexConfig& config,
                                           size_t capacity) {
        constexpr size_t DEFAULT_SKETCH_CAPACITY = 1u << 16;
        constexpr size_t MIN_SKETCH_CAPACITY = 1u << 10;
        constexpr size_t MAX_SKETCH_CAPACITY = 1u << 20;
        if (config.sketch_capacity > 0) return config.sketch_capacity;
        if (capacity == 0) return DEFAULT_SKETCH_CAPACITY;
        return std::clamp(capacity, MIN_SKETCH_CAPACITY, MAX_SKETCH_CAPACITY);
    }

    struct DecayScanState {
        // Only the maintenance worker reads or writes this deadline.
        Clock::time_point next_scan = Clock::time_point::min();

        // Protected by the ordering lock. The cursor borrows a linked node.
        // While idle, epoch identifies the last completed sweep.
        size_t band = NUM_HEAT_BANDS;
        Node* cursor = nullptr;
        uint64_t epoch = 0;
        std::chrono::microseconds batch_interval = SCAN_INTERVAL;
    };

    size_t record_touch_(Node& node) noexcept override {
        const auto hash = StringHash{}(node.entry->block.key);
        return band_for_(sketch_.increment_and_estimate(hash));
    }

    void before_unlink_(const Node& node) noexcept override {
        // Access, erase and drain can detach the next node between batches.
        if (scan_.cursor == &node) scan_.cursor = node.next;
    }

    std::chrono::microseconds scan_decayed_bands_() {
        auto order_lock = lock_ordering_();
        const auto deadline =
            std::chrono::steady_clock::now() + SCAN_LOCK_BUDGET;
        const uint64_t latest_epoch = sketch_.reset_count();
        if (scan_.band == NUM_HEAT_BANDS) {
            if (latest_epoch == scan_.epoch) return IDLE_POLL_INTERVAL;
            scan_.epoch = latest_epoch;
            scan_.band = static_cast<size_t>(HeatBand::WARM);
            scan_.cursor = band_head_(scan_.band);
        } else if (latest_epoch != scan_.epoch) {
            // Finish the current sweep even if resets outpace the worker.
            // The next sweep will fold all intervening resets into one.
            scan_.batch_interval = CATCH_UP_INTERVAL;
        }

        size_t examined = 0;
        for (;;) {
            // Lower bands are already finished when we append to their LRU
            // ends. New insertions and accesses land behind us at the MRU.
            while (!scan_.cursor) {
                if (++scan_.band == NUM_HEAT_BANDS) {
                    if (latest_epoch != scan_.epoch) return CATCH_UP_INTERVAL;
                    scan_.batch_interval = SCAN_INTERVAL;
                    return IDLE_POLL_INTERVAL;
                }
                scan_.cursor = band_head_(scan_.band);
            }
            // Always make progress, even if the first node uses the budget.
            if (examined == SCAN_BATCH_SIZE ||
                (examined && std::chrono::steady_clock::now() >= deadline)) {
                return scan_.batch_interval;
            }
            Node& node = *scan_.cursor;
            scan_.cursor = node.next;
            ++examined;
            const auto hash = StringHash{}(node.entry->block.key);
            const size_t band = band_for_(sketch_.estimate(hash));
            if (band < node.band) move_to_lru_(node, band);
        }
    }

    FrequencySketch sketch_;
    DecayScanState scan_;
};

}  // namespace

std::shared_ptr<BlockEntry> BlockIndex::make_entry_(
    CompletedBlock&& block, const BlockRegistrationHandle& registration,
    const UUID& tiler_id) {
    Block value;
    value.id.tiler_id = tiler_id;
    value.id.generation = block.physical_id().generation;
    value.size_bytes = block.size();
    value.key = std::move(block.key_);
    value.allocation = std::move(block.allocation_);
    value.registration = registration;
    block.armed_ = false;
    return std::make_shared<BlockEntry>(std::move(value));
}

tl::expected<void, ErrorCode> ValidateBlockIndexConfig(
    const BlockIndexConfig& config) {
    if (config.shard_count == 0) {
        LOG(ERROR) << "block_index.shard_count must be greater than zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!(config.max_load_factor > 0.0F) || config.max_load_factor > 1.0F) {
        LOG(ERROR) << "block_index.max_load_factor must be in (0, 1], got "
                   << config.max_load_factor;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!OrderingFromType(config.type)) {
        LOG(ERROR) << "Unknown block index type '" << config.type
                   << "'; expected lru, multi_lru or tinylfu_lru";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.max_victim_candidates == 0) {
        LOG(ERROR) << "block_index.max_victim_candidates must be greater "
                      "than zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const BandThresholds thresholds = ResolveThresholds(config);
    if (thresholds.hot <= thresholds.warm ||
        thresholds.very_hot <= thresholds.hot) {
        LOG(ERROR) << "block_index band thresholds must be strictly "
                      "increasing, got warm="
                   << thresholds.warm << " hot=" << thresholds.hot
                   << " veryhot=" << thresholds.very_hot;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<std::unique_ptr<BlockIndex>, ErrorCode> CreateBlockIndex(
    const BlockIndexConfig& config, const UUID& tiler_id, size_t capacity) {
    const auto valid = ValidateBlockIndexConfig(config);
    if (!valid) return tl::make_unexpected(valid.error());
    if (IsZeroUUID(tiler_id)) {
        LOG(ERROR) << "CreateBlockIndex needs a real tiler id";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    try {
        std::unique_ptr<BlockIndex> index;
        switch (*OrderingFromType(config.type)) {
            case Ordering::LRU:
                index = std::make_unique<LruBlockIndex>(config, tiler_id);
                break;
            case Ordering::MULTI_LRU:
                index = std::make_unique<MultiLruBlockIndex>(config, tiler_id);
                break;
            case Ordering::TINY_LFU_LRU:
                index = std::make_unique<TinyLfuLruBlockIndex>(config, tiler_id,
                                                               capacity);
                break;
        }
        return index;
    } catch (const std::exception& e) {
        LOG(ERROR) << "CreateBlockIndex failed, type=" << config.type
                   << ", tiler=" << tiler_id
                   << ", error=" << ErrorCode::INTERNAL_ERROR << ": "
                   << e.what();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG(ERROR) << "CreateBlockIndex unknown exception, type=" << config.type
                   << ", tiler=" << tiler_id
                   << ", error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

}  // namespace mooncake
