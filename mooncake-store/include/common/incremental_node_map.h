#pragma once

#include <algorithm>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <limits>
#include <memory>
#include <new>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>

#include <boost/intrusive/unordered_set.hpp>

namespace mooncake {

// Externally synchronized, single-table, node-stable hash map backed by
// Boost.Intrusive incremental linear hashing.
//
// Key/Value addresses stay stable across splits, merges, and bucket-array
// swaps (including non-movable Values). Iterators stay valid across reads and
// erase(iterator); mutations that step incremental rehash may move nodes and
// invalidate iterators. PlannedGrow/PlannedShrink/AllocateBuckets/
// CommitBuckets/ReleaseIfEmpty/try_emplace_no_resize/extract_node let callers
// keep bucket-array allocation/free and node destruction outside locks.
template <typename Key, typename Value, typename Hash = std::hash<Key>,
          typename KeyEqual = std::equal_to<Key>>
class IncrementalNodeMap {
    static_assert(
        std::is_empty_v<Hash> && std::is_empty_v<KeyEqual> &&
            std::is_nothrow_default_constructible_v<Hash> &&
            std::is_nothrow_default_constructible_v<KeyEqual>,
        "IncrementalNodeMap requires stateless nothrow-default-constructible "
        "Hash and KeyEqual functors");

   public:
    using key_type = Key;
    using mapped_type = Value;
    using value_type = std::pair<const Key, Value>;
    using hasher = Hash;
    using key_equal = KeyEqual;
    using size_type = size_t;

    static constexpr uint16_t kLoadDenom = 1024;
    static constexpr uint16_t kDefaultGrowLoadNum = 768;    // 0.75
    static constexpr uint16_t kDefaultShrinkLoadNum = 256;  // 0.25
    static constexpr size_t kDefaultInitialBuckets = 16;
    static constexpr size_t kDefaultMinShrinkBuckets = 1024;
    static constexpr size_t kDefaultGrowStepsPerOp = 4;
    static constexpr size_t kDefaultShrinkStepsPerOp = 8;
    static constexpr size_t kMaxAdaptiveGrowSteps = 64;
    static constexpr size_t kMaxAdaptiveShrinkSteps = 64;

    enum class ResizeKind : uint8_t { kNone, kInit, kGrow, kShrink };

    struct ResizePlan {
        size_t target_buckets = 0;
        ResizeKind kind = ResizeKind::kNone;

        explicit operator bool() const noexcept {
            return kind != ResizeKind::kNone;
        }
    };

    struct Node {
        boost::intrusive::unordered_set_member_hook<
            boost::intrusive::link_mode<boost::intrusive::normal_link>,
            boost::intrusive::store_hash<true>>
            hook;
        value_type entry;

        template <typename K, typename... Args>
        explicit Node(K&& key, Args&&... args)
            : entry(std::piecewise_construct,
                    std::forward_as_tuple(std::forward<K>(key)),
                    std::forward_as_tuple(std::forward<Args>(args)...)) {}

        Node(const Node&) = delete;
        Node& operator=(const Node&) = delete;
        Node(Node&&) = delete;
        Node& operator=(Node&&) = delete;
    };

    using NodeHandle = std::unique_ptr<Node>;

   private:
    // Cap below 2^(digits - 16) so `bc * uint16_t` threshold products can
    // never overflow `size_t`.
    static constexpr size_t kMaxPow2 =
        size_t{1} << (std::numeric_limits<size_t>::digits - 16);
    static constexpr size_t kMaxMinShrinkBuckets =
        kMaxPow2 < (size_t{1} << 31) ? kMaxPow2 : (size_t{1} << 31);

    static constexpr size_t MixHash(size_t hash) noexcept {
        uint64_t x = static_cast<uint64_t>(hash);
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33;
        x *= 0xc4ceb9fe1a85ec53ULL;
        x ^= x >> 33;
        return static_cast<size_t>(x);
    }

    static constexpr size_t ClampPow2(size_t n, size_t max_cap) noexcept {
        if (n <= kDefaultInitialBuckets) {
            return kDefaultInitialBuckets;
        }
        return n >= max_cap ? max_cap : std::bit_ceil(n);
    }

    bool BelowShrinkLoad(size_t n, size_t bc) const noexcept {
        return n * kLoadDenom < bc * static_cast<size_t>(shrink_load_num_);
    }

    bool BelowSplitLoad(size_t n, size_t bc) const noexcept {
        const size_t shrink = static_cast<size_t>(shrink_load_num_);
        const size_t split_num = shrink + std::max<size_t>(1, shrink / 4);
        return n * kLoadDenom < bc * split_num;
    }

    template <typename T, typename = void>
    struct IsTransparent : std::false_type {};
    template <typename T>
    struct IsTransparent<T, std::void_t<typename T::is_transparent>>
        : std::true_type {};
    static constexpr bool kTransparent =
        IsTransparent<Hash>::value && IsTransparent<KeyEqual>::value;

    template <typename T>
    static decltype(auto) KeyView(const T& key_or_node) noexcept {
        if constexpr (std::is_same_v<std::remove_cvref_t<T>, Node>) {
            return (key_or_node.entry.first);
        } else {
            return (key_or_node);
        }
    }

    struct NodeHash {
        template <typename T>
        size_t operator()(const T& key_or_node) const noexcept(
            noexcept(static_cast<size_t>(Hash{}(KeyView(key_or_node))))) {
            return MixHash(static_cast<size_t>(Hash{}(KeyView(key_or_node))));
        }
    };

    struct NodeEqual {
        template <typename Lhs, typename Rhs>
        bool operator()(const Lhs& lhs, const Rhs& rhs) const
            noexcept(noexcept(static_cast<bool>(KeyEqual{}(KeyView(lhs),
                                                           KeyView(rhs))))) {
            return static_cast<bool>(KeyEqual{}(KeyView(lhs), KeyView(rhs)));
        }
    };

    template <typename K>
    static constexpr bool kNothrowLookup =
        noexcept(NodeHash{}(std::declval<const K&>())) &&
        noexcept(
            NodeEqual{}(std::declval<const K&>(), std::declval<const Node&>()));

    using Set = boost::intrusive::unordered_set<
        Node,
        boost::intrusive::member_hook<Node, decltype(Node::hook), &Node::hook>,
        boost::intrusive::hash<NodeHash>, boost::intrusive::equal<NodeEqual>,
        boost::intrusive::power_2_buckets<true>,
        boost::intrusive::incremental<true>,
        boost::intrusive::linear_buckets<true>,
        boost::intrusive::store_hash<true>,
        boost::intrusive::compare_hash<true>,
        boost::intrusive::constant_time_size<true>>;

    // `unordered_set` expects `linear_buckets<true>` (it silently ignores
    // `linear<true>`); guard that all required options are actually active.
    static_assert(Set::linear_buckets && Set::incremental &&
                      Set::power_2_buckets && Set::store_hash &&
                      Set::compare_hash && Set::constant_time_size,
                  "Boost.Intrusive incremental linear hashing options must "
                  "be active");

    using BucketType = typename Set::bucket_type;
    using BucketTraits = typename Set::bucket_traits;

   public:
    // Owns a backing bucket array for off-lock allocation and deallocation.
    struct BucketBuffer {
        [[nodiscard]] bool empty() const noexcept { return data == nullptr; }
        [[nodiscard]] size_t bucket_count() const noexcept {
            return data ? usable_buckets : 0;
        }

       private:
        friend class IncrementalNodeMap;
        std::unique_ptr<BucketType[]> data;
        size_t usable_buckets = 0;
        ResizeKind kind = ResizeKind::kNone;
    };

    template <bool kConst>
    class BasicIterator {
       public:
        using set_iterator =
            std::conditional_t<kConst, typename Set::const_iterator,
                               typename Set::iterator>;
        using iterator_category = std::forward_iterator_tag;
        using value_type = IncrementalNodeMap::value_type;
        using difference_type = std::ptrdiff_t;
        using pointer =
            std::conditional_t<kConst, const value_type*, value_type*>;
        using reference =
            std::conditional_t<kConst, const value_type&, value_type&>;

        BasicIterator() noexcept = default;

        template <bool OtherConst>
            requires(kConst && !OtherConst)
        BasicIterator(const BasicIterator<OtherConst>& other) noexcept
            : it_(other.it_) {}

        reference operator*() const noexcept { return it_->entry; }
        pointer operator->() const noexcept { return &it_->entry; }
        std::conditional_t<kConst, const Node&, Node&> node() const noexcept {
            return *it_;
        }

        BasicIterator& operator++() noexcept {
            ++it_;
            return *this;
        }
        BasicIterator operator++(int) noexcept {
            BasicIterator tmp = *this;
            ++it_;
            return tmp;
        }

        friend bool operator==(const BasicIterator& a,
                               const BasicIterator& b) noexcept {
            return a.it_ == b.it_;
        }
        friend bool operator!=(const BasicIterator& a,
                               const BasicIterator& b) noexcept {
            return a.it_ != b.it_;
        }

       private:
        friend class IncrementalNodeMap;
        template <bool>
        friend class BasicIterator;
        explicit BasicIterator(set_iterator it) noexcept : it_(it) {}

        set_iterator it_{};
    };

    using iterator = BasicIterator<false>;
    using const_iterator = BasicIterator<true>;

    IncrementalNodeMap() noexcept = default;
    IncrementalNodeMap(
        uint16_t grow_load_num, uint16_t shrink_load_num,
        size_t min_shrink_buckets = kDefaultMinShrinkBuckets) noexcept {
        set_thresholds(grow_load_num, shrink_load_num, min_shrink_buckets);
    }

    IncrementalNodeMap(const IncrementalNodeMap&) = delete;
    IncrementalNodeMap& operator=(const IncrementalNodeMap&) = delete;
    IncrementalNodeMap(IncrementalNodeMap&&) = delete;
    IncrementalNodeMap& operator=(IncrementalNodeMap&&) = delete;

    ~IncrementalNodeMap() { clear(); }

    void set_thresholds(
        uint16_t grow_load_num, uint16_t shrink_load_num,
        size_t min_shrink_buckets = kDefaultMinShrinkBuckets) noexcept {
        assert(grow_load_num >= 4);
        assert(static_cast<size_t>(shrink_load_num) * 8 <
               static_cast<size_t>(grow_load_num) * 3);
        grow_load_num_ = grow_load_num;
        shrink_load_num_ = shrink_load_num;
        min_shrink_buckets_ = static_cast<uint32_t>(
            ClampPow2(min_shrink_buckets, kMaxMinShrinkBuckets));
    }

    [[nodiscard]] uint16_t grow_load_num() const noexcept {
        return grow_load_num_;
    }
    [[nodiscard]] uint16_t shrink_load_num() const noexcept {
        return shrink_load_num_;
    }
    [[nodiscard]] size_t min_shrink_buckets() const noexcept {
        return min_shrink_buckets_;
    }

    [[nodiscard]] size_t size() const noexcept {
        return set_.has_value() ? set_->size() : 0;
    }
    [[nodiscard]] bool empty() const noexcept { return size() == 0; }
    [[nodiscard]] size_t bucket_count() const noexcept {
        return set_.has_value() ? set_->bucket_count() : 0;
    }
    [[nodiscard]] size_t split_count() const noexcept {
        return set_.has_value() ? set_->split_count() : 0;
    }
    [[nodiscard]] size_t bucket_size(size_t n) const noexcept {
        return set_.has_value() ? set_->bucket_size(n) : 0;
    }

    // Full iteration is O(size + bucket_count) because Boost linear buckets
    // keep no global node list.
    [[nodiscard]] iterator begin() noexcept {
        if (!set_.has_value()) {
            return iterator();
        }
        return set_->empty() ? iterator(set_->end()) : iterator(set_->begin());
    }
    [[nodiscard]] iterator end() noexcept {
        return set_.has_value() ? iterator(set_->end()) : iterator();
    }
    [[nodiscard]] const_iterator begin() const noexcept {
        if (!set_.has_value()) {
            return const_iterator();
        }
        return set_->empty() ? const_iterator(set_->end())
                             : const_iterator(set_->begin());
    }
    [[nodiscard]] const_iterator end() const noexcept {
        return set_.has_value() ? const_iterator(set_->end())
                                : const_iterator();
    }
    [[nodiscard]] const_iterator cbegin() const noexcept { return begin(); }
    [[nodiscard]] const_iterator cend() const noexcept { return end(); }

    void clear() noexcept {
        if (set_.has_value()) {
            set_->clear_and_dispose([](Node* p) { NodeHandle(p).reset(); });
            set_.reset();
        }
        buckets_.reset();
    }

    [[nodiscard]] iterator find(const Key& key) noexcept(kNothrowLookup<Key>) {
        return FindImpl(key);
    }

    template <typename K>
        requires kTransparent
    [[nodiscard]] iterator find(const K& key) noexcept(kNothrowLookup<K>) {
        return FindImpl(key);
    }

    [[nodiscard]] const_iterator find(const Key& key) const
        noexcept(kNothrowLookup<Key>) {
        return FindImpl(key);
    }

    template <typename K>
        requires kTransparent
    [[nodiscard]] const_iterator find(const K& key) const
        noexcept(kNothrowLookup<K>) {
        return FindImpl(key);
    }

    [[nodiscard]] bool contains(const Key& key) const
        noexcept(kNothrowLookup<Key>) {
        return find(key) != end();
    }

    template <typename K>
        requires kTransparent
    [[nodiscard]] bool contains(const K& key) const
        noexcept(kNothrowLookup<K>) {
        return find(key) != end();
    }

    [[nodiscard]] iterator iterator_to(Node& node) noexcept {
        assert(set_.has_value());
        return iterator(set_->iterator_to(node));
    }
    [[nodiscard]] const_iterator iterator_to(const Node& node) const noexcept {
        assert(set_.has_value());
        return const_iterator(set_->iterator_to(node));
    }

    // Safe to call without holding any lock protecting the map.
    [[nodiscard]] static BucketBuffer AllocateBuckets(ResizePlan plan) {
        if (!plan) {
            return {};
        }
        const size_t cap = ClampPow2(plan.target_buckets, kMaxPow2);
        BucketBuffer buf;
        buf.data = std::make_unique<BucketType[]>(cap + Set::bucket_overhead);
        buf.usable_buckets = cap;
        buf.kind = plan.kind;
        return buf;
    }

    // Splits eagerly into already-allocated upper buckets whenever load is
    // above the 1.25x shrink deadband (zero extra memory, avoids split/merge
    // ping-pong while keeping average load near full-table doubling).
    bool StepGrow(size_t max_steps = 0) noexcept {
        if (!set_.has_value()) {
            return false;
        }
        const size_t bc = set_->bucket_count();
        if (set_->split_count() >= bc || BelowSplitLoad(set_->size(), bc)) {
            return false;
        }
        if (max_steps == 0) {
            const size_t grow_num = std::max<size_t>(1, grow_load_num_);
            size_t steps = std::max<size_t>(
                kDefaultGrowStepsPerOp, (kLoadDenom + grow_num - 1) / grow_num);
            if (set_->size() * kLoadDenom >= bc * grow_num) {
                steps = kMaxAdaptiveGrowSteps;
            }
            max_steps = std::min<size_t>(kMaxAdaptiveGrowSteps, steps);
        }
        bool split = false;
        for (size_t i = 0; i < max_steps && set_->split_count() < bc; ++i) {
            set_->incremental_rehash(true);
            split = true;
        }
        return split;
    }

    void StepShrink(size_t max_steps = 0) noexcept {
        if (!set_.has_value() || set_->empty()) {
            return;
        }
        const size_t bc = set_->bucket_count();
        if (bc <= min_shrink_buckets_) {
            return;
        }
        const size_t half = bc / 2;
        if (set_->split_count() <= half || !BelowShrinkLoad(set_->size(), bc)) {
            return;
        }
        if (max_steps == 0) {
            const size_t pending = set_->split_count() - half;
            const size_t remaining = std::max<size_t>(1, set_->size() - 1);
            max_steps = std::min<size_t>(
                kMaxAdaptiveShrinkSteps,
                std::max<size_t>(kDefaultShrinkStepsPerOp,
                                 (pending + remaining - 1) / remaining));
        }
        for (size_t i = 0; i < max_steps && set_->split_count() > half; ++i) {
            set_->incremental_rehash(false);
        }
    }

    [[nodiscard]] ResizePlan PlannedGrow() const noexcept {
        if (!set_.has_value()) {
            return {kDefaultInitialBuckets, ResizeKind::kInit};
        }
        const size_t bc = set_->bucket_count();
        if (set_->split_count() == bc &&
            (set_->size() + 1) * kLoadDenom >=
                bc * static_cast<size_t>(grow_load_num_) &&
            bc < kMaxPow2) {
            return {bc * 2, ResizeKind::kGrow};
        }
        return {};
    }

    [[nodiscard]] ResizePlan PlannedShrink() const noexcept {
        if (!set_.has_value()) {
            return {};
        }
        const size_t bc = set_->bucket_count();
        if (bc <= min_shrink_buckets_ || set_->empty()) {
            return {};
        }
        if (set_->split_count() == bc / 2 &&
            BelowShrinkLoad(set_->size(), bc)) {
            return {bc / 2, ResizeKind::kShrink};
        }
        return {};
    }

    // Installs `buf` if its ResizeKind and size still match the table state.
    // Swapping bucket headers is O(old_bucket_count) without touching nodes.
    // Returns the retired buffer (or `buf` if rejected) for off-lock free.
    [[nodiscard]] BucketBuffer CommitBuckets(BucketBuffer&& buf) noexcept {
        if (buf.empty()) {
            return {};
        }
        if (buf.kind == ResizeKind::kInit) {
            if (set_.has_value() ||
                buf.usable_buckets != kDefaultInitialBuckets) {
                return std::move(buf);
            }
            set_.emplace(BucketTraits(
                buf.data.get(), buf.usable_buckets + Set::bucket_overhead));
            buckets_ = std::move(buf.data);
            buf.usable_buckets = 0;
            buf.kind = ResizeKind::kNone;
            return {};
        }
        if (!set_.has_value()) {
            return std::move(buf);
        }
        const size_t old_bc = set_->bucket_count();
        bool valid = false;
        if (buf.kind == ResizeKind::kGrow) {
            valid =
                old_bc < kMaxPow2 && set_->split_count() == old_bc &&
                buf.usable_buckets == old_bc * 2 &&
                (PlannedGrow().target_buckets == buf.usable_buckets ||
                 (set_->size() + 1) * kLoadDenom >=
                     old_bc * (static_cast<size_t>(grow_load_num_) * 7 / 8));
        } else if (buf.kind == ResizeKind::kShrink) {
            valid = buf.usable_buckets == old_bc / 2 &&
                    PlannedShrink().target_buckets == buf.usable_buckets;
        }
        if (!valid) {
            return std::move(buf);
        }
        const bool ok = set_->incremental_rehash(BucketTraits(
            buf.data.get(), buf.usable_buckets + Set::bucket_overhead));
        if (!ok) [[unlikely]] {
            assert(ok);
            return std::move(buf);
        }
        BucketBuffer retired;
        retired.data = std::move(buckets_);
        retired.usable_buckets = old_bc;
        buckets_ = std::move(buf.data);
        buf.usable_buckets = 0;
        buf.kind = ResizeKind::kNone;
        return retired;
    }

    [[nodiscard]] BucketBuffer ReleaseIfEmpty(
        size_t retain_buckets = 0) noexcept {
        if (!set_.has_value() || !set_->empty() ||
            set_->bucket_count() <= retain_buckets) {
            return {};
        }
        BucketBuffer retired;
        retired.usable_buckets = set_->bucket_count();
        set_.reset();
        retired.data = std::move(buckets_);
        return retired;
    }

    // Inserts without doubling the backing bucket array (lazily initializes
    // the tiny initial 16-bucket table if uninitialized).
    template <typename LookupKey, typename KeyArg, typename... Args>
    std::pair<iterator, bool> try_emplace_no_resize(const LookupKey& lookup_key,
                                                    KeyArg&& key_arg,
                                                    Args&&... args) {
        if (!set_.has_value()) {
            (void)CommitBuckets(
                AllocateBuckets({kDefaultInitialBuckets, ResizeKind::kInit}));
        }
        typename Set::insert_commit_data commit_data;
        const auto check = set_->insert_check(lookup_key, NodeHash{},
                                              NodeEqual{}, commit_data);
        if (!check.second) {
            return {iterator(check.first), false};
        }
#ifndef NDEBUG
        const size_t expected_hash = NodeHash{}(lookup_key);
#endif
        auto node = std::make_unique<Node>(std::forward<KeyArg>(key_arg),
                                           std::forward<Args>(args)...);
#ifndef NDEBUG
        assert(NodeHash{}(*node) == expected_hash);
#endif
        const auto commit_it = set_->insert_commit(*node, commit_data);
        // Ownership transfers to `set_`; reclaimed via `NodeHandle` in
        // clear/extract/erase.
        Node* const inserted = node.release();
        if (!StepGrow()) {
            return {iterator(commit_it), true};
        }
        // StepGrow may move `inserted` to a new bucket, invalidating
        // `commit_it`'s cached bucket pointer.
        return {iterator(set_->iterator_to(*inserted)), true};
    }

    template <typename KeyArg, typename... Args>
    std::pair<iterator, bool> try_emplace(KeyArg&& key_arg, Args&&... args) {
        if constexpr (!std::is_same_v<std::remove_cvref_t<KeyArg>, Key> &&
                      !kTransparent) {
            Key key(std::forward<KeyArg>(key_arg));
            return try_emplace(std::move(key), std::forward<Args>(args)...);
        } else {
            if (set_.has_value()) {
                if (const ResizePlan plan = PlannedGrow()) {
                    if (const auto existing = find(key_arg);
                        existing != end()) {
                        return {existing, false};
                    }
                    try {
                        (void)CommitBuckets(AllocateBuckets(plan));
                    } catch (const std::bad_alloc&) {
                        // Existing table can still accept the node; degrade
                        // gracefully rather than failing insertion on resize
                        // OOM.
                    }
                }
            }
            return try_emplace_no_resize(key_arg, std::forward<KeyArg>(key_arg),
                                         std::forward<Args>(args)...);
        }
    }

    // Unlinks `node` via its stored hash (no re-hash or key comparison).
    [[nodiscard]] NodeHandle extract_node(Node& node) noexcept {
        assert(set_.has_value());
        set_->erase(set_->iterator_to(node));
        StepShrink();
        return NodeHandle(&node);
    }

    [[nodiscard]] NodeHandle extract(const Key& key) noexcept(
        kNothrowLookup<Key>) {
        return ExtractImpl(key);
    }

    template <typename K>
        requires kTransparent
    [[nodiscard]] NodeHandle extract(const K& key) noexcept(kNothrowLookup<K>) {
        return ExtractImpl(key);
    }

    size_t erase(const Key& key) { return EraseImpl(key); }

    template <typename K>
        requires kTransparent
    size_t erase(const K& key) {
        return EraseImpl(key);
    }

    // Unlinks `pos` without rehashing/shrinking so iteration remains valid.
    // Callers draining a map via erase(iterator) may call ReleaseIfEmpty()
    // afterward to reclaim the empty bucket array.
    iterator erase(iterator pos) noexcept {
        assert(!empty() && set_.has_value() && pos.it_ != set_->end());
        auto next_it = pos.it_;
        ++next_it;
        NodeHandle removed(&pos.node());
        set_->erase(pos.it_);
        removed.reset();
        return iterator(next_it);
    }

   private:
    template <typename K>
    iterator FindImpl(const K& key) noexcept(kNothrowLookup<K>) {
        if (!set_.has_value()) {
            return iterator();
        }
        return set_->empty()
                   ? iterator(set_->end())
                   : iterator(set_->find(key, NodeHash{}, NodeEqual{}));
    }

    template <typename K>
    const_iterator FindImpl(const K& key) const noexcept(kNothrowLookup<K>) {
        if (!set_.has_value()) {
            return const_iterator();
        }
        return set_->empty()
                   ? const_iterator(set_->end())
                   : const_iterator(set_->find(key, NodeHash{}, NodeEqual{}));
    }

    template <typename K>
    NodeHandle ExtractImpl(const K& key) noexcept(kNothrowLookup<K>) {
        if (empty()) {
            return nullptr;
        }
        auto it = set_->find(key, NodeHash{}, NodeEqual{});
        if (it == set_->end()) {
            return nullptr;
        }
        Node& node = *it;
        set_->erase(it);
        StepShrink();
        return NodeHandle(&node);
    }

    template <typename K>
    size_t EraseImpl(const K& key) {
        NodeHandle removed = ExtractImpl(key);
        if (!removed) {
            return 0;
        }
        removed.reset();
        if (empty()) {
            (void)ReleaseIfEmpty();
        } else if (const ResizePlan plan = PlannedShrink()) {
            try {
                (void)CommitBuckets(AllocateBuckets(plan));
            } catch (const std::bad_alloc&) {
                // Key is already erased; skip shrinking on OOM.
            }
        }
        return 1;
    }

    // Declared before `set_` so `set_` is destroyed before its bucket array.
    std::unique_ptr<BucketType[]> buckets_;
    std::optional<Set> set_;
    uint32_t min_shrink_buckets_ = kDefaultMinShrinkBuckets;
    uint16_t grow_load_num_ = kDefaultGrowLoadNum;
    uint16_t shrink_load_num_ = kDefaultShrinkLoadNum;
};

}  // namespace mooncake
