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
// swaps (including non-movable Values). Iterators stay valid across reads;
// mutations may step incremental rehash and invalidate iterators.
template <typename Key, typename Value, typename Hash,
          typename KeyEqual = std::equal_to<>,
          typename NodeAllocator = std::allocator<std::pair<const Key, Value>>>
class IncrementalNodeMap {
    static_assert(
        std::is_empty_v<Hash> && std::is_empty_v<KeyEqual> &&
            std::is_nothrow_default_constructible_v<Hash> &&
            std::is_nothrow_default_constructible_v<KeyEqual> &&
            std::is_nothrow_copy_constructible_v<Hash> &&
            std::is_nothrow_copy_constructible_v<KeyEqual> &&
            requires {
                typename Hash::is_transparent;
                typename KeyEqual::is_transparent;
            } &&
            noexcept(static_cast<size_t>(Hash{}(std::declval<const Key&>()))) &&
            noexcept(static_cast<bool>(KeyEqual{}(std::declval<const Key&>(),
                                                  std::declval<const Key&>()))),
        "IncrementalNodeMap requires stateless, transparent, noexcept "
        "Hash and KeyEqual functors");
    static_assert(std::is_nothrow_destructible_v<Key> &&
                      std::is_nothrow_destructible_v<Value>,
                  "IncrementalNodeMap requires nothrow-destructible Key/Value");

   public:
    using value_type = std::pair<const Key, Value>;

    static constexpr uint16_t kLoadDenom = 1024;
    static constexpr uint16_t kDefaultGrowLoadNum = 768;    // 0.75
    static constexpr uint16_t kDefaultShrinkLoadNum = 256;  // 0.25
    static constexpr size_t kDefaultInitialBuckets = 16;
    static constexpr size_t kDefaultMinShrinkBuckets = 64;

   private:
    static constexpr size_t kDefaultGrowStepsPerOp = 4;
    static constexpr size_t kDefaultShrinkStepsPerOp = 8;
    static constexpr size_t kMaxAdaptiveGrowSteps = 64;
    static constexpr size_t kMaxAdaptiveShrinkSteps = 64;
    static constexpr uint8_t kOomBackoffOps = 64;
    // Cap below 2^(digits - 16) so `bc * uint16_t` threshold products can
    // never overflow `size_t`.
    static constexpr size_t kMaxPow2 =
        size_t{1} << (std::numeric_limits<size_t>::digits - 16);
    static constexpr size_t kMaxMinShrinkBuckets =
        kMaxPow2 < (size_t{1} << 31) ? kMaxPow2 : (size_t{1} << 31);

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

    using NodeAlloc = typename std::allocator_traits<
        NodeAllocator>::template rebind_alloc<Node>;
    using NodeAllocTraits = std::allocator_traits<NodeAlloc>;
    static_assert(
        std::is_empty_v<NodeAlloc> &&
            std::is_nothrow_default_constructible_v<NodeAlloc> &&
            NodeAllocTraits::is_always_equal::value,
        "IncrementalNodeMap requires a stateless, always-equal NodeAllocator");

    struct NodeDeleter {
        void operator()(Node* p) const noexcept {
            NodeAlloc alloc;
            NodeAllocTraits::destroy(alloc, p);
            NodeAllocTraits::deallocate(alloc, p, 1);
        }
    };

    using NodeHandle = std::unique_ptr<Node, NodeDeleter>;

    template <typename K, typename... Args>
    static NodeHandle MakeNode(K&& key, Args&&... args) {
        NodeAlloc alloc;
        Node* const p = NodeAllocTraits::allocate(alloc, 1);
        try {
            NodeAllocTraits::construct(alloc, p, std::forward<K>(key),
                                       std::forward<Args>(args)...);
        } catch (...) {
            NodeAllocTraits::deallocate(alloc, p, 1);
            throw;
        }
        return NodeHandle(p);
    }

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
        const size_t split_num = shrink + shrink / 4;
        return n * kLoadDenom < bc * split_num;
    }

    template <typename T>
    static decltype(auto) KeyView(const T& key_or_node) noexcept {
        if constexpr (std::is_same_v<std::remove_cvref_t<T>, Node>) {
            return (key_or_node.entry.first);
        } else {
            return (key_or_node);
        }
    }

    template <typename K>
    static constexpr bool kNothrowLookup =
        noexcept(static_cast<size_t>(Hash{}(std::declval<const K&>()))) &&
        noexcept(static_cast<bool>(KeyEqual{}(std::declval<const Key&>(),
                                              std::declval<const K&>()))) &&
        noexcept(static_cast<bool>(
            KeyEqual{}(std::declval<const K&>(), std::declval<const Key&>())));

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
    IncrementalNodeMap(const IncrementalNodeMap&) = delete;
    IncrementalNodeMap& operator=(const IncrementalNodeMap&) = delete;
    IncrementalNodeMap(IncrementalNodeMap&&) = delete;
    IncrementalNodeMap& operator=(IncrementalNodeMap&&) = delete;
    ~IncrementalNodeMap() { clear(); }

    void set_thresholds(
        uint16_t grow_load_num, uint16_t shrink_load_num,
        size_t min_shrink_buckets = kDefaultMinShrinkBuckets) noexcept {
        assert(empty());
        // Lower bound aligns with kDefaultShrinkStepsPerOp (8 = 1024/128) so
        // each halving finishes within its [shrink/2, shrink] band and
        // cascading shrinks always reach min_shrink_buckets_ before draining
        // to 1 element. Hysteresis then forces grow_load_num >= 342.
        assert(shrink_load_num >= 128);
        assert(static_cast<size_t>(shrink_load_num) * 8 <
               static_cast<size_t>(grow_load_num) * 3);
        grow_load_num_ = grow_load_num;
        shrink_load_num_ = shrink_load_num;
        min_shrink_buckets_ = static_cast<uint32_t>(
            ClampPow2(min_shrink_buckets, kMaxMinShrinkBuckets));
    }

    [[nodiscard]] size_t size() const noexcept {
        return set_.has_value() ? set_->size() : 0;
    }
    [[nodiscard]] bool empty() const noexcept { return !set_.has_value(); }
    [[nodiscard]] size_t bucket_count() const noexcept {
        return set_.has_value() ? set_->bucket_count() : 0;
    }

    // Full iteration is O(size + bucket_count) because Boost linear buckets
    // keep no global node list. Class invariant: `set_.has_value() ==
    // !empty()`.
    [[nodiscard]] iterator begin() noexcept {
        return set_.has_value() ? iterator(set_->begin()) : iterator();
    }
    [[nodiscard]] iterator end() noexcept {
        return set_.has_value() ? iterator(set_->end()) : iterator();
    }
    [[nodiscard]] const_iterator begin() const noexcept {
        return set_.has_value() ? const_iterator(set_->begin())
                                : const_iterator();
    }
    [[nodiscard]] const_iterator end() const noexcept {
        return set_.has_value() ? const_iterator(set_->end())
                                : const_iterator();
    }

    void clear() noexcept {
        if (set_.has_value()) {
            set_->clear_and_dispose([](Node* p) { NodeHandle(p).reset(); });
            set_.reset();
        }
        buckets_.reset();
        grow_oom_backoff_ = 0;
        shrink_oom_backoff_ = 0;
    }

    template <typename K>
    [[nodiscard]] iterator find(const K& key) noexcept(kNothrowLookup<K>) {
        return set_.has_value()
                   ? iterator(set_->find(key, NodeHash{}, NodeEqual{}))
                   : iterator();
    }

    template <typename K>
    [[nodiscard]] const_iterator find(const K& key) const
        noexcept(kNothrowLookup<K>) {
        return set_.has_value()
                   ? const_iterator(set_->find(key, NodeHash{}, NodeEqual{}))
                   : const_iterator();
    }

    template <typename KeyArg, typename... Args>
    std::pair<iterator, bool> try_emplace(KeyArg&& key_arg, Args&&... args) {
        if (!set_.has_value()) {
            auto node = MakeNode(std::forward<KeyArg>(key_arg),
                                 std::forward<Args>(args)...);
            InitTable();
            const auto [commit_it, ok] = set_->insert_unique(*node);
            assert(ok);
            (void)ok;
            // Ownership transfers to `set_`; reclaimed via `NodeHandle` in
            // clear/erase.
            (void)node.release();
            return {iterator(commit_it), true};
        }
        typename Set::insert_commit_data commit_data;
        const auto check =
            set_->insert_check(key_arg, NodeHash{}, NodeEqual{}, commit_data);
        if (!check.second) {
            return {iterator(check.first), false};
        }
        auto node = MakeNode(std::forward<KeyArg>(key_arg),
                             std::forward<Args>(args)...);
        if (NeedsGrow()) {
            if (grow_oom_backoff_ > 0) {
                --grow_oom_backoff_;
            } else if (!ResizeBuckets(set_->bucket_count() * 2)) {
                grow_oom_backoff_ = kOomBackoffOps;
            }
        }
        // `insert_commit` recomputes the bucket index from `commit_data`'s
        // stored hash, so it stays valid across `ResizeBuckets()`.
        const auto commit_it = set_->insert_commit(*node, commit_data);
        // Ownership transfers to `set_`; reclaimed via `NodeHandle` in
        // clear/erase.
        Node* const inserted = node.release();
        if (!StepGrow()) {
            return {iterator(commit_it), true};
        }
        // StepGrow may move `inserted` to a new bucket, invalidating
        // `commit_it`'s cached bucket pointer.
        return {iterator(set_->iterator_to(*inserted)), true};
    }

    template <typename K>
    size_t erase(const K& key) noexcept(kNothrowLookup<K>) {
        if (!set_.has_value()) {
            return 0;
        }
        const size_t removed = set_->erase_and_dispose(
            key, NodeHash{}, NodeEqual{},
            [](Node* p) noexcept { NodeHandle(p).reset(); });
        if (removed == 0) {
            return 0;
        }
        if (set_->empty()) {
            set_.reset();
            buckets_.reset();
            grow_oom_backoff_ = 0;
            shrink_oom_backoff_ = 0;
            return removed;
        }
        StepShrink();
        MaybeShrink();
        return removed;
    }

   private:
    void InitTable() {
        auto next = std::make_unique<BucketType[]>(kDefaultInitialBuckets +
                                                   Set::bucket_overhead);
        set_.emplace(BucketTraits(
            next.get(), kDefaultInitialBuckets + Set::bucket_overhead));
        buckets_ = std::move(next);
    }

    [[nodiscard]] bool NeedsGrow() const noexcept {
        const size_t bc = set_->bucket_count();
        return set_->split_count() == bc &&
               (set_->size() + 1) * kLoadDenom >=
                   bc * static_cast<size_t>(grow_load_num_) &&
               bc < kMaxPow2;
    }

    // Swapping bucket headers is O(old_bucket_count) without touching nodes.
    // Uses nothrow allocation inside unique_ptr so OOM degrades without C++
    // exception unwinding.
    bool ResizeBuckets(size_t target_buckets) noexcept {
        const size_t cap = ClampPow2(target_buckets, kMaxPow2);
        std::unique_ptr<BucketType[]> next(
            new (std::nothrow) BucketType[cap + Set::bucket_overhead]);
        if (!next) {
            return false;
        }
        const bool ok = set_->incremental_rehash(
            BucketTraits(next.get(), cap + Set::bucket_overhead));
        if (!ok) [[unlikely]] {
            assert(ok);
            return false;
        }
        buckets_ = std::move(next);
        grow_oom_backoff_ = 0;
        shrink_oom_backoff_ = 0;
        return true;
    }

    // Splits eagerly into already-allocated upper buckets whenever load is
    // above the 1.25x shrink deadband (zero extra memory, avoids split/merge
    // ping-pong while keeping average load near full-table doubling).
    bool StepGrow() noexcept {
        const size_t bc = set_->bucket_count();
        if (set_->split_count() >= bc || BelowSplitLoad(set_->size(), bc)) {
            return false;
        }
        const size_t max_steps =
            set_->size() * kLoadDenom >=
                    bc * static_cast<size_t>(grow_load_num_)
                ? kMaxAdaptiveGrowSteps
                : kDefaultGrowStepsPerOp;
        bool split = false;
        for (size_t i = 0; i < max_steps && set_->split_count() < bc; ++i) {
            set_->incremental_rehash(true);
            split = true;
        }
        return split;
    }

    void StepShrink() noexcept {
        const size_t bc = set_->bucket_count();
        if (bc <= min_shrink_buckets_) {
            return;
        }
        const size_t half = bc / 2;
        if (set_->split_count() <= half || !BelowShrinkLoad(set_->size(), bc)) {
            return;
        }
        const size_t pending = set_->split_count() - half;
        const size_t remaining = std::max<size_t>(1, set_->size() - 1);
        const size_t max_steps = std::min<size_t>(
            kMaxAdaptiveShrinkSteps,
            std::max<size_t>(kDefaultShrinkStepsPerOp,
                             (pending + remaining - 1) / remaining));
        for (size_t i = 0; i < max_steps && set_->split_count() > half; ++i) {
            set_->incremental_rehash(false);
        }
    }

    void MaybeShrink() noexcept {
        const size_t bc = set_->bucket_count();
        if (bc > min_shrink_buckets_ && set_->split_count() == bc / 2 &&
            BelowShrinkLoad(set_->size(), bc)) {
            if (shrink_oom_backoff_ > 0) {
                --shrink_oom_backoff_;
            } else if (!ResizeBuckets(bc / 2)) {
                shrink_oom_backoff_ = kOomBackoffOps;
            }
        }
    }

    // Declared before `set_` so `set_` is destroyed before its bucket array.
    std::unique_ptr<BucketType[]> buckets_;
    std::optional<Set> set_;
    uint32_t min_shrink_buckets_ = kDefaultMinShrinkBuckets;
    uint16_t grow_load_num_ = kDefaultGrowLoadNum;
    uint16_t shrink_load_num_ = kDefaultShrinkLoadNum;
    uint8_t grow_oom_backoff_ = 0;
    uint8_t shrink_oom_backoff_ = 0;
};

}  // namespace mooncake
