#ifdef USE_URING

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <glog/logging.h>
#include <liburing.h>

#include "file_interface.h"
#include "uring_submit.h"
#include "uring_test_hooks.h"

namespace mooncake {

// liburing 2.9 added io_uring_clone_buffers().
#if defined(IO_URING_VERSION_MAJOR) && \
    (IO_URING_VERSION_MAJOR > 2 ||     \
     (IO_URING_VERSION_MAJOR == 2 && IO_URING_VERSION_MINOR >= 9))
#define MC_HAVE_URING_CLONE_BUFFERS 1
#endif

// The kernel rejects a fixed buffer larger than 1 GiB with EFAULT
// (io_buffer_validate), so a larger buffer is registered as consecutive
// pieces of at most this size, and an I/O uses the piece it falls in.
static constexpr size_t kMaxFixedBufBytes = 1ULL << 30;

// ============================================================================
// GlobalBufInfo — process-wide buffer registration state.
//
// register_buffer() is called once from the storage-backend init path. The
// buffer is registered (and its pages pinned) once, on a source ring that does
// no I/O. Each thread-local ring clones that buffer table lazily on first I/O,
// which shares the pinned pages instead of pinning the buffer again: with
// hundreds of I/O threads, registering per ring pinned the buffer once per
// thread and stalled the first read on every thread. Without clone support
// (liburing < 2.9 or kernel < 6.13) the rings use unfixed I/O.
//
// Releasing the source also drops every ring's clone, so the pages are unpinned
// before the caller frees the buffer, and bumps `generation`. A ring compares
// it on each I/O, so a clone of an older registration is never used, even if a
// new buffer is later registered at the same address.
// ============================================================================
struct GlobalBufInfo {
    std::atomic<void*> base{nullptr};
    std::atomic<size_t> size{0};
    // Guards source, source_ready, writes to generation, and every ring's
    // clone_live_.
    std::mutex source_mu;
    struct io_uring source{};
    bool source_ready = false;
    // Changes whenever the source registration is created or released.
    std::atomic<uint64_t> generation{0};
};
// Never destroyed, like the ring registry below: a thread that exits during
// static destruction still releases its ring's clone under source_mu.
static GlobalBufInfo& g_buf = *new GlobalBufInfo;

class SharedUringRing;
// Every live thread-local ring, so that releasing the source can drop their
// clones. The I/O threads (RPC handlers, offload workers) are not owned by
// the storage that registered the buffer and may outlive it.
struct RingRegistry {
    std::mutex mu;
    std::unordered_set<SharedUringRing*> rings;
};
static RingRegistry& ring_registry() {
    static auto* registry = new RingRegistry;
    return *registry;
}
static std::function<void()>& ring_exit_hook() {
    static auto* hook = new std::function<void()>;
    return *hook;
}
static void revoke_cloned_buffers_locked();

// Unpins the source registration, drops every ring's clone of it, and closes
// the source ring. No I/O on the registered buffer may be in flight: a ring
// whose clone is dropped mid-I/O fails that I/O. Unregistering first makes
// the unpin synchronous: io_uring_queue_exit() alone leaves it to the
// kernel's deferred ring teardown.
static void release_source_registration() {
    std::lock_guard<std::mutex> lock(g_buf.source_mu);
    if (!g_buf.source_ready) return;
    g_buf.generation.fetch_add(1, std::memory_order_acq_rel);
    revoke_cloned_buffers_locked();
    io_uring_unregister_buffers(&g_buf.source);
    io_uring_queue_exit(&g_buf.source);
    g_buf.source_ready = false;
}

// Registers [buffer, buffer + length) on the source ring, replacing any
// previous registration. Returns false if fixed buffers cannot be shared.
static bool register_source_buffer(void* buffer, size_t length) {
    release_source_registration();
#ifdef MC_HAVE_URING_CLONE_BUFFERS
    std::lock_guard<std::mutex> lock(g_buf.source_mu);
    int ret = io_uring_queue_init(1, &g_buf.source, 0);
    if (ret < 0) {
        LOG(WARNING) << "[UringFile] source ring init failed: "
                     << strerror(-ret) << " — using unfixed I/O";
        return false;
    }
    std::vector<struct iovec> iovs;
    iovs.reserve((length + kMaxFixedBufBytes - 1) / kMaxFixedBufBytes);
    for (size_t off = 0; off < length; off += kMaxFixedBufBytes) {
        iovs.push_back({static_cast<char*>(buffer) + off,
                        std::min(kMaxFixedBufBytes, length - off)});
    }
    ret = io_uring_register_buffers(&g_buf.source, iovs.data(),
                                    static_cast<unsigned>(iovs.size()));
    if (ret < 0) {
        LOG(WARNING) << "[UringFile] io_uring_register_buffers failed"
                     << " errno=" << -ret << " (" << strerror(-ret) << ")"
                     << " buf=" << buffer << " size=" << length
                     << " pieces=" << iovs.size() << " — using unfixed I/O";
        io_uring_queue_exit(&g_buf.source);
        return false;
    }
    g_buf.source_ready = true;
    g_buf.generation.fetch_add(1, std::memory_order_acq_rel);
    LOG(INFO) << "[UringFile] registered fixed buffer addr=" << buffer
              << " size=" << length << " pieces=" << iovs.size();
    return true;
#else
    (void)buffer;
    (void)length;
    LOG(INFO) << "[UringFile] liburing lacks io_uring_clone_buffers(); "
                 "using unfixed I/O";
    return false;
#endif
}

// ============================================================================
// SharedUringRing — per-thread io_uring ring.
//
// Design goals:
//  - One ring per *thread*: eliminates all mutex contention between threads.
//    Different threads can perform I/O fully concurrently.
//  - Within one thread: no lock needed (single owner), so multiple SQEs can
//    be batched before waiting, exposing NVMe queue depth > 1.
//  - Buffer registration: stored globally in g_buf, registered lazily on
//    each thread-local ring on first use (ensure_buf_registered()).
//  - File-descriptor registration (IOSQE_FIXED_FILE) intentionally omitted:
//    the per-I/O fdget() overhead (~50 ns) is negligible compared to the
//    mutex contention that the old global ring imposed (> 1 ms per read).
// ============================================================================
class SharedUringRing {
   private:
    struct BouncedSubRead {
        int item_idx;
        size_t item_offset;
        size_t len;
        size_t bytes_read = 0;
        uint8_t slot = 0;
        bool bounced = false;
        bool completed = false;
    };

   public:
    static constexpr unsigned QUEUE_DEPTH = 32;
    static constexpr size_t MIN_CHUNK = 4096;
    static constexpr size_t kReadBounceSlotBytes = 512 * 1024;
    static constexpr unsigned kReadBounceSlots = QUEUE_DEPTH;
    static constexpr size_t kReadBouncePoolBytes =
        kReadBounceSlotBytes * kReadBounceSlots;
    static_assert(kReadBounceSlots > 0 && kReadBounceSlots <= 32,
                  "kReadBounceSlots must be in [1, 32] for uint32_t mask");
    static_assert(kReadBounceSlotBytes % MIN_CHUNK == 0,
                  "kReadBounceSlotBytes must be 4 KiB aligned");

    static SharedUringRing& instance() {
        thread_local SharedUringRing tl_ring;
        return tl_ring;
    }

    SharedUringRing(const SharedUringRing&) = delete;
    SharedUringRing& operator=(const SharedUringRing&) = delete;

    bool is_initialized() const { return initialized_; }
    // errno of the first failed CQE of the last I/O call; 0 if none failed.
    int cqe_errno() const { return cqe_errno_; }
    bool is_buffer_registered() const { return buf_registered_; }
    void* buffer_base() const { return buf_base_; }
    size_t buffer_size() const { return buf_size_; }

    // -----------------------------------------------------------------
    // Buffer registration
    // -----------------------------------------------------------------

    // Give THIS thread's ring the global fixed buffer by cloning the source
    // ring's buffer table. Called before each read, so it is lock-free while
    // the clone is current; it re-clones, or drops the clone, once the source
    // registration changes.
    bool ensure_buf_registered() {
        if (!initialized_) return false;
        const uint64_t gen = g_buf.generation.load(std::memory_order_acquire);
        if (buf_registered_ && buf_generation_ == gen) return true;
        if (buf_registered_) drop_buf_clone();  // clone of an older table
        if (attempted_generation_ == gen) return false;  // already tried
        attempted_generation_ = gen;
#ifdef MC_HAVE_URING_CLONE_BUFFERS
        void* b = nullptr;
        size_t s = 0;
        int ret;
        {
            std::lock_guard<std::mutex> lock(g_buf.source_mu);
            // A registration that changed since `gen` is picked up next call.
            if (!g_buf.source_ready ||
                g_buf.generation.load(std::memory_order_relaxed) != gen)
                return false;
            b = g_buf.base.load(std::memory_order_acquire);
            s = g_buf.size.load(std::memory_order_acquire);
            if (!b || !s) return false;
            ret = io_uring_clone_buffers(&ring_, &g_buf.source);
            if (ret == 0) clone_live_ = true;
        }
        if (ret < 0) {
            static std::atomic<bool> warned{false};
            if (!warned.exchange(true)) {
                LOG(WARNING) << "[SharedUringRing] io_uring_clone_buffers "
                                "failed errno="
                             << -ret << " (" << strerror(-ret)
                             << ") — using unfixed I/O";
            }
            return false;
        }
        buf_registered_ = true;
        buf_generation_ = gen;
        buf_base_ = b;
        buf_size_ = s;
        VLOG(1) << "[SharedUringRing] cloned fixed buffer addr=" << b
                << " size=" << s;
        return true;
#else
        return false;
#endif
    }

    void unregister_buf_local() {
        if (!initialized_ || !buf_registered_) return;
        drop_buf_clone();
    }

    // Drops this ring's clone on behalf of release_source_registration(),
    // which holds g_buf.source_mu. Only issues the unregister syscall: the
    // owner thread notices the generation change on its next I/O and resets
    // its own state.
    void revoke_clone_locked() {
        if (!clone_live_) return;
        io_uring_unregister_buffers(&ring_);
        clone_live_ = false;
    }

    // -----------------------------------------------------------------
    // I/O primitives  (no mutex — caller is the sole owner of this ring)
    // -----------------------------------------------------------------

    tl::expected<size_t, ErrorCode> read(int fd, void* buf, size_t len,
                                         off_t off) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        ensure_buf_registered();
        bool fix = in_registered_buf(buf, len);
        return submit_rw(/*write=*/false, fd, buf, len, off, fix);
    }

    tl::expected<size_t, ErrorCode> write(int fd, const void* buf, size_t len,
                                          off_t off, bool single_sqe = false) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return submit_rw(/*write=*/true, fd, const_cast<void*>(buf), len, off,
                         /*use_fixed_buf=*/false, single_sqe);
    }

    tl::expected<size_t, ErrorCode> vector_read(int fd, const iovec* iovs,
                                                int cnt, off_t off) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return submit_vector(/*write=*/false, fd, iovs, cnt, off);
    }

    tl::expected<size_t, ErrorCode> vector_write(int fd, const iovec* iovs,
                                                 int cnt, off_t off) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return submit_vector(/*write=*/true, fd, iovs, cnt, off);
    }

    // Descriptor for one independently-addressed read in a batch.
    using ReadDesc = UringFile::ReadDesc;

    /// Sliding-window batch read. @p items may target different fds. Fill the
    /// ring with up to QUEUE_DEPTH reads, then submit one more read each time
    /// one completes, until all @p cnt items are done. Unlike submitting fixed
    /// groups of QUEUE_DEPTH, the queue does not drain while the slowest read
    /// of a group finishes. Each desc records its own result; any failed read
    /// makes the call return FILE_READ_FAIL, and nothing is submitted after
    /// the first failure. A ring-level error (submit / wait failure) returns
    /// INTERNAL_ERROR and resets the ring.
    tl::expected<void, ErrorCode> batch_read_multi(
        const UringFile::BatchReadItem* items, const int* fds, int cnt) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        ensure_buf_registered();
        for (int i = 0; i < cnt; ++i) {
            items[i].desc->bytes_read = 0;
            items[i].desc->error = ErrorCode::OK;
            items[i].desc->completed = false;
        }
        if (cnt > static_cast<int>(BATCH_INDEX_MASK)) {
            // More items than user_data can index: run in slices.
            const int slice = static_cast<int>(BATCH_INDEX_MASK);
            for (int off = 0; off < cnt; off += slice) {
                auto res = batch_read_multi(items + off, fds + off,
                                            std::min(slice, cnt - off));
                if (!res) return res;
            }
            return {};
        }

        const uint64_t op = next_operation_tag();
        auto win_res = run_sliding_window(
            static_cast<size_t>(cnt), op, [](size_t) { return true; },
            [&](struct io_uring_sqe* sqe, size_t idx) {
                auto& d = *items[idx].desc;
                prep_rw(sqe, /*is_write=*/false, buf_registered_, fds[idx],
                        static_cast<char*>(d.buf), d.len, d.off);
            },
            [&](size_t idx, int cqe_res) {
                auto& desc = *items[idx].desc;
                desc.completed = true;
                if (cqe_res < 0) {
                    LOG(ERROR) << "[SharedUringRing] batch CQE error: "
                               << strerror(-cqe_res);
                    record_cqe_errno(cqe_res);
                    desc.error = ErrorCode::FILE_READ_FAIL;
                    return true;
                }
                desc.bytes_read = static_cast<size_t>(cqe_res);
                return false;
            });
        if (!win_res) return win_res;

        // A short completion is not an error: read the rest of each desc.
        // This waits on the ring, so it runs only after the window has
        // drained; earlier it would consume completions of reads in flight.
        for (int i = 0; i < cnt; ++i) {
            auto& d = *items[i].desc;
            auto done = finish_short(/*is_write=*/false, fds[i], d,
                                     in_registered_buf(d.buf, d.len));
            if (!done) {
                d.error = ErrorCode::FILE_READ_FAIL;
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            d.bytes_read = done.value();
        }
        return {};
    }

    /// Sliding-window batch read supporting per-item host bouncing for
    /// O_DIRECT destinations that the kernel cannot pin (e.g. Ascend
    /// FabricMem / ubshmem VMM mappings). Bounced items split into sequential
    /// kReadBounceSlotBytes sub-reads into a lazily mmap'd per-thread host
    /// bounce pool, overlapping memcpy completion with NVMe DMA across the
    /// QUEUE_DEPTH window; non-bounced items in a mixed batch stay direct.
    tl::expected<void, ErrorCode> batch_read_multi_bounced(
        const UringFile::BatchReadItem* items, const int* fds,
        const uint8_t* bounce_flags, int cnt) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        for (int i = 0; i < cnt; ++i) {
            items[i].desc->bytes_read = 0;
            items[i].desc->error = ErrorCode::OK;
            items[i].desc->completed = false;
        }

        size_t total_subs = 0;
        bool need_slice = false;
        bool has_bounced = false;
        bool has_direct = false;
        for (int i = 0; i < cnt; ++i) {
            const auto& d = *items[i].desc;
            if (d.len == 0 || d.off < 0 ||
                d.len > static_cast<size_t>(std::numeric_limits<off_t>::max() -
                                            d.off)) {
                LOG(ERROR) << "[SharedUringRing] bounced read length is zero, "
                              "offset is negative, or offset + len overflows "
                              "off_t";
                items[i].desc->error = ErrorCode::FILE_INVALID_BUFFER;
                return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
            }
            const bool bounced = bounce_flags[i] != 0;
            has_bounced = has_bounced || bounced;
            has_direct = has_direct || !bounced;
            const size_t item_subs = count_bounced_subs(d.len, bounced);
            if (item_subs > BATCH_INDEX_MASK) {
                LOG(ERROR) << "[SharedUringRing] single bounced read length "
                           << d.len << " exceeds max sub-read capacity";
                items[i].desc->error = ErrorCode::FILE_INVALID_BUFFER;
                return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
            }
            if (total_subs > BATCH_INDEX_MASK - item_subs) {
                need_slice = true;
            } else {
                total_subs += item_subs;
            }
        }
        if (need_slice) {
            int start = 0;
            while (start < cnt) {
                size_t slice_subs = 0;
                int end = start;
                while (end < cnt) {
                    const size_t n = count_bounced_subs(items[end].desc->len,
                                                        bounce_flags[end] != 0);
                    if (end > start && slice_subs > BATCH_INDEX_MASK - n) {
                        break;
                    }
                    slice_subs += n;
                    ++end;
                }
                auto res =
                    batch_read_multi_bounced(items + start, fds + start,
                                             bounce_flags + start, end - start);
                if (!res) return res;
                start = end;
            }
            return {};
        }

        if (has_direct) ensure_buf_registered();
        char* pool = has_bounced ? ensure_read_bounce_pool() : nullptr;
        if (has_bounced && !pool) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        std::vector<BouncedSubRead> sub_reads;
        sub_reads.reserve(total_subs);
        for (int i = 0; i < cnt; ++i) {
            const size_t total_len = items[i].desc->len;
            if (!bounce_flags[i]) {
                sub_reads.push_back(
                    BouncedSubRead{i, 0, total_len, 0, 0, false, false});
                continue;
            }
            for (size_t off = 0; off < total_len; off += kReadBounceSlotBytes) {
                const size_t chunk =
                    std::min(kReadBounceSlotBytes, total_len - off);
                sub_reads.push_back(
                    BouncedSubRead{i, off, chunk, 0, 0, true, false});
            }
        }

        uint32_t free_slots =
            static_cast<uint32_t>((uint64_t{1} << kReadBounceSlots) - 1);
        const uint64_t op = next_operation_tag();
        auto win_res = run_sliding_window(
            sub_reads.size(), op,
            [&](size_t idx) {
                return !sub_reads[idx].bounced || free_slots != 0;
            },
            [&](struct io_uring_sqe* sqe, size_t idx) {
                auto& sr = sub_reads[idx];
                const auto& d = *items[sr.item_idx].desc;
                if (!sr.bounced) {
                    prep_rw(sqe, /*is_write=*/false, buf_registered_,
                            fds[sr.item_idx], static_cast<char*>(d.buf), sr.len,
                            d.off);
                    return;
                }
                const uint8_t slot =
                    static_cast<uint8_t>(__builtin_ctz(free_slots));
                free_slots &= ~(uint32_t{1} << slot);
                sr.slot = slot;
                char* slot_buf =
                    pool + static_cast<size_t>(slot) * kReadBounceSlotBytes;
                io_uring_prep_read(sqe, fds[sr.item_idx], slot_buf,
                                   static_cast<unsigned>(sr.len),
                                   d.off + static_cast<off_t>(sr.item_offset));
            },
            [&](size_t idx, int cqe_res) {
                auto& sr = sub_reads[idx];
                auto& desc = *items[sr.item_idx].desc;
                sr.completed = true;
                bool failed = false;
                if (cqe_res < 0) {
                    LOG(ERROR) << "[SharedUringRing] bounced batch CQE error: "
                               << strerror(-cqe_res);
                    record_cqe_errno(cqe_res);
                    desc.error = ErrorCode::FILE_READ_FAIL;
                    failed = true;
                } else {
                    const size_t got = static_cast<size_t>(cqe_res);
                    if (sr.bounced && got > 0) {
                        const char* slot_buf =
                            pool +
                            static_cast<size_t>(sr.slot) * kReadBounceSlotBytes;
                        std::memcpy(
                            static_cast<char*>(desc.buf) + sr.item_offset,
                            slot_buf, got);
                    }
                    sr.bytes_read = got;
                }
                // Release the slot only after copying its payload so the next
                // loop iteration can reuse it immediately.
                if (sr.bounced) {
                    free_slots |= (uint32_t{1} << sr.slot);
                }
                return failed;
            });
        if (!win_res) {
            if (win_res.error() == ErrorCode::FILE_READ_FAIL) {
                finalize_bounced_errors(items, cnt, sub_reads);
            }
            return win_res;
        }
        return finish_bounced_short_reads(items, fds, bounce_flags, cnt,
                                          sub_reads, pool);
    }

    /// Issue IORING_FSYNC_DATASYNC.  Blocks until complete.
    tl::expected<void, ErrorCode> fsync(int fd) {
        cqe_errno_ = 0;
        if (!initialized_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);

        struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
        if (!sqe) {
            LOG(ERROR) << "[SharedUringRing] SQ full (fsync)";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        uint64_t op = next_operation_tag();
        io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
        sqe->user_data = op;

        auto res = collect(1, op);
        if (!res) return tl::make_unexpected(res.error());
        return {};
    }

   private:
    friend void uring_testing::reset_thread_ring();
    friend unsigned uring_testing::thread_ring_sqe_tail();

    // -----------------------------------------------------------------
    // Construction / destruction
    // -----------------------------------------------------------------

    SharedUringRing() {
        initialize_ring();
        auto& registry = ring_registry();
        std::lock_guard<std::mutex> lock(registry.mu);
        registry.rings.insert(this);
    }

    ~SharedUringRing() {
        // Drop the clone and leave the registry in one step under the source
        // lock. A concurrent release_source_registration() then either finds
        // the ring and revokes the clone itself, or runs after the clone is
        // gone, so an unregister never returns while an exiting thread's
        // clone still pins the buffer.
        {
            std::lock_guard<std::mutex> source_lock(g_buf.source_mu);
            if (auto& hook = ring_exit_hook(); hook) hook();
            if (clone_live_) {
                io_uring_unregister_buffers(&ring_);
                clone_live_ = false;
            }
            auto& registry = ring_registry();
            std::lock_guard<std::mutex> lock(registry.mu);
            registry.rings.erase(this);
        }
        shutdown_ring();
    }

    // Unregisters this ring's clone (if the source has not already revoked
    // it) and forgets the fixed buffer.
    void drop_buf_clone() {
        {
            std::lock_guard<std::mutex> lock(g_buf.source_mu);
            if (clone_live_) {
                io_uring_unregister_buffers(&ring_);
                clone_live_ = false;
            }
        }
        buf_registered_ = false;
        buf_base_ = nullptr;
        buf_size_ = 0;
    }

    // -----------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------

    static size_t count_bounced_subs(size_t len, bool bounced) {
        return bounced ? (len - 1) / kReadBounceSlotBytes + 1 : 1;
    }

    // Shared sliding-window SQE submission and CQE reaping engine used by both
    // batch_read_multi() and batch_read_multi_bounced(). `can_prep(next)`
    // checks ring-external capacity (e.g. bounce slots) before reserving an
    // SQE; `prep_next(sqe, next)` populates it; `on_cqe(idx, cqe_res)` returns
    // true if the CQE failed so submission stops while in-flight SQEs drain.
    template <typename CanPrepFn, typename PrepFn, typename CompleteFn>
    tl::expected<void, ErrorCode> run_sliding_window(size_t total, uint64_t op,
                                                     CanPrepFn&& can_prep,
                                                     PrepFn&& prep_next,
                                                     CompleteFn&& on_cqe) {
        size_t next = 0;
        unsigned in_kernel = 0;
        bool has_error = false;

        while (true) {
            // Refill the window. Once a read has failed only the reads already
            // in flight are drained: the caller discards the whole batch, so
            // submitting the rest would be wasted device work.
            unsigned queued = 0;
            while (!has_error && in_kernel + queued < QUEUE_DEPTH &&
                   next < total && can_prep(next)) {
                struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
                if (!sqe) break;
                prep_next(sqe, next);
                sqe->user_data = op | static_cast<uint64_t>(next + 1);
                ++next;
                ++queued;
            }
            if (queued > 0) {
                auto submit = detail::submit_all_pending(
                    [this] { return io_uring_sq_ready(&ring_); },
                    [this](unsigned) { return io_uring_submit(&ring_); },
                    [] { std::this_thread::yield(); });
                in_kernel += submit.submitted;
                if (submit.error != 0 || submit.pending != 0) {
                    LOG(ERROR)
                        << "[SharedUringRing] sliding-window submit failed: "
                           "submitted="
                        << submit.submitted << " pending=" << submit.pending
                        << " error=" << submit.error;
                    drain_submitted(in_kernel, op);
                    reset_ring();
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
            }
            if (in_kernel == 0) {
                if (has_error || next >= total) break;
                // Items remain but nothing is in flight: no SQE was available.
                LOG(ERROR) << "[SharedUringRing] SQ full (batch_read_multi)";
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }

            // Wait for at least one completion, then reap every ready CQE.
            struct io_uring_cqe* cqe;
            if (!wait_cqe(&cqe)) {
                reset_ring();
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            do {
                const uint64_t cqe_op = cqe->user_data & ~BATCH_INDEX_MASK;
                if (cqe_op == op) {
                    const uint64_t index = cqe->user_data & BATCH_INDEX_MASK;
                    --in_kernel;
                    if (index == 0 || index > static_cast<uint64_t>(next)) {
                        LOG(ERROR)
                            << "[SharedUringRing] invalid batch CQE index: "
                            << index;
                        has_error = true;
                    } else if (on_cqe(index - 1, cqe->res)) {
                        has_error = true;
                    }
                }
                // CQEs of other ops are leftovers of an earlier failed
                // operation; drop them.
                io_uring_cq_advance(&ring_, 1);
            } while (in_kernel > 0 && io_uring_peek_cqe(&ring_, &cqe) == 0);
        }

        if (has_error) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        return {};
    }

    static void finalize_bounced_errors(
        const UringFile::BatchReadItem* items, int cnt,
        const std::vector<BouncedSubRead>& sub_reads) {
        size_t sub_idx = 0;
        for (int i = 0; i < cnt; ++i) {
            auto& d = *items[i].desc;
            bool all_done = true;
            size_t contiguous = 0;
            bool eof_seen = false;
            while (sub_idx < sub_reads.size() &&
                   sub_reads[sub_idx].item_idx == i) {
                const auto& sr = sub_reads[sub_idx++];
                if (!sr.completed) {
                    all_done = false;
                } else if (!eof_seen) {
                    contiguous += sr.bytes_read;
                    if (sr.bytes_read < sr.len) eof_seen = true;
                }
            }
            if (d.error != ErrorCode::OK) {
                d.completed = true;
            } else if (all_done) {
                d.completed = true;
                d.bytes_read = contiguous;
            }
        }
    }

    // Complete any short reads now that the sliding window has drained, then
    // accumulate each item's contiguous valid prefix. Direct items reuse
    // finish_short(); bounced items read into slot 0 of `pool` and memcpy.
    tl::expected<void, ErrorCode> finish_bounced_short_reads(
        const UringFile::BatchReadItem* items, const int* fds,
        const uint8_t* bounce_flags, int cnt,
        std::vector<BouncedSubRead>& sub_reads, char* pool) {
        size_t sub_idx = 0;
        for (int i = 0; i < cnt; ++i) {
            auto& d = *items[i].desc;
            if (!bounce_flags[i]) {
                d.bytes_read = sub_reads[sub_idx++].bytes_read;
                auto done = finish_short(/*is_write=*/false, fds[i], d,
                                         in_registered_buf(d.buf, d.len));
                if (!done) {
                    d.error = ErrorCode::FILE_READ_FAIL;
                    d.completed = true;
                    return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                }
                d.bytes_read = done.value();
                d.completed = true;
                continue;
            }

            size_t contiguous_bytes = 0;
            bool hit_eof = false;
            while (sub_idx < sub_reads.size() &&
                   sub_reads[sub_idx].item_idx == i) {
                auto& sr = sub_reads[sub_idx++];
                if (hit_eof) continue;

                size_t done = sr.bytes_read;
                size_t moved = sr.bytes_read;
                while (done < sr.len) {
                    if (moved == 0) break;  // EOF
                    const off_t stop =
                        d.off + static_cast<off_t>(sr.item_offset + done);
                    if (stop % static_cast<off_t>(MIN_CHUNK) != 0)
                        break;  // EOF
                    auto rest = submit_one(/*is_write=*/false, fds[i], pool,
                                           sr.len - done, stop,
                                           /*use_fixed_buf=*/false);
                    if (!rest) {
                        d.bytes_read = contiguous_bytes + done;
                        d.error = ErrorCode::FILE_READ_FAIL;
                        d.completed = true;
                        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                    }
                    moved = rest.value();
                    if (moved > 0) {
                        std::memcpy(
                            static_cast<char*>(d.buf) + sr.item_offset + done,
                            pool, moved);
                    }
                    done += moved;
                }
                sr.bytes_read = done;
                contiguous_bytes += done;
                if (done < sr.len) {
                    hit_eof = true;
                }
            }
            d.bytes_read = contiguous_bytes;
            d.completed = true;
        }
        return {};
    }

    char* ensure_read_bounce_pool() {
        if (read_bounce_pool_) return read_bounce_pool_;
        void* p = ::mmap(nullptr, kReadBouncePoolBytes, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (p == MAP_FAILED) {
            LOG(ERROR) << "[SharedUringRing] mmap read bounce pool ("
                       << kReadBouncePoolBytes
                       << " bytes) failed: " << strerror(errno);
            return nullptr;
        }
        read_bounce_pool_ = static_cast<char*>(p);
        return read_bounce_pool_;
    }

    void release_read_bounce_pool() {
        if (read_bounce_pool_) {
            ::munmap(read_bounce_pool_, kReadBouncePoolBytes);
            read_bounce_pool_ = nullptr;
        }
    }

    bool initialize_ring() {
        ring_ = {};
        int ret = io_uring_queue_init(QUEUE_DEPTH, &ring_, 0);
        if (ret < 0) {
            LOG(ERROR) << "[SharedUringRing] io_uring_queue_init failed: "
                       << strerror(-ret);
            return false;
        }
        initialized_ = true;
        LOG(INFO) << "[SharedUringRing] thread-local ring initialised "
                     "queue_depth="
                  << QUEUE_DEPTH;
        return true;
    }

    void shutdown_ring() {
        if (!initialized_) return;
        if (buf_registered_) drop_buf_clone();
        io_uring_queue_exit(&ring_);
        // Unmap the bounce pool so any still-in-flight kernel DMA from a reset
        // ring drains into kernel-pinned old pages while the next ring gets a
        // fresh mapping instead of reusing those slots concurrently.
        release_read_bounce_pool();
        initialized_ = false;
        buf_registered_ = false;
        buf_base_ = nullptr;
        buf_size_ = 0;
    }

    void reset_ring() {
        shutdown_ring();
        // The new ring has no buffer table yet, so let it clone the current
        // registration instead of treating it as already tried.
        attempted_generation_ = UINT64_MAX;
        if (!initialize_ring()) {
            LOG(ERROR) << "[SharedUringRing] failed to recover io_uring";
        }
    }

    detail::UringSubmitResult submit_pending() {
        return detail::submit_all_pending(
            [this] { return io_uring_sq_ready(&ring_); },
            [this](unsigned pending) {
                return io_uring_submit_and_wait(&ring_, pending);
            },
            [] { std::this_thread::yield(); });
    }

    bool wait_cqe(struct io_uring_cqe** cqe) {
        unsigned transient_retries = 0;
        while (true) {
            int ret = io_uring_peek_cqe(&ring_, cqe);
            if (ret == -EAGAIN) ret = io_uring_wait_cqe(&ring_, cqe);
            if (ret == 0) return true;
            if ((ret == -EINTR || ret == -EAGAIN) && transient_retries++ < 64) {
                std::this_thread::yield();
                continue;
            }
            LOG(ERROR) << "[SharedUringRing] CQE wait error: "
                       << strerror(-ret);
            return false;
        }
    }

    bool drain_submitted(unsigned submitted, uint64_t op_id) {
        unsigned processed = 0;
        while (processed < submitted) {
            struct io_uring_cqe* cqe;
            if (!wait_cqe(&cqe)) return false;
            if ((cqe->user_data & ~BATCH_INDEX_MASK) == op_id) ++processed;
            io_uring_cq_advance(&ring_, 1);
        }
        return true;
    }

    bool prepare_completions(int expected, uint64_t op_id) {
        auto submit = submit_pending();
        if (submit.error == 0 && submit.pending == 0 &&
            submit.submitted == static_cast<unsigned>(expected)) {
            return true;
        }

        LOG(ERROR) << "[SharedUringRing] io_uring submission incomplete: "
                   << "expected=" << expected
                   << " submitted=" << submit.submitted
                   << " pending=" << submit.pending
                   << " error=" << submit.error;
        drain_submitted(submit.submitted, op_id);
        reset_ring();
        return false;
    }

    bool in_registered_buf(const void* buf, size_t len) const {
        if (!buf_registered_ || !buf_base_ || !buf_size_) return false;
        uintptr_t buf_addr = reinterpret_cast<uintptr_t>(buf);
        uintptr_t rb = reinterpret_cast<uintptr_t>(buf_base_);
        return buf_addr >= rb && (buf_addr + len) <= (rb + buf_size_);
    }

    // Index of the registered piece holding [buf, buf + len), or -1 if the
    // range is not registered or crosses a piece boundary (a fixed I/O must
    // lie within one registered buffer; such an I/O goes unfixed).
    int fixed_buf_index(const void* buf, size_t len) const {
        if (len == 0 || !in_registered_buf(buf, len)) return -1;
        size_t first = (reinterpret_cast<uintptr_t>(buf) -
                        reinterpret_cast<uintptr_t>(buf_base_)) /
                       kMaxFixedBufBytes;
        size_t last = (reinterpret_cast<uintptr_t>(buf) + len - 1 -
                       reinterpret_cast<uintptr_t>(buf_base_)) /
                      kMaxFixedBufBytes;
        return first == last ? static_cast<int>(first) : -1;
    }

    static size_t next_pow2(size_t n) {
        if (n == 0) return 1;
        --n;
        n |= n >> 1;
        n |= n >> 2;
        n |= n >> 4;
        n |= n >> 8;
        n |= n >> 16;
        n |= n >> 32;
        return n + 1;
    }

    static size_t calc_chunk(size_t remaining, unsigned depth) {
        size_t s = (remaining + depth - 1) / depth;
        s = next_pow2(s);
        return std::max(s, MIN_CHUNK);
    }

    static size_t max_rw_count() {
        static const size_t value = [] {
            long page_size = sysconf(_SC_PAGESIZE);
            if (page_size <= 0) page_size = 4096;
            return static_cast<size_t>(INT_MAX) &
                   ~(static_cast<size_t>(page_size) - 1);
        }();
        return value;
    }

    // The low bits of user_data carry the 1-based item index of a batch read.
    // One sliding-window batch can span thousands of items, so reserve 20
    // bits; the remaining 44 bits are plenty for the operation counter.
    static constexpr unsigned BATCH_INDEX_BITS = 20;
    static constexpr uint64_t BATCH_INDEX_MASK =
        (uint64_t{1} << BATCH_INDEX_BITS) - 1;
    static_assert(QUEUE_DEPTH <= BATCH_INDEX_MASK,
                  "QUEUE_DEPTH exceeds batch index capacity");

    uint64_t next_operation_tag() { return (++op_id_) << BATCH_INDEX_BITS; }

    // Drain exactly @expected CQEs matching @op_id and
    // accumulate bytes.  Stale CQEs (user_data != op_id, e.g. from
    // a previous batch_read / submit_rw that hit an error and left
    // in-flight SQEs) are silently consumed and discarded.
    //
    // Uses peek-then-wait: after io_uring_submit_and_wait most CQEs
    // are already available, so io_uring_peek_cqe() succeeds without
    // a syscall in the common case.  io_uring_wait_cqe() only kicks
    // in when the ring is unexpectedly drained (stale CQE storms).
    tl::expected<size_t, ErrorCode> collect(int expected, uint64_t op_id) {
        if (!prepare_completions(expected, op_id)) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        size_t total = 0;
        bool err = false;
        int processed = 0;

        while (processed < expected) {
            struct io_uring_cqe* cqe;
            if (!wait_cqe(&cqe)) {
                reset_ring();
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (cqe->user_data != op_id) {
                // Stale CQE from a previous failed operation.
                io_uring_cq_advance(&ring_, 1);
                continue;
            }
            if (cqe->res < 0) {
                LOG(ERROR) << "[SharedUringRing] CQE error: "
                           << strerror(-cqe->res);
                record_cqe_errno(cqe->res);
                err = true;
            } else {
                total += static_cast<size_t>(cqe->res);
            }
            io_uring_cq_advance(&ring_, 1);
            ++processed;
        }
        if (err) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        return total;
    }

    tl::expected<void, ErrorCode> collect_batch(int expected, uint64_t op_id,
                                                ReadDesc* descs) {
        if (!prepare_completions(expected, op_id)) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        bool has_error = false;
        int processed = 0;
        while (processed < expected) {
            struct io_uring_cqe* cqe;
            if (!wait_cqe(&cqe)) {
                reset_ring();
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }

            const uint64_t cqe_op = cqe->user_data & ~BATCH_INDEX_MASK;
            if (cqe_op != op_id) {
                io_uring_cq_advance(&ring_, 1);
                continue;
            }

            const uint64_t encoded_index = cqe->user_data & BATCH_INDEX_MASK;
            if (encoded_index == 0 ||
                encoded_index > static_cast<uint64_t>(expected)) {
                LOG(ERROR) << "[SharedUringRing] invalid batch CQE index: "
                           << encoded_index;
                has_error = true;
            } else {
                auto& desc = descs[encoded_index - 1];
                desc.completed = true;
                if (cqe->res < 0) {
                    LOG(ERROR) << "[SharedUringRing] batch CQE error: "
                               << strerror(-cqe->res);
                    record_cqe_errno(cqe->res);
                    desc.error = ErrorCode::FILE_READ_FAIL;
                    has_error = true;
                } else {
                    desc.bytes_read = static_cast<size_t>(cqe->res);
                }
            }
            io_uring_cq_advance(&ring_, 1);
            ++processed;
        }

        if (has_error) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        return {};
    }

    // Chunked contiguous read or write. When `single_sqe` is set on a write,
    // submit up to max_rw_count() in one SQE instead of splitting across
    // QUEUE_DEPTH.
    tl::expected<size_t, ErrorCode> submit_rw(bool is_write, int fd, void* buf,
                                              size_t len, off_t off,
                                              bool use_fixed_buf,
                                              bool single_sqe = false) {
        const ErrorCode err_code =
            is_write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;
        const bool fix_buf = (use_fixed_buf && buf_registered_);

        char* ptr = static_cast<char*>(buf);
        size_t total = 0;
        size_t remaining = len;
        off_t cur = off;

        while (remaining > 0) {
            size_t cs = (is_write && single_sqe)
                            ? max_rw_count()
                            : calc_chunk(remaining, QUEUE_DEPTH);
            uint64_t op = next_operation_tag();
            ReadDesc chunks[QUEUE_DEPTH];
            int n = 0;

            while (remaining > 0 && n < static_cast<int>(QUEUE_DEPTH)) {
                size_t chunk = std::min({cs, remaining, max_rw_count()});

                struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
                if (!sqe) {
                    LOG(ERROR) << "[SharedUringRing] SQ full";
                    return tl::make_unexpected(err_code);
                }

                prep_rw(sqe, is_write, fix_buf, fd, ptr, chunk, cur);
                sqe->user_data = op | static_cast<uint64_t>(n + 1);
                chunks[n++] = ReadDesc{ptr, chunk, cur};

                ptr += chunk;
                cur += static_cast<off_t>(chunk);
                remaining -= chunk;
            }

            if (!collect_batch(n, op, chunks)) {
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            for (int i = 0; i < n; ++i) {
                auto done = finish_short(is_write, fd, chunks[i], fix_buf);
                if (!done) return done;
                total += done.value();
                if (done.value() < chunks[i].len) return total;  // read EOF
            }
        }
        return total;
    }

    void prep_rw(struct io_uring_sqe* sqe, bool is_write, bool fix_buf, int fd,
                 char* ptr, size_t len, off_t off) const {
        const unsigned nbytes =
            static_cast<unsigned>(std::min(len, max_rw_count()));
        const int buf_index = fix_buf ? fixed_buf_index(ptr, nbytes) : -1;
        if (is_write) {
            if (buf_index >= 0)
                io_uring_prep_write_fixed(sqe, fd, ptr, nbytes, off, buf_index);
            else
                io_uring_prep_write(sqe, fd, ptr, nbytes, off);
        } else {
            if (buf_index >= 0)
                io_uring_prep_read_fixed(sqe, fd, ptr, nbytes, off, buf_index);
            else
                io_uring_prep_read(sqe, fd, ptr, nbytes, off);
        }
    }

    // io_uring completes a read or write short, without an errno, when it
    // fails after moving some bytes. As with pwritev/preadv, that count is
    // not an error: submit the rest, so that its CQE reports why (EIO on a
    // dead disk). A write that moves nothing fails. A read ends at EOF: a
    // 0-byte result, or a stop off a 4 KiB boundary (only EOF stops there,
    // and an O_DIRECT read could not resume from it).
    tl::expected<size_t, ErrorCode> finish_short(bool is_write, int fd,
                                                 const ReadDesc& d,
                                                 bool use_fixed_buf) {
        constexpr off_t kBlock = 4096;
        size_t done = d.bytes_read;
        size_t moved = d.bytes_read;  // by the last completion
        while (done < d.len) {
            if (moved == 0) {
                if (!is_write) return done;
                LOG(ERROR) << "[SharedUringRing] zero bytes written";
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
            const off_t stop = d.off + static_cast<off_t>(done);
            if (!is_write && stop % kBlock != 0) return done;
            auto rest =
                submit_one(is_write, fd, static_cast<char*>(d.buf) + done,
                           d.len - done, stop, use_fixed_buf);
            if (!rest) return rest;
            moved = rest.value();
            done += moved;
        }
        return done;
    }

    // One read or write SQE for the rest of a short completion. No larger
    // than the SQE that completed short, so it needs no chunking.
    tl::expected<size_t, ErrorCode> submit_one(bool is_write, int fd, char* ptr,
                                               size_t len, off_t off,
                                               bool use_fixed_buf) {
        struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
        if (!sqe) {
            LOG(ERROR) << "[SharedUringRing] SQ full (short completion)";
            return tl::make_unexpected(is_write ? ErrorCode::FILE_WRITE_FAIL
                                                : ErrorCode::FILE_READ_FAIL);
        }
        prep_rw(sqe, is_write, use_fixed_buf && buf_registered_, fd, ptr, len,
                off);
        const uint64_t op = next_operation_tag();
        sqe->user_data = op | 1;
        ReadDesc d{ptr, len, off};
        if (!collect_batch(1, op, &d)) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return d.bytes_read;
    }

    // Scatter/gather read or write (one SQE per iovec, sequential offsets).
    tl::expected<size_t, ErrorCode> submit_vector(bool is_write, int fd,
                                                  const iovec* iovs, int cnt,
                                                  off_t off) {
        const ErrorCode err_code =
            is_write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;
        const size_t max_io = max_rw_count();

        size_t total = 0;
        off_t cur = off;
        int remaining = cnt;
        int idx = 0;

        while (remaining > 0) {
            if (iovs[idx].iov_len > max_io) {
                auto res = submit_rw(is_write, fd, iovs[idx].iov_base,
                                     iovs[idx].iov_len, cur,
                                     /*use_fixed_buf=*/false);
                if (!res) return res;
                total += res.value();
                if (res.value() < iovs[idx].iov_len) return total;  // read EOF
                cur += static_cast<off_t>(iovs[idx].iov_len);
                ++idx;
                --remaining;
                continue;
            }

            int batch = 0;
            while (batch < remaining && batch < static_cast<int>(QUEUE_DEPTH) &&
                   iovs[idx + batch].iov_len <= max_io) {
                ++batch;
            }

            uint64_t op = next_operation_tag();
            ReadDesc parts[QUEUE_DEPTH];
            for (int i = 0; i < batch; ++i) {
                struct io_uring_sqe* sqe = io_uring_get_sqe(&ring_);
                if (!sqe) {
                    LOG(ERROR) << "[SharedUringRing] SQ full (vector)";
                    return tl::make_unexpected(err_code);
                }

                if (is_write)
                    io_uring_prep_write(sqe, fd, iovs[idx].iov_base,
                                        iovs[idx].iov_len, cur);
                else
                    io_uring_prep_read(sqe, fd, iovs[idx].iov_base,
                                       iovs[idx].iov_len, cur);
                sqe->user_data = op | static_cast<uint64_t>(i + 1);
                parts[i] = ReadDesc{iovs[idx].iov_base, iovs[idx].iov_len, cur};

                cur += static_cast<off_t>(iovs[idx].iov_len);
                ++idx;
            }

            if (!collect_batch(batch, op, parts)) {
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            for (int i = 0; i < batch; ++i) {
                auto done = finish_short(is_write, fd, parts[i], false);
                if (!done) return done;
                total += done.value();
                if (done.value() < parts[i].len) return total;  // read EOF
            }
            remaining -= batch;
        }
        return total;
    }

    // -----------------------------------------------------------------
    // Data members
    // -----------------------------------------------------------------
    struct io_uring ring_{};
    bool initialized_ = false;

    // Owner-thread state of the fixed buffer this ring uses.
    bool buf_registered_ = false;
    uint64_t buf_generation_ = 0;  // g_buf.generation of the cloned table
    // Generation last tried, so a failed clone is not retried on every I/O.
    uint64_t attempted_generation_ = UINT64_MAX;
    void* buf_base_ = nullptr;
    size_t buf_size_ = 0;
    uint64_t op_id_ = 0;  // monotonic ID for stale CQE filtering
    int cqe_errno_ = 0;   // see cqe_errno()

    void record_cqe_errno(int res) {
        if (cqe_errno_ == 0) cqe_errno_ = -res;
    }
    // Whether the kernel still holds this ring's clone. Guarded by
    // g_buf.source_mu, since release_source_registration() clears it from
    // another thread.
    bool clone_live_ = false;
    // Lazily mmap'd per-thread host bounce pool for O_DIRECT reads targeting
    // unpinnable VMM memory (only allocated if batch_read_multi_bounced runs).
    char* read_bounce_pool_ = nullptr;
};

namespace uring_testing {
void reset_thread_ring() { SharedUringRing::instance().reset_ring(); }
void set_ring_exit_hook(std::function<void()> hook) {
    ring_exit_hook() = std::move(hook);
}
unsigned thread_ring_sqe_tail() {
    auto& ring = SharedUringRing::instance();
    return ring.initialized_ ? ring.ring_.sq.sqe_tail : 0;
}
}  // namespace uring_testing

static void revoke_cloned_buffers_locked() {
    auto& registry = ring_registry();
    std::lock_guard<std::mutex> lock(registry.mu);
    for (SharedUringRing* ring : registry.rings) ring->revoke_clone_locked();
}

// ============================================================================
// UringFile — thin wrapper over SharedUringRing
// ============================================================================

UringFile::UringFile(const std::string& filename, int fd,
                     unsigned /*queue_depth*/, bool use_direct_io,
                     bool bounce_direct_io)
    : StorageFile(filename, fd),
      use_direct_io_(use_direct_io),
      bounce_direct_io_(bounce_direct_io) {
    if (fd < 0) {
        error_code_ = ErrorCode::FILE_INVALID_HANDLE;
        return;
    }
    if (!SharedUringRing::instance().is_initialized()) {
        LOG(WARNING) << "[UringFile] thread-local ring not available for "
                     << filename;
    }
    if (use_direct_io_) {
        VLOG(1) << "[UringFile] O_DIRECT mode enabled for " << filename;
    }
}

UringFile::~UringFile() {
    auto t0 = std::chrono::steady_clock::now();

    if (fd_ >= 0) {
        if (close(fd_) != 0) {
            LOG(WARNING) << "[UringFile] close failed: " << filename_;
        }
        if (delete_on_write_fail_ &&
            error_code_ == ErrorCode::FILE_WRITE_FAIL) {
            if (::unlink(filename_.c_str()) == -1)
                LOG(ERROR) << "[UringFile] failed to delete corrupted file: "
                           << filename_;
            else
                LOG(INFO) << "[UringFile] deleted corrupted file: "
                          << filename_;
        }
    }
    fd_ = -1;

    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
    if (elapsed_ms > 1) {
        LOG(WARNING) << "[UringFile::~UringFile] cleanup took " << elapsed_ms
                     << "ms for " << filename_;
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

void UringFile::record_ring_errno() {
    record_sys_errno(SharedUringRing::instance().cqe_errno());
}

bool UringFile::in_registered_buffer(const void* buf, size_t len) const {
    auto& r = SharedUringRing::instance();
    if (!r.is_buffer_registered()) return false;
    uintptr_t buf_addr = reinterpret_cast<uintptr_t>(buf);
    uintptr_t rb = reinterpret_cast<uintptr_t>(r.buffer_base());
    return buf_addr >= rb && (buf_addr + len) <= (rb + r.buffer_size());
}

namespace {
// Per-thread cache of st.st_dev -> in-place single-SQE limit: UringFile already
// runs lock-free on a thread-local SharedUringRing, and bucket writes open a
// new file per batch, so caching per thread avoids repeated sysfs reads without
// adding a shared mutex.
size_t cached_device_single_sqe_write_max(dev_t dev) {
    constexpr size_t kMaxCachedDevices = 64;
    thread_local std::unordered_map<dev_t, size_t> cache;
    auto it = cache.find(dev);
    if (it != cache.end()) return it->second;
    const size_t limit = detail::read_device_single_sqe_write_max(dev);
    if (cache.size() < kMaxCachedDevices) cache.emplace(dev, limit);
    return limit;
}

struct AlignedBufferDeleter {
    void operator()(void* ptr) const {
        if (ptr) free(ptr);
    }
};
using AlignedBufferPtr = std::unique_ptr<void, AlignedBufferDeleter>;

// Reuse a per-thread 4 KiB-aligned O_DIRECT bounce buffer up to
// kMaxRetainedBounceBytes so repeated unaligned I/O avoids
// mmap/page-fault/munmap churn. Larger requests fall back to a one-shot
// allocation owned by the caller.
char* get_bounce_buffer(size_t aligned_len, AlignedBufferPtr& owned) {
    constexpr size_t kBounceAlignment = 4096;
    constexpr size_t kMaxRetainedBounceBytes = 8 * 1024 * 1024;
    auto alloc = [](size_t bytes) -> void* {
        void* p = nullptr;
        if (posix_memalign(&p, kBounceAlignment, bytes) != 0) {
            LOG(ERROR) << "[UringFile] posix_memalign(" << bytes << ") failed";
            return nullptr;
        }
        return p;
    };

    if (aligned_len > kMaxRetainedBounceBytes) {
        void* p = alloc(aligned_len);
        if (!p) return nullptr;
        owned.reset(p);
        return static_cast<char*>(p);
    }

    thread_local AlignedBufferPtr cached;
    thread_local size_t capacity = 0;
    if (capacity < aligned_len) {
        void* p = alloc(aligned_len);
        if (!p) return nullptr;
        cached.reset(p);
        capacity = aligned_len;
    }
    return static_cast<char*>(cached.get());
}
}  // namespace

bool UringFile::should_use_single_sqe(size_t length, off_t offset) const {
    if (!use_direct_io_ || fd_ < 0) return false;
    std::call_once(write_meta_once_, [this]() {
        struct stat st{};
        if (::fstat(fd_, &st) != 0 || !S_ISREG(st.st_mode)) return;
        device_single_sqe_max_ = cached_device_single_sqe_write_max(st.st_dev);
        known_file_size_.store(static_cast<int64_t>(st.st_size),
                               std::memory_order_relaxed);
    });
    return detail::use_single_sqe_write(
        length, offset, known_file_size_.load(std::memory_order_relaxed),
        device_single_sqe_max_);
}

void UringFile::advance_known_file_size(off_t end_offset) {
    if (!use_direct_io_ || end_offset <= 0) return;
    int64_t target = static_cast<int64_t>(end_offset);
    int64_t cur = known_file_size_.load(std::memory_order_relaxed);
    while (cur >= 0 && target > cur &&
           !known_file_size_.compare_exchange_weak(cur, target,
                                                   std::memory_order_relaxed)) {
    }
}

// ---------------------------------------------------------------------------
// write
// ---------------------------------------------------------------------------

tl::expected<size_t, ErrorCode> UringFile::write(const std::string& buffer,
                                                 size_t length) {
    return write(std::span<const char>(buffer.data(), length), length);
}

tl::expected<size_t, ErrorCode> UringFile::write(std::span<const char> data,
                                                 size_t length) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (length == 0) return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    AlignedBufferPtr owned_bounce;
    const char* src = data.data();
    size_t write_len = length;

    if (use_direct_io_) {
        static_assert(ALIGNMENT_ == 4096);
        write_len = ((length + ALIGNMENT_ - 1) / ALIGNMENT_) * ALIGNMENT_;
        char* bounce = get_bounce_buffer(write_len, owned_bounce);
        if (!bounce) return make_error<size_t>(ErrorCode::FILE_WRITE_FAIL);
        std::memcpy(bounce, data.data(), length);
        if (write_len > length)
            std::memset(bounce + length, 0, write_len - length);
        src = bounce;
    }

    auto res = SharedUringRing::instance().write(
        fd_, src, write_len, 0, should_use_single_sqe(write_len, 0));

    if (!res) {
        record_ring_errno();
        return make_error<size_t>(res.error());
    }
    advance_known_file_size(static_cast<off_t>(res.value()));
    if (res.value() < length)
        return make_error<size_t>(ErrorCode::FILE_WRITE_FAIL);
    return length;
}

// ---------------------------------------------------------------------------
// read
// ---------------------------------------------------------------------------

tl::expected<size_t, ErrorCode> UringFile::read(std::string& buffer,
                                                size_t length) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (length == 0) return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    AlignedBufferPtr owned_bounce;
    char* bounce = nullptr;
    char* read_ptr = nullptr;
    size_t read_len = length;

    if (use_direct_io_) {
        read_len = ((length + ALIGNMENT_ - 1) / ALIGNMENT_) * ALIGNMENT_;
        bounce = get_bounce_buffer(read_len, owned_bounce);
        if (!bounce) return make_error<size_t>(ErrorCode::FILE_READ_FAIL);
        read_ptr = bounce;
    } else {
        buffer.resize(length);
        read_ptr = buffer.data();
    }

    auto res = SharedUringRing::instance().read(fd_, read_ptr, read_len, 0);

    if (use_direct_io_ && res) {
        size_t actual = std::min(res.value(), length);
        buffer.assign(bounce, actual);
    }

    if (!res) {
        record_ring_errno();
        return make_error<size_t>(res.error());
    }
    size_t got = use_direct_io_ ? std::min(res.value(), length) : res.value();
    if (!use_direct_io_) buffer.resize(got);
    if (got == 0) return make_error<size_t>(ErrorCode::FILE_READ_FAIL);
    return got;
}

// ---------------------------------------------------------------------------
// write_aligned / read_aligned
// ---------------------------------------------------------------------------

tl::expected<size_t, ErrorCode> UringFile::write_aligned(const void* buffer,
                                                         size_t length,
                                                         off_t offset) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (!buffer || length == 0)
        return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    if (use_direct_io_ && bounce_direct_io_) {
        if (offset < 0 ||
            length > static_cast<size_t>(std::numeric_limits<off_t>::max() -
                                         offset) ||
            length % ALIGNMENT_ || offset % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
        constexpr size_t kBounceWriteChunk = 8 * 1024 * 1024;
        AlignedBufferPtr owned_bounce;
        char* bounce = get_bounce_buffer(std::min(kBounceWriteChunk, length),
                                         owned_bounce);
        if (!bounce) return make_error<size_t>(ErrorCode::FILE_WRITE_FAIL);
        const char* src = static_cast<const char*>(buffer);
        size_t written = 0;
        while (written < length) {
            const size_t chunk = std::min(kBounceWriteChunk, length - written);
            std::memcpy(bounce, src + written, chunk);
            const off_t cur_off = offset + static_cast<off_t>(written);
            auto res = SharedUringRing::instance().write(
                fd_, bounce, chunk, cur_off,
                should_use_single_sqe(chunk, cur_off));
            if (!res) {
                record_ring_errno();
                return res;
            }
            advance_known_file_size(cur_off + static_cast<off_t>(res.value()));
            written += res.value();
            if (res.value() < chunk) break;
        }
        return written;
    }

    if (use_direct_io_) {
        if (reinterpret_cast<uintptr_t>(buffer) % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
        if (length % ALIGNMENT_ || offset % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
    }

    auto res = SharedUringRing::instance().write(
        fd_, buffer, length, offset, should_use_single_sqe(length, offset));
    if (!res) {
        record_ring_errno();
    } else {
        advance_known_file_size(offset + static_cast<off_t>(res.value()));
    }
    return res;
}

tl::expected<size_t, ErrorCode> UringFile::read_aligned(void* buffer,
                                                        size_t length,
                                                        off_t offset) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (!buffer || length == 0)
        return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    if (use_direct_io_ && bounce_direct_io_) {
        if (offset < 0 ||
            length > static_cast<size_t>(std::numeric_limits<off_t>::max() -
                                         offset) ||
            length % ALIGNMENT_ || offset % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
        ReadDesc desc{buffer, length, offset};
        BatchReadItem item{this, &desc};
        auto res = batch_read_multi(&item, 1);
        if (!res) return tl::make_unexpected(res.error());
        return desc.bytes_read;
    }

    if (use_direct_io_) {
        if (reinterpret_cast<uintptr_t>(buffer) % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
        if (length % ALIGNMENT_ || offset % ALIGNMENT_)
            return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);
    }

    auto res = SharedUringRing::instance().read(fd_, buffer, length, offset);
    if (!res) record_ring_errno();
    return res;
}

// ---------------------------------------------------------------------------
// batch_read — submit multiple independent reads in one ring submission
// ---------------------------------------------------------------------------

tl::expected<void, ErrorCode> UringFile::batch_read(ReadDesc* descs, int cnt) {
    if (!descs || cnt <= 0)
        return make_error<void>(ErrorCode::FILE_INVALID_BUFFER);
    std::vector<BatchReadItem> items(static_cast<size_t>(cnt));
    for (int i = 0; i < cnt; ++i) {
        items[i] = BatchReadItem{this, &descs[i]};
    }
    return batch_read_multi(items.data(), cnt);
}

tl::expected<void, ErrorCode> UringFile::batch_read_multi(BatchReadItem* items,
                                                          int cnt) {
    if (!items || cnt <= 0)
        return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);

    std::vector<int> fds(static_cast<size_t>(cnt));
    bool any_bounce = false;
    for (int i = 0; i < cnt; ++i) {
        const UringFile* file = items[i].file;
        const ReadDesc* d = items[i].desc;
        if (!file || file->fd_ < 0)
            return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        if (!d || !d->buf || d->len == 0)
            return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
        if (file->use_direct_io_ &&
            ((!file->bounce_direct_io_ &&
              reinterpret_cast<uintptr_t>(d->buf) % ALIGNMENT_) ||
             d->len % ALIGNMENT_ || d->off % ALIGNMENT_)) {
            return tl::make_unexpected(ErrorCode::FILE_INVALID_BUFFER);
        }
        if (file->use_direct_io_ && file->bounce_direct_io_) {
            any_bounce = true;
        }
        fds[i] = file->fd_;
    }

    tl::expected<void, ErrorCode> res;
    if (any_bounce) {
        std::vector<uint8_t> bounce_flags(static_cast<size_t>(cnt));
        for (int i = 0; i < cnt; ++i) {
            const UringFile* file = items[i].file;
            bounce_flags[i] =
                (file->use_direct_io_ && file->bounce_direct_io_) ? 1 : 0;
        }
        res = SharedUringRing::instance().batch_read_multi_bounced(
            items, fds.data(), bounce_flags.data(), cnt);
    } else {
        res = SharedUringRing::instance().batch_read_multi(items, fds.data(),
                                                           cnt);
    }
    if (!res) {
        // The file of a failed read keeps the errno of the first failed CQE.
        // A ring-level failure has no failed desc and is reported on the
        // batch's first file.
        bool recorded = false;
        for (int i = 0; i < cnt; ++i) {
            if (items[i].desc->error == ErrorCode::OK) continue;
            items[i].file->record_ring_errno();
            recorded = true;
        }
        if (!recorded) items[0].file->record_ring_errno();
    }
    return res;
}

// ---------------------------------------------------------------------------
// vector_write / vector_read
// ---------------------------------------------------------------------------

namespace {

size_t IovecTotalLen(const iovec* iov, int iovcnt) {
    size_t total = 0;
    for (int i = 0; i < iovcnt; ++i) total += iov[i].iov_len;
    return total;
}

bool IsIovecRegionAligned(const iovec* iov, int iovcnt, off_t offset,
                          size_t alignment) {
    if (offset % static_cast<off_t>(alignment) != 0) return false;
    for (int i = 0; i < iovcnt; ++i) {
        if (reinterpret_cast<uintptr_t>(iov[i].iov_base) % alignment != 0) {
            return false;
        }
        if (iov[i].iov_len % alignment != 0) return false;
    }
    return true;
}

void CopyFromIovec(char* dst, const iovec* iov, int iovcnt) {
    for (int i = 0; i < iovcnt; ++i) {
        std::memcpy(dst, iov[i].iov_base, iov[i].iov_len);
        dst += iov[i].iov_len;
    }
}

void CopyToIovec(char* src, iovec* iov, int iovcnt) {
    for (int i = 0; i < iovcnt; ++i) {
        std::memcpy(iov[i].iov_base, src, iov[i].iov_len);
        src += iov[i].iov_len;
    }
}

}  // namespace

tl::expected<size_t, ErrorCode> UringFile::vector_write(const iovec* iov,
                                                        int iovcnt,
                                                        off_t offset) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (!iov || iovcnt <= 0)
        return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    const size_t total = IovecTotalLen(iov, iovcnt);
    // Writing nothing is a no-op success.
    if (total == 0) return 0;

    const bool trace_timing = VLOG_IS_ON(1);
    const auto start = trace_timing ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
    tl::expected<size_t, ErrorCode> res;

    if (!use_direct_io_ ||
        (!bounce_direct_io_ &&
         IsIovecRegionAligned(iov, iovcnt, offset, ALIGNMENT_))) {
        res =
            SharedUringRing::instance().vector_write(fd_, iov, iovcnt, offset);
    } else {
        const off_t aligned_off = offset & ~static_cast<off_t>(ALIGNMENT_ - 1);
        const size_t head = static_cast<size_t>(offset - aligned_off);
        const size_t span = head + total;
        const size_t aligned_len =
            ((span + ALIGNMENT_ - 1) / ALIGNMENT_) * ALIGNMENT_;
        const size_t tail = aligned_len - span;

        AlignedBufferPtr owned_bounce;
        char* bounce = get_bounce_buffer(aligned_len, owned_bounce);
        if (!bounce) return make_error<size_t>(ErrorCode::FILE_WRITE_FAIL);

        // Preserve bytes outside [offset, offset+total) within the aligned
        // region; only the first and last blocks can hold neighboring data,
        // because the payload overwrites every full block in between.
        UringFile::ReadDesc edge_reads[2];
        int edge_cnt = 0;
        if (head != 0 || (tail != 0 && aligned_len == ALIGNMENT_)) {
            edge_reads[edge_cnt++] =
                UringFile::ReadDesc{bounce, ALIGNMENT_, aligned_off};
        }
        if (tail != 0 && aligned_len > ALIGNMENT_) {
            const size_t tail_pos = aligned_len - ALIGNMENT_;
            edge_reads[edge_cnt++] =
                UringFile::ReadDesc{bounce + tail_pos, ALIGNMENT_,
                                    aligned_off + static_cast<off_t>(tail_pos)};
        }

        if (edge_cnt > 0) {
            // `bounce` is already 4 KiB-aligned OS-pinnable host memory, so
            // read edge blocks directly on the non-bounced ring path instead
            // of lazily mapping the read bounce pool on write threads.
            UringFile::BatchReadItem edge_items[2];
            int edge_fds[2] = {fd_, fd_};
            for (int i = 0; i < edge_cnt; ++i) {
                edge_items[i] = UringFile::BatchReadItem{this, &edge_reads[i]};
            }
            auto read_res = SharedUringRing::instance().batch_read_multi(
                edge_items, edge_fds, edge_cnt);
            if (!read_res) {
                record_ring_errno();
                // A real read error must not proceed with an unpopulated
                // bounce buffer — that would silently corrupt neighbors.
                return make_error<size_t>(ErrorCode::FILE_READ_FAIL);
            }
            for (int i = 0; i < edge_cnt; ++i) {
                if (edge_reads[i].bytes_read < ALIGNMENT_) {
                    // EOF / short read: zero the unread suffix so reused
                    // bounce bytes cannot leak into the written file.
                    std::memset(static_cast<char*>(edge_reads[i].buf) +
                                    edge_reads[i].bytes_read,
                                0, ALIGNMENT_ - edge_reads[i].bytes_read);
                }
            }
        }
        CopyFromIovec(bounce + head, iov, iovcnt);

        res = SharedUringRing::instance().write(
            fd_, bounce, aligned_len, aligned_off,
            should_use_single_sqe(aligned_len, aligned_off));

        if (res && res.value() >= span) {
            advance_known_file_size(aligned_off +
                                    static_cast<off_t>(res.value()));
            res = total;
        } else if (res) {
            advance_known_file_size(aligned_off +
                                    static_cast<off_t>(res.value()));
            res = make_error<size_t>(ErrorCode::FILE_WRITE_FAIL);
        }
    }
    if (!res) record_ring_errno();

    if (trace_timing) {
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - start)
                      .count();
        if (us > 1000) {
            VLOG(1) << "[UringFile::vector_write] fd=" << fd_
                    << " iovcnt=" << iovcnt << " time=" << us << "us";
        }
    }
    return res;
}

tl::expected<size_t, ErrorCode> UringFile::vector_read(const iovec* iov,
                                                       int iovcnt,
                                                       off_t offset) {
    if (fd_ < 0) return make_error<size_t>(ErrorCode::FILE_NOT_FOUND);
    if (!iov || iovcnt <= 0)
        return make_error<size_t>(ErrorCode::FILE_INVALID_BUFFER);

    const size_t expected_bytes = IovecTotalLen(iov, iovcnt);
    // Reading nothing is a no-op success.
    if (expected_bytes == 0) return 0;

    const bool trace_timing = VLOG_IS_ON(1);
    const auto start = trace_timing ? std::chrono::steady_clock::now()
                                    : std::chrono::steady_clock::time_point{};
    tl::expected<size_t, ErrorCode> res;

    if (!use_direct_io_ ||
        (!bounce_direct_io_ &&
         IsIovecRegionAligned(iov, iovcnt, offset, ALIGNMENT_))) {
        res = SharedUringRing::instance().vector_read(fd_, iov, iovcnt, offset);
    } else {
        const off_t aligned_off = offset & ~static_cast<off_t>(ALIGNMENT_ - 1);
        const size_t head = static_cast<size_t>(offset - aligned_off);
        const size_t span = head + expected_bytes;
        const size_t aligned_len =
            ((span + ALIGNMENT_ - 1) / ALIGNMENT_) * ALIGNMENT_;

        AlignedBufferPtr owned_bounce;
        char* bounce = get_bounce_buffer(aligned_len, owned_bounce);
        if (!bounce) return make_error<size_t>(ErrorCode::FILE_READ_FAIL);

        res = SharedUringRing::instance().read(fd_, bounce, aligned_len,
                                               aligned_off);
        if (res && res.value() >= span) {
            CopyToIovec(bounce + head, const_cast<iovec*>(iov), iovcnt);
            res = expected_bytes;
        } else if (res) {
            res = make_error<size_t>(ErrorCode::FILE_READ_FAIL);
        }
    }

    if (trace_timing) {
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - start)
                      .count();
        if (us > 1000 || expected_bytes > 1024 * 1024) {
            double mbps =
                (us > 0) ? (static_cast<double>(expected_bytes) / 1048576.0) /
                               (static_cast<double>(us) / 1e6)
                         : 0;
            VLOG(1) << "[UringFile::vector_read] fd=" << fd_
                    << " iovcnt=" << iovcnt << " bytes=" << expected_bytes
                    << " time=" << us << "us (" << (us / 1000.0) << "ms)"
                    << " throughput=" << mbps << "MB/s";
        }
    }

    if (!res) {
        record_ring_errno();
        LOG(ERROR) << "[UringFile::vector_read] FAILED fd=" << fd_
                   << " offset=" << offset << " iovcnt=" << iovcnt
                   << " expected=" << expected_bytes;
    }
    return res;
}

// ---------------------------------------------------------------------------
// datasync
// ---------------------------------------------------------------------------

tl::expected<void, ErrorCode> UringFile::datasync() {
    if (fd_ < 0) return make_error<void>(ErrorCode::FILE_NOT_FOUND);
    auto res = SharedUringRing::instance().fsync(fd_);
    if (!res) {
        record_ring_errno();
        LOG(ERROR) << "[UringFile::datasync] fsync failed for: " << filename_;
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

// ---------------------------------------------------------------------------
// Buffer registration
// ---------------------------------------------------------------------------

// Registers the buffer on the source ring and clones it onto the calling
// thread's ring. If the clone fails (kernels before 6.13 reject it), no ring
// can use the source registration, so its pinned pages are released now
// instead of at unregister.
static bool register_and_clone(void* buffer, size_t length) {
    if (!register_source_buffer(buffer, length)) return false;
    if (SharedUringRing::instance().ensure_buf_registered()) return true;
    release_source_registration();
    return false;
}

bool UringFile::register_global_buffer(void* buffer, size_t length) {
    if (!buffer || length == 0) {
        LOG(ERROR)
            << "[UringFile::register_global_buffer] invalid buffer or length";
        return false;
    }
    // Disable Transparent Huge Pages on this region before pinning.
    // io_uring uses FOLL_LONGTERM to pin pages; on kernel 5.15 the kernel
    // must split any 2MB THP into 4KB pages before long-term pinning, which
    // can fail (ENOMEM) when huge pages are in use or memory is fragmented.
    // MADV_NOHUGEPAGE prevents the kernel from backing this range with THPs,
    // making pin_user_pages() reliable regardless of system THP policy.
    if (madvise(buffer, length, MADV_NOHUGEPAGE) != 0) {
        LOG(WARNING)
            << "[UringFile::register_global_buffer] madvise(NOHUGEPAGE)"
            << " failed errno=" << errno << " (" << strerror(errno)
            << ") — continuing anyway";
    }
    g_buf.base.store(buffer, std::memory_order_release);
    g_buf.size.store(length, std::memory_order_release);
    bool ok = register_and_clone(buffer, length);
    if (ok) {
        LOG(INFO) << "[UringFile::register_global_buffer] registered"
                  << " addr=" << buffer << " size=" << length;
    } else {
        LOG(WARNING)
            << "[UringFile::register_global_buffer] registration failed"
            << " addr=" << buffer << " size=" << length
            << " — I/O will use regular (non-fixed-buffer) io_uring,"
            << " which is correct but slightly less optimal";
    }
    return ok;
}

bool UringFile::is_supported() {
    // Probe at storage construction so transient resource failures do not
    // disable io_uring for the lifetime of the process.
    struct io_uring ring{};
    const int ret = io_uring_queue_init(1, &ring, 0);
    if (ret < 0) {
        LOG(ERROR) << "[UringFile] io_uring unavailable: " << strerror(-ret);
        return false;
    }
    io_uring_queue_exit(&ring);
    return true;
}

void UringFile::unregister_global_buffer() {
    g_buf.base.store(nullptr, std::memory_order_release);
    g_buf.size.store(0, std::memory_order_release);
    SharedUringRing::instance().unregister_buf_local();
    release_source_registration();
}

bool UringFile::register_buffer(void* buffer, size_t length) {
    if (!buffer || length == 0) {
        LOG(ERROR) << "[UringFile::register_buffer] invalid buffer or length";
        return false;
    }
    if (use_direct_io_) {
        if (reinterpret_cast<uintptr_t>(buffer) % ALIGNMENT_) {
            LOG(ERROR) << "[UringFile::register_buffer] buffer not aligned";
            return false;
        }
        if (length % ALIGNMENT_) {
            LOG(ERROR) << "[UringFile::register_buffer] length not aligned";
            return false;
        }
    }
    // Publish globally; each thread-local ring clones it lazily on first I/O.
    g_buf.base.store(buffer, std::memory_order_release);
    g_buf.size.store(length, std::memory_order_release);
    // Register once, then clone onto the calling thread's ring immediately.
    bool ok = register_and_clone(buffer, length);
    LOG(INFO) << "[UringFile::register_buffer] addr=" << buffer
              << " size=" << length << " calling-thread-registered=" << ok;
    return ok;
}

void UringFile::unregister_buffer() {
    // Clear the global state so no new thread picks it up.
    g_buf.base.store(nullptr, std::memory_order_release);
    g_buf.size.store(0, std::memory_order_release);
    // Unregister on the calling thread's ring.
    SharedUringRing::instance().unregister_buf_local();
    release_source_registration();
}

bool UringFile::is_buffer_registered() const {
    return SharedUringRing::instance().is_buffer_registered();
}

}  // namespace mooncake

#endif  // USE_URING
