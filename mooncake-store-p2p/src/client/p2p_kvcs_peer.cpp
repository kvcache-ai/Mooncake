#include "client/p2p_kvcs_peer.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <deque>
#include <future>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <sstream>
#include <string_view>
#include <thread>
#include <utility>

#include <glog/logging.h>
#ifdef MOONCAKE_P2P_WITH_KVCS
#include <openssl/sha.h>
#endif

#include "client/data_manager.h"
#include "client/data_manager/event_center.h"
#include "client/p2p_kvcs_driver.h"
#include "util/metric_util.h"

namespace mooncake {
namespace {

using ColdClock = std::chrono::steady_clock;
using namespace std::chrono_literals;

using Deadline = ColdClock::time_point;
using SizeResult = tl::expected<std::optional<uint64_t>, ErrorCode>;
enum class ReadPurpose { kExists, kSize, kGet };
using ReadBuffer = P2PKvcsPeer::ReadBuffer;
using Bytes = std::vector<std::byte>;
using Manifest = std::array<std::byte, sizeof(uint64_t)>;
using Counter = std::atomic<uint64_t>;

constexpr size_t kMaxColdKeyBytes = 4096;
constexpr size_t kMaxNamespaceBytes = 64;
constexpr size_t kBufferBudgetBytes = 128 * 1024 * 1024;
constexpr size_t kStageItems = 256;
constexpr size_t kWriteItems = 256;
constexpr size_t kWriteBatchItems = 32;
constexpr size_t kMaxObjectBytes = 64 * 1024 * 1024;
constexpr size_t kChunkBytes = 4 * 1024 * 1024;
constexpr size_t kReadJobs = 8;
constexpr size_t kReadSubscribers = 8;
constexpr size_t kReadKeys = 4096;
constexpr size_t kMaxRuntimes = 64;
constexpr auto kWriteQueueTtl = 5s;
constexpr auto kCircuitCooldown = 1s;
constexpr unsigned kCircuitFailures = 3;
constexpr auto kUnavailable = ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
constexpr auto kMiss = ErrorCode::OBJECT_NOT_FOUND;

// The default targets the shared KVCacheStore mount, not EFC-local storage.
constexpr uint32_t kDefaultMountpointIndex = 1;

struct PeerConfig {
    P2PKvcsDriverConfig driver;
    std::string key_prefix;
    std::chrono::milliseconds read_timeout = 100ms;
    std::chrono::milliseconds write_timeout{};
};

void AppendHex(std::string& out, std::string_view bytes) {
    constexpr char kHex[] = "0123456789abcdef";
    for (unsigned char byte : bytes) {
        out.push_back(kHex[byte >> 4]);
        out.push_back(kHex[byte & 0xf]);
    }
}

std::optional<PeerConfig> LoadConfig() {
    const char* socket = std::getenv("MOONCAKE_KVCS_EFC_SOCKET");
    const char* name = std::getenv("MOONCAKE_KVCS_NAMESPACE");
    const std::string_view ns = name && *name ? name : "default";
    PeerConfig config{
        {socket && *socket ? socket : "/var/run/kvcs/efc-grpc.sock",
         kDefaultMountpointIndex},
        "mc1:"};
    if (ns.size() > kMaxNamespaceBytes) {
        LOG(ERROR) << "MOONCAKE_KVCS_NAMESPACE exceeds " << kMaxNamespaceBytes
                   << " bytes";
        return std::nullopt;
    }
    AppendHex(config.key_prefix, ns);
    config.key_prefix.append(".p2p-v2-");
    if (const char* timeout = std::getenv("MOONCAKE_KVCS_COLD_TIMEOUT_MS")) {
        const std::string_view text(timeout);
        const auto* end = text.data() + text.size();
        int ms = 0;
        const auto result = std::from_chars(text.data(), end, ms);
        if (result.ec != std::errc{} || result.ptr != end || ms < 1 ||
            ms > 30000) {
            LOG(ERROR) << "MOONCAKE_KVCS_COLD_TIMEOUT_MS must be in [1, 30000]";
            return std::nullopt;
        }
        config.read_timeout = std::chrono::milliseconds(ms);
    }
    if (const char* index = std::getenv("MOONCAKE_KVCS_MOUNTPOINT_INDEX")) {
        const std::string_view text(index);
        const auto* end = text.data() + text.size();
        const auto result =
            std::from_chars(text.data(), end, config.driver.mountpoint_index);
        if (result.ec != std::errc{} || result.ptr != end) {
            LOG(ERROR) << "MOONCAKE_KVCS_MOUNTPOINT_INDEX must be a uint32";
            return std::nullopt;
        }
    }
    return config;
}

bool ValidKey(std::string_view key) {
    return !key.empty() && key.size() <= kMaxColdKeyBytes;
}

std::string EncodeRoot(const std::string& prefix, std::string_view key) {
#ifdef MOONCAKE_P2P_WITH_KVCS
    std::array<unsigned char, SHA256_DIGEST_LENGTH> digest;
    if (!SHA256(reinterpret_cast<const unsigned char*>(key.data()), key.size(),
                digest.data())) {
        return {};
    }
    auto root = prefix;
    AppendHex(root,
              {reinterpret_cast<const char*>(digest.data()), digest.size()});
    return root;
#else
    (void)prefix;
    (void)key;
    return {};
#endif
}

Manifest EncodeLength(uint64_t length) {
    Manifest bytes{};
    for (auto& byte : bytes) {
        byte = static_cast<std::byte>(length & 0xff);
        length >>= 8;
    }
    return bytes;
}

uint64_t DecodeLength(const Manifest& bytes) {
    uint64_t length = 0;
    for (auto it = bytes.rbegin(); it != bytes.rend(); ++it) {
        length = (length << 8) | std::to_integer<uint64_t>(*it);
    }
    return length;
}

P2PKvcsIo MakeIo(std::string key, std::byte* data, size_t size) {
    return {std::move(key), size, std::min(size, kChunkBytes), {{data, size}}};
}

template <typename Visit>
void ForParts(const std::string& root, size_t size, Visit visit) {
    for (size_t offset = 0, part = 0; offset < size;
         offset += kChunkBytes, ++part) {
        visit(
            size <= kChunkBytes ? root : root + ".part_" + std::to_string(part),
            offset, std::min(kChunkBytes, size - offset));
    }
}

enum class DropReason : size_t {
    kInline,
    kStageFull,
    kInvalid,
    kStale,
    kStageError,
    kWriteFull,
    kExpired,
    kUnavailable,
    kCount
};

struct IoMetrics {
    Counter calls{0}, items{0}, bytes{0}, latency_us{0}, errors{0}, timeouts{0};
};

struct ReadMetrics {
    Counter hits{0}, misses{0}, errors{0};
};

enum class ReadPhase { kTotal, kQueueWait, kQueueTimeout, kDrain, kAllocLock };

static const std::vector<double> kPhaseBuckets{
    0.000001, 0.000005, 0.00001, 0.00005, 0.0001, 0.00025, 0.0005, 0.001,
    0.0025,   0.005,    0.01,    0.025,   0.05,   0.1,     0.25,   0.5,
    1,        2.5,      5,       10,      30,     60};

template <size_t N, size_t M>
auto PhaseLabels(const std::array<const char*, N>& ops,
                 const std::array<const char*, M>& phases) {
    std::array<std::array<std::array<std::string, 2>, M>, N> labels;
    for (size_t i = 0; i < N; ++i) {
        for (size_t j = 0; j < M; ++j) labels[i][j] = {ops[i], phases[j]};
    }
    return labels;
}

struct ColdMetrics final : P2PKvcsDriver::LatencyObserver {
    using DriverOp = P2PKvcsDriver::DriverOp;
    using DriverPhase = P2PKvcsDriver::DriverPhase;

    Counter offered{0}, written{0}, write_errors{0}, write_timeouts{0};
    std::array<Counter, static_cast<size_t>(DropReason::kCount)> drops{};
    Counter stage_queue{0}, stage_inflight{0}, write_queue{0},
        write_inflight{0};
    Counter read_queue{0}, read_inflight{0};
    Counter write_buffer_bytes{0};
    ReadMetrics data_read, lookup;
    Counter read_timeouts{0}, read_joined{0};
    Counter read_queue_rejected{0}, read_buffer_rejected{0},
        read_key_limit_rejected{0}, read_active_timeout_rejected{0};
    Counter degraded{0}, circuit_opened{0};
    IoMetrics get, put, query;
    static inline const std::vector<double> kCopyBucketsNs{
        100,     250,      500,      1000,     2500,     5000,    10000,
        25000,   50000,    100000,   250000,   500000,   1000000, 2500000,
        5000000, 10000000, 25000000, 50000000, 100000000};
    ylt::metric::histogram_t read_copy_memcpy{
        "p2p_kvcs_cold_read_copy_memcpy_ns",
        "Time copying a cold object into its Host destination in nanoseconds",
        kCopyBucketsNs};

    ylt::metric::dynamic_histogram_2d read_phases{
        "p2p_kvcs_cold_peer_phase_duration_seconds",
        "Cold read phase duration at the Peer", kPhaseBuckets,
        std::array<std::string, 2>{"op", "phase"}};
    ylt::metric::dynamic_histogram_2d driver_phases{
        "p2p_kvcs_cold_driver_phase_duration_seconds",
        "Cold I/O batch phase duration at the KVCS adapter", kPhaseBuckets,
        std::array<std::string, 2>{"op", "phase"}};

    static inline const auto kReadLabels = PhaseLabels(
        std::array{"exists", "size", "get"},
        std::array{"read_total", "read_queue_wait", "read_queue_timeout",
                   "read_timeout_drain", "inline_alloc_lock_wait"});
    static inline const auto kDriverLabels = PhaseLabels(
        std::array{"query", "get", "put"},
        std::array{"slot_wait", "fifo_wait", "sdk_call", "slot_reuse_wait"});

    void ObserveRead(ReadPurpose op, ReadPhase phase,
                     ColdClock::duration elapsed) noexcept {
        Observe(
            read_phases,
            kReadLabels[static_cast<size_t>(op)][static_cast<size_t>(phase)],
            elapsed);
    }

    void ObserveDriverLatency(DriverOp op, DriverPhase phase,
                              ColdClock::duration elapsed) noexcept override {
        Observe(
            driver_phases,
            kDriverLabels[static_cast<size_t>(op)][static_cast<size_t>(phase)],
            elapsed);
    }

    static void Observe(ylt::metric::dynamic_histogram_2d& histogram,
                        const std::array<std::string, 2>& labels,
                        ColdClock::duration elapsed) noexcept {
        try {
            histogram.observe(labels,
                              std::chrono::duration<double>(elapsed).count());
        } catch (...) {
            LOG_EVERY_N(WARNING, 100)
                << "Failed to record a KVCS latency sample";
        }
    }

    void Drop(DropReason reason, size_t count = 1) {
        drops[static_cast<size_t>(reason)] += count;
    }

    std::string Text(size_t read_buffer_bytes) {
        std::ostringstream out;
        const auto emit = [&](std::string_view name, uint64_t value) {
            out << "p2p_kvcs_cold_" << name << ' ' << value << '\n';
        };
        emit("write_offered_total", offered);
        emit("write_written_total", written);
        emit("write_errors_total", write_errors);
        emit("write_timeouts_total", write_timeouts);
        constexpr std::array reasons{"inline",  "stage_full",  "invalid",
                                     "stale",   "stage_error", "write_full",
                                     "expired", "unavailable"};
        static_assert(reasons.size() ==
                      static_cast<size_t>(DropReason::kCount));
        for (size_t i = 0; i < reasons.size(); ++i) {
            emit(std::string("write_dropped_total{reason=\"") + reasons[i] +
                     "\"}",
                 drops[i]);
        }
        emit("stage_queue", stage_queue);
        emit("stage_inflight", stage_inflight);
        emit("write_queue", write_queue);
        emit("write_inflight", write_inflight);
        emit("read_queue", read_queue);
        emit("read_inflight", read_inflight);
        emit("read_buffer_bytes", read_buffer_bytes);
        emit("write_buffer_bytes", write_buffer_bytes);
        const auto read = [&](const char* op, const ReadMetrics& stats) {
            const auto label = std::string("{op=\"") + op + "\"}";
            emit("read_hits_total" + label, stats.hits);
            emit("read_misses_total" + label, stats.misses);
            emit("read_errors_total" + label, stats.errors);
        };
        read("get", data_read);
        read("lookup", lookup);
        emit("read_timeouts_total", read_timeouts);
        emit("read_joined_total", read_joined);
        const auto queue_rejected = read_queue_rejected.load();
        const auto buffer_rejected = read_buffer_rejected.load();
        const auto key_limit_rejected = read_key_limit_rejected.load();
        const auto active_timeout_rejected =
            read_active_timeout_rejected.load();
        emit("read_rejected_total", queue_rejected + buffer_rejected +
                                        key_limit_rejected +
                                        active_timeout_rejected);
        emit("read_rejected_by_reason_total{reason=\"active_read_timeout\"}",
             active_timeout_rejected);
        emit("read_rejected_by_reason_total{reason=\"queue_full\"}",
             queue_rejected);
        emit("read_rejected_by_reason_total{reason=\"buffer_full\"}",
             buffer_rejected);
        emit("read_rejected_by_reason_total{reason=\"key_limit\"}",
             key_limit_rejected);
        emit("degraded_total", degraded);
        emit("circuit_opened_total", circuit_opened);
        const auto io = [&](const char* op, const IoMetrics& stats) {
            const auto label = std::string("{op=\"") + op + "\"}";
            emit("io_calls_total" + label, stats.calls);
            emit("io_items_total" + label, stats.items);
            emit("io_bytes_total" + label, stats.bytes);
            emit("io_latency_us_total" + label, stats.latency_us);
            emit("io_errors_total" + label, stats.errors);
            emit("io_timeouts_total" + label, stats.timeouts);
        };
        io("get", get);
        io("put", put);
        io("query", query);
        auto text = out.str();
        read_copy_memcpy.serialize(text);
        read_phases.serialize(text);
        driver_phases.serialize(text);
        return text;
    }
};

struct ReadLatencySample {
    ColdMetrics* metrics;
    ReadPurpose purpose;
    Deadline start;

    ~ReadLatencySample() {
        if (metrics) {
            metrics->ObserveRead(purpose, ReadPhase::kTotal,
                                 ColdClock::now() - start);
        }
    }
};

bool BackendError(ErrorCode status) {
    return status != ErrorCode::OK && status != kMiss &&
           status != kUnavailable && status != ErrorCode::INVALID_KEY &&
           status != ErrorCode::BUFFER_OVERFLOW &&
           status != ErrorCode::SHUTTING_DOWN;
}

struct ReadStorage {
    struct Charge {
        // Returned and SDK-owned buffers can outlive their runtime.
        std::shared_ptr<std::atomic<size_t>> used;
        size_t size;
        Charge(std::shared_ptr<std::atomic<size_t>> used, size_t size)
            : used(std::move(used)), size(size) {
            *this->used += size;
        }
        ~Charge() { *used -= size; }
    } charge;
    Bytes bytes;

    ReadStorage(const std::shared_ptr<std::atomic<size_t>>& used, size_t size)
        : charge(used, size), bytes(size) {}
};

struct ColdItem {
    SizeResult size = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    ReadBuffer bytes;
};

struct ReadReply {
    std::vector<ColdItem> items;
    ErrorCode error = ErrorCode::OK;
};

enum class IoOp { kQuery, kGet, kPut, kCount };
enum class IoOutcome { kNone, kHealthy, kFailed };

constexpr size_t IoIndex(IoOp op) { return static_cast<size_t>(op); }

struct IoAttempt {
    size_t epoch;
    bool trial;
    IoOutcome outcome = IoOutcome::kNone;
};

// Guarded by ColdRuntime::mutex_. Fold calls of the same type in one job so
// e.g. a successful root Query cannot mask a failing part Query.
struct JobIo {
    std::array<std::optional<IoAttempt>, IoIndex(IoOp::kCount)> attempts;
    std::optional<IoOp> active;
};

struct ReadJob {
    std::vector<std::string> roots;
    Deadline deadline;
    Deadline enqueued_at;
    ReadPurpose purpose;
    std::promise<ReadReply> reply;
    const std::shared_future<ReadReply> future = reply.get_future().share();
    bool joinable = true;
    // Protected by the runtime lock.
    size_t subscribers = 1;
    bool timed_out = false;
    JobIo io;
};

struct WriteJob {
    std::string root;
    Bytes bytes;
    Deadline expires;
};

struct StageJob {
    BlockToken token;
    Deadline expires;
};

struct RuntimeSlot {
    ~RuntimeSlot() {
        if (held) --count;
    }

    static std::shared_ptr<RuntimeSlot> Acquire() {
        auto slot = std::make_shared<RuntimeSlot>();
        auto current = count.load();
        while (current < kMaxRuntimes) {
            if (count.compare_exchange_weak(current, current + 1)) {
                slot->held = true;
                return slot;
            }
        }
        return {};
    }

    bool held = false;
    static inline std::atomic<size_t> count{0};
};

// Workers own this runtime, not a peer, DataManager or caller buffer. A stuck
// SDK call cannot be forced to stop. Keep its slot through driver destruction
// so both repeated toggles and peer recreation have bounded retention.
class ColdRuntime {
   public:
    ColdRuntime(std::shared_ptr<RuntimeSlot> slot,
                std::unique_ptr<P2PKvcsDriver> driver,
                std::shared_ptr<ColdMetrics> metrics,
                std::shared_ptr<std::atomic<size_t>> read_buffer_bytes,
                PeerConfig settings)
        : config(std::move(settings)),
          slot_(std::move(slot)),
          driver_(std::move(driver)),
          metrics_(std::move(metrics)),
          read_buffer_bytes_(std::move(read_buffer_bytes)) {}

    static void Start(const std::shared_ptr<ColdRuntime>& runtime) {
        std::lock_guard lock(runtime->mutex_);
        const auto launch = [&](auto loop) {
            std::thread worker([runtime, loop] {
                (runtime.get()->*loop)();
                runtime->WorkerDone();
            });
            ++runtime->workers_;
            worker.detach();
        };
        launch(&ColdRuntime::ReadLoop);
        launch(&ColdRuntime::WriteLoop);
        launch(&ColdRuntime::WatchWrites);
    }

    void Close() {
        std::deque<std::shared_ptr<ReadJob>> reads;
        std::shared_ptr<ReadJob> active;
        std::deque<WriteJob> writes;
        {
            std::lock_guard lock(mutex_);
            closed_ = true;
            if (driver_) driver_->StopAdmission();
            reads.swap(reads_);
            active = std::move(active_read_);
            writes.swap(writes_);
            if (metrics_) {
                metrics_->read_queue -= reads.size();
                metrics_->write_queue -= writes.size();
                metrics_->Drop(DropReason::kUnavailable, writes.size());
            }
            write_items_ -= writes.size();
            for (const auto& job : writes) write_bytes_ -= job.bytes.size();
            if (metrics_) metrics_->write_buffer_bytes = write_bytes_;
        }
        cv_.notify_all();
        if (active) active->reply.set_value({{}, ErrorCode::SHUTTING_DOWN});
        for (auto& job : reads) {
            job->reply.set_value({{}, ErrorCode::SHUTTING_DOWN});
        }
    }

    ErrorCode EnqueueRead(std::shared_ptr<ReadJob>& job) {
        std::lock_guard lock(mutex_);
        if (closed_) return ErrorCode::SHUTTING_DOWN;
        if (active_read_ && ColdClock::now() >= active_read_->deadline) {
            if (metrics_) ++metrics_->read_active_timeout_rejected;
            return kUnavailable;
        }
        const auto& query = CircuitFor(IoOp::kQuery);
        if (!query.open && !CircuitFor(IoOp::kGet).open && job->joinable) {
            const auto matches = [&](const std::shared_ptr<ReadJob>& pending) {
                return pending && pending->deadline <= job->deadline &&
                       pending->subscribers < kReadSubscribers &&
                       pending->purpose == job->purpose &&
                       pending->roots == job->roots &&
                       ColdClock::now() < pending->deadline;
            };
            std::shared_ptr<ReadJob> shared;
            if (matches(active_read_)) {
                shared = active_read_;
            } else if (auto it =
                           std::find_if(reads_.begin(), reads_.end(), matches);
                       it != reads_.end()) {
                shared = *it;
            }
            if (shared) {
                job = std::move(shared);
                ++job->subscribers;
                if (metrics_) ++metrics_->read_joined;
                return ErrorCode::OK;
            }
        }
        if (query.open &&
            (!query.CanStart() || active_read_ || !reads_.empty())) {
            if (metrics_) ++metrics_->degraded;
            return kUnavailable;
        }
        if (reads_.size() >= kReadJobs) {
            if (metrics_) ++metrics_->read_queue_rejected;
            return kUnavailable;
        }
        reads_.push_back(job);
        if (metrics_) {
            job->enqueued_at = ColdClock::now();
            ++metrics_->read_queue;
        }
        cv_.notify_all();
        return ErrorCode::OK;
    }

    void ReadTimedOut(ReadJob& job) {
        std::unique_lock lock(mutex_);
        RecordReadTimeout(job);
        auto it = std::find_if(
            reads_.begin(), reads_.end(),
            [&](const auto& pending) { return pending.get() == &job; });
        if (it != reads_.end()) {
            reads_.erase(it);
            if (metrics_) {
                const auto queued = ColdClock::now() - job.enqueued_at;
                --metrics_->read_queue;
                lock.unlock();
                metrics_->ObserveRead(job.purpose, ReadPhase::kQueueTimeout,
                                      queued);
            }
        } else if (active_read_.get() == &job) {
            FinishJobIo(job.io);
        }
    }

    bool ReserveWrite(size_t size) {
        std::lock_guard lock(mutex_);
        if (!CanQueueWrite()) {
            DropUnavailable();
            return false;
        }
        if (write_items_ == kWriteItems ||
            size > kBufferBudgetBytes - write_bytes_) {
            if (metrics_) metrics_->Drop(DropReason::kWriteFull);
            return false;
        }
        ++write_items_;
        write_bytes_ += size;
        if (metrics_) metrics_->write_buffer_bytes = write_bytes_;
        return true;
    }

    bool EnqueueWrite(WriteJob job) {
        std::lock_guard lock(mutex_);
        if (!CanQueueWrite()) {
            DropUnavailable();
            return false;
        }
        if (ColdClock::now() >= job.expires) {
            if (metrics_) metrics_->Drop(DropReason::kExpired);
            return false;
        }
        writes_.push_back(std::move(job));
        if (metrics_) ++metrics_->write_queue;
        cv_.notify_all();
        return true;
    }

    void ReleaseWrite(size_t size) {
        std::lock_guard lock(mutex_);
        --write_items_;
        write_bytes_ -= size;
        if (metrics_) metrics_->write_buffer_bytes = write_bytes_;
    }

    const PeerConfig config;

   private:
    void WorkerDone() {
        std::unique_ptr<P2PKvcsDriver> driver;
        {
            std::lock_guard lock(mutex_);
            if (--workers_ == 0) driver = std::move(driver_);
        }
        // Even SDK client destruction belongs to the background runtime.
    }

    struct Circuit {
        bool open = false;
        bool trial = false;
        unsigned failures = 0;
        size_t epoch = 0;
        Deadline retry_at{};

        bool CanStart() const {
            return !open || (!trial && ColdClock::now() >= retry_at);
        }
    };

    const Circuit& CircuitFor(IoOp op) const { return circuits_[IoIndex(op)]; }

    bool CanQueueWrite() const {
        const auto& put = CircuitFor(IoOp::kPut);
        return !closed_ &&
               (!active_write_ || ColdClock::now() < active_write_->deadline) &&
               (!put.open ||
                (put.CanStart() && !active_write_ && writes_.empty()));
    }

    void DropUnavailable() {
        if (!metrics_) return;
        metrics_->Drop(DropReason::kUnavailable);
        if (CircuitFor(IoOp::kPut).open) ++metrics_->degraded;
    }

    // Check without claiming a half-open trial; allocation may skip the call.
    ErrorCode CheckIo(IoOp op, Deadline deadline, const JobIo& io) const {
        if (closed_) return ErrorCode::SHUTTING_DOWN;
        if (ColdClock::now() >= deadline) return ErrorCode::OPERATION_TIMEOUT;
        const auto& attempt = io.attempts[IoIndex(op)];
        const auto& circuit = CircuitFor(op);
        const bool allowed =
            attempt ? attempt->epoch == circuit.epoch : circuit.CanStart();
        return allowed ? ErrorCode::OK : kUnavailable;
    }

    ErrorCode AdmitIo(IoOp op, Deadline deadline, JobIo& io) {
        std::lock_guard lock(mutex_);
        const auto status = CheckIo(op, deadline, io);
        if (status != ErrorCode::OK) return status;
        auto& attempt = io.attempts[IoIndex(op)];
        if (!attempt) {
            auto& circuit = circuits_[IoIndex(op)];
            attempt.emplace(IoAttempt{circuit.epoch, circuit.open});
            circuit.trial = circuit.open;
        }
        io.active = op;
        return ErrorCode::OK;
    }

    void FinishIo(JobIo& io, IoOutcome outcome) {
        std::lock_guard lock(mutex_);
        if (!io.active) return;  // The watchdog or caller already timed it out.
        auto& attempt = *io.attempts[IoIndex(*io.active)];
        attempt.outcome = std::max(attempt.outcome, outcome);
        io.active.reset();
    }

    // A deadline only faults the operation still in the driver. Completed
    // operations retain their own outcomes, and unstarted ones have no vote.
    void FinishJobIo(JobIo& io) {
        if (io.active) {
            io.attempts[IoIndex(*io.active)]->outcome = IoOutcome::kFailed;
            io.active.reset();
        }
        for (size_t i = 0; i < circuits_.size(); ++i) {
            auto attempt = std::exchange(io.attempts[i], std::nullopt);
            auto& circuit = circuits_[i];
            if (!attempt || closed_ || attempt->epoch != circuit.epoch)
                continue;
            if (attempt->trial) circuit.trial = false;
            if (attempt->outcome == IoOutcome::kNone) continue;
            if (attempt->outcome == IoOutcome::kHealthy) {
                circuit.failures = 0;
                if (attempt->trial) {
                    circuit.open = false;
                    ++circuit.epoch;
                }
            } else if (attempt->trial ||
                       ++circuit.failures >= kCircuitFailures) {
                circuit.open = true;
                circuit.retry_at = ColdClock::now() + kCircuitCooldown;
                ++circuit.epoch;
                if (metrics_) ++metrics_->circuit_opened;
            }
        }
    }

    void RecordReadTimeout(ReadJob& job) {
        if (job.timed_out) return;
        job.timed_out = true;
        if (metrics_) ++metrics_->read_timeouts;
    }

    template <typename Call, typename Measure>
    std::vector<ErrorCode> CallIo(IoOp op, size_t count, Deadline deadline,
                                  JobIo& io, IoMetrics* stats, Call call,
                                  Measure measure,
                                  bool duplicate_probe = false) {
        if (count == 0) return {};
        constexpr auto failure = ErrorCode::RPC_FAIL;
        const bool put = op == IoOp::kPut;
        const auto admission = AdmitIo(op, deadline, io);
        if (admission != ErrorCode::OK) {
            if (metrics_ && admission == kUnavailable) ++metrics_->degraded;
            return std::vector<ErrorCode>(count, put ? failure : admission);
        }
        const auto start = stats ? ColdClock::now() : Deadline{};
        if (stats) {
            ++stats->calls;
            stats->items += count;
        }
        std::vector<ErrorCode> results;
        try {
            results = call();
        } catch (...) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS driver call threw";
        }
        const auto finished_at = ColdClock::now();
        if (stats) {
            stats->latency_us +=
                std::chrono::duration_cast<std::chrono::microseconds>(
                    finished_at - start)
                    .count();
        }
        if (results.size() != count) {
            FinishIo(io, IoOutcome::kFailed);
            if (stats) stats->errors += count;
            return std::vector<ErrorCode>(count, failure);
        }
        auto outcome =
            finished_at >= deadline ? IoOutcome::kFailed : IoOutcome::kNone;
        for (size_t i = 0; i < count; ++i) {
            const auto status = results[i];
            const bool failed =
                BackendError(status) &&
                !(put && status == ErrorCode::OBJECT_ALREADY_EXISTS);
            if (failed &&
                (!duplicate_probe || status != ErrorCode::INVALID_WRITE)) {
                outcome = IoOutcome::kFailed;
            }
            if (stats) {
                stats->bytes += measure(status, i);
                if (failed) ++stats->errors;
                if (status == ErrorCode::OPERATION_TIMEOUT ||
                    (put && status == ErrorCode::TRANSFER_FAIL)) {
                    ++stats->timeouts;
                }
            }
            // Existing objects and duplicate verification do not prove
            // recovery. A normal GET/Query miss is a definitive response.
            if (outcome == IoOutcome::kNone && !duplicate_probe &&
                (results[i] == ErrorCode::OK ||
                 (!put && results[i] == kMiss))) {
                outcome = IoOutcome::kHealthy;
            }
        }
        FinishIo(io, outcome);
        return results;
    }

    std::vector<ErrorCode> Query(const std::vector<std::string>& keys,
                                 ReadJob& job) {
        return CallIo(
            IoOp::kQuery, keys.size(), job.deadline, job.io,
            metrics_ ? &metrics_->query : nullptr,
            [&] { return driver_->Query(keys, job.deadline); },
            [](ErrorCode, size_t) { return 0; });
    }

    std::vector<ErrorCode> ReadValues(const std::vector<std::string>& keys,
                                      Deadline deadline, JobIo& job_io,
                                      const P2PKvcsDriver::ValueSink& sink,
                                      bool duplicate_probe = false) {
        std::vector<size_t> lengths(metrics_ ? keys.size() : 0);
        return CallIo(
            IoOp::kGet, keys.size(), deadline, job_io,
            metrics_ ? &metrics_->get : nullptr,
            [&] {
                if (!metrics_) return driver_->ReadValues(keys, deadline, sink);
                return driver_->ReadValues(keys, deadline,
                                           [&](size_t i, auto data) {
                                               lengths[i] = data.size();
                                               return sink(i, data);
                                           });
            },
            [&](ErrorCode, size_t i) { return lengths[i]; }, duplicate_probe);
    }

    std::vector<ErrorCode> DataIo(IoOp op, const std::vector<P2PKvcsIo>& io,
                                  Deadline deadline, JobIo& job_io,
                                  bool duplicate_probe = false) {
        const bool put = op == IoOp::kPut;
        return CallIo(
            op, io.size(), deadline, job_io,
            metrics_ ? (put ? &metrics_->put : &metrics_->get) : nullptr,
            [&] {
                return put ? driver_->Put(io, deadline)
                           : driver_->Get(io, deadline);
            },
            [&](ErrorCode status, size_t i) {
                return status == ErrorCode::OK ? io[i].object_size : 0;
            },
            duplicate_probe);
    }

    ReadReply Resolve(ReadJob& job) {
        ReadReply reply{std::vector<ColdItem>(job.roots.size())};
        std::vector<std::string> physical;
        std::vector<size_t> indices;
        for (size_t i = 0; i < job.roots.size(); ++i) {
            if (job.roots[i].empty()) {
                reply.items[i].size =
                    tl::make_unexpected(ErrorCode::INVALID_KEY);
                continue;
            }
            indices.push_back(i);
            physical.push_back(job.roots[i]);
            physical.push_back(job.roots[i] + ".meta");
        }
        const auto presence = Query(physical, job);
        std::vector<Manifest> manifests(indices.size());
        std::vector<P2PKvcsIo> meta_io;
        std::vector<size_t> meta_indices;
        const auto invalid = tl::make_unexpected(ErrorCode::INVALID_READ);
        for (size_t j = 0; j < indices.size(); ++j) {
            const auto i = indices[j];
            auto& size = reply.items[i].size;
            const auto root = presence[2 * j];
            const auto meta = presence[2 * j + 1];
            if (root != ErrorCode::OK && root != kMiss) {
                size = tl::make_unexpected(root);
            } else if (meta != ErrorCode::OK && meta != kMiss) {
                size = tl::make_unexpected(meta);
            } else if (root == ErrorCode::OK) {
                // A root hit proves presence but does not provide a length.
                size = meta == kMiss ? SizeResult(std::nullopt)
                                     : SizeResult(invalid);
            } else if (meta == kMiss) {
                size = tl::make_unexpected(kMiss);
            } else {
                auto& bytes = manifests[meta_io.size()];
                meta_io.push_back(
                    MakeIo(physical[2 * j + 1], bytes.data(), bytes.size()));
                meta_indices.push_back(i);
            }
        }
        const auto status = DataIo(IoOp::kGet, meta_io, job.deadline, job.io);
        for (size_t j = 0; j < status.size(); ++j) {
            auto& size = reply.items[meta_indices[j]].size;
            if (status[j] != ErrorCode::OK) {
                size = tl::make_unexpected(status[j]);
                continue;
            }
            const auto length = DecodeLength(manifests[j]);
            size = length > kChunkBytes && length <= kMaxObjectBytes
                       ? SizeResult(std::optional<uint64_t>(length))
                       : SizeResult(invalid);
        }
        if (job.purpose == ReadPurpose::kGet) {
            GetObjects(job, reply.items);
        } else {
            CheckParts(job, reply.items);
        }
        return reply;
    }

    void CheckParts(ReadJob& job, std::vector<ColdItem>& items) {
        std::vector<std::string> keys;
        std::vector<size_t> owners;
        for (size_t i = 0; i < items.size(); ++i) {
            if (!items[i].size || !*items[i].size) continue;
            ForParts(job.roots[i], **items[i].size,
                     [&](std::string key, size_t, size_t) {
                         keys.push_back(std::move(key));
                         owners.push_back(i);
                     });
        }
        const auto results = Query(keys, job);
        for (size_t j = 0; j < results.size(); ++j) {
            auto& size = items[owners[j]].size;
            if (results[j] != ErrorCode::OK &&
                (size || size.error() == kMiss)) {
                size = tl::make_unexpected(results[j]);
            }
        }
    }

    std::shared_ptr<Bytes> AllocateRead(size_t size) {
        if (size > kBufferBudgetBytes - read_buffer_bytes_->load()) {
            if (metrics_) ++metrics_->read_buffer_rejected;
            return {};
        }
        try {
            auto storage =
                std::make_shared<ReadStorage>(read_buffer_bytes_, size);
            return std::shared_ptr<Bytes>(storage, &storage->bytes);
        } catch (const std::bad_alloc&) {
            return {};
        }
    }

    void GetObjects(ReadJob& job, std::vector<ColdItem>& items) {
        if (std::none_of(items.begin(), items.end(), [](const ColdItem& item) {
                return item.size.has_value();
            })) {
            return;
        }
        ErrorCode admission;
        {
            std::lock_guard lock(mutex_);
            admission = CheckIo(IoOp::kGet, job.deadline, job.io);
        }
        if (admission != ErrorCode::OK) {
            if (metrics_ && admission == kUnavailable) ++metrics_->degraded;
            for (auto& item : items) {
                if (item.size) item.size = tl::make_unexpected(admission);
            }
            return;
        }
        std::vector<P2PKvcsIo> io;
        std::vector<std::shared_ptr<Bytes>> buffers(items.size());
        std::vector<size_t> owners, inline_owners;
        std::vector<std::string> inline_keys;
        for (size_t i = 0; i < items.size(); ++i) {
            auto& size = items[i].size;
            if (!size) continue;
            if (!*size) {
                inline_owners.push_back(i);
                inline_keys.push_back(job.roots[i]);
                continue;
            }
            auto& bytes = buffers[i];
            bytes = AllocateRead(**size);
            if (!bytes) {
                size = tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
                continue;
            }
            ForParts(job.roots[i], **size,
                     [&](std::string key, size_t offset, size_t length) {
                         io.push_back(MakeIo(std::move(key),
                                             bytes->data() + offset, length));
                         owners.push_back(i);
                     });
        }
        std::mutex allocation_mutex;
        const auto inlined = ReadValues(
            inline_keys, job.deadline, job.io,
            [&](size_t index, std::span<const std::byte> value) {
                if (value.empty() || value.size() > kChunkBytes)
                    return ErrorCode::INVALID_READ;
                auto& bytes = buffers[inline_owners[index]];
                const auto waiting_since =
                    metrics_ ? ColdClock::now() : Deadline{};
                Deadline acquired_at;
                {
                    // Different SDK batches can deliver their payloads
                    // concurrently.
                    std::lock_guard lock(allocation_mutex);
                    acquired_at = ColdClock::now();
                    if (acquired_at < job.deadline) {
                        bytes = AllocateRead(value.size());
                    }
                }
                if (metrics_) {
                    metrics_->ObserveRead(job.purpose, ReadPhase::kAllocLock,
                                          acquired_at - waiting_since);
                }
                if (acquired_at >= job.deadline)
                    return ErrorCode::OPERATION_TIMEOUT;
                if (!bytes) return ErrorCode::BUFFER_OVERFLOW;
                std::copy(value.begin(), value.end(), bytes->begin());
                return ErrorCode::OK;
            });
        for (size_t j = 0; j < inlined.size(); ++j) {
            const auto i = inline_owners[j];
            if (inlined[j] == ErrorCode::OK && buffers[i]) {
                items[i].size = std::optional<uint64_t>(buffers[i]->size());
            } else {
                items[i].size = tl::make_unexpected(inlined[j] == ErrorCode::OK
                                                        ? ErrorCode::RPC_FAIL
                                                        : inlined[j]);
            }
        }
        const auto results = DataIo(IoOp::kGet, io, job.deadline, job.io);
        for (size_t j = 0; j < results.size(); ++j) {
            auto& size = items[owners[j]].size;
            // A transport error takes priority over a definitive miss from
            // a different part. Never publish a partly filled buffer.
            if (results[j] != ErrorCode::OK &&
                (size || size.error() == kMiss)) {
                size = tl::make_unexpected(results[j]);
            }
        }
        for (size_t i = 0; i < items.size(); ++i) {
            if (items[i].size) items[i].bytes = std::move(buffers[i]);
        }
    }

    void ReadLoop() {
        for (;;) {
            std::shared_ptr<ReadJob> job;
            Deadline dequeued_at{};
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, [&] { return closed_ || !reads_.empty(); });
                if (closed_) return;
                job = std::move(reads_.front());
                reads_.pop_front();
                active_read_ = job;
                if (metrics_) {
                    dequeued_at = ColdClock::now();
                    --metrics_->read_queue;
                    ++metrics_->read_inflight;
                }
            }
            if (metrics_) {
                metrics_->ObserveRead(job->purpose,
                                      dequeued_at < job->deadline
                                          ? ReadPhase::kQueueWait
                                          : ReadPhase::kQueueTimeout,
                                      dequeued_at - job->enqueued_at);
            }
            ReadReply reply;
            const bool executing = ColdClock::now() < job->deadline;
            if (executing) {
                try {
                    reply = Resolve(*job);
                } catch (...) {
                    reply.error = ErrorCode::INTERNAL_ERROR;
                }
            } else {
                reply.error = kUnavailable;
            }
            ColdClock::duration drain{};
            {
                std::lock_guard lock(mutex_);
                const bool timeout = ColdClock::now() >= job->deadline;
                if (timeout) RecordReadTimeout(*job);
                FinishJobIo(job->io);
                // Close can claim the reply without reclaiming the SDK buffers.
                if (active_read_) {
                    active_read_.reset();
                    if (timeout) reply.error = ErrorCode::OPERATION_TIMEOUT;
                    if (reply.error == ErrorCode::OK) {
                        job->reply.set_value(std::move(reply));
                    } else {
                        job->reply.set_value({{}, reply.error});
                    }
                }
                if (metrics_) {
                    --metrics_->read_inflight;
                    if (executing && timeout) {
                        drain = ColdClock::now() - job->deadline;
                    }
                }
            }
            if (metrics_ && drain != ColdClock::duration::zero()) {
                metrics_->ObserveRead(job->purpose, ReadPhase::kDrain, drain);
            }
        }
    }

    void Put(std::span<WriteJob> jobs, std::span<ErrorCode> results,
             Deadline deadline, JobIo& io) {
        std::vector<P2PKvcsIo> parts;
        std::vector<size_t> owners;
        for (size_t i = 0; i < jobs.size(); ++i) {
            auto& job = jobs[i];
            ForParts(job.root, job.bytes.size(),
                     [&](std::string key, size_t offset, size_t size) {
                         parts.push_back(MakeIo(
                             std::move(key), job.bytes.data() + offset, size));
                         owners.push_back(i);
                     });
        }
        const auto set_error = [&](size_t i, ErrorCode status) {
            if (status == ErrorCode::TRANSFER_FAIL ||
                results[i] == ErrorCode::OK) {
                results[i] = status;
            }
        };
        const auto statuses = DataIo(IoOp::kPut, parts, deadline, io);
        std::vector<std::string> duplicates;
        std::vector<size_t> duplicate_parts;
        for (size_t i = 0; i < statuses.size(); ++i) {
            if (statuses[i] == ErrorCode::OBJECT_ALREADY_EXISTS) {
                duplicates.push_back(parts[i].root_key);
                duplicate_parts.push_back(i);
            } else if (statuses[i] != ErrorCode::OK) {
                set_error(owners[i], statuses[i]);
            }
        }
        const auto duplicate_status = ReadValues(
            duplicates, deadline, io,
            [&](size_t i, auto value) {
                return value.size() == parts[duplicate_parts[i]].object_size
                           ? ErrorCode::OK
                           : ErrorCode::INVALID_WRITE;
            },
            /*duplicate_probe=*/true);
        for (size_t i = 0; i < duplicate_status.size(); ++i) {
            if (duplicate_status[i] != ErrorCode::OK) {
                set_error(owners[duplicate_parts[i]], duplicate_status[i]);
            }
        }

        std::vector<P2PKvcsIo> publish, verify;
        std::vector<size_t> publishing, verifying;
        std::array<Manifest, kWriteBatchItems> manifests{}, existing{};
        for (size_t i = 0; i < jobs.size(); ++i) {
            if (results[i] != ErrorCode::OK ||
                jobs[i].bytes.size() <= kChunkBytes)
                continue;
            manifests[i] = EncodeLength(jobs[i].bytes.size());
            publish.push_back(MakeIo(jobs[i].root + ".meta",
                                     manifests[i].data(), manifests[i].size()));
            publishing.push_back(i);
        }
        const auto published = DataIo(IoOp::kPut, publish, deadline, io);
        for (size_t j = 0; j < published.size(); ++j) {
            const auto i = publishing[j];
            if (published[j] == ErrorCode::OBJECT_ALREADY_EXISTS) {
                verify.push_back(MakeIo(publish[j].root_key, existing[i].data(),
                                        existing[i].size()));
                verifying.push_back(i);
            } else {
                results[i] = published[j];
            }
        }
        const auto verified = DataIo(IoOp::kGet, verify, deadline, io,
                                     /*duplicate_probe=*/true);
        for (size_t j = 0; j < verified.size(); ++j) {
            const auto i = verifying[j];
            results[i] = verified[j];
            if (results[i] == ErrorCode::OK && existing[i] != manifests[i]) {
                results[i] = ErrorCode::INVALID_WRITE;
            }
        }
    }

    struct ActiveWrite {
        Deadline deadline;
        size_t count;
        JobIo io;
        bool reported = false;
    };

    void ReportWriteTimeout(ActiveWrite& write) {
        if (write.reported) return;
        write.reported = true;
        if (metrics_) {
            metrics_->write_timeouts += write.count;
            metrics_->write_errors += write.count;
        }
        FinishJobIo(write.io);
    }

    void WatchWrites() {
        std::unique_lock lock(mutex_);
        while (!closed_) {
            if (!active_write_ || active_write_->reported) {
                cv_.wait(lock);
            } else if (ColdClock::now() >= active_write_->deadline) {
                ReportWriteTimeout(*active_write_);
            } else {
                const auto deadline = active_write_->deadline;
                cv_.wait_until(lock, deadline);
            }
        }
    }

    void WriteLoop() {
        for (;;) {
            std::array<WriteJob, kWriteBatchItems> jobs;
            size_t count = 0;
            size_t bytes = 0;
            Deadline deadline;
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, [&] { return closed_ || !writes_.empty(); });
                if (closed_) return;
                const auto& put = CircuitFor(IoOp::kPut);
                while (!writes_.empty() && count < jobs.size()) {
                    auto& job = writes_.front();
                    const auto size = job.bytes.size();
                    if (size > kMaxObjectBytes - bytes) break;
                    const bool expired = ColdClock::now() >= job.expires;
                    if (expired || !put.CanStart()) {
                        if (expired) {
                            if (metrics_) metrics_->Drop(DropReason::kExpired);
                        } else {
                            DropUnavailable();
                        }
                        --write_items_;
                        write_bytes_ -= size;
                    } else {
                        jobs[count++] = std::move(job);
                        bytes += size;
                    }
                    writes_.pop_front();
                    if (metrics_) --metrics_->write_queue;
                    if (put.open && count != 0) break;
                }
                if (metrics_) metrics_->write_buffer_bytes = write_bytes_;
                if (count == 0) continue;
                deadline = ColdClock::now() + config.write_timeout;
                active_write_.emplace(ActiveWrite{deadline, count, {}});
                if (metrics_) metrics_->write_inflight += count;
                cv_.notify_all();
            }
            std::array<ErrorCode, kWriteBatchItems> statuses;
            statuses.fill(ErrorCode::OK);
            try {
                Put(std::span(jobs).first(count),
                    std::span(statuses).first(count), deadline,
                    active_write_->io);
            } catch (...) {
                statuses.fill(ErrorCode::INTERNAL_ERROR);
                LOG_EVERY_N(WARNING, 100) << "P2P KVCS cold write failed";
            }
            for (size_t i = 0; i < count; ++i) jobs[i] = {};
            std::lock_guard lock(mutex_);
            auto& write = *active_write_;
            if (ColdClock::now() >= write.deadline) {
                ReportWriteTimeout(write);
            } else {
                FinishJobIo(write.io);
                if (metrics_) {
                    for (const auto status : std::span(statuses).first(count)) {
                        if (status == ErrorCode::TRANSFER_FAIL)
                            ++metrics_->write_timeouts;
                        if (status != ErrorCode::OK) {
                            ++metrics_->write_errors;
                        } else {
                            ++metrics_->written;
                        }
                    }
                }
            }
            active_write_.reset();
            write_items_ -= count;
            write_bytes_ -= bytes;
            if (metrics_) metrics_->write_inflight -= count;
            if (metrics_) metrics_->write_buffer_bytes = write_bytes_;
            cv_.notify_all();
        }
    }

    const std::shared_ptr<RuntimeSlot> slot_;
    std::unique_ptr<P2PKvcsDriver> driver_;
    const std::shared_ptr<ColdMetrics> metrics_;
    const std::shared_ptr<std::atomic<size_t>> read_buffer_bytes_;
    // Guards queues, worker ownership, byte reservations, and circuit state.
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::shared_ptr<ReadJob>> reads_;
    std::shared_ptr<ReadJob> active_read_;
    std::deque<WriteJob> writes_;
    bool closed_ = false;
    unsigned workers_ = 0;
    size_t write_items_ = 0, write_bytes_ = 0;
    std::optional<ActiveWrite> active_write_;
    std::array<Circuit, IoIndex(IoOp::kCount)> circuits_;
};

}  // namespace

struct P2PKvcsPeer::Impl final : EventConsumer {
    Impl(std::function<bool()> online, DriverFactory factory,
         std::chrono::milliseconds write_timeout, bool collect_metrics)
        : online_(std::move(online)),
          driver_factory_(std::move(factory)),
          write_timeout_(write_timeout),
          metrics_(collect_metrics ? std::make_shared<ColdMetrics>()
                                   : nullptr) {}

    Subscription SubscriptionInfo() const override {
        return {"kvcs_cold", Subscription::MaskOf(EventType::kCommit)};
    }

    ConsumeResult Consume(const BlockEvent& event, DeliveryMode mode) override {
        if (event.type != EventType::kCommit ||
            event.commit_source != CommitSource::kUserWrite || !IsEnabled()) {
            return ConsumeResult::kIgnored;
        }
        if (metrics_) ++metrics_->offered;
        if (mode == DeliveryMode::kInline) {
            if (metrics_) metrics_->Drop(DropReason::kInline);
            return ConsumeResult::kIgnored;
        }
        if (!event.block_id || !event.registration || !ValidKey(event.key) ||
            event.size_bytes == 0 || event.size_bytes > kMaxObjectBytes) {
            if (metrics_) metrics_->Drop(DropReason::kInvalid);
            return ConsumeResult::kIgnored;
        }
        try {
            std::lock_guard lock(stage_mutex_);
            if (!runtime_ || !manager_) {
                if (metrics_) metrics_->Drop(DropReason::kUnavailable);
                return ConsumeResult::kIgnored;
            }
            if (staging_.size() == kStageItems) {
                if (metrics_) metrics_->Drop(DropReason::kStageFull);
                return ConsumeResult::kIgnored;
            }
            staging_.push_back(
                {{event.key, event.registration->Id(), *event.registration,
                  event.tiler_id, *event.block_id, event.size_bytes},
                 ColdClock::now() + kWriteQueueTtl});
            if (metrics_) ++metrics_->stage_queue;
            stage_cv_.notify_one();
            return ConsumeResult::kApplied;
        } catch (...) {
            if (metrics_) metrics_->Drop(DropReason::kStageError);
            return ConsumeResult::kFailed;
        }
    }

    bool IsEnabled() const { return enabled_.load(); }

    bool Online() const noexcept {
        try {
            return online_ && online_();
        } catch (...) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS online predicate failed";
            return false;
        }
    }

    ErrorCode SetEnabled(bool enabled) {
        std::lock_guard lock(lifecycle_mutex_);
        if (!enabled) {
            Stop();
            return ErrorCode::OK;
        }
        if (IsEnabled()) return ErrorCode::OK;
        if (!previous_.expired()) return kUnavailable;
        std::shared_ptr<ColdRuntime> runtime;
        try {
            auto config = config_ ? config_ : LoadConfig();
            if (!config) return ErrorCode::INVALID_PARAMS;
            config->write_timeout = write_timeout_;
            auto slot = RuntimeSlot::Acquire();
            if (!slot) return kUnavailable;
            auto driver = driver_factory_
                              ? driver_factory_(config->driver)
                              : P2PKvcsDriver::Create(config->driver, metrics_);
            if (!driver) return driver.error();
            if (!*driver) return ErrorCode::INTERNAL_ERROR;
            runtime = std::make_shared<ColdRuntime>(
                slot, std::move(*driver), metrics_, read_buffer_bytes_,
                *config);
            previous_ = slot;
            ColdRuntime::Start(runtime);
            config_ = std::move(config);
            {
                std::lock_guard stage_lock(stage_mutex_);
                staging_worker_ = std::thread([this] { StageLoop(); });
                runtime_ = runtime;
                enabled_.store(true);
            }
            return ErrorCode::OK;
        } catch (...) {
            if (runtime) runtime->Close();
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    void SetDataManager(DataManager* manager) {
        std::lock_guard lock(lifecycle_mutex_);
        // Changing an installed manager is a lifetime boundary for staging.
        if (manager_ && manager_ != manager) Stop();
        std::lock_guard stage_lock(stage_mutex_);
        manager_ = manager;
    }

    void Stop() {
        std::shared_ptr<ColdRuntime> runtime;
        {
            std::lock_guard lock(stage_mutex_);
            enabled_.store(false);
            runtime = std::move(runtime_);
            if (metrics_) {
                metrics_->Drop(DropReason::kUnavailable, staging_.size());
                metrics_->stage_queue -= staging_.size();
            }
            staging_.clear();
        }
        if (runtime) runtime->Close();
        stage_cv_.notify_all();
        if (staging_worker_.joinable()) staging_worker_.join();
    }

    void StageLoop() {
        for (;;) {
            StageJob job;
            std::shared_ptr<ColdRuntime> runtime;
            DataManager* manager;
            {
                std::unique_lock lock(stage_mutex_);
                stage_cv_.wait(lock,
                               [&] { return !runtime_ || !staging_.empty(); });
                if (!runtime_) return;
                runtime = runtime_;
                manager = manager_;
                job = std::move(staging_.front());
                staging_.pop_front();
                if (metrics_) {
                    --metrics_->stage_queue;
                    ++metrics_->stage_inflight;
                }
            }
            const auto size = job.token.size_bytes;
            if (ColdClock::now() >= job.expires) {
                if (metrics_) metrics_->Drop(DropReason::kExpired);
            } else if (!Online()) {
                if (metrics_) metrics_->Drop(DropReason::kUnavailable);
            } else if (runtime->ReserveWrite(size)) {
                bool queued = false;
                try {
                    queued = Stage(*manager, *runtime, job);
                } catch (...) {
                    if (metrics_) metrics_->Drop(DropReason::kStageError);
                }
                if (!queued) runtime->ReleaseWrite(size);
            }
            if (metrics_) --metrics_->stage_inflight;
        }
    }

    bool Stage(DataManager& manager, ColdRuntime& runtime,
               const StageJob& job) {
        auto root = EncodeRoot(runtime.config.key_prefix, job.token.key);
        if (root.empty()) {
            if (metrics_) metrics_->Drop(DropReason::kStageError);
            return false;
        }
        Bytes bytes;
        {
            // TODO: Move source checks and copying into the shared Tier path.
            auto block = manager.MatchCommit(job.token);
            if (!block) {
                if (metrics_) metrics_->Drop(DropReason::kStale);
                return false;
            }
            if (!block->DataHandleForCopy()->DirectCpuAccess()) {
                if (metrics_) metrics_->Drop(DropReason::kStageError);
                return false;
            }
            bytes.resize(block->Size());
            if (!block->Read(0, bytes)) {
                if (metrics_) metrics_->Drop(DropReason::kStageError);
                return false;
            }
        }
        return runtime.EnqueueWrite(
            {std::move(root), std::move(bytes), job.expires});
    }

    template <typename Value, typename Select>
    std::vector<tl::expected<Value, ErrorCode>> Read(
        const std::vector<std::string>& keys, ReadPurpose purpose,
        Select select) {
        using Result = tl::expected<Value, ErrorCode>;
        if (keys.empty()) return {};
        const auto start = ColdClock::now();
        const ReadLatencySample latency{metrics_.get(), purpose, start};
        auto* stats = metrics_
                          ? (purpose == ReadPurpose::kGet ? &metrics_->data_read
                                                          : &metrics_->lookup)
                          : nullptr;
        const char* op = purpose == ReadPurpose::kGet    ? "GET"
                         : purpose == ReadPurpose::kSize ? "GetSize"
                                                         : "Exists";
        const auto log_failure = [&](ErrorCode status) {
            LOG_EVERY_N(WARNING, 100)
                << "P2P KVCS Peer " << op << " failed, error=" << status
                << ", cold_keys=" << keys.size();
        };
        const auto all = [&](ErrorCode status) {
            log_failure(status);
            if (stats && BackendError(status)) stats->errors += keys.size();
            return std::vector<Result>(keys.size(),
                                       tl::make_unexpected(status));
        };
        if (keys.size() > kReadKeys) {
            if (metrics_) ++metrics_->read_key_limit_rejected;
            return all(kUnavailable);
        }
        std::shared_ptr<ColdRuntime> runtime;
        {
            std::lock_guard lock(stage_mutex_);
            runtime = runtime_;
        }
        if (!runtime || !Online()) return all(kUnavailable);
        try {
            auto job = std::make_shared<ReadJob>();
            job->deadline = start + runtime->config.read_timeout;
            job->purpose = purpose;
            job->roots.reserve(keys.size());
            bool has_key = false;
            for (const auto& key : keys) {
                if (ColdClock::now() >= job->deadline) {
                    if (metrics_) ++metrics_->read_timeouts;
                    return all(ErrorCode::OPERATION_TIMEOUT);
                }
                if (!ValidKey(key)) {
                    job->joinable = false;
                    job->roots.emplace_back();
                    continue;
                }
                auto root = EncodeRoot(runtime->config.key_prefix, key);
                if (root.empty()) return all(ErrorCode::INTERNAL_ERROR);
                job->roots.push_back(std::move(root));
                has_key = true;
            }
            if (!has_key) return all(ErrorCode::INVALID_KEY);
            const auto status = runtime->EnqueueRead(job);
            if (status != ErrorCode::OK) return all(status);
            if (job->future.wait_until(job->deadline) !=
                std::future_status::ready) {
                runtime->ReadTimedOut(*job);
                return all(ErrorCode::OPERATION_TIMEOUT);
            }
            const auto& reply = job->future.get();
            if (reply.error != ErrorCode::OK) return all(reply.error);
            std::vector<Result> results;
            results.reserve(keys.size());
            ErrorCode first_error = ErrorCode::OK;
            for (const auto& item : reply.items) {
                if (item.size) {
                    if (stats) ++stats->hits;
                    results.emplace_back(select(item));
                } else {
                    const auto error = item.size.error();
                    if (error == kMiss) {
                        if (stats) ++stats->misses;
                    } else {
                        if (stats && BackendError(error)) ++stats->errors;
                        if (first_error == ErrorCode::OK) first_error = error;
                    }
                    results.emplace_back(tl::make_unexpected(error));
                }
            }
            if (first_error != ErrorCode::OK) log_failure(first_error);
            return results;
        } catch (...) {
            return all(ErrorCode::INTERNAL_ERROR);
        }
    }

    const std::function<bool()> online_;
    const DriverFactory driver_factory_;
    const std::chrono::milliseconds write_timeout_;
    const std::shared_ptr<ColdMetrics> metrics_;
    const std::shared_ptr<std::atomic<size_t>> read_buffer_bytes_ =
        std::make_shared<std::atomic<size_t>>(0);
    // Serializes startup, shutdown, and replacement of the DataManager.
    std::mutex lifecycle_mutex_;
    std::optional<PeerConfig> config_;
    std::weak_ptr<RuntimeSlot> previous_;
    std::thread staging_worker_;
    std::atomic<bool> enabled_{false};
    // Guards admission and the queue. Only the staging worker uses manager_.
    std::mutex stage_mutex_;
    std::condition_variable stage_cv_;
    DataManager* manager_ = nullptr;
    std::shared_ptr<ColdRuntime> runtime_;
    std::deque<StageJob> staging_;
};

P2PKvcsPeer::P2PKvcsPeer(std::function<bool()> online, bool collect_metrics)
    : P2PKvcsPeer(std::move(online), {}, std::chrono::seconds(30),
                  collect_metrics) {}

P2PKvcsPeer::P2PKvcsPeer(std::function<bool()> online, DriverFactory factory,
                         std::chrono::milliseconds write_timeout,
                         bool collect_metrics)
    : impl_(std::make_unique<Impl>(std::move(online), std::move(factory),
                                   write_timeout, collect_metrics)) {}

P2PKvcsPeer::~P2PKvcsPeer() { (void)SetEnabled(false); }

EventConsumer* P2PKvcsPeer::CommitConsumer() { return impl_.get(); }

void P2PKvcsPeer::SetDataManager(DataManager* manager) {
    impl_->SetDataManager(manager);
}

ErrorCode P2PKvcsPeer::SetEnabled(bool enabled) {
    return impl_->SetEnabled(enabled);
}

bool P2PKvcsPeer::IsEnabled() const { return impl_->IsEnabled(); }

std::vector<tl::expected<bool, ErrorCode>> P2PKvcsPeer::CheckExists(
    const std::vector<std::string>& keys) {
    return impl_->Read<bool>(keys, ReadPurpose::kExists,
                             [](const ColdItem&) { return true; });
}

std::vector<tl::expected<uint64_t, ErrorCode>> P2PKvcsPeer::LookupSizes(
    const std::vector<std::string>& keys) {
    return impl_->Read<uint64_t>(
        keys, ReadPurpose::kSize,
        [](const ColdItem& item) -> tl::expected<uint64_t, ErrorCode> {
            if (!*item.size)
                return tl::make_unexpected(ErrorCode::NOT_IMPLEMENTED);
            return **item.size;
        });
}

std::vector<tl::expected<P2PKvcsPeer::ReadBuffer, ErrorCode>> P2PKvcsPeer::Read(
    const std::vector<std::string>& keys) {
    return impl_->Read<ReadBuffer>(
        keys, ReadPurpose::kGet,
        [](const ColdItem& item) { return item.bytes; });
}

void P2PKvcsPeer::RecordReadCopy(ColdClock::duration copy_time) {
    if (!impl_->metrics_) return;
    impl_->metrics_->read_copy_memcpy.observe(
        std::chrono::duration_cast<std::chrono::nanoseconds>(copy_time)
            .count());
}

std::string P2PKvcsPeer::Metrics() const {
    return impl_->metrics_
               ? impl_->metrics_->Text(impl_->read_buffer_bytes_->load())
               : std::string{};
}

}  // namespace mooncake
