#include "client/p2p_kvcs_peer.h"

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <list>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include <glog/logging.h>

#include "client/p2p_kvcs_driver.h"
#include "master/p2p_master_client.h"

namespace mooncake {
namespace {

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

constexpr size_t kMaxColdKeyBytes = 4096;
constexpr size_t kMaxNamespaceBytes = 64;
constexpr size_t kWriteBudgetBytes = 128 * 1024 * 1024;
constexpr size_t kWriteBudgetItems = 256;
constexpr size_t kWriteBatchBytes = 64 * 1024 * 1024;
constexpr size_t kWriteBatchItems = 32;
constexpr uint64_t kWriteChunkBytes = 4 * 1024 * 1024;
constexpr auto kWriteQueueTtl = 5s;
constexpr auto kDataTimeout = 30s;
constexpr int kRegisterRetries = 1;
constexpr auto kRegisterRetryDelay = 100ms;

constexpr size_t kMaxProbeBatchItems = 4096;
constexpr int kProbeKeysPerSecond = 10000;
constexpr auto kProbeKeyInterval =
    std::chrono::ceil<Clock::duration>(1'000'000us / kProbeKeysPerSecond);
constexpr int kProbeRetries = 2;
constexpr auto kProbeTimeout = 5s;
constexpr auto kProbeIdleDelay = 250ms;

// The default targets the shared KVCacheStore mount, not EFC-local storage.
constexpr uint32_t kDefaultMountpointIndex = 1;

struct PeerConfig {
    P2PKvcsDriverConfig driver;
    std::string key_namespace;
};

std::optional<PeerConfig> LoadConfig() {
    const char* socket = std::getenv("MOONCAKE_KVCS_EFC_SOCKET");
    const char* name = std::getenv("MOONCAKE_KVCS_NAMESPACE");
    PeerConfig config{
        {socket && *socket ? socket : "/var/run/kvcs/efc-grpc.sock",
         kDefaultMountpointIndex},
        name && *name ? name : "default"};
    if (config.key_namespace.size() > kMaxNamespaceBytes) {
        LOG(ERROR) << "MOONCAKE_KVCS_NAMESPACE exceeds " << kMaxNamespaceBytes
                   << " bytes";
        return std::nullopt;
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

void AppendHex(std::string& out, std::string_view bytes) {
    constexpr char kHex[] = "0123456789abcdef";
    for (unsigned char byte : bytes) {
        out.push_back(kHex[byte >> 4]);
        out.push_back(kHex[byte & 0xf]);
    }
}

std::string EncodeRoot(std::string_view key_namespace, const UUID& generation) {
    std::string ref = "p2p-kvcs-v1-";
    constexpr char kHex[] = "0123456789abcdef";
    // Format the wire fields, not native memory, so all peers derive the same
    // physical name from the same layout regardless of host byte order.
    for (const auto word : {generation.first, generation.second}) {
        for (int shift = 60; shift >= 0; shift -= 4) {
            ref.push_back(kHex[(word >> shift) & 0xf]);
        }
    }
    // Same codec as no-health's EncodeKvcsKey (mc1:<hex tenant>.<hex key>).
    std::string root = "mc1:";
    root.reserve(root.size() + (key_namespace.size() + ref.size()) * 2 + 1);
    AppendHex(root, key_namespace);
    root.push_back('.');
    AppendHex(root, ref);
    return root;
}

bool ValidLayout(const P2PKvcsLayout& layout) {
    return layout.chunk_size != 0 && layout.chunk_size <= layout.object_size &&
           layout.generation != UUID{};
}

bool IsRetryableProbeError(ErrorCode code) {
    return code == ErrorCode::RPC_FAIL || code == ErrorCode::TRANSFER_FAIL ||
           code == ErrorCode::INTERNAL_ERROR;
}

struct WriteJob {
    std::string key;
    P2PKvcsLayout layout;
    std::unique_ptr<std::byte[]> bytes;
    Clock::time_point expires;

    size_t Charge() const { return key.size() + layout.object_size; }
};

}  // namespace

struct P2PKvcsPeer::Impl {
    enum class State { kDisabled, kStarting, kEnabled, kStopping };

    Impl(P2PMasterClient& master, std::function<bool()> online,
         DriverFactory driver_factory)
        : master_(master),
          online_(std::move(online)),
          driver_factory_(std::move(driver_factory)) {}

    bool IsEnabled() const {
        return state_.load(std::memory_order_acquire) == State::kEnabled;
    }

    bool Online() const noexcept {
        try {
            return online_ && online_();
        } catch (...) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS online predicate failed";
            return false;
        }
    }

    // This is the admission point for an individual SDK call or RPC in a
    // worker or read lease. Disable drains its owner if it has already passed.
    bool CanStartIo() const { return IsEnabled() && Online() && IsEnabled(); }

    ErrorCode SetEnabled(bool enabled) {
        {
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [this] {
                const auto state = state_.load();
                return state == State::kEnabled || state == State::kDisabled;
            });
            if (enabled == IsEnabled()) {
                return ErrorCode::OK;
            }
            if (!enabled) driver_->StopAdmission();
            state_.store(enabled ? State::kStarting : State::kStopping);
        }
        if (!enabled) {
            Stop();
            return ErrorCode::OK;
        }
        const auto result = Start();
        if (result != ErrorCode::OK) {
            LOG(WARNING) << "P2P KVCS driver did not start: " << result;
            Stop();
        }
        return result;
    }

    ErrorCode Start() {
        try {
            // Keep routing stable across toggles; Table B does not carry a
            // namespace or a target. A failed initialization can be retried.
            auto config = config_ ? config_ : LoadConfig();
            if (!config) {
                return ErrorCode::INVALID_PARAMS;
            }
            auto driver = driver_factory_
                              ? driver_factory_(config->driver)
                              : P2PKvcsDriver::Create(config->driver);
            if (!driver) {
                return driver.error();
            }
            if (!*driver) {
                return ErrorCode::INTERNAL_ERROR;
            }
            driver_ = std::move(*driver);
            write_worker_ = std::thread([this] { WriteLoop(); });
            probe_worker_ = std::thread([this] { ProbeLoop(); });
            config_ = std::move(config);
            {
                std::lock_guard lock(mutex_);
                state_.store(State::kEnabled);
            }
            cv_.notify_all();
            return ErrorCode::OK;
        } catch (...) {
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    void Stop() {
        std::list<WriteJob> discarded;
        {
            std::lock_guard lock(mutex_);
            state_.store(State::kStopping);
            discarded.splice(discarded.end(), writes_);
        }
        cv_.notify_all();
        discarded.clear();

        if (write_worker_.joinable()) {
            write_worker_.join();
        }
        if (probe_worker_.joinable()) {
            probe_worker_.join();
        }
        {
            std::unique_lock lock(mutex_);
            cv_.wait(lock, [this] { return readers_ == 0 && copies_ == 0; });
            // In-flight workers and copies have released their reservations.
            // Only discarded queue entries can still be charged.
            write_items_ = 0;
            write_bytes_ = 0;
        }
        driver_.reset();
        {
            std::lock_guard lock(mutex_);
            state_.store(State::kDisabled);
        }
        cv_.notify_all();
    }

    bool WaitForStart() {
        std::unique_lock lock(mutex_);
        cv_.wait(lock, [this] { return state_.load() != State::kStarting; });
        return IsEnabled();
    }

    bool WaitUntil(Clock::time_point time) {
        std::unique_lock lock(mutex_);
        if (time > Clock::now()) {
            cv_.wait_until(lock, time, [this] { return !IsEnabled(); });
        }
        return IsEnabled();
    }

    bool AdmitRead() {
        if (!IsEnabled() || !Online()) {
            return false;
        }
        std::lock_guard lock(mutex_);
        if (!IsEnabled()) {
            return false;
        }
        ++readers_;
        return true;
    }

    void ReleaseRead() {
        std::lock_guard lock(mutex_);
        if (--readers_ == 0 && !IsEnabled()) {
            cv_.notify_all();
        }
    }

    P2PKvcsIo MakeIo(const P2PKvcsLayout& layout) const {
        return {EncodeRoot(config_->key_namespace, layout.generation),
                layout.object_size,
                layout.chunk_size,
                {}};
    }

    std::vector<ErrorCode> Read(const std::vector<ReadRequest>& requests) {
        std::vector<ErrorCode> results(requests.size(),
                                       ErrorCode::INVALID_PARAMS);
        try {
            std::vector<P2PKvcsIo> io;
            std::vector<size_t> indices;
            io.reserve(requests.size());
            indices.reserve(requests.size());
            for (size_t i = 0; i < requests.size(); ++i) {
                const auto& request = requests[i];
                if (!ValidLayout(request.layout)) {
                    continue;
                }
                auto object = MakeIo(request.layout);
                auto remaining = object.object_size;
                for (const auto& slice : request.slices) {
                    if (remaining == 0 || (slice.size && !slice.ptr)) {
                        break;
                    }
                    const auto size = std::min<uint64_t>(remaining, slice.size);
                    if (size != 0) {
                        object.slices.push_back(
                            {slice.ptr, static_cast<size_t>(size)});
                        remaining -= size;
                    }
                }
                if (remaining == 0) {
                    io.push_back(std::move(object));
                    indices.push_back(i);
                }
            }
            if (io.empty()) {
                return results;
            }
            if (!CanStartIo()) {
                for (auto i : indices) {
                    results[i] = ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
                }
                return results;
            }
            const auto status = driver_->Get(io, Clock::now() + kDataTimeout);
            if (status.size() == io.size()) {
                for (size_t i = 0; i < indices.size(); ++i) {
                    results[indices[i]] = status[i];
                }
                return results;
            }
            LOG_EVERY_N(ERROR, 100) << "P2P KVCS Get result count mismatch";
        } catch (...) {
            LOG_EVERY_N(ERROR, 100) << "P2P KVCS Get failed unexpectedly";
        }
        std::fill(results.begin(), results.end(), ErrorCode::INTERNAL_ERROR);
        return results;
    }

    void OfferWrite(std::string_view key,
                    std::span<const Slice> slices) noexcept {
        if (!IsEnabled() || !Online()) {
            return;
        }
        if (key.empty() || key.size() > kMaxColdKeyBytes) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS skipped invalid write key";
            return;
        }
        size_t size = 0;
        for (const auto& slice : slices) {
            if ((slice.size && !slice.ptr) ||
                slice.size > kWriteBatchBytes - size) {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS skipped invalid or oversized write";
                return;
            }
            size += slice.size;
        }
        if (size == 0) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS skipped empty write";
            return;
        }
        const auto charge = size + key.size();
        bool reserved = false;
        {
            std::lock_guard lock(mutex_);
            if (!IsEnabled()) {
                return;
            }
            if (write_items_ < kWriteBudgetItems &&
                charge <= kWriteBudgetBytes - write_bytes_) {
                ++write_items_;
                write_bytes_ += charge;
                ++copies_;
                reserved = true;
            }
        }
        if (!reserved) {
            LOG_EVERY_N(INFO, 100) << "P2P KVCS write budget exhausted";
            return;
        }

        std::list<WriteJob> pending;
        try {
            const auto expires = Clock::now() + kWriteQueueTtl;
            auto bytes = std::make_unique_for_overwrite<std::byte[]>(size);
            auto* dst = bytes.get();
            for (const auto& slice : slices) {
                if (slice.size != 0) {
                    std::memcpy(dst, slice.ptr, slice.size);
                    dst += slice.size;
                }
            }
            pending.push_back(
                {std::string(key),
                 {size, std::min<uint64_t>(size, kWriteChunkBytes),
                  generate_uuid()},
                 std::move(bytes),
                 expires});
        } catch (...) {
            LOG_EVERY_N(WARNING, 100) << "P2P KVCS could not copy write input";
        }

        bool queued = false;
        if (!pending.empty() && CanStartIo()) {
            std::lock_guard lock(mutex_);
            if (IsEnabled() && Clock::now() < pending.front().expires) {
                writes_.splice(writes_.end(), pending);
                --copies_;
                cv_.notify_all();
                queued = true;
            }
        }
        if (!queued) {
            // Free backing before returning its reservation to the pool.
            pending.clear();
            std::lock_guard lock(mutex_);
            --copies_;
            --write_items_;
            write_bytes_ -= charge;
            if (copies_ == 0 && !IsEnabled()) {
                cv_.notify_all();
            }
        }
    }

    void WriteLoop() {
        if (!WaitForStart()) {
            return;
        }
        for (;;) {
            std::list<WriteJob> batch;
            size_t bytes = 0;
            size_t charge = 0;
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock,
                         [this] { return !IsEnabled() || !writes_.empty(); });
                if (!IsEnabled()) {
                    return;
                }
                while (!writes_.empty() && batch.size() < kWriteBatchItems &&
                       writes_.front().layout.object_size <=
                           kWriteBatchBytes - bytes) {
                    bytes += writes_.front().layout.object_size;
                    charge += writes_.front().Charge();
                    batch.splice(batch.end(), writes_, writes_.begin());
                }
            }
            try {
                PutBatch(batch);
            } catch (...) {
                LOG_EVERY_N(ERROR, 100)
                    << "P2P KVCS write batch failed unexpectedly";
            }
            const auto count = batch.size();
            batch.clear();
            {
                std::lock_guard lock(mutex_);
                write_items_ -= count;
                write_bytes_ -= charge;
            }
        }
    }

    void PutBatch(const std::list<WriteJob>& batch) {
        std::vector<P2PKvcsIo> io;
        std::vector<P2PKvcsRegistration> registration;
        io.reserve(batch.size());
        registration.reserve(batch.size());
        for (const auto& job : batch) {
            if (Clock::now() >= job.expires) {
                LOG_EVERY_N(INFO, 100) << "P2P KVCS queued write expired";
                continue;
            }
            auto object = MakeIo(job.layout);
            object.slices.push_back(
                {job.bytes.get(), static_cast<size_t>(job.layout.object_size)});
            io.push_back(std::move(object));
            registration.push_back({job.key, job.layout});
        }
        if (io.empty() || !CanStartIo()) {
            return;
        }
        const auto status = driver_->Put(io, Clock::now() + kDataTimeout);
        if (status.size() != io.size()) {
            LOG_EVERY_N(ERROR, 100) << "P2P KVCS Put result count mismatch";
            return;
        }
        size_t successful = 0;
        for (size_t i = 0; i < status.size(); ++i) {
            if (status[i] == ErrorCode::OK) {
                registration[successful++] = registration[i];
            } else {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS Put failed: " << status[i];
            }
        }
        registration.resize(successful);
        Register(std::move(registration));
    }

    void Register(std::vector<P2PKvcsRegistration> batch) {
        for (int attempt = 0; !batch.empty() && CanStartIo(); ++attempt) {
            const auto status = master_.RegisterKvcsObjects(batch);
            const bool retry = attempt < kRegisterRetries;
            if (status.size() != batch.size()) {
                LOG_EVERY_N(ERROR, 100)
                    << "P2P KVCS registration result count mismatch";
                if (!retry) {
                    return;
                }
            } else {
                size_t remaining = 0;
                for (size_t i = 0; i < status.size(); ++i) {
                    if (status[i]) {
                        continue;
                    }
                    const auto error = status[i].error();
                    if (retry && error == ErrorCode::RPC_FAIL) {
                        // The Master may already have committed the first RPC.
                        batch[remaining++] = batch[i];
                    } else {
                        LOG_EVERY_N(INFO, 100)
                            << "P2P KVCS registration failed: " << error;
                    }
                }
                batch.resize(remaining);
            }
            if (!batch.empty() &&
                !WaitUntil(Clock::now() + kRegisterRetryDelay)) {
                return;
            }
        }
    }

    void ProbeLoop() {
        if (!WaitForStart()) {
            return;
        }
        while (WaitUntil(next_probe_)) {
            try {
                if (CanStartIo()) {
                    auto batch = master_.PullKvcsProbeBatch();
                    if (!batch) {
                        LOG_EVERY_N(INFO, 100)
                            << "P2P KVCS probe pull failed: " << batch.error();
                    } else if (batch->size() > kMaxProbeBatchItems) {
                        LOG_EVERY_N(ERROR, 100)
                            << "P2P KVCS probe pull exceeded limit";
                    } else if (!batch->empty() && ProbeBatch(*batch)) {
                        continue;
                    }
                }
            } catch (...) {
                LOG_EVERY_N(ERROR, 100)
                    << "P2P KVCS probe batch failed unexpectedly";
            }
            if (!WaitUntil(Clock::now() + kProbeIdleDelay)) {
                return;
            }
        }
    }

    bool ProbeBatch(std::vector<P2PKvcsProbeItem>& batch) {
        std::vector<P2PKvcsIo> io;
        std::vector<size_t> indices;
        std::vector<P2PKvcsProbeMissing> missing;
        io.reserve(batch.size());
        indices.reserve(batch.size());
        missing.reserve(batch.size());
        for (size_t i = 0; i < batch.size(); ++i) {
            if (!ValidLayout(batch[i].layout)) {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS probe skipped invalid layout";
                continue;
            }
            io.push_back(MakeIo(batch[i].layout));
            indices.push_back(i);
        }
        if (io.empty()) {
            return false;
        }
        for (int attempt = 0; !io.empty() && attempt <= kProbeRetries;
             ++attempt) {
            if (!WaitUntil(next_probe_) || !CanStartIo()) {
                return false;
            }
            const auto started = Clock::now();
            next_probe_ = started + kProbeKeyInterval *
                                        static_cast<Clock::rep>(io.size());
            const auto status = driver_->Probe(io, started + kProbeTimeout);
            if (status.size() != io.size()) {
                LOG_EVERY_N(ERROR, 100)
                    << "P2P KVCS Probe result count mismatch";
                continue;
            }
            size_t remaining = 0;
            for (size_t i = 0; i < status.size(); ++i) {
                const auto error = status[i];
                if (error == ErrorCode::OBJECT_NOT_FOUND) {
                    auto& item = batch[indices[i]];
                    missing.push_back(
                        {std::move(item.key), item.layout.generation});
                } else if (error != ErrorCode::OK) {
                    if (attempt < kProbeRetries &&
                        IsRetryableProbeError(error)) {
                        if (remaining != i) {
                            io[remaining] = std::move(io[i]);
                            indices[remaining] = indices[i];
                        }
                        ++remaining;
                    } else {
                        LOG_EVERY_N(WARNING, 100)
                            << "P2P KVCS probe unconfirmed: " << error;
                    }
                }
            }
            io.resize(remaining);
            indices.resize(remaining);
        }
        if (!missing.empty() && CanStartIo()) {
            const auto reported = master_.ReportKvcsProbeMissing(missing);
            if (!reported) {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS probe report failed: " << reported.error();
            }
        }
        return true;
    }

    P2PMasterClient& master_;
    const std::function<bool()> online_;
    const DriverFactory driver_factory_;

    // mutex_ protects state transitions, admissions, and queue accounting.
    // Only the active transition owns worker handles and creates/destroys the
    // driver; readiness publishes it to workers and admitted readers.
    std::mutex mutex_;
    std::condition_variable cv_;
    std::atomic<State> state_{State::kDisabled};
    size_t readers_ = 0;
    size_t copies_ = 0;
    size_t write_items_ = 0;
    size_t write_bytes_ = 0;
    std::list<WriteJob> writes_;
    std::optional<PeerConfig> config_;
    std::unique_ptr<P2PKvcsDriver> driver_;
    std::thread write_worker_;
    std::thread probe_worker_;
    // Probe worker only; retained across toggles to preserve the rate limit.
    Clock::time_point next_probe_ = Clock::time_point::min();
};

P2PKvcsPeer::P2PKvcsPeer(P2PMasterClient& master, std::function<bool()> online)
    : P2PKvcsPeer(master, std::move(online), {}) {}

P2PKvcsPeer::P2PKvcsPeer(P2PMasterClient& master, std::function<bool()> online,
                         DriverFactory driver_factory)
    : impl_(std::make_unique<Impl>(master, std::move(online),
                                   std::move(driver_factory))) {}

P2PKvcsPeer::~P2PKvcsPeer() { (void)SetEnabled(false); }

ErrorCode P2PKvcsPeer::SetEnabled(bool enabled) {
    return impl_->SetEnabled(enabled);
}

bool P2PKvcsPeer::IsEnabled() const { return impl_->IsEnabled(); }

void P2PKvcsPeer::OfferWrite(std::string_view key,
                             std::span<const Slice> slices) noexcept {
    impl_->OfferWrite(key, slices);
}

P2PKvcsPeer::ReadLease::ReadLease(ReadLease&& other) noexcept
    : impl_(std::exchange(other.impl_, nullptr)) {}

P2PKvcsPeer::ReadLease& P2PKvcsPeer::ReadLease::operator=(
    ReadLease&& other) noexcept {
    if (this != &other) {
        if (impl_) {
            impl_->ReleaseRead();
        }
        impl_ = std::exchange(other.impl_, nullptr);
    }
    return *this;
}

P2PKvcsPeer::ReadLease::~ReadLease() {
    if (impl_) {
        impl_->ReleaseRead();
    }
}

std::vector<ErrorCode> P2PKvcsPeer::ReadLease::Read(
    const std::vector<ReadRequest>& requests) const {
    if (!impl_) {
        return std::vector<ErrorCode>(requests.size(),
                                      ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return impl_->Read(requests);
}

std::optional<P2PKvcsPeer::ReadLease> P2PKvcsPeer::AdmitRead() {
    if (!impl_->AdmitRead()) {
        return std::nullopt;
    }
    return ReadLease(*impl_);
}

std::vector<ErrorCode> P2PKvcsPeer::Read(
    const std::vector<ReadRequest>& requests) {
    const auto lease = AdmitRead();
    if (!lease) {
        return std::vector<ErrorCode>(requests.size(),
                                      ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return lease->Read(requests);
}

}  // namespace mooncake
