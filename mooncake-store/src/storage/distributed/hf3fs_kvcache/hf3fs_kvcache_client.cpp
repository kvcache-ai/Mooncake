#include "storage/distributed/hf3fs_kvcache/hf3fs_kvcache_driver.h"
#include "storage/distributed/iovec_util.h"

#include <glog/logging.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#ifdef MOONCAKE_HAVE_HF3FS_KVCACHE
#include "KvCacheLib.h"
#endif

namespace mooncake {
namespace {

constexpr size_t kBufferAlign = 4096;

// Integers published by 3FS vnext StatusCodeDetails.h. The KVCache SDK
// returns these values through Status::code() and does not expose the enum.
constexpr int32_t kHf3fsInvalidArg = 3;
constexpr int32_t kHf3fsStorageInvalidArg = 7002;
constexpr int32_t kHf3fsRoutingError = 7004;
constexpr int32_t kHf3fsChunkNotFound = 7007;
constexpr int32_t kHf3fsChainUnavailable = 7029;
constexpr int32_t kHf3fsBlobAlreadyExists = 7030;
constexpr int32_t kHf3fsEcUnrecoverable = 7033;
constexpr int32_t kHf3fsWriteConflict = 7034;

bool IsDefiniteMiss(int32_t code) {
    return code == kHf3fsChunkNotFound || code == kHf3fsEcUnrecoverable;
}

ErrorCode MapHf3fsStatus(int32_t code) {
    if (code == 0) return ErrorCode::OK;
    if (IsDefiniteMiss(code)) return ErrorCode::OBJECT_NOT_FOUND;
    if (code == kHf3fsInvalidArg || code == kHf3fsStorageInvalidArg) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (code == kHf3fsBlobAlreadyExists || code == kHf3fsWriteConflict) {
        return ErrorCode::OBJECT_ALREADY_EXISTS;
    }
    if (code == kHf3fsChainUnavailable || code == kHf3fsRoutingError) {
        return ErrorCode::DFS_SERVICE_UNAVAILABLE;
    }
    return ErrorCode::RPC_FAIL;
}

std::optional<uint64_t> PaddedBytes(uint64_t logical, uint32_t data_fragments,
                                    uint32_t parity_fragments) {
    if (data_fragments == 0) return std::nullopt;
    const uint64_t factor =
        static_cast<uint64_t>(data_fragments) + parity_fragments;
    if (logical > std::numeric_limits<uint64_t>::max() / factor) {
        return std::nullopt;
    }
    const uint64_t product = logical * factor;
    return (product + data_fragments - 1) / data_fragments;
}

std::optional<uint64_t> AlignUp(uint64_t value, uint64_t align) {
    if (align == 0 || value > std::numeric_limits<uint64_t>::max() - (align - 1)) {
        return std::nullopt;
    }
    return (value + align - 1) & ~(align - 1);
}

#ifndef MOONCAKE_HAVE_HF3FS_KVCACHE

class UnavailableHf3fsKvCacheDriver final : public Hf3fsKvCacheDriver {
   public:
    tl::expected<void, ErrorCode> Init(
        const Hf3fsKvCacheOptions&) override {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    std::vector<tl::expected<void, ErrorCode>> Put(
        std::span<const Hf3fsKvCachePut> requests) override {
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }

    std::vector<tl::expected<size_t, ErrorCode>> Get(
        std::span<const Hf3fsKvCacheGet> requests) override {
        return std::vector<tl::expected<size_t, ErrorCode>>(
            requests.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }

    std::vector<tl::expected<bool, ErrorCode>> Exists(
        std::span<const std::string_view> keys) override {
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }

    std::vector<tl::expected<void, ErrorCode>> Delete(
        std::span<const std::string_view> keys) override {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }
};

#else

using hf3fs::kvcache::lib::BlobKey;
using hf3fs::kvcache::lib::IoBufHandle;
using hf3fs::kvcache::lib::KvCacheLibClient;
using hf3fs::kvcache::lib::KvCacheLibTable;
using hf3fs::kvcache::lib::ReadOptions;
using hf3fs::kvcache::lib::ReadRequest;
using hf3fs::kvcache::lib::RuntimeConfigType;
using hf3fs::kvcache::lib::SmallBytesKey;
using hf3fs::kvcache::lib::WriteRequest;

BlobKey ToBlobKey(std::string_view key) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(key.data());
    BlobKey blob;
    blob.key = SmallBytesKey(bytes, key.size());
    blob.root = blob.key;
    blob.depth = 0;
    return blob;
}

struct RegisteredBuffer {
    void* data = nullptr;
    std::shared_ptr<IoBufHandle> handle;
    std::mutex mu;

    RegisteredBuffer() = default;
    ~RegisteredBuffer() { std::free(data); }
    RegisteredBuffer(const RegisteredBuffer&) = delete;
    RegisteredBuffer& operator=(const RegisteredBuffer&) = delete;
};

class Hf3fsKvCacheClientDriver final : public Hf3fsKvCacheDriver {
   public:
    ~Hf3fsKvCacheClientDriver() override { Shutdown(); }

    tl::expected<void, ErrorCode> Init(
        const Hf3fsKvCacheOptions& options) override {
        std::lock_guard<std::mutex> init_lock(init_mu_);
        if (shutting_down_.load(std::memory_order_acquire)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        {
            std::lock_guard<std::mutex> life_lock(life_mu_);
            if (table_) return {};
        }
        if (options.launcher_path.empty() ||
            !IsValidHf3fsKvCacheTable(options.table) ||
            options.buffer_bytes == 0 ||
            options.buffer_bytes % kBufferAlign != 0 || options.buffers <= 0 ||
            options.ec_data == 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        static std::once_flag once;
        std::call_once(once, [] { hf3fs::kvcache::lib::init(); });

        auto created = KvCacheLibClient::createFromMgmtd(
            options.launcher_path, RuntimeConfigType::KVCACHE, std::nullopt);
        if (!created) {
            LOG(ERROR) << "hf3fs kvcache client create failed: "
                       << created.error().describe();
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto client = std::move(*created);
        auto opened = client->open_table(options.table);
        if (!opened) {
            LOG(ERROR) << "hf3fs kvcache open_table failed: "
                       << opened.error().describe();
            client->shutdown();
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto table = std::move(*opened);

        std::vector<std::unique_ptr<RegisteredBuffer>> buffers;
        std::vector<size_t> free_slots;
        buffers.reserve(static_cast<size_t>(options.buffers));
        free_slots.reserve(static_cast<size_t>(options.buffers));
        for (int i = 0; i < options.buffers; ++i) {
            auto buffer = std::make_unique<RegisteredBuffer>();
            if (posix_memalign(&buffer->data, kBufferAlign,
                               options.buffer_bytes) != 0 ||
                buffer->data == nullptr) {
                // posix_memalign leaves the pointer undefined on failure.
                buffer->data = nullptr;
                buffers.clear();
                client->shutdown();
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            buffer->handle = client->register_io_buf(
                static_cast<uint8_t*>(buffer->data), options.buffer_bytes, -1);
            if (!buffer->handle) {
                LOG(ERROR) << "hf3fs kvcache register_io_buf failed";
                buffers.clear();
                client->shutdown();
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            free_slots.push_back(buffers.size());
            buffers.push_back(std::move(buffer));
        }

        std::lock_guard<std::mutex> life_lock(life_mu_);
        if (shutting_down_.load(std::memory_order_relaxed) || table_) {
            buffers.clear();
            client->shutdown();
            return table_ ? tl::expected<void, ErrorCode>{}
                          : tl::make_unexpected(
                                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        client_ = std::move(client);
        table_ = std::move(table);
        buffers_ = std::move(buffers);
        free_ = std::move(free_slots);
        options_ = options;
        return {};
    }

    std::vector<tl::expected<void, ErrorCode>> Put(
        std::span<const Hf3fsKvCachePut> requests) override {
        std::vector<tl::expected<void, ErrorCode>> results(
            requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<size_t> pending;
        pending.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& request = requests[i];
            if (!ValidKey(request.key) || request.size == 0 ||
                request.iov == nullptr || request.iovcnt <= 0) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            pending.push_back(i);
        }
        if (pending.empty()) return results;
        auto session = Enter();
        if (!session) {
            for (size_t index : pending) {
                results[index] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            return results;
        }
        while (!pending.empty()) {
            auto slot = Acquire();
            if (!slot) {
                for (size_t index : pending) {
                    results[index] = tl::make_unexpected(slot.error());
                }
                break;
            }
            std::lock_guard<std::mutex> slot_lock(buffers_[*slot]->mu);
            auto packed = Pack(pending, requests, session.options);
            if (packed.indexes.empty()) {
                results[pending.front()] =
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                pending.erase(pending.begin());
                Release(*slot);
                continue;
            }
            std::vector<WriteRequest> writes;
            writes.reserve(packed.indexes.size());
            std::optional<ErrorCode> prep_error;
            for (size_t n = 0; n < packed.indexes.size(); ++n) {
                const auto index = packed.indexes[n];
                const auto& request = requests[index];
                auto* dst = static_cast<char*>(buffers_[*slot]->data) +
                            packed.offsets[n];
                std::memset(dst, 0, packed.padded[n]);
                if (!CopyFromIovec(dst, request.size, request.iov,
                                   request.iovcnt)) {
                    prep_error = ErrorCode::INVALID_PARAMS;
                    break;
                }
                WriteRequest write;
                write.key = ToBlobKey(request.key);
                write.buf = session.client->sub_slice(*buffers_[*slot]->handle,
                                                      packed.offsets[n],
                                                      packed.padded[n]);
                if (!write.buf) {
                    prep_error = ErrorCode::INTERNAL_ERROR;
                    break;
                }
                write.dataLength = request.size;
                writes.push_back(std::move(write));
            }
            if (!writes.empty()) {
                auto statuses = session.table->write(
                    writes.data(), writes.size(), session.options.timeout_us);
                if (statuses.size() != writes.size()) {
                    for (size_t n = 0; n < writes.size(); ++n) {
                        results[packed.indexes[n]] =
                            tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                } else {
                    for (size_t n = 0; n < statuses.size(); ++n) {
                        if (statuses[n].isOK()) {
                            results[packed.indexes[n]] = {};
                            continue;
                        }
                        LOG(WARNING) << "hf3fs kvcache write failed: "
                                     << statuses[n].describe();
                        results[packed.indexes[n]] = tl::make_unexpected(
                            MapHf3fsStatus(statuses[n].code()));
                    }
                }
            }
            if (prep_error) {
                results[packed.indexes[writes.size()]] =
                    tl::make_unexpected(*prep_error);
            }
            const size_t consumed = writes.size() + (prep_error ? 1 : 0);
            pending.erase(pending.begin(),
                          pending.begin() +
                              static_cast<std::ptrdiff_t>(consumed));
            Release(*slot);
        }
        return results;
    }

    std::vector<tl::expected<size_t, ErrorCode>> Get(
        std::span<const Hf3fsKvCacheGet> requests) override {
        std::vector<tl::expected<size_t, ErrorCode>> results(
            requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<size_t> pending;
        pending.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            const auto& request = requests[i];
            if (!ValidKey(request.key) || request.size == 0 ||
                request.buffer == nullptr) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            pending.push_back(i);
        }
        if (pending.empty()) return results;
        auto session = Enter();
        if (!session) {
            for (size_t index : pending) {
                results[index] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            return results;
        }
        while (!pending.empty()) {
            auto slot = Acquire();
            if (!slot) {
                for (size_t index : pending) {
                    results[index] = tl::make_unexpected(slot.error());
                }
                break;
            }
            std::lock_guard<std::mutex> slot_lock(buffers_[*slot]->mu);
            auto packed = Pack(pending, requests, session.options);
            if (packed.indexes.empty()) {
                results[pending.front()] =
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                pending.erase(pending.begin());
                Release(*slot);
                continue;
            }
            std::vector<ReadRequest> reads;
            reads.reserve(packed.indexes.size());
            bool slice_failed = false;
            for (size_t n = 0; n < packed.indexes.size(); ++n) {
                const auto index = packed.indexes[n];
                ReadRequest read;
                read.key = ToBlobKey(requests[index].key);
                read.buf = session.client->sub_slice(*buffers_[*slot]->handle,
                                                     packed.offsets[n],
                                                     packed.padded[n]);
                if (!read.buf) {
                    slice_failed = true;
                    break;
                }
                read.dataLength = requests[index].size;
                reads.push_back(std::move(read));
            }
            if (reads.empty() && slice_failed) {
                results[packed.indexes.front()] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                pending.erase(pending.begin());
                Release(*slot);
                continue;
            }
            if (!reads.empty()) {
                auto read_results = session.table->read(
                    reads.data(), reads.size(),
                    ReadOptions::withTimeout(session.options.timeout_us));
                if (read_results.size() != reads.size()) {
                    for (size_t n = 0; n < reads.size(); ++n) {
                        results[packed.indexes[n]] =
                            tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                } else {
                    for (size_t n = 0; n < read_results.size(); ++n) {
                        const auto index = packed.indexes[n];
                        if (!read_results[n]) {
                            const auto code = read_results[n].error().code();
                            if (!IsDefiniteMiss(code)) {
                                LOG(WARNING) << "hf3fs kvcache read failed: "
                                             << read_results[n].error().describe();
                            }
                            results[index] =
                                tl::make_unexpected(MapHf3fsStatus(code));
                            continue;
                        }
                        if (read_results[n]->dataLength !=
                            requests[index].size) {
                            results[index] = tl::make_unexpected(
                                ErrorCode::FILE_READ_FAIL);
                            continue;
                        }
                        std::memcpy(requests[index].buffer,
                                    static_cast<char*>(buffers_[*slot]->data) +
                                        packed.offsets[n],
                                    requests[index].size);
                        results[index] = requests[index].size;
                    }
                }
            }
            if (slice_failed) {
                results[packed.indexes[reads.size()]] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            const size_t consumed = reads.size() + (slice_failed ? 1 : 0);
            pending.erase(pending.begin(),
                          pending.begin() +
                              static_cast<std::ptrdiff_t>(consumed));
            Release(*slot);
        }
        return results;
    }

    std::vector<tl::expected<bool, ErrorCode>> Exists(
        std::span<const std::string_view> keys) override {
        std::vector<tl::expected<bool, ErrorCode>> results(
            keys.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<BlobKey> blobs;
        std::vector<size_t> indexes;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!ValidKey(keys[i])) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            indexes.push_back(i);
            blobs.push_back(ToBlobKey(keys[i]));
        }
        if (blobs.empty()) return results;
        auto session = Enter();
        if (!session) {
            for (size_t index : indexes) {
                results[index] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            return results;
        }
        auto checked = session.table->check(blobs.data(), blobs.size(),
                                            session.options.timeout_us);
        if (checked.size() != blobs.size()) {
            for (size_t index : indexes) {
                results[index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return results;
        }
        for (size_t n = 0; n < checked.size(); ++n) {
            if (checked[n]) {
                results[indexes[n]] = true;
                continue;
            }
            const auto code = checked[n].error().code();
            if (IsDefiniteMiss(code)) {
                results[indexes[n]] = false;
                continue;
            }
            LOG(WARNING) << "hf3fs kvcache check failed: "
                         << checked[n].error().describe();
            results[indexes[n]] =
                tl::make_unexpected(MapHf3fsStatus(code));
        }
        return results;
    }

    std::vector<tl::expected<void, ErrorCode>> Delete(
        std::span<const std::string_view> keys) override {
        std::vector<tl::expected<void, ErrorCode>> results(keys.size(), {});
        std::vector<BlobKey> blobs;
        std::vector<size_t> indexes;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!ValidKey(keys[i])) {
                results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            indexes.push_back(i);
            blobs.push_back(ToBlobKey(keys[i]));
        }
        if (blobs.empty()) return results;
        auto session = Enter();
        if (!session) {
            for (size_t index : indexes) {
                results[index] = tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            return results;
        }
        auto removed = session.table->remove(blobs.data(), blobs.size(),
                                             session.options.timeout_us);
        if (removed.size() != blobs.size()) {
            for (size_t index : indexes) {
                results[index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return results;
        }
        for (size_t n = 0; n < removed.size(); ++n) {
            if (removed[n].isOK() || IsDefiniteMiss(removed[n].code())) {
                continue;
            }
            LOG(WARNING) << "hf3fs kvcache remove failed: "
                         << removed[n].describe();
            results[indexes[n]] =
                tl::make_unexpected(MapHf3fsStatus(removed[n].code()));
        }
        return results;
    }

   private:
    struct Session {
        KvCacheLibClient* client = nullptr;
        KvCacheLibTable* table = nullptr;
        Hf3fsKvCacheOptions options;
        Hf3fsKvCacheClientDriver* owner = nullptr;

        Session() = default;
        Session(const Session&) = delete;
        Session& operator=(const Session&) = delete;
        Session(Session&& other) noexcept
            : client(other.client),
              table(other.table),
              options(std::move(other.options)),
              owner(std::exchange(other.owner, nullptr)) {}
        Session& operator=(Session&&) = delete;
        ~Session() {
            if (owner != nullptr) owner->Leave();
        }
        explicit operator bool() const { return table != nullptr; }
    };

    struct Packed {
        std::vector<size_t> indexes;
        std::vector<uint64_t> offsets;
        std::vector<uint64_t> padded;
    };

    static bool ValidKey(std::string_view key) {
        return !key.empty() &&
               key.size() <= std::numeric_limits<uint32_t>::max();
    }

    Session Enter() {
        std::lock_guard<std::mutex> lock(life_mu_);
        if (shutting_down_.load(std::memory_order_acquire) || !table_ ||
            !client_) {
            return {};
        }
        ++inflight_;
        Session session;
        session.client = client_.get();
        session.table = table_.get();
        session.options = options_;
        session.owner = this;
        return session;
    }

    void Leave() {
        std::lock_guard<std::mutex> lock(life_mu_);
        if (inflight_ == 0) return;
        --inflight_;
        if (inflight_ == 0) life_cv_.notify_all();
    }

    template <typename Request>
    static Packed Pack(const std::vector<size_t>& pending,
                       std::span<const Request> requests,
                       const Hf3fsKvCacheOptions& options) {
        Packed packed;
        uint64_t offset = 0;
        for (size_t index : pending) {
            auto padded = PaddedBytes(requests[index].size, options.ec_data,
                                      options.ec_parity);
            auto stride =
                padded ? AlignUp(*padded, kBufferAlign) : std::nullopt;
            if (!padded || !stride || *stride > options.buffer_bytes ||
                *stride == 0) {
                break;
            }
            if (!packed.indexes.empty() &&
                offset > options.buffer_bytes - *stride) {
                break;
            }
            packed.indexes.push_back(index);
            packed.offsets.push_back(offset);
            packed.padded.push_back(*padded);
            offset += *stride;
        }
        return packed;
    }

    tl::expected<size_t, ErrorCode> Acquire() {
        std::unique_lock<std::mutex> lock(free_mu_);
        free_cv_.wait(lock, [&] {
            return shutting_down_.load(std::memory_order_acquire) ||
                   !free_.empty();
        });
        if (shutting_down_.load(std::memory_order_acquire) || free_.empty()) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        const size_t slot = free_.back();
        free_.pop_back();
        return slot;
    }

    void Release(size_t slot) {
        std::lock_guard<std::mutex> lock(free_mu_);
        free_.push_back(slot);
        free_cv_.notify_one();
    }

    void Shutdown() {
        std::lock_guard<std::mutex> init_lock(init_mu_);
        shutting_down_.store(true, std::memory_order_release);
        {
            std::lock_guard<std::mutex> free_lock(free_mu_);
            free_cv_.notify_all();
        }
        std::unique_lock<std::mutex> life_lock(life_mu_);
        life_cv_.wait(life_lock, [&] { return inflight_ == 0; });
        for (auto& buffer : buffers_) {
            if (!buffer) continue;
            std::lock_guard<std::mutex> buffer_lock(buffer->mu);
            buffer->handle.reset();
        }
        buffers_.clear();
        {
            std::lock_guard<std::mutex> free_lock(free_mu_);
            free_.clear();
        }
        table_.reset();
        if (client_) {
            client_->shutdown();
            client_.reset();
        }
    }

    Hf3fsKvCacheOptions options_;
    std::shared_ptr<KvCacheLibClient> client_;
    std::shared_ptr<KvCacheLibTable> table_;
    std::vector<std::unique_ptr<RegisteredBuffer>> buffers_;
    std::vector<size_t> free_;
    std::mutex init_mu_;
    std::mutex life_mu_;
    std::condition_variable life_cv_;
    std::mutex free_mu_;
    std::condition_variable free_cv_;
    std::atomic<bool> shutting_down_{false};
    size_t inflight_ = 0;
};

#endif

}  // namespace

std::unique_ptr<Hf3fsKvCacheDriver> CreateHf3fsKvCacheDriver() {
#ifdef MOONCAKE_HAVE_HF3FS_KVCACHE
    return std::make_unique<Hf3fsKvCacheClientDriver>();
#else
    return std::make_unique<UnavailableHf3fsKvCacheDriver>();
#endif
}

}  // namespace mooncake
