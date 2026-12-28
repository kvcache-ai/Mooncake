// Narrow C ABI over the C++ 3FS vnext KVCache SDK.
// Rust owns object batching. This file owns BlobKey, registered buffers, and
// status extraction.

#include <KvCacheLib.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <condition_variable>
#include <mutex>
#include <new>
#include <string>
#include <utility>
#include <vector>

namespace {

constexpr uint64_t kAlign = 4096;
constexpr int32_t kChunkNotFound = 7007;
constexpr int32_t kEcUnrecoverable = 7033;

// A cleared present flag is only a definite miss. Other failures keep the
// status visible so the caller can distinguish transport errors from misses.
int present_for_status(int32_t code) {
    return (code == kChunkNotFound || code == kEcUnrecoverable) ? 0 : 1;
}

struct PutView {
    const char* key;
    size_t key_len;
    const uint8_t* bytes;
    uint64_t len;
};

struct StatusView {
    int32_t code;
    uint64_t data_length;
    int present;
};

struct Buffer {
    void* data = nullptr;
    std::shared_ptr<hf3fs::kvcache::lib::IoBufHandle> handle;
    std::mutex mu;
    ~Buffer() { std::free(data); }
};

struct Client {
    std::shared_ptr<hf3fs::kvcache::lib::KvCacheLibClient> client;
    std::shared_ptr<hf3fs::kvcache::lib::KvCacheLibTable> table;
    std::vector<std::unique_ptr<Buffer>> buffers;
    std::vector<size_t> free_slots;
    std::mutex free_mu;
    std::condition_variable free_cv;
    bool closing = false;
    size_t inflight = 0;
    uint64_t buffer_bytes = 0;
    uint32_t ec_data = 2;
    uint32_t ec_parity = 1;
};

// Keep this ceiling identical to padded_stride() in mod.rs.
uint64_t padded(uint64_t logical, uint32_t data, uint32_t parity) {
    if (data == 0 || logical == 0) return 0;
    const uint64_t factor = static_cast<uint64_t>(data) + parity;
    if (logical > UINT64_MAX / factor) return 0;
    const uint64_t bytes = (logical * factor + data - 1) / data;
    if (bytes > UINT64_MAX - (kAlign - 1)) return 0;
    return (bytes + kAlign - 1) & ~(kAlign - 1);
}

hf3fs::kvcache::lib::BlobKey blob_key(const char* key, size_t len) {
    hf3fs::kvcache::lib::BlobKey blob;
    blob.key = hf3fs::kvcache::lib::SmallBytesKey(
        reinterpret_cast<const uint8_t*>(key), len);
    blob.root = blob.key;
    blob.depth = 0;
    return blob;
}

size_t acquire(Client* client) {
    std::unique_lock<std::mutex> lock(client->free_mu);
    client->free_cv.wait(
        lock, [&] { return client->closing || !client->free_slots.empty(); });
    if (client->closing || client->free_slots.empty()) return SIZE_MAX;
    const size_t slot = client->free_slots.back();
    client->free_slots.pop_back();
    client->inflight += 1;
    return slot;
}

void release(Client* client, size_t slot) {
    std::lock_guard<std::mutex> lock(client->free_mu);
    client->free_slots.push_back(slot);
    if (client->inflight > 0) client->inflight -= 1;
    client->free_cv.notify_all();
}

}  // namespace

extern "C" {

int mooncake_hf3fs_kvcache_connect(const char* launcher, const char* table,
                                   uint64_t buffer_bytes, unsigned buffers,
                                   uint32_t ec_data, uint32_t ec_parity,
                                   void** out) {
    if (out == nullptr || launcher == nullptr || table == nullptr ||
        buffer_bytes == 0 || buffer_bytes % kAlign != 0 || buffers == 0 ||
        ec_data == 0) {
        return 3;
    }
    *out = nullptr;
    static std::once_flag once;
    std::call_once(once, [] { hf3fs::kvcache::lib::init(); });
    auto created = hf3fs::kvcache::lib::KvCacheLibClient::createFromMgmtd(
        launcher, hf3fs::kvcache::lib::RuntimeConfigType::KVCACHE,
        std::nullopt);
    if (!created)
        return created.error().code() == 0 ? 1 : created.error().code();
    auto opened = (*created)->open_table(table);
    if (!opened) {
        (*created)->shutdown();
        return opened.error().code() == 0 ? 1 : opened.error().code();
    }
    auto client = std::make_unique<Client>();
    client->client = std::move(*created);
    client->table = std::move(*opened);
    client->buffer_bytes = buffer_bytes;
    client->ec_data = ec_data;
    client->ec_parity = ec_parity;
    client->buffers.reserve(buffers);
    for (unsigned i = 0; i < buffers; ++i) {
        auto buffer = std::make_unique<Buffer>();
        if (posix_memalign(&buffer->data, kAlign, buffer_bytes) != 0) {
            buffer->data = nullptr;
            client->client->shutdown();
            return 1;
        }
        buffer->handle = client->client->register_io_buf(
            static_cast<uint8_t*>(buffer->data), buffer_bytes, -1);
        if (!buffer->handle) {
            client->client->shutdown();
            return 1;
        }
        client->free_slots.push_back(client->buffers.size());
        client->buffers.push_back(std::move(buffer));
    }
    *out = client.release();
    return 0;
}

void mooncake_hf3fs_kvcache_close(void* raw) {
    std::unique_ptr<Client> client(static_cast<Client*>(raw));
    if (!client) return;
    {
        std::unique_lock<std::mutex> lock(client->free_mu);
        client->closing = true;
        client->free_cv.notify_all();
        client->free_cv.wait(lock, [&] { return client->inflight == 0; });
    }
    for (auto& buffer : client->buffers) {
        if (buffer) buffer->handle.reset();
    }
    client->buffers.clear();
    if (client->client) client->client->shutdown();
}

int mooncake_hf3fs_kvcache_put(void* raw, uint64_t timeout_us,
                               const PutView* items, size_t count,
                               int32_t* statuses) {
    auto* client = static_cast<Client*>(raw);
    if (client == nullptr || items == nullptr || statuses == nullptr) return 3;
    size_t cursor = 0;
    while (cursor < count) {
        const size_t slot = acquire(client);
        if (slot == SIZE_MAX) return 7029;
        std::lock_guard<std::mutex> slot_lock(client->buffers[slot]->mu);
        std::vector<hf3fs::kvcache::lib::WriteRequest> writes;
        uint64_t offset = 0;
        const size_t begin = cursor;
        for (; cursor < count; ++cursor) {
            const uint64_t stride =
                padded(items[cursor].len, client->ec_data, client->ec_parity);
            if (stride == 0 || stride > client->buffer_bytes) {
                release(client, slot);
                return 3;
            }
            if (!writes.empty() && offset > client->buffer_bytes - stride)
                break;
            auto* dst =
                static_cast<char*>(client->buffers[slot]->data) + offset;
            std::memset(dst, 0, stride);
            std::memcpy(dst, items[cursor].bytes, items[cursor].len);
            hf3fs::kvcache::lib::WriteRequest write;
            write.key = blob_key(items[cursor].key, items[cursor].key_len);
            write.buf = client->client->sub_slice(
                *client->buffers[slot]->handle, offset, stride);
            if (!write.buf) {
                release(client, slot);
                return 1;
            }
            write.dataLength = items[cursor].len;
            writes.push_back(std::move(write));
            offset += stride;
        }
        auto result =
            client->table->write(writes.data(), writes.size(), timeout_us);
        if (result.size() != writes.size()) {
            release(client, slot);
            return 1;
        }
        for (size_t i = 0; i < result.size(); ++i)
            statuses[begin + i] = result[i].code();
        release(client, slot);
    }
    return 0;
}

int mooncake_hf3fs_kvcache_check(void* raw, uint64_t timeout_us,
                                 const char* key, size_t key_len,
                                 StatusView* out) {
    auto* client = static_cast<Client*>(raw);
    if (client == nullptr || key == nullptr || out == nullptr) return 3;
    auto blob = blob_key(key, key_len);
    auto checked = client->table->check(&blob, 1, timeout_us);
    if (checked.size() != 1) return 1;
    if (!checked[0]) {
        out->code = checked[0].error().code();
        out->data_length = 0;
        out->present = present_for_status(out->code);
        return 0;
    }
    out->code = 0;
    out->data_length = checked[0]->dataLength;
    out->present = 1;
    return 0;
}

int mooncake_hf3fs_kvcache_get(void* raw, uint64_t timeout_us, const char* key,
                               size_t key_len, uint64_t logical, uint8_t* dst,
                               StatusView* out) {
    auto* client = static_cast<Client*>(raw);
    if (client == nullptr || key == nullptr || dst == nullptr || out == nullptr)
        return 3;
    const size_t slot = acquire(client);
    if (slot == SIZE_MAX) return 7029;
    std::lock_guard<std::mutex> slot_lock(client->buffers[slot]->mu);
    const uint64_t stride = padded(logical, client->ec_data, client->ec_parity);
    if (stride == 0 || stride > client->buffer_bytes) {
        release(client, slot);
        return 3;
    }
    hf3fs::kvcache::lib::ReadRequest read;
    read.key = blob_key(key, key_len);
    read.buf =
        client->client->sub_slice(*client->buffers[slot]->handle, 0, stride);
    read.dataLength = logical;
    if (!read.buf) {
        release(client, slot);
        return 1;
    }
    auto result = client->table->read(
        &read, 1, hf3fs::kvcache::lib::ReadOptions::withTimeout(timeout_us));
    if (result.size() != 1) {
        release(client, slot);
        return 1;
    }
    if (!result[0]) {
        out->code = result[0].error().code();
        out->data_length = 0;
        out->present = present_for_status(out->code);
        release(client, slot);
        return 0;
    }
    if (result[0]->dataLength != logical) {
        release(client, slot);
        return 1;
    }
    std::memcpy(dst, client->buffers[slot]->data, logical);
    out->code = 0;
    out->data_length = logical;
    out->present = 1;
    release(client, slot);
    return 0;
}

int mooncake_hf3fs_kvcache_remove(void* raw, uint64_t timeout_us,
                                  const char* key, size_t key_len,
                                  StatusView* out) {
    auto* client = static_cast<Client*>(raw);
    if (client == nullptr || key == nullptr || out == nullptr) return 3;
    auto blob = blob_key(key, key_len);
    auto removed = client->table->remove(&blob, 1, timeout_us);
    if (removed.size() != 1) return 1;
    out->code = removed[0].code();
    out->data_length = 0;
    out->present = (out->code == 0) ? 1 : 0;
    return 0;
}

}  // extern "C"
