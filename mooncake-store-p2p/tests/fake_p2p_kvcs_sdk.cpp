#include "fake_p2p_kvcs_sdk.h"

#include <kvcs_capi.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <memory>
#include <string_view>

struct kvcs_client {
    int max_keys_per_batch;
    bool query_only;
};

namespace {

using namespace std::chrono_literals;
using mooncake::test::BatchOp;
using mooncake::test::FakeKvcsSdk;

FakeKvcsSdk state;

int RecordBatch(kvcs_ll_client_t* client, BatchOp op, int count,
                int64_t deadline, const char* const* keys = nullptr) {
    if (client->query_only != (op == BatchOp::kQuery) || count <= 0 ||
        count > client->max_keys_per_batch || deadline != 0) {
        return -EINVAL;
    }
    std::unique_lock lock(state.mutex);
    state.batches[op].push_back(count);
    if (keys) state.query_keys.emplace_back(keys, keys + count);
    state.changed.notify_all();
    return state.changed.wait_for(lock, 10s, [] { return !state.hold_batches; })
               ? 0
               : -ETIMEDOUT;
}

}  // namespace

extern "C" {

KVCS_API FakeKvcsSdk* p2p_kvcs_test_state() { return &state; }

const char* kvcs_version() {
    std::lock_guard lock(state.mutex);
    ++state.version_calls;
    return "1.0.2";
}

const char* kvcs_revision() { return "69941ac9"; }

kvcs_ll_client_t* kvcs_ll_create(const kvcs_ll_config_t* config) {
    std::lock_guard lock(state.mutex);
    state.configs.push_back({config->max_keys_per_batch, config->max_value_size,
                             config->get_workers, config->set_workers,
                             config->simple_workers});
    return std::make_unique<kvcs_ll_client_t>(config->max_keys_per_batch,
                                              config->max_value_size == 32)
        .release();
}

void kvcs_ll_client_destroy(kvcs_ll_client_t* client) {
    const std::unique_ptr<kvcs_ll_client_t> owned(client);
}

int kvcs_ll_batch_get_into(kvcs_ll_client_t* client,
                           const kvcs_ll_get_item_t* items, int count,
                           void* const* buffers, const size_t* caps,
                           int* statuses, size_t* lengths, int64_t deadline,
                           const kvcs_ll_batch_opts_t*) {
    if (const int rc = RecordBatch(client, BatchOp::kGet, count, deadline);
        rc != 0) {
        return rc;
    }
    std::lock_guard lock(state.mutex);
    for (int i = 0; i < count; ++i) {
        const auto response = state.get_responses.find(items[i].key);
        if (response == state.get_responses.end()) {
            statuses[i] = static_cast<int>(caps[i]);
            lengths[i] = caps[i];
        } else {
            statuses[i] = response->second.status;
            lengths[i] = response->second.length;
        }
        if (statuses[i] > 0) {
            std::memset(buffers[i], 'x', std::min(caps[i], lengths[i]));
        }
    }
    return state.batch_return[BatchOp::kGet].value_or(0);
}

int kvcs_ll_batch_get(kvcs_ll_client_t* client, const kvcs_ll_get_item_t* items,
                      int count, kvcs_mem_construct_fn_t callback, void* ctx,
                      int64_t deadline, const kvcs_ll_batch_opts_t*) {
    if (const int rc = RecordBatch(client, BatchOp::kGet, count, deadline);
        rc != 0) {
        return rc;
    }
    std::lock_guard lock(state.mutex);
    std::vector<const void*> data(count);
    std::vector<int> statuses(count);
    std::vector<size_t> lengths(count);
    for (int i = 0; i < count; ++i) {
        const auto response = state.get_responses.find(items[i].key);
        const auto row = response == state.get_responses.end()
                             ? mooncake::test::GetResponse{-ENOENT, 0}
                             : response->second;
        const std::string value(row.length, 'x');
        data[i] = row.status > 0 ? value.data() : nullptr;
        statuses[i] = row.status;
        lengths[i] = row.length;
        callback(count, data.data(), lengths.data(), statuses.data(), ctx);
        // Fallback callbacks leave slots unrelated to that callback inactive.
        statuses[i] = 0;
        data[i] = nullptr;
        lengths[i] = 0;
    }
    return state.batch_return[BatchOp::kGet].value_or(0);
}

int kvcs_ll_batch_put(kvcs_ll_client_t* client, const kvcs_ll_put_item_t* items,
                      int count, kvcs_put_result_t* results, int cap,
                      int64_t deadline, const kvcs_ll_batch_opts_t*) {
    if (cap < count) return -EINVAL;
    if (const int rc = RecordBatch(client, BatchOp::kPut, count, deadline);
        rc != 0) {
        return rc;
    }
    std::lock_guard lock(state.mutex);
    for (int i = 0; i < count; ++i) {
        const auto status = state.put_statuses.find(items[i].key);
        results[i].status =
            status == state.put_statuses.end() ? 0 : status->second;
    }
    return state.batch_return[BatchOp::kPut].value_or(0);
}

int kvcs_ll_batch_query(kvcs_ll_client_t* client, const char* const* keys,
                        int count, kvcs_query_result_t* results, int cap,
                        int64_t deadline, const kvcs_ll_batch_opts_t*) {
    if (cap < count) return -EINVAL;
    if (const int rc =
            RecordBatch(client, BatchOp::kQuery, count, deadline, keys);
        rc != 0) {
        return rc;
    }
    std::lock_guard lock(state.mutex);
    for (int i = 0; i < count; ++i) {
        const auto response = state.query_responses.find(keys[i]);
        const std::string_view status =
            response == state.query_responses.end()
                ? std::string_view{"ok"}
                : std::string_view{response->second};
        std::memset(results[i].status, 0, sizeof(results[i].status));
        std::memcpy(results[i].status, status.data(),
                    std::min(sizeof(results[i].status), status.size()));
        results[i].total_size = 0;
    }
    return state.batch_return[BatchOp::kQuery].value_or(count);
}

void kvcs_query_result_free(kvcs_query_result_t*, int) {}

}  // extern "C"
