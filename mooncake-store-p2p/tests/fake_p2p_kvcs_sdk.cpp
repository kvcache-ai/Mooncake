#include "fake_p2p_kvcs_sdk.h"

#include <kvcs_capi.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <memory>

struct kvcs_client {
    int max_keys_per_batch;
    bool probe;
};

namespace {

using namespace std::chrono_literals;
using mooncake::test::BatchOp;
using mooncake::test::FakeKvcsSdk;

FakeKvcsSdk state;

int RecordBatch(kvcs_ll_client_t* client, BatchOp op, int count) {
    if (client->probe != (op == BatchOp::kQuery) || count <= 0 ||
        count > client->max_keys_per_batch) {
        return -EINVAL;
    }
    std::unique_lock lock(state.mutex);
    state.batches[op].push_back(count);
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

int kvcs_ll_batch_get_into(kvcs_ll_client_t* client, const kvcs_ll_get_item_t*,
                           int count, void* const* buffers, const size_t* caps,
                           int* statuses, size_t* lengths, int64_t,
                           const kvcs_ll_batch_opts_t*) {
    if (const int rc = RecordBatch(client, BatchOp::kGet, count); rc != 0) {
        return rc;
    }
    for (int i = 0; i < count; ++i) {
        std::memset(buffers[i], 'x', caps[i]);
        lengths[i] = caps[i];
        statuses[i] = static_cast<int>(caps[i]);
    }
    return 0;
}

int kvcs_ll_batch_put(kvcs_ll_client_t* client, const kvcs_ll_put_item_t*,
                      int count, kvcs_put_result_t* results, int cap, int64_t,
                      const kvcs_ll_batch_opts_t*) {
    if (cap < count) return -EINVAL;
    if (const int rc = RecordBatch(client, BatchOp::kPut, count); rc != 0) {
        return rc;
    }
    for (int i = 0; i < count; ++i) results[i].status = 0;
    return 0;
}

int kvcs_ll_batch_query(kvcs_ll_client_t* client, const char* const*, int count,
                        kvcs_query_result_t* results, int cap, int64_t,
                        const kvcs_ll_batch_opts_t*) {
    if (cap < count) return -EINVAL;
    if (const int rc = RecordBatch(client, BatchOp::kQuery, count); rc != 0) {
        return rc;
    }
    for (int i = 0; i < count; ++i) {
        std::memcpy(results[i].status, "ok", sizeof("ok"));
    }
    return count;
}

void kvcs_query_result_free(kvcs_query_result_t*, int) {}

}  // extern "C"
