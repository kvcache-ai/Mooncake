#include "storage/external/external_store_plugin.h"
#include <stdlib.h>
#include <string.h>

// One small object is enough to exercise a complete client round trip.
struct test_store {
    int pending;
    size_t key_size, value_size;
    char key[64], value[64];
};

static int32_t create(mc_store_string tenant, const char* config_path,
                      void** instance, char* error, size_t capacity) {
    if (tenant.size != 6 || memcmp(tenant.data, "tenant", 6) ||
        strcmp(config_path, "test"))
        return MC_STORE_INVALID;
    *instance = calloc(1, sizeof(struct test_store));
    return *instance ? MC_STORE_OK : MC_STORE_INTERNAL;
}
static int32_t reg(void* instance, void* addr, size_t size, uint32_t kind,
                   int32_t device) {
    return MC_STORE_OK;
}
static int32_t unreg(void* instance, void* addr) { return MC_STORE_OK; }
struct test_task {
    size_t count;
    int32_t status;
    mc_store_result results[];
};
static int32_t accept_task(void* instance, void** task, size_t count,
                           int32_t status, const mc_store_result* results) {
    struct test_task* batch = malloc(sizeof(*batch) + count * sizeof(*results));
    if (!batch) return MC_STORE_INTERNAL;
    batch->count = count;
    batch->status = status;
    if (status == MC_STORE_OK)
        memcpy(batch->results, results, count * sizeof(*results));
    ++((struct test_store*)instance)->pending;
    *task = batch;
    return MC_STORE_OK;
}
static int key_is(mc_store_string key, const char* expected) {
    return key.size == strlen(expected) &&
           !memcmp(key.data, expected, key.size);
}
static int contains(const struct test_store* store, mc_store_string key) {
    return store->value_size && key.size == store->key_size &&
           !memcmp(key.data, store->key, key.size);
}
static int32_t submit_keys(void* instance, const mc_store_object* objects,
                           size_t count, void** task, int removing) {
    struct test_store* store = instance;
    if (count == 1 && key_is(objects[0].key, "batch-missing"))
        return accept_task(instance, task, count, MC_STORE_MISSING, NULL);
    mc_store_result results[3];
    if (count > 3) return MC_STORE_INVALID;
    for (size_t i = 0; i < count; ++i) {
        const mc_store_string key = objects[i].key;
        if (objects[i].slices || objects[i].slice_count)
            return MC_STORE_INVALID;
        if (contains(store, key)) {
            results[i] = (mc_store_result){MC_STORE_OK, store->value_size};
            if (removing) store->value_size = 0;
        } else if (key.size == 3 &&
                   !memcmp(key.data, removing ? "r\0m" : "a\0b", 3)) {
            results[i] = (mc_store_result){MC_STORE_OK, 8192};
        } else {
            results[i] = (mc_store_result){
                key_is(key, "failed") ? MC_STORE_IO_ERROR : MC_STORE_MISSING,
                8192};
        }
    }
    return accept_task(instance, task, count, MC_STORE_OK, results);
}
static int32_t exists(void* instance, const mc_store_object* objects,
                      size_t count, void** task) {
    return submit_keys(instance, objects, count, task, 0);
}
static int32_t remove_keys(void* instance, const mc_store_object* objects,
                           size_t count, void** task) {
    return submit_keys(instance, objects, count, task, 1);
}
static const mc_store_slice* request_slice(const mc_store_object* object,
                                           uint64_t offset) {
    if (object->slice_count != 1 || !object->slices) return NULL;
    const mc_store_slice* slice = object->slices;
    return slice->data && slice->object_offset == offset ? slice : NULL;
}
static int32_t get(void* instance, const mc_store_object* objects, size_t count,
                   void** task) {
    const struct test_store* store = instance;
    mc_store_result results[2];
    if (count != 1 && count != 2) return MC_STORE_INVALID;
    for (size_t i = 0; i < count; ++i) {
        const mc_store_slice* slice = request_slice(&objects[i], 0);
        if (!slice) {
            results[i] = (mc_store_result){MC_STORE_INVALID, 0};
        } else if (!contains(store, objects[i].key)) {
            results[i] = (mc_store_result){MC_STORE_MISSING, 0};
        } else if (slice->size < store->value_size) {
            results[i] = (mc_store_result){MC_STORE_INVALID, 0};
        } else {
            memcpy(slice->data, store->value, store->value_size);
            results[i] = (mc_store_result){MC_STORE_OK, store->value_size};
        }
    }
    return accept_task(instance, task, count, MC_STORE_OK, results);
}
static int32_t get_ranges(void* instance, const mc_store_object* objects,
                          size_t count, void** task) {
    mc_store_result results[2];
    if (count > 2) return MC_STORE_INVALID;
    for (size_t i = 0; i < count; ++i) {
        if (!objects[i].slices && !objects[i].slice_count) {
            results[i] = (mc_store_result){MC_STORE_INVALID, 0};
            continue;
        }
        const mc_store_slice* slice = request_slice(&objects[i], 37);
        if (!key_is(objects[i].key, "get") || !slice || slice->size != 1)
            return MC_STORE_INVALID;
        *(char*)slice->data = 'g';
        results[i] = (mc_store_result){MC_STORE_OK, 1};
    }
    return accept_task(instance, task, count, MC_STORE_OK, results);
}
static int32_t put(void* instance, const mc_store_object* objects, size_t count,
                   void** task) {
    struct test_store* store = instance;
    if (count != 1 || objects->key.size > sizeof(store->key))
        return MC_STORE_INVALID;
    const mc_store_slice* slice = request_slice(objects, 0);
    if (!slice || !slice->size || slice->size > sizeof(store->value))
        return MC_STORE_INVALID;
    memcpy(store->key, objects->key.data, objects->key.size);
    store->key_size = objects->key.size;
    memcpy(store->value, slice->data, slice->size);
    store->value_size = slice->size;
    const mc_store_result result = {MC_STORE_OK, slice->size};
    return accept_task(instance, task, count, MC_STORE_OK, &result);
}
static int32_t put_ranges(void* instance, const mc_store_object* objects,
                          size_t count, void** task) {
    // The external-only session test writes a full object in one range.
    if (count == 1 && key_is(objects->key, "external-only"))
        return put(instance, objects, count, task);
    if (count != 1 || !key_is(objects->key, "put")) return MC_STORE_INVALID;
    const mc_store_slice* slice = request_slice(objects, 4096);
    if (!slice || slice->size != 1) return MC_STORE_INVALID;
    const mc_store_result result = {MC_STORE_OK, 1};
    return accept_task(instance, task, count, MC_STORE_OK, &result);
}
static int32_t wait_task(void* instance, void* task, mc_store_result* results,
                         size_t count) {
    struct test_task* batch = task;
    int32_t status = count == batch->count ? batch->status : MC_STORE_INVALID;
    if (status == MC_STORE_OK)
        memcpy(results, batch->results, count * sizeof(*results));
    free(batch);
    --((struct test_store*)instance)->pending;
    return status;
}
static int32_t destroy(void* instance) {
    int pending = ((struct test_store*)instance)->pending;
    free(instance);
    return pending ? MC_STORE_INTERNAL : MC_STORE_OK;
}
#define TEST_PLUGIN(remove_callback, put_ranges_callback) \
    {                                                     \
        .create = create,                                 \
        .destroy = destroy,                               \
        .register_memory = reg,                           \
        .unregister_memory = unreg,                       \
        .put_async = put,                                 \
        .put_ranges_async = put_ranges_callback,          \
        .remove_async = remove_callback,                  \
        .exists_async = exists,                           \
        .get_async = get,                                 \
        .get_ranges_async = get_ranges,                   \
        .wait = wait_task,                                \
    }
const mc_store_plugin* mooncake_external_store_get_api(void) {
    static const mc_store_plugin valid = TEST_PLUGIN(remove_keys, put_ranges);
    static const mc_store_plugin incomplete = TEST_PLUGIN(remove_keys, NULL);
    static const mc_store_plugin shared_keys = TEST_PLUGIN(exists, put_ranges);
    if (getenv("MC_TEST_ABI_FAULT")) return &incomplete;
    return getenv("MC_TEST_SHARED_KEY_CALLBACK") ? &shared_keys : &valid;
}
