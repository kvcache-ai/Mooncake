// Experimental Mooncake external store plugin ABI. C99, same process and
// architecture. Export only mooncake_external_store_get_api, hide internal
// symbols.
#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

enum {
    MC_STORE_OK = 0,
    MC_STORE_MISSING,
    MC_STORE_INVALID,
    MC_STORE_UNSUPPORTED,
    MC_STORE_UNAVAILABLE,
    MC_STORE_INTERNAL,
    MC_STORE_IO_ERROR
};
#define MC_STORE_ABI_VERSION 1u
#define MC_STORE_CAP_DEVICE_MEMORY (UINT64_C(1) << 0)
#define MC_STORE_CAP_RANGE_READ (UINT64_C(1) << 1)
#define MC_STORE_CAP_RANGE_WRITE (UINT64_C(1) << 2)

enum { MC_STORE_HOST = 0, MC_STORE_DEVICE = 1 };

typedef struct {
    const char* data;
    size_t size;
} mc_store_string;
typedef struct {
    void* data;
    size_t size;             // Get capacity, put size, or exact range length.
    uint64_t object_offset;  // Used only for range operations.
} mc_store_slice;
typedef struct {
    mc_store_string key;
    // Read/write requests without slices return MC_STORE_INVALID for this key.
    const mc_store_slice* slices;
    size_t slice_count;
} mc_store_object;
typedef struct {
    int32_t status;
    // Used on successful queries and reads as specified by the callback.
    uint64_t actual_size;
} mc_store_result;

typedef int32_t (*mc_store_batch_fn)(void* instance,
                                     const mc_store_object* objects,
                                     size_t count, void** out_task);

// The table lives until dlclose. All callbacks must contain exceptions.
// Successful create writes a non-null instance. A batch callback returns
// MC_STORE_OK on acceptance and writes a non-null out_task. On error these
// calls retain no handles, descriptors, or payloads.
// create may write a NUL-terminated diagnostic to error.
// config_path is NUL-terminated. create borrows its inputs for the call.
// Batch callbacks borrow keys and slice descriptors only until they return.
// Calls on an instance can be concurrent. The caller keeps payloads and their
// registrations valid and write sources unchanged until wait returns. wait
// consumes the task on every outcome after all access has ended, even on
// timeout. On success it fills one result per key in input order. A global
// wait error applies to every key. The host calls destroy after all other
// calls have returned and all accepted tasks have been consumed. It releases
// the instance and its remaining registrations.
// destroy must stop and join all background threads even on error. The
// host can unload the library immediately after destroy returns.
// V1 extensions append fields. Set struct_size to sizeof(mc_store_plugin).
typedef struct {
    uint32_t abi_version;
    uint32_t struct_size;
    uint64_t capabilities;
    int32_t (*create)(mc_store_string tenant, const char* config_path,
                      void** instance, char* error, size_t error_capacity);
    int32_t (*destroy)(void* instance);
    // Optional; provide both registration callbacks or leave both NULL.
    int32_t (*register_memory)(void* instance, void* addr, size_t size,
                               uint32_t kind, int32_t device_id);
    int32_t (*unregister_memory)(void* instance, void* addr);
    // Range callbacks are required only for their declared capabilities.
    // Only per-key MC_STORE_MISSING confirms absence for reads and deletes.
    // Submission and global wait errors cannot confirm absence.
    // Write a complete object per key from source slices in object-byte order.
    mc_store_batch_fn put_async;
    // Write size bytes from each source slice. Its object_offset is the target
    // byte offset in the object.
    mc_store_batch_fn put_ranges_async;
    // Remove objects by key. Supply no slices.
    mc_store_batch_fn remove_async;
    // Query keys without slices. Report MC_STORE_OK for a hit and
    // MC_STORE_MISSING for a miss. On a hit, actual_size is the logical
    // object size (0 if unavailable).
    mc_store_batch_fn exists_async;
    // Read a complete object into destination slices in object-byte order.
    // Slice sizes are writable capacities. On success, actual_size is the
    // complete object size.
    mc_store_batch_fn get_async;
    // Read each range into its destination slice. object_offset is the source
    // byte offset in the object and size is the exact read length. On success,
    // actual_size is the total bytes read for this key.
    mc_store_batch_fn get_ranges_async;
    int32_t (*wait)(void* instance, void* task, mc_store_result* results,
                    size_t count);
} mc_store_plugin;

// Incompatible layouts must increment MC_STORE_ABI_VERSION.
#if defined(__GNUC__)
__attribute__((visibility("default")))
#endif
const mc_store_plugin*
mooncake_external_store_get_api(void);
#ifdef __cplusplus
}
#endif
