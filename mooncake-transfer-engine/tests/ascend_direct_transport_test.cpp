// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <glog/logging.h>

#include <acl/acl.h>
#include <acl/acl_rt.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include "transfer_engine.h"
#include "transfer_engine_impl.h"
#include "multi_transport.h"
#include "transport/ascend_transport/ascend_direct_transport/ascend_direct_transport.h"
#include "transport/ascend_transport/ascend_direct_transport/context_manager.h"
#include "transport/ascend_transport/ascend_direct_transport/host_memory_pin.h"
#include "transport/ascend_transport/ascend_direct_transport/local_copy_engine.h"
#include "transport/ascend_transport/ascend_direct_transport/shared_host_mapper.h"
#include "transport/ascend_transport/ascend_direct_transport/transfer_executor_base.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"
#include "shared_segment/host_memfd.h"
#include "ascend_allocator.h"
#include "transport/ascend_transport/ascend_direct_transport/hixl_compat.h"
#include "transport/ascend_transport/ascend_direct_transport/adxl_compat.h"
#include "transfer_metadata.h"
#include "transfer_metadata_plugin.h"
#include "config.h"
#include <condition_variable>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <netinet/in.h>
#include <pthread.h>
#include <set>
#include <string>
#include <sys/mman.h>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

using namespace mooncake;

namespace {
constexpr int kDummyRealRoceEngineCount = 16;
constexpr size_t kTransferBufSize = 4096;
constexpr size_t kRegisterMemSize = 1024 * 1024;
constexpr int kTransferStatusMaxRetries = 1000;

// ACL device/context are per-thread; keep the mock that way so engine worker
// threads do not clobber the test thread's current device.
static thread_local int g_device_id = 0;
static int g_device_count = 1;
static std::string g_soc_name = "Ascend910B";
static std::map<int32_t, int32_t> g_physical_device_ids;
static thread_local aclrtContext g_context =
    reinterpret_cast<aclrtContext>(0x10000);
static thread_local aclError g_get_device_result = ACL_ERROR_NONE;
static thread_local aclError g_get_context_result = ACL_ERROR_NONE;
// Submission-thread counters exclude ACL calls made by executor workers.
static thread_local int g_thread_get_device_call_count = 0;
static thread_local int g_thread_get_context_call_count = 0;
static aclError g_memcpy_result = ACL_ERROR_NONE;
static aclError g_memcpy_async_result = ACL_ERROR_NONE;
static int g_memcpy_async_call_count = 0;
static int g_stream_create_count = 0;
static std::vector<std::string> g_memcpy_async_thread_names;
static int g_get_device_call_count = 0;
static int g_set_device_call_count = 0;
static std::set<int> g_set_device_ids;
static std::map<const void*, aclrtMemLocation> g_memory_locations;
// False stands for a thread that never bound a context, which is what the
// signal handling thread looks like when it tears the client down.
static bool g_thread_context_bound = true;
static int g_get_context_block_remaining = 0;
static bool g_get_context_entered = false;
static bool g_release_get_context = true;
static std::mutex g_get_context_mutex;
static std::condition_variable g_get_context_cv;
static std::mutex g_acl_mutex;
static std::atomic<bool> g_null_recent_error{false};
// 0 = no size limit; otherwise aclrtMallocPhysical fails when size > threshold.
static size_t g_malloc_physical_max_success = 0;
static int g_malloc_physical_call_count = 0;

// Ordered ACL events, so a regression test can assert e.g. that the streams
// were aborted before the failed group's host flags were released. The call
// log also records the ACL context bound on the calling thread.
struct AclCall {
    std::string op;
    aclrtContext context;
};
static int g_acl_event_seq = 0;
static int g_last_stream_abort_seq = 0;
static int g_stream_abort_count = 0;
static int g_stream_destroy_count = 0;
static int g_device_free_count = 0;
static std::vector<void*> g_host_allocs;
static std::map<void*, int> g_host_free_seq;
static std::vector<AclCall> g_acl_calls;
// Simulates a D2H completion-flag write that has not landed yet: the copy
// succeeds but the flag keeps its previous value, so the group stays in flight.
static bool g_skip_flag_copy = false;
// Detects two callers inside aclrtMemcpyAsync on the same stream at once. A
// short sleep widens the window so a missing per-device submission lock shows
// up reliably instead of only under unlucky scheduling.
static std::atomic<bool> g_detect_stream_overlap{false};
static std::mutex g_overlap_mutex;
static std::set<aclrtStream> g_inflight_streams;
static int g_stream_overlap_count = 0;

constexpr size_t kMockFlagBytes = sizeof(uint32_t);

// Caller holds g_acl_mutex.
void RecordAclCallLocked(const char* op) {
    AclCall call;
    call.op = op;
    call.context = g_context;
    g_acl_calls.push_back(std::move(call));
}

constexpr uintptr_t kDeviceContextBase = 0x10000;

aclrtContext ContextForDevice(int device_id) {
    return reinterpret_cast<aclrtContext>(kDeviceContextBase +
                                          static_cast<uintptr_t>(device_id));
}

int DeviceForContext(aclrtContext context) {
    const auto value = reinterpret_cast<uintptr_t>(context);
    if (value >= kDeviceContextBase && value < kDeviceContextBase + 1024) {
        return static_cast<int>(value - kDeviceContextBase);
    }
    return -1;
}

namespace mock_acl {
void reset() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_null_recent_error = false;
    g_device_id = 0;
    g_get_device_result = ACL_ERROR_NONE;
    g_get_context_result = ACL_ERROR_NONE;
    g_thread_get_device_call_count = 0;
    g_thread_get_context_call_count = 0;
    g_device_count = 1;
    g_soc_name = "Ascend910B";
    g_physical_device_ids.clear();
    g_context = ContextForDevice(0);
    g_memcpy_result = ACL_ERROR_NONE;
    g_memcpy_async_result = ACL_ERROR_NONE;
    g_memcpy_async_call_count = 0;
    g_stream_create_count = 0;
    g_memcpy_async_thread_names.clear();
    g_get_device_call_count = 0;
    g_set_device_call_count = 0;
    g_set_device_ids.clear();
    g_memory_locations.clear();
    g_thread_context_bound = true;
    {
        std::lock_guard<std::mutex> context_lock(g_get_context_mutex);
        g_get_context_block_remaining = 0;
        g_get_context_entered = false;
        g_release_get_context = true;
        g_get_context_cv.notify_all();
    }
    g_malloc_physical_max_success = 0;
    g_malloc_physical_call_count = 0;
    g_acl_event_seq = 0;
    g_last_stream_abort_seq = 0;
    g_stream_abort_count = 0;
    g_stream_destroy_count = 0;
    g_device_free_count = 0;
    g_host_allocs.clear();
    g_host_free_seq.clear();
    g_acl_calls.clear();
    g_skip_flag_copy = false;
    g_detect_stream_overlap.store(false);
    {
        std::lock_guard<std::mutex> overlap_lock(g_overlap_mutex);
        g_inflight_streams.clear();
        g_stream_overlap_count = 0;
    }
}

void set_malloc_physical_max_success(size_t max_success) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_malloc_physical_max_success = max_success;
}

int malloc_physical_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_malloc_physical_call_count;
}

void set_device_count(int count) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_device_count = count;
}

void set_soc_name(const std::string& soc_name) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_soc_name = soc_name;
}

void set_thread_context_bound(bool bound) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_thread_context_bound = bound;
}

void arm_get_current_context_block() {
    std::lock_guard<std::mutex> lock(g_get_context_mutex);
    g_get_context_block_remaining = 1;
    g_get_context_entered = false;
    g_release_get_context = false;
}

void release_get_current_context_block() {
    std::lock_guard<std::mutex> lock(g_get_context_mutex);
    g_get_context_block_remaining = 0;
    g_release_get_context = true;
    g_get_context_cv.notify_all();
}

bool wait_get_current_context_entered() {
    std::unique_lock<std::mutex> lock(g_get_context_mutex);
    return g_get_context_cv.wait_for(lock, std::chrono::seconds(5),
                                     [] { return g_get_context_entered; });
}

void set_pointer_location(void* ptr, aclrtMemLocationType type, uint32_t id) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    aclrtMemLocation loc;
    loc.id = id;
    loc.type = type;
    g_memory_locations[ptr] = loc;
}

void set_memcpy_result(aclError result) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_memcpy_result = result;
}

void set_memcpy_async_result(aclError result) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_memcpy_async_result = result;
}

int memcpy_async_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_memcpy_async_call_count;
}

std::vector<std::string> memcpy_async_thread_names() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_memcpy_async_thread_names;
}

int stream_create_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_stream_create_count;
}

int get_get_device_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_get_device_call_count;
}

int get_set_device_call_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_set_device_call_count;
}

bool all_devices_covered(int begin, int end_exclusive) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    for (int device = begin; device < end_exclusive; ++device) {
        if (g_set_device_ids.find(device) == g_set_device_ids.end()) {
            return false;
        }
    }
    return true;
}

void set_skip_flag_copy(bool skip) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_skip_flag_copy = skip;
}

int stream_abort_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_stream_abort_count;
}

int stream_destroy_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_stream_destroy_count;
}

int device_free_count() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_device_free_count;
}

int last_stream_abort_seq() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_last_stream_abort_seq;
}

// Returns the ordered event sequence at which host_flags was released, or -1
// when the buffer is still alive.
int host_free_seq(void* host_flags) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    auto it = g_host_free_seq.find(host_flags);
    return it == g_host_free_seq.end() ? -1 : it->second;
}

std::vector<void*> host_allocs() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_host_allocs;
}

std::vector<AclCall> acl_calls() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_acl_calls;
}

void clear_acl_calls() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    g_acl_calls.clear();
}

void set_detect_stream_overlap(bool detect) {
    g_detect_stream_overlap.store(detect);
}

int stream_overlap_count() {
    std::lock_guard<std::mutex> lock(g_overlap_mutex);
    return g_stream_overlap_count;
}
}  // namespace mock_acl

extern "C" {

aclError aclrtGetDeviceCount(uint32_t* count) {
    *count = static_cast<uint32_t>(g_device_count);
    return ACL_ERROR_NONE;
}

aclError aclrtGetDevice(int* deviceId) {
    ++g_thread_get_device_call_count;
    g_get_device_call_count++;
    if (g_get_device_result != ACL_ERROR_NONE) return g_get_device_result;
    *deviceId = g_device_id;
    return ACL_ERROR_NONE;
}

aclError aclrtSetDevice(int deviceId) {
    if (deviceId >= g_device_count) {
        return 1;
    }
    g_device_id = deviceId;
    g_context = ContextForDevice(deviceId);
    g_set_device_call_count++;
    g_set_device_ids.insert(deviceId);
    return ACL_ERROR_NONE;
}

aclError aclrtGetCurrentContext(aclrtContext* context) {
    ++g_thread_get_context_call_count;
    if (g_get_context_result != ACL_ERROR_NONE) return g_get_context_result;
    {
        std::unique_lock<std::mutex> lock(g_get_context_mutex);
        if (g_get_context_block_remaining > 0) {
            --g_get_context_block_remaining;
            g_get_context_entered = true;
            g_get_context_cv.notify_all();
            g_get_context_cv.wait(lock, [] { return g_release_get_context; });
        }
    }
    if (!g_thread_context_bound) {
        return 1;
    }
    *context = g_context;
    return ACL_ERROR_NONE;
}

aclError aclrtSetCurrentContext(aclrtContext context) {
    g_context = context;
    const int device_id = DeviceForContext(context);
    if (device_id >= 0) {
        g_device_id = device_id;
    }
    return ACL_ERROR_NONE;
}

aclError aclrtCreateStreamWithConfig(aclrtStream* stream, uint32_t priority,
                                     uint32_t config) {
    (void)priority;
    (void)config;
    // Every stream must get a distinct handle: the submission-overlap detector
    // below keys on the handle, so returning one shared dummy would make it
    // unable to tell a same-stream overlap from two different streams running
    // concurrently (which is allowed, and the point of per-stream locking).
    static std::atomic<uintptr_t> next_stream_handle{0x5678};
    *stream = reinterpret_cast<aclrtStream>(
        next_stream_handle.fetch_add(1, std::memory_order_relaxed));
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("create_stream");
    ++g_stream_create_count;
    return ACL_ERROR_NONE;
}

aclError aclrtDestroyStream(aclrtStream stream) {
    (void)stream;
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("destroy_stream");
    ++g_stream_destroy_count;
    return ACL_ERROR_NONE;
}

aclError aclrtSynchronizeStreamWithTimeout(aclrtStream stream,
                                           int32_t timeout) {
    (void)stream;
    (void)timeout;
    return ACL_ERROR_NONE;
}

aclError aclrtStreamAbort(aclrtStream stream) {
    (void)stream;
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("abort_stream");
    ++g_stream_abort_count;
    g_last_stream_abort_seq = ++g_acl_event_seq;
    return ACL_ERROR_NONE;
}

aclError aclrtMemcpy(void* dst, size_t destMax, const void* src, size_t count,
                     aclrtMemcpyKind kind) {
    (void)destMax;
    (void)kind;
    aclError result;
    {
        std::lock_guard<std::mutex> lock(g_acl_mutex);
        RecordAclCallLocked("memcpy");
        result = g_memcpy_result;
        if (result == ACL_ERROR_NONE) {
            memcpy(dst, src, count);
        }
    }
    return result;
}

aclError aclrtMemcpyAsync(void* dst, size_t destMax, const void* src,
                          size_t count, aclrtMemcpyKind kind,
                          aclrtStream stream) {
    (void)destMax;
    if (g_detect_stream_overlap.load()) {
        {
            std::lock_guard<std::mutex> lock(g_overlap_mutex);
            if (!g_inflight_streams.insert(stream).second) {
                ++g_stream_overlap_count;
            }
        }
        // Widen the window: without a per-stream submission lock the second
        // copy enters here while the first one is still inside the same
        // mocked stream.
        std::this_thread::sleep_for(std::chrono::microseconds(500));
        {
            std::lock_guard<std::mutex> lock(g_overlap_mutex);
            g_inflight_streams.erase(stream);
        }
    }
    char thread_name[16] = {};
    pthread_getname_np(pthread_self(), thread_name, sizeof(thread_name));

    aclError result;
    {
        std::lock_guard<std::mutex> lock(g_acl_mutex);
        RecordAclCallLocked("memcpy_async");
        result = g_memcpy_async_result;
        ++g_memcpy_async_call_count;
        g_memcpy_async_thread_names.emplace_back(thread_name);
        if (result == ACL_ERROR_NONE) {
            // A completion-flag D2H write that is still queued on the stream.
            const bool pending_flag_write = g_skip_flag_copy &&
                                            kind == ACL_MEMCPY_DEVICE_TO_HOST &&
                                            count == kMockFlagBytes;
            if (!pending_flag_write) {
                memcpy(dst, src, count);
            }
        }
    }
    return result;
}

aclError aclrtPointerGetAttributes(const void* ptr,
                                   aclrtPtrAttributes* attributes) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    auto it = g_memory_locations.find(ptr);
    if (it != g_memory_locations.end()) {
        attributes->location = it->second;
    } else {
        attributes->location.id = 0;
        attributes->location.type = ACL_MEM_LOCATION_TYPE_HOST;
    }
    return ACL_ERROR_NONE;
}

const char* aclrtGetSocName() {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    return g_soc_name.c_str();
}

const char* aclGetRecentErrMsg() {
    return g_null_recent_error ? nullptr : "mock acl error message";
}

aclError aclrtGetPhyDevIdByLogicDevId(int32_t logic_dev_id,
                                      int32_t* physical_dev_id) {
    const auto it = g_physical_device_ids.find(logic_dev_id);
    *physical_dev_id =
        it == g_physical_device_ids.end() ? logic_dev_id : it->second;
    return ACL_ERROR_NONE;
}

// The direct ACL VMM path converts the user device id
// (ASCEND_RT_VISIBLE_DEVICES index) to a driver logical id before granting
// access. The mock keeps the identity mapping so VMM allocations succeed
// without a real device.
aclError aclrtGetLogicDevIdByUserDevId(int32_t user_dev_id,
                                       int32_t* logic_dev_id) {
    *logic_dev_id = user_dev_id;
    return ACL_ERROR_NONE;
}

aclError aclrtMallocPhysical(aclrtDrvMemHandle* handle, size_t size,
                             aclrtPhysicalMemProp* prop, uint32_t flags) {
    (void)prop;
    (void)flags;
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    ++g_malloc_physical_call_count;
    if (g_malloc_physical_max_success > 0 &&
        size > g_malloc_physical_max_success) {
        return ACL_ERROR_FAILURE;
    }
    *handle = reinterpret_cast<aclrtDrvMemHandle>(malloc(1));
    return *handle ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtReserveMemAddress(void** va, size_t size, size_t alignment,
                                void* hint_addr, uint32_t page_type) {
    (void)alignment;
    (void)hint_addr;
    (void)page_type;
    // Stub VA only — do not malloc(size) (best-effort tests use multi-GB
    // sizes).
    (void)size;
    constexpr size_t kStubVaBytes = 64;
    *va = malloc(kStubVaBytes);
    return *va ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtMapMem(void* va, size_t size, size_t offset,
                     aclrtDrvMemHandle handle, size_t map_offset) {
    (void)va;
    (void)size;
    (void)offset;
    (void)handle;
    (void)map_offset;
    return ACL_ERROR_NONE;
}

aclError aclrtFreePhysical(aclrtDrvMemHandle handle) {
    free(handle);
    return ACL_ERROR_NONE;
}

aclError aclrtReleaseMemAddress(void* va) {
    free(va);
    return ACL_ERROR_NONE;
}

aclError aclrtUnmapMem(void* va) {
    (void)va;
    return ACL_ERROR_NONE;
}

aclError aclrtMallocHost(void** host_ptr, size_t size) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("malloc_host");
    *host_ptr = malloc(size);
    if (*host_ptr != nullptr) {
        g_host_allocs.push_back(*host_ptr);
    }
    return *host_ptr ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtMalloc(void** dev_ptr, size_t size, aclrtMemMallocPolicy policy) {
    (void)policy;
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("malloc_device");
    *dev_ptr = malloc(size);
    return *dev_ptr ? ACL_ERROR_NONE : ACL_ERROR_FAILURE;
}

aclError aclrtFree(void* dev_ptr) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("free_device");
    ++g_device_free_count;
    free(dev_ptr);
    return ACL_ERROR_NONE;
}

aclError aclrtFreeHost(void* host_ptr) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    RecordAclCallLocked("free_host");
    g_host_free_seq[host_ptr] = ++g_acl_event_seq;
    free(host_ptr);
    return ACL_ERROR_NONE;
}
}

static hixl::Status g_connect_result = hixl::SUCCESS;
static hixl::Status g_disconnect_result = hixl::SUCCESS;
static hixl::Status g_transfer_result = hixl::SUCCESS;
static hixl::Status g_initialize_result = hixl::SUCCESS;
static hixl::Status g_transfer_async_result = hixl::SUCCESS;
static hixl::Status g_get_transfer_status_result = hixl::SUCCESS;
static hixl::Status g_register_mem_result = hixl::SUCCESS;
static int g_register_mem_block_remaining = 0;
static bool g_register_mem_entered = false;
static bool g_release_register_mem = false;
static bool g_block_get_status = false;
static bool g_get_status_entered = false;
static bool g_release_get_status = false;
static int g_transfer_sync_block_remaining = 0;
static bool g_transfer_sync_entered = false;
static bool g_release_transfer_sync = false;
static std::condition_variable g_adxl_cv;
static hixl::TransferStatus g_transfer_status_enum =
    hixl::TransferStatus::COMPLETED;
static std::deque<hixl::Status> g_transfer_results;
static std::deque<hixl::Status> g_transfer_async_results;
static std::deque<hixl::Status> g_initialize_results;
static std::deque<hixl::Status> g_register_mem_results;
static std::deque<hixl::Status> g_deregister_mem_results;
static std::vector<int> g_registered_devices;
static std::vector<std::string> g_initialize_names;
static std::vector<uintptr_t> g_registered_mem_handles;
static std::vector<uintptr_t> g_deregistered_mem_handles;
static std::set<std::string> g_connected;
static std::mutex g_mutex;
static bool g_was_initialize_called = false;
static int g_next_handle = 1;
static int g_connect_count = 0;
static int g_disconnect_count = 0;
static int g_transfer_count = 0;
static std::vector<int> g_transfer_devices;
static std::vector<hixl::TransferOpDesc> g_last_op_descs;
static int g_transfer_async_count = 0;
static int g_register_mem_count = 0;
static int g_deregister_mem_count = 0;
static bool g_last_local_only = false;
static std::string g_last_connect_target;
static std::vector<std::string> g_connect_targets;
static hixl::Status g_get_capability_result = hixl::SUCCESS;
static int32_t g_get_capability_value = 0;
static std::map<std::string, std::string> g_last_init_options;
static std::map<void*, size_t> g_adxl_malloc_sizes;

namespace adxl_mock {
void reset() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connect_result = hixl::SUCCESS;
    g_disconnect_result = hixl::SUCCESS;
    g_block_get_status = false;
    g_get_status_entered = false;
    g_release_get_status = true;
    g_transfer_sync_block_remaining = 0;
    g_transfer_sync_entered = false;
    g_release_transfer_sync = true;
    g_adxl_cv.notify_all();
    g_transfer_result = hixl::SUCCESS;
    g_initialize_result = hixl::SUCCESS;
    g_transfer_async_result = hixl::SUCCESS;
    g_get_transfer_status_result = hixl::SUCCESS;
    g_register_mem_result = hixl::SUCCESS;
    g_register_mem_block_remaining = 0;
    g_register_mem_entered = false;
    g_release_register_mem = true;
    g_transfer_status_enum = hixl::TransferStatus::COMPLETED;
    g_transfer_results.clear();
    g_transfer_async_results.clear();
    g_initialize_results.clear();
    g_register_mem_results.clear();
    g_deregister_mem_results.clear();
    g_registered_devices.clear();
    g_initialize_names.clear();
    g_registered_mem_handles.clear();
    g_deregistered_mem_handles.clear();
    g_connected.clear();
    g_was_initialize_called = false;
    g_next_handle = 1;
    g_connect_count = 0;
    g_disconnect_count = 0;
    g_transfer_count = 0;
    g_transfer_devices.clear();
    g_last_op_descs.clear();
    g_transfer_async_count = 0;
    g_register_mem_count = 0;
    g_deregister_mem_count = 0;
    g_last_local_only = false;
    g_last_connect_target.clear();
    g_connect_targets.clear();
    g_get_capability_result = hixl::SUCCESS;
    g_get_capability_value = 0;
    g_last_init_options.clear();
    g_adxl_malloc_sizes.clear();
}

std::vector<hixl::TransferOpDesc> get_last_op_descs() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_op_descs;
}

void set_capability_result(hixl::Status status, int32_t value) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_get_capability_result = status;
    g_get_capability_value = value;
}

void set_connect_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connect_result = status;
}

void set_disconnect_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_disconnect_result = status;
}

void arm_register_mem_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_register_mem_block_remaining = 1;
    g_register_mem_entered = false;
    g_release_register_mem = false;
}

void release_register_mem_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_register_mem_block_remaining = 0;
    g_release_register_mem = true;
    g_adxl_cv.notify_all();
}

bool wait_register_mem_entered() {
    std::unique_lock<std::mutex> lock(g_mutex);
    return g_adxl_cv.wait_for(lock, std::chrono::seconds(5),
                              [] { return g_register_mem_entered; });
}

void arm_transfer_sync_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_sync_block_remaining = 1;
    g_transfer_sync_entered = false;
    g_release_transfer_sync = false;
}

void release_transfer_sync_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_sync_block_remaining = 0;
    g_release_transfer_sync = true;
    g_adxl_cv.notify_all();
}

bool wait_transfer_sync_entered() {
    std::unique_lock<std::mutex> lock(g_mutex);
    return g_adxl_cv.wait_for(lock, std::chrono::seconds(5),
                              [] { return g_transfer_sync_entered; });
}

void arm_get_status_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_block_get_status = true;
    g_get_status_entered = false;
    g_release_get_status = false;
}

void release_get_status_block() {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_block_get_status = false;
    g_release_get_status = true;
    g_transfer_status_enum = hixl::TransferStatus::COMPLETED;
    g_adxl_cv.notify_all();
}

bool wait_get_status_entered() {
    std::unique_lock<std::mutex> lock(g_mutex);
    return g_adxl_cv.wait_for(lock, std::chrono::seconds(5),
                              [] { return g_get_status_entered; });
}

void set_transfer_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_result = status;
    g_transfer_results.clear();
}

void set_transfer_sequence(const std::vector<hixl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_results.assign(statuses.begin(), statuses.end());
}

void set_transfer_async_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_async_result = status;
    g_transfer_async_results.clear();
}

void set_transfer_async_sequence(const std::vector<hixl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_async_results.assign(statuses.begin(), statuses.end());
}

void set_get_transfer_status_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_get_transfer_status_result = status;
}

void set_transfer_status_enum(hixl::TransferStatus status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_transfer_status_enum = status;
}

void set_initialize_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_initialize_result = status;
}

void set_initialize_sequence(const std::vector<hixl::Status>& statuses) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_initialize_results.assign(statuses.begin(), statuses.end());
}

std::vector<std::string> get_initialize_names() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_initialize_names;
}

void set_register_mem_result(hixl::Status status) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_register_mem_result = status;
}

bool was_initialize_called() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_was_initialize_called;
}

int get_transfer_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_transfer_count;
}

int get_transfer_async_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_transfer_async_count;
}

int get_connect_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_connect_count;
}

int get_disconnect_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_disconnect_count;
}

int get_register_mem_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_register_mem_count;
}

bool get_last_local_only() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_local_only;
}

int get_deregister_mem_count() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_deregister_mem_count;
}

std::vector<uintptr_t> get_registered_mem_handles() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_registered_mem_handles;
}

std::vector<uintptr_t> get_deregistered_mem_handles() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_deregistered_mem_handles;
}

std::string get_last_connect_target() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_connect_target;
}

std::vector<std::string> get_connect_targets() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_connect_targets;
}

std::map<std::string, std::string> get_last_init_options() {
    std::lock_guard<std::mutex> lock(g_mutex);
    return g_last_init_options;
}
}  // namespace adxl_mock

}  // namespace

// Override HIXL methods with strong symbols
namespace hixl {

class Hixl::HixlImpl {};

Hixl::Hixl() = default;
Hixl::~Hixl() = default;

Status Hixl::Initialize(const AscendString& name,
                        const std::map<AscendString, AscendString>& options) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_was_initialize_called = true;
    g_initialize_names.emplace_back(name.GetString());
    g_last_init_options.clear();
    for (const auto& kv : options) {
        g_last_init_options[std::string(kv.first.GetString())] =
            std::string(kv.second.GetString());
    }
    if (!g_initialize_results.empty()) {
        auto result = g_initialize_results.front();
        g_initialize_results.pop_front();
        return result;
    }
    return g_initialize_result;
}

void Hixl::Finalize() {}

Status Hixl::Connect(const AscendString& remote_engine,
                     int32_t timeout_in_millis) {
    (void)timeout_in_millis;
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connected.insert(std::string(remote_engine.GetString()));
    g_last_connect_target = remote_engine.GetString();
    g_connect_targets.push_back(g_last_connect_target);
    g_connect_count++;
    return g_connect_result;
}

Status Hixl::Disconnect(const AscendString& remote_engine,
                        int32_t timeout_in_millis) {
    (void)timeout_in_millis;
    std::lock_guard<std::mutex> lock(g_mutex);
    g_connected.erase(std::string(remote_engine.GetString()));
    g_disconnect_count++;
    return g_disconnect_result;
}

Status Hixl::TransferSync(const AscendString& remote_engine,
                          TransferOp operation,
                          const std::vector<TransferOpDesc>& op_descs,
                          int32_t timeout_in_millis) {
    (void)remote_engine;
    (void)timeout_in_millis;

    (void)operation;

    std::unique_lock<std::mutex> lock(g_mutex);
    g_transfer_count++;
    g_transfer_devices.push_back(g_device_id);
    g_last_op_descs = op_descs;
    hixl::Status result;
    if (!g_transfer_results.empty()) {
        result = g_transfer_results.front();
        g_transfer_results.pop_front();
    } else {
        result = g_transfer_result;
    }
    if (g_transfer_sync_block_remaining > 0) {
        --g_transfer_sync_block_remaining;
        g_transfer_sync_entered = true;
        g_adxl_cv.notify_all();
        g_adxl_cv.wait(lock, [] { return g_release_transfer_sync; });
    }
    return result;
}

Status Hixl::TransferAsync(const AscendString& remote_engine,
                           TransferOp operation,
                           const std::vector<TransferOpDesc>& op_descs,
                           const TransferArgs& optional_args,
                           TransferReq& req) {
    (void)remote_engine;
    (void)operation;
    (void)optional_args;

    hixl::Status result;
    {
        std::lock_guard<std::mutex> lock(g_mutex);
        g_transfer_async_count++;
        g_transfer_devices.push_back(g_device_id);
        g_last_op_descs = op_descs;
        if (!g_transfer_async_results.empty()) {
            result = g_transfer_async_results.front();
            g_transfer_async_results.pop_front();
        } else {
            result = g_transfer_async_result;
        }
        req = reinterpret_cast<TransferReq>(
            static_cast<uintptr_t>(g_next_handle++));
    }
    return result;
}

Status Hixl::GetTransferStatus(const TransferReq& req, TransferStatus& status) {
    (void)req;

    std::unique_lock<std::mutex> lock(g_mutex);
    if (g_block_get_status) {
        g_get_status_entered = true;
        g_adxl_cv.notify_all();
        g_adxl_cv.wait(lock, [] { return g_release_get_status; });
    }
    const hixl::Status result = g_get_transfer_status_result;
    const hixl::TransferStatus status_val = g_transfer_status_enum;
    lock.unlock();
    if (result == hixl::SUCCESS) {
        status = status_val;
    }
    return result;
}

Status Hixl::RegisterMem(const MemDesc& mem, MemType type,
                         MemHandle& mem_handle) {
    (void)type;
    std::unique_lock<std::mutex> lock(g_mutex);
    g_register_mem_count++;
    g_last_local_only = mem.local_only;
    if (!g_register_mem_results.empty()) {
        const auto status = g_register_mem_results.front();
        g_register_mem_results.pop_front();
        if (status != hixl::SUCCESS) return status;
    }
    if (g_register_mem_result != hixl::SUCCESS) {
        return g_register_mem_result;
    }
    if (g_register_mem_block_remaining > 0) {
        --g_register_mem_block_remaining;
        g_register_mem_entered = true;
        g_adxl_cv.notify_all();
        g_adxl_cv.wait(lock, [] { return g_release_register_mem; });
    }
    mem_handle =
        reinterpret_cast<MemHandle>(static_cast<uintptr_t>(g_next_handle++));
    g_registered_mem_handles.push_back(reinterpret_cast<uintptr_t>(mem_handle));
    g_registered_devices.push_back(g_device_id);
    return SUCCESS;
}

Status Hixl::DeregisterMem(MemHandle mem_handle) {
    std::lock_guard<std::mutex> lock(g_mutex);
    g_deregister_mem_count++;
    g_deregistered_mem_handles.push_back(
        reinterpret_cast<uintptr_t>(mem_handle));
    if (!g_deregister_mem_results.empty()) {
        const auto status = g_deregister_mem_results.front();
        g_deregister_mem_results.pop_front();
        return status;
    }
    return SUCCESS;
}

Status Hixl::GetCapability(FeatureType feature_type, int32_t& value) {
    (void)feature_type;
    std::lock_guard<std::mutex> lock(g_mutex);
    value = g_get_capability_value;
    return g_get_capability_result;
}

}  // namespace hixl

// Override ADXL fabric allocator helpers with strong symbols
namespace adxl {

// Unit tests run without an NPU driver. When llm_datadist is linked into the
// transport, adxl::AdxlEngine::MallocMem/FreeMem are no longer null weak
// symbols, so the allocator's fabric path calls them instead of the ACL VMM
// fallback. Keep a small stub allocation (test sizes reach tens of GiB) and
// reuse the ACL mock's size limit to simulate physical allocation failures.

Status AdxlEngine::MallocMem(MemType type, size_t size, void** ptr) {
    (void)type;
    if (ptr == nullptr) {
        return PARAM_INVALID;
    }
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    if (g_malloc_physical_max_success > 0 &&
        size > g_malloc_physical_max_success) {
        return FAILED;
    }
    constexpr size_t kStubVaBytes = 64;
    void* va = malloc(kStubVaBytes);
    if (va == nullptr) {
        return RESOURCE_EXHAUSTED;
    }
    g_adxl_malloc_sizes[va] = size;
    *ptr = va;
    return SUCCESS;
}

Status AdxlEngine::FreeMem(void* ptr) {
    std::lock_guard<std::mutex> lock(g_acl_mutex);
    auto it = g_adxl_malloc_sizes.find(ptr);
    if (it == g_adxl_malloc_sizes.end()) {
        return PARAM_INVALID;
    }
    g_adxl_malloc_sizes.erase(it);
    free(ptr);
    return SUCCESS;
}

}  // namespace adxl

class AscendDirectTransportTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Unit tests mock explicit Connect(); disable auto-connect by default.
        unsetenv("MC_ASCEND_AUTO_CONNECT");
        setenv("ASCEND_AUTO_CONNECT", "0", 1);
        unsetenv("MC_CUSTOM_TOPO_JSON");
        mock_acl::reset();
        adxl_mock::reset();
        globalConfig().ascend_standalone_pairwise = false;

        mock_acl::set_pointer_location(test_buffer_src_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);
        mock_acl::set_pointer_location(test_buffer_dst_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);

        // Initialize ContextManager so ascend transport install can succeed
        // when ascend_agent_mode or RoCE mode is used
        ASSERT_TRUE(ContextManager::getInstance().initialize())
            << "ContextManager must be initialized for ascend transport tests";

        // Initialize glog and set log output to stderr for visibility in docker
        google::InitGoogleLogging("AscendDirectTransportTest");
        FLAGS_minloglevel = 0;       // INFO level
        FLAGS_logtostderr = 1;       // Output to stderr instead of file
        FLAGS_colorlogtostderr = 1;  // Enable color output
    }

    void TearDown() override {
        globalConfig().ascend_standalone_pairwise = false;
        globalConfig().ascend_agent_mode = false;
        unsetenv("MC_ASCEND_AUTO_CONNECT");
        unsetenv("ASCEND_AUTO_CONNECT");
        unsetenv("MC_CUSTOM_TOPO_JSON");
        unsetenv("MC_ASCEND_GLOBAL_RESOURCE_CONFIG");
        unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
        unsetenv("MC_ASCEND_LOCAL_COMM_RES");
        unsetenv("ASCEND_LOCAL_COMM_RES");
        unsetenv("MC_ASCEND_RDMA_TC");
        unsetenv("ASCEND_RDMA_TC");
        unsetenv("MC_ASCEND_RDMA_SL");
        unsetenv("ASCEND_RDMA_SL");
        unsetenv("MC_ASCEND_BUFFER_POOL");
        unsetenv("ASCEND_BUFFER_POOL");
        unsetenv("MC_ASCEND_USE_ASYNC_TRANSFER");
        unsetenv("ASCEND_USE_ASYNC_TRANSFER");
        unsetenv("MC_ASCEND_THREAD_POOL_SIZE");
        unsetenv("ASCEND_THREAD_POOL_SIZE");
        unsetenv("MC_ASCEND_BASE_PORT");
        unsetenv("ASCEND_BASE_PORT");
        unsetenv("HCCL_INTRA_ROCE_ENABLE");
        ContextManager::getInstance().finalize();
        google::ShutdownGoogleLogging();
    }

    std::unique_ptr<AscendDirectTransport> createTransport(
        bool use_async = false,
        const std::string& server_name = "127.0.0.1:20000") {
        if (use_async) {
            setenv("ASCEND_USE_ASYNC_TRANSFER", "1", 1);
        } else {
            unsetenv("ASCEND_USE_ASYNC_TRANSFER");
        }
        auto transport = std::make_unique<AscendDirectTransport>();
        std::string local_server_name = server_name;
        auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
        auto topology = std::make_shared<Topology>();

        if (transport->install(local_server_name, metadata, topology) != 0) {
            return nullptr;
        }
        return transport;
    }

    std::unique_ptr<AscendDirectTransport> createRoutingTransport(
        bool use_async = false) {
        globalConfig().ascend_agent_mode = true;
        ContextManager::getInstance().finalize();
        mock_acl::set_device_count(4);
        if (!ContextManager::getInstance().initialize()) return nullptr;
        setenv("ASCEND_BUFFER_POOL", "0:0", 1);
        return createTransport(use_async);
    }

    Status submitRoutingRequests(
        AscendDirectTransport* transport, Transport::BatchID batch_id,
        std::vector<Transport::TransferRequest>& requests, bool task_entry) {
        if (!task_entry) return transport->submitTransfer(batch_id, requests);
        auto& batch = Transport::toBatchDesc(batch_id);
        const size_t first = batch.task_list.size();
        batch.task_list.resize(first + requests.size());
        std::vector<Transport::TransferTask*> tasks;
        for (size_t i = 0; i < requests.size(); ++i) {
            auto& task = batch.task_list[first + i];
            task.request = &requests[i];
            tasks.push_back(&task);
        }
        return transport->submitTransferTask(tasks);
    }

    struct RemoteSegmentSetup {
        int segment_id = 1;
        std::string name = "remote_server";
        std::string host_ip = "192.168.1.100";
        int port = 30000;
    };

    void addRemoteSegment(std::shared_ptr<TransferMetadata> meta,
                          const RemoteSegmentSetup& s) {
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = s.name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = s.host_ip;
        remote_desc->rank_info.hostPort = s.port;
        remote_desc->rank_info.endpoints.push_back(s.host_ip + ":" +
                                                   std::to_string(s.port));
        meta->addLocalSegment(s.segment_id, s.name, std::move(remote_desc));
    }

    void addMultiEndpointRemoteSegment(
        std::shared_ptr<TransferMetadata> meta, int segment_id,
        const std::string& name, const std::string& host_ip,
        const std::vector<std::string>& endpoints, int32_t dest_device_id = -1,
        uint64_t dest_addr = 0, uint64_t dest_len = 0) {
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = host_ip;
        remote_desc->rank_info.endpoints = endpoints;
        if (dest_device_id >= 0 && dest_len > 0) {
            TransferMetadata::BufferDesc buffer;
            buffer.name = "store";
            buffer.addr = dest_addr;
            buffer.length = dest_len;
            buffer.device_id = dest_device_id;
            remote_desc->buffers.push_back(buffer);
        }
        meta->addLocalSegment(segment_id, name, std::move(remote_desc));
    }

    std::shared_ptr<TransferMetadata> startRemoteMetadataServer(
        const RemoteSegmentSetup& s) {
        auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
        auto remote_desc = std::make_shared<TransferMetadata::SegmentDesc>();
        remote_desc->name = s.name;
        remote_desc->protocol = "ascend";
        remote_desc->rank_info.hostIp = s.host_ip;
        remote_desc->rank_info.hostPort = s.port;
        remote_desc->rank_info.endpoints.push_back(s.name);
        metadata->addLocalSegment(LOCAL_SEGMENT_ID, s.name,
                                  std::move(remote_desc));

        TransferMetadata::RpcMetaDesc rpc_desc;
        rpc_desc.ip_or_host_name = s.host_ip;
        rpc_desc.rpc_port = static_cast<uint16_t>(s.port);
        rpc_desc.sockfd = -1;
        EXPECT_EQ(metadata->addRpcMetaEntry(s.name, rpc_desc), 0);
        return metadata;
    }

    struct TransferWaitResult {
        bool finished;
        bool failed;
        Transport::TransferStatus status;
    };

    TransferWaitResult runLocalCopy(AscendDirectTransport* transport, void* src,
                                    void* dst, size_t len) {
        auto batch_id = transport->allocateBatchID(1);
        if (batch_id == 0) {
            return {false, false, {}};
        }
        std::vector<Transport::TransferRequest> requests;
        Transport::TransferRequest req;
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = src;
        req.target_id = 0;
        req.target_offset = reinterpret_cast<uint64_t>(dst);
        req.length = len;
        requests.push_back(req);
        Status s = transport->submitTransfer(batch_id, requests);
        if (!s.ok()) {
            transport->freeBatchID(batch_id);
            return {false, false, {}};
        }
        auto result = waitForTransfer(transport, batch_id);
        transport->freeBatchID(batch_id);
        return result;
    }

    TransferWaitResult runRemoteTransfer(
        AscendDirectTransport* transport, void* src, int target_id,
        uint64_t target_offset, size_t len,
        Transport::TransferRequest::OpCode opcode =
            Transport::TransferRequest::WRITE) {
        auto batch_id = transport->allocateBatchID(1);
        if (batch_id == 0) {
            return {false, false, {}};
        }
        std::vector<Transport::TransferRequest> requests;
        Transport::TransferRequest req;
        req.opcode = opcode;
        req.source = src;
        req.target_id = target_id;
        req.target_offset = target_offset;
        req.length = len;
        requests.push_back(req);
        Status s = transport->submitTransfer(batch_id, requests);
        if (!s.ok()) {
            transport->freeBatchID(batch_id);
            return {false, false, {}};
        }
        auto result = waitForTransfer(transport, batch_id);
        transport->freeBatchID(batch_id);
        return result;
    }

    void initTestData(size_t size) {
        for (size_t i = 0; i < size; ++i) {
            test_buffer_src_[i] = static_cast<char>(i % 256);
            test_buffer_dst_[i] = 0;
        }
    }

    bool verifyTestData(size_t size) {
        for (size_t i = 0; i < size; ++i) {
            if (test_buffer_dst_[i] != static_cast<char>(i % 256)) {
                return false;
            }
        }
        return true;
    }

    TransferWaitResult waitForTransfer(AscendDirectTransport* transport,
                                       uint64_t batch_id,
                                       size_t task_count = 1) {
        Transport::TransferStatus status{};
        for (size_t task_id = 0; task_id < task_count; ++task_id) {
            bool task_done = false;
            for (int i = 0; i < kTransferStatusMaxRetries; ++i) {
                Status s =
                    transport->getTransferStatus(batch_id, task_id, status);
                if (!s.ok()) {
                    ADD_FAILURE()
                        << "getTransferStatus failed for task " << task_id;
                    return {false, false, status};
                }
                if (status.s == Transport::FAILED) {
                    return {true, true, status};
                }
                if (status.s == Transport::COMPLETED) {
                    task_done = true;
                    break;
                }
                usleep(1000);
            }
            if (!task_done) {
                return {false, false, status};
            }
        }
        return {true, false, status};
    }

    struct FreeDeleter {
        void operator()(void* ptr) const { free(ptr); }
    };

    // Returns a buffer starting on a 2 MiB boundary, as HCCS requires for
    // remote-accessible device memory.
    static std::unique_ptr<void, FreeDeleter> allocateDeviceAlignedBuffer() {
        constexpr size_t kAlignment = 2 * 1024 * 1024;
        return std::unique_ptr<void, FreeDeleter>(
            aligned_alloc(kAlignment, 2 * kAlignment));
    }

    bool connectOneRemotePeer(AscendDirectTransport* transport) {
        if (transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                           "cpu:0", true, true) != 0) {
            return false;
        }
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        initTestData(kTransferBufSize);
        auto result = runRemoteTransfer(transport, test_buffer_src_, 1, 0x10000,
                                        kTransferBufSize);
        return result.finished && !result.failed;
    }

    size_t getLocalBufferCount(AscendDirectTransport* transport) {
        auto segment_desc =
            transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        if (!segment_desc) {
            return 0;
        }
        return segment_desc->buffers.size();
    }

    alignas(4096) char test_buffer_src_[16 * 1024 * 1024];
    alignas(4096) char test_buffer_dst_[16 * 1024 * 1024];
};

// -----------------------------------------------------------------------------
// Basic API tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Basic_ConstructorAndName) {
    auto transport = std::make_unique<AscendDirectTransport>();
    ASSERT_NE(transport, nullptr);
    EXPECT_STREQ(transport->getName(), "ascend_direct");
}

TEST_F(AscendDirectTransportTest, Basic_InstallSuccess) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    EXPECT_TRUE(adxl_mock::was_initialize_called());
}

TEST_F(AscendDirectTransportTest, Basic_InstallFailsWhenAdxlInitializeFails) {
    adxl_mock::set_initialize_result(hixl::FAILED);

    auto transport = std::make_unique<AscendDirectTransport>();
    std::string local_server_name = "127.0.0.1:20000";
    auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
    auto topology = std::make_shared<Topology>();

    int ret = transport->install(local_server_name, metadata, topology);
    EXPECT_NE(ret, 0);
    EXPECT_EQ(adxl_mock::get_initialize_names().size(), 4u);
}

TEST_F(AscendDirectTransportTest,
       Basic_InstallRetriesPortCollisionAndPublishesSuccessfulEndpoint) {
    adxl_mock::set_initialize_sequence(
        {hixl::FAILED, hixl::FAILED, hixl::SUCCESS});

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto names = adxl_mock::get_initialize_names();
    ASSERT_EQ(names.size(), 3u);
    EXPECT_NE(names[0], names[1]);
    EXPECT_NE(names[0], names[2]);
    EXPECT_NE(names[1], names[2]);

    auto local_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_EQ(local_desc->rank_info.endpoints.size(), 1u);
    EXPECT_EQ(local_desc->rank_info.endpoints[0], names[2]);
}

TEST_F(AscendDirectTransportTest,
       FindAdxlListenPort_DoesNotShareAdjacentDeviceBoundary) {
    constexpr int kPortsPerDevice = 100;
    std::vector<int> sockets;
    int base_port = 0;
    for (int candidate = 30000; candidate < 50000; candidate += 1000) {
        bool complete = true;
        for (int offset = 0; offset < kPortsPerDevice; ++offset) {
            const int fd = socket(AF_INET, SOCK_STREAM, 0);
            if (fd < 0) {
                complete = false;
                break;
            }
            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_port = htons(candidate + offset);
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            if (bind(fd, reinterpret_cast<sockaddr*>(&address),
                     sizeof(address)) != 0) {
                close(fd);
                complete = false;
                break;
            }
            sockets.push_back(fd);
        }
        if (complete) {
            base_port = candidate;
            break;
        }
        for (const int fd : sockets) close(fd);
        sockets.clear();
    }
    if (base_port == 0) {
        FAIL() << "Could not reserve a consecutive test port range";
    }

    // Device 0 owns [base, base + 100). Leaving base + 100 free must not
    // let it fall through into device 1's range.
    const auto selected = FindAdxlListenPort(base_port, 0);
    for (const int fd : sockets) close(fd);
    EXPECT_EQ(selected, 0);
}

TEST_F(AscendDirectTransportTest,
       ContextManager_InitializePreservesCallerContext) {
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    constexpr int kCallerDeviceId = 1;

    mock_acl::set_device_count(kDeviceCount);
    ASSERT_EQ(aclrtSetDevice(kCallerDeviceId), ACL_ERROR_NONE);

    ASSERT_TRUE(ContextManager::getInstance().initialize());

    int current_device_id = -1;
    ASSERT_EQ(aclrtGetDevice(&current_device_id), ACL_ERROR_NONE);
    EXPECT_EQ(current_device_id, kCallerDeviceId);
}

TEST_F(AscendDirectTransportTest,
       ContextManager_SetCurrentContextByPhysicalId) {
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    EXPECT_TRUE(ContextManager::getInstance().setCurrentContextByPhysicalId(2));
    EXPECT_FALSE(
        ContextManager::getInstance().setCurrentContextByPhysicalId(99));
}

// -----------------------------------------------------------------------------
// Install tests (dummy real mode, RoCE)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Install_DummyRealModeSkipsGetDevice) {
    globalConfig().ascend_agent_mode = true;
    const int get_device_calls_before = mock_acl::get_get_device_call_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    // allocateLocalSegmentID uses ContextManager instead of aclrtGetDevice,
    // with ContextManager pre-initialized in SetUp. Each local copy engine is
    // created with its engine's context, so install probes no device.
    EXPECT_EQ(mock_acl::get_get_device_call_count(), get_device_calls_before);
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, Install_DummyRealRocePublishes16Endpoints) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(kDummyRealRoceEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager with 16 devices for RoCE test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(),
              kDummyRealRoceEngineCount);
    EXPECT_TRUE(mock_acl::all_devices_covered(0, kDummyRealRoceEngineCount));
    EXPECT_GE(mock_acl::get_set_device_call_count(), kDummyRealRoceEngineCount);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// dummy-real + RoCE: per-engine thread dispatcher, each ADXL engine has
// dedicated thread for data transfer
TEST_F(AscendDirectTransportTest,
       Install_DummyRealModeWithRoce_PerEngineThread) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for per-engine thread test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(),
              static_cast<size_t>(kEngineCount))
        << "dummy-real+RoCE uses per-engine threads, one endpoint per engine";
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// Dummy real mode without RoCE: single engine endpoint, still skips
// aclrtGetDevice
TEST_F(AscendDirectTransportTest,
       Install_DummyRealModeWithoutRoce_SingleEndpoint) {
    globalConfig().ascend_agent_mode = true;
    mock_acl::set_device_count(1);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");  // Ensure non-RoCE path
    const int get_device_calls_before = mock_acl::get_get_device_call_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    // allocateLocalSegmentID uses ContextManager instead of aclrtGetDevice, and
    // the local copy engines take their context from it as well.
    EXPECT_EQ(mock_acl::get_get_device_call_count(), get_device_calls_before);
    auto metadata = transport->meta();
    ASSERT_NE(metadata, nullptr);
    auto local_desc = metadata->getSegmentDescByID(0);
    ASSERT_NE(local_desc, nullptr);
    EXPECT_EQ(local_desc->rank_info.endpoints.size(), 1u)
        << "dummy real without RoCE should publish single endpoint";
    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Dummy-real flow tests (dummy registers memory, forwards to real, real
// executes transfer)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, DummyReal_LocalCopy_Success) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Local copy in dummy-real mode should succeed";
    EXPECT_TRUE(verifyTestData(kTransferBufSize));

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_RemoteTransfer_Success) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Remote transfer in dummy-real mode should succeed";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_RemoteTransfer_Async_Success) {
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::COMPLETED);

    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Async remote transfer in dummy-real mode should succeed";
    EXPECT_GT(adxl_mock::get_transfer_async_count(), 0)
        << "ADXL TransferAsync should have been called";

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       DummyReal_SubmitTransfer_UsesRegisteredEngine) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    initTestData(kTransferBufSize);

    const auto saved_context = g_context;
    g_context = nullptr;
    g_get_device_result = 1;
    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    g_get_device_result = ACL_ERROR_NONE;
    g_context = saved_context;
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Registered local memory must route without aclrtGetDevice";

    globalConfig().ascend_agent_mode = false;
}

// The local buffer in READ is the destination; in WRITE it is the source.
// Both submission APIs must route it when the submitter has no context.
TEST_F(AscendDirectTransportTest, RegisteredHostBatchFromFreshWorker) {
    for (bool roce : {false, true}) {
        if (roce)
            setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
        else
            unsetenv("HCCL_INTRA_ROCE_ENABLE");
        for (bool async : {false, true}) {
            for (bool task_entry : {false, true}) {
                auto transport = createRoutingTransport(async);
                ASSERT_NE(transport, nullptr);
                ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
                ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
                addRemoteSegment(transport->meta(),
                                 {1, "remote_server", "192.168.1.200", 40000});
                std::vector<Transport::TransferRequest> requests(2);
                for (auto& request : requests) {
                    request.target_id = 1;
                    request.target_offset = 0x10000;
                    request.length = kTransferBufSize;
                }
                requests[0].source = test_buffer_src_;
                requests[0].opcode = Transport::TransferRequest::WRITE;
                requests[1].source = test_buffer_dst_;
                requests[1].opcode = Transport::TransferRequest::READ;
                const auto batch_id = transport->allocateBatchID(2);
                {
                    std::lock_guard<std::mutex> lock(g_mutex);
                    g_transfer_devices.clear();
                }
                std::thread worker([&] {
                    g_context = nullptr;
                    g_get_device_result =
                        1;  // would fail the old submission path
                    const int context_calls = g_thread_get_context_call_count;
                    const int device_calls = g_thread_get_device_call_count;
                    ::testing::internal::CaptureStderr();
                    const auto status = submitRoutingRequests(
                        transport.get(), batch_id, requests, task_entry);
                    const auto log = ::testing::internal::GetCapturedStderr();
                    ASSERT_TRUE(status.ok()) << status.message();
                    EXPECT_EQ(log.find("aclrtGetDevice failed"),
                              std::string::npos)
                        << log;
                    EXPECT_EQ(g_thread_get_context_call_count - context_calls,
                              1);
                    EXPECT_EQ(g_thread_get_device_call_count, device_calls);
                    const auto result = waitForTransfer(
                        transport.get(), batch_id, requests.size());
                    EXPECT_TRUE(result.finished);
                    EXPECT_FALSE(result.failed);
                });
                worker.join();
                {
                    std::lock_guard<std::mutex> lock(g_mutex);
                    auto devices = g_transfer_devices;
                    std::sort(devices.begin(), devices.end());
                    EXPECT_EQ(devices, (std::vector<int>{1, 3}));
                }
                EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
            }
        }
    }
}

TEST_F(AscendDirectTransportTest, FallbackRoutesMixedBatchWithoutDeviceLookup) {
    for (bool task_entry : {false, true}) {
        SCOPED_TRACE(task_entry ? "task API" : "batch API");
        globalConfig().ascend_standalone_pairwise = true;
        std::vector<char> shared_buffer(kRegisterMemSize);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        // Keep two single-engine ranges alongside a pairwise multi-engine
        // range.
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", false, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", false, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(shared_buffer.data(),
                                                 shared_buffer.size(), "cpu:0",
                                                 true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(5);
        for (auto& request : requests) {
            request.source = shared_buffer.data();
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        requests[0].source = test_buffer_src_;
        requests[1].source = test_buffer_dst_;
        requests[1].opcode = Transport::TransferRequest::READ;
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        size_t task_count = 0;
        // Context-less submits route each registered buffer independently,
        // including repeated submissions under the same BatchID.
        for (int caller : {0, 2}) {
            ASSERT_EQ(aclrtSetDevice(caller), ACL_ERROR_NONE);
            g_context = nullptr;
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                g_transfer_devices.clear();
            }
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count - device_calls, 0);
            EXPECT_EQ(g_context, nullptr);
            task_count += requests.size();
            const auto result =
                waitForTransfer(transport.get(), batch_id, task_count);
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            std::lock_guard<std::mutex> lock(g_mutex);
            auto devices = g_transfer_devices;
            EXPECT_NE(std::find(devices.begin(), devices.end(), 3),
                      devices.end());
            EXPECT_NE(std::find(devices.begin(), devices.end(), 1),
                      devices.end());
            for (int engine : devices) {
                EXPECT_GE(engine, 0);
                EXPECT_LT(engine, 4);
            }
            auto& batch = Transport::toBatchDesc(batch_id);
            for (size_t i = task_count - requests.size(); i < task_count; ++i) {
                ASSERT_EQ(batch.task_list[i].slice_list.size(), 1);
                const int engine =
                    batch.task_list[i].slice_list[0]->ascend_direct.engine_id;
                const size_t request_index = i % requests.size();
                if (request_index == 0)
                    EXPECT_EQ(engine, 3);
                else if (request_index == 1)
                    EXPECT_EQ(engine, 1);
                else {
                    EXPECT_GE(engine, 0);
                    EXPECT_LT(engine, 4);
                }
            }
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, UntrackedHostBuffersShareCallerLookup) {
    for (bool task_entry : {false, true}) {
        SCOPED_TRACE(task_entry ? "task API" : "batch API");
        setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        // The legacy pool path can submit host buffers without a direct
        // registration. No local routing record exists for these addresses.
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(3);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        const auto batch_id = transport->allocateBatchID(requests.size());
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id, requests,
                                          task_entry)
                        .ok());
        EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
        EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
        const auto result =
            waitForTransfer(transport.get(), batch_id, requests.size());
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, RegisteredRangesHandleAbsentCallerContext) {
    for (bool task_entry : {false, true}) {
        globalConfig().ascend_standalone_pairwise = true;
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(4);
        for (size_t i = 0; i < requests.size(); ++i) {
            auto& request = requests[i];
            request.source = i % 2 == 0 ? test_buffer_src_ : test_buffer_dst_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        for (int failure : {0, 1}) {
            const auto batch_id = transport->allocateBatchID(requests.size());
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                g_transfer_devices.clear();
            }
            std::thread worker([&] {
                SCOPED_TRACE(task_entry ? "task API" : "batch API");
                SCOPED_TRACE(failure);
                // ACL may report an unbound thread as null or a query error.
                if (failure == 0) g_context = nullptr;
                if (failure == 1) g_get_context_result = 1;
                const int context_calls = g_thread_get_context_call_count;
                const int device_calls = g_thread_get_device_call_count;
                ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry)
                                .ok());
                EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
                EXPECT_EQ(g_thread_get_device_call_count - device_calls, 0);
                const auto result =
                    waitForTransfer(transport.get(), batch_id, requests.size());
                EXPECT_TRUE(result.finished);
                EXPECT_FALSE(result.failed);
            });
            worker.join();
            {
                std::lock_guard<std::mutex> lock(g_mutex);
                auto devices = g_transfer_devices;
                ASSERT_FALSE(devices.empty());
                for (int engine : devices) {
                    EXPECT_GE(engine, 0);
                    EXPECT_LT(engine, 4);
                }
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
        }
    }
}

TEST_F(AscendDirectTransportTest, MetadataRejectsInvalidSpansBeforeDispatch) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        auto* first = test_buffer_src_ + 0x1000;
        auto* second = test_buffer_src_ + 0x2000;
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(
            transport->registerLocalMemory(first, 0x1000, "cpu:0", true, true),
            0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(
            transport->registerLocalMemory(second, 0x1000, "cpu:0", true, true),
            0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        g_context = nullptr;
        struct InvalidSpan {
            void* address;
            size_t length;
        };
        const std::vector<InvalidSpan> spans = {
            {test_buffer_src_ + 0x0f00, 0x200},  // starts before registration
            {test_buffer_src_ + 0x1f00,
             0x200},  // crosses adjacent registrations
            {test_buffer_src_ + 0x2f00, 0x200},  // extends beyond registration
            {first, 0},
            {reinterpret_cast<void*>(UINTPTR_MAX - 8), 16},
        };
        for (const auto& span : spans) {
            SCOPED_TRACE(task_entry ? "task API" : "batch API");
            const auto batch_id = transport->allocateBatchID(2);
            std::vector<Transport::TransferRequest> requests(2);
            for (auto& request : requests) {
                request.source = first;
                request.length = kTransferBufSize;
                request.opcode = Transport::TransferRequest::WRITE;
                request.target_id = 1;
                request.target_offset = 0x10000;
            }
            // A valid first request must not hide an invalid later span.
            requests[1].source = span.address;
            requests[1].length = span.length;
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id,
                                               requests, task_entry)
                             .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count, device_calls);
            if (task_entry) {
                for (size_t i = 0; i < requests.size(); ++i) {
                    Transport::TransferStatus status;
                    ASSERT_TRUE(
                        transport->getTransferStatus(batch_id, i, status).ok());
                    EXPECT_EQ(status.s, Transport::FAILED);
                }
            } else {
                EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
        }
        EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    }
}

TEST_F(AscendDirectTransportTest, MetadataRejectsInvalidEngineIds) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        g_context = nullptr;
        for (int engine : {-1, 4}) {
            TransferMetadata::BufferDesc buffer{};
            buffer.addr = reinterpret_cast<uintptr_t>(test_buffer_src_);
            buffer.length = kRegisterMemSize;
            buffer.device_id = engine;
            ASSERT_EQ(transport->meta()->addLocalMemoryBuffer(buffer, false),
                      0);
            const auto batch_id = transport->allocateBatchID(1);
            std::vector<Transport::TransferRequest> requests(1);
            requests[0].source = test_buffer_src_;
            requests[0].length = kTransferBufSize;
            const int context_calls = g_thread_get_context_call_count;
            EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id,
                                               requests, task_entry)
                             .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            if (task_entry) {
                Transport::TransferStatus status;
                ASSERT_TRUE(
                    transport->getTransferStatus(batch_id, 0, status).ok());
                EXPECT_EQ(status.s, Transport::FAILED);
            }
            EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
            ASSERT_EQ(transport->meta()->removeLocalMemoryBuffer(
                          test_buffer_src_, false),
                      0);
        }
    }
}

TEST_F(AscendDirectTransportTest, MetadataScansNestedRegistrationRanges) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_ + 0x100, 0x80,
                                             "cpu:0", true, true),
              0);
    ASSERT_TRUE(transport->meta()
                    ->getCachedSegmentDescByID(LOCAL_SEGMENT_ID)
                    ->buffer_range_index.overlaps());
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    const auto saved_context = g_context;
    g_context = nullptr;
    g_get_device_result = 1;
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_ + 0x140, 1, 0x10000, 0x200);
    g_get_device_result = ACL_ERROR_NONE;
    g_context = saved_context;
    EXPECT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_EQ(g_transfer_devices.back(), 3);
}

TEST_F(AscendDirectTransportTest, FallbackRefreshesMetadataOnNextSubmit) {
    for (bool task_entry : {false, true}) {
        setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        for (void* buffer : {test_buffer_src_, test_buffer_dst_}) {
            ASSERT_EQ(transport->registerLocalMemory(buffer, kRegisterMemSize,
                                                     "cpu:0", true, true),
                      0);
        }
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        requests[0].source = test_buffer_src_;
        requests[1].source = test_buffer_dst_;
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        for (size_t submit = 0; submit < 2; ++submit) {
            g_context = nullptr;
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count, device_calls);
            const auto result = waitForTransfer(transport.get(), batch_id,
                                                (submit + 1) * requests.size());
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            auto& batch = Transport::toBatchDesc(batch_id);
            EXPECT_EQ(batch.task_list[submit * 2]
                          .slice_list[0]
                          ->ascend_direct.engine_id,
                      3);
            EXPECT_EQ(batch.task_list[submit * 2 + 1]
                          .slice_list[0]
                          ->ascend_direct.engine_id,
                      submit == 0 ? 3 : 1);
            if (submit == 0) {
                // The next submit under the same BatchID must see the new
                // registration instead of retaining an earlier snapshot.
                ASSERT_EQ(
                    transport->unregisterLocalMemory(test_buffer_dst_, true),
                    0);
                ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
                ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_,
                                                         kRegisterMemSize,
                                                         "cpu:0", true, true),
                          0);
            }
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, BoundContextBatchKeepsCallerEngine) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_dst_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(8);
        for (size_t i = 0; i < requests.size(); ++i) {
            requests[i].source =
                i % 2 == 0 ? test_buffer_src_ : test_buffer_dst_;
            requests[i].opcode = Transport::TransferRequest::WRITE;
            requests[i].target_id = 1;
            requests[i].target_offset = 0x10000;
            requests[i].length = kTransferBufSize;
        }
        // Each submit keeps the caller-selected engine, even when registered
        // ranges name other engines. Caller lookups do not scale with the
        // batch.
        const auto batch_id = transport->allocateBatchID(2 * requests.size());
        size_t task_count = 0;
        for (int caller : {0, 2}) {
            ASSERT_EQ(aclrtSetDevice(caller), ACL_ERROR_NONE);
            const int context_calls = g_thread_get_context_call_count;
            const int device_calls = g_thread_get_device_call_count;
            ASSERT_TRUE(submitRoutingRequests(transport.get(), batch_id,
                                              requests, task_entry)
                            .ok());
            EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
            EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
            task_count += requests.size();
            const auto result =
                waitForTransfer(transport.get(), batch_id, task_count);
            ASSERT_TRUE(result.finished);
            EXPECT_FALSE(result.failed);
            auto& batch = Transport::toBatchDesc(batch_id);
            for (size_t i = task_count - requests.size(); i < task_count; ++i) {
                ASSERT_EQ(batch.task_list[i].slice_list.size(), 1);
                EXPECT_EQ(
                    batch.task_list[i].slice_list[0]->ascend_direct.engine_id,
                    caller);
            }
            EXPECT_EQ(g_context, ContextForDevice(caller));
        }
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, BoundContextDeviceQueryFailureRejectsSubmit) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        const auto batch_id = transport->allocateBatchID(2);
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        g_get_device_result = 1;
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        ::testing::internal::CaptureStderr();
        const auto status = submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry);
        const auto log = ::testing::internal::GetCapturedStderr();
        g_get_device_result = ACL_ERROR_NONE;
        EXPECT_NE(log.find("aclrtGetDevice failed"), std::string::npos) << log;
        EXPECT_NE(log.find("mock acl error message"), std::string::npos) << log;
        if (status.ok()) {
            const auto result =
                waitForTransfer(transport.get(), batch_id, requests.size());
            EXPECT_TRUE(result.finished);
        }
        EXPECT_FALSE(status.ok());
        EXPECT_EQ(status.code(), Status::Code::kContext);
        EXPECT_NE(status.message().find("aclrtGetDevice failed"),
                  std::string_view::npos);
        EXPECT_NE(status.message().find("mock acl error message"),
                  std::string_view::npos);
        EXPECT_EQ(g_thread_get_context_call_count - context_calls, 1);
        EXPECT_EQ(g_thread_get_device_call_count - device_calls, 1);
        if (task_entry) {
            for (size_t i = 0; i < requests.size(); ++i) {
                Transport::TransferStatus task_status;
                ASSERT_TRUE(
                    transport->getTransferStatus(batch_id, i, task_status)
                        .ok());
                EXPECT_EQ(task_status.s, Transport::FAILED);
            }
        } else {
            EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
        }
        EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, EmbeddedSubmitSkipsCallerAclLookup) {
    for (bool task_entry : {false, true}) {
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);
        ASSERT_EQ(transport->registerLocalMemory(
                      test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
                  0);
        addRemoteSegment(transport->meta(),
                         {1, "remote_server", "192.168.1.200", 40000});
        std::vector<Transport::TransferRequest> requests(2);
        for (auto& request : requests) {
            request.source = test_buffer_src_;
            request.opcode = Transport::TransferRequest::WRITE;
            request.target_id = 1;
            request.target_offset = 0x10000;
            request.length = kTransferBufSize;
        }
        const auto batch_id = transport->allocateBatchID(requests.size());
        g_get_context_result = 1;
        g_get_device_result = 1;
        const int context_calls = g_thread_get_context_call_count;
        const int device_calls = g_thread_get_device_call_count;
        const auto status = submitRoutingRequests(transport.get(), batch_id,
                                                  requests, task_entry);
        g_get_context_result = ACL_ERROR_NONE;
        g_get_device_result = ACL_ERROR_NONE;
        ASSERT_TRUE(status.ok());
        EXPECT_EQ(g_thread_get_context_call_count, context_calls);
        EXPECT_EQ(g_thread_get_device_call_count, device_calls);
        const auto result =
            waitForTransfer(transport.get(), batch_id, requests.size());
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, EmptySubmitHandlesMissingContext) {
    for (bool task_entry : {false, true}) {
        auto transport = createRoutingTransport();
        ASSERT_NE(transport, nullptr);
        const auto batch_id = transport->allocateBatchID(1);
        std::vector<Transport::TransferRequest> requests;
        EXPECT_TRUE(submitRoutingRequests(transport.get(), batch_id, requests,
                                          task_entry)
                        .ok());
        g_context = nullptr;
        const int device_calls = g_thread_get_device_call_count;
        EXPECT_FALSE(submitRoutingRequests(transport.get(), batch_id, requests,
                                           task_entry)
                         .ok());
        EXPECT_EQ(g_thread_get_device_call_count, device_calls);
        EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
        EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
    }
}

TEST_F(AscendDirectTransportTest, RegisteredHostPairwiseUsesEligibleEngine) {
    globalConfig().ascend_standalone_pairwise = true;
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 4);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        const auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                              1, 0x10000, kTransferBufSize);
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
    });
    worker.join();
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_GE(g_transfer_devices.back(), 0);
    EXPECT_LT(g_transfer_devices.back(), 4);
}

TEST_F(AscendDirectTransportTest, RegisteredHostBufferPoolNeedsNoDirectHandle) {
    setenv("MC_ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        const auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                              1, 0x10000, kTransferBufSize);
        EXPECT_TRUE(result.finished);
        EXPECT_FALSE(result.failed);
    });
    worker.join();
    std::lock_guard<std::mutex> lock(g_mutex);
    ASSERT_FALSE(g_transfer_devices.empty());
    EXPECT_EQ(g_transfer_devices.back(), 3);
}

TEST_F(AscendDirectTransportTest, UnroutableBatchDoesNotPublishTasks) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    const auto batch_id = transport->allocateBatchID(1);
    Transport::TransferRequest request{};
    request.source = test_buffer_src_;
    request.length = kTransferBufSize;
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        EXPECT_FALSE(transport->submitTransfer(batch_id, {request}).ok());
    });
    worker.join();
    EXPECT_TRUE(Transport::toBatchDesc(batch_id).task_list.empty());
    EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
}

TEST_F(AscendDirectTransportTest, UnroutablePublishedBatchFailsEveryTask) {
    auto transport = createRoutingTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(3), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    const auto batch_id = transport->allocateBatchID(2);
    auto& batch = Transport::toBatchDesc(batch_id);
    batch.task_list.resize(2);
    std::array<Transport::TransferRequest, 2> requests{};
    std::vector<Transport::TransferTask*> tasks;
    for (size_t i = 0; i < requests.size(); ++i) {
        requests[i].source = test_buffer_src_;
        requests[i].length = i == 0 ? kTransferBufSize : kRegisterMemSize + 1;
        batch.task_list[i].request = &requests[i];
        tasks.push_back(&batch.task_list[i]);
    }
    std::thread worker([&] {
        g_context = nullptr;
        g_get_device_result = 1;
        EXPECT_FALSE(transport->submitTransferTask(tasks).ok());
    });
    worker.join();
    for (size_t i = 0; i < requests.size(); ++i) {
        Transport::TransferStatus status;
        ASSERT_TRUE(transport->getTransferStatus(batch_id, i, status).ok());
        EXPECT_EQ(status.s, Transport::FAILED);
    }
    EXPECT_EQ(adxl_mock::get_transfer_count(), 0);
    EXPECT_TRUE(transport->freeBatchID(batch_id).ok());
}

TEST_F(AscendDirectTransportTest, DummyReal_Memory_RegisterAndUnregister) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);

    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest, DummyReal_Roce_LocalCopy_Success) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for dummy-real RoCE local copy test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runLocalCopy(transport.get(), test_buffer_src_,
                               test_buffer_dst_, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Local copy in dummy-real+RoCE mode (device 0) should succeed";
    EXPECT_TRUE(verifyTestData(kTransferBufSize));

    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       DummyReal_Roce_SameHostSelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = true;
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    ContextManager::getInstance().finalize();
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:9000", "127.0.0.1:9100",
                                          "127.0.0.1:9200", "127.0.0.1:9300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "dummy_real_same_host",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:9200")
        << "Target engine follows dest buffer device_id, not local engine";

    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

TEST_F(AscendDirectTransportTest,
       SameSegment_TwoDestBuffers_ConnectsEachEngine) {
    globalConfig().ascend_agent_mode = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    ContextManager::getInstance().finalize();
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"10.0.0.1:5000", "10.0.0.1:5100",
                                          "10.0.0.1:5200", "10.0.0.1:5300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "two_dests", "10.0.0.1",
                                  endpoints, /*dest_device_id=*/1, 0x10000,
                                  kTransferBufSize);
    auto remote_desc = transport->meta()->getSegmentDescByID(1);
    ASSERT_NE(remote_desc, nullptr);
    TransferMetadata::BufferDesc second;
    second.name = "store";
    second.addr = 0x20000;
    second.length = kTransferBufSize;
    second.device_id = 2;
    remote_desc->buffers.push_back(second);

    auto batch_id = transport->allocateBatchID(2);
    ASSERT_NE(batch_id, 0);
    std::vector<Transport::TransferRequest> requests(2);
    requests[0].opcode = Transport::TransferRequest::WRITE;
    requests[0].source = test_buffer_src_;
    requests[0].target_id = 1;
    requests[0].target_offset = 0x10000;
    requests[0].length = kTransferBufSize;
    requests[1].opcode = Transport::TransferRequest::WRITE;
    requests[1].source = test_buffer_src_;
    requests[1].target_id = 1;
    requests[1].target_offset = 0x20000;
    requests[1].length = kTransferBufSize;
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());
    auto result = waitForTransfer(transport.get(), batch_id, /*task_count=*/2);
    transport->freeBatchID(batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);

    auto targets = adxl_mock::get_connect_targets();
    EXPECT_NE(std::find(targets.begin(), targets.end(), "10.0.0.1:5100"),
              targets.end());
    EXPECT_NE(std::find(targets.begin(), targets.end(), "10.0.0.1:5200"),
              targets.end());

    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Memory registration tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Memory_RegisterAndUnregister) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_UnregisterWithoutCallerContext) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    // Ctrl-C unmounts the store segments from the signal handling thread, which
    // has no context of its own to save and restore.
    mock_acl::set_thread_context_bound(false);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterPassesLocalOnly) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    // remote_accessible=false is local_only=true on the HIXL MemDesc.
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", false, true),
              0);
    EXPECT_TRUE(adxl_mock::get_last_local_only());

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_FALSE(adxl_mock::get_last_local_only());
}

TEST_F(AscendDirectTransportTest, Memory_RegisterStampsBufferDeviceId) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    constexpr int32_t kStampDeviceId = 2;
    g_device_id = kStampDeviceId;
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    auto segment_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    EXPECT_EQ(segment_desc->buffers.back().device_id, kStampDeviceId);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterFailureRollsBackMetadata) {
    adxl_mock::set_register_mem_result(hixl::FAILED);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    const size_t buffer_count_before = getLocalBufferCount(transport.get());
    EXPECT_NE(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterDoesNotPublishBeforeRegistrationCompletes) {
    adxl_mock::arm_register_mem_block();
    setenv("ASCEND_THREAD_POOL_SIZE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    const size_t buffer_count_before = getLocalBufferCount(transport.get());
    std::atomic<int> register_rc{-999};
    std::thread registrar([this, &transport, &register_rc] {
        register_rc = transport->registerLocalMemory(
            test_buffer_src_, kRegisterMemSize, "cpu:0", true, true);
    });

    EXPECT_TRUE(adxl_mock::wait_register_mem_entered());
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before)
        << "metadata exposed the remote buffer while RegisterMem was blocked";

    adxl_mock::release_register_mem_block();
    registrar.join();
    EXPECT_EQ(register_rc.load(), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before + 1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithWildcardLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    mock_acl::set_pointer_location(test_buffer_src_, ACL_MEM_LOCATION_TYPE_HOST,
                                   0);
    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "*", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithUnsupportedLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    EXPECT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "invalid_location", true, true),
              -1);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterWithDeviceLocation) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    mock_acl::set_pointer_location(buffer.get(), ACL_MEM_LOCATION_TYPE_DEVICE,
                                   0);

    EXPECT_EQ(transport->registerLocalMemory(buffer.get(), kRegisterMemSize,
                                             "*", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(buffer.get(), true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RegisterRejectsUnalignedDeviceMem) {
    // hccs:device exports on 2 MiB pages; install snapshots the resolved
    // protocol, so the env only has to be live while the transport installs.
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"hccs:device"})", 1);
    auto transport = createTransport();
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    ASSERT_NE(transport, nullptr);

    // Mirrors a torch_npu caching-allocator sub-block 512 bytes past a 2 MiB
    // boundary, which HCCS cannot export for remote access.
    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    const size_t buffer_count_before = getLocalBufferCount(transport.get());
    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", true, true),
              ERR_INVALID_ARGUMENT);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), buffer_count_before);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterAllowsUnalignedLocalOnlyDeviceMem) {
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"hccs:device"})", 1);
    auto transport = createTransport();
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    // local_only memory is never exported over HCCS, so alignment is moot.
    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", false, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
}

TEST_F(AscendDirectTransportTest,
       Memory_RegisterAllowsUnalignedHostMemWithRemoteAccess) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
}

TEST_F(AscendDirectTransportTest, Memory_RoceAllowsUnalignedDeviceMem) {
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto buffer = allocateDeviceAlignedBuffer();
    ASSERT_NE(buffer, nullptr);
    void* unaligned = static_cast<char*>(buffer.get()) + 512;

    EXPECT_EQ(transport->registerLocalMemory(unaligned, kRegisterMemSize,
                                             "npu:0", true, true),
              0);
    EXPECT_EQ(transport->unregisterLocalMemory(unaligned, true), 0);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
}

TEST_F(AscendDirectTransportTest, Memory_registerLocalMemoryBatch_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    std::vector<Transport::BufferEntry> buffers = {
        {test_buffer_src_, kRegisterMemSize},
        {test_buffer_dst_, kRegisterMemSize},
    };
    EXPECT_EQ(transport->registerLocalMemoryBatch(buffers, "cpu:0"), 0);

    std::vector<void*> addrs = {test_buffer_src_, test_buffer_dst_};
    EXPECT_EQ(transport->unregisterLocalMemoryBatch(addrs), 0);
}

TEST_F(AscendDirectTransportTest, Memory_unregisterLocalMemoryBatch_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    std::vector<Transport::BufferEntry> buffers = {
        {test_buffer_src_, kRegisterMemSize},
    };
    ASSERT_EQ(transport->registerLocalMemoryBatch(buffers, "cpu:0"), 0);

    std::vector<void*> addrs = {test_buffer_src_};
    EXPECT_EQ(transport->unregisterLocalMemoryBatch(addrs), 0);
}

TEST_F(AscendDirectTransportTest,
       DummyReal_Roce_RegisterAndUnregisterUsePerEngineHandles) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kEngineCount = 4;
    mock_acl::set_device_count(kEngineCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize())
        << "Re-init ContextManager for RoCE memory handle test";
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    void* store_buffer = ascend_allocate_memory(kRegisterMemSize, "ascend");
    ASSERT_NE(store_buffer, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(store_buffer, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 1);
    auto segment_desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(segment_desc, nullptr);
    ASSERT_FALSE(segment_desc->buffers.empty());
    EXPECT_EQ(segment_desc->buffers.back().device_id, 0);

    ASSERT_EQ(transport->unregisterLocalMemory(store_buffer, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);

    auto registered_handles = adxl_mock::get_registered_mem_handles();
    auto deregistered_handles = adxl_mock::get_deregistered_mem_handles();
    std::sort(registered_handles.begin(), registered_handles.end());
    std::sort(deregistered_handles.begin(), deregistered_handles.end());
    EXPECT_EQ(deregistered_handles, registered_handles);

    ascend_free_memory("ascend", store_buffer);
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// Batch tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, Pairwise_RegistersAllVisibleEngines) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    struct Case {
        std::vector<int> physical_ids;
        std::vector<size_t> expected_engines;
    };
    const std::vector<Case> cases = {
        {{0, 1, 2, 3}, {0, 1, 2, 3}},
        {{4, 5, 6, 7}, {0, 1, 2, 3}},
        {{4, 6}, {0, 1}},
        {{7}, {0}},
    };
    for (const auto& tc : cases) {
        ContextManager::getInstance().finalize();
        mock_acl::set_device_count(tc.physical_ids.size());
        ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
        g_physical_device_ids.clear();
        for (size_t i = 0; i < tc.physical_ids.size(); ++i) {
            g_physical_device_ids[i] = tc.physical_ids[i];
        }
        ASSERT_TRUE(ContextManager::getInstance().initialize());
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);
        g_registered_devices.clear();
        ASSERT_EQ(
            transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                           kWildcardLocation, true, true),
            0);
        auto desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        ASSERT_EQ(desc->buffers.size(), tc.expected_engines.size());
        ASSERT_EQ(g_registered_devices.size(), tc.expected_engines.size());
        for (size_t i = 0; i < tc.expected_engines.size(); ++i) {
            EXPECT_EQ(desc->buffers[i].addr,
                      reinterpret_cast<uint64_t>(test_buffer_src_));
            EXPECT_EQ(desc->buffers[i].name, kWildcardLocation);
            EXPECT_EQ(desc->buffers[i].device_id,
                      static_cast<int32_t>(tc.expected_engines[i]));
            EXPECT_EQ(g_registered_devices[i],
                      static_cast<int>(tc.expected_engines[i]));
        }
        const int before = adxl_mock::get_deregister_mem_count();
        mock_acl::set_thread_context_bound(false);
        ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
        EXPECT_EQ(adxl_mock::get_deregister_mem_count() - before,
                  static_cast<int>(tc.expected_engines.size()));
        EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);
        mock_acl::set_thread_context_bound(true);
    }
}

TEST_F(AscendDirectTransportTest, Pairwise_OffKeepsOneRegistration) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(4);
    g_physical_device_ids = {{0, 4}, {1, 5}, {2, 6}, {3, 7}};
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 1);
    auto desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(desc->buffers.size(), 1u);
    EXPECT_EQ(desc->buffers.front().device_id, 2);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Pairwise_LocalBuffersStayOnOneEngine) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(4);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, false, true),
              0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 1u);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 1);
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Pairwise_EmbeddedClientKeepsOneEngine) {
    globalConfig().ascend_standalone_pairwise = true;
    g_physical_device_ids = {{0, 7}};
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 1);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 1u);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Pairwise_RejectsBufferPool) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    setenv("ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createTransport();
    unsetenv("ASCEND_BUFFER_POOL");
    ASSERT_NE(transport, nullptr);
    EXPECT_NE(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);
}

TEST_F(AscendDirectTransportTest, Pairwise_PartialRegisterRollsBack) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(4);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    g_register_mem_results = {hixl::SUCCESS, hixl::FAILED};
    EXPECT_NE(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 2);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);
    EXPECT_EQ(adxl_mock::get_registered_mem_handles(),
              adxl_mock::get_deregistered_mem_handles());
}

TEST_F(AscendDirectTransportTest,
       Pairwise_RollbackFailureRetainsHandlesForDeregister) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(4);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    g_register_mem_results = {hixl::SUCCESS, hixl::FAILED};
    g_deregister_mem_results = {hixl::FAILED};
    EXPECT_NE(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 2);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 1);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);

    // Later cleanup must still find and retry the handle that failed rollback.
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 2);
    const auto registered = adxl_mock::get_registered_mem_handles();
    const auto deregistered = adxl_mock::get_deregistered_mem_handles();
    ASSERT_EQ(registered.size(), 1u);
    ASSERT_EQ(deregistered.size(), 2u);
    EXPECT_EQ(deregistered.back(), registered.front());

    // Once cleaned up, another unregister is a no-op.
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 2);
}

TEST_F(AscendDirectTransportTest, Pairwise_DeregisterRetriesFailedHandleOnly) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(4);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    g_deregister_mem_results = {hixl::SUCCESS, hixl::FAILED};
    EXPECT_NE(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 4u);
    EXPECT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count(), 5);
    const auto deregistered = adxl_mock::get_deregistered_mem_handles();
    EXPECT_EQ(deregistered.back(), deregistered[1]);
}

TEST(AscendDeviceMappingTest, ReversesAndBalancesByPhysicalModulo) {
    const std::vector<std::vector<uint32_t>> expected = {
        {7, 6, 5, 4, 3, 2, 1, 0},
        {3, 2, 1, 0, 3, 2, 1, 0},
        {1, 0, 1, 0, 1, 0, 1, 0},
        {0, 0, 0, 0, 0, 0, 0, 0},
    };
    for (size_t row = 0; row < expected.size(); ++row) {
        const uint32_t servers = 8 >> row;
        for (uint32_t physical_id = 0; physical_id < 8; ++physical_id) {
            EXPECT_EQ(ReverseDeviceIndex(physical_id, servers),
                      expected[row][physical_id]);
        }
    }
    EXPECT_EQ(ReverseDeviceIndex(6, 2), 1u);
    EXPECT_EQ(ReverseDeviceIndex(9, 2), 0u);
    EXPECT_FALSE(ReverseDeviceIndex(0, 0));
}

TEST(AscendDeviceMappingTest, DualEngineIndicesAndDistinctCardSelection) {
    // 8-engine same-NUMA neighbor pairing: 0<->1, 2<->3, 4<->5, 6<->7.
    for (size_t primary = 0; primary < 8; ++primary) {
        const auto pair = DualEngineIndices(primary, 8);
        ASSERT_EQ(pair.size(), 2u);
        EXPECT_EQ(pair[0], primary);
        EXPECT_EQ(pair[1], primary ^ size_t{1});
    }
    // Odd count pairs with (primary + 1) % N.
    EXPECT_EQ(DualEngineIndices(0, 3), (std::vector<size_t>{0, 1}));
    EXPECT_EQ(DualEngineIndices(1, 3), (std::vector<size_t>{1, 2}));
    EXPECT_EQ(DualEngineIndices(2, 3), (std::vector<size_t>{2, 0}));
    EXPECT_EQ(DualEngineIndices(0, 1), (std::vector<size_t>{0}));
    EXPECT_TRUE(DualEngineIndices(2, 2).empty());

    // Primary-first dual-engine selection across all 8 segments and 8 clients:
    // never selects same card, keeps 7/8 reads on primary, and balances every
    // server engine to exactly 8 hits total.
    std::map<size_t, int> total_hits;
    for (size_t k = 0; k < 8; ++k) {
        const auto candidates = DualEngineIndices(k, 8);
        std::map<size_t, int> seg_hits;
        for (uint32_t phy = 0; phy < 8; ++phy) {
            const auto selected = SelectRemoteCandidateIndex(
                candidates, phy, [](size_t) { return -1; },
                /*prefer_primary=*/true);
            ASSERT_TRUE(selected.has_value());
            EXPECT_NE(*selected, static_cast<size_t>(phy));
            ++seg_hits[*selected];
            ++total_hits[*selected];
        }
        EXPECT_EQ(seg_hits[k], 7);
        EXPECT_EQ(seg_hits[k ^ size_t{1}], 1);
    }
    for (size_t ep = 0; ep < 8; ++ep) {
        EXPECT_EQ(total_hits[ep], 8);
    }

    // Pairwise all-engine selection (prefer_primary=false) mirrors dual-engine
    // neighbor pairing: intra-host picks the same-NUMA partner card (0<->1,
    // 2<->3, 4<->5, 6<->7 for even N; (i + 1) % N for odd N), never selects
    // the same physical card, and balances 1-to-1 across all server engines.
    const std::vector<size_t> all_eight = {0, 1, 2, 3, 4, 5, 6, 7};
    for (uint32_t phy = 0; phy < 8; ++phy) {
        EXPECT_EQ(SelectRemoteCandidateIndex(
                      all_eight, phy, [](size_t) { return -1; },
                      /*prefer_primary=*/false, /*same_host=*/true),
                  static_cast<size_t>(phy ^ 1u));
    }
    const std::vector<size_t> all_three = {0, 1, 2};
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  all_three, 0, [](size_t) { return -1; }, false, true),
              1u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  all_three, 1, [](size_t) { return -1; }, false, true),
              2u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  all_three, 2, [](size_t) { return -1; }, false, true),
              0u);

    // Explicit physical id lookup overrides raw endpoint index so masked
    // standalone processes (e.g. endpoints {0..3} mapped to physical {4..7})
    // still avoid same-card selection and pair neighbors on same-host.
    const std::vector<size_t> masked_all = {0, 1, 2, 3};
    const std::vector<int32_t> remote_phy = {4, 5, 6, 7};
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_all, 4, [&](size_t idx) { return remote_phy[idx]; },
                  false, true),
              1u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_all, 5, [&](size_t idx) { return remote_phy[idx]; },
                  false, true),
              0u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_all, 6, [&](size_t idx) { return remote_phy[idx]; },
                  false, true),
              3u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_all, 7, [&](size_t idx) { return remote_phy[idx]; },
                  false, true),
              2u);
    const std::vector<size_t> masked_candidates = {1, 2};
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_candidates, 5,
                  [&](size_t idx) { return remote_phy[idx]; }, true),
              2u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_candidates, 6,
                  [&](size_t idx) { return remote_phy[idx]; }, true),
              1u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_candidates, 5,
                  [&](size_t idx) { return remote_phy[idx]; }, false),
              2u);
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_candidates, 6,
                  [&](size_t idx) { return remote_phy[idx]; }, false),
              1u);
}

TEST(AscendDeviceMappingTest, SameHostDetectionAndCrossHostSameCardSelection) {
    const std::string boot_a = "11111111-2222-3333-4444-555555555555";
    const std::string boot_b = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

    // Same kernel boot_id across different containers (different Pod IPs)
    // must be classified as same-host.
    EXPECT_TRUE(
        IsSamePhysicalHost(boot_a, boot_a, "10.244.1.10", "10.244.1.20"));
    // Different kernel boot_id must be classified as cross-host even if IPs
    // happen to match (e.g., identical private/NAT addresses).
    EXPECT_FALSE(IsSamePhysicalHost(boot_a, boot_b, "10.0.0.1", "10.0.0.1"));
    // Fallback when boot_id is absent on either peer.
    EXPECT_TRUE(IsSamePhysicalHost("", "", "127.0.0.1", "10.0.0.2"));
    EXPECT_TRUE(IsSamePhysicalHost("", "", "10.0.0.1", "10.0.0.1"));
    EXPECT_FALSE(IsSamePhysicalHost("", "", "10.0.0.1", "10.0.0.2"));
    EXPECT_TRUE(IsSamePhysicalHost("", "", "", ""));

    // TENT machine_id prefix extraction ("<boot_id>:<etc_machine_id>").
    EXPECT_EQ(ExtractBootIdFromMachineId(boot_a + ":container-machine-id-1"),
              boot_a);
    EXPECT_EQ(ExtractBootIdFromMachineId(boot_b), boot_b);
    EXPECT_TRUE(ExtractBootIdFromMachineId("synthetic-host-id").empty());

    // Cross-host dual-engine (prefer_primary=true, same_host=false):
    // deliberately prefer the same physical card when present in [primary,
    // partner], otherwise stay on the NUMA-local primary engine. Across 8
    // clients x 8 segments every server engine still gets exactly 8 hits.
    std::map<size_t, int> total_hits;
    for (size_t k = 0; k < 8; ++k) {
        const auto candidates = DualEngineIndices(k, 8);
        const size_t partner = k ^ 1;
        std::map<size_t, int> seg_hits;
        for (uint32_t phy = 0; phy < 8; ++phy) {
            const auto selected = SelectRemoteCandidateIndex(
                candidates, phy, [](size_t) { return -1; },
                /*prefer_primary=*/true, /*same_host=*/false);
            ASSERT_TRUE(selected.has_value());
            if (phy == k) {
                EXPECT_EQ(*selected, k);
            } else if (phy == partner) {
                EXPECT_EQ(*selected, partner);
            } else {
                EXPECT_EQ(*selected, k);
            }
            ++seg_hits[*selected];
            ++total_hits[*selected];
        }
        EXPECT_EQ(seg_hits[k], 7);
        EXPECT_EQ(seg_hits[partner], 1);
    }
    for (size_t ep = 0; ep < 8; ++ep) {
        EXPECT_EQ(total_hits[ep], 8);
    }

    // Cross-host pairwise all-engine (prefer_primary=false, same_host=false):
    // every client card always selects the matching physical card on the peer.
    const std::vector<size_t> all_eight = {0, 1, 2, 3, 4, 5, 6, 7};
    for (uint32_t phy = 0; phy < 8; ++phy) {
        EXPECT_EQ(SelectRemoteCandidateIndex(
                      all_eight, phy, [](size_t) { return -1; },
                      /*prefer_primary=*/false, /*same_host=*/false),
                  static_cast<size_t>(phy));
    }

    // Cross-host pairwise with masked remote physical IDs: prefers exact
    // physical match and falls back to local_phy % count when absent.
    const std::vector<size_t> masked_all = {0, 1, 2, 3};
    const std::vector<size_t> masked_candidates = {1, 2};
    const std::vector<int32_t> remote_phy = {4, 5, 6, 7};
    for (uint32_t phy = 4; phy < 8; ++phy) {
        EXPECT_EQ(
            SelectRemoteCandidateIndex(
                masked_all, phy, [&](size_t idx) { return remote_phy[idx]; },
                /*prefer_primary=*/false, /*same_host=*/false),
            static_cast<size_t>(phy - 4));
    }
    EXPECT_EQ(SelectRemoteCandidateIndex(
                  masked_all, 1, [&](size_t idx) { return remote_phy[idx]; },
                  /*prefer_primary=*/false, /*same_host=*/false),
              1u);
    EXPECT_EQ(
        SelectRemoteCandidateIndex(
            masked_candidates, 5, [&](size_t idx) { return remote_phy[idx]; },
            /*prefer_primary=*/true, /*same_host=*/false),
        1u);
    EXPECT_EQ(
        SelectRemoteCandidateIndex(
            masked_candidates, 6, [&](size_t idx) { return remote_phy[idx]; },
            /*prefer_primary=*/true, /*same_host=*/false),
        2u);
    EXPECT_EQ(
        SelectRemoteCandidateIndex(
            masked_candidates, 0, [&](size_t idx) { return remote_phy[idx]; },
            /*prefer_primary=*/true, /*same_host=*/false),
        1u);
}

TEST_F(AscendDirectTransportTest, A5DualEngine_RegistersTwoEnginesPerSegment) {
    globalConfig().ascend_agent_mode = true;
    mock_acl::set_soc_name("Ascend950PR_9579");
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(8);
    g_physical_device_ids.clear();
    for (int i = 0; i < 8; ++i) {
        g_physical_device_ids[i] = i;
    }
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    // Segment on device 0 -> engines {0, 1}; segment on device 2 -> {2, 3}.
    void* buf0 = test_buffer_src_;
    void* buf1 = test_buffer_dst_;
    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(buf0, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{0, 1}));

    ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(buf1, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{2, 3}));

    auto desc = transport->meta()->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(desc->buffers.size(), 4u);
    EXPECT_EQ(desc->rank_info.endpoint_physical_ids.size(), 8u);
    EXPECT_EQ(desc->buffers[0].device_id, 0);
    EXPECT_EQ(desc->buffers[1].device_id, 1);
    EXPECT_EQ(desc->buffers[2].device_id, 2);
    EXPECT_EQ(desc->buffers[3].device_id, 3);

    const int dereg_before = adxl_mock::get_deregister_mem_count();
    ASSERT_EQ(transport->unregisterLocalMemory(buf0, true), 0);
    EXPECT_EQ(adxl_mock::get_deregister_mem_count() - dereg_before, 2);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 2u);
    ASSERT_EQ(transport->unregisterLocalMemory(buf1, true), 0);
    EXPECT_EQ(getLocalBufferCount(transport.get()), 0u);
}

TEST_F(AscendDirectTransportTest, A5DualEngine_NonA5KeepsSingleEngine) {
    globalConfig().ascend_agent_mode = true;
    mock_acl::set_soc_name("Ascend910_9391");
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(8);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{0}));
    EXPECT_EQ(getLocalBufferCount(transport.get()), 1u);
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, A5DualEngine_LocalBuffersStayOnOneEngine) {
    globalConfig().ascend_agent_mode = true;
    mock_acl::set_soc_name("Ascend950PR_9579");
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(8);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(aclrtSetDevice(2), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, false, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{2}));
    EXPECT_EQ(getLocalBufferCount(transport.get()), 1u);
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Pairwise_NonA5RegistersAllEnginesPerSegment) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    mock_acl::set_soc_name("Ascend910_9391");
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(8);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(getLocalBufferCount(transport.get()), 8u);
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, Pairwise_OverridesA5DualEngineToAllEngines) {
    globalConfig().ascend_agent_mode = true;
    globalConfig().ascend_standalone_pairwise = true;
    mock_acl::set_soc_name("Ascend950PR_9579");
    ContextManager::getInstance().finalize();
    mock_acl::set_device_count(8);
    ASSERT_TRUE(ContextManager::getInstance().initialize());
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    g_registered_devices.clear();
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             kWildcardLocation, true, true),
              0);
    EXPECT_EQ(g_registered_devices, (std::vector<int>{0, 1, 2, 3, 4, 5, 6, 7}));
    EXPECT_EQ(getLocalBufferCount(transport.get()), 8u);
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
}

TEST_F(AscendDirectTransportTest, A5DualEngine_ClientRoutesToDistinctCard) {
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    mock_acl::set_device_count(1);
    std::map<std::string, int> total_counts;
    for (int k = 0; k < 8; ++k) {
        const int partner = k ^ 1;
        std::map<std::string, int> counts;
        for (int client_phy = 0; client_phy < 8; ++client_phy) {
            g_physical_device_ids = {{0, client_phy}};
            auto transport = createTransport();
            ASSERT_NE(transport, nullptr);
            auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
            desc->name = "standalone-a5";
            desc->protocol = "ascend";
            desc->rank_info.hostIp = "192.168.1.100";
            for (int ep = 0; ep < 8; ++ep) {
                desc->rank_info.endpoints.push_back("192.168.1.100:" +
                                                    std::to_string(20000 + ep));
                desc->rank_info.endpoint_physical_ids.push_back(ep);
            }
            for (int engine_idx : {k, partner}) {
                TransferMetadata::BufferDesc buffer;
                buffer.addr = dest;
                buffer.length = kRegisterMemSize;
                buffer.device_id = engine_idx;
                desc->buffers.push_back(buffer);
            }
            transport->meta()->addLocalSegment(1, desc->name, std::move(desc));
            const int connects_before = adxl_mock::get_connect_count();
            const auto result = runRemoteTransfer(
                transport.get(), test_buffer_src_, 1, dest, kTransferBufSize);
            ASSERT_TRUE(result.finished);
            ASSERT_FALSE(result.failed);
            EXPECT_EQ(adxl_mock::get_connect_count(), connects_before + 1);
            const std::string chosen = adxl_mock::get_last_connect_target();
            const std::string same_card_ep =
                "192.168.1.100:" + std::to_string(20000 + client_phy);
            EXPECT_NE(chosen, same_card_ep);
            ++counts[chosen];
            ++total_counts[chosen];
        }
        const std::string ep_k = "192.168.1.100:" + std::to_string(20000 + k);
        const std::string ep_p =
            "192.168.1.100:" + std::to_string(20000 + partner);
        EXPECT_EQ(counts[ep_k], 7);
        EXPECT_EQ(counts[ep_p], 1);
    }
    for (int ep = 0; ep < 8; ++ep) {
        EXPECT_EQ(total_counts["192.168.1.100:" + std::to_string(20000 + ep)],
                  8);
    }
}

TEST_F(AscendDirectTransportTest, A5DualEngine_CrossHostClientPrefersSameCard) {
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    const std::string remote_boot_id =
        (LocalHostBootId() == "11111111-2222-3333-4444-555555555555")
            ? "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            : "11111111-2222-3333-4444-555555555555";
    mock_acl::set_device_count(1);
    std::map<std::string, int> total_counts;
    for (int k = 0; k < 8; ++k) {
        const int partner = k ^ 1;
        std::map<std::string, int> counts;
        for (int client_phy = 0; client_phy < 8; ++client_phy) {
            g_physical_device_ids = {{0, client_phy}};
            auto transport = createTransport(false, "10.244.1.10:20000");
            ASSERT_NE(transport, nullptr);
            auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
            desc->name = "standalone-a5-remote";
            desc->protocol = "ascend";
            desc->rank_info.hostIp = "10.244.2.20";
            desc->rank_info.boot_id = remote_boot_id;
            for (int ep = 0; ep < 8; ++ep) {
                desc->rank_info.endpoints.push_back("10.244.2.20:" +
                                                    std::to_string(20000 + ep));
                desc->rank_info.endpoint_physical_ids.push_back(ep);
            }
            for (int engine_idx : {k, partner}) {
                TransferMetadata::BufferDesc buffer;
                buffer.addr = dest;
                buffer.length = kRegisterMemSize;
                buffer.device_id = engine_idx;
                desc->buffers.push_back(buffer);
            }
            transport->meta()->addLocalSegment(1, desc->name, std::move(desc));
            const auto result = runRemoteTransfer(
                transport.get(), test_buffer_src_, 1, dest, kTransferBufSize);
            ASSERT_TRUE(result.finished);
            ASSERT_FALSE(result.failed);
            const std::string chosen = adxl_mock::get_last_connect_target();
            const std::string ep_k = "10.244.2.20:" + std::to_string(20000 + k);
            const std::string ep_p =
                "10.244.2.20:" + std::to_string(20000 + partner);
            if (client_phy == k) {
                EXPECT_EQ(chosen, ep_k);
            } else if (client_phy == partner) {
                EXPECT_EQ(chosen, ep_p);
            } else {
                EXPECT_EQ(chosen, ep_k);
            }
            ++counts[chosen];
            ++total_counts[chosen];
        }
        const std::string ep_k = "10.244.2.20:" + std::to_string(20000 + k);
        const std::string ep_p =
            "10.244.2.20:" + std::to_string(20000 + partner);
        EXPECT_EQ(counts[ep_k], 7);
        EXPECT_EQ(counts[ep_p], 1);
    }
    for (int ep = 0; ep < 8; ++ep) {
        EXPECT_EQ(total_counts["10.244.2.20:" + std::to_string(20000 + ep)], 8);
    }
}

TEST_F(AscendDirectTransportTest,
       A5DualEngine_CrossContainerSameHostAvoidsSameCard) {
    const std::string local_boot_id = LocalHostBootId();
    if (local_boot_id.empty()) {
        GTEST_SKIP() << "Host kernel boot_id unavailable";
    }
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    mock_acl::set_device_count(1);
    g_physical_device_ids = {{0, 2}};
    auto transport = createTransport(false, "10.244.1.10:20000");
    ASSERT_NE(transport, nullptr);

    // Different Pod IP on the same physical host (matching kernel boot_id):
    // must classify as same-host and avoid card 2 -> select partner card 3.
    auto same_host_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    same_host_desc->name = "standalone-a5-other-container";
    same_host_desc->protocol = "ascend";
    same_host_desc->rank_info.hostIp = "10.244.2.99";
    same_host_desc->rank_info.boot_id = local_boot_id;
    for (int ep = 0; ep < 4; ++ep) {
        same_host_desc->rank_info.endpoints.push_back(
            "10.244.2.99:" + std::to_string(20000 + ep));
        same_host_desc->rank_info.endpoint_physical_ids.push_back(ep);
    }
    for (int engine_idx : {2, 3}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = dest;
        buffer.length = kRegisterMemSize;
        buffer.device_id = engine_idx;
        same_host_desc->buffers.push_back(buffer);
    }
    transport->meta()->addLocalSegment(1, same_host_desc->name,
                                       std::move(same_host_desc));
    auto res = runRemoteTransfer(transport.get(), test_buffer_src_, 1, dest,
                                 kTransferBufSize);
    ASSERT_TRUE(res.finished);
    ASSERT_FALSE(res.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "10.244.2.99:20003");

    // Different kernel boot_id even with an identical IP (e.g. NAT/overlay):
    // must classify as cross-host and prefer same card 2.
    const std::string remote_boot_id =
        (local_boot_id == "11111111-2222-3333-4444-555555555555")
            ? "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            : "11111111-2222-3333-4444-555555555555";
    auto cross_host_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    cross_host_desc->name = "standalone-a5-other-host";
    cross_host_desc->protocol = "ascend";
    cross_host_desc->rank_info.hostIp = "10.244.1.10";
    cross_host_desc->rank_info.boot_id = remote_boot_id;
    for (int ep = 0; ep < 4; ++ep) {
        cross_host_desc->rank_info.endpoints.push_back(
            "10.244.1.10:" + std::to_string(21000 + ep));
        cross_host_desc->rank_info.endpoint_physical_ids.push_back(ep);
    }
    for (int engine_idx : {2, 3}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = dest;
        buffer.length = kRegisterMemSize;
        buffer.device_id = engine_idx;
        cross_host_desc->buffers.push_back(buffer);
    }
    transport->meta()->addLocalSegment(2, cross_host_desc->name,
                                       std::move(cross_host_desc));
    res = runRemoteTransfer(transport.get(), test_buffer_src_, 2, dest,
                            kTransferBufSize);
    ASSERT_TRUE(res.finished);
    ASSERT_FALSE(res.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "10.244.1.10:21002");
}

TEST_F(AscendDirectTransportTest, CoalescesAdjacentAdxlTransferOps) {
    for (bool use_async : {false, true}) {
        SCOPED_TRACE(use_async ? "async" : "sync");
        if (use_async) {
            setenv("MC_ASCEND_USE_ASYNC_TRANSFER", "1", 1);
        } else {
            unsetenv("MC_ASCEND_USE_ASYNC_TRANSFER");
            unsetenv("ASCEND_USE_ASYNC_TRANSFER");
        }
        auto transport = createTransport();
        ASSERT_NE(transport, nullptr);

        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "remote-coalesce";
        desc->protocol = "ascend";
        desc->rank_info.hostIp = "192.168.1.101";
        desc->rank_info.endpoints = {"192.168.1.101:21000"};
        TransferMetadata::BufferDesc buf;
        buf.addr = reinterpret_cast<uint64_t>(test_buffer_dst_);
        buf.length = kRegisterMemSize;
        buf.device_id = 0;
        desc->buffers.push_back(buf);
        transport->meta()->addLocalSegment(1, desc->name, std::move(desc));

        // Two layer pages separated by a 64B gap; each page has adjacent
        // K (128B) + V (16B) slices that should coalesce into one 144B op.
        const auto local_base = reinterpret_cast<uintptr_t>(test_buffer_src_);
        const auto remote_base = reinterpret_cast<uint64_t>(test_buffer_dst_);
        constexpr size_t kK = 128;
        constexpr size_t kV = 16;
        constexpr size_t kGap = 64;
        std::vector<Transport::TransferRequest> reqs;
        for (size_t layer = 0; layer < 2; ++layer) {
            const size_t off = layer * (kK + kV + kGap);
            reqs.push_back({Transport::TransferRequest::READ,
                            reinterpret_cast<void*>(local_base + off), 1,
                            remote_base + off, kK});
            reqs.push_back({Transport::TransferRequest::READ,
                            reinterpret_cast<void*>(local_base + off + kK), 1,
                            remote_base + off + kK, kV});
        }

        BatchID batch_id = transport->allocateBatchID(reqs.size());
        ASSERT_NE(batch_id, INVALID_BATCH_ID);
        ASSERT_TRUE(transport->submitTransfer(batch_id, reqs).ok());
        for (size_t i = 0; i < reqs.size(); ++i) {
            Transport::TransferStatus st;
            for (int r = 0; r < kTransferStatusMaxRetries; ++r) {
                ASSERT_TRUE(transport->getTransferStatus(batch_id, i, st).ok());
                if (st.s != Transport::TransferStatusEnum::WAITING) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            ASSERT_EQ(st.s, Transport::TransferStatusEnum::COMPLETED);
        }
        transport->freeBatchID(batch_id);

        const auto ops = adxl_mock::get_last_op_descs();
        ASSERT_EQ(ops.size(), 2u);
        EXPECT_EQ(ops[0].local_addr, local_base);
        EXPECT_EQ(ops[0].remote_addr, remote_base);
        EXPECT_EQ(ops[0].len, kK + kV);
        EXPECT_EQ(ops[1].local_addr, local_base + kK + kV + kGap);
        EXPECT_EQ(ops[1].remote_addr, remote_base + kK + kV + kGap);
        EXPECT_EQ(ops[1].len, kK + kV);
    }
    unsetenv("MC_ASCEND_USE_ASYNC_TRANSFER");
}

TEST_F(AscendDirectTransportTest,
       A5DualEngine_MetadataRoundTripsEndpointPhysicalIds) {
    TransferMetadata server("P2PHANDSHAKE");
    TransferMetadata client("P2PHANDSHAKE");

    int sockfd = -1;
    const uint16_t port = findAvailableTcpPort(sockfd);
    ASSERT_GT(port, 0);
    const std::string remote_name = "127.0.0.1:" + std::to_string(port);

    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = remote_name;
    desc->protocol = "ascend";
    desc->rank_info.hostIp = "127.0.0.1";
    desc->rank_info.endpoints = {"127.0.0.1:20000", "127.0.0.1:20001"};
    desc->rank_info.endpoint_physical_ids = {4, 5};
    desc->rank_info.boot_id = "11111111-2222-3333-4444-555555555555";
    TransferMetadata::BufferDesc buf;
    buf.name = "*";
    buf.addr = 0x100000;
    buf.length = 4096;
    buf.device_id = 0;
    desc->buffers.push_back(buf);

    ASSERT_EQ(
        server.addLocalSegment(LOCAL_SEGMENT_ID, remote_name, std::move(desc)),
        0);
    TransferMetadata::RpcMetaDesc rpc_desc;
    rpc_desc.ip_or_host_name = "127.0.0.1";
    rpc_desc.rpc_port = port;
    rpc_desc.sockfd = sockfd;
    ASSERT_EQ(server.addRpcMetaEntry(remote_name, rpc_desc), 0);

    auto client_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    client_desc->name = "127.0.0.1:0";
    client_desc->protocol = "ascend";
    client_desc->rank_info.hostIp = "127.0.0.1";
    client_desc->rank_info.endpoints = {"127.0.0.1:20002"};
    ASSERT_EQ(client.addLocalSegment(LOCAL_SEGMENT_ID, "127.0.0.1:0",
                                     std::move(client_desc)),
              0);

    auto decoded = client.getSegmentDescByName(remote_name);
    ASSERT_NE(decoded, nullptr);
    EXPECT_EQ(decoded->rank_info.endpoint_physical_ids,
              (std::vector<int32_t>{4, 5}));
    EXPECT_EQ(decoded->rank_info.boot_id,
              "11111111-2222-3333-4444-555555555555");
}

TEST_F(AscendDirectTransportTest, MultiEngine_ClientRoutesByPhysicalDevice) {
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    for (uint32_t host_devices : {8, 16}) {
        mock_acl::set_device_count(static_cast<int>(host_devices));
        g_physical_device_ids.clear();
        for (uint32_t id = 0; id < host_devices; ++id) {
            g_physical_device_ids[static_cast<int32_t>(id)] =
                static_cast<int32_t>(id);
        }
        for (bool use_async : {false, true}) {
            for (const auto& server_ids :
                 std::vector<std::vector<int>>{{0, 1, 2, 3, 4, 5, 6, 7},
                                               {0, 1, 2, 3},
                                               {4, 5, 6, 7},
                                               {4, 6},
                                               {7},
                                               {1, 3, 5, 7}}) {
                std::vector<int> counts(server_ids.size());
                for (uint32_t physical_id = 0; physical_id < host_devices;
                     ++physical_id) {
                    SCOPED_TRACE(::testing::Message()
                                 << "client=" << physical_id
                                 << " servers=" << server_ids.size()
                                 << " async=" << use_async);
                    ASSERT_EQ(aclrtSetDevice(static_cast<int>(physical_id)),
                              ACL_ERROR_NONE);
                    auto transport = createTransport(use_async);
                    ASSERT_NE(transport, nullptr);
                    auto desc =
                        std::make_shared<TransferMetadata::SegmentDesc>();
                    desc->name = "remote";
                    desc->protocol = "ascend";
                    desc->rank_info.hostIp = "192.168.1.100";
                    for (size_t i = 0; i < server_ids.size(); ++i) {
                        desc->rank_info.endpoints.push_back(
                            "192.168.1.100:" +
                            std::to_string(30000 + server_ids[i]));
                        TransferMetadata::BufferDesc buffer;
                        buffer.addr = dest;
                        buffer.length = kRegisterMemSize;
                        buffer.device_id = i;
                        desc->buffers.push_back(buffer);
                    }
                    // Candidate ordering and duplicate records must not change
                    // routing.
                    std::reverse(desc->buffers.begin(), desc->buffers.end());
                    desc->buffers.push_back(desc->buffers.front());
                    auto published = desc;
                    transport->meta()->addLocalSegment(1, desc->name,
                                                       std::move(published));
                    const size_t selected = PartnerEngineIndex(
                        physical_id % server_ids.size(), server_ids.size());
                    ++counts[selected];
                    const int connects_before = adxl_mock::get_connect_count();
                    for (auto opcode : {Transport::TransferRequest::READ,
                                        Transport::TransferRequest::WRITE}) {
                        for (size_t offset : {size_t{0}, size_t{8192}}) {
                            const auto result = runRemoteTransfer(
                                transport.get(), test_buffer_src_, 1,
                                dest + offset, kTransferBufSize, opcode);
                            ASSERT_TRUE(result.finished);
                            ASSERT_FALSE(result.failed);
                            EXPECT_EQ(adxl_mock::get_last_connect_target(),
                                      desc->rank_info.endpoints[selected]);
                        }
                    }
                    EXPECT_EQ(adxl_mock::get_connect_count() - connects_before,
                              1);
                }
                for (int count : counts)
                    EXPECT_EQ(count, host_devices / server_ids.size());
            }
        }
    }
}

TEST_F(AscendDirectTransportTest,
       MultiEngine_IsolatedVisibilityDistributesAcrossServers) {
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    for (uint32_t servers : {8u, 4u, 2u, 1u}) {
        std::vector<int> counts(servers, 0);
        for (uint32_t physical_id = 0; physical_id < 8; ++physical_id) {
            SCOPED_TRACE(::testing::Message()
                         << "servers=" << servers
                         << " physical_id=" << physical_id);
            mock_acl::set_device_count(1);
            ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
            g_physical_device_ids = {{0, static_cast<int32_t>(physical_id)}};
            auto transport = createTransport();
            ASSERT_NE(transport, nullptr);
            auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
            desc->name = "remote";
            desc->protocol = "ascend";
            desc->rank_info.hostIp = "192.168.1.100";
            for (size_t i = 0; i < servers; ++i) {
                desc->rank_info.endpoints.push_back("192.168.1.100:" +
                                                    std::to_string(30000 + i));
                TransferMetadata::BufferDesc buffer;
                buffer.addr = dest;
                buffer.length = kRegisterMemSize;
                buffer.device_id = i;
                desc->buffers.push_back(buffer);
            }
            transport->meta()->addLocalSegment(1, desc->name, std::move(desc));
            const size_t selected =
                PartnerEngineIndex(physical_id % servers, servers);
            ++counts[selected];
            const auto result = runRemoteTransfer(
                transport.get(), test_buffer_src_, 1, dest, kTransferBufSize);
            ASSERT_TRUE(result.finished);
            ASSERT_FALSE(result.failed);
            EXPECT_EQ(adxl_mock::get_last_connect_target(),
                      "192.168.1.100:" + std::to_string(30000 + selected));
        }
        for (int count : counts) {
            EXPECT_EQ(count, static_cast<int>(8 / servers));
        }
    }
}

TEST_F(AscendDirectTransportTest,
       MultiEngine_UnknownPhysicalIdFailsSharedRouteOnly) {
    g_physical_device_ids = {{0, -1}};
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    addMultiEndpointRemoteSegment(
        transport->meta(), 1, "legacy", "192.168.1.100",
        {"192.168.1.100:30000", "192.168.1.100:30001"}, 1, dest,
        kRegisterMemSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1, dest,
                                    kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    auto desc = transport->meta()->getSegmentDescByID(1);
    auto shared = std::make_shared<TransferMetadata::SegmentDesc>(*desc);
    shared->name = "shared";
    shared->buffers.push_back(shared->buffers.front());
    shared->buffers.back().device_id = 0;
    transport->meta()->addLocalSegment(2, "shared", std::move(shared));
    result = runRemoteTransfer(transport.get(), test_buffer_src_, 2, dest,
                               kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
}

TEST_F(AscendDirectTransportTest, MultiEngine_UsesSparsePhysicalModulo) {
    mock_acl::set_device_count(4);
    g_physical_device_ids = {{0, 4}, {1, 6}, {2, 9}, {3, 11}};
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "shared";
    desc->rank_info.endpoints = {"192.168.1.100:30004", "192.168.1.100:30007"};
    for (int device_id : {0, 1}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = dest;
        buffer.length = kRegisterMemSize;
        buffer.device_id = device_id;
        desc->buffers.push_back(buffer);
    }
    transport->meta()->addLocalSegment(1, "shared", std::move(desc));
    const auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                          dest, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    // Physical 6 with 2 candidates selects 2 - 1 - (6 % 2) = 1.
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "192.168.1.100:30007");
}

TEST_F(AscendDirectTransportTest,
       MultiEngine_ClientUsesOnlyCoveringCandidates) {
    g_physical_device_ids = {{0, 0}};
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const uint64_t dest = reinterpret_cast<uint64_t>(test_buffer_dst_);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "remote";
    desc->protocol = "ascend";
    desc->rank_info.endpoints = {"192.168.1.100:30004", "192.168.1.100:30005",
                                 "192.168.1.100:30006", "192.168.1.100:30007"};
    for (int device_id : {3, 0, 1, 2}) {
        TransferMetadata::BufferDesc buffer;
        buffer.addr = device_id == 0 ? dest + kRegisterMemSize : dest;
        buffer.length = device_id == 2 ? 1 : kRegisterMemSize;
        buffer.device_id = device_id;
        desc->buffers.push_back(buffer);
    }
    auto published = desc;
    transport->meta()->addLocalSegment(1, desc->name, std::move(published));
    const auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                          dest, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    ASSERT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(),
              desc->rank_info.endpoints[3]);
}

TEST_F(AscendDirectTransportTest, Batch_ExceedsCapacity) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    for (int i = 0; i < 2; ++i) {
        Transport::TransferRequest req;
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = test_buffer_src_;
        req.target_id = 0;
        req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
        req.length = kTransferBufSize;
        requests.push_back(req);
    }

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_FALSE(s.ok());

    transport->freeBatchID(batch_id);
}

TEST_F(AscendDirectTransportTest, Batch_AllocateFree_Success) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0u);

    Status s = transport->freeBatchID(batch_id);
    EXPECT_TRUE(s.ok());
}

TEST_F(AscendDirectTransportTest,
       AscendSlicePool_AcquireRecycleRespectsCapacityBounds) {
    auto& pool = AscendSlicePool::get();
    std::vector<Transport::Slice*> v1;
    pool.acquireSliceList(v1);
    if (v1.capacity() == 0) {
        v1.reserve(2);
    }
    ASSERT_LE(v1.capacity(), AscendSlicePool::kMaxCachedVecCapacity);
    Transport::Slice dummy{};
    v1.push_back(&dummy);
    const auto* recycled_buf = v1.data();

    pool.recycleSliceList(v1);
    EXPECT_TRUE(v1.empty());

    std::vector<Transport::Slice*> v2;
    pool.acquireSliceList(v2);
    EXPECT_TRUE(v2.empty());
    EXPECT_LE(v2.capacity(), AscendSlicePool::kMaxCachedVecCapacity);
    EXPECT_EQ(v2.data(), recycled_buf);

    // Oversized vectors (> kMaxCachedVecCapacity) must not be retained.
    std::vector<Transport::Slice*> oversized;
    oversized.reserve(AscendSlicePool::kMaxCachedVecCapacity + 4);
    const auto* oversized_buf = oversized.data();
    pool.recycleSliceList(oversized);
    EXPECT_TRUE(oversized.empty());

    std::vector<Transport::Slice*> v3;
    pool.acquireSliceList(v3);
    EXPECT_NE(v3.data(), oversized_buf);
}

TEST_F(AscendDirectTransportTest,
       MultiTransport_AscendDirectFreeBatchRecyclesSliceList) {
    unsetenv("ASCEND_USE_ASYNC_TRANSFER");
    auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
    std::string server_name = "127.0.0.1:20105";
    MultiTransport multi(metadata, server_name);
    Transport* installed = multi.installTransport("ascend", nullptr);
    ASSERT_NE(installed, nullptr);
    auto* ascend_transport = dynamic_cast<AscendDirectTransport*>(installed);
    ASSERT_NE(ascend_transport, nullptr);

    ASSERT_EQ(ascend_transport->registerLocalMemory(
                  test_buffer_src_, kRegisterMemSize, "cpu:0", true, true),
              0);
    ASSERT_EQ(ascend_transport->registerLocalMemory(
                  test_buffer_dst_, kRegisterMemSize, "cpu:0", true, true),
              0);

    auto run_one_batch = [&](uint8_t fill_byte,
                             const Transport::Slice* const*& out_vec_data) {
        std::memset(test_buffer_src_, fill_byte, kTransferBufSize);
        std::memset(test_buffer_dst_, 0, kTransferBufSize);

        auto batch_id = multi.allocateBatchID(1);
        ASSERT_NE(batch_id, 0u);

        Transport::TransferRequest req{};
        req.opcode = Transport::TransferRequest::WRITE;
        req.source = test_buffer_src_;
        req.target_id = 0;
        req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
        req.length = kTransferBufSize;
        ASSERT_TRUE(multi.submitTransfer(batch_id, {req}).ok());

        auto& batch = Transport::toBatchDesc(batch_id);
        ASSERT_EQ(batch.task_list.size(), 1u);
        ASSERT_EQ(batch.task_list[0].slice_list.size(), 1u);
        out_vec_data = batch.task_list[0].slice_list.data();

        Transport::TransferStatus status{};
        for (int i = 0; i < kTransferStatusMaxRetries; ++i) {
            ASSERT_TRUE(multi.getTransferStatus(batch_id, 0, status).ok());
            if (status.s == Transport::TransferStatusEnum::COMPLETED) {
                break;
            }
            ASSERT_NE(status.s, Transport::TransferStatusEnum::FAILED);
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_EQ(status.s, Transport::TransferStatusEnum::COMPLETED);
        EXPECT_EQ(
            std::memcmp(test_buffer_dst_, test_buffer_src_, kTransferBufSize),
            0);
        ASSERT_TRUE(multi.freeBatchID(batch_id).ok());
    };

    const Transport::Slice* const* first_buf = nullptr;
    const Transport::Slice* const* second_buf = nullptr;
    run_one_batch(0x3a, first_buf);
    run_one_batch(0x7c, second_buf);
    ASSERT_NE(first_buf, nullptr);
    EXPECT_EQ(second_buf, first_buf)
        << "MultiTransport::tryFreeBatchID must recycle task.slice_list into "
           "AscendSlicePool for reuse by the next submitTransfer on the same "
           "thread";
}

// -----------------------------------------------------------------------------
// Edge tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       Edge_getTransferStatus_InvalidTaskId_ReturnsError) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0u);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());

    Transport::TransferStatus status{};
    Status s = transport->getTransferStatus(batch_id, 1, status);
    EXPECT_FALSE(s.ok())
        << "getTransferStatus with invalid task_id should fail";

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    transport->freeBatchID(batch_id);
}

// -----------------------------------------------------------------------------
// Local copy tests
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, LocalCopy_Sync_aclrtMemcpyFailure) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    mock_acl::set_memcpy_result(ACL_ERROR_RT_DEVICE_TASK_ABORT);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_TRUE(s.ok());

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ACL memcpy failure";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on failure";
    EXPECT_FALSE(verifyTestData(kTransferBufSize))
        << "Destination should not match source on failure";

    mock_acl::set_memcpy_result(ACL_ERROR_NONE);
    transport->freeBatchID(batch_id);
}

TEST_F(AscendDirectTransportTest, LocalCopy_Async_MemcpyFailure) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);

    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    mock_acl::set_pointer_location(test_buffer_src_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);
    mock_acl::set_pointer_location(test_buffer_dst_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);

    mock_acl::set_memcpy_async_result(ACL_ERROR_RT_DEVICE_TASK_ABORT);

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);

    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);

    Status s = transport->submitTransfer(batch_id, requests);
    EXPECT_TRUE(s.ok());

    auto result = waitForTransfer(transport.get(), batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ACL async memcpy failure";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on failure";
    EXPECT_FALSE(verifyTestData(kTransferBufSize))
        << "Destination should not match source on failure";

    mock_acl::set_memcpy_async_result(ACL_ERROR_NONE);
    transport->freeBatchID(batch_id);
}

class AscendDirectParallelLocalCopyTest : public AscendDirectTransportTest {
   protected:
    static constexpr size_t kSliceCount = 500;
    static constexpr size_t kSliceSize = 8;
    static constexpr size_t kCopyBytes = kSliceCount * kSliceSize;

    // Copies kSliceCount host slices to device memory in one batch, which is
    // the shape a store batch put produces for a single target. contiguous
    // models one key's pages; false leaves a gap after each slice, which is
    // what a real store layout has between separately allocated keys.
    // dst_base selects the registered destination buffer, and therefore the
    // local engine its buffer device_id resolves to.
    TransferWaitResult runHostToDeviceSlices(AscendDirectTransport* transport,
                                             bool contiguous = true,
                                             void* dst_base = nullptr) {
        void* const dst = dst_base != nullptr ? dst_base : test_buffer_dst_;
        mock_acl::set_pointer_location(test_buffer_src_,
                                       ACL_MEM_LOCATION_TYPE_HOST, 0);
        mock_acl::set_pointer_location(dst, ACL_MEM_LOCATION_TYPE_DEVICE, 0);
        initTestData(kCopyBytes);
        constexpr size_t kSliceStride = kSliceSize + 64;

        auto batch_id = transport->allocateBatchID(kSliceCount);
        EXPECT_NE(batch_id, 0);
        std::vector<Transport::TransferRequest> requests;
        for (size_t i = 0; i < kSliceCount; ++i) {
            Transport::TransferRequest req;
            req.opcode = Transport::TransferRequest::WRITE;
            const size_t step = contiguous ? kSliceSize : kSliceStride;
            req.source = test_buffer_src_ + i * step;
            req.target_id = 0;
            req.target_offset =
                reinterpret_cast<uint64_t>(static_cast<char*>(dst) + i * step);
            req.length = kSliceSize;
            requests.push_back(req);
        }
        EXPECT_TRUE(transport->submitTransfer(batch_id, requests).ok());
        auto result = waitForTransfer(transport, batch_id, kSliceCount);
        transport->freeBatchID(batch_id);
        return result;
    }
};

TEST_F(AscendDirectParallelLocalCopyTest, AsyncCopyCoalescesContiguousSlices) {
    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);

    auto result = runHostToDeviceSlices(transport.get(), true);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_TRUE(verifyTestData(kCopyBytes));
    // Contiguous slices merge into one copy, so the group uses a single stream
    // and writes a single completion flag. Merged local-copy batches issue
    // directly on the submitting thread instead of taking a memcpy-pool round
    // trip.
    constexpr int kCompletionFlags = 1;
    EXPECT_EQ(mock_acl::memcpy_async_call_count(), 1 + kCompletionFlags);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);
    const auto thread_names = mock_acl::memcpy_async_thread_names();
    ASSERT_EQ(thread_names.size(), static_cast<size_t>(1 + kCompletionFlags));
    for (const auto& name : thread_names) {
        EXPECT_NE(name.compare(0, 7, "mc-cpy-"), 0)
            << "one-stream aclrtMemcpyAsync unexpectedly hopped to " << name;
    }
}

TEST_F(AscendDirectParallelLocalCopyTest, AsyncCopyCoalescesInterleavedSlices) {
    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);

    mock_acl::set_pointer_location(test_buffer_src_, ACL_MEM_LOCATION_TYPE_HOST,
                                   0);
    mock_acl::set_pointer_location(test_buffer_dst_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);
    initTestData(kCopyBytes);

    auto batch_id = transport->allocateBatchID(kSliceCount);
    ASSERT_NE(batch_id, 0);
    std::vector<Transport::TransferRequest> requests;
    requests.reserve(kSliceCount);
    // Submit even slices then odd slices so the input is unsorted and
    // exercises LocalCopyEngine::Copy()'s sort + in-place coalesce path.
    for (size_t parity = 0; parity < 2; ++parity) {
        for (size_t i = parity; i < kSliceCount; i += 2) {
            Transport::TransferRequest req;
            req.opcode = Transport::TransferRequest::WRITE;
            req.source = test_buffer_src_ + i * kSliceSize;
            req.target_id = 0;
            req.target_offset =
                reinterpret_cast<uint64_t>(test_buffer_dst_ + i * kSliceSize);
            req.length = kSliceSize;
            requests.push_back(req);
        }
    }
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());
    auto result = waitForTransfer(transport.get(), batch_id, kSliceCount);
    transport->freeBatchID(batch_id);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_TRUE(verifyTestData(kCopyBytes));
    EXPECT_EQ(mock_acl::memcpy_async_call_count(), 2);
}

TEST_F(AscendDirectParallelLocalCopyTest, AsyncCopyKeepsGapsSeparate) {
    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before + 6);

    auto result = runHostToDeviceSlices(transport.get(), false);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    constexpr int kCompletionFlags = 6;
    EXPECT_EQ(mock_acl::memcpy_async_call_count(),
              static_cast<int>(kSliceCount) + kCompletionFlags);
    const auto thread_names = mock_acl::memcpy_async_thread_names();
    ASSERT_EQ(thread_names.size(),
              static_cast<size_t>(kSliceCount) + kCompletionFlags);
    for (const auto& name : thread_names) {
        EXPECT_EQ(name.compare(0, 7, "mc-cpy-"), 0)
            << "aclrtMemcpyAsync ran on " << name;
    }
}

TEST_F(AscendDirectParallelLocalCopyTest,
       MultiDeviceCreatesStreamsOnFirstCopy) {
    globalConfig().ascend_agent_mode = true;
    ContextManager::getInstance().finalize();
    constexpr int kDeviceCount = 4;
    constexpr int kStreamsPerEngine = 6;
    mock_acl::set_device_count(kDeviceCount);
    ASSERT_TRUE(ContextManager::getInstance().initialize());

    const int streams_before = mock_acl::stream_create_count();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    // A second destination buffer registered while device 1 is current: its
    // device_id makes a slice into it resolve to engine 1, so a copy into it is
    // engine 1's local copy.
    void* const second_dst = test_buffer_dst_ + kRegisterMemSize;
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    ASSERT_EQ(transport->registerLocalMemory(second_dst, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    // A process with several local engines creates the copy streams on the
    // first copy that needs them, not at install: each engine carries its own
    // six streams, and a store process copies locally only on the devices it
    // serves.
    EXPECT_EQ(mock_acl::stream_create_count(), streams_before)
        << "a multi-engine install must not create the copy streams";

    ASSERT_EQ(aclrtSetDevice(0), ACL_ERROR_NONE);
    auto first = runHostToDeviceSlices(transport.get());
    ASSERT_TRUE(first.finished);
    EXPECT_FALSE(first.failed);
    EXPECT_EQ(mock_acl::stream_create_count(),
              streams_before + kStreamsPerEngine)
        << "the first copy creates only the streams of the engine it runs on";

    // A copy on another engine creates that engine's streams as well; the
    // engines that are still unused keep none.
    ASSERT_EQ(aclrtSetDevice(1), ACL_ERROR_NONE);
    // Source registration now selects the local engine, not caller TLS.
    ASSERT_EQ(transport->unregisterLocalMemory(test_buffer_src_, true), 0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    auto second = runHostToDeviceSlices(transport.get(), true, second_dst);
    ASSERT_TRUE(second.finished);
    EXPECT_FALSE(second.failed);
    EXPECT_EQ(mock_acl::stream_create_count(),
              streams_before + 2 * kStreamsPerEngine);

    globalConfig().ascend_agent_mode = false;
}

// -----------------------------------------------------------------------------
// LocalCopyEngine regression tests
// -----------------------------------------------------------------------------

// Drives the engine directly: the transport-level tests above exercise it
// through submitTransfer/getTransferStatus, but the timeout, teardown and
// per-device submission ordering this file asserts need control over the mock's
// D2H completion writes and over the caller thread's ACL context.
class LocalCopyEngineTest : public ::testing::Test {
   protected:
    static constexpr size_t kCopyStreamCount = 6;
    static constexpr size_t kFlagStride = 64;

    struct CopyGroup {
        std::vector<char> source;
        std::vector<char> destination;
        std::vector<std::unique_ptr<Transport::Slice>> slices;
        std::vector<void*> dest_addrs;
    };

    void SetUp() override { mock_acl::reset(); }

    void TearDown() override {
        mock_acl::set_detect_stream_overlap(false);
        mock_acl::reset();
    }

    CopyGroup BuildCopyGroup(size_t bytes, size_t slice_count = 1) {
        CopyGroup group;
        group.source.assign(bytes, static_cast<char>(0x5a));
        group.destination.assign(bytes, 0);
        const size_t slice_bytes = bytes / slice_count;
        for (size_t i = 0; i < slice_count; ++i) {
            auto slice = std::make_unique<Transport::Slice>();
            slice->status = Transport::Slice::PENDING;
            slice->source_addr = group.source.data() + i * slice_bytes;
            slice->length = slice_bytes;
            slice->opcode = Transport::TransferRequest::WRITE;
            slice->task = &task_;
            group.dest_addrs.push_back(group.destination.data() +
                                       i * slice_bytes);
            group.slices.push_back(std::move(slice));
        }
        mock_acl::set_pointer_location(group.destination.data(),
                                       ACL_MEM_LOCATION_TYPE_DEVICE, 0);
        return group;
    }

    static std::vector<Transport::Slice*> Pointers(CopyGroup& group) {
        std::vector<Transport::Slice*> slice_ptrs;
        slice_ptrs.reserve(group.slices.size());
        for (auto& slice : group.slices) {
            slice_ptrs.push_back(slice.get());
        }
        return slice_ptrs;
    }

    Transport::TransferTask task_;
};

// A timed-out group must have its streams aborted before its host flags are
// released: the flag is the destination of an in-flight D2H, so freeing it
// first would let the stream write into released memory. The abort drops the
// queued work, so the streams are recreated for later copies.
TEST_F(LocalCopyEngineTest, TimeoutAbortsStreamsBeforeFreeingFlags) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 20, 1), 0);
    const int creates_before = mock_acl::stream_create_count();
    const int destroys_before = mock_acl::stream_destroy_count();
    const int device_frees_before = mock_acl::device_free_count();

    mock_acl::set_skip_flag_copy(true);
    auto group = BuildCopyGroup(kTransferBufSize);
    auto slice_ptrs = Pointers(group);
    engine.Copy(Transport::TransferRequest::WRITE, slice_ptrs,
                group.dest_addrs);
    const auto host_allocs = mock_acl::host_allocs();
    ASSERT_EQ(host_allocs.size(), 1U);
    void* const host_flags = host_allocs[0];

    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    engine.Poll();

    EXPECT_EQ(group.slices[0]->status, Transport::Slice::FAILED);
    EXPECT_GT(mock_acl::stream_abort_count(), 0);
    const int free_seq = mock_acl::host_free_seq(host_flags);
    ASSERT_GE(free_seq, 0) << "timed-out group's host flags must be released";
    EXPECT_GT(free_seq, mock_acl::last_stream_abort_seq())
        << "stream abort must precede aclrtFreeHost of the group's flags";

    // The streams are aborted, destroyed and recreated, so the next copy starts
    // on a generation that carries no work from the timed-out one.
    EXPECT_EQ(mock_acl::stream_destroy_count(),
              destroys_before + static_cast<int>(kCopyStreamCount));
    EXPECT_EQ(mock_acl::stream_create_count(),
              creates_before + static_cast<int>(kCopyStreamCount));
    // The device completion value lives outside the stream generation.
    EXPECT_EQ(mock_acl::device_free_count(), device_frees_before);

    mock_acl::set_skip_flag_copy(false);
    auto next_group = BuildCopyGroup(kTransferBufSize);
    auto next_slice_ptrs = Pointers(next_group);
    engine.Copy(Transport::TransferRequest::WRITE, next_slice_ptrs,
                next_group.dest_addrs);
    engine.Poll();
    EXPECT_EQ(next_group.slices[0]->status, Transport::Slice::SUCCESS);
    EXPECT_EQ(mock_acl::stream_create_count(),
              creates_before + static_cast<int>(kCopyStreamCount));

    engine.Finalize();
}

// Aborting the streams also cancels the queued work of every group that shared
// them, so their completion flags can no longer land. They fail together
// instead of hanging until their own deadlines.
TEST_F(LocalCopyEngineTest, TimeoutFailsEveryGroupOnTheStreams) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 50, 1), 0);
    mock_acl::set_skip_flag_copy(true);

    auto first = BuildCopyGroup(kTransferBufSize);
    auto first_slice_ptrs = Pointers(first);
    engine.Copy(Transport::TransferRequest::WRITE, first_slice_ptrs,
                first.dest_addrs);

    // The second group is admitted later, so its own deadline is later too.
    std::this_thread::sleep_for(std::chrono::milliseconds(35));
    auto second = BuildCopyGroup(kTransferBufSize);
    auto second_slice_ptrs = Pointers(second);
    engine.Copy(Transport::TransferRequest::WRITE, second_slice_ptrs,
                second.dest_addrs);

    const auto host_allocs = mock_acl::host_allocs();
    ASSERT_EQ(host_allocs.size(), 2U);
    void* const first_flags = host_allocs[0];
    void* const second_flags = host_allocs[1];

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    engine.Poll();

    EXPECT_EQ(first.slices[0]->status, Transport::Slice::FAILED);
    EXPECT_EQ(second.slices[0]->status, Transport::Slice::FAILED)
        << "recreating the streams drops the sibling's queued work too";
    const int first_free_seq = mock_acl::host_free_seq(first_flags);
    ASSERT_GE(first_free_seq, 0);
    EXPECT_GT(first_free_seq, mock_acl::last_stream_abort_seq());
    EXPECT_GE(mock_acl::host_free_seq(second_flags), 0);

    engine.Finalize();
}

// Poll() runs on the getTransferStatus() thread, which often has no ACL context
// (or another device's), and teardown can run on a similar thread. Every ACL
// call the engine makes for abort/destroy/free must bind the owning device's
// context explicitly, or ACL ignores it and the flags are still freed.
TEST_F(LocalCopyEngineTest, AbortAndTeardownBindOwningDeviceContext) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 20, 1), 0);
    mock_acl::clear_acl_calls();

    mock_acl::set_skip_flag_copy(true);
    auto timed_out = BuildCopyGroup(kTransferBufSize);
    auto timed_out_slice_ptrs = Pointers(timed_out);
    engine.Copy(Transport::TransferRequest::WRITE, timed_out_slice_ptrs,
                timed_out.dest_addrs);
    std::this_thread::sleep_for(std::chrono::milliseconds(25));

    // getTransferStatus() runs on a thread with another device's context and
    // no way to read a context back to restore later. If the engine does not
    // bind the owning device's context, the ACL calls below are recorded with
    // device 3's context.
    ASSERT_EQ(aclrtSetCurrentContext(ContextForDevice(3)), ACL_ERROR_NONE);
    mock_acl::set_thread_context_bound(false);
    engine.Poll();
    EXPECT_EQ(timed_out.slices[0]->status, Transport::Slice::FAILED);

    // A group still pending when Finalize() runs.
    mock_acl::set_thread_context_bound(true);
    ASSERT_EQ(aclrtSetCurrentContext(ContextForDevice(0)), ACL_ERROR_NONE);
    auto outstanding = BuildCopyGroup(kTransferBufSize);
    auto outstanding_slice_ptrs = Pointers(outstanding);
    engine.Copy(Transport::TransferRequest::WRITE, outstanding_slice_ptrs,
                outstanding.dest_addrs);
    mock_acl::set_skip_flag_copy(false);

    // Teardown from a thread bound to another device's context.
    ASSERT_EQ(aclrtSetCurrentContext(ContextForDevice(3)), ACL_ERROR_NONE);
    engine.Finalize();
    EXPECT_EQ(outstanding.slices[0]->status, Transport::Slice::FAILED);

    bool saw_abort = false;
    bool saw_destroy = false;
    bool saw_device_free = false;
    bool saw_host_free = false;
    for (const auto& call : mock_acl::acl_calls()) {
        if (call.op == "abort_stream") {
            saw_abort = true;
        } else if (call.op == "destroy_stream") {
            saw_destroy = true;
        } else if (call.op == "free_device") {
            saw_device_free = true;
        } else if (call.op == "free_host") {
            saw_host_free = true;
        } else {
            continue;
        }
        EXPECT_EQ(call.context, ContextForDevice(0))
            << call.op << " ran without the owning device's context";
    }
    EXPECT_TRUE(saw_abort);
    EXPECT_TRUE(saw_destroy);
    EXPECT_TRUE(saw_device_free);
    EXPECT_TRUE(saw_host_free);
}

// Copy() issues the whole group while it holds the engine mutex, so two copies
// on one device cannot run aclrtMemcpyAsync on the same stream concurrently.
// The mock flags overlapping calls on one stream and sleeps for a moment to
// make the race observable.
TEST_F(LocalCopyEngineTest, ConcurrentCopiesSerializeStreamSubmission) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 1000, 1), 0);
    const int creates_before = mock_acl::stream_create_count();

    auto first = BuildCopyGroup(kTransferBufSize, 2);
    auto second = BuildCopyGroup(kTransferBufSize, 2);
    mock_acl::set_detect_stream_overlap(true);

    std::atomic<int> ready{0};
    auto submit = [&engine, &ready](CopyGroup* group) {
        ready.fetch_add(1);
        while (ready.load() < 2) {
            std::this_thread::yield();
        }
        auto slice_ptrs = Pointers(*group);
        engine.Copy(Transport::TransferRequest::WRITE, slice_ptrs,
                    group->dest_addrs);
    };
    std::thread first_thread(submit, &first);
    std::thread second_thread(submit, &second);
    first_thread.join();
    second_thread.join();
    mock_acl::set_detect_stream_overlap(false);

    EXPECT_EQ(mock_acl::stream_overlap_count(), 0)
        << "two copies submitted to the same stream concurrently";
    EXPECT_GT(mock_acl::memcpy_async_call_count(), 0);
    EXPECT_EQ(mock_acl::stream_create_count(), creates_before);

    engine.Poll();
    EXPECT_EQ(first.slices[0]->status, Transport::Slice::SUCCESS);
    EXPECT_EQ(first.slices[1]->status, Transport::Slice::SUCCESS);
    EXPECT_EQ(second.slices[0]->status, Transport::Slice::SUCCESS);
    EXPECT_EQ(second.slices[1]->status, Transport::Slice::SUCCESS);

    engine.Finalize();
}

// A process that runs several local engines creates each engine's six copy
// streams on the first copy, not at Initialize: it copies locally only on the
// devices it serves, so most engines would otherwise hold six unused streams
// from install on. Finalize() tears down whatever was created.
TEST_F(LocalCopyEngineTest, MultiEngineDefersStreamCreationUntilFirstCopy) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 1000, 4), 0);
    EXPECT_EQ(mock_acl::stream_create_count(), 0)
        << "a multi-engine install must not create the copy streams";
    engine.Poll();
    EXPECT_EQ(mock_acl::stream_create_count(), 0)
        << "a status poll must not create the copy streams";

    auto group = BuildCopyGroup(kTransferBufSize);
    auto slice_ptrs = Pointers(group);
    engine.Copy(Transport::TransferRequest::WRITE, slice_ptrs,
                group.dest_addrs);
    EXPECT_EQ(mock_acl::stream_create_count(),
              static_cast<int>(kCopyStreamCount))
        << "the first copy creates this engine's six streams";
    engine.Poll();
    EXPECT_EQ(group.slices[0]->status, Transport::Slice::SUCCESS);

    engine.Finalize();
    EXPECT_EQ(mock_acl::stream_destroy_count(),
              static_cast<int>(kCopyStreamCount));
}

// A batch mixing registered host buffers (aclrtMallocHost) and unregistered
// host memory (malloc / ACL_MEM_LOCATION_TYPE_UNREGISTERED) in the middle
// must cleanly complete via ACL fallback without corrupting or dropping slices.
TEST_F(LocalCopyEngineTest, MixedBatchUnregisteredHostFallsBackToAcl) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 1000, 1), 0);

    constexpr size_t kSliceCount = 8;
    constexpr size_t kSliceBytes = 256;
    constexpr size_t kStride = 512;

    void* reg_a = nullptr;
    void* reg_b = nullptr;
    ASSERT_EQ(aclrtMallocHost(&reg_a, 3 * kStride), ACL_ERROR_NONE);
    ASSERT_EQ(aclrtMallocHost(&reg_b, 3 * kStride), ACL_ERROR_NONE);
    std::vector<char> unreg_mid(2 * kStride, 0);
    std::vector<char> dev_buf(kSliceCount * kStride, 0);

    mock_acl::set_pointer_location(reg_a, ACL_MEM_LOCATION_TYPE_HOST, 0);
    mock_acl::set_pointer_location(reg_b, ACL_MEM_LOCATION_TYPE_HOST, 0);
    mock_acl::set_pointer_location(unreg_mid.data(),
                                   ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);

    std::vector<std::unique_ptr<Transport::Slice>> slices;
    std::vector<Transport::Slice*> slice_ptrs;
    std::vector<void*> dest_addrs;
    slices.reserve(kSliceCount);
    slice_ptrs.reserve(kSliceCount);
    dest_addrs.reserve(kSliceCount);

    for (size_t i = 0; i < kSliceCount; ++i) {
        char* src_ptr = nullptr;
        if (i < 3) {
            src_ptr = static_cast<char*>(reg_a) + i * kStride;
        } else if (i < 5) {
            src_ptr = unreg_mid.data() + (i - 3) * kStride;
            mock_acl::set_pointer_location(
                src_ptr, ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
        } else {
            src_ptr = static_cast<char*>(reg_b) + (i - 5) * kStride;
        }
        std::memset(src_ptr, static_cast<int>(0x20 + i), kSliceBytes);
        void* dst_ptr = dev_buf.data() + i * kStride;
        mock_acl::set_pointer_location(dst_ptr, ACL_MEM_LOCATION_TYPE_DEVICE,
                                       0);

        auto slice = std::make_unique<Transport::Slice>();
        slice->status = Transport::Slice::PENDING;
        slice->source_addr = src_ptr;
        slice->length = kSliceBytes;
        slice->opcode = Transport::TransferRequest::WRITE;
        slice->task = &task_;
        slice_ptrs.push_back(slice.get());
        dest_addrs.push_back(dst_ptr);
        slices.push_back(std::move(slice));
    }

    engine.Copy(Transport::TransferRequest::WRITE, slice_ptrs, dest_addrs);
    engine.Poll();

    for (size_t i = 0; i < kSliceCount; ++i) {
        EXPECT_EQ(slices[i]->status, Transport::Slice::SUCCESS)
            << "slice " << i << " should complete via ACL fallback";
        for (size_t b = 0; b < kSliceBytes; ++b) {
            EXPECT_EQ(dev_buf[i * kStride + b], static_cast<char>(0x20 + i));
        }
    }

    engine.Finalize();
    (void)aclrtFreeHost(reg_a);
    (void)aclrtFreeHost(reg_b);
}

// A >64-op batch mixing registered host buffers (aclrtMallocHost) with interior
// unregistered host buffers at indices 16 and 48 must pre-validate all ops
// and cleanly complete all 80 slices via ACL fallback with exact integrity.
TEST_F(LocalCopyEngineTest, MixedBatchOver64UnregisteredHostFallsBackToAcl) {
    LocalCopyEngine engine;
    ASSERT_EQ(engine.Initialize(ContextForDevice(0), 1000, 1), 0);

    constexpr size_t kSliceCount = 80;
    constexpr size_t kSliceBytes = 256;
    constexpr size_t kStride = 512;

    void* reg_host = nullptr;
    ASSERT_EQ(aclrtMallocHost(&reg_host, kSliceCount * kStride),
              ACL_ERROR_NONE);
    std::vector<char> unreg_16(kStride, 0);
    std::vector<char> unreg_48(kStride, 0);
    std::vector<char> dev_buf(kSliceCount * kStride, 0);

    std::vector<std::unique_ptr<Transport::Slice>> slices;
    std::vector<Transport::Slice*> slice_ptrs;
    std::vector<void*> dest_addrs;
    slices.reserve(kSliceCount);
    slice_ptrs.reserve(kSliceCount);
    dest_addrs.reserve(kSliceCount);

    for (size_t i = 0; i < kSliceCount; ++i) {
        char* src_ptr = nullptr;
        if (i == 16) {
            src_ptr = unreg_16.data();
            mock_acl::set_pointer_location(
                src_ptr, ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
        } else if (i == 48) {
            src_ptr = unreg_48.data();
            mock_acl::set_pointer_location(
                src_ptr, ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
        } else {
            src_ptr = static_cast<char*>(reg_host) + i * kStride;
            mock_acl::set_pointer_location(src_ptr, ACL_MEM_LOCATION_TYPE_HOST,
                                           0);
        }
        std::memset(src_ptr, static_cast<int>(0x10 + i), kSliceBytes);
        void* dst_ptr = dev_buf.data() + i * kStride;
        mock_acl::set_pointer_location(dst_ptr, ACL_MEM_LOCATION_TYPE_DEVICE,
                                       0);

        auto slice = std::make_unique<Transport::Slice>();
        slice->status = Transport::Slice::PENDING;
        slice->source_addr = src_ptr;
        slice->length = kSliceBytes;
        slice->opcode = Transport::TransferRequest::WRITE;
        slice->task = &task_;
        slice_ptrs.push_back(slice.get());
        dest_addrs.push_back(dst_ptr);
        slices.push_back(std::move(slice));
    }

    engine.Copy(Transport::TransferRequest::WRITE, slice_ptrs, dest_addrs);
    engine.Poll();

    for (size_t i = 0; i < kSliceCount; ++i) {
        EXPECT_EQ(slices[i]->status, Transport::Slice::SUCCESS)
            << "slice " << i << " should complete via ACL fallback";
        for (size_t b = 0; b < kSliceBytes; ++b) {
            EXPECT_EQ(dev_buf[i * kStride + b], static_cast<char>(0x10 + i));
        }
    }

    engine.Finalize();
    (void)aclrtFreeHost(reg_host);
}

// -----------------------------------------------------------------------------
// Remote transfer tests (sync and async)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_TransferFailure) {
    adxl_mock::set_transfer_result(hixl::FAILED);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to ADXL failure";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";
    EXPECT_EQ(test_buffer_dst_[0], static_cast<char>(0))
        << "Destination buffer should not be modified on transfer failure";
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_ConnectTimeout) {
    adxl_mock::set_connect_result(hixl::TIMEOUT);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to connection timeout";
    EXPECT_EQ(result.status.transferred_bytes, 0)
        << "Transferred bytes should be 0 on connection failure";
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Sync_Success) {
    adxl_mock::set_transfer_result(hixl::SUCCESS);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Remote transfer should not fail";
    EXPECT_GT(adxl_mock::get_transfer_count(), 0)
        << "ADXL transfer should have been called";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_RetryAfterMetadataRefresh_Success) {
    constexpr int kRemotePort = 43000;
    const RemoteSegmentSetup remote_setup = {1, "127.0.0.1:43000", "127.0.0.1",
                                             kRemotePort};
    auto remote_metadata = startRemoteMetadataServer(remote_setup);
    ASSERT_NE(remote_metadata, nullptr);

    adxl_mock::set_transfer_sequence({hixl::FAILED, hixl::SUCCESS});

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(), remote_setup);

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed)
        << "Retry after metadata refresh should succeed";
    EXPECT_EQ(adxl_mock::get_transfer_count(), 2);
    EXPECT_EQ(adxl_mock::get_connect_count(), 2);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_Success) {
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::COMPLETED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Async remote transfer should not fail";
    EXPECT_GT(adxl_mock::get_transfer_async_count(), 0)
        << "ADXL TransferAsync should have been called";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_RetryAfterMetadataRefresh_Success) {
    constexpr int kRemotePort = 43001;
    const RemoteSegmentSetup remote_setup = {1, "127.0.0.1:43001", "127.0.0.1",
                                             kRemotePort};
    auto remote_metadata = startRemoteMetadataServer(remote_setup);
    ASSERT_NE(remote_metadata, nullptr);

    adxl_mock::set_transfer_async_sequence({hixl::FAILED, hixl::SUCCESS});
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::COMPLETED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(), remote_setup);

    initTestData(kTransferBufSize);

    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed) << "Async retry after metadata refresh should "
                                   "succeed";
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), 2);
    EXPECT_EQ(adxl_mock::get_connect_count(), 2);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_TransferFailure) {
    adxl_mock::set_transfer_async_result(hixl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to TransferAsync failure";
    EXPECT_EQ(test_buffer_dst_[0], static_cast<char>(0))
        << "Destination buffer should not be modified on transfer failure";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetTransferStatusFailure) {
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed)
        << "Transfer should have failed due to GetTransferStatus failure";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetStatusFailureWithoutAclErrorMessage) {
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::FAILED);
    g_null_recent_error = true;

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});
    initTestData(kTransferBufSize);
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_FailedStatusWithoutAclErrorMessage) {
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::FAILED);
    g_null_recent_error = true;

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});
    initTestData(kTransferBufSize);
    const auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
}

TEST_F(AscendDirectTransportTest, RemoteTransfer_Async_TransferTimeout) {
    setenv("ASCEND_TRANSFER_TIMEOUT", "100", 1);
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::WAITING);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    memset(test_buffer_dst_, 0, kTransferBufSize);

    auto result = runRemoteTransfer(
        transport.get(), test_buffer_src_, 1,
        reinterpret_cast<uint64_t>(test_buffer_dst_), kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed) << "Transfer should have failed due to timeout "
                                  "(GetTransferStatus stays WAITING)";
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Sync_FailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_result(hixl::FAILED);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_SubmitFailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_async_result(hixl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_GetStatusFailureWithAutoConnect_SkipsDisconnect) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::FAILED);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       RemoteTransfer_Async_TimeoutWithAutoConnect_StillDisconnects) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    setenv("ASCEND_TRANSFER_TIMEOUT", "100", 1);
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::WAITING);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.100", 30000});

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_TRUE(result.failed);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

// -----------------------------------------------------------------------------
// disconnectAllPeers
// -----------------------------------------------------------------------------

namespace {
constexpr int kDisconnectPending = 2;

struct JoinThread {
    std::thread& thread;
    ~JoinThread() {
        if (thread.joinable()) {
            thread.join();
        }
    }
};

struct ReleaseAdxlBlocks {
    ~ReleaseAdxlBlocks() {
        adxl_mock::release_register_mem_block();
        adxl_mock::release_transfer_sync_block();
        adxl_mock::release_get_status_block();
    }
};

struct UnsetEnv {
    const char* name;
    ~UnsetEnv() { unsetenv(name); }
};
}  // namespace

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_SecondCallWaitsUntilFirstReturns) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));
    const int disconnects_before = adxl_mock::get_disconnect_count();

    // GetCurrentContext is the first step after disconnect_all_mutex_, and it
    // is outside connection_mutex_. A second call that is not serialized
    // finishes Disconnect while this one is still blocked here.
    mock_acl::arm_get_current_context_block();

    std::thread first;
    JoinThread join_first{first};
    std::thread second;
    JoinThread join_second{second};
    // Released before the joins on the failure path, so a blocked caller
    // cannot outlive the test.
    struct ReleaseContextBlock {
        ~ReleaseContextBlock() {
            mock_acl::release_get_current_context_block();
        }
    } release_context_block;
    std::atomic<int> first_rc{kDisconnectPending};
    std::atomic<int> second_rc{kDisconnectPending};

    first = std::thread([&transport, &first_rc] {
        first_rc = transport->disconnectAllPeers();
    });
    ASSERT_TRUE(mock_acl::wait_get_current_context_entered());

    second = std::thread([&transport, &second_rc] {
        second_rc = transport->disconnectAllPeers();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(first_rc.load(), kDisconnectPending);
    ASSERT_EQ(second_rc.load(), kDisconnectPending);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), disconnects_before);

    mock_acl::release_get_current_context_block();
    first.join();
    second.join();
    EXPECT_EQ(first_rc.load(), 0);
    EXPECT_EQ(second_rc.load(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), disconnects_before + 1);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_FinalizeWaitsUntilCallReturns) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));

    mock_acl::arm_get_current_context_block();

    std::atomic<int> disconnect_rc{kDisconnectPending};
    std::atomic<bool> destroyed{false};
    std::thread disconnecter;
    JoinThread join_disconnecter{disconnecter};
    std::thread destroyer;
    JoinThread join_destroyer{destroyer};
    struct ReleaseContextBlock {
        ~ReleaseContextBlock() {
            mock_acl::release_get_current_context_block();
        }
    } release_context_block;

    disconnecter = std::thread([&transport, &disconnect_rc] {
        disconnect_rc = transport->disconnectAllPeers();
    });
    ASSERT_TRUE(mock_acl::wait_get_current_context_entered());

    destroyer = std::thread([&transport, &destroyed] {
        transport.reset();
        destroyed.store(true);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    EXPECT_EQ(disconnect_rc.load(), kDisconnectPending);
    EXPECT_FALSE(destroyed.load());

    mock_acl::release_get_current_context_block();
    disconnecter.join();
    destroyer.join();
    EXPECT_EQ(disconnect_rc.load(), 0);
    EXPECT_TRUE(destroyed.load());
}

TEST_F(AscendDirectTransportTest, DisconnectAllPeers_NoPeers_ReturnsZero) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Sync_DropsRecordedPeerAndAllowsReconnect) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);

    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);

    const int connects_before = adxl_mock::get_connect_count();
    auto again = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                   0x10000, kTransferBufSize);
    ASSERT_TRUE(again.finished);
    EXPECT_FALSE(again.failed);
    EXPECT_GT(adxl_mock::get_connect_count(), connects_before);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Sync_AutoConnect_DropsRecordedPeer) {
    setenv("ASCEND_AUTO_CONNECT", "1", 1);
    UnsetEnv restore_auto_connect{"ASCEND_AUTO_CONNECT"};
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));
    EXPECT_EQ(adxl_mock::get_connect_count(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 0);

    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Sync_FailedDisconnectKeepsPeer) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));

    adxl_mock::set_disconnect_result(hixl::FAILED);
    EXPECT_EQ(transport->disconnectAllPeers(), -1);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);

    adxl_mock::set_disconnect_result(hixl::SUCCESS);
    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 2);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Sync_NotConnectedErasesPeer) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));

    adxl_mock::set_disconnect_result(hixl::NOT_CONNECTED);
    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);

    adxl_mock::set_disconnect_result(hixl::SUCCESS);
    EXPECT_EQ(transport->disconnectAllPeers(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Sync_WaitsForInFlightAndRejectsNewTransfer) {
    adxl_mock::arm_transfer_sync_block();
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    std::thread inflight;
    JoinThread join_inflight{inflight};
    std::thread disconnecter;
    JoinThread join_disconnecter{disconnecter};
    ReleaseAdxlBlocks release_blocks;

    std::atomic<bool> inflight_failed{false};
    std::atomic<bool> inflight_finished{false};
    inflight =
        std::thread([this, &transport, &inflight_failed, &inflight_finished] {
            auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                            1, 0x10000, kTransferBufSize);
            inflight_finished = result.finished;
            inflight_failed = result.failed;
        });
    ASSERT_TRUE(adxl_mock::wait_transfer_sync_entered());

    std::atomic<int> disconnect_rc{kDisconnectPending};
    disconnecter = std::thread([&transport, &disconnect_rc] {
        disconnect_rc = transport->disconnectAllPeers();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(disconnect_rc.load(), kDisconnectPending);
    ASSERT_EQ(adxl_mock::get_disconnect_count(), 0);

    auto rejected = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                      0x10000, kTransferBufSize);
    EXPECT_TRUE(rejected.finished);
    EXPECT_TRUE(rejected.failed);
    EXPECT_EQ(adxl_mock::get_transfer_count(), 1);

    adxl_mock::release_transfer_sync_block();
    inflight.join();
    disconnecter.join();
    EXPECT_TRUE(inflight_finished.load());
    EXPECT_FALSE(inflight_failed.load());
    EXPECT_EQ(disconnect_rc.load(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_Async_DrainsInFlightBeforeDisconnect) {
    adxl_mock::arm_get_status_block();
    adxl_mock::set_transfer_async_result(hixl::SUCCESS);
    adxl_mock::set_get_transfer_status_result(hixl::SUCCESS);
    adxl_mock::set_transfer_status_enum(hixl::TransferStatus::WAITING);

    auto transport = createTransport(true);
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    addRemoteSegment(transport->meta(),
                     {1, "remote_server", "192.168.1.200", 40000});

    std::thread inflight;
    JoinThread join_inflight{inflight};
    std::thread disconnecter;
    JoinThread join_disconnecter{disconnecter};
    ReleaseAdxlBlocks release_blocks;

    std::atomic<bool> inflight_failed{true};
    std::atomic<bool> inflight_finished{false};
    inflight =
        std::thread([this, &transport, &inflight_failed, &inflight_finished] {
            auto result = runRemoteTransfer(transport.get(), test_buffer_src_,
                                            1, 0x10000, kTransferBufSize);
            inflight_finished = result.finished;
            inflight_failed = result.failed;
        });
    ASSERT_TRUE(adxl_mock::wait_get_status_entered());

    std::atomic<int> disconnect_rc{kDisconnectPending};
    disconnecter = std::thread([&transport, &disconnect_rc] {
        disconnect_rc = transport->disconnectAllPeers();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(disconnect_rc.load(), kDisconnectPending);
    ASSERT_EQ(adxl_mock::get_disconnect_count(), 0);
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), 1);

    auto rejected = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                      0x10000, kTransferBufSize);
    EXPECT_TRUE(rejected.finished);
    EXPECT_TRUE(rejected.failed);
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), 1);

    adxl_mock::release_get_status_block();
    inflight.join();
    disconnecter.join();
    EXPECT_TRUE(inflight_finished.load());
    EXPECT_FALSE(inflight_failed.load());
    EXPECT_EQ(disconnect_rc.load(), 0);
    EXPECT_EQ(adxl_mock::get_disconnect_count(), 1);
}

TEST_F(AscendDirectTransportTest, DisconnectAllPeers_RestoresCallerContext) {
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_TRUE(connectOneRemotePeer(transport.get()));

    const aclrtContext caller = ContextForDevice(3);
    ASSERT_EQ(aclrtSetCurrentContext(caller), ACL_ERROR_NONE);
    EXPECT_EQ(transport->disconnectAllPeers(), 0);

    aclrtContext after = nullptr;
    ASSERT_EQ(aclrtGetCurrentContext(&after), ACL_ERROR_NONE);
    EXPECT_EQ(after, caller);
}

TEST_F(AscendDirectTransportTest,
       DisconnectAllPeers_LocalDeviceCopy_WaitsUntilCopyCompletes) {
    setenv("ASCEND_TRANSFER_TIMEOUT", "30000", 1);
    UnsetEnv restore_timeout{"ASCEND_TRANSFER_TIMEOUT"};
    mock_acl::set_skip_flag_copy(true);
    mock_acl::set_pointer_location(test_buffer_src_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);
    mock_acl::set_pointer_location(test_buffer_dst_,
                                   ACL_MEM_LOCATION_TYPE_DEVICE, 0);

    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_dst_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);
    const size_t host_allocs_before = mock_acl::host_allocs().size();

    auto batch_id = transport->allocateBatchID(1);
    ASSERT_NE(batch_id, 0);
    std::vector<Transport::TransferRequest> requests;
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = test_buffer_src_;
    req.target_id = 0;
    req.target_offset = reinterpret_cast<uint64_t>(test_buffer_dst_);
    req.length = kTransferBufSize;
    requests.push_back(req);
    ASSERT_TRUE(transport->submitTransfer(batch_id, requests).ok());

    bool submitted = false;
    for (int i = 0; i < 2000; ++i) {
        if (mock_acl::host_allocs().size() > host_allocs_before &&
            mock_acl::memcpy_async_call_count() > 0) {
            submitted = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(submitted);

    std::thread disconnecter;
    JoinThread join_disconnecter{disconnecter};
    std::atomic<int> disconnect_rc{kDisconnectPending};
    disconnecter = std::thread([&transport, &disconnect_rc] {
        disconnect_rc = transport->disconnectAllPeers();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    ASSERT_EQ(disconnect_rc.load(), kDisconnectPending);

    auto rejected = transport->allocateBatchID(1);
    ASSERT_NE(rejected, 0);
    ASSERT_TRUE(transport->submitTransfer(rejected, requests).ok());
    auto rejected_result = waitForTransfer(transport.get(), rejected);
    EXPECT_TRUE(rejected_result.finished);
    EXPECT_TRUE(rejected_result.failed);
    transport->freeBatchID(rejected);
    ASSERT_EQ(disconnect_rc.load(), kDisconnectPending);

    auto allocs = mock_acl::host_allocs();
    ASSERT_GT(allocs.size(), host_allocs_before);
    for (size_t i = host_allocs_before; i < allocs.size(); ++i) {
        *static_cast<uint32_t*>(allocs[i]) = 1;
    }
    disconnecter.join();
    EXPECT_EQ(disconnect_rc.load(), 0);

    Transport::TransferStatus status{};
    ASSERT_TRUE(transport->getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, Transport::COMPLETED);
    transport->freeBatchID(batch_id);
}

// -----------------------------------------------------------------------------
// Standalone mode tests (non-dummy-real, non-fabric-mem)
// -----------------------------------------------------------------------------

TEST_F(AscendDirectTransportTest,
       Standalone_RemoteHost_SelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 2;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"10.0.0.1:5000", "10.0.0.1:5100",
                                          "10.0.0.1:5200", "10.0.0.1:5300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "remote_host",
                                  "10.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "10.0.0.1:5200");
}

TEST_F(AscendDirectTransportTest, Standalone_SameHost_SelectsDestBufferEngine) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:6000", "127.0.0.1:6100",
                                          "127.0.0.1:6200", "127.0.0.1:6300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "same_host_process",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:6200")
        << "Same-host transfers must not apply a +1 engine offset";
}

TEST_F(AscendDirectTransportTest,
       Standalone_MissingDestBuffer_UsesFrontEndpoint) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 3;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:7000", "127.0.0.1:7100",
                                          "127.0.0.1:7200", "127.0.0.1:7300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "same_host_wrap",
                                  "127.0.0.1", endpoints);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:7000");
}

TEST_F(AscendDirectTransportTest,
       Standalone_SingleEndpoint_IgnoresDestDeviceId) {
    globalConfig().ascend_agent_mode = false;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 3;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:7400"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "single_endpoint",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:7400")
        << "A single remote endpoint is used as-is, even when dest "
           "buffer device_id is not 0";
}

TEST_F(AscendDirectTransportTest,
       Standalone_FabricMem_SameHostSelectsDestBufferEngine) {
    // Fabric mem is a Store-TE feature, so the TE must be store-init for the
    // transport to capture use_fabric_mem_=true.
    globalConfig().ascend_agent_mode = false;
    globalConfig().ascend_store_te_init = true;
    globalConfig().ascend_use_fabric_mem = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:8000", "127.0.0.1:8100",
                                          "127.0.0.1:8200", "127.0.0.1:8300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "fabric_same_host",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:8200")
        << "Fabric-mem target engine follows dest buffer device_id";

    globalConfig().ascend_use_fabric_mem = false;
    globalConfig().ascend_store_te_init = false;
}

// A non-Store (e.g. P2P/HCCS) TE must NOT inherit a Store TE's fabric flag that
// leaked into the process-global config: with ascend_use_fabric_mem=true but
// ascend_store_te_init=false, the transport must capture use_fabric_mem_=false.
// Routing still follows dest buffer device_id (no same-host offset).
TEST_F(AscendDirectTransportTest,
       Standalone_FabricFlagWithoutStoreTe_DoesNotInheritFabric) {
    globalConfig().ascend_agent_mode = false;
    globalConfig().ascend_store_te_init = false;
    globalConfig().ascend_use_fabric_mem = true;
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    constexpr int kDeviceCount = 4;
    mock_acl::set_device_count(kDeviceCount);
    g_device_id = 1;
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    ASSERT_EQ(transport->registerLocalMemory(test_buffer_src_, kRegisterMemSize,
                                             "cpu:0", true, true),
              0);

    std::vector<std::string> endpoints = {"127.0.0.1:9000", "127.0.0.1:9100",
                                          "127.0.0.1:9200", "127.0.0.1:9300"};
    addMultiEndpointRemoteSegment(transport->meta(), 1, "p2p_no_fabric",
                                  "127.0.0.1", endpoints, /*dest_device_id=*/2,
                                  0x10000, kTransferBufSize);

    initTestData(kTransferBufSize);
    auto result = runRemoteTransfer(transport.get(), test_buffer_src_, 1,
                                    0x10000, kTransferBufSize);
    ASSERT_TRUE(result.finished);
    EXPECT_FALSE(result.failed);
    EXPECT_EQ(adxl_mock::get_last_connect_target(), "127.0.0.1:9200")
        << "Non-Store TE still routes by dest buffer device_id";

    globalConfig().ascend_use_fabric_mem = false;
}

// -----------------------------------------------------------------------------
// Roce mode detection (HCCL_INTRA_ROCE_ENABLE / ASCEND_GLOBAL_RESOURCE_CONFIG)
// -----------------------------------------------------------------------------

TEST(FabricMemBestEffortAllocTest, PercentileLadderFindsFeasibleSize) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kMaxOkGiB = 35;
    constexpr size_t kExpectGiB = 32;  // 80% of 40GiB after 100%/90% fail
    constexpr size_t kTarget = kTargetGiB * kGiB;
    mock_acl::set_malloc_physical_max_success(kMaxOkGiB * kGiB);

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    ASSERT_NE(ptr, nullptr);
    if (&adxl::AdxlEngine::MallocMem == nullptr) {
        EXPECT_EQ(actual, kExpectGiB * kGiB);
        EXPECT_GT(mock_acl::malloc_physical_call_count(), 1);
    } else {
        // AdxlEngine::MallocMem is linked in this CANN build, so the VMM
        // mock percentile ladder is unused. Still require a feasible step-down.
        EXPECT_LT(actual, kTarget);
        EXPECT_GE(actual, kTarget / 2);
    }

    ascend_free_memory("ascend", ptr);
    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

TEST(FabricMemBestEffortAllocTest, BelowFiftyPercentReturnsNull) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kMaxOkGiB = 15;  // below 50% of 40GiB (=20GiB)
    mock_acl::set_malloc_physical_max_success(kMaxOkGiB * kGiB);

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTargetGiB * kGiB, "ascend",
                                                   &actual);
    EXPECT_EQ(ptr, nullptr);
    EXPECT_EQ(actual, 0);

    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

// 2.1 GiB target: 50% = 1.05 GiB. Align-down of lower percentiles yields 1 GiB
// (< 50%), which must be rejected even if physical alloc of 1 GiB would
// succeed.
TEST(FabricMemBestEffortAllocTest, AlignDownBelowMinPercentIsRejected) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTarget = (2 * kGiB) + (kGiB / 10);  // 2.1 GiB
    mock_acl::set_malloc_physical_max_success(kGiB);  // 1 GiB ok, 2 GiB fails

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    EXPECT_EQ(ptr, nullptr);
    EXPECT_EQ(actual, 0);

    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

TEST(FabricMemBestEffortAllocTest, FullTargetFirstSuccess) {
    mock_acl::reset();
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    constexpr size_t kTargetGiB = 40;
    constexpr size_t kTarget = kTargetGiB * kGiB;
    // Physical alloc is tried up to 3 attribute tiers per size.
    constexpr int kMaxPhysicalTiersPerSize = 3;
    mock_acl::set_malloc_physical_max_success(0);  // unlimited

    globalConfig().ascend_use_fabric_mem = true;
    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(kTarget, "ascend", &actual);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(actual, kTarget);  // 100% first
    EXPECT_LE(mock_acl::malloc_physical_call_count(), kMaxPhysicalTiersPerSize);

    ascend_free_memory("ascend", ptr);
    globalConfig().ascend_use_fabric_mem = false;
    mock_acl::reset();
}

namespace {
int32_t CurrentAclDevice() {
    int32_t device_id = -1;
    EXPECT_EQ(aclrtGetDevice(&device_id), ACL_ERROR_NONE);
    return device_id;
}

int g_host_alloc_calls = 0;

void* CountingHostAlloc(size_t size, size_t alignment, bool defer) {
    (void)alignment;
    (void)defer;
    ++g_host_alloc_calls;
    void* ptr = nullptr;
    EXPECT_EQ(aclrtMallocHost(&ptr, size), ACL_ERROR_NONE);
    return ptr;
}

void* NullHostAlloc(size_t, size_t, bool) { return nullptr; }

struct AgentAllocEnv {
    explicit AgentAllocEnv(int device_count) {
        mock_acl::reset();
        g_host_alloc_calls = 0;
        globalConfig().ascend_agent_mode = true;
        globalConfig().ascend_use_fabric_mem = false;
        mock_acl::set_device_count(device_count);
        ContextManager::getInstance().finalize();
        EXPECT_TRUE(ContextManager::getInstance().initialize());
    }
    ~AgentAllocEnv() {
        ContextManager::getInstance().finalize();
        globalConfig().ascend_agent_mode = false;
        globalConfig().ascend_use_fabric_mem = false;
        mock_acl::reset();
    }
};
}  // namespace

TEST(AgentModeAllocTest, ConsecutiveStoreAllocsRotateDevices) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    int first = -1;
    for (int i = 0; i < kDeviceCount; ++i) {
        size_t actual = 0;
        void* ptr =
            ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
        ASSERT_NE(ptr, nullptr);
        EXPECT_EQ(actual, kAllocSize);
        if (i == 0) {
            first = CurrentAclDevice();
            ASSERT_GE(first, 0);
            ASSERT_LT(first, kDeviceCount);
        } else {
            EXPECT_EQ(CurrentAclDevice(), (first + i) % kDeviceCount);
        }
        ascend_free_memory("ascend", ptr);
    }

    size_t actual = 0;
    void* wrap =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(wrap, nullptr);
    EXPECT_EQ(CurrentAclDevice(), first);
    ascend_free_memory("ascend", wrap);
}

TEST(AgentModeAllocTest, HostAllocRotatesDevices) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    int first = -1;
    for (int i = 0; i < kDeviceCount; ++i) {
        size_t actual = 0;
        void* ptr = ascend_allocate_memory_best_effort(
            kAllocSize, "ascend", &actual, CountingHostAlloc, kAllocSize,
            false);
        ASSERT_NE(ptr, nullptr);
        EXPECT_EQ(actual, kAllocSize);
        if (i == 0) {
            first = CurrentAclDevice();
            ASSERT_GE(first, 0);
            ASSERT_LT(first, kDeviceCount);
        } else {
            EXPECT_EQ(CurrentAclDevice(), (first + i) % kDeviceCount);
        }
        ascend_free_memory("ascend", ptr);
    }
    EXPECT_EQ(g_host_alloc_calls, kDeviceCount);
}

TEST(AgentModeAllocTest, FabricMemIgnoresHostAlloc) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);
    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(0);

    size_t actual = 0;
    void* ptr = ascend_allocate_memory_best_effort(
        kGiB, "ascend", &actual, CountingHostAlloc, kGiB, false);
    ASSERT_NE(ptr, nullptr);
    EXPECT_EQ(g_host_alloc_calls, 0) << "fabric_mem must not call host_alloc";
    EXPECT_GT(actual, 0);
    ascend_free_memory("ascend", ptr);
}

TEST(AgentModeAllocTest, FailedHostAllocDoesNotConsumeSlot) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kAllocSize = 4096;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    actual = 0;
    void* failed = ascend_allocate_memory_best_effort(
        kAllocSize, "ascend", &actual, NullHostAlloc, kAllocSize, false);
    EXPECT_EQ(failed, nullptr);
    EXPECT_EQ(actual, 0);

    actual = 0;
    void* ok =
        ascend_allocate_memory_best_effort(kAllocSize, "ascend", &actual);
    ASSERT_NE(ok, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount);
    ascend_free_memory("ascend", ok);
}

TEST(AgentModeAllocTest, DirectVmmDoesNotRotateSequencer) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* first = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(first, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", first);

    void* vmm = ascend_allocate_vmm_memory_direct(kGiB);
    ASSERT_NE(vmm, nullptr);

    actual = 0;
    void* second = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount)
        << "direct VMM must not consume the agent alloc sequencer";

    ascend_free_memory("ascend", second);
    ascend_free_memory("ascend", vmm);
}

TEST(AgentModeAllocTest, FailedBestEffortProbesDoNotSkipDevice) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(35 * kGiB);
    actual = 0;
    void* first =
        ascend_allocate_memory_best_effort(40 * kGiB, "ascend", &actual);
    ASSERT_NE(first, nullptr);
    EXPECT_GT(actual, 0);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount)
        << "failed 100%/90% probes must not consume a device slot";
    ascend_free_memory("ascend", first);

    actual = 0;
    void* second = ascend_allocate_memory_best_effort(kGiB, "ascend", &actual);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 2) % kDeviceCount);
    ascend_free_memory("ascend", second);
}

TEST(AgentModeAllocTest, EntireBestEffortFailureDoesNotConsumeSlot) {
    constexpr int kDeviceCount = 4;
    constexpr size_t kGiB = 1024ULL * 1024 * 1024;
    AgentAllocEnv env(kDeviceCount);

    size_t actual = 0;
    void* marker = ascend_allocate_memory_best_effort(4096, "ascend", &actual);
    ASSERT_NE(marker, nullptr);
    const int d0 = CurrentAclDevice();
    ascend_free_memory("ascend", marker);

    globalConfig().ascend_use_fabric_mem = true;
    mock_acl::set_malloc_physical_max_success(15 * kGiB);
    actual = 0;
    void* failed =
        ascend_allocate_memory_best_effort(40 * kGiB, "ascend", &actual);
    EXPECT_EQ(failed, nullptr);
    EXPECT_EQ(actual, 0);

    mock_acl::set_malloc_physical_max_success(0);
    actual = 0;
    void* ok = ascend_allocate_memory_best_effort(kGiB, "ascend", &actual);
    ASSERT_NE(ok, nullptr);
    EXPECT_EQ(CurrentAclDevice(), (d0 + 1) % kDeviceCount);
    ascend_free_memory("ascend", ok);
}

struct BoundRunnerGuard {
    const void* owner = nullptr;
    ~BoundRunnerGuard() { ClearAllocationAffinityPools(owner); }
};

TEST(BoundAffinityRunnerTest, DeviceTaskRunsOnThatDevicePool) {
    auto pool0 = std::make_unique<AscendThreadPool>(1, "t0-");
    auto pool1 = std::make_unique<AscendThreadPool>(1, "t1-");
    BoundRunnerGuard guard{pool0.get()};
    AllocationAffinityPools pools;
    for (auto* pool : {pool0.get(), pool1.get()}) {
        pools.per_device.push_back([pool](std::function<void()> task) {
            (void)pool->tryEnqueue(std::move(task));
        });
    }
    PublishAllocationAffinityPools(guard.owner, std::move(pools));

    std::atomic<int> which{-1};
    RunAllocationOnAffinityPool(0, [&] { which = 0; });
    EXPECT_EQ(which.load(), 0);
    RunAllocationOnAffinityPool(1, [&] { which = 1; });
    EXPECT_EQ(which.load(), 1);

    ClearAllocationAffinityPools(guard.owner);
    which = -1;
    RunAllocationOnAffinityPool(1, [&] { which = 7; });
    EXPECT_EQ(which.load(), 7);
}

TEST(BoundAffinityRunnerTest, MissingDeviceUsesSharedRunner) {
    auto shared = std::make_unique<AscendThreadPool>(1, "sh-");
    auto device = std::make_unique<AscendThreadPool>(1, "dv-");
    BoundRunnerGuard guard{shared.get()};
    AllocationAffinityPools pools;
    pools.shared = MakeAllocationRunner(shared.get());
    pools.per_device.push_back(MakeAllocationRunner(device.get()));
    PublishAllocationAffinityPools(guard.owner, std::move(pools));

    std::atomic<int> which{-1};
    RunAllocationOnAffinityPool(0, [&] { which = 1; });
    EXPECT_EQ(which.load(), 1);
    RunAllocationOnAffinityPool(3, [&] { which = 0; });
    EXPECT_EQ(which.load(), 0);
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_StringRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:device"})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_ArrayRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:host"]})"));
}

TEST(RoceModeDetectionTest, HccsDeviceProtocolDesc) {
    // Ported from upstream #5049: only the resolved hccs:device entry gates
    // HCCS device alignment.
    EXPECT_TRUE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"hccs:device"})"));
    EXPECT_TRUE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})"));
    EXPECT_TRUE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{)"
        R"("protocol_desc":["hccs:host","hccs:device"]}})"));
    EXPECT_FALSE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"hccs:host"})"));
    EXPECT_FALSE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:device"})"));
    EXPECT_FALSE(HasHccsDeviceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"listen_port":26666}})"));
    EXPECT_FALSE(HasHccsDeviceProtocolDescInGlobalResourceConfig(""));
    EXPECT_FALSE(HasHccsDeviceProtocolDescInGlobalResourceConfig("{not json"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_RoceHostString) {
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:host"})"));
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_RoceDeviceIsNotHost) {
    EXPECT_FALSE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"roce:device"})"));
    EXPECT_FALSE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:device"]})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_ArrayContainsRoceHost) {
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":["hccs:device","roce:host"]})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_NonRoceDesc) {
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.protocol_desc":"hccs:device"})"));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config.listen_port":26666})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_NestedRoceDesc) {
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(
        R"({"comm_resource_config":{"protocol_desc":"roce:device"}})"));
}

TEST(RoceModeDetectionTest, GlobalResourceConfig_InvalidJson) {
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig("{not json"));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        R"("comm_resource_config.protocol_desc":"roce:device")"));
}

TEST(RoceModeDetectionTest, IsRoceModeEnabled_FromGlobalResourceConfig) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"roce:device"})", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
}

TEST(RoceModeDetectionTest, IsRoceModeEnabled_FromHcclEnv) {
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    setenv("HCCL_INTRA_ROCE_ENABLE", "1", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    EXPECT_TRUE(IsHcclIntraRoceEnabled());
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
}

// roce:device and roce:host report RoCE mode without setting
// IsHcclIntraRoceEnabled().
TEST(RoceModeDetectionTest, HcclIntraRoceIgnoresProtocolDesc) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"roce:device"})", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    EXPECT_FALSE(IsHcclIntraRoceEnabled());

    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG",
           R"({"comm_resource_config.protocol_desc":"roce:host"})", 1);
    EXPECT_TRUE(IsRoceModeEnabled());
    EXPECT_FALSE(IsHcclIntraRoceEnabled());

    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    setenv("HCCL_INTRA_ROCE_ENABLE", "0", 1);
    EXPECT_FALSE(IsHcclIntraRoceEnabled());
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
}

// The unread-device assignment is a pure function so the distribution can be
// asserted with a constructed topology instead of depending on this host's
// NUMA layout.
TEST(AscendAffinityPlanTest, UnreadDevicesSpreadEvenlyOverNodes) {
    const std::vector<std::pair<int, std::vector<int>>> nodes{
        {2, {2, 3}}, {10, {10, 11}}, {18, {18}}};
    const auto assignment = AllocateUnreadDevicesToNumaNodes(7, nodes);
    ASSERT_EQ(assignment.size(), 7U);
    std::vector<size_t> per_node(nodes.size(), 0);
    for (size_t index : assignment) {
        ASSERT_LT(index, nodes.size());
        ++per_node[index];
    }
    // Fewest-used node first, ties broken by node id: devices land on the nodes
    // round-robin, so their counts differ by at most one.
    EXPECT_EQ(per_node[0], 3U);
    EXPECT_EQ(per_node[1], 2U);
    EXPECT_EQ(per_node[2], 2U);
    EXPECT_EQ(assignment, (std::vector<size_t>{0, 1, 2, 0, 1, 2, 0}));
    // Fewer than two usable nodes: nothing to spread over, so the plan stays
    // unbound instead of pinning every device to the only node.
    EXPECT_TRUE(AllocateUnreadDevicesToNumaNodes(4, {{0, {0, 1}}}).empty());
}

TEST(AscendAffinityPlanTest, BuildPlanInvariants) {
    const std::vector<int32_t> ids{0, 1, 2};
    const auto plan = BuildAscendAffinityPlan(ids);
    ASSERT_EQ(plan.per_device_cpus.size(), ids.size());

    const auto& nodes = NumaNodeCpuLists();
    for (const auto& cpus : plan.per_device_cpus) {
        if (cpus.empty()) {
            continue;
        }
        // A non-empty entry must be exactly one readable node's cpulist.
        bool matches_node = false;
        for (const auto& node : nodes) {
            matches_node = matches_node || node.second == cpus;
        }
        EXPECT_TRUE(matches_node);
    }
    // The shared set is published only when every device resolved to the same
    // node, so it must then match every per-device entry.
    if (!plan.shared_cpus.empty()) {
        for (const auto& cpus : plan.per_device_cpus) {
            EXPECT_EQ(cpus, plan.shared_cpus);
        }
    }
}

TEST(AscendAffinityPlanTest, SelectNumaNodeForDeviceMapsByPhysicalId) {
    const std::vector<std::pair<int, std::vector<int>>> nodes8{
        {0, {0}}, {1, {1}}, {2, {2}}, {3, {3}},
        {4, {4}}, {5, {5}}, {6, {6}}, {7, {7}},
    };
    // Spread devices round-robin by physical ID across all usable NUMA nodes:
    // an 8-NPU job covers all 8 nodes; a 16-NPU job places 2 NPUs per node.
    for (int32_t phy = 0; phy < 16; ++phy) {
        EXPECT_EQ(SelectNumaNodeForDevice(phy, nodes8),
                  static_cast<size_t>(phy % 8));
    }
    // Negative physical ID clamps to 0.
    EXPECT_EQ(SelectNumaNodeForDevice(-1, nodes8), 0U);
    // Single-node cpuset stays unbound.
    EXPECT_FALSE(SelectNumaNodeForDevice(0, {{0, {0, 1}}}).has_value());
}

TEST(AscendAffinityPlanTest, SingleDevicePopulatesSharedCpusWhenMultiNode) {
    const auto plan = BuildAscendAffinityPlan({3});
    ASSERT_EQ(plan.per_device_cpus.size(), 1U);
    EXPECT_EQ(plan.shared_cpus, plan.per_device_cpus[0]);
    const auto& nodes = NumaNodeCpuLists();
    if (nodes.size() >= 2) {
        EXPECT_FALSE(plan.shared_cpus.empty());
        bool matches_node = false;
        for (const auto& node : nodes) {
            matches_node = matches_node || node.second == plan.shared_cpus;
        }
        EXPECT_TRUE(matches_node);
    }
}

// The allocation-affinity registry is shared with TENT, so the publication and
// clear contract is verified directly here (the transport tests exercise it
// through the host allocator).
TEST(AscendBoundAffinityRunnerTest, PublishesAndClearsSharedRunner) {
    int owner = 0;
    int other_owner = 0;
    ClearAllocationAffinityPools(&owner);
    int runs = 0;
    AllocationAffinityPools pools;
    pools.shared = [&runs](std::function<void()> task) {
        ++runs;
        task();
    };
    PublishAllocationAffinityPools(&owner, std::move(pools));
    bool ran_inline = false;
    RunAllocationOnAffinityPool(-1, [&ran_inline] { ran_inline = true; });
    EXPECT_TRUE(ran_inline);
    EXPECT_EQ(runs, 1);
    // A clear from a different owner must not remove this runner.
    ClearAllocationAffinityPools(&other_owner);
    RunAllocationOnAffinityPool(-1, [] {});
    EXPECT_EQ(runs, 2);
    ClearAllocationAffinityPools(&owner);
    RunAllocationOnAffinityPool(-1, [] {});
    EXPECT_EQ(runs, 2);
}

TEST(AscendBoundAffinityRunnerTest, PublishesAndClearsPerDeviceRunners) {
    int owner = 0;
    ClearAllocationAffinityPools(&owner);
    std::vector<int> runs(2, 0);
    AllocationAffinityPools pools;
    for (int i = 0; i < 2; ++i) {
        pools.per_device.push_back([&runs, i](std::function<void()> task) {
            ++runs[static_cast<size_t>(i)];
            task();
        });
    }
    PublishAllocationAffinityPools(&owner, std::move(pools));
    RunAllocationOnAffinityPool(1, [] {});
    EXPECT_EQ(runs[0], 0);
    EXPECT_EQ(runs[1], 1);
    // A device without a runner of its own falls back to the shared runner;
    // with none published it runs inline.
    RunAllocationOnAffinityPool(5, [] {});
    EXPECT_EQ(runs[0] + runs[1], 1);
    ClearAllocationAffinityPools(&owner);
    RunAllocationOnAffinityPool(1, [] {});
    EXPECT_EQ(runs[1], 1);
}

TEST(AscendBoundAffinityRunnerTest,
     SharedPtrRunnerSurvivesClearStopAndDestroy) {
    int owner = 0;
    ClearAllocationAffinityPools(&owner);

    auto pool = std::make_shared<AscendThreadPool>(1, "aff-uaf-",
                                                   std::vector<int>{});
    auto runner = MakeAllocationRunner(pool);

    AllocationAffinityPools pools;
    pools.shared = runner;
    PublishAllocationAffinityPools(&owner, std::move(pools));

    // Simulate the race where an allocating thread copies `runner` out of the
    // registry before teardown clears the registry, stops the pool, and drops
    // the transport's owning reference.
    ClearAllocationAffinityPools(&owner);
    pool->stop();
    pool.reset();

    bool ran_inline = false;
    runner([&ran_inline] { ran_inline = true; });
    EXPECT_TRUE(ran_inline);
}

// -----------------------------------------------------------------------------
// Store vs P2P protocol split via a single ASCEND_GLOBAL_RESOURCE_CONFIG:
// top-level = default (P2P, e.g. HCCS), optional "store" sub-object overrides
// it for a Store-init TE (e.g. RoCE). Resolution is gated on
// ascend_store_te_init.
// -----------------------------------------------------------------------------

namespace {
// Top-level default = HCCS (P2P), "store" override = RoCE (Store).
constexpr const char* kDualProtocolConfig =
    R"({"comm_resource_config":{"protocol_desc":"hccs:device"},)"
    R"("store":{"comm_resource_config":{"protocol_desc":"roce:device"}}})";

struct StoreTeInitScope {
    explicit StoreTeInitScope(bool v) {
        globalConfig().ascend_store_te_init = v;
    }
    ~StoreTeInitScope() { globalConfig().ascend_store_te_init = false; }
};
}  // namespace

TEST(StoreResourceConfigSplitTest, NoStoreKey_PassthroughVerbatimBothRoles) {
    const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})";
    {
        StoreTeInitScope store(true);
        EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    }
    {
        StoreTeInitScope store(false);
        EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    }
}

TEST(StoreResourceConfigSplitTest, EmptyOrNull_ReturnsEmpty) {
    StoreTeInitScope store(true);
    EXPECT_TRUE(ResolveAscendGlobalResourceConfig(nullptr).empty());
    EXPECT_TRUE(ResolveAscendGlobalResourceConfig("").empty());
}

TEST(StoreResourceConfigSplitTest, StoreRole_SelectsStoreSubtreeRoce) {
    StoreTeInitScope store(true);
    std::string resolved =
        ResolveAscendGlobalResourceConfig(kDualProtocolConfig);
    // Store TE gets the "store" subtree (RoCE), with the "store" key stripped.
    EXPECT_TRUE(HasRoceProtocolDescInGlobalResourceConfig(resolved.c_str()));
    EXPECT_EQ(resolved.find("hccs"), std::string::npos);
    EXPECT_EQ(resolved.find("\"store\""), std::string::npos);
}

TEST(StoreResourceConfigSplitTest, DefaultRole_StripsStoreKeyHccs) {
    StoreTeInitScope store(false);
    std::string resolved =
        ResolveAscendGlobalResourceConfig(kDualProtocolConfig);
    // P2P/default TE gets the top-level (HCCS) with the "store" key removed.
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(resolved.c_str()));
    EXPECT_NE(resolved.find("hccs"), std::string::npos);
    EXPECT_EQ(resolved.find("roce"), std::string::npos);
    EXPECT_EQ(resolved.find("\"store\""), std::string::npos);
}

TEST(StoreResourceConfigSplitTest,
     StoreRoleMissingStoreKey_FallsBackToDefault) {
    const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"}})";
    StoreTeInitScope store(true);
    // No "store" key -> store TE falls back to the (verbatim) default config.
    EXPECT_EQ(ResolveAscendGlobalResourceConfig(cfg), std::string(cfg));
    EXPECT_FALSE(HasRoceProtocolDescInGlobalResourceConfig(
        ResolveAscendGlobalResourceConfig(cfg).c_str()));
}

TEST(StoreResourceConfigSplitTest, RoceHostInStoreSubtreeStillMatches) {
    // Host memory is allocated after ascend_store_te_init is cleared, so the
    // raw env has to match a roce:host entry in the store subtree.
    constexpr const char* cfg =
        R"({"comm_resource_config":{"protocol_desc":"hccs:device"},)"
        R"("store":{"comm_resource_config":{"protocol_desc":"roce:host"}}})";
    StoreTeInitScope store(false);
    EXPECT_TRUE(HasRoceHostProtocolDescInGlobalResourceConfig(cfg));
    const std::string resolved = ResolveAscendGlobalResourceConfig(cfg);
    EXPECT_FALSE(
        HasRoceHostProtocolDescInGlobalResourceConfig(resolved.c_str()));
}

// The headline case: one env var, Store TE -> RoCE, P2P TE -> HCCS.
TEST(StoreResourceConfigSplitTest, IsRoceModeEnabled_StoreRoceP2pHccs) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    setenv("ASCEND_GLOBAL_RESOURCE_CONFIG", kDualProtocolConfig, 1);
    {
        StoreTeInitScope store(true);
        EXPECT_TRUE(IsRoceModeEnabled()) << "Store TE should resolve to RoCE";
    }
    {
        StoreTeInitScope store(false);
        EXPECT_FALSE(IsRoceModeEnabled()) << "P2P TE should resolve to HCCS";
    }
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
}

// -----------------------------------------------------------------------------
// Inject MC_CUSTOM_TOPO_JSON as comm_resource_config.nic_topo_path when the
// HIXL global resource config leaves nic_topo_path empty (Host RoCE endpoint
// auto-generation fallback).
// -----------------------------------------------------------------------------

namespace {
struct CustomTopoJsonScope {
    explicit CustomTopoJsonScope(const char* value) {
        if (value == nullptr) {
            unsetenv("MC_CUSTOM_TOPO_JSON");
        } else {
            setenv("MC_CUSTOM_TOPO_JSON", value, 1);
        }
    }
    ~CustomTopoJsonScope() { unsetenv("MC_CUSTOM_TOPO_JSON"); }
};
}  // namespace

TEST(InjectNicTopoPathTest, NoCustomTopoJson_ConfigUnchanged) {
    CustomTopoJsonScope env(nullptr);
    const std::string cfg =
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, EmptyConfig_CreatesConfigWithFlatKey) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe("");
    EXPECT_NE(out.find("comm_resource_config.nic_topo_path"),
              std::string::npos);
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
}

TEST(InjectNicTopoPathTest, EmptyNicTopoPath_IsInjected) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config.nic_topo_path":""})");
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
}

TEST(InjectNicTopoPathTest, FlatNicTopoPath_NotOverwritten) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg =
        R"({"comm_resource_config.nic_topo_path":"/explicit.json"})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, NestedNicTopoPath_NotOverwritten) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg =
        R"({"comm_resource_config":{"nic_topo_path":"/explicit.json"}})";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

TEST(InjectNicTopoPathTest, ProtocolDescPreservedWhenInjected) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"}})");
    EXPECT_NE(out.find("roce:host"), std::string::npos);
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
    // A nested comm_resource_config already exists: inject nested, not flat.
    EXPECT_EQ(out.find("comm_resource_config.nic_topo_path"),
              std::string::npos);
}

TEST(InjectNicTopoPathTest, NestedCommResourceConfigInjectsNestedDropsFlat) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string out = InjectNicTopoPathFromCustomTopoEnvTe(
        R"({"comm_resource_config":{"protocol_desc":"roce:host"},)"
        R"("comm_resource_config.nic_topo_path":""})");
    EXPECT_NE(out.find("/etc/mooncake/nic_topo.json"), std::string::npos);
    EXPECT_EQ(out.find("comm_resource_config.nic_topo_path"), std::string::npos)
        << "the flat key must be dropped once the nested object is used";
}

TEST(InjectNicTopoPathTest, InvalidJson_Unchanged) {
    CustomTopoJsonScope env("/etc/mooncake/nic_topo.json");
    const std::string cfg = "{not json";
    EXPECT_EQ(InjectNicTopoPathFromCustomTopoEnvTe(cfg), cfg);
}

// End-to-end: MC_CUSTOM_TOPO_JSON is injected regardless of the transport
// scenario (HIXL decides whether to consume nic_topo_path).
TEST_F(AscendDirectTransportTest, GlobalResourceConfig_InjectsCustomTopoJson) {
    unsetenv("HCCL_INTRA_ROCE_ENABLE");
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    setenv("MC_CUSTOM_TOPO_JSON", "/etc/mooncake/nic_topo.json", 1);
    mock_acl::set_device_count(1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("GlobalResourceConfig");
    ASSERT_NE(it, opts.end());
    EXPECT_NE(it->second.find("/etc/mooncake/nic_topo.json"),
              std::string::npos);
    unsetenv("MC_CUSTOM_TOPO_JSON");
}

TEST_F(AscendDirectTransportTest,
       GlobalResourceConfig_NoInjectWithoutCustomTopoJson) {
    unsetenv("ASCEND_GLOBAL_RESOURCE_CONFIG");
    unsetenv("MC_CUSTOM_TOPO_JSON");
    mock_acl::set_device_count(1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.find("GlobalResourceConfig"), opts.end())
        << "GlobalResourceConfig must stay unset when nothing is configured";
}

TEST(RoceModeDetectionTest, InjectRoceListenPortIfMissing) {
    EXPECT_EQ(AdxlRoceListenPort(20000), 30000);
    EXPECT_EQ(AdxlRoceListenPort(60000), 50000);

    // Flat config gets flat listen_port injected.
    const std::string flat = InjectRoceListenPortIfMissing(
        R"({"comm_resource_config.protocol_desc":["roce:device"]})", 30012);
    EXPECT_NE(flat.find("\"comm_resource_config.listen_port\":30012"),
              std::string::npos);

    // Nested config gets nested listen_port injected.
    const std::string nested = InjectRoceListenPortIfMissing(
        R"({"comm_resource_config":{"protocol_desc":["roce:device"]}})", 30012);
    EXPECT_NE(nested.find("\"listen_port\":30012"), std::string::npos);

    // Explicit user-provided listen_port is preserved verbatim.
    const std::string explicit_cfg =
        R"({"comm_resource_config.protocol_desc":["roce:device"],"comm_resource_config.listen_port":26666})";
    EXPECT_EQ(InjectRoceListenPortIfMissing(explicit_cfg, 30012), explicit_cfg);
}

// -----------------------------------------------------------------------------
// Client-Server mode: when capability is supported and user did not set
// ASCEND_LOCAL_COMM_RES, Mooncake auto-injects LocalCommRes={"version":"1.3"}
// so EngineFactory selects HixlEngine (HixlCS path).
// -----------------------------------------------------------------------------

class ClientServerModeTest : public AscendDirectTransportTest {
   protected:
    void SetUp() override {
        AscendDirectTransportTest::SetUp();
        unsetenv("ASCEND_LOCAL_COMM_RES");
    }
    void TearDown() override {
        unsetenv("ASCEND_LOCAL_COMM_RES");
        AscendDirectTransportTest::TearDown();
    }
};

TEST_F(ClientServerModeTest, AutoInjectLocalCommResWhenSupported) {
    adxl_mock::set_capability_result(hixl::SUCCESS, 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("LocalCommRes");
    ASSERT_NE(it, opts.end());
    EXPECT_EQ(it->second, R"({"version":"1.3"})");
}

TEST_F(ClientServerModeTest, NoInjectWhenNotSupported) {
    adxl_mock::set_capability_result(hixl::SUCCESS, 0);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.find("LocalCommRes"), opts.end());
}

TEST_F(ClientServerModeTest, UserEnvOverridesAutoInject) {
    adxl_mock::set_capability_result(hixl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", R"({"version":"1.2"})", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    auto it = opts.find("LocalCommRes");
    ASSERT_NE(it, opts.end());
    EXPECT_EQ(it->second, R"({"version":"1.2"})");
}

TEST_F(ClientServerModeTest, RejectNonzeroBufferPoolInClientServerMode) {
    // HIXL CS mode only supports BufferPool=0:0; a nonzero ASCEND_BUFFER_POOL
    // must be rejected before initialization instead of failing inside HIXL.
    adxl_mock::set_capability_result(hixl::SUCCESS, 1);
    setenv("ASCEND_BUFFER_POOL", "4:8", 1);
    auto transport = createTransport();
    EXPECT_EQ(transport, nullptr);
    unsetenv("ASCEND_BUFFER_POOL");
}

TEST_F(ClientServerModeTest, AcceptZeroBufferPoolInClientServerMode) {
    adxl_mock::set_capability_result(hixl::SUCCESS, 1);
    setenv("ASCEND_BUFFER_POOL", "0:0", 1);
    auto transport = createTransport();
    EXPECT_NE(transport, nullptr);
    unsetenv("ASCEND_BUFFER_POOL");
}

TEST_F(ClientServerModeTest, McAscendEnvTakesPrecedenceOverLegacy) {
    adxl_mock::set_capability_result(hixl::SUCCESS, 1);
    setenv("ASCEND_LOCAL_COMM_RES", R"({"version":"1.2"})", 1);
    setenv("MC_ASCEND_LOCAL_COMM_RES", R"({"version":"1.5"})", 1);
    setenv("ASCEND_RDMA_TC", "10", 1);
    setenv("MC_ASCEND_RDMA_TC", "20", 1);
    setenv("ASCEND_RDMA_SL", "1", 1);
    setenv("MC_ASCEND_RDMA_SL", "2", 1);
    setenv("ASCEND_BUFFER_POOL", "4:8", 1);
    setenv("MC_ASCEND_BUFFER_POOL", "0:0", 1);
    auto transport = createTransport();
    ASSERT_NE(transport, nullptr);
    const auto opts = adxl_mock::get_last_init_options();
    EXPECT_EQ(opts.at("LocalCommRes"), R"({"version":"1.5"})");
    EXPECT_EQ(opts.at("RdmaTrafficClass"), "20");
    EXPECT_EQ(opts.at("RdmaServiceLevel"), "2");
    EXPECT_EQ(opts.at("BufferPool"), "0:0");
}

// Bind the real transport without a remote server; only device resolution
// fails.
namespace mooncake {
class TransferEngineImplTestPeer {
   public:
    static void bindAscend(TransferEngine& engine,
                           std::shared_ptr<Transport> transport) {
        auto& impl = *engine.impl_;
        impl.multi_transports_->transport_map_.clear();
        impl.multi_transports_->transport_map_.emplace("ascend", transport);
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "resolve-test-remote";
        desc->protocol = "ascend";
        const auto name = desc->name;
        impl.getMetadata()->addLocalSegment(41, name, std::move(desc));
    }
};
}  // namespace mooncake

namespace {
struct ResolveFailureScope {
    ResolveFailureScope() { g_get_device_result = 1; }
    ~ResolveFailureScope() { g_get_device_result = ACL_ERROR_NONE; }
};

struct RestoreAgentMode {
    bool original = globalConfig().ascend_agent_mode;
    ~RestoreAgentMode() { globalConfig().ascend_agent_mode = original; }
};
}  // namespace

class AscendScatterResolveFailureTest
    : public AscendDirectTransportTest,
      public ::testing::WithParamInterface<size_t> {};

TEST_P(AscendScatterResolveFailureTest, RejectsEveryLegacyFragmentExactlyOnce) {
    RestoreAgentMode restore;
    globalConfig().ascend_agent_mode = true;
    auto installed = createTransport();
    ASSERT_NE(installed, nullptr);
    std::shared_ptr<AscendDirectTransport> transport(std::move(installed));
    ASSERT_FALSE(transport->supportsGroupedScatter());
    TransferEngine engine(false);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    TransferEngineImplTestPeer::bindAscend(engine, transport);

    std::array<char, 128> local, remote;
    local.fill('L');
    remote.fill('R');
    const auto before_local = local;
    const auto before_remote = remote;
    const std::array<size_t, 3> offsets{8, 40, 96};
    const std::array<size_t, 3> lengths{8, 8, 8};
    std::vector<std::pair<size_t, bool>> callbacks;
    TransferEngine::ScatterTransferRange range{
        .opcode = TransferRequest::READ,
        .remote_segment = "resolve-test-remote",
        .remote_base_offset = reinterpret_cast<uint64_t>(remote.data()),
        .remote_size = remote.size(),
        .local_buffer = local.data(),
        .local_capacity = local.size(),
        .local_offsets = std::span(offsets).first(GetParam()),
        .remote_offsets = std::span(offsets).first(GetParam()),
        .lengths = std::span(lengths).first(GetParam()),
        .on_fragment_complete = [&callbacks](size_t index,
                                             const Status& status) {
            callbacks.emplace_back(index, status.ok());
        }};
    const auto device_calls = mock_acl::get_get_device_call_count();
    const auto sync_copies = adxl_mock::get_transfer_count();
    const auto async_copies = adxl_mock::get_transfer_async_count();
    ResolveFailureScope inject;
    auto operation = engine.submitScatter({range});
    EXPECT_FALSE(operation.wait().ok());
    std::vector<std::pair<size_t, bool>> expected;
    for (size_t i = 0; i < GetParam(); ++i) expected.emplace_back(i, false);
    EXPECT_EQ(callbacks, expected);
    EXPECT_GT(mock_acl::get_get_device_call_count(), device_calls);
    EXPECT_EQ(adxl_mock::get_transfer_count(), sync_copies);
    EXPECT_EQ(adxl_mock::get_transfer_async_count(), async_copies);
    EXPECT_EQ(local, before_local);
    EXPECT_EQ(remote, before_remote);
    EXPECT_FALSE(operation.wait().ok());
    EXPECT_FALSE(operation.waitFor(std::chrono::milliseconds(0)).ok());
    EXPECT_EQ(callbacks, expected);
}

INSTANTIATE_TEST_SUITE_P(SingleAndMultipleLegacyTasks,
                         AscendScatterResolveFailureTest,
                         ::testing::Values(size_t{1}, size_t{3}));

namespace {

struct MockPinState {
    int32_t acl_v2_ret = 0;
    int acl_v2_calls = 0;
    int acl_unreg_calls = 0;
    std::vector<void*> reg_addrs;
    std::vector<void*> unreg_addrs;
    std::vector<aclrtContext> unreg_ctxs;
};

static MockPinState* g_mock_pin_state = nullptr;

int32_t MockAclV2Reg(void* addr, uint64_t /*len*/, uint32_t flag) {
    ++g_mock_pin_state->acl_v2_calls;
    EXPECT_EQ(flag, 0x10000000U);
    g_mock_pin_state->reg_addrs.push_back(addr);
    return g_mock_pin_state->acl_v2_ret;
}

int32_t MockAclUnreg(void* addr) {
    ++g_mock_pin_state->acl_unreg_calls;
    aclrtContext ctx = nullptr;
    (void)aclrtGetCurrentContext(&ctx);
    g_mock_pin_state->unreg_addrs.push_back(addr);
    g_mock_pin_state->unreg_ctxs.push_back(ctx);
    return 0;
}

class HostPinMockScope {
   public:
    HostPinMockScope() {
        g_mock_pin_state = &state;
        ops.acl_host_register_v2 = &MockAclV2Reg;
        ops.acl_host_unregister = &MockAclUnreg;
        SetHostPinOpsForTesting(&ops);
    }

    ~HostPinMockScope() {
        SetHostPinOpsForTesting(nullptr);
        g_mock_pin_state = nullptr;
    }

    MockPinState state;
    HostPinOps ops;
};

}  // namespace

TEST(HostMemoryPinTest, SkipsNonA5Soc) {
    mock_acl::reset();
    mock_acl::set_soc_name("Ascend910_9391");
    HostPinMockScope scope;
    int dummy = 0;
    mock_acl::set_pointer_location(&dummy, ACL_MEM_LOCATION_TYPE_UNREGISTERED,
                                   0);
    HostPinHandle handle;
    EXPECT_FALSE(
        EnsureHostMemoryPinned(&dummy, 4096, ContextForDevice(0), &handle));
    EXPECT_FALSE(handle.owned);
    EXPECT_EQ(scope.state.acl_v2_calls, 0);
}

TEST(HostMemoryPinTest, SkipsSvmManagedMemory) {
    mock_acl::reset();
    mock_acl::set_soc_name("Ascend950PR_9579");
    HostPinMockScope scope;
    int dummy = 0;
    mock_acl::set_pointer_location(&dummy, ACL_MEM_LOCATION_TYPE_HOST, 0);
    HostPinHandle handle;
    EXPECT_TRUE(
        EnsureHostMemoryPinned(&dummy, sizeof(dummy), nullptr, &handle));
    EXPECT_FALSE(handle.owned);
    EXPECT_EQ(scope.state.acl_v2_calls, 0);
}

TEST(HostMemoryPinTest, PinsViaAclV2AndReleasesUnderContext) {
    mock_acl::reset();
    mock_acl::set_soc_name("Ascend950PR_9579");
    HostPinMockScope scope;
    int dummy = 0;
    mock_acl::set_pointer_location(&dummy, ACL_MEM_LOCATION_TYPE_UNREGISTERED,
                                   0);
    aclrtContext target_ctx = ContextForDevice(2);
    HostPinHandle handle;
    EXPECT_TRUE(EnsureHostMemoryPinned(&dummy, 4096, target_ctx, &handle));
    EXPECT_TRUE(handle.owned);
    EXPECT_EQ(scope.state.acl_v2_calls, 1);

    // Current context should be restored after pinning and releasing.
    aclrtContext cur = nullptr;
    ASSERT_EQ(aclrtGetCurrentContext(&cur), ACL_ERROR_NONE);
    EXPECT_EQ(cur, ContextForDevice(0));

    ReleaseHostMemoryPin(handle);
    ASSERT_EQ(scope.state.unreg_addrs.size(), 1U);
    EXPECT_EQ(scope.state.unreg_addrs[0], &dummy);
    EXPECT_EQ(scope.state.unreg_ctxs[0], target_ctx);
    ASSERT_EQ(aclrtGetCurrentContext(&cur), ACL_ERROR_NONE);
    EXPECT_EQ(cur, ContextForDevice(0));
}

TEST(HostMemoryPinTest, AlreadyRegisteredDoesNotTakeOwnership) {
    mock_acl::reset();
    mock_acl::set_soc_name("Ascend950PR_9579");
    HostPinMockScope scope;
    scope.state.acl_v2_ret = 507910;  // ACL_ERROR_HOST_MEM_ALREADY_REGISTERED
    int dummy = 0;
    mock_acl::set_pointer_location(&dummy, ACL_MEM_LOCATION_TYPE_UNREGISTERED,
                                   0);
    HostPinHandle handle;
    EXPECT_TRUE(
        EnsureHostMemoryPinned(&dummy, 4096, ContextForDevice(1), &handle));
    EXPECT_FALSE(handle.owned);
    EXPECT_EQ(scope.state.acl_v2_calls, 1);

    ReleaseHostMemoryPin(handle);
    EXPECT_EQ(scope.state.acl_unreg_calls, 0);
}

TEST(HostMemoryPinTest, SharedHostMapperPinsOnceAndReleasesOnDestroy) {
    mock_acl::reset();
    mock_acl::set_soc_name("Ascend950PR_9579");
    HostPinMockScope scope;
    const uint64_t gran = host_memfd::Granularity();
    int fd = -1;
    void* mapped_addr = nullptr;
    std::string error;
    if (!host_memfd::Create(gran, fd, mapped_addr, error)) {
        GTEST_SKIP() << "memfd allocation unavailable: " << error;
    }
    mock_acl::set_pointer_location(mapped_addr,
                                   ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
    const std::string handle_str = host_memfd::ExportHandle(fd);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    TransferMetadata::BufferDesc buf{};
    buf.addr = reinterpret_cast<uint64_t>(mapped_addr);
    buf.length = gran;
    buf.shm_name = handle_str;
    desc->buffers.push_back(buf);

    {
        SharedHostMapper mapper;
        void* local_addr = nullptr;
        ASSERT_TRUE(mapper.Translate(desc, buf.addr + 64, 128, &local_addr,
                                     ContextForDevice(0)));
        EXPECT_EQ(local_addr, static_cast<char*>(mapped_addr) + 64);
        EXPECT_EQ(scope.state.acl_v2_calls, 1);

        // Process-global pin: subsequent slices (even on another context)
        // must reuse the cached pin.
        ASSERT_TRUE(mapper.Translate(desc, buf.addr + 256, 128, &local_addr,
                                     ContextForDevice(1)));
        EXPECT_EQ(scope.state.acl_v2_calls, 1);
    }
    EXPECT_EQ(scope.state.acl_unreg_calls, 1);
    (void)munmap(mapped_addr, gran);
    close(fd);
}

TEST(HostMemoryPinTest,
     ExecutorBufferPoolHostMemPinsOnceAndReleasesOnDeregister) {
    mock_acl::reset();
    adxl_mock::reset();
    mock_acl::set_soc_name("Ascend950PR_9579");
    mock_acl::set_device_count(8);
    HostPinMockScope scope;

    auto metadata = std::make_shared<TransferMetadata>("P2PHANDSHAKE");
    auto local_desc = std::make_shared<TransferMetadata::SegmentDesc>();
    local_desc->name = "pin-exec-local";
    for (int i = 0; i < 8; ++i) {
        local_desc->rank_info.endpoints.push_back("127.0.0.1:" +
                                                  std::to_string(24000 + i));
    }
    TransferExecutorBase::InitParams params;
    params.metadata = metadata;
    params.use_buffer_pool = true;
    for (int i = 0; i < 8; ++i) {
        params.local_adxl_engine_names.push_back(
            local_desc->rank_info.endpoints[i]);
        params.local_engine_contexts.push_back(ContextForDevice(i));
        params.local_engine_device_ids.push_back(i);
    }
    metadata->addLocalSegment(LOCAL_SEGMENT_ID, local_desc->name,
                              std::move(local_desc));

    auto executor = TransferExecutorBase::Create(params);
    ASSERT_NE(executor, nullptr);
    ASSERT_EQ(executor->initialize(), 0);

    std::array<char, 4096> host_buf{};
    mock_acl::set_pointer_location(host_buf.data(),
                                   ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
    // Pin once for the process even with multiple target engines and
    // use_buffer_pool=true.
    ASSERT_EQ(executor->registerMem(host_buf.data(), host_buf.size(),
                                    hixl::MEM_HOST, /*use_buffer_pool=*/true,
                                    /*remote_accessible=*/true, {1, 5}),
              0);
    EXPECT_EQ(scope.state.acl_v2_calls, 1);
    EXPECT_EQ(adxl_mock::get_register_mem_count(), 0);

    ASSERT_EQ(executor->deregisterMem(host_buf.data()), 0);
    EXPECT_EQ(scope.state.acl_unreg_calls, 1);

    std::array<char, 4096> host_buf_kept{};
    mock_acl::set_pointer_location(host_buf_kept.data(),
                                   ACL_MEM_LOCATION_TYPE_UNREGISTERED, 0);
    ASSERT_EQ(executor->registerMem(host_buf_kept.data(), host_buf_kept.size(),
                                    hixl::MEM_HOST, /*use_buffer_pool=*/true,
                                    /*remote_accessible=*/true, {2, 6}),
              0);
    EXPECT_EQ(scope.state.acl_v2_calls, 2);
    executor->finalize();
    EXPECT_EQ(scope.state.acl_unreg_calls, 2);
}

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
