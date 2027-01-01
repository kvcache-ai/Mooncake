#include "urma_api.h"
#include "mock_urma_init.h"
#include <fcntl.h>
#include <sys/eventfd.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <vector>

namespace {

struct JfcState {
    std::mutex mutex;
    std::deque<uint64_t> pending_ctx;
};

std::shared_mutex g_rw_mutex;
bool initialized = false;

// Accessed under g_rw_mutex, like the handle maps below.
using mock_urma::InitFailure;
InitFailure failure_stage = InitFailure::None;
int calls_until_failure = 0;
int jfce_delete_calls = 0;

bool shouldFail(InitFailure stage) {
    return failure_stage == stage && calls_until_failure > 0 &&
           --calls_until_failure == 0;
}
std::vector<urma_device_t *> device_list;
std::map<urma_context_t *, int> context_map;
std::map<urma_jfce_t *, int> jfce_map;
std::map<urma_jfc_t *, JfcState *> jfc_state_map;
std::map<urma_jfr_t *, int> jfr_map;
std::map<urma_target_seg_t *, int> seg_map;
std::map<urma_jetty_t *, int> jetty_map;
std::map<urma_target_jetty_t *, int> target_jetty_map;

// Async events: each context gets a non-blocking eventfd. A test can queue
// several events behind a single wake-up, as happens when events arrive
// before the monitor thread returns from epoll_wait.
struct AsyncEventState {
    std::deque<urma_async_event_type_t> events;
};
std::mutex g_async_mutex;
std::map<urma_context_t *, AsyncEventState> async_state_map;
std::atomic<int> g_acked_async_events{0};
std::atomic<int> g_port_state{URMA_PORT_ACTIVE};
std::atomic<int> g_query_device_count{0};

urma_device_attr_t mock_device_attr = {
    .guid = {.raw = {10}},
    .dev_cap = {},
    .port_cnt = 1,
    .port_attr = {{.max_mtu = URMA_MTU_4096,
                   .state = URMA_PORT_ACTIVE,
                   .active_width = URMA_LINK_X1,
                   .active_speed = URMA_SP_100G,
                   .active_mtu = URMA_MTU_4096}},
    .reserved_jetty_id_min = 0,
    .reserved_jetty_id_max = 1024};

urma_eid_info_t mock_eid_info = {
    .eid = {{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B,
             0x0C, 0x0D, 0x0E, 0x0F, 0x10}},
    .eid_index = 0};

}  // namespace

namespace mock_urma {

void failCreation(InitFailure stage, int call) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    failure_stage = stage;
    calls_until_failure = call;
    jfce_delete_calls = 0;
}

bool failureTriggered() {
    std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
    return failure_stage != InitFailure::None && calls_until_failure == 0;
}

int jfceDeleteCalls() {
    std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
    return jfce_delete_calls;
}

bool contextResourcesReleased() {
    std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
    return context_map.empty() && jfce_map.empty() && jfc_state_map.empty() &&
           jfr_map.empty();
}

}  // namespace mock_urma

urma_status_t urma_init(urma_init_attr_t *init_attr) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (initialized) {
        return URMA_EEXIST;
    }
    initialized = true;
    return URMA_SUCCESS;
}

urma_status_t urma_uninit(void) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    initialized = false;
    for (auto device : device_list) {
        delete device;
    }
    device_list.clear();
    context_map.clear();
    jfce_map.clear();
    for (auto &kv : jfc_state_map) {
        delete kv.second;
    }
    jfc_state_map.clear();
    jfr_map.clear();
    seg_map.clear();
    jetty_map.clear();
    target_jetty_map.clear();
    return URMA_SUCCESS;
}

urma_device_t **urma_get_device_list(int *num_devices) {
    {
        std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
        if (!initialized) {
            *num_devices = 0;
            return nullptr;
        }
        if (!device_list.empty()) {
            *num_devices = device_list.size();
            urma_device_t **devices = new urma_device_t *[device_list.size()];
            for (size_t i = 0; i < device_list.size(); ++i) {
                devices[i] = device_list[i];
            }
            return devices;
        }
    }
    {
        std::unique_lock<std::shared_mutex> write_lock(g_rw_mutex);
        if (!initialized) {
            *num_devices = 0;
            return nullptr;
        }
        if (device_list.empty()) {
            urma_device_t *device = new urma_device_t;
            strcpy(device->name, "mock_urma_device");
            strcpy(device->path, "/sys/class/ubcore/mock_device");
            device->type = URMA_TRANSPORT_UB;
            device->ops = nullptr;
            device->sysfs_dev = nullptr;
            device_list.push_back(device);
        }
        *num_devices = device_list.size();
        urma_device_t **devices = new urma_device_t *[device_list.size()];
        for (size_t i = 0; i < device_list.size(); ++i) {
            devices[i] = device_list[i];
        }
        return devices;
    }
}

urma_device_t *urma_get_device_by_name(const char *name) {
    {
        std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
        if (!initialized) {
            return nullptr;
        }
        if (!device_list.empty()) {
            for (auto device : device_list) {
                if (strcmp(device->name, name) == 0) {
                    return device;
                }
            }
            return device_list[0];
        }
    }
    {
        std::unique_lock<std::shared_mutex> write_lock(g_rw_mutex);
        if (!initialized) {
            return nullptr;
        }
        if (device_list.empty()) {
            auto *device = new urma_device_t;
            strcpy(device->name, "mock_urma_device");
            strcpy(device->path, "/sys/class/ubcore/mock_device");
            device->type = URMA_TRANSPORT_UB;
            device->ops = nullptr;
            device->sysfs_dev = nullptr;
            device_list.push_back(device);
        }
        for (auto device : device_list) {
            if (strcmp(device->name, name) == 0) {
                return device;
            }
        }
        return device_list.empty() ? nullptr : device_list[0];
    }
}

void urma_free_device_list(urma_device_t **device_list) {
    if (device_list) {
        delete[] device_list;
    }
}

urma_status_t urma_query_device(urma_device_t *device,
                                urma_device_attr_t *attr) {
    if (!device || !attr) {
        return URMA_EINVAL;
    }
    mock_device_attr.dev_cap.max_jfc = 1024;
    mock_device_attr.dev_cap.max_jetty = 1024;
    memcpy(attr, &mock_device_attr, sizeof(urma_device_attr_t));
    attr->port_attr[0].state =
        static_cast<urma_port_state_t>(g_port_state.load());
    g_query_device_count.fetch_add(1);
    return URMA_SUCCESS;
}

urma_eid_info_t *urma_get_eid_list(urma_device_t *device, uint32_t *eid_cnt) {
    if (!device || !eid_cnt) {
        return nullptr;
    }
    *eid_cnt = 1;
    auto *eid_list = new urma_eid_info_t[1];
    memcpy(eid_list, &mock_eid_info, sizeof(urma_eid_info_t));
    return eid_list;
}

void urma_free_eid_list(urma_eid_info_t *eid_list) {
    if (eid_list) {
        delete[] eid_list;
    }
}

urma_context_t *urma_create_context(urma_device_t *device, uint32_t eid_index) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!device) {
        return nullptr;
    }
    // A private fd for mock async-event injection. Using fd 0 made epoll
    // registration fail whenever stdin was a file or /dev/null.
    // /dev/null accepts fcntl but cannot be registered with epoll.
    int async_fd = shouldFail(InitFailure::EpollRegistration)
                       ? open("/dev/null", O_RDONLY | O_CLOEXEC)
                       : eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (async_fd < 0) return nullptr;
    urma_context_t *ctx = new urma_context_t;
    ctx->async_fd = async_fd;
    ctx->dev = device;
    context_map[ctx] = 1;
    std::lock_guard<std::mutex> async_lock(g_async_mutex);
    async_state_map.try_emplace(ctx);
    return ctx;
}

urma_status_t urma_delete_context(urma_context_t *ctx) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || context_map.find(ctx) == context_map.end()) {
        return URMA_EINVAL;
    }
    context_map.erase(ctx);
    {
        std::lock_guard<std::mutex> async_lock(g_async_mutex);
        async_state_map.erase(ctx);
    }
    close(ctx->async_fd);
    delete ctx;
    return URMA_SUCCESS;
}

urma_jfce_t *urma_create_jfce(urma_context_t *ctx) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    if (shouldFail(InitFailure::Jfce)) return nullptr;
    urma_jfce_t *jfce = reinterpret_cast<urma_jfce_t *>(new int(1));
    jfce_map[jfce] = 1;
    return jfce;
}

urma_status_t urma_delete_jfce(urma_jfce_t *jfce) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    ++jfce_delete_calls;
    if (!jfce || jfce_map.find(jfce) == jfce_map.end()) {
        return URMA_EINVAL;
    }
    jfce_map.erase(jfce);
    delete reinterpret_cast<int *>(jfce);
    return URMA_SUCCESS;
}

urma_jfc_t *urma_create_jfc(urma_context_t *ctx, urma_jfc_cfg_t *cfg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !cfg || context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    if (shouldFail(InitFailure::Jfc)) return nullptr;
    urma_jfc_t *jfc = new urma_jfc_t;
    memset(&jfc->jfc_id.eid, 0, sizeof(urma_eid_t));
    jfc->jfc_id.eid.raw[0] = 1;
    jfc->jfc_id.uasid = 0;
    jfc->jfc_id.id = 1;
    jfc->handle = cfg->user_ctx;
    jfc->comp_events_acked = 0;
    jfc->async_events_acked = 0;
    jfc->jfc_cfg = *cfg;
    jfc_state_map[jfc] = new JfcState();
    return jfc;
}

urma_status_t urma_delete_jfc(urma_jfc_t *jfc) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jfc || jfc_state_map.find(jfc) == jfc_state_map.end()) {
        return URMA_EINVAL;
    }
    delete jfc_state_map[jfc];
    jfc_state_map.erase(jfc);
    delete jfc;
    return URMA_SUCCESS;
}

urma_jfr_t *urma_create_jfr(urma_context_t *ctx, urma_jfr_cfg_t *cfg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !cfg || context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    if (shouldFail(InitFailure::Jfr)) return nullptr;
    urma_jfr_t *jfr = reinterpret_cast<urma_jfr_t *>(new int(1));
    jfr_map[jfr] = 1;
    return jfr;
}

urma_status_t urma_delete_jfr(urma_jfr_t *jfr) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jfr || jfr_map.find(jfr) == jfr_map.end()) {
        return URMA_EINVAL;
    }
    jfr_map.erase(jfr);
    delete reinterpret_cast<int *>(jfr);
    return URMA_SUCCESS;
}

urma_target_seg_t *urma_register_seg(urma_context_t *ctx, urma_seg_cfg_t *cfg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !cfg || context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    urma_target_seg_t *seg = new urma_target_seg_t;
    memset(&seg->seg.ubva.eid, 0, sizeof(urma_eid_t));
    seg->seg.ubva.eid.raw[0] = 1;
    seg->seg.ubva.uasid = 0;
    seg->seg.ubva.va = cfg->va;
    seg->seg.len = cfg->len;
    seg->seg.token_id = cfg->token_value.token;
    seg_map[seg] = 1;
    return seg;
}

urma_status_t urma_unregister_seg(urma_target_seg_t *seg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!seg || seg_map.find(seg) == seg_map.end()) {
        return URMA_EINVAL;
    }
    seg_map.erase(seg);
    delete seg;
    return URMA_SUCCESS;
}

urma_target_seg_t *urma_import_seg(urma_context_t *ctx, urma_seg_t *seg,
                                   urma_token_t *token_value, uint64_t addr,
                                   urma_import_seg_flag_t flag) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !seg || !token_value ||
        context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    urma_target_seg_t *tseg = new urma_target_seg_t;
    tseg->seg = *seg;
    *token_value = {.token = seg->token_id};
    seg_map[tseg] = 1;
    return tseg;
}

urma_status_t urma_unimport_seg(urma_target_seg_t *tseg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!tseg || seg_map.find(tseg) == seg_map.end()) {
        return URMA_EINVAL;
    }
    seg_map.erase(tseg);
    delete tseg;
    return URMA_SUCCESS;
}

urma_status_t urma_get_async_event(urma_context_t *ctx,
                                   urma_async_event_t *event) {
    if (!ctx || !event) {
        return URMA_EINVAL;
    }
    std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
    if (context_map.find(ctx) == context_map.end()) {
        return URMA_EINVAL;
    }
    std::lock_guard<std::mutex> async_lock(g_async_mutex);
    auto &state = async_state_map[ctx];
    if (state.events.empty()) {
        return URMA_EAGAIN;
    }
    memset(event, 0, sizeof(*event));
    event->urma_ctx = ctx;
    event->event_type = state.events.front();
    state.events.pop_front();
    // A single eventfd read consumes all coalesced wake-ups.
    eventfd_t value;
    (void)!eventfd_read(ctx->async_fd, &value);
    return URMA_SUCCESS;
}

void urma_ack_async_event(urma_async_event_t *event) {
    if (event) g_acked_async_events.fetch_add(1);
}

// Test hooks, declared in tests that run against the mock.
extern "C" void mock_urma_inject_async_events(const int *types, int count,
                                              int wakeups) {
    std::lock_guard<std::mutex> async_lock(g_async_mutex);
    for (auto &entry : async_state_map) {
        for (int i = 0; i < count; ++i) {
            entry.second.events.push_back(
                static_cast<urma_async_event_type_t>(types[i]));
        }
        for (int i = 0; i < wakeups; ++i) {
            (void)!eventfd_write(entry.first->async_fd, 1);
        }
    }
}

extern "C" int mock_urma_acked_async_events() {
    return g_acked_async_events.load();
}

extern "C" void mock_urma_set_port_state(int state) {
    g_port_state.store(state);
}

extern "C" int mock_urma_query_device_count() {
    return g_query_device_count.load();
}

urma_jetty_t *urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *cfg) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !cfg || context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    urma_jetty_t *jetty = new urma_jetty_t;
    memset(&jetty->jetty_id.eid, 0, sizeof(urma_eid_t));
    jetty->jetty_id.eid.raw[0] = 1;
    jetty->jetty_id.uasid = 0;
    jetty->jetty_id.id = 1;
    jetty->jetty_cfg = *cfg;
    jetty->remote_jetty = nullptr;
    jetty_map[jetty] = 1;
    return jetty;
}

urma_status_t urma_delete_jetty(urma_jetty_t *jetty) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jetty || jetty_map.find(jetty) == jetty_map.end()) {
        return URMA_EINVAL;
    }
    jetty_map.erase(jetty);
    delete jetty;
    return URMA_SUCCESS;
}

urma_status_t urma_unbind_jetty(urma_jetty_t *jetty) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jetty || jetty_map.find(jetty) == jetty_map.end()) {
        return URMA_EINVAL;
    }
    jetty->remote_jetty = nullptr;
    return URMA_SUCCESS;
}

urma_target_jetty_t *urma_import_jetty(urma_context_t *ctx,
                                       urma_rjetty_t *rjetty,
                                       urma_token_t *token_value) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!ctx || !rjetty || !token_value ||
        context_map.find(ctx) == context_map.end()) {
        return nullptr;
    }
    urma_target_jetty_t *tjetty =
        reinterpret_cast<urma_target_jetty_t *>(new int(1));
    target_jetty_map[tjetty] = 1;
    *token_value = {.token = 1};
    return tjetty;
}

urma_status_t urma_unimport_jetty(urma_target_jetty_t *tjetty) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!tjetty || target_jetty_map.find(tjetty) == target_jetty_map.end()) {
        return URMA_EINVAL;
    }
    target_jetty_map.erase(tjetty);
    delete reinterpret_cast<int *>(tjetty);
    return URMA_SUCCESS;
}

urma_status_t urma_bind_jetty(urma_jetty_t *jetty,
                              urma_target_jetty_t *tjetty) {
    std::unique_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jetty || !tjetty || jetty_map.find(jetty) == jetty_map.end() ||
        target_jetty_map.find(tjetty) == target_jetty_map.end()) {
        return URMA_EINVAL;
    }
    jetty->remote_jetty = tjetty;
    return URMA_SUCCESS;
}

urma_status_t urma_modify_jetty(urma_jetty_t *jetty, urma_jetty_attr_t *attr) {
    std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
    if (!jetty || !attr || jetty_map.find(jetty) == jetty_map.end()) {
        return URMA_EINVAL;
    }
    return URMA_SUCCESS;
}

urma_status_t urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr,
                                      urma_jfs_wr_t **bad_wr) {
    {
        std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
        if (!jetty || !wr || jetty_map.find(jetty) == jetty_map.end()) {
            if (bad_wr) {
                *bad_wr = wr;
            }
            return URMA_EINVAL;
        }
    }

    urma_jfc_t *jfc = jetty->jetty_cfg.jfs_cfg.jfc;
    JfcState *state = nullptr;
    {
        std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
        auto it = jfc_state_map.find(jfc);
        if (it == jfc_state_map.end()) {
            if (bad_wr) {
                *bad_wr = wr;
            }
            return URMA_EINVAL;
        }
        state = it->second;
    }

    {
        std::lock_guard<std::mutex> jfc_lock(state->mutex);
        urma_jfs_wr_t *current_wr = wr;
        while (current_wr) {
            state->pending_ctx.push_back(current_wr->user_ctx);
            current_wr = current_wr->next;
        }
    }

    if (bad_wr) {
        *bad_wr = nullptr;
    }
    return URMA_SUCCESS;
}

int urma_poll_jfc(urma_jfc_t *jfc, int num_entries, urma_cr_t *cr_list) {
    JfcState *state = nullptr;
    {
        std::shared_lock<std::shared_mutex> lock(g_rw_mutex);
        auto it = jfc_state_map.find(jfc);
        if (it == jfc_state_map.end()) {
            return -1;
        }
        state = it->second;
    }

    int num_completed = 0;
    {
        std::lock_guard<std::mutex> jfc_lock(state->mutex);
        int available = static_cast<int>(state->pending_ctx.size());
        num_completed = std::min(num_entries, available);
        for (int i = 0; i < num_completed; ++i) {
            cr_list[i].status = URMA_CR_SUCCESS;
            cr_list[i].user_ctx = state->pending_ctx[i];
        }
        state->pending_ctx.erase(state->pending_ctx.begin(),
                                 state->pending_ctx.begin() + num_completed);
    }
    return num_completed;
}
