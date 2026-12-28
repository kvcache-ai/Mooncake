/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "urma/urma_dlopen_util.h"

// ============================================================================
// Real URMA path: liburma is linked at compile time via -lurma (no dlopen).
// Each ds_urma_* shim directly forwards to the real URMA symbol.
// ============================================================================

namespace mooncake::fast_ub_transport {
namespace urma_dlopen {

bool Init()
{
    // Symbols are resolved at link time; nothing to load at runtime.
    return true;
}

bool IsAvailable()
{
    return true;
}

void Cleanup()
{
    // No dlopen handles to close; liburma is linked into the binary.
}

}  // namespace urma_dlopen

// Direct-call shims: forward each ds_urma_* to the real URMA symbol.
// The ds_ prefix avoids global symbol conflicts when liburma is linked.

urma_status_t ds_urma_init(const urma_init_attr_t *attr)
{
    return urma_init(const_cast<urma_init_attr_t *>(attr));
}

urma_status_t ds_urma_uninit(void)
{
    return urma_uninit();
}

urma_status_t ds_urma_register_log_func(urma_log_cb_t log_cb)
{
    return urma_register_log_func(log_cb);
}

urma_status_t ds_urma_unregister_log_func(void)
{
    return urma_unregister_log_func();
}

urma_device_t **ds_urma_get_device_list(int *dev_num)
{
    return urma_get_device_list(dev_num);
}

urma_device_t *ds_urma_get_device_by_name(char *name)
{
    return urma_get_device_by_name(name);
}

urma_status_t ds_urma_query_device(urma_device_t *device, urma_device_attr_t *attr)
{
    return urma_query_device(device, attr);
}

urma_eid_info_t *ds_urma_get_eid_list(urma_device_t *device, uint32_t *eid_count)
{
    return urma_get_eid_list(device, eid_count);
}

void ds_urma_free_eid_list(urma_eid_info_t *eid_list)
{
    urma_free_eid_list(eid_list);
}

urma_context_t *ds_urma_create_context(urma_device_t *device, uint32_t eid_index)
{
    return urma_create_context(device, eid_index);
}

urma_status_t ds_urma_delete_context(urma_context_t *context)
{
    return urma_delete_context(context);
}

urma_status_t ds_urma_set_context_opt(urma_context_t *context, urma_opt_name_t opt_name, const void *opt_value,
                                      size_t opt_len)
{
    return urma_set_context_opt(context, opt_name, opt_value, opt_len);
}

urma_status_t ds_urma_user_ctl(urma_context_t *ctx, urma_user_ctl_in_t *in, urma_user_ctl_out_t *out)
{
    return urma_user_ctl(ctx, in, out);
}

urma_jfce_t *ds_urma_create_jfce(urma_context_t *context)
{
    return urma_create_jfce(context);
}

urma_status_t ds_urma_delete_jfce(urma_jfce_t *jfce)
{
    return urma_delete_jfce(jfce);
}

urma_jfc_t *ds_urma_create_jfc(urma_context_t *context, const urma_jfc_cfg_t *config)
{
    return urma_create_jfc(context, const_cast<urma_jfc_cfg_t *>(config));
}

urma_status_t ds_urma_delete_jfc(urma_jfc_t *jfc)
{
    return urma_delete_jfc(jfc);
}

urma_status_t ds_urma_rearm_jfc(urma_jfc_t *jfc, bool enable_events)
{
    return urma_rearm_jfc(jfc, enable_events);
}

urma_jfr_t *ds_urma_create_jfr(urma_context_t *context, const urma_jfr_cfg_t *config)
{
    return urma_create_jfr(context, const_cast<urma_jfr_cfg_t *>(config));
}

urma_status_t ds_urma_delete_jfr(urma_jfr_t *jfr)
{
    return urma_delete_jfr(jfr);
}

urma_jetty_t *ds_urma_create_jetty(urma_context_t *context, urma_jetty_cfg_t *config)
{
    return urma_create_jetty(context, config);
}

urma_status_t ds_urma_delete_jetty(urma_jetty_t *jetty)
{
    return urma_delete_jetty(jetty);
}

urma_status_t ds_urma_modify_jetty(urma_jetty_t *jetty, urma_jetty_attr_t *attr)
{
    return urma_modify_jetty(jetty, attr);
}

urma_target_seg_t *ds_urma_register_seg(urma_context_t *context, const urma_seg_cfg_t *config)
{
    return urma_register_seg(context, const_cast<urma_seg_cfg_t *>(config));
}

int ds_urma_wait_jfc(urma_jfce_t *jfce, int max_events, int timeout_ms, urma_jfc_t **ev_jfc)
{
    return urma_wait_jfc(jfce, max_events, timeout_ms, ev_jfc);
}

int ds_urma_poll_jfc(urma_jfc_t *jfc, int max_cr, urma_cr_t *complete_records)
{
    return urma_poll_jfc(jfc, max_cr, complete_records);
}

#ifdef BONDP_HAS_DATAPATH_QUERY
bondp_port_id_t ds_bondp_get_cr_local_port_id(const urma_cr_t *cr)
{
    return bondp_get_cr_local_port_id(cr);
}
#endif

void ds_urma_ack_jfc(urma_jfc_t **ev_jfc, uint32_t *ack_cnt, int num)
{
    urma_ack_jfc(ev_jfc, ack_cnt, num);
}

urma_target_jetty_t *ds_urma_import_jetty(urma_context_t *context, urma_rjetty_t *remote_jetty,
                                          urma_token_t *token)
{
    return urma_import_jetty(context, remote_jetty, token);
}

urma_status_t ds_urma_unimport_jetty(urma_target_jetty_t *tjetty)
{
    return urma_unimport_jetty(tjetty);
}

urma_status_t ds_urma_get_rjetty(urma_jetty_t *jetty, urma_rjetty_t **rjetty, uint32_t *length)
{
    return urma_get_rjetty(jetty, rjetty, length);
}

void ds_urma_put_rjetty(urma_rjetty_t *rjetty)
{
    urma_put_rjetty(rjetty);
}

urma_status_t ds_urma_post_jetty_send_wr(urma_jetty_t *jetty, urma_jfs_wr_t *wr, urma_jfs_wr_t **bad_wr)
{
    return urma_post_jetty_send_wr(jetty, wr, bad_wr);
}

urma_target_seg_t *ds_urma_import_seg(urma_context_t *context, urma_seg_t *seg, urma_token_t *token, int flags,
                                      urma_import_seg_flag_t import_flag)
{
    return urma_import_seg(context, seg, token, flags, import_flag);
}

urma_status_t ds_urma_get_seg_ctx(urma_target_seg_t *tseg, urma_seg_t **seg, uint32_t *size)
{
    return urma_get_seg_ctx(tseg, seg, size);
}

void ds_urma_put_seg_ctx(urma_seg_t *seg)
{
    urma_put_seg_ctx(seg);
}

urma_status_t ds_urma_unregister_seg(urma_target_seg_t *seg)
{
    return urma_unregister_seg(seg);
}

urma_status_t ds_urma_unimport_seg(urma_target_seg_t *seg)
{
    return urma_unimport_seg(seg);
}

urma_status_t ds_urma_get_async_event(urma_context_t *context, urma_async_event_t *event)
{
    return urma_get_async_event(context, event);
}

void ds_urma_ack_async_event(urma_async_event_t *event)
{
    urma_ack_async_event(event);
}

urma_status_t ds_urma_start_perf(void)
{
    return urma_start_perf();
}

urma_status_t ds_urma_stop_perf(void)
{
    return urma_stop_perf();
}

urma_status_t ds_urma_get_perf_info(char *perf_buf, uint32_t *length)
{
    return urma_get_perf_info(perf_buf, length);
}

}  // namespace mooncake::fast_ub_transport
