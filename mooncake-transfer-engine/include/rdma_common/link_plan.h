// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

// Queue-pair count for one striped RDMA path.
//
// A striped path (an 802.3ad bond, a multi-rail group, or a single port) has
// two ceilings that matter here: the member port's line rate C_m, and what one
// queue pair can push Q. One queue pair per member cannot fill a port whose
// line rate is above Q, so the count has to follow the rates:
//
//   k >= ceil(C_m / Q)      queue pairs per member
//
// Q is measured, not assumed. Auto-scaling is opt-in: without it the plan
// keeps the operator-configured count, so peers that share that count open
// the same number of pairs. With auto-scaling and without a measurement, the
// count is two pairs per member, capped by the CPUs this process may use, and
// never below one pair per member. Every input is read from the kernel or
// measured at start-up; nothing keys off a device name, a GPU model, or a
// fixed port count.

#include <sched.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace mooncake::rdma {

// Extra queue pairs per member kept for hash skew. With exactly
// ceil(C_m/Q) pairs a single mis-hashed pair knocks a member back to the
// single-pair ceiling, which costs ~45% of the path. Two spare pairs absorb a
// drop of one and still leave the member at line rate.
constexpr uint32_t kSkewSlackQp = 2;
// Pairs one member port needs before its line rate is reachable, without any
// skew margin. A port slower than one pair needs exactly one.
inline uint32_t qpPerMemberCeiling(double member_gbitps,
                                   double qp_cap_gbitps) {
    if (member_gbitps <= 0.0 || qp_cap_gbitps <= 0.0) return 0;
    const double need = std::ceil(member_gbitps / qp_cap_gbitps);
    return static_cast<uint32_t>(std::max(1.0, need));
}

// Pairs per member to plan for: the functional need, plus spare pairs only
// when a single pair really is short of the port. A port that one pair already
// fills has no skew to survive, so it keeps exactly one.
inline uint32_t qpPerMember(double member_gbitps, double qp_cap_gbitps,
                            uint32_t skew_slack) {
    const uint32_t need = qpPerMemberCeiling(member_gbitps, qp_cap_gbitps);
    if (need == 0) return 0;
    return need > 1 ? need + skew_slack : need;
}

// Cores this process may actually run on. sysconf(_SC_NPROCESSORS_ONLN) and
// nproc report the host's CPUs inside a container, which would let the queue
// pair scaler size itself for cores it can never occupy. The affinity mask is
// the kernel's answer for this task, and a cgroup CPU quota can shrink it
// further even when every CPU stays affine.
inline uint32_t usableCores() {
    uint32_t cores = 0;
#if defined(__linux__)
    cpu_set_t allowed;
    CPU_ZERO(&allowed);
    if (sched_getaffinity(0, sizeof(allowed), &allowed) == 0) {
        const int count = CPU_COUNT(&allowed);
        if (count > 0) cores = static_cast<uint32_t>(count);
    }
#endif
    if (!cores) {
        const long online = sysconf(_SC_NPROCESSORS_ONLN);
        cores = online > 0 ? static_cast<uint32_t>(online) : 1;
    }
#if defined(__linux__)
    // cgroup v2: "<quota> <period>" with "max" meaning unbounded.
    if (std::FILE* file = std::fopen("/sys/fs/cgroup/cpu.max", "r")) {
        char quota[32] = {0};
        unsigned long long period = 0;
        const int fields = std::fscanf(file, "%31s %llu", quota, &period);
        std::fclose(file);
        if (fields == 2 && period && std::strcmp(quota, "max") != 0) {
            const unsigned long long limit = std::strtoull(quota, nullptr, 10);
            const uint32_t by_quota =
                static_cast<uint32_t>((limit + period - 1) / period);
            if (by_quota) cores = std::min(cores, by_quota);
        }
    } else if (std::FILE* quota_file =
                   std::fopen("/sys/fs/cgroup/cpu/cpu.cfs_quota_us", "r")) {
        long long quota = -1;
        const int got = std::fscanf(quota_file, "%lld", &quota);
        std::fclose(quota_file);
        long long period = 0;
        if (std::FILE* period_file =
                std::fopen("/sys/fs/cgroup/cpu/cpu.cfs_period_us", "r")) {
            const int got_period = std::fscanf(period_file, "%lld", &period);
            std::fclose(period_file);
            if (got == 1 && got_period == 1 && quota > 0 && period > 0) {
                const uint32_t by_quota = static_cast<uint32_t>(
                    (static_cast<unsigned long long>(quota) + period - 1) / period);
                if (by_quota) cores = std::min(cores, by_quota);
            }
        }
    }
#endif
    return cores ? cores : 1;
}


// Pairs per member assumed before the single-pair ceiling has been measured.
// Two is the functional need of a port faster than one pair, and it is also
// what measured best on a port one pair already fills, so it is the safe
// answer on both shapes. It scales with the member count rather than being a
// fixed total, which is what a striped port needs.
constexpr size_t kUnprobedQpPerMember = 2;

// True only for an explicit auto-scale request that does not also pin the
// count. A classic handshake has no QP-count negotiation, so the default must
// stay the shared configured value. "0" and an empty request are off. Any
// set MC_NUM_QP_PER_EP wins, including an empty value.
inline bool qpAutoScaleRequested(const char *autoscale_env,
                                 const char *explicit_count_env) {
    if (explicit_count_env) return false;
    if (!autoscale_env || autoscale_env[0] == '\0') return false;
    return !(autoscale_env[0] == '0' && autoscale_env[1] == '\0');
}

// Queue pairs one endpoint should open once the caller has decided whether to
// auto-scale. auto_scale is an explicit request, not the default. With it
// false, the configured count is returned unchanged. With it true, a known
// member rate and single-pair ceiling select the pairs that make the member
// reachable, plus a spare pair for hash skew only when one pair is short of
// the port. Without measurements the count is two pairs per member, capped by
// the CPUs this process may use, and still floored at one pair per member.
inline size_t endpointQpCount(size_t configured, bool auto_scale,
                              uint32_t lanes, uint32_t cores,
                              double member_gbitps = 0.0,
                              double qp_cap_gbitps = 0.0) {
    const size_t floor_count = std::max<size_t>(1, lanes);
    if (!auto_scale) return configured ? configured : floor_count;
    size_t want = floor_count * kUnprobedQpPerMember;
    if (member_gbitps > 0.0 && qp_cap_gbitps > 0.0) {
        const uint32_t per =
            qpPerMember(member_gbitps, qp_cap_gbitps, kSkewSlackQp);
        if (per) want = floor_count * per;
    }
    const size_t usable = cores ? static_cast<size_t>(cores) : 1;
    return std::max(floor_count, std::min(usable, want));
}

// Queue pairs a new endpoint opens, and what that costs the endpoint cache.
//
// The device's QP budget is fixed. Opening more pairs per endpoint is paid for
// by caching fewer endpoints, never by running the device out of QPs, so the
// caller's capacity is shrunk in place when the plan grows. `device_qp_total`
// is ibv_device_attr::max_qp; zero means unknown and leaves the capacity alone.
// Returns the pair count actually used.
inline size_t planEndpointQps(size_t configured, bool auto_scale,
                              uint32_t members, uint32_t cores,
                              double member_gbitps, double qp_cap_gbitps,
                              size_t device_qp_total, size_t *store_capacity) {
    const size_t planned = endpointQpCount(configured, auto_scale, members,
                                           cores, member_gbitps, qp_cap_gbitps);
    if (!store_capacity || planned <= configured || device_qp_total == 0)
        return planned;
    if (*store_capacity > device_qp_total / planned) {
        *store_capacity = std::max<size_t>(1, device_qp_total / planned);
    }
    return planned;
}

}  // namespace mooncake::rdma
