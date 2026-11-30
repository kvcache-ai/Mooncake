// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>

namespace mooncake::rdma {

// Split `count` slices across `lanes` queues in proportion to each queue's
// free WR slots. A queue that is still draining must not get the same share
// as an idle one: that is what pins a skewed bond leg to the slower queue's
// rate. With equal slots this returns exactly the previous even split.
//
// `rotate` picks where rounding starts so consecutive calls with the same
// slots do not always hand the extra slice to the lowest index.
// Returns the number of slices assigned: never more than `count`, and never
// more than a lane's own slots.
inline size_t qpShare(const int *slots, size_t lanes, size_t count,
                      size_t rotate, int *out) {
    size_t total = 0;
    for (size_t i = 0; i < lanes; ++i) {
        out[i] = 0;
        if (slots[i] > 0) total += static_cast<size_t>(slots[i]);
    }
    if (lanes == 0 || count == 0 || total == 0) return 0;
    if (count >= total) {
        for (size_t i = 0; i < lanes; ++i)
            out[i] = slots[i] > 0 ? slots[i] : 0;
        return total;
    }
    const size_t start = rotate % lanes;
    size_t assigned = 0;
    for (size_t i = 0; i < lanes; ++i) {
        const size_t share =
            count * static_cast<size_t>(slots[i] > 0 ? slots[i] : 0) / total;
        out[i] = static_cast<int>(share);
        assigned += share;
    }
    // Hand the leftovers to the lanes that were cut most by rounding. Each
    // grant lowers that lane's deficit below the others, so one lane cannot
    // collect two extras while another is still short.
    size_t left = count - assigned;
    while (left > 0) {
        size_t best = lanes;
        long long best_deficit = -1;
        for (size_t k = 0; k < lanes; ++k) {
            const size_t i = (start + k) % lanes;
            if (out[i] >= slots[i]) continue;
            const long long deficit =
                static_cast<long long>(count) * slots[i] -
                static_cast<long long>(out[i]) * static_cast<long long>(total);
            if (deficit > best_deficit) {
                best = i;
                best_deficit = deficit;
            }
        }
        if (best == lanes) break;
        ++out[best];
        --left;
    }
    return count - left;
}

}  // namespace mooncake::rdma

