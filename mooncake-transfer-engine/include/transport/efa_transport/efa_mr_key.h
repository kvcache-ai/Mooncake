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

#ifndef EFA_MR_KEY_H
#define EFA_MR_KEY_H

#include <utility>

namespace mooncake {

// BufferDesc uses key 0 for "this NIC holds no registration of the buffer",
// but 0 is also a key an EFA device can give. A registration with key 0 is
// therefore replaced: the memory is registered once more while the first
// registration is alive (the device gives two live registrations different
// keys), and the first is closed.
//
// `reg(meta)` registers and fills `meta` (0 on success); `close` releases a
// registration `reg` made. `out` is set only on success. Returns reg's error,
// or `no_key_error` if the second registration has key 0 too.
template <typename Meta, typename Register, typename Close>
int efaRegisterWithNonZeroKey(Register&& reg, Close&& close, Meta& out,
                              int no_key_error) {
    Meta first{};
    int ret = reg(first);
    if (ret != 0) return ret;
    if (first.key != 0) {
        out = first;
        return 0;
    }

    Meta second{};
    ret = reg(second);
    close(first);
    if (ret != 0) return ret;
    if (second.key == 0) {
        close(second);
        return no_key_error;
    }
    out = second;
    return 0;
}

}  // namespace mooncake

#endif  // EFA_MR_KEY_H
