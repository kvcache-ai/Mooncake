#!/usr/bin/env bash
#
# Copyright 2026 KVCache.AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Either compatibility switch can redirect TransferEngine to TENT. The
# classic runner needs classic segment metadata on both ends of the transfer.
export MC_USE_TENT=1 MC_USE_TEV1=1
export MC_FORCE_TCP=1 MC_TCP_BIND_ADDRESS=127.0.0.1
common=("$1" --backend=classic --metadata_type=p2p --seg_name=127.0.0.1
        --seg_type=DRAM --total_buffer_size=1048576)

coproc TARGET { exec "${common[@]}"; }
pid=$TARGET_PID
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT

# The target announces its dynamically allocated port once it is ready.
while IFS= read -r -t 10 line; do
    if [[ "$line" =~ --target_seg_name=([^[:space:]]+) ]]; then
        "${common[@]}" --target_seg_name="${BASH_REMATCH[1]}" \
            --max_block_size=4096 --duration=1 --warmup_ms=0 --check_consistency
        exit 0
    fi
done <&"${TARGET[0]}"

echo "tebench did not announce a target segment" >&2
exit 1
