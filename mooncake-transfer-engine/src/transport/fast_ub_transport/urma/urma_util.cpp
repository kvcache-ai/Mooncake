/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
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

#include "urma/urma_util.h"

namespace mooncake::fast_ub_transport {

Status ValidateRemoteSpan(uint64_t base, uint64_t size, uint64_t offset, uint64_t length)
{
    if (base == 0 || size == 0 || size > UINT64_MAX - base || offset > size || length > size - offset) {
        return {K_OUT_OF_RANGE, "URMA transfer range is outside the registered segment"};
    }
    return Status::OK();
}

Status ValidateLocalSge(const LocalSgeInfo &sge)
{
    if (sge.sgeAddr < sge.segAddr) {
        return {K_OUT_OF_RANGE, "Local address precedes the registered segment"};
    }
    return ValidateRemoteSpan(sge.segAddr, sge.segSize, sge.sgeAddr - sge.segAddr, sge.writeSize);
}

uint8_t RemoteChipId(const UrmaRemoteAddrPb &address)
{
    return address.has_chip_id() && address.chip_id() < INVALID_CHIP_ID
               ? static_cast<uint8_t>(address.chip_id()) : INVALID_CHIP_ID;
}

}  // namespace mooncake::fast_ub_transport
