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

#pragma once

#include "common/support.h"
#include "transport/fast_ub_transport/fast_ub_transport.h"

namespace mooncake::fast_ub_transport {

template <typename T>
using custom_unique_ptr = std::unique_ptr<T, std::function<void(T *)>>;

template <typename T>
custom_unique_ptr<T> MakeCustomUnique(T *pointer, std::function<void(T *)> deleter)
{
    return custom_unique_ptr<T>(pointer, std::move(deleter));
}

Status ValidateLocalSge(const LocalSgeInfo &sge);
Status ValidateRemoteSpan(uint64_t base, uint64_t size, uint64_t offset, uint64_t length);
uint8_t RemoteChipId(const UrmaRemoteAddrPb &address);

}  // namespace mooncake::fast_ub_transport
