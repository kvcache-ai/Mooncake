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

#include "tent/platform/ascend.h"

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
namespace mooncake {
namespace tent {

Status validateAclStreamForWait(aclrtStream stream) {
    aclmdlRICaptureStatus capture{};
    aclmdlRI model = nullptr;
    if (!stream ||
        aclmdlRICaptureGetInfo(stream, &capture, &model) != ACL_ERROR_NONE) {
        return Status::InvalidArgument("Invalid ACL stream" LOC_MARK);
    }
    if (capture != ACL_MODEL_RI_CAPTURE_STATUS_NONE) {
        return Status::NotImplemented(
            "waitBatchOnStream is not supported during ACL stream "
            "capture" LOC_MARK);
    }
    return Status::OK();
}

Status enqueueStreamWaitOnEvents(aclrtStream stream, const aclrtEvent* events,
                                 size_t count) {
    if (count && !events) {
        return Status::InvalidArgument("Null ACL event array" LOC_MARK);
    }
    for (size_t i = 0; i < count; ++i) {
        if (!events[i]) {
            return Status::InternalError("Null ACL completion event" LOC_MARK);
        }
    }
    CHECK_STATUS(validateAclStreamForWait(stream));
    for (size_t i = 0; i < count; ++i) {
        if (aclrtStreamWaitEvent(stream, events[i]) != ACL_ERROR_NONE) {
            return Status::InternalError(
                "aclrtStreamWaitEvent failed" LOC_MARK);
        }
    }
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
#endif
