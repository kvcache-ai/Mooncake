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

#ifndef MOONCAKE_FAST_UB_TRANSPORT_URMA_INFO_H
#define MOONCAKE_FAST_UB_TRANSPORT_URMA_INFO_H

#include "common/support.h"
#include "urma/urma_util.h"

#include <string>

#include "urma/urma_dlopen_util.h"

#include "urma/urma_util.h"
#include "fast_ub_transport.pb.h"

namespace mooncake::fast_ub_transport {
struct UrmaJfrInfo {
    std::string eid;
    uint32_t uasid{ 0 };
    // Legacy protobuf field name is jfr_ids; after Jetty migration the value is the local jetty_id.
    uint32_t jfrId{ 0 };
    HostPort localAddress;
    std::string uniqueInstanceId;
    std::string clientId;
    // Opaque blob returned by urma_get_rjetty(); non-empty means delegated connection context is available.
    std::string rjettyBuf;

    std::string ToString() const;

    static std::string EidToFmtStr(const urma_eid_t &eid);

    template <class Proto>
    void ToProto(Proto &proto) const
    {
        proto.set_eid(eid);
        proto.set_uasid(uasid);
        proto.add_jfr_ids(jfrId);
        proto.mutable_address()->set_host(localAddress.Host());
        proto.mutable_address()->set_port(localAddress.Port());
        proto.set_urma_instance_id(uniqueInstanceId);
        if (!rjettyBuf.empty()) {
            proto.mutable_rjetty_info()->set_rjetty_blob(rjettyBuf);
        }
    }

    template <class Proto>
    Status FromProto(const Proto &proto)
    {
        CHECK_FAIL_RETURN_STATUS(proto.eid().size() == URMA_EID_SIZE && proto.has_address()
                                     && !proto.address().host().empty() && proto.address().port() >= 0
                                     && proto.address().port() <= 65535 && !proto.urma_instance_id().empty(),
                                 K_INVALID, "Invalid URMA endpoint descriptor");
        eid = proto.eid();
        uasid = proto.uasid();
        if (proto.jfr_ids_size() != 1) {
            return Status(K_RUNTIME_ERROR,
                          FormatString("Expected exactly 1 jetty_id in handshake, got %d", proto.jfr_ids_size()));
        }
        jfrId = proto.jfr_ids(0);
        localAddress = HostPort(proto.address().host(), proto.address().port());
        uniqueInstanceId = proto.urma_instance_id();
        clientId = proto.client_id();
        if (proto.has_rjetty_info()) {
            rjettyBuf = proto.rjetty_info().rjetty_blob();
        }
        return Status::OK();
    }
};

struct UrmaSeg {
    urma_seg_t raw{};
    static void ToProto(const urma_seg_t &seg, UrmaSegPb &proto);
    static Status FromProto(const UrmaSegPb &proto, urma_seg_t &seg);
    static std::string ToString(const urma_seg_t &seg);

    std::string ToString();
    void ToProto(UrmaSegPb &proto) const;
    Status FromProto(const UrmaSegPb &proto);
};
}  // namespace mooncake::fast_ub_transport

#endif
