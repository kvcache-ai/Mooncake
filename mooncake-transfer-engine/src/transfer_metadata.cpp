// Copyright 2024 KVCache.AI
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

#include "transfer_metadata.h"

#include "timer_scheduler.h"

#include <json/value.h>

#include <cassert>
#include <set>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <unordered_map>
#include <utility>

#include "common.h"
#include "common/bounded_batch.h"
#include "config.h"
#include "error.h"
#include "transfer_metadata_plugin.h"

namespace mooncake {

struct TransferMetadata::MetadataRefreshPoller {
    TimerScheduler scheduler{1};
    TimerScheduler::TimerPtr timer;
};
// Process-lifetime intern pool for RDMA NIC paths. Entries are never erased
// so Slice can hold a non-owning pointer without tracking SegmentDesc.
// Keys include the NIC-path server name (host:port, often an ephemeral RPC
// port), so cardinality is historical peer endpoints × NICs, not hosts × NICs.
// Function-local *new storage: lazy, thread-safe init, and no destructor
// that would UAF slices during static teardown.
static std::mutex &NicPathInternMu() {
    static std::mutex &mu = *new std::mutex();
    return mu;
}

static std::unordered_map<std::string, std::unique_ptr<std::string>> &
NicPathInternPool() {
    static auto &pool =
        *new std::unordered_map<std::string, std::unique_ptr<std::string>>();
    return pool;
}

static const std::string &InternNicPath(const std::string &path) {
    auto &pool = NicPathInternPool();
    std::lock_guard<std::mutex> lock(NicPathInternMu());
    auto it = pool.find(path);
    if (it != pool.end()) return *it->second;
    auto owned = std::make_unique<std::string>(path);
    const std::string *ptr = owned.get();
    pool.emplace(path, std::move(owned));
    LOG_EVERY_N(INFO, 128) << "NIC path intern pool size=" << pool.size();
    return *ptr;
}

static uint64_t currentWallTimeInMicroseconds() {
    const int64_t now_ns = getCurrentTimeInNano();
    if (now_ns <= 0) return 1;
    return static_cast<uint64_t>(now_ns / 1000);
}

static uint64_t nextWallTimeMetadataVersion(uint64_t local_version,
                                            uint64_t published_version) {
    uint64_t version = currentWallTimeInMicroseconds();
    if (published_version >= version) version = published_version + 1;
    if (local_version >= version) version = local_version + 1;
    if (version == 0) version = 1;
    return version;
}

static bool sameRpcMetaDesc(const TransferMetadata::RpcMetaDesc &lhs,
                            const TransferMetadata::RpcMetaDesc &rhs) {
    if (lhs.ip_or_host_name != rhs.ip_or_host_name ||
        lhs.rpc_port != rhs.rpc_port) {
        return false;
    }
#ifdef USE_BAREX
    if (lhs.barex_port != rhs.barex_port) return false;
#endif
    return true;
}

static bool shouldInstallFetchedRpcMetaDesc(
    const std::string &server_name,
    const std::optional<TransferMetadata::RpcMetaDesc> &old_desc,
    const TransferMetadata::RpcMetaDesc &new_desc) {
    if (!old_desc) return true;

    const uint64_t old_version = old_desc->metadata_version;
    const uint64_t new_version = new_desc.metadata_version;
    if (old_version == 0 || new_version == 0) return true;

    if (new_version < old_version) {
        LOG(WARNING) << "Rejecting stale RPC metadata, server_name="
                     << server_name << ", cached_version=" << old_version
                     << " (" << formatEpochMicroseconds(old_version) << ")"
                     << ", fetched_version=" << new_version << " ("
                     << formatEpochMicroseconds(new_version) << ")";
        return false;
    }

    if (new_version == old_version && !sameRpcMetaDesc(*old_desc, new_desc)) {
        LOG(ERROR) << "Rejecting conflicting RPC metadata with unchanged "
                      "version, server_name="
                   << server_name << ", metadata_version=" << new_version
                   << " (" << formatEpochMicroseconds(new_version) << ")"
                   << ". This may indicate concurrent publishers or a missing "
                      "metadata_version bump.";
        return false;
    }

    return true;
}

static bool shouldInstallFetchedSegmentDesc(
    const std::string &segment_name, TransferMetadata::SegmentID segment_id,
    const std::shared_ptr<TransferMetadata::SegmentDesc> &old_desc,
    const std::shared_ptr<TransferMetadata::SegmentDesc> &new_desc) {
    if (!old_desc || !new_desc) return true;

    const uint64_t old_version = old_desc->metadata_version;
    const uint64_t new_version = new_desc->metadata_version;
    if (old_version == 0 || new_version == 0) return true;

    if (new_version < old_version) {
        LOG(WARNING) << "Rejecting stale segment metadata, name="
                     << segment_name << ", segment_id=" << segment_id
                     << ", cached_version=" << old_version << " ("
                     << formatEpochMicroseconds(old_version) << ")"
                     << ", fetched_version=" << new_version << " ("
                     << formatEpochMicroseconds(new_version) << ")";
        return false;
    }

    if (new_version == old_version && *old_desc != *new_desc) {
        LOG(ERROR) << "Rejecting conflicting segment metadata with unchanged "
                      "version, name="
                   << segment_name << ", segment_id=" << segment_id
                   << ", metadata_version=" << new_version << " ("
                   << formatEpochMicroseconds(new_version) << ")"
                   << ". This may indicate concurrent publishers or a missing "
                      "metadata_version bump.";
        return false;
    }

    return true;
}

#ifdef ENABLE_MULTI_PROTOCOL
// Split comma-separated protocol string into vector
static std::vector<std::string> splitProtocols(const std::string &protocols) {
    std::vector<std::string> result;
    std::stringstream ss(protocols);
    std::string item;
    while (std::getline(ss, item, ',')) {
        if (!item.empty()) result.push_back(item);
    }
    return result;
}
#endif

static bool includesRdma(const std::string &protocol) {
#ifdef ENABLE_MULTI_PROTOCOL
    if (protocol.find(',') != std::string::npos) {
        const auto protocols = splitProtocols(protocol);
        return std::find(protocols.begin(), protocols.end(), "rdma") !=
               protocols.end();
    }
#endif
    return protocol == "rdma";
}

static inline std::string extractProtocolFromConnString(
    const std::string &conn_string) {
    std::size_t pos = conn_string.find("://");
    if (pos != std::string::npos) {
        return conn_string.substr(0, pos);
    }
    return "etcd";
}

// A cached REMOTE segment whose backend fetch keeps failing this many
// consecutive sync cycles is treated as gone (peer unmounted / master expiry
// cleanup removed its key) and invalidated from the local cache. The plugin
// get() collapses "not found" and "transient error" into a single false, so a
// single blip must not trigger a purge -- only a streak that persists across
// cycles does.
static constexpr int kStaleSegmentFailureThreshold = 2;

struct TransferNotifyUtil {
    static Json::Value encode(const TransferMetadata::NotifyDesc &desc) {
        Json::Value root;
        root["name"] = desc.name;
        root["notify_msg"] = desc.notify_msg;
        return root;
    }

    static int decode(Json::Value root, TransferMetadata::NotifyDesc &desc) {
        desc.name = root["name"].asString();
        desc.notify_msg = root["notify_msg"].asString();
        return 0;
    }
};

struct TransferHandshakeUtil {
    static Json::Value encode(const TransferMetadata::HandShakeDesc &desc) {
        Json::Value root;
        root["payload"] = desc.payload;
        root["local_nic_path"] = desc.local_nic_path;
        root["local_lid"] = desc.local_lid;
        root["local_gid"] = desc.local_gid;
        root["peer_nic_path"] = desc.peer_nic_path;
#ifdef USE_BAREX
        root["barex_port"] = desc.barex_port;
#endif
        Json::Value qpNums(Json::arrayValue);
        for (const auto &qp : desc.qp_num) qpNums.append(qp);
        root["qp_num"] = qpNums;
        root["qp_generation"] = Json::UInt64(desc.qp_generation);
        if (desc.ready_ack_supported || desc.ready_ack)
            root["ready_ack"] = desc.ready_ack;
        if (!desc.auto_gid_reprobe_from.empty())
            root["auto_gid_reprobe_from"] = desc.auto_gid_reprobe_from;
        if (desc.notify_qp_num != 0 || desc.ctrl_channel) {
            root["notify_qp_num"] = Json::UInt(desc.notify_qp_num);
            root["notify_rq_depth"] = Json::UInt(desc.notify_rq_depth);
            root["ctrl_channel"] = desc.ctrl_channel;
        }
        root["reply_msg"] = desc.reply_msg;
#ifdef USE_EFA
        root["efa_addr"] = desc.efa_addr;  // EFA endpoint address
#endif
#ifdef USE_CXI
        root["cxi_addr"] = desc.cxi_addr;
#endif

#ifdef USE_UB
        Json::Value jettyNums(Json::arrayValue);
        for (const auto &jetty : desc.jetty_num) jettyNums.append(jetty);
        root["jetty_num"] = jettyNums;
        LOG(INFO) << "Encode: local_nic_path is " << desc.local_nic_path
                  << " peer_nic_path is " << desc.peer_nic_path
                  << " jetty_num size is " << desc.jetty_num.size();
#endif
        return root;
    }

    static int decode(Json::Value root, TransferMetadata::HandShakeDesc &desc) {
        desc.payload = root["payload"].asString();
        desc.local_nic_path = root["local_nic_path"].asString();
        if (root.isMember("local_lid") && root["local_lid"].isUInt()) {
            desc.local_lid = root["local_lid"].asUInt();
        } else {
            desc.local_lid = 0;
        }
        if (root.isMember("local_gid") && root["local_gid"].isString()) {
            desc.local_gid = root["local_gid"].asString();
        } else {
            desc.local_gid.clear();
        }
        desc.peer_nic_path = root["peer_nic_path"].asString();
#ifdef USE_BAREX
        desc.barex_port = root["barex_port"].asInt();
#endif
        for (const auto &qp : root["qp_num"])
            desc.qp_num.push_back(qp.asUInt());
        desc.qp_generation = root["qp_generation"].isUInt64()
                                 ? root["qp_generation"].asUInt64()
                                 : 0;
        desc.ready_ack_supported = root.isMember("ready_ack");
        if (desc.ready_ack_supported && root["ready_ack"].isBool()) {
            desc.ready_ack = root["ready_ack"].asBool();
        } else {
            desc.ready_ack = false;
        }
        if (root.isMember("auto_gid_reprobe_from") &&
            root["auto_gid_reprobe_from"].isString()) {
            desc.auto_gid_reprobe_from =
                root["auto_gid_reprobe_from"].asString();
        } else {
            desc.auto_gid_reprobe_from.clear();
        }
        desc.notify_qp_num = 0;
        desc.notify_rq_depth = 0;
        desc.ctrl_channel = false;
        if (root.isMember("notify_qp_num") && root["notify_qp_num"].isUInt()) {
            desc.notify_qp_num = root["notify_qp_num"].asUInt();
        }
        if (root.isMember("notify_rq_depth") &&
            root["notify_rq_depth"].isUInt()) {
            unsigned int depth = root["notify_rq_depth"].asUInt();
            if (depth > 0xFFFFu) return ERR_INVALID_ARGUMENT;
            desc.notify_rq_depth = static_cast<uint16_t>(depth);
        }
        if (root.isMember("ctrl_channel") && root["ctrl_channel"].isBool()) {
            desc.ctrl_channel = root["ctrl_channel"].asBool();
        }
        desc.reply_msg = root["reply_msg"].asString();
#ifdef USE_EFA
        desc.efa_addr = root["efa_addr"].asString();  // EFA endpoint address
#endif

#ifdef USE_CXI
        desc.cxi_addr = root["cxi_addr"].asString();
#endif

#ifdef USE_UB
        for (const auto &jetty : root["jetty_num"]) {
            desc.jetty_num.push_back(jetty.asUInt());
        }
        LOG(INFO) << "Decode: remote_nic_path is " << desc.local_nic_path
                  << " peer_nic_path is " << desc.peer_nic_path
                  << " jetty_num size is " << desc.jetty_num.size();
#endif
        return 0;
    }
};

TransferMetadata::TransferMetadata(const std::string &conn_string) {
    next_segment_id_.store(1);

    std::string protocol = extractProtocolFromConnString(conn_string);
    std::string custom_key;

    const char *custom_prefix = std::getenv("MC_METADATA_CLUSTER_ID");
    if (custom_prefix != nullptr && strlen(custom_prefix) > 0) {
        custom_key = custom_prefix;

        if (!custom_key.empty() && custom_key.back() != '/') {
            custom_key += '/';
        }
        LOG(INFO) << "Using metadata cluster ID: mooncake/" << custom_key;
    }

    common_key_prefix_ = "mooncake/" + custom_key;
    rpc_meta_prefix_ = common_key_prefix_ + "rpc_meta/";

    handshake_plugin_ = HandShakePlugin::Create(conn_string);
    if (!handshake_plugin_) {
        LOG(ERROR)
            << "Unable to create metadata handshake plugin with conn string: "
            << conn_string;
    }
    if (conn_string == P2PHANDSHAKE) {
        p2p_handshake_mode_ = true;
        startMetadataRefreshPollingIfNeeded();
        return;
    }
    storage_plugin_ = MetadataStoragePlugin::Create(conn_string);
    if (!storage_plugin_) {
        LOG(ERROR)
            << "Unable to create metadata storage plugin with conn string "
            << conn_string;
    }
    startMetadataRefreshPollingIfNeeded();
}

TransferMetadata::TransferMetadata(
    std::shared_ptr<MetadataStoragePlugin> storage_plugin) {
    // Test-only seam (see header). Mirrors the conn-string ctor's key-prefix
    // setup so getFullMetadataKey() yields "mooncake/ram/<name>" keys, but
    // skips the plugin factory (no etcd/redis/http needed) and the P2P
    // handshake daemon. The background refresh poller stays disabled when the
    // caller configures a zero refresh interval.
    next_segment_id_.store(1);
    common_key_prefix_ = "mooncake/";
    rpc_meta_prefix_ = common_key_prefix_ + "rpc_meta/";
    storage_plugin_ = std::move(storage_plugin);
    startMetadataRefreshPollingIfNeeded();
}

TransferMetadata::~TransferMetadata() {
    stopMetadataRefreshPollingThread();
    stopInvalidationRetryTimer();
    closeTmpFd();
    handshake_plugin_.reset();
    if (local_rpc_meta_.sockfd >= 0) close(local_rpc_meta_.sockfd);
    storage_plugin_.reset();
}

void TransferMetadata::startMetadataRefreshPollingIfNeeded() {
    const auto &config = globalConfig();
    if (!config.metacache || config.te_metadata_refresh_interval_seconds == 0) {
        return;
    }
    if (!p2p_handshake_mode_ && !storage_plugin_) {
        return;
    }

    const auto refresh_interval_seconds =
        config.te_metadata_refresh_interval_seconds;
    const auto interval =
        TimerScheduler::ClampSeconds(refresh_interval_seconds);
    if (!metadata_refresh_poller_) {
        metadata_refresh_poller_ = std::make_unique<MetadataRefreshPoller>();
    } else {
        metadata_refresh_poller_->scheduler.Stop();
    }
    metadata_refresh_poller_->timer =
        metadata_refresh_poller_->scheduler.CreateTimer(
            [this, interval](TimerScheduler::Timer &self) {
                try {
                    int ret = syncSegmentCache("");
                    if (ret) {
                        LOG(WARNING)
                            << "TE metadata refresh polling failed, ret="
                            << ret;
                    }
                } catch (const std::exception &e) {
                    LOG(ERROR) << "Exception in TE metadata refresh polling: "
                               << e.what();
                } catch (...) {
                    LOG(ERROR)
                        << "Unknown exception in TE metadata refresh polling";
                }
                self.Enable(interval);
            });
    metadata_refresh_poller_->timer->Enable(interval);
    metadata_refresh_poller_->scheduler.Start();
    LOG(INFO) << "TE metadata refresh polling enabled, interval_seconds="
              << refresh_interval_seconds;
}

void TransferMetadata::stopMetadataRefreshPollingThread() {
    if (metadata_refresh_poller_) {
        metadata_refresh_poller_->scheduler.Stop();
        metadata_refresh_poller_->timer.reset();
    }
}

void TransferMetadata::scheduleInvalidationRetry(
    std::chrono::steady_clock::time_point deadline) {
    std::lock_guard<std::mutex> lock(invalidation_retry_mutex_);
    if (invalidation_retry_stopping_) return;
    if (!invalidation_retry_poller_) {
        invalidation_retry_poller_ = std::make_unique<MetadataRefreshPoller>();
        invalidation_retry_poller_->timer =
            invalidation_retry_poller_->scheduler.CreateTimer(
                [this](TimerScheduler::Timer &) {
                    try {
                        notifySubscribers(true);
                    } catch (const std::exception &e) {
                        LOG(ERROR)
                            << "Exception in P2P invalidation retry timer: "
                            << e.what();
                    } catch (...) {
                        LOG(ERROR) << "Unknown exception in P2P invalidation "
                                      "retry timer";
                    }
                });
        invalidation_retry_poller_->scheduler.Start();
    }
    invalidation_retry_poller_->timer->EnableAt(deadline);
}

void TransferMetadata::stopInvalidationRetryTimer() {
    std::unique_ptr<MetadataRefreshPoller> poller;
    {
        std::lock_guard<std::mutex> lock(invalidation_retry_mutex_);
        invalidation_retry_stopping_ = true;
        poller = std::move(invalidation_retry_poller_);
    }
    if (poller) {
        poller->scheduler.Stop();
        poller->timer.reset();
    }
}

std::string TransferMetadata::getFullMetadataKey(
    const std::string &segment_name) const {
    if (segment_name.empty()) {
        LOG(WARNING) << "Empty segment_name provided to getFullMetadataKey";
        return common_key_prefix_ + "ram/";
    }

    auto pos = segment_name.find("/");
    if (pos == segment_name.npos) {
        // Simple segment name without path
        return common_key_prefix_ + "ram/" + segment_name;
    } else {
        // Segment name already contains path
        return common_key_prefix_ + segment_name;
    }
}

int TransferMetadata::receivePeerNotify(const Json::Value &peer_json,
                                        Json::Value &local_json) {
    RWSpinlock::WriteGuard guard(notify_lock_);
    TransferMetadata::NotifyDesc peer_notify, local_reply;
    TransferNotifyUtil::decode(peer_json, peer_notify);
    const size_t max_entries = getHandshakeMaxNotifyEntries();
    if (notifys.size() >= max_entries) {
        // The daemon accepts notify frames from any peer, so an unbounded
        // vector lets a flood grow RSS without limit (#4445). Evict the
        // oldest undrained entry: a flood degrades pending notifications
        // instead of the process.
        notifys.erase(notifys.begin());
        LOG_EVERY_N(WARNING, 1000)
            << "pending notify queue is full (" << max_entries
            << " entries); evicting the oldest entry";
    }
    notifys.push_back(peer_notify);
    // reply
    local_reply.name = "";
    local_reply.notify_msg = "success";
    local_json = TransferNotifyUtil::encode(local_reply);
    return 0;
}

int TransferMetadata::receivePeerProbe(const Json::Value &peer_json,
                                       Json::Value &local_json) {
    (void)peer_json;
    local_json = Json::Value(Json::objectValue);
    local_json["status"] = "success";
    return 0;
}

int TransferMetadata::getNotifies(std::vector<NotifyDesc> &notifies) {
    RWSpinlock::WriteGuard guard(notify_lock_);
    if (notifys.size() > 0) {
        std::move(notifys.begin(), notifys.end(), std::back_inserter(notifies));
        notifys.clear();
    }
    return 0;
}

void TransferMetadata::pushNotify(const NotifyDesc &notify) {
    RWSpinlock::WriteGuard guard(notify_lock_);
    notifys.push_back(notify);
}

#ifdef ENABLE_MULTI_PROTOCOL
static int encodeMultiProtocolSegmentDesc(
    const std::vector<std::string> &protocols,
    const TransferMetadata::SegmentDesc &desc, Json::Value &segmentJSON) {
    // Multi-protocol encoding for CXL+TCP or CXL+RDMA combination
    segmentJSON["name"] = desc.name;
    segmentJSON["metadata_version"] =
        static_cast<Json::UInt64>(desc.metadata_version);
    if (!desc.rdma_server_name.empty()) {
        segmentJSON["rdma_server_name"] = desc.rdma_server_name;
    }
    Json::Value protocolJSON(Json::arrayValue);
    for (const auto &proto : protocols) {
        if (proto == "rdma") {
            Json::Value devicesJSON(Json::arrayValue);
            for (const auto &device : desc.devices) {
                Json::Value deviceJSON;
                deviceJSON["name"] = device.name;
                deviceJSON["lid"] = device.lid;
                deviceJSON["gid"] = device.gid;
                if (device.dct_num != 0) {
                    deviceJSON["dct_num"] = device.dct_num;
                    deviceJSON["dc_key"] =
                        static_cast<Json::UInt64>(device.dc_key);
                }
                devicesJSON.append(deviceJSON);
            }
            segmentJSON["devices"] = devicesJSON;
            segmentJSON["priority_matrix"] = desc.topology.toJson();
        } else if (proto == "cxl") {
            segmentJSON["cxl_name"] = desc.cxl_name;
            segmentJSON["cxl_base_addr"] =
                static_cast<Json::UInt64>(desc.cxl_base_addr);
        }
        protocolJSON.append(proto);
    }

    Json::Value buffersJSON(Json::arrayValue);
    for (const auto &buffer : desc.buffers) {
        Json::Value bufferJSON;
        bufferJSON["name"] = buffer.name;
        bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
        bufferJSON["protocol"] = buffer.protocol;

        if (buffer.protocol == "cxl") {
            bufferJSON["offset"] = static_cast<Json::UInt64>(buffer.offset);
        } else if (buffer.protocol == "rdma") {
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            Json::Value rkeyJSON(Json::arrayValue);
            for (auto &entry : buffer.rkey) rkeyJSON.append(entry);
            bufferJSON["rkey"] = rkeyJSON;
            Json::Value lkeyJSON(Json::arrayValue);
            for (auto &entry : buffer.lkey) lkeyJSON.append(entry);
            bufferJSON["lkey"] = lkeyJSON;
            if (!buffer.shm_name.empty())
                bufferJSON["shm_name"] = buffer.shm_name;
        } else if (buffer.protocol == "tcp") {
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            if (!buffer.shm_name.empty())
                bufferJSON["shm_name"] = buffer.shm_name;
        } else if (buffer.protocol == "shm") {
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["shm_name"] = buffer.shm_name;
        } else if (buffer.protocol == "hip" || buffer.protocol == "hylink" ||
                   buffer.protocol == "maca" || buffer.protocol == "musa") {
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["shm_name"] = buffer.shm_name;
        }
        buffersJSON.append(bufferJSON);
    }
    segmentJSON["buffers"] = buffersJSON;
    segmentJSON["protocol"] = protocolJSON;
    if (!desc.tcp_data_host.empty()) {
        segmentJSON["tcp_data_host"] = desc.tcp_data_host;
    }
    segmentJSON["tcp_data_port"] = desc.tcp_data_port;
    segmentJSON["tcp_proto_version"] = desc.tcp_proto_version;
    segmentJSON["timestamp"] = getCurrentDateTime();

    return 0;
}
#endif

int TransferMetadata::encodeSegmentDesc(const SegmentDesc &desc,
                                        Json::Value &segmentJSON) {
#ifdef ENABLE_MULTI_PROTOCOL
    // A segment is multi-protocol when more than one transport registered
    // buffers on it (e.g. tcp+hip or rdma+hip for intra-node disagg). Every
    // protocol must have a per-buffer emitter below; otherwise its buffers
    // would be silently dropped.
    std::vector<std::string> protocols = splitProtocols(desc.protocol);
    bool is_multi_protocol = false;
    if (protocols.size() >= 2) {
        is_multi_protocol = true;
        for (const auto &proto : protocols) {
            if (proto != "cxl" && proto != "tcp" && proto != "rdma" &&
                proto != "hip" && proto != "hylink" && proto != "maca" &&
                proto != "musa" && proto != "shm") {
                is_multi_protocol = false;
                break;
            }
        }
        if (!is_multi_protocol) {
            LOG(ERROR) << "Unsupported multi-protocol combination: "
                       << desc.protocol
                       << ". Only cxl, tcp, rdma, hip, hylink, maca, musa "
                          "and shm may be combined.";
            return ERR_INVALID_ARGUMENT;
        }
    }

    // If multi-protocol scenario, use multi-protocol encoding
    if (is_multi_protocol) {
        return encodeMultiProtocolSegmentDesc(protocols, desc, segmentJSON);
    }
#endif

    segmentJSON["name"] = desc.name;
    segmentJSON["protocol"] = desc.protocol;
    segmentJSON["metadata_version"] =
        static_cast<Json::UInt64>(desc.metadata_version);
    if (!desc.tcp_data_host.empty()) {
        segmentJSON["tcp_data_host"] = desc.tcp_data_host;
    }
    segmentJSON["tcp_data_port"] = desc.tcp_data_port;
    segmentJSON["tcp_proto_version"] = desc.tcp_proto_version;
    segmentJSON["timestamp"] = getCurrentDateTime();
    if (!desc.rdma_server_name.empty()) {
        segmentJSON["rdma_server_name"] = desc.rdma_server_name;
    }

    if (segmentJSON["protocol"] == "rdma" ||
        segmentJSON["protocol"] == "barex" ||
        segmentJSON["protocol"] == "efa" || segmentJSON["protocol"] == "cxi") {
        Json::Value devicesJSON(Json::arrayValue);
        for (const auto &device : desc.devices) {
            Json::Value deviceJSON;
            deviceJSON["name"] = device.name;
            deviceJSON["lid"] = device.lid;
            deviceJSON["gid"] = device.gid;
            if (device.dct_num != 0) {
                deviceJSON["dct_num"] = device.dct_num;
                deviceJSON["dc_key"] = static_cast<Json::UInt64>(device.dc_key);
            }
            devicesJSON.append(deviceJSON);
        }
        segmentJSON["devices"] = devicesJSON;

        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            Json::Value rkeyJSON(Json::arrayValue);
            for (auto &entry : buffer.rkey) rkeyJSON.append(entry);
            bufferJSON["rkey"] = rkeyJSON;
            Json::Value lkeyJSON(Json::arrayValue);
            for (auto &entry : buffer.lkey) lkeyJSON.append(entry);
            bufferJSON["lkey"] = lkeyJSON;
            if (!buffer.shm_name.empty())
                bufferJSON["shm_name"] = buffer.shm_name;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
        segmentJSON["priority_matrix"] = desc.topology.toJson();
    } else if (segmentJSON["protocol"] == "ub") {
        Json::Value devicesJSON(Json::arrayValue);
        for (const auto &device : desc.devices) {
            Json::Value deviceJSON;
            deviceJSON["name"] = device.name;
            deviceJSON["eid"] = device.eid;
            devicesJSON.append(deviceJSON);
        }
        segmentJSON["devices"] = devicesJSON;

        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            Json::Value tsegJSON(Json::arrayValue);
            for (auto &entry : buffer.tseg) tsegJSON.append(entry);
            bufferJSON["tseg"] = tsegJSON;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
        segmentJSON["priority_matrix"] = desc.topology.toJson();
    } else if (segmentJSON["protocol"] == "tcp" ||
               segmentJSON["protocol"] == "flagcx") {
        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            if (!buffer.shm_name.empty())
                bufferJSON["shm_name"] = buffer.shm_name;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
        segmentJSON["rdma_server_name"] = desc.rdma_server_name;
    } else if (segmentJSON["protocol"] == "nccl") {
        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            bufferJSON["device_id"] = buffer.device_id;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
    } else if (segmentJSON["protocol"] == "ascend") {
        Json::Value devicesJSON(Json::arrayValue);
        for (const auto &device : desc.devices) {
            Json::Value deviceJSON;
            deviceJSON["name"] = device.name;
            deviceJSON["lid"] = device.lid;
            devicesJSON.append(deviceJSON);
        }
        segmentJSON["devices"] = devicesJSON;
        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            bufferJSON["device_id"] = buffer.device_id;
            // Host memfd handle (ASCEND_USE_SHMEM). Emitted only when the
            // buffer is shareable, so a peer built without this field keeps
            // parsing the descriptor unchanged.
            if (!buffer.shm_name.empty())
                bufferJSON["shm_name"] = buffer.shm_name;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;

        Json::Value rankInfoJSON;
        rankInfoJSON["rankId"] =
            static_cast<Json::UInt64>(desc.rank_info.rankId);
        rankInfoJSON["hostIp"] = desc.rank_info.hostIp;
        rankInfoJSON["hostPort"] =
            static_cast<Json::UInt64>(desc.rank_info.hostPort);
        rankInfoJSON["deviceLogicId"] =
            static_cast<Json::UInt64>(desc.rank_info.deviceLogicId);
        rankInfoJSON["devicePhyId"] =
            static_cast<Json::UInt64>(desc.rank_info.devicePhyId);
        rankInfoJSON["deviceType"] =
            static_cast<Json::UInt64>(desc.rank_info.deviceType);
        rankInfoJSON["deviceIp"] = desc.rank_info.deviceIp;
        rankInfoJSON["devicePort"] =
            static_cast<Json::UInt64>(desc.rank_info.devicePort);
        rankInfoJSON["pid"] = static_cast<Json::UInt64>(desc.rank_info.pid);
        Json::Value endpointsJSON(Json::arrayValue);
        for (const auto &endpoint : desc.rank_info.endpoints) {
            endpointsJSON.append(endpoint);
        }
        rankInfoJSON["endpoints"] = endpointsJSON;
        if (!desc.rank_info.endpoint_physical_ids.empty()) {
            Json::Value endpointPhyIdsJSON(Json::arrayValue);
            for (int32_t phy_id : desc.rank_info.endpoint_physical_ids) {
                endpointPhyIdsJSON.append(phy_id);
            }
            rankInfoJSON["endpointPhyIds"] = endpointPhyIdsJSON;
        }
        if (!desc.rank_info.boot_id.empty()) {
            rankInfoJSON["bootId"] = desc.rank_info.boot_id;
        }

        segmentJSON["rank_info"] = rankInfoJSON;
    } else if (segmentJSON["protocol"] == "nvlink" ||
               segmentJSON["protocol"] == "nvlink_intra" ||
               segmentJSON["protocol"] == "hip" ||
               segmentJSON["protocol"] == "hylink" ||
               segmentJSON["protocol"] == "maca" ||
               segmentJSON["protocol"] == "musa" ||
               segmentJSON["protocol"] == "ubshmem" ||
               segmentJSON["protocol"] == "sunrise_link" ||
               segmentJSON["protocol"] == "shm") {
        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["addr"] = static_cast<Json::UInt64>(buffer.addr);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            bufferJSON["shm_name"] = buffer.shm_name;
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
    } else if (segmentJSON["protocol"] == "cxl") {
        segmentJSON["cxl_name"] = desc.cxl_name;
        segmentJSON["cxl_base_addr"] =
            static_cast<Json::UInt64>(desc.cxl_base_addr);
        Json::Value buffersJSON(Json::arrayValue);
        for (const auto &buffer : desc.buffers) {
            Json::Value bufferJSON;
            bufferJSON["name"] = buffer.name;
            bufferJSON["offset"] = static_cast<Json::UInt64>(buffer.offset);
            bufferJSON["length"] = static_cast<Json::UInt64>(buffer.length);
            buffersJSON.append(bufferJSON);
        }
        segmentJSON["buffers"] = buffersJSON;
    } else {
        LOG(ERROR) << "Unsupported segment descriptor for register, name "
                   << desc.name << " protocol " << desc.protocol;
        return ERR_METADATA;
    }
    return 0;
}

int TransferMetadata::updateSegmentDesc(const std::string &segment_name,
                                        const SegmentDesc &desc) {
    if (p2p_handshake_mode_) {
        return 0;
    }

    uint64_t published_version = 0;
    Json::Value existing;
    if (storage_plugin_->get(getFullMetadataKey(segment_name), existing) &&
        existing.isMember("metadata_version") &&
        existing["metadata_version"].isUInt64()) {
        published_version = existing["metadata_version"].asUInt64();
    }

    SegmentDesc versioned_desc = desc;
    versioned_desc.metadata_version = nextWallTimeMetadataVersion(
        versioned_desc.metadata_version, published_version);

    return publishSegmentDesc(segment_name, versioned_desc);
}

int TransferMetadata::publishSegmentDesc(const std::string &segment_name,
                                         const SegmentDesc &desc) {
    if (p2p_handshake_mode_) {
        return 0;
    }

    Json::Value segmentJSON;
    int ret = encodeSegmentDesc(desc, segmentJSON);
    if (ret) {
        return ret;
    }

    if (!storage_plugin_->set(getFullMetadataKey(segment_name), segmentJSON)) {
        LOG(ERROR) << "Failed to register segment descriptor, name "
                   << desc.name << " protocol " << desc.protocol;
        return ERR_METADATA;
    }

    return 0;
}

int TransferMetadata::invalidateRemoteSegmentCache(const std::string &name) {
    RWSpinlock::WriteGuard guard(segment_lock_);
    auto it = segment_name_to_id_map_.find(name);
    if (it == segment_name_to_id_map_.end()) return 0;
    if (it->second == LOCAL_SEGMENT_ID) return -1;
    segment_id_to_desc_map_.erase(it->second);
    segment_name_to_id_map_.erase(it);
    return 0;
}

int TransferMetadata::removeSegmentDesc(const std::string &segment_name) {
    if (p2p_handshake_mode_) {
        RWSpinlock::WriteGuard guard(segment_lock_);
        auto iter = segment_name_to_id_map_.find(segment_name);
        if (iter != segment_name_to_id_map_.end()) {
            LOG(INFO) << "removeSegmentDesc " << segment_name << " finish";
            segment_id_to_desc_map_.erase(iter->second);
            segment_name_to_id_map_.erase(iter);
        } else {
            LOG(INFO) << "removeSegmentDesc " << segment_name
                      << " not found, already removed maybe";
        }
        return 0;
    }
    if (!storage_plugin_->remove(getFullMetadataKey(segment_name))) {
        LOG(ERROR) << "Failed to unregister segment descriptor, name "
                   << segment_name;
        return ERR_METADATA;
    }
    return 0;
}

#ifdef ENABLE_MULTI_PROTOCOL
static std::shared_ptr<TransferMetadata::SegmentDesc>
decodeMultiProtocolSegmentDesc(Json::Value &segmentJSON,
                               const std::string &segment_name) {
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = segmentJSON["name"].asString();
    if (segmentJSON.isMember("metadata_version") &&
        segmentJSON["metadata_version"].isUInt64()) {
        desc->metadata_version = segmentJSON["metadata_version"].asUInt64();
    }
    if (segmentJSON.isMember("tcp_data_host") &&
        segmentJSON["tcp_data_host"].isString()) {
        desc->tcp_data_host = segmentJSON["tcp_data_host"].asString();
    }
    desc->tcp_data_port = segmentJSON["tcp_data_port"].asInt();
    desc->tcp_proto_version = segmentJSON.isMember("tcp_proto_version")
                                  ? segmentJSON["tcp_proto_version"].asInt()
                                  : 1;
    if (segmentJSON.isMember("timestamp"))
        desc->timestamp = segmentJSON["timestamp"].asString();
    if (segmentJSON.isMember("rdma_server_name"))
        desc->rdma_server_name = segmentJSON["rdma_server_name"].asString();

    for (const auto &protocolStr : segmentJSON["protocol"]) {
        std::string proto = protocolStr.asString();
        if (!desc->protocol.empty()) desc->protocol += ",";
        desc->protocol += proto;

        if (proto == "rdma") {
            if (desc->devices.empty()) {
                for (const auto &deviceJSON : segmentJSON["devices"]) {
                    TransferMetadata::DeviceDesc device;
                    device.name = deviceJSON["name"].asString();
                    device.lid = deviceJSON["lid"].asUInt();
                    device.gid = deviceJSON["gid"].asString();
                    if (deviceJSON.isMember("dct_num") &&
                        deviceJSON["dct_num"].isUInt()) {
                        device.dct_num = deviceJSON["dct_num"].asUInt();
                    }
                    if (deviceJSON.isMember("dc_key") &&
                        deviceJSON["dc_key"].isUInt64()) {
                        device.dc_key = deviceJSON["dc_key"].asUInt64();
                    }
                    if (device.name.empty() || device.gid.empty()) {
                        LOG(WARNING) << "Corrupted segment descriptor, name "
                                     << segment_name << " protocol " << proto;
                        return nullptr;
                    }
                    desc->devices.push_back(device);
                }

                int ret = desc->topology.parse(
                    segmentJSON["priority_matrix"].toStyledString());
                if (ret) {
                    LOG(WARNING) << "Corrupted segment descriptor, name "
                                 << segment_name << " protocol " << proto;
                }
            }
        } else if (proto == "cxl") {
            desc->cxl_name = segmentJSON["cxl_name"].asString();
            desc->cxl_base_addr = segmentJSON["cxl_base_addr"].asUInt64();
        }
    }

    for (const auto &bufferJSON : segmentJSON["buffers"]) {
        std::string buffer_protocol = bufferJSON["protocol"].asString();

        if (buffer_protocol == "cxl") {
            TransferMetadata::BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.offset = bufferJSON["offset"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.protocol = buffer_protocol;
            if (buffer.name.empty() || !buffer.length) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " buffer_protocol " << buffer_protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        } else if (buffer_protocol == "rdma") {
            TransferMetadata::BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.protocol = buffer_protocol;
            for (const auto &rkeyJSON : bufferJSON["rkey"])
                buffer.rkey.push_back(
                    static_cast<decltype(buffer.rkey)::value_type>(
                        rkeyJSON.asUInt64()));
            for (const auto &lkeyJSON : bufferJSON["lkey"])
                buffer.lkey.push_back(
                    static_cast<decltype(buffer.lkey)::value_type>(
                        lkeyJSON.asUInt64()));
            // The same topology-derived device_id indexes both rkey and
            // devices, and a publisher emits exactly one key per device, so a
            // key vector longer than the device list lets that index run past
            // the end of devices[]. See the comment in decodeSegmentDesc.
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                (!buffer.rkey.empty() &&
                 (buffer.rkey.size() != buffer.lkey.size() ||
                  buffer.rkey.size() != desc->devices.size()))) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " buffer_protocol " << buffer_protocol << ", "
                    << buffer.name << ", " << buffer.addr << ", "
                    << buffer.length << ", " << buffer.rkey.size() << ", "
                    << buffer.lkey.size() << ", " << desc->devices.size();
                return nullptr;
            }
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            desc->buffers.push_back(buffer);
        } else if (buffer_protocol == "tcp") {
            TransferMetadata::BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.protocol = buffer_protocol;
            if (buffer.name.empty() || !buffer.addr || !buffer.length) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " buffer_protocol " << buffer_protocol;
                return nullptr;
            }
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            desc->buffers.push_back(buffer);
        } else if (buffer_protocol == "shm") {
            TransferMetadata::BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.protocol = buffer_protocol;
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                buffer.shm_name.empty()) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " buffer_protocol " << buffer_protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        } else if (buffer_protocol == "hip" || buffer_protocol == "hylink" ||
                   buffer_protocol == "maca" || buffer_protocol == "musa") {
            TransferMetadata::BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.shm_name = bufferJSON["shm_name"].asString();
            buffer.protocol = buffer_protocol;
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                buffer.shm_name.empty()) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " buffer_protocol " << buffer_protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        }
    }

    return desc;
}
#endif

std::shared_ptr<TransferMetadata::SegmentDesc>
TransferMetadata::decodeSegmentDesc(Json::Value &segmentJSON,
                                    const std::string &segment_name) {
#ifdef ENABLE_MULTI_PROTOCOL
    // Check if this is a multi-protocol scenario (CXL+TCP or CXL+RDMA)
    bool is_multi_protocol = false;
    if (segmentJSON["protocol"].isArray()) {
        size_t proto_count = segmentJSON["protocol"].size();
        if (proto_count >= 2) {
            // Every protocol must have a per-buffer parser in
            // decodeMultiProtocolSegmentDesc below.
            is_multi_protocol = true;
            for (const auto &protocolStr : segmentJSON["protocol"]) {
                std::string proto = protocolStr.asString();
                if (proto != "cxl" && proto != "tcp" && proto != "rdma" &&
                    proto != "hip" && proto != "hylink" && proto != "maca" &&
                    proto != "musa" && proto != "shm") {
                    is_multi_protocol = false;
                    break;
                }
            }
            if (!is_multi_protocol) {
                LOG(ERROR)
                    << "Unsupported multi-protocol combination in segment: "
                    << segment_name
                    << ". Only cxl, tcp, rdma, hip, hylink, maca, musa and "
                       "shm may be combined.";
                return nullptr;
            }
        }
    }

    // If multi-protocol scenario, use multi-protocol decoding
    if (is_multi_protocol) {
        auto desc = decodeMultiProtocolSegmentDesc(segmentJSON, segment_name);
        if (desc) {
            desc->rebuildBufferRangeIndex();
            desc->rebuildInternedNicPaths();
        }
        return desc;
    }
#endif

    auto desc = std::make_shared<SegmentDesc>();
    desc->name = segmentJSON["name"].asString();
    desc->protocol = segmentJSON["protocol"].asString();
    if (segmentJSON.isMember("metadata_version") &&
        segmentJSON["metadata_version"].isUInt64()) {
        desc->metadata_version = segmentJSON["metadata_version"].asUInt64();
    }
    if (segmentJSON.isMember("tcp_data_host") &&
        segmentJSON["tcp_data_host"].isString()) {
        desc->tcp_data_host = segmentJSON["tcp_data_host"].asString();
    }
    desc->tcp_data_port = segmentJSON["tcp_data_port"].asInt();
    desc->tcp_proto_version = segmentJSON.isMember("tcp_proto_version")
                                  ? segmentJSON["tcp_proto_version"].asInt()
                                  : 1;
    if (segmentJSON.isMember("timestamp"))
        desc->timestamp = segmentJSON["timestamp"].asString();
    if (segmentJSON.isMember("rdma_server_name"))
        desc->rdma_server_name = segmentJSON["rdma_server_name"].asString();

    if (desc->protocol == "rdma" || desc->protocol == "barex" ||
        desc->protocol == "efa" || desc->protocol == "cxi") {
        for (const auto &deviceJSON : segmentJSON["devices"]) {
            DeviceDesc device;
            device.name = deviceJSON["name"].asString();
            device.lid = deviceJSON["lid"].asUInt();
            device.gid = deviceJSON["gid"].asString();
            if (deviceJSON.isMember("dct_num") &&
                deviceJSON["dct_num"].isUInt()) {
                device.dct_num = deviceJSON["dct_num"].asUInt();
            }
            if (deviceJSON.isMember("dc_key") &&
                deviceJSON["dc_key"].isUInt64()) {
                device.dc_key = deviceJSON["dc_key"].asUInt64();
            }
            if (device.name.empty() || device.gid.empty()) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->devices.push_back(device);
        }

        // rdma, efa and cxi pick a device with topology.selectDevice() and
        // then use that one device_id to index both buffers[].rkey and
        // devices[] (RdmaTransport::selectDevice / WorkerPool::selectPeerDevice
        // and their efa/cxi counterparts). A publisher emits exactly one key
        // per device, so a descriptor whose key vector is longer than its
        // device list can drive device_id past the end of devices[]. barex is
        // excluded: it hands the whole rkey vector to the peer rather than
        // indexing it by device_id, and its key count comes from the mempool
        // MR set rather than the device list.
        const bool keys_indexed_by_device = desc->protocol == "rdma" ||
                                            desc->protocol == "efa" ||
                                            desc->protocol == "cxi";

        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            for (const auto &rkeyJSON : bufferJSON["rkey"])
                buffer.rkey.push_back(
                    static_cast<decltype(buffer.rkey)::value_type>(
                        rkeyJSON.asUInt64()));
            for (const auto &lkeyJSON : bufferJSON["lkey"])
                buffer.lkey.push_back(
                    static_cast<decltype(buffer.lkey)::value_type>(
                        lkeyJSON.asUInt64()));
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                (!buffer.rkey.empty() &&
                 (buffer.rkey.size() != buffer.lkey.size() ||
                  (keys_indexed_by_device &&
                   buffer.rkey.size() != desc->devices.size())))) {
                LOG(WARNING)
                    << "Corrupted segment descriptor, name " << segment_name
                    << " protocol " << desc->protocol << ", " << buffer.name
                    << ", " << buffer.addr << ", " << buffer.length << ", "
                    << buffer.rkey.size() << ", " << buffer.lkey.size() << ", "
                    << desc->devices.size();
                return nullptr;
            }
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            desc->buffers.push_back(buffer);
        }

        int ret = desc->topology.parse(
            segmentJSON["priority_matrix"].toStyledString());
        if (ret) {
            LOG(WARNING) << "Corrupted segment descriptor, name "
                         << segment_name << " protocol " << desc->protocol;
        }
    } else if (desc->protocol == "ub") {
        for (const auto &deviceJSON : segmentJSON["devices"]) {
            DeviceDesc device;
            device.name = deviceJSON["name"].asString();
            device.eid = deviceJSON["eid"].asString();
            if (device.name.empty() || device.eid.empty()) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->devices.push_back(device);
        }

        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            for (const auto &tsegJSON : bufferJSON["tseg"]) {
                buffer.tseg.push_back(tsegJSON.asString());
            }
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                buffer.tseg.empty()) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        }

        int ret = desc->topology.parse(
            segmentJSON["priority_matrix"].toStyledString());
        if (ret) {
            LOG(WARNING) << "Corrupted segment descriptor, name "
                         << segment_name << " protocol " << desc->protocol;
        }
    } else if (desc->protocol == "tcp" || desc->protocol == "flagcx") {
        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            if (buffer.name.empty() || !buffer.addr || !buffer.length) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            desc->buffers.push_back(buffer);
        }
        desc->rdma_server_name = segmentJSON["rdma_server_name"].asString();
    } else if (desc->protocol == "nccl") {
        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.device_id = bufferJSON.isMember("device_id")
                                   ? bufferJSON["device_id"].asInt()
                                   : -1;
            if (buffer.name.empty() || !buffer.addr || !buffer.length ||
                buffer.device_id < 0) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        }
    } else if (desc->protocol == "nvlink" || desc->protocol == "nvlink_intra" ||
               desc->protocol == "hip" || desc->protocol == "hylink" ||
               desc->protocol == "maca" || desc->protocol == "musa" ||
               desc->protocol == "ubshmem" ||
               desc->protocol == "sunrise_link" || desc->protocol == "shm") {
        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.shm_name = bufferJSON["shm_name"].asString();
            if (buffer.shm_name.empty()) {
                // In a multi-protocol build every transport registers each
                // buffer into this node's single shared segment. Buffers owned
                // by another transport (e.g. RDMA) carry no HIP IPC handle and
                // are not reachable via this transport. Skip them instead of
                // rejecting the whole segment, which would tear down sessions.
                continue;
            }
            if (buffer.name.empty() || !buffer.addr || !buffer.length) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol
                             << "buffer name " << buffer.name << "buffer addr "
                             << buffer.addr << "buffer length " << buffer.length
                             << "buffer shm_name " << buffer.shm_name;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        }
    } else if (desc->protocol == "nvmeof") {
        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            NVMeoFBufferDesc buffer;
            buffer.file_path = bufferJSON["file_path"].asString();
            buffer.length = bufferJSON["length"].asUInt64();
            const Json::Value &local_path_map = bufferJSON["local_path_map"];
            for (const auto &key : local_path_map.getMemberNames()) {
                buffer.local_path_map[key] = local_path_map[key].asString();
            }
            desc->nvmeof_buffers.push_back(buffer);
        }
    } else if (desc->protocol == "ascend") {
        for (const auto &deviceJSON : segmentJSON["devices"]) {
            DeviceDesc device;
            device.name = deviceJSON["name"].asString();
            device.lid = deviceJSON["lid"].asUInt();
            if (device.name.empty()) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->devices.push_back(device);
        }

        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.addr = bufferJSON["addr"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            buffer.device_id = bufferJSON.isMember("device_id")
                                   ? bufferJSON["device_id"].asInt()
                                   : -1;
            if (buffer.name.empty() || !buffer.addr || !buffer.length) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            if (bufferJSON.isMember("shm_name") &&
                bufferJSON["shm_name"].isString()) {
                buffer.shm_name = bufferJSON["shm_name"].asString();
            }
            desc->buffers.push_back(buffer);
        }

        Json::Value rankInfoJSON = segmentJSON["rank_info"];
        desc->rank_info.rankId = rankInfoJSON["rankId"].asUInt64();
        desc->rank_info.hostIp = rankInfoJSON["hostIp"].asString();
        desc->rank_info.hostPort = rankInfoJSON["hostPort"].asUInt64();
        desc->rank_info.deviceLogicId =
            rankInfoJSON["deviceLogicId"].asUInt64();
        desc->rank_info.devicePhyId = rankInfoJSON["devicePhyId"].asUInt64();
        desc->rank_info.deviceType = rankInfoJSON["deviceType"].asUInt64();
        desc->rank_info.deviceIp = rankInfoJSON["deviceIp"].asString();
        desc->rank_info.devicePort = rankInfoJSON["devicePort"].asUInt64();
        desc->rank_info.pid = rankInfoJSON["pid"].asUInt64();
        if (rankInfoJSON.isMember("endpoints")) {
            for (const auto &endpointJSON : rankInfoJSON["endpoints"]) {
                if (endpointJSON.isString()) {
                    desc->rank_info.endpoints.push_back(
                        endpointJSON.asString());
                }
            }
        }
        if (rankInfoJSON.isMember("endpointPhyIds") &&
            rankInfoJSON["endpointPhyIds"].isArray()) {
            for (const auto &phyIdJSON : rankInfoJSON["endpointPhyIds"]) {
                if (phyIdJSON.isInt()) {
                    desc->rank_info.endpoint_physical_ids.push_back(
                        phyIdJSON.asInt());
                }
            }
        }
        if (rankInfoJSON.isMember("bootId") &&
            rankInfoJSON["bootId"].isString()) {
            desc->rank_info.boot_id = rankInfoJSON["bootId"].asString();
        }
    } else if (desc->protocol == "cxl") {
        desc->cxl_name = segmentJSON["cxl_name"].asString();
        desc->cxl_base_addr = segmentJSON["cxl_base_addr"].asUInt64();
        for (const auto &bufferJSON : segmentJSON["buffers"]) {
            BufferDesc buffer;
            buffer.name = bufferJSON["name"].asString();
            buffer.offset = bufferJSON["offset"].asUInt64();
            buffer.length = bufferJSON["length"].asUInt64();
            if (buffer.name.empty() || !buffer.length) {
                LOG(WARNING) << "Corrupted segment descriptor, name "
                             << segment_name << " protocol " << desc->protocol;
                return nullptr;
            }
            desc->buffers.push_back(buffer);
        }
    } else {
        LOG(ERROR) << "Unsupported segment descriptor, name " << segment_name
                   << " protocol " << desc->protocol;
        return nullptr;
    }
    desc->rebuildBufferRangeIndex();
    desc->rebuildInternedNicPaths();
    return desc;
}

static uint64_t nextWatchToken() {
    thread_local std::mt19937_64 rng([] {
        std::random_device rd;
        std::seed_seq seq{rd(), rd(), rd(), rd()};
        return std::mt19937_64(seq);
    }());
    return rng();
}

std::shared_ptr<const TransferMetadata::Watch> TransferMetadata::watchSegment(
    const std::string &name) {
    auto find_active_watch = [&]() -> std::shared_ptr<const Watch> {
        auto it = segment_name_to_id_map_.find(name);
        if (it == segment_name_to_id_map_.end()) return nullptr;
        auto desc_it = segment_id_to_desc_map_.find(it->second);
        if (desc_it != segment_id_to_desc_map_.end() && desc_it->second &&
            desc_it->second->watch && !desc_it->second->stale()) {
            return desc_it->second->watch;
        }
        return nullptr;
    };

    {
        RWSpinlock::ReadGuard guard(segment_lock_);
        if (auto existing = find_active_watch()) return existing;
    }

    // Allocate and seed/sample the thread-local RNG outside segment_lock_ so
    // the RWSpinlock is never held across heap allocation or
    // std::random_device.
    auto watch = std::make_shared<Watch>();
    watch->token = nextWatchToken();

    RWSpinlock::WriteGuard guard(segment_lock_);
    if (auto existing = find_active_watch()) return existing;
    // Failed opens and evicted segments have no descriptor holding a watch.
    if (watches_.size() >= getHandshakeMaxNotifyEntries()) {
        std::erase_if(watches_,
                      [](const auto &entry) { return entry.second.expired(); });
        if (watches_.size() >= getHandshakeMaxNotifyEntries()) return nullptr;
    }
    while (!watches_.try_emplace(watch->token, watch).second) {
        ++watch->token;
    }
    return watch;
}

int TransferMetadata::receivePeerMetadata(const Json::Value &peer_json,
                                          Json::Value &local_json) {
    if (!peer_json.isObject()) return ERR_INVALID_ARGUMENT;
    if (peer_json.isMember("invalidate_watch")) {
        const auto &tokens = peer_json["invalidate_watch"];
        if (!tokens.isArray() || tokens.size() > getHandshakeMaxNotifyEntries())
            return ERR_INVALID_ARGUMENT;
        for (const auto &token : tokens) {
            if (!token.isUInt64()) return ERR_INVALID_ARGUMENT;
        }
        {
            RWSpinlock::WriteGuard guard(segment_lock_);
            for (const auto &token : tokens) {
                auto it = watches_.find(token.asUInt64());
                if (it == watches_.end()) continue;
                if (auto watch = it->second.lock()) {
                    watch->invalidated.store(true, std::memory_order_relaxed);
                }
                watches_.erase(it);
            }
        }
        local_json["ack"] = true;
        return 0;
    }

    std::shared_ptr<SegmentDesc> local_desc;
    {
        // Install the one-shot subscription atomically with the snapshot.
        RWSpinlock::WriteGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Local segment descriptor not found";
            return ERR_METADATA;
        }
        local_desc = it->second;
        if (includesRdma(local_desc->protocol) &&
            peer_json["watch_token"].isUInt64() &&
            peer_json["watch_host"].isString() &&
            peer_json["watch_port"].isUInt()) {
            const auto port = peer_json["watch_port"].asUInt();
            const auto host = peer_json["watch_host"].asString();
            if (port && port <= UINT16_MAX && !host.empty()) {
                const uint64_t token = peer_json["watch_token"].asUInt64();
                auto sub_it = subscribers_.find(token);
                if (sub_it != subscribers_.end()) {
                    const uint64_t generation = ++next_subscriber_generation_;
                    sub_it->second = Subscriber{
                        host, static_cast<uint16_t>(port), generation};
                    pending_invalidation_retries_.erase(token);
                    if (auto flight_it = in_flight_invalidations_.find(token);
                        flight_it != in_flight_invalidations_.end()) {
                        flight_it->second.latest_generation = generation;
                    }
                } else if (subscribers_.size() <
                           getHandshakeMaxNotifyEntries()) {
                    const uint64_t generation = ++next_subscriber_generation_;
                    subscribers_.emplace(
                        token, Subscriber{host, static_cast<uint16_t>(port),
                                          generation});
                    pending_invalidation_retries_.erase(token);
                    if (auto flight_it = in_flight_invalidations_.find(token);
                        flight_it != in_flight_invalidations_.end()) {
                        flight_it->second.latest_generation = generation;
                    }
                }
            }
        }
    }
    int ret = encodeSegmentDesc(*local_desc.get(), local_json);
    return ret;
}

void TransferMetadata::notifySubscribers(bool retries_only) {
    if (!handshake_plugin_) return;
    constexpr uint32_t kMaxInvalidationRetryAttempts = 5;
    constexpr auto kInitialInvalidationRetryDelay =
        std::chrono::milliseconds(50);

    std::unordered_map<uint64_t, PendingInvalidationRetry> batch;
    std::optional<std::chrono::steady_clock::time_point> pending_deadline;
    {
        RWSpinlock::WriteGuard guard(segment_lock_);
        const auto now = std::chrono::steady_clock::now();
        if (!retries_only) {
            batch.swap(pending_invalidation_retries_);
            for (auto &[token, sub] : subscribers_) {
                batch[token] = PendingInvalidationRetry{
                    std::move(sub.host), sub.port, 0, now, sub.generation};
            }
            subscribers_.clear();
        } else {
            for (auto it = pending_invalidation_retries_.begin();
                 it != pending_invalidation_retries_.end();) {
                if (it->second.next_retry_at <= now) {
                    batch.emplace(it->first, std::move(it->second));
                    it = pending_invalidation_retries_.erase(it);
                } else {
                    if (!pending_deadline ||
                        it->second.next_retry_at < *pending_deadline) {
                        pending_deadline = it->second.next_retry_at;
                    }
                    ++it;
                }
            }
        }
        for (const auto &[token, entry] : batch) {
            auto &flight = in_flight_invalidations_[token];
            flight.latest_generation =
                std::max(flight.latest_generation, entry.generation);
            ++flight.active_rpcs;
        }
    }
    if (batch.empty()) {
        if (pending_deadline) {
            scheduleInvalidationRetry(*pending_deadline);
        }
        return;
    }

    // One RPC per endpoint, including concurrent first opens and aliases.
    // Keep all their tokens: overwriting a late subscription could otherwise
    // strand a newer cached descriptor. Never hold segment_lock_ across I/O.
    using Endpoint = std::pair<std::string, uint16_t>;
    struct BatchEntry {
        uint64_t token{0};
        uint32_t prior_attempts{0};
        uint64_t generation{0};
    };
    struct PeerBatch {
        Json::Value request;
        std::vector<BatchEntry> entries;
    };
    std::map<Endpoint, PeerBatch> requests;
    for (const auto &[token, entry] : batch) {
        auto &peer_batch = requests[{entry.host, entry.port}];
        peer_batch.request["invalidate_watch"].append(Json::UInt64(token));
        peer_batch.entries.push_back(
            BatchEntry{token, entry.attempts, entry.generation});
    }
    std::vector<decltype(requests)::const_iterator> peers;
    peers.reserve(requests.size());
    for (auto it = requests.cbegin(); it != requests.cend(); ++it)
        peers.push_back(it);
    std::vector<uint8_t> peer_failed(peers.size(), 0);
    constexpr size_t kMaxConcurrentInvalidations = 8;
    runBoundedBatch(peers.size(), kMaxConcurrentInvalidations, [&](size_t i) {
        const auto &[endpoint, peer_batch] = *peers[i];
        Json::Value reply;
        if (handshake_plugin_->exchangeMetadata(endpoint.first, endpoint.second,
                                                peer_batch.request, reply) ||
            !reply.isObject() || reply["ack"] != Json::Value(true)) {
            peer_failed[i] = 1;
            LOG_EVERY_N(WARNING, 100)
                << "P2P metadata invalidation not acknowledged";
        }
        return 0;
    });

    std::optional<std::chrono::steady_clock::time_point> earliest_deadline;
    {
        RWSpinlock::WriteGuard guard(segment_lock_);
        const auto finish_now = std::chrono::steady_clock::now();
        const size_t max_entries = getHandshakeMaxNotifyEntries();
        for (size_t i = 0; i < peers.size(); ++i) {
            const auto &[endpoint, peer_batch] = *peers[i];
            for (const auto &entry : peer_batch.entries) {
                bool is_stale = subscribers_.contains(entry.token);
                if (auto flight_it = in_flight_invalidations_.find(entry.token);
                    flight_it != in_flight_invalidations_.end()) {
                    if (entry.generation <
                        flight_it->second.latest_generation) {
                        is_stale = true;
                    }
                    if (--flight_it->second.active_rpcs == 0) {
                        in_flight_invalidations_.erase(flight_it);
                    }
                }
                if (!peer_failed[i] || is_stale) continue;
                const uint32_t next_attempts = entry.prior_attempts + 1;
                if (next_attempts >= kMaxInvalidationRetryAttempts) continue;
                const auto delay = kInitialInvalidationRetryDelay *
                                   (1u << (next_attempts - 1));
                const auto next_retry_at = finish_now + delay;
                auto it = pending_invalidation_retries_.find(entry.token);
                if (it != pending_invalidation_retries_.end()) {
                    if (entry.generation > it->second.generation) {
                        it->second = PendingInvalidationRetry{
                            endpoint.first, endpoint.second, next_attempts,
                            next_retry_at, entry.generation};
                    } else if (entry.generation == it->second.generation) {
                        it->second.attempts =
                            std::max(it->second.attempts, next_attempts);
                        it->second.next_retry_at =
                            std::min(it->second.next_retry_at, next_retry_at);
                    }
                } else if (pending_invalidation_retries_.size() < max_entries) {
                    pending_invalidation_retries_.emplace(
                        entry.token,
                        PendingInvalidationRetry{
                            endpoint.first, endpoint.second, next_attempts,
                            next_retry_at, entry.generation});
                }
            }
        }
        for (const auto &[token, entry] : pending_invalidation_retries_) {
            (void)token;
            if (!earliest_deadline ||
                entry.next_retry_at < *earliest_deadline) {
                earliest_deadline = entry.next_retry_at;
            }
        }
    }
    if (earliest_deadline) {
        scheduleInvalidationRetry(*earliest_deadline);
    }
}

std::shared_ptr<TransferMetadata::SegmentDesc> TransferMetadata::getSegmentDesc(
    const std::string &segment_name, GetResult *status) {
    return getSegmentDescInternal(segment_name, false, status);
}

std::shared_ptr<TransferMetadata::SegmentDesc>
TransferMetadata::getSegmentDescInternal(const std::string &segment_name,
                                         bool force_rpc_update,
                                         GetResult *status) {
    Json::Value peer_json;

    std::shared_ptr<const Watch> watch;
    if (p2p_handshake_mode_) {
        auto [ip, port] = parseHostNameWithPort(segment_name);
        Json::Value local_json;
        std::shared_ptr<SegmentDesc> desc;
        {
            RWSpinlock::ReadGuard guard(segment_lock_);
            auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
            if (it == segment_id_to_desc_map_.end() || !it->second) {
                LOG(ERROR) << "Local segment descriptor not found";
                if (status) *status = GetResult::kUnavailable;
                return nullptr;
            }
            desc = it->second;
        }
        int ret = encodeSegmentDesc(*desc.get(), local_json);
        if (ret) {
            if (status) *status = GetResult::kUnavailable;
            return nullptr;
        }
        if (globalConfig().metacache && local_rpc_meta_.rpc_port &&
            includesRdma(desc->protocol)) {
            watch = watchSegment(segment_name);
            if (watch) {
                local_json["watch_token"] = Json::UInt64(watch->token);
                local_json["watch_port"] = local_rpc_meta_.rpc_port;
            }
        }
        ret = handshake_plugin_->exchangeMetadata(ip, port, local_json,
                                                  peer_json);
        if (ret) {
            if (status) *status = GetResult::kUnavailable;
            return nullptr;
        }
    } else {
        GetResult result = storage_plugin_->getWithStatus(
            getFullMetadataKey(segment_name), peer_json);
        if (result != GetResult::kFound) {
            if (status) *status = result;
            LOG(WARNING) << "Failed to retrieve segment descriptor, name "
                         << segment_name;
            return nullptr;
        }
    }

    auto result = decodeSegmentDesc(peer_json, segment_name);
    if (!result) {
        if (status) *status = GetResult::kUnavailable;
        return nullptr;
    }
    if (status) *status = GetResult::kFound;

    result->watch = std::move(watch);
    // Compatibility for descriptors published before tcp_data_host was part
    // of SegmentDesc. Freeze the legacy RPC location into this descriptor
    // before it enters the segment cache, so startTransfer() still consumes a
    // single local snapshot. New publishers carry host and port atomically in
    // the descriptor and do not take this fallback path.
    if (result && result->tcp_data_host.empty() && result->tcp_data_port > 0) {
        RpcMetaDesc rpc_meta;
        if (getRpcMetaEntryInternal(segment_name, rpc_meta, force_rpc_update)) {
            LOG(ERROR) << "Failed to resolve legacy TCP data host for segment "
                       << segment_name;
            return nullptr;
        }
        result->tcp_data_host = rpc_meta.ip_or_host_name;
    }

    // In P2P mode with dual-NIC setups (MC_RDMA_BIND_ADDRESS), the peer's
    // segment descriptor may contain an rdma_server_name that differs from
    // the TCP-routable segment_name. Cache the mapping so subsequent
    // sendHandshake() calls can resolve the peer's TCP address from the
    // RDMA server name extracted from NIC paths.
    if (p2p_handshake_mode_ && result && !result->rdma_server_name.empty() &&
        result->rdma_server_name != segment_name) {
        auto [tcp_ip, tcp_port] = parseHostNameWithPort(segment_name);
        RWSpinlock::WriteGuard guard(rpc_meta_lock_);
        if (!rpc_meta_map_.count(result->rdma_server_name)) {
            RpcMetaDesc meta;
            meta.ip_or_host_name = tcp_ip;
            meta.rpc_port = tcp_port;
            meta.sockfd = -1;
            rpc_meta_map_[result->rdma_server_name] = meta;
            LOG(INFO) << "P2P: cached RDMA->TCP mapping: "
                      << result->rdma_server_name << " -> " << tcp_ip << ":"
                      << tcp_port;
        }
    }

    return result;
}

void TransferMetadata::SegmentDesc::rebuildInternedNicPaths() {
    interned_nic_paths.clear();
    interned_nic_paths.reserve(devices.size());
    const auto &server = nicPathServerName();
    for (const auto &device : devices) {
        interned_nic_paths.push_back(
            &InternNicPath(MakeNicPath(server, device.name)));
    }
}

const std::string &TransferMetadata::SegmentDesc::internedNicPath(
    size_t device_id) const {
    if (device_id >= devices.size()) {
        LOG_EVERY_N(ERROR, 1000)
            << "internedNicPath: device_id " << device_id
            << " out of range (devices=" << devices.size()
            << ", interned=" << interned_nic_paths.size() << ")";
        static const std::string kEmpty;
        return kEmpty;
    }
    if (interned_nic_paths.size() == devices.size() &&
        interned_nic_paths[device_id] != nullptr) {
        return *interned_nic_paths[device_id];
    }
    LOG_FIRST_N(WARNING, 8)
        << "internedNicPath: intern snapshot missing for "
        << nicPathServerName() << " (devices=" << devices.size()
        << ", interned=" << interned_nic_paths.size()
        << "), falling back to the global pool";
    return InternNicPath(
        MakeNicPath(nicPathServerName(), devices[device_id].name));
}

bool TransferMetadata::SegmentDesc::operator==(const SegmentDesc &other) const {
    // timestamp, metadata_version, buffer_range_index, and interned_nic_paths
    // are excluded: publication may refresh timestamps, and the last two are
    // derived from `buffers` / `devices`.
    return name == other.name && protocol == other.protocol &&
           devices == other.devices && topology == other.topology &&
           buffers == other.buffers && nvmeof_buffers == other.nvmeof_buffers &&
           cxl_name == other.cxl_name && cxl_base_addr == other.cxl_base_addr &&
           rank_info == other.rank_info &&
           tcp_data_host == other.tcp_data_host &&
           tcp_data_port == other.tcp_data_port &&
           tcp_proto_version == other.tcp_proto_version &&
           rdma_server_name == other.rdma_server_name;
}

int TransferMetadata::syncSegmentCache(const std::string &segment_name) {
    return syncSegmentCacheImpl(segment_name, false);
}

int TransferMetadata::refreshCachedSegment(const std::string &segment_name) {
    if (segment_name.empty()) return ERR_INVALID_ARGUMENT;
    return syncSegmentCacheImpl(segment_name, true);
}

int TransferMetadata::syncSegmentCacheImpl(const std::string &segment_name,
                                           bool strict) {
    const auto sync_start = std::chrono::steady_clock::now();

    // Collect segment names to sync first, then release lock before network I/O
    std::vector<std::string> names_to_sync;
    {
        RWSpinlock::ReadGuard guard(segment_lock_);
        for (const auto &entry : segment_id_to_desc_map_) {
            if (entry.first == LOCAL_SEGMENT_ID) continue;
            if (!segment_name.empty() && entry.second->name != segment_name)
                continue;
            names_to_sync.push_back(entry.second->name);
        }
    }

    size_t fetched_count = 0;
    size_t failed_count = 0;
    size_t updated_count = 0;
    size_t unchanged_count = 0;
    size_t skipped_count = 0;
    std::vector<std::string> updated_names;
    size_t invalidated_count = 0;
    size_t unavailable_count = 0;

    // Fetch updates without holding lock (may involve network I/O)
    std::vector<std::pair<std::string, std::shared_ptr<SegmentDesc>>> updates;
    // Cached REMOTE segment names whose backend lookup returned kNotFound
    // (authoritative key absence -- the master removed the key on peer
    // unmount/expiry). Resolved into per-segment failure streaks under the
    // write lock below, so no shared state (segment_failure_counts_) is
    // touched during network I/O. Transient failures (kUnavailable) do NOT
    // enter this list -- they must not advance the streak.
    std::vector<std::string> failed_names;
    for (const auto &name : names_to_sync) {
        GetResult status = GetResult::kUnavailable;
        auto segment_desc = getSegmentDescInternal(name, true, &status);
        if (segment_desc) {
            updates.emplace_back(name, segment_desc);
            ++fetched_count;
        } else if (status == GetResult::kNotFound) {
            ++failed_count;
            failed_names.push_back(name);
            LOG(WARNING) << "segment " << name << " is now invalid";
        } else {
            // Transient backend failure (kUnavailable): the key may still
            // exist; do NOT advance the invalidation streak. The cached
            // entry survives and is retried next sync cycle.
            ++unavailable_count;
            LOG(WARNING) << "segment " << name
                         << " backend unavailable (transient)";
        }
    }

    {
        // Apply updates with write lock
        RWSpinlock::WriteGuard guard(segment_lock_);
        for (const auto &[name, desc] : updates) {
            // A successful fetch ends any prior failure streak for this
            // segment; the entry stays cached. Done under the write lock
            // because segment_failure_counts_ is guarded by segment_lock_.
            segment_failure_counts_[name] = 0;
            auto it = segment_name_to_id_map_.find(name);
            if (it == segment_name_to_id_map_.end()) {
                ++skipped_count;
                continue;
            }

            const auto segment_id = it->second;
            auto current_it = segment_id_to_desc_map_.find(segment_id);
            const auto old_desc = current_it == segment_id_to_desc_map_.end()
                                      ? nullptr
                                      : current_it->second;
            if (desc->stale() || !shouldInstallFetchedSegmentDesc(
                                     name, segment_id, old_desc, desc)) {
                ++skipped_count;
                continue;
            }

            bool changed = true;
            if (old_desc) {
                changed = *old_desc != *desc;
            }

            if (!changed) {
                if (old_desc &&
                    (old_desc->stale() ||
                     desc->metadata_version > old_desc->metadata_version)) {
                    segment_id_to_desc_map_[segment_id] = desc;
                    updated_names.push_back(name);
                }
                ++unchanged_count;
                continue;
            }

            segment_id_to_desc_map_[segment_id] = desc;
            updated_names.push_back(name);
            ++updated_count;
            LOG(WARNING) << "Segment cache descriptor changed, name=" << name
                         << ", segment_id=" << segment_id << ", old_version="
                         << (old_desc ? old_desc->metadata_version : 0)
                         << ", new_version=" << desc->metadata_version
                         << ", buffers=" << desc->buffers.size();
            // The old/new descriptor bodies are sizable (one line per
            // registered buffer); under churn every sync cycle would print
            // them per changed segment. Throttle process-wide like
            // dumpMetadataContent(); trace mode always prints. The WARNING
            // header above stays per-change so no event is lost.
            static std::atomic<uint64_t> last_desc_dump_ns{0};
            const uint64_t now_ns = getCurrentTimeInNano();
            uint64_t prev = last_desc_dump_ns.load(std::memory_order_relaxed);
            constexpr uint64_t kDescDumpThrottleNs = 500000000;  // 0.5 sec
            const bool may_dump =
                globalConfig().trace ||
                (now_ns - prev > kDescDumpThrottleNs &&
                 last_desc_dump_ns.compare_exchange_strong(
                     prev, now_ns, std::memory_order_relaxed));
            if (!may_dump) continue;
            if (old_desc) {
                LOG(INFO) << "Old segment descriptor:";
                old_desc->dump();
            } else {
                LOG(INFO) << "Old segment descriptor: <missing>";
            }
            LOG(INFO) << "New segment descriptor:";
            desc->dump();
        }

        // Invalidate stale REMOTE segments. Only authoritative key-absence
        // results (kNotFound -- the master removed the key on peer
        // unmount/expiry) enter failed_names and advance the streak.
        // Transient backend failures (kUnavailable) are excluded above, so
        // a metadata-service outage cannot purge the cache and strand
        // in-flight transfers whose callers still hold a shared_ptr copy
        // of the descriptor. A consecutive-failure streak that persists
        // across sync cycles is the signal that the segment is genuinely
        // gone; only then do we drop the cached entry, mirroring the erase
        // pattern in removeSegmentDesc() (segment_id_to_desc_map_ + name map).
        for (const auto &name : failed_names) {
            ++segment_failure_counts_[name];
        }
        for (auto fit = segment_failure_counts_.begin();
             fit != segment_failure_counts_.end();) {
            if (fit->second < kStaleSegmentFailureThreshold) {
                ++fit;
                continue;
            }
            const auto &name = fit->first;
            auto name_it = segment_name_to_id_map_.find(name);
            // Only invalidate cached remote entries; LOCAL_SEGMENT_ID is
            // skipped by the collect phase and must never be purged here.
            if (name_it != segment_name_to_id_map_.end() &&
                name_it->second != LOCAL_SEGMENT_ID) {
                segment_id_to_desc_map_.erase(name_it->second);
                segment_name_to_id_map_.erase(name_it);
                ++invalidated_count;
                LOG(WARNING)
                    << "Invalidated stale segment cache entry, name=" << name;
            }
            fit = segment_failure_counts_.erase(fit);
        }
    }

    // RPC locations are cached independently from segment descriptors under
    // the same logical segment name. Invalidate them only after a descriptor
    // update passes version checks.
    {
        RWSpinlock::WriteGuard guard(rpc_meta_lock_);
        for (const auto &name : updated_names) {
            rpc_meta_map_.erase(name);
        }
    }

    const auto sync_duration_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - sync_start)
            .count();
    LOG(INFO) << "Segment cache sync finished, requested_segment="
              << (segment_name.empty() ? "<all>" : segment_name)
              << ", scanned=" << names_to_sync.size()
              << ", fetched=" << fetched_count << ", updated=" << updated_count
              << ", unchanged=" << unchanged_count
              << ", failed=" << failed_count
              << ", unavailable=" << unavailable_count
              << ", skipped=" << skipped_count
              << ", invalidated=" << invalidated_count
              << ", sync_duration_ms=" << sync_duration_ms;
    if (strict && (updated_count + unchanged_count == 0 || failed_count != 0 ||
                   unavailable_count != 0 || skipped_count != 0)) {
        return ERR_METADATA;
    }
    return 0;
}

std::shared_ptr<TransferMetadata::SegmentDesc>
TransferMetadata::getSegmentDescByName(const std::string &segment_name,
                                       bool force_update) {
    {
        RWSpinlock::ReadGuard guard(segment_lock_);
        auto it = segment_name_to_id_map_.find(segment_name);
        if (it != segment_name_to_id_map_.end()) {
            auto desc_it = segment_id_to_desc_map_.find(it->second);
            if (desc_it != segment_id_to_desc_map_.end() && desc_it->second &&
                (it->second == LOCAL_SEGMENT_ID ||
                 (globalConfig().metacache && !force_update &&
                  !desc_it->second->stale()))) {
                return desc_it->second;
            }
        }
    }
    return fetchAndCache(segment_name, kInvalidSegmentID);
}

std::shared_ptr<TransferMetadata::SegmentDesc>
TransferMetadata::getSegmentDescByID(SegmentID segment_id, bool force_update) {
    std::string name;
    {
        RWSpinlock::ReadGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(segment_id);
        if (it == segment_id_to_desc_map_.end() || !it->second) return nullptr;
        if (segment_id == LOCAL_SEGMENT_ID ||
            (globalConfig().metacache && !force_update && !it->second->stale()))
            return it->second;
        name = it->second->name;
    }
    return fetchAndCache(name, segment_id);
}

// An invalidation can arrive before its metadata reply. In that case use
// another reader's fresh snapshot or retry without holding the cache lock.
// If invalidations persist across all retries (e.g. sequential unbatched peer
// registrations), install and return the last fetched descriptor still marked
// stale so the caller succeeds and the next lookup refreshes.
std::shared_ptr<TransferMetadata::SegmentDesc> TransferMetadata::fetchAndCache(
    const std::string &name, SegmentID expected_id) {
    constexpr int kMaxAttempts = 3;
    for (int attempt = 0; attempt < kMaxAttempts; ++attempt) {
        auto desc = getSegmentDesc(name);
        if (!desc) return nullptr;

        RWSpinlock::WriteGuard guard(segment_lock_);
        auto id = expected_id;
        if (id == kInvalidSegmentID) {
            auto it = segment_name_to_id_map_.find(name);
            if (it != segment_name_to_id_map_.end()) id = it->second;
        }
        const bool last_attempt = (attempt + 1 == kMaxAttempts);
        if (id == kInvalidSegmentID) {
            if (desc->stale() && !last_attempt) continue;
            id = next_segment_id_.fetch_add(1);
            segment_name_to_id_map_[name] = id;
        } else {
            auto it = segment_id_to_desc_map_.find(id);
            if (it == segment_id_to_desc_map_.end()) return nullptr;
            const auto &old = it->second;
            if (id == LOCAL_SEGMENT_ID) return old;
            if (desc->stale()) {
                if (old && !old->stale()) return old;
                if (!last_attempt) continue;
            }
            if (!shouldInstallFetchedSegmentDesc(name, id, old, desc))
                return (old && !old->stale()) ? old : nullptr;
            if (old) desc->topology.continueRoundRobinFrom(old->topology);
        }
        segment_id_to_desc_map_[id] = desc;
        return desc;
    }
    return nullptr;
}

TransferMetadata::SegmentID TransferMetadata::getSegmentID(
    const std::string &segment_name) {
    auto id = getCachedSegmentID(segment_name);
    if (id != kInvalidSegmentID) return id;
    if (!getSegmentDescByName(segment_name)) return kInvalidSegmentID;
    return getCachedSegmentID(segment_name);
}

int TransferMetadata::updateLocalSegmentDesc(uint64_t segment_id) {
    uint64_t published_version = 0;
    std::string segment_name;
    {
        RWSpinlock::ReadGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(segment_id);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Segment descriptor " << segment_id << " not found";
            return ERR_METADATA;
        }
        segment_name = it->second->name;
    }

    if (p2p_handshake_mode_) {
        if (segment_id == LOCAL_SEGMENT_ID) notifySubscribers();
        return 0;
    }

    Json::Value existing;
    if (storage_plugin_->get(getFullMetadataKey(segment_name), existing) &&
        existing.isMember("metadata_version") &&
        existing["metadata_version"].isUInt64()) {
        published_version = existing["metadata_version"].asUInt64();
    }

    std::shared_ptr<SegmentDesc> desc;
    {
        RWSpinlock::WriteGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(segment_id);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Segment descriptor " << segment_id << " not found";
            return ERR_METADATA;
        }
        desc = std::make_shared<SegmentDesc>(*it->second);
        desc->metadata_version = nextWallTimeMetadataVersion(
            it->second->metadata_version, published_version);
        it->second = desc;
    }
    return this->publishSegmentDesc(desc->name, *desc);
}

int TransferMetadata::addLocalSegment(SegmentID segment_id,
                                      const std::string &segment_name,
                                      std::shared_ptr<SegmentDesc> &&desc) {
    if (desc) desc->rebuildInternedNicPaths();
    RWSpinlock::WriteGuard guard(segment_lock_);
    segment_id_to_desc_map_[segment_id] = desc;
    segment_name_to_id_map_[segment_name] = segment_id;
    return 0;
}

int TransferMetadata::removeLocalSegment(const std::string &segment_name) {
    RWSpinlock::WriteGuard guard(segment_lock_);
    if (segment_name_to_id_map_.count(segment_name)) {
        int segment_id = segment_name_to_id_map_[segment_name];
        segment_name_to_id_map_.erase(segment_name);
        segment_id_to_desc_map_.erase(segment_id);
    }
    return 0;
}

#ifdef USE_CXL
static bool isCxlBuffer(const TransferMetadata::SegmentDesc &segment_desc,
                        const TransferMetadata::BufferDesc &buffer) {
#ifdef ENABLE_MULTI_PROTOCOL
    if (!buffer.protocol.empty()) return buffer.protocol == "cxl";
#endif
    return segment_desc.cxl_base_addr != 0 && buffer.addr == 0;
}
#endif

int TransferMetadata::addLocalMemoryBuffer(const BufferDesc &buffer_desc,
                                           bool update_metadata) {
    return addLocalMemoryBuffers({&buffer_desc, 1}, update_metadata);
}

int TransferMetadata::addLocalMemoryBuffers(std::span<const BufferDesc> buffers,
                                            bool update_metadata) {
    if (buffers.empty()) return 0;
    {
        RWSpinlock::WriteGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Local segment descriptor not found";
            return ERR_METADATA;
        }
        auto &segment_desc = it->second;
        auto new_segment_desc = std::make_shared<SegmentDesc>(*segment_desc);
        new_segment_desc->buffers.insert(new_segment_desc->buffers.end(),
                                         buffers.begin(), buffers.end());
        new_segment_desc->rebuildBufferRangeIndex();
        segment_desc = new_segment_desc;
    }
    if (update_metadata) return updateLocalSegmentDesc();
    return 0;
}

int TransferMetadata::removeLocalMemoryBuffer(void *addr,
                                              bool update_metadata) {
    return removeLocalMemoryBuffer(
        addr, [](const BufferDesc &) { return true; }, update_metadata);
}

int TransferMetadata::removeLocalMemoryBuffer(
    void *addr, const std::function<bool(const BufferDesc &)> &pred,
    bool update_metadata) {
    bool addr_exist = false;
    {
        RWSpinlock::WriteGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Local segment descriptor not found";
            return ERR_METADATA;
        }
        auto &segment_desc = it->second;
        auto new_segment_desc = std::make_shared<SegmentDesc>(*segment_desc);
        for (auto iter = new_segment_desc->buffers.begin();
             iter != new_segment_desc->buffers.end(); ++iter) {
            if ((iter->addr == (uint64_t)addr
#ifdef USE_CXL
                 || (isCxlBuffer(*new_segment_desc, *iter) &&
                     (iter->offset + new_segment_desc->cxl_base_addr) ==
                         (uint64_t)addr)
#endif
                     ) &&
                pred(*iter)) {
                new_segment_desc->buffers.erase(iter);
                addr_exist = true;
                new_segment_desc->rebuildBufferRangeIndex();
                segment_desc = new_segment_desc;
                break;
            }
        }
    }
    if (addr_exist) {
        if (update_metadata) return updateLocalSegmentDesc();
        return 0;
    }
    return ERR_ADDRESS_NOT_REGISTERED;
}

int TransferMetadata::removeLocalMemoryBuffers(std::span<void *const> addrs,
                                               bool update_metadata) {
    return removeLocalMemoryBuffers(
        addrs, [](const BufferDesc &) { return true; }, update_metadata);
}

int TransferMetadata::removeLocalMemoryBuffers(
    std::span<void *const> addrs,
    const std::function<bool(const BufferDesc &)> &pred, bool update_metadata,
    std::vector<int> *results) {
    if (results) results->assign(addrs.size(), ERR_ADDRESS_NOT_REGISTERED);
    if (addrs.empty()) return 0;

    std::unordered_map<uint64_t, std::vector<size_t>> candidates;
    candidates.reserve(addrs.size());
    for (auto *addr : addrs) {
        candidates.try_emplace(reinterpret_cast<uint64_t>(addr));
    }

    constexpr int kMaxSnapshotRetries = 32;
    size_t removed_count = 0;
    bool committed = false;
    for (int attempt = 0; attempt < kMaxSnapshotRetries; ++attempt) {
        std::shared_ptr<SegmentDesc> snapshot;
        {
            RWSpinlock::ReadGuard guard(segment_lock_);
            auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
            if (it == segment_id_to_desc_map_.end() || !it->second) {
                LOG(ERROR) << "Local segment descriptor not found";
                return ERR_METADATA;
            }
            snapshot = it->second;
        }

        for (auto &[_, indices] : candidates) {
            indices.clear();
        }
        const auto &buffers = snapshot->buffers;
        // Collect indices in reverse order so each request can pop the
        // earliest matching entry, including repeated addresses.
        for (size_t i = buffers.size(); i > 0; --i) {
            const auto &buffer = buffers[i - 1];
            auto match = candidates.find(buffer.addr);
#ifdef USE_CXL
            auto alias = candidates.end();
            if (isCxlBuffer(*snapshot, buffer)) {
                alias =
                    candidates.find(buffer.offset + snapshot->cxl_base_addr);
            }
            if (match == candidates.end() && alias == candidates.end())
                continue;
#else
            if (match == candidates.end()) continue;
#endif
            if (!pred(buffer)) continue;
            if (match != candidates.end()) match->second.push_back(i - 1);
#ifdef USE_CXL
            if (alias != candidates.end() && alias != match)
                alias->second.push_back(i - 1);
#endif
        }

        std::vector<bool> erase(buffers.size(), false);
        std::vector<int> pending_results;
        if (results) {
            pending_results.assign(addrs.size(), ERR_ADDRESS_NOT_REGISTERED);
        }
        removed_count = 0;
        for (size_t i = 0; i < addrs.size(); ++i) {
            auto &indices = candidates.at(reinterpret_cast<uint64_t>(addrs[i]));
            // A CXL entry may already have been consumed via its other key.
            while (!indices.empty() && erase[indices.back()])
                indices.pop_back();
            if (indices.empty()) continue;
            erase[indices.back()] = true;
            indices.pop_back();
            ++removed_count;
            if (results) pending_results[i] = 0;
        }

        RWSpinlock::WriteGuard guard(segment_lock_);
        auto it = segment_id_to_desc_map_.find(LOCAL_SEGMENT_ID);
        if (it == segment_id_to_desc_map_.end() || !it->second) {
            LOG(ERROR) << "Local segment descriptor not found";
            return ERR_METADATA;
        }
        if (it->second != snapshot) {
            continue;
        }
        if (results) *results = std::move(pending_results);
        if (!removed_count) return ERR_ADDRESS_NOT_REGISTERED;
        auto new_segment_desc = std::make_shared<SegmentDesc>(*snapshot);
        const auto *first = new_segment_desc->buffers.data();
        std::erase_if(new_segment_desc->buffers, [&](const BufferDesc &buffer) {
            return erase[&buffer - first];
        });
        new_segment_desc->rebuildBufferRangeIndex();
        it->second = std::move(new_segment_desc);
        committed = true;
        break;
    }

    if (!committed) {
        LOG(ERROR) << "removeLocalMemoryBuffers exceeded retry budget due to "
                      "concurrent segment descriptor updates";
        return ERR_METADATA;
    }

    const int rc = update_metadata ? updateLocalSegmentDesc() : 0;
    return removed_count == addrs.size() ? rc : ERR_ADDRESS_NOT_REGISTERED;
}

int TransferMetadata::addRpcMetaEntry(const std::string &server_name,
                                      RpcMetaDesc &desc) {
    uint64_t published_version = 0;
    if (p2p_handshake_mode_) {
        desc.metadata_version = 0;
    } else {
        Json::Value existing;
        if (storage_plugin_->get(rpc_meta_prefix_ + server_name, existing) &&
            existing.isMember("metadata_version") &&
            existing["metadata_version"].isUInt64()) {
            published_version = existing["metadata_version"].asUInt64();
        }
        desc.metadata_version = nextWallTimeMetadataVersion(
            desc.metadata_version, published_version);
    }
    if (p2p_handshake_mode_) {
        local_rpc_meta_ = desc;
        local_rpc_meta_.sockfd = -1;  // The daemon owns the P2P reservation.
        handshake_plugin_->registerOnMetadataCallBack(
            [this](const Json::Value &peer, Json::Value &local) -> int {
                return receivePeerMetadata(peer, local);
            });
        handshake_plugin_->registerOnNotifyCallBack(
            [this](const Json::Value &peer, Json::Value &local) -> int {
                return receivePeerNotify(peer, local);
            });
        handshake_plugin_->registerOnProbeCallBack(
            [this](const Json::Value &peer, Json::Value &local) -> int {
                return receivePeerProbe(peer, local);
            });

        int rc = handshake_plugin_->startDaemon(desc.rpc_port,
                                                std::exchange(desc.sockfd, -1));
        if (rc != 0) {
            return rc;
        }

        return 0;
    }

    Json::Value rpcMetaJSON;
    rpcMetaJSON["ip_or_host_name"] = desc.ip_or_host_name;
    rpcMetaJSON["rpc_port"] = static_cast<Json::UInt>(desc.rpc_port);
    rpcMetaJSON["metadata_version"] =
        static_cast<Json::UInt64>(desc.metadata_version);
    const std::string key = rpc_meta_prefix_ + server_name;
    const auto set_result = storage_plugin_->setWithStatus(key, rpcMetaJSON);
    if (set_result == MetadataSetResult::kRpcMetaConflict) {
        LOG(WARNING) << "RPC metadata key already exists with a different "
                        "value for "
                     << server_name;
        return ERR_RPC_META_CONFLICT;
    }
    if (set_result != MetadataSetResult::kSuccess) {
        LOG(ERROR) << "Failed to set location of " << server_name;
        return ERR_METADATA;
    }
    published_rpc_meta_key_ = key;
    published_rpc_meta_keys_.insert(key);
    if (local_rpc_meta_.sockfd >= 0 && local_rpc_meta_.sockfd != desc.sockfd) {
        close(std::exchange(local_rpc_meta_.sockfd, -1));
    }
    local_rpc_meta_ = desc;
    desc.sockfd = -1;
    return 0;
}

int TransferMetadata::removeRpcMetaEntry(const std::string &server_name) {
    const std::string key = rpc_meta_prefix_ + server_name;
    if (p2p_handshake_mode_ || !published_rpc_meta_keys_.count(key)) {
        return 0;
    }
    if (!storage_plugin_->remove(key)) {
        LOG(ERROR) << "Failed to remove location of " << server_name;
        return ERR_METADATA;
    }
    published_rpc_meta_keys_.erase(key);
    if (published_rpc_meta_key_ == key) published_rpc_meta_key_.clear();
    return 0;
}

int TransferMetadata::rePublishRpcMetaEntry(const std::string &server_name) {
    if (p2p_handshake_mode_) {
        return 0;
    }
    const std::string full_key = rpc_meta_prefix_ + server_name;
    if (published_rpc_meta_key_ != full_key) return ERR_METADATA;

    Json::Value existing;
    uint64_t published_version = 0;
    if (storage_plugin_->get(full_key, existing)) {
        const bool existing_has_version =
            existing.isMember("metadata_version") &&
            existing["metadata_version"].isUInt64();
        if (existing_has_version) {
            published_version = existing["metadata_version"].asUInt64();
        }
        if (existing["ip_or_host_name"].asString() ==
                local_rpc_meta_.ip_or_host_name &&
            existing["rpc_port"].asUInt() == local_rpc_meta_.rpc_port &&
            existing_has_version) {
            local_rpc_meta_.metadata_version =
                std::max(local_rpc_meta_.metadata_version, published_version);
            return 0;
        }
    }

    LOG(INFO) << "Re-publishing RPC meta entry for " << server_name;
    local_rpc_meta_.metadata_version = nextWallTimeMetadataVersion(
        local_rpc_meta_.metadata_version, published_version);
    Json::Value rpcMetaJSON;
    rpcMetaJSON["ip_or_host_name"] = local_rpc_meta_.ip_or_host_name;
    rpcMetaJSON["rpc_port"] = static_cast<Json::UInt>(local_rpc_meta_.rpc_port);
    rpcMetaJSON["metadata_version"] =
        static_cast<Json::UInt64>(local_rpc_meta_.metadata_version);
    if (!storage_plugin_->set(full_key, rpcMetaJSON)) {
        LOG(ERROR) << "Failed to re-publish RPC meta entry for " << server_name;
        return ERR_METADATA;
    }
    return 0;
}

int TransferMetadata::getRpcMetaEntry(const std::string &server_name,
                                      RpcMetaDesc &desc) {
    return getRpcMetaEntryInternal(server_name, desc, false);
}

int TransferMetadata::getRpcMetaEntryInternal(const std::string &server_name,
                                              RpcMetaDesc &desc,
                                              bool force_update) {
    if (!force_update) {
        RWSpinlock::ReadGuard guard(rpc_meta_lock_);
        if (rpc_meta_map_.count(server_name)) {
            desc = rpc_meta_map_[server_name];
            return 0;
        }
    }
    RWSpinlock::WriteGuard guard(rpc_meta_lock_);
    std::optional<RpcMetaDesc> old_desc;
    if (auto iter = rpc_meta_map_.find(server_name);
        iter != rpc_meta_map_.end()) {
        old_desc = iter->second;
    }
    if (p2p_handshake_mode_) {
        auto [ip, port] = parseHostNameWithPort(server_name);
        desc.ip_or_host_name = ip;
        desc.rpc_port = port;
        desc.metadata_version = 0;
    } else {
        Json::Value rpcMetaJSON;
        if (!storage_plugin_->get(rpc_meta_prefix_ + server_name,
                                  rpcMetaJSON)) {
            LOG(ERROR) << "Failed to find location of " << server_name;
            return ERR_METADATA;
        }
        desc.ip_or_host_name = rpcMetaJSON["ip_or_host_name"].asString();
        desc.rpc_port = (uint16_t)rpcMetaJSON["rpc_port"].asUInt();
        if (rpcMetaJSON.isMember("metadata_version") &&
            rpcMetaJSON["metadata_version"].isUInt64()) {
            desc.metadata_version = rpcMetaJSON["metadata_version"].asUInt64();
        } else {
            desc.metadata_version = 0;
        }
    }
    if (!shouldInstallFetchedRpcMetaDesc(server_name, old_desc, desc)) {
        desc = *old_desc;
        return 0;
    }
    rpc_meta_map_[server_name] = desc;
    return 0;
}

int TransferMetadata::startHandshakeDaemon(
    OnReceiveHandShake on_receive_handshake, uint16_t listen_port, int sockfd) {
    if (!handshake_plugin_) {
        LOG(ERROR) << "startHandshakeDaemon: metadata handshake plugin is not "
                      "initialized";
        if (sockfd >= 0) {
            if (sockfd == local_rpc_meta_.sockfd) local_rpc_meta_.sockfd = -1;
            close(sockfd);
        }
        return ERR_METADATA;
    }
    handshake_plugin_->registerOnConnectionCallBack(
        [on_receive_handshake](const Json::Value &peer,
                               Json::Value &local) -> int {
            HandShakeDesc local_desc, peer_desc;
            if (TransferHandshakeUtil::decode(peer, peer_desc)) {
                local_desc.reply_msg = "Invalid handshake notify_rq_depth";
                local = TransferHandshakeUtil::encode(local_desc);
                return 0;
            }
            if (on_receive_handshake) {
                int ret = on_receive_handshake(peer_desc, local_desc);
                if (ret) {
                    if (local_desc.reply_msg.empty()) {
                        local_desc.reply_msg =
                            "Handshake callback failed: " + std::to_string(ret);
                    }
                    // The callback failure is a handshake-level rejection, not
                    // an RPC handler failure. Return a structured reply so the
                    // peer can report the rejection reason instead of seeing an
                    // empty/undecodable handshake response.
                    local = TransferHandshakeUtil::encode(local_desc);
                    return 0;
                }
            }
            local = TransferHandshakeUtil::encode(local_desc);
            return 0;
        });
    handshake_plugin_->registerOnNotifyCallBack(
        [this](const Json::Value &peer, Json::Value &local) -> int {
            return receivePeerNotify(peer, local);
        });
    handshake_plugin_->registerOnProbeCallBack(
        [this](const Json::Value &peer, Json::Value &local) -> int {
            return receivePeerProbe(peer, local);
        });

    // startDaemon consumes the descriptor, including on startup failure.
    // Clear our ownership before the call so teardown cannot close a reused fd.
    if (sockfd >= 0 && sockfd == local_rpc_meta_.sockfd) {
        local_rpc_meta_.sockfd = -1;
    }
    int rc = handshake_plugin_->startDaemon(listen_port, sockfd);
    if (rc != 0) {
        return rc;
    }
    return 0;
}

int TransferMetadata::sendHandshake(const std::string &peer_server_name,
                                    const HandShakeDesc &local_desc,
                                    HandShakeDesc &peer_desc) {
    RpcMetaDesc peer_location;
    if (getRpcMetaEntry(peer_server_name, peer_location)) {
        return ERR_METADATA;
    }
    auto local = TransferHandshakeUtil::encode(local_desc);
    Json::Value peer;
    int ret = handshake_plugin_->send(peer_location.ip_or_host_name,
                                      peer_location.rpc_port, local, peer);
    if (ret) return ret;
    if (TransferHandshakeUtil::decode(peer, peer_desc)) {
        LOG(ERROR) << "Handshake from " << peer_server_name
                   << " has invalid notify_rq_depth";
        return ERR_INVALID_ARGUMENT;
    }
    if (!peer_desc.reply_msg.empty()) {
        LOG(ERROR) << "Handshake rejected by " << peer_server_name << ": "
                   << peer_desc.reply_msg;
        return ERR_METADATA;
    }
    return 0;
}

int TransferMetadata::sendNotify(const std::string &peer_server_name,
                                 const NotifyDesc &local_desc,
                                 NotifyDesc &peer_desc) {
    RpcMetaDesc peer_location;
    if (getRpcMetaEntry(peer_server_name, peer_location)) {
        return ERR_METADATA;
    }
    auto local = TransferNotifyUtil::encode(local_desc);
    Json::Value peer;
    int ret = handshake_plugin_->sendNotify(
        peer_location.ip_or_host_name, peer_location.rpc_port, local, peer);
    if (ret) return ret;
    TransferNotifyUtil::decode(peer, peer_desc);
    if (peer_desc.notify_msg.empty()) {
        LOG(ERROR) << "Notify rejected by " << peer_server_name << ": "
                   << peer_desc.notify_msg;
        return ERR_METADATA;
    }
    return 0;
}

int TransferMetadata::sendProbe(const std::string &peer_server_name) {
    RpcMetaDesc peer_location;
    if (getRpcMetaEntry(peer_server_name, peer_location)) {
        return ERR_METADATA;
    }
    Json::Value local(Json::objectValue), peer;
    int ret = handshake_plugin_->sendProbe(peer_location.ip_or_host_name,
                                           peer_location.rpc_port, local, peer);
    if (ret) return ret;
    return 0;
}

}  // namespace mooncake
