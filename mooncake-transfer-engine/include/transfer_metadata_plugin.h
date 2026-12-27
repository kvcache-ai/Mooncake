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

#ifndef TRANSFER_METADATA_PLUGIN
#define TRANSFER_METADATA_PLUGIN

#include "transfer_metadata.h"

namespace mooncake {
enum class MetadataSetResult {
    kSuccess,
    kFailure,
    kRpcMetaConflict,
};

struct MetadataStoragePlugin {
    static std::shared_ptr<MetadataStoragePlugin> Create(
        const std::string &conn_string);

    MetadataStoragePlugin() {}
    virtual ~MetadataStoragePlugin() {}

    virtual bool get(const std::string &key, Json::Value &value) = 0;
    // Error-aware lookup: same contract as get() but reports whether a
    // non-found result is an authoritative key absence (kNotFound) or a
    // transient backend failure (kUnavailable). Plugins that can tell the
    // two apart (etcd key-absent response, Redis nil reply, HTTP 404 vs 5xx)
    // must override this; the default delegates to get() and maps any
    // failure to kUnavailable. Failing closed is deliberate: a plugin that
    // cannot distinguish absence from an outage must never report kNotFound,
    // because syncSegmentCache() would then evict a still-live cache entry
    // on a backend outage.
    virtual GetResult getWithStatus(const std::string &key,
                                    Json::Value &value) {
        return get(key, value) ? GetResult::kFound : GetResult::kUnavailable;
    }
    virtual bool set(const std::string &key, const Json::Value &value) = 0;
    virtual MetadataSetResult setWithStatus(const std::string &key,
                                            const Json::Value &value) {
        return set(key, value) ? MetadataSetResult::kSuccess
                               : MetadataSetResult::kFailure;
    }
    virtual bool remove(const std::string &key) = 0;
};

struct HandShakePlugin {
    static std::shared_ptr<HandShakePlugin> Create(
        const std::string &conn_string);

    HandShakePlugin() {}
    virtual ~HandShakePlugin() {}

    // When accept a new connection/metadata request, this function will be
    // called. The first param represents peer attributes, while the
    // second param represents local attributes.
    using OnReceiveCallBack =
        std::function<int(const Json::Value &, Json::Value &)>;

    // Consumes sockfd when nonnegative, including on failure or an already
    // running daemon. Passing the daemon's existing listener keeps it open.
    virtual int startDaemon(uint16_t listen_port, int sockfd) = 0;

    // Stop accepting new handshakes, wait for any in-flight callback to finish,
    // and release registered callbacks. Idempotent. P2P callers restarting
    // after stopDaemon() must re-register metadata callbacks (e.g. via
    // addRpcMetaEntry()) in addition to calling startHandshakeDaemon().
    virtual void stopDaemon() {}

    // Connect to peer endpoint, and wait for receiving
    // peer endpoint's attributes
    virtual int send(std::string ip_or_host_name, uint16_t rpc_port,
                     const Json::Value &local, Json::Value &peer) = 0;
    virtual int sendNotify(std::string ip_or_host_name, uint16_t rpc_port,
                           const Json::Value &local, Json::Value &peer) = 0;
    virtual int sendProbe(std::string ip_or_host_name, uint16_t rpc_port,
                          const Json::Value &local, Json::Value &peer) = 0;

    // Exchange metadata with remote peer.
    virtual int exchangeMetadata(std::string ip_or_host_name, uint16_t rpc_port,
                                 const Json::Value &local_metadata,
                                 Json::Value &peer_metadata) = 0;

    // Register callback function for receiving a new connection.
    virtual void registerOnConnectionCallBack(OnReceiveCallBack callback) = 0;

    // Register callback function for receiving metadata exchange request.
    virtual void registerOnMetadataCallBack(OnReceiveCallBack callback) = 0;

    // Register callback function for receiving metadata exchange request.
    virtual void registerOnNotifyCallBack(OnReceiveCallBack callback) = 0;

    // Register callback function for receiving liveness probe request.
    virtual void registerOnProbeCallBack(OnReceiveCallBack callback) = 0;
};

std::vector<std::string> findLocalIpAddresses();

uint16_t findAvailableTcpPort(int &sockfd, bool set_range = false);

}  // namespace mooncake

#endif  // TRANSFER_METADATA_PLUGIN
