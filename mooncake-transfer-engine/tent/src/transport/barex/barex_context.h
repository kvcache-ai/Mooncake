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

#pragma once

#include <condition_variable>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <span>
#include <tuple>
#include <vector>

#include <accl/barex/barex.h>
#include <accl/barex/xconfig_util.h>
#include <accl/barex/xconnector.h>
#include <accl/barex/xcontext.h>
#include <accl/barex/xlistener.h>
#include <accl/barex/xsimple_mempool.h>
#include <accl/barex/xthreadpool.h>
#include <accl/barex/xtimer.h>

#include "tent/runtime/transport.h"
#include "tent/transport/barex/barex_attrs.h"
#include "tent/transport/barex/barex_task.h"

namespace mooncake::tent {

// SDK objects have to be stopped in dependency order, including on partial
// initialization. Keep the pool alive until the engine unregisters memory.
class BarexContext {
   public:
    using Channel = std::shared_ptr<accl::barex::XChannel>;
    using Payload = std::vector<accl::barex::rw_memp_t>;

    struct Registration {
        uint64_t base;
        uint64_t length;
        accl::barex::device_type type;
        int device;
        size_t endpoint;
        std::vector<uint32_t> lkeys;
        std::vector<accl::barex::memp_t> regions;
        std::shared_ptr<barex::ProgressGate> progress;
    };

    struct Route {
        std::shared_ptr<Registration> local;
        barex::Peer peer;
        Channel channel;
        Channel secondary;
        size_t count = 0;
    };

    // The SDK requires all Connect and post calls to exit before shutdown.
    // Guard the duration of a submit without holding a mutex across SDK I/O.
    class Submission {
       public:
        explicit Submission(BarexContext& context);
        ~Submission();
        Submission(const Submission&) = delete;
        Submission& operator=(const Submission&) = delete;
        explicit operator bool() const { return active_; }

       private:
        BarexContext& context_;
        bool active_;
    };

    ~BarexContext();
    Status start(const Config& config,
                 std::shared_ptr<ControlService> metadata);
    Status quiesce();

    Status add(BufferDesc& desc, Permission permission);
    Status remove(BufferDesc& desc, bool quarantine_only = false);
    bool tracks(const BufferDesc& desc) const;
    bool quarantined(const BufferDesc& desc) const;
    Status resolve(std::span<const Request> requests, Payload& payload,
                   Route& route, const Route* previous);

   private:
    struct Buffer {
        uint64_t length;
        // Empty while registration or deregistration is in progress.
        std::shared_ptr<Registration> registration;
        bool quarantined = false;
    };

    struct Connection {
        std::promise<Channel> promise;
        std::shared_future<Channel> ready = promise.get_future().share();
    };

    // An endpoint owns a single NIC and advertises its own listening port.
    // The peer therefore needs no knowledge of this host's GPU mapping.
    struct Endpoint {
        using Key = std::tuple<std::string, uint16_t, int>;
        Status start(accl::barex::XDevice* device, const std::string& ip,
                     uint16_t port);
        bool drain();
        void close(const Channel& channel);
        barex::Peer local;
        std::shared_ptr<barex::ProgressGate> progress =
            std::make_shared<barex::ProgressGate>();
        std::unique_ptr<accl::barex::XSimpleMempool> pool;
        std::unique_ptr<accl::barex::XThreadpool> threads;
        std::unique_ptr<accl::barex::XContext> server, client;
        std::unique_ptr<accl::barex::XListener> listener;
        std::unique_ptr<accl::barex::XConnector> connector;
        // Channels belong to the endpoint. GPU ordinals identify its lanes.
        std::vector<int> lanes;
        std::map<Key, std::shared_ptr<Connection>> channels;
    };

    void drain();
    Status connect(const Registration& local, const barex::Peer& peer, int lane,
                   Channel& out);
    bool release(Registration& reg);
    void finishRemoval(std::shared_ptr<Registration> reg, bool complete);

    std::shared_ptr<ControlService> metadata_;
    std::vector<std::unique_ptr<Endpoint>> endpoints_;
    std::map<int, size_t> gpu_to_endpoint_;
    std::once_flag shutdown_;
    Status drain_status_;

    // Guards admission, channel slots and buffer reservations. SDK callbacks
    // only touch the objects they own, never this mutex or the context.
    mutable std::mutex mutex_;
    std::condition_variable idle_;
    bool accepting_ = false;
    size_t submissions_ = 0;
    std::map<uint64_t, Buffer> buffers_;
    std::vector<std::pair<size_t, Channel>> retired_;
};

}  // namespace mooncake::tent
