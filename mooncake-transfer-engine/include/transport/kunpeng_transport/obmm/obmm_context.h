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

#ifndef OBMM_CONTEXT_H
#define OBMM_CONTEXT_H

#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "transport/kunpeng_transport/ub_context.h"
#include "transport/kunpeng_transport/ub_endpoint.h"

namespace mooncake {

// One mmap of an OBMM shared-memory device (/dev/obmm_shmdev*). Mappings are
// shared so a slice that is copying keeps its mapping alive even if the
// resolve cache replaces it after the exporter re-exports.
struct ObmmMapping {
    // Identifies the device node behind a path, so a node the deployment
    // replaced at the same path is not mistaken for the mapped one.
    struct Identity {
        uint64_t dev = 0;
        uint64_t ino = 0;
        uint64_t rdev = 0;
        bool operator==(const Identity&) const = default;
    };

    ObmmMapping(std::string path, Identity identity, void* base, size_t size);
    ~ObmmMapping();
    ObmmMapping(const ObmmMapping&) = delete;
    ObmmMapping& operator=(const ObmmMapping&) = delete;

    const std::string path;
    const Identity identity;
    void* const base;
    const size_t size;
};

// Remote-access token published in BufferDesc::tseg for a buffer that lies
// inside a local OBMM device mapping: "obmm:<device path>:<offset in device>".
struct ObmmSegmentToken {
    std::string device;
    uint64_t offset = 0;

    std::string encode() const;
    static std::optional<ObmmSegmentToken> parse(const std::string& token);
};

// (exporting host, exporting device) -> local mirror device, provided by the
// deployment that imported the peer memory.
class ObmmPeerMap {
   public:
    // "host:/dev/a=/dev/b,host2:/dev/c=/dev/d".
    static std::optional<ObmmPeerMap> parseInline(const std::string& spec);
    // {"exporting host": {"exporting device": {"reader host": "mirror"}}},
    // keeping only the rows whose reader is local_host.
    static std::optional<ObmmPeerMap> parseJson(const std::string& json,
                                                const std::string& local_host);
    // MC_UB_OBMM_PEER_MAP, else the file named by MC_UB_OBMM_PEER_MAP_FILE.
    static std::optional<ObmmPeerMap> fromEnv(const std::string& local_host);

    std::optional<std::string> mirrorFor(const std::string& host,
                                         const std::string& device) const;
    size_t size() const { return map_.size(); }

   private:
    std::map<std::pair<std::string, std::string>, std::string> map_;
};

// Copies large transfers on a fixed set of worker threads.
class ObmmCopyPool {
   public:
    explicit ObmmCopyPool(size_t threads);
    ~ObmmCopyPool();

    size_t threads() const { return workers_.size() + 1; }
    // Splits [src, src+len) into one part per thread; the caller copies one
    // part and waits for the rest.
    void copy(void* dst, const void* src, size_t len);

   private:
    struct Job {
        char* dst;
        const char* src;
        size_t len;
        size_t parts;
        size_t next_part = 1;
        size_t pending = 0;
    };
    static void copyPart(const Job& job, size_t part);
    void worker();

    std::mutex mutex_;
    std::condition_variable work_cv_;
    std::condition_variable done_cv_;
    std::mutex submit_mutex_;
    Job* job_ = nullptr;
    bool stop_ = false;
    std::vector<std::thread> workers_;
};

// UbContext for the OBMM load/store backend. Exported memory is reached with
// CPU copies: a device of the same host is mapped directly and a peer device
// through the local mirror device the deployment imported. Copies complete
// inside submitPostSend(), so no completion queue or worker pool is involved.
class ObmmContext : public UbContext {
   public:
    using SegmentID = Transport::SegmentID;

    // device_name is the local exported device, e.g. /dev/obmm_shmdev1.
    ObmmContext(UbTransport& engine, const std::string& device_name,
                int max_endpoints);
    ~ObmmContext() override;

    int buildLocalBufferDesc(uint64_t addr,
                             UbTransport::BufferDesc& buffer_desc) override;
    void* localSegWithIndex(unsigned value) override;
    std::shared_ptr<UbEndPoint> makeEndpoint() override;

    int registerMemoryRegion(uint64_t va, size_t length) override;
    int unregisterMemoryRegion(uint64_t va) override;
    int doProcessContextEvents() override { return 0; }
    void* retrieveRemoteSeg(const std::string&) override { return nullptr; }
    int openDevice(const std::string&, uint8_t, int&) override { return 0; }
    int poll(int, Transport::Slice**, int& num_failed,
             std::unordered_map<volatile int*, int>&, int) override {
        num_failed = 0;
        return 0;
    }
    volatile int* outstandingCount(int) override { return &outstanding_; }
    int jfcCount() override { return 0; }
    int submitPostSend(
        const std::vector<Transport::Slice*>& slice_list) override;
    int getAsyncFd() override { return -1; }
    std::string getEid() override;
    std::string toString() override;

    // A segment published by the OBMM backend: its devices carry an "obmm:"
    // eid (see getEid()), which no URMA device has.
    static bool isObmmSegment(const UbTransport::SegmentDesc& desc);
    // A handshake sent or answered by the OBMM backend: its payload names the
    // backend. URMA leaves the payload empty, and so do older peers.
    static bool isObmmHandshake(const TransferMetadata::HandShakeDesc& desc);

    // Passive side of the mirror check: confirms that the device a peer
    // reaches through its mirror is the one this process exports, and
    // reports that device's size. The caller has already matched backends.
    int onHandshake(const TransferMetadata::HandShakeDesc& peer_desc,
                    TransferMetadata::HandShakeDesc& local_desc);

   private:
    int construct(GlobalConfig& config) override;
    int deconstruct() override;

    struct LocalRegion {
        uint64_t va;
        size_t length;
        uint32_t index;
        // Offset of the region in the exported device, if it lies in a
        // mapping of that device; peers can reach only such regions.
        std::optional<uint64_t> device_offset;
    };
    struct Resolved {
        std::shared_ptr<ObmmMapping> mapping;
        uint64_t buffer_addr;
        uint64_t device_offset;
        uint64_t length;
    };
    // Resolved buffers of one target, valid while the metadata cache still
    // holds the descriptor they were built from.
    struct ResolvedSegment {
        std::shared_ptr<const UbTransport::SegmentDesc> source;
        std::vector<Resolved> buffers;
    };

    // Where [va, va+length) lies in the exported device, found from the
    // process's mappings, so memory mapped by anyone (the UB allocator that
    // Store uses, or a test) is recognized, not only own_.
    std::optional<uint64_t> deviceOffsetOf(uint64_t va, size_t length) const;
    // Caller holds region_mutex_.
    bool isRegisteredLocked(uint64_t addr, size_t length) const;
    std::shared_ptr<ObmmMapping> mapDevice(const std::string& path,
                                           uint64_t size_override);
    std::shared_ptr<ObmmMapping> sharedMapping(const std::string& path);
    // The resolved buffers of a target, rebuilt when the metadata cache holds
    // a newer descriptor. Returns nullptr and sets `error` on failure.
    std::shared_ptr<const ResolvedSegment> resolveSegment(SegmentID target_id,
                                                          bool force,
                                                          std::string& error);
    // Copies one slice against a resolved target (nullptr for the local
    // segment); returns 0 or an ERR_* code. Caller holds region_mutex_.
    int copySliceLocked(Transport::Slice* slice, const ResolvedSegment* target);
    std::optional<ResolvedSegment> buildResolved(
        std::shared_ptr<UbTransport::SegmentDesc> desc, std::string& error);
    // Asks the exporter of `device` whether it still exports it and checks
    // that `mirror` has that device's size. Returns false and sets `error`
    // when the peer rejects, cannot be reached, or the sizes differ.
    bool verifyMirror(const std::string& server_name, const std::string& device,
                      const ObmmMapping& mirror, std::string& error);
    static std::string hostOf(const std::string& server_name);

    std::shared_ptr<ObmmMapping> own_;
    // Full size of the exported device, which a mirror of it also has;
    // own_->size may be smaller when MC_UB_OBMM_DEV_SIZE caps it.
    uint64_t exported_size_ = 0;
    std::optional<ObmmPeerMap> peer_map_;
    std::unique_ptr<ObmmCopyPool> copy_pool_;
    size_t parallel_threshold_ = 0;
    std::string local_host_;

    mutable std::shared_mutex region_mutex_;
    std::vector<LocalRegion> regions_;
    std::vector<uint64_t> region_tags_;

    std::mutex mapping_mutex_;
    std::unordered_map<std::string, std::weak_ptr<ObmmMapping>> mappings_;

    std::shared_mutex resolve_mutex_;
    std::unordered_map<SegmentID, std::shared_ptr<const ResolvedSegment>>
        resolved_;

    int outstanding_ = 0;
};

// Connectionless: an OBMM transfer is a CPU copy and has no queue pair.
class ObmmEndPoint : public UbEndPoint {
   public:
    int construct(GlobalConfig&) override {
        status_ = CONNECTED;
        return 0;
    }
    int deconstruct() override { return 0; }
    void setPeerNicPath(const std::string& peer_nic_path) override {
        peer_nic_path_ = peer_nic_path;
    }
    int setupConnectionsByActive() override { return 0; }
    int setupConnectionsByPassive(const HandShakeDesc&,
                                  HandShakeDesc&) override {
        return 0;
    }
    bool hasOutstandingSlice() const override { return false; }
    int submitPostSend(std::vector<Transport::Slice*>&,
                       std::vector<Transport::Slice*>&) override {
        return 0;
    }
    const std::string toString() const override {
        return "ObmmEndPoint(" + peer_nic_path_ + ")";
    }

   private:
    void disconnectUnlocked() override {}
};

}  // namespace mooncake

#endif  // OBMM_CONTEXT_H
