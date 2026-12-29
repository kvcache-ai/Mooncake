#include "collective_local_sync.h"

#include <cstddef>
#include <glog/logging.h>

#if defined(__linux__)
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <chrono>
#include <string>
#include <utility>

#include "shared_segment/host_memfd.h"
#endif

namespace mooncake {

#if defined(__linux__)
namespace {

static_assert(std::atomic_ref<uint64_t>::is_always_lock_free);
static_assert(std::atomic_ref<uint32_t>::is_always_lock_free);
constexpr uint64_t kInboxMagic = 0x4d43504753594e43ULL;  // MCPGSYNC

size_t inboxBytes() {
    const long page = sysconf(_SC_PAGESIZE);
    if (page <= 0) return 0;
    return (sizeof(LocalFlagInbox) + page - 1) / page * page;
}

// ParseLocalHandle checks the boot id and inode. Accept only the exact
// /proc/<pid>/fd/<number> form emitted by ExportHandle.
bool parseHandle(const std::string& handle, host_memfd::ParsedHandle& parsed) {
    if (!host_memfd::ParseLocalHandle(handle, parsed) || parsed.owner_pid <= 0)
        return false;
    const auto prefix = "/proc/" + std::to_string(parsed.owner_pid) + "/fd/";
    return parsed.path.starts_with(prefix) &&
           parsed.path.size() > prefix.size() &&
           parsed.path.find_first_not_of("0123456789", prefix.size()) ==
               std::string::npos &&
           handle == parsed.path + ":" + std::to_string(parsed.inode) + ":" +
                         parsed.boot_id;
}

}  // namespace

struct CollectiveLocalSync::Mapping {
    int fd = -1;
    size_t bytes = 0;
    LocalFlagInbox* inbox = nullptr;

    ~Mapping() {
        if (inbox) munmap(inbox, bytes);
        if (fd >= 0) close(fd);
    }

    bool map(size_t size) {
        void* addr =
            mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (addr == MAP_FAILED) return false;
        host_memfd::AdviseDontFork(addr, size);
        bytes = size;
        inbox = static_cast<LocalFlagInbox*>(addr);
        return true;
    }

    bool openPeer(const CollectiveLocalSyncEndpoint& endpoint,
                  size_t required) {
        host_memfd::ParsedHandle parsed;
        if (!parseHandle(endpoint.handle, parsed)) return false;
        fd = open(parsed.path.c_str(), O_RDWR | O_CLOEXEC);
        struct stat st{};
        if (fd < 0 || fstat(fd, &st) != 0 || st.st_ino != parsed.inode ||
            st.st_size < static_cast<off_t>(required) ||
            static_cast<uint64_t>(st.st_size) != endpoint.region_bytes ||
            !map(required)) {
            return false;
        }
        return std::atomic_ref(inbox->magic).load(std::memory_order_acquire) ==
                   kInboxMagic &&
               std::atomic_ref(inbox->version)
                       .load(std::memory_order_acquire) == endpoint.version &&
               std::atomic_ref(inbox->instance_id)
                       .load(std::memory_order_acquire) == endpoint.instance_id;
    }
};
#else
struct CollectiveLocalSync::Mapping {};
#endif

CollectiveLocalSync::CollectiveLocalSync() = default;
CollectiveLocalSync::~CollectiveLocalSync() = default;

void CollectiveLocalSync::initialize(InGroupRank self) {
#if defined(__linux__)
    if (owner_ || self < 0 || static_cast<uint32_t>(self) >= kMaxNumRanks)
        return;
    const size_t bytes = inboxBytes();
    auto owner = std::make_unique<Mapping>();
    owner->fd = host_memfd::CreateAnonymousMemFd();
    if (!bytes || host_memfd::LocalBootId().empty() || owner->fd < 0 ||
        ftruncate(owner->fd, static_cast<off_t>(bytes)) != 0 ||
        !owner->map(bytes)) {
        LOG(WARNING) << "[PG] Cannot create local sync inbox for rank " << self
                     << "; collective flags use Transfer Engine";
        return;
    }
    CollectiveLocalSyncEndpoint endpoint;
    endpoint.handle = host_memfd::ExportHandle(owner->fd);
    host_memfd::ParsedHandle parsed;
    if (!parseHandle(endpoint.handle, parsed)) {
        LOG(WARNING) << "[PG] Cannot export local sync inbox for rank " << self
                     << "; collective flags use Transfer Engine";
        return;
    }
    endpoint.region_bytes = bytes;
    // As for an Agent session, distinguish allocations even across PID reuse.
    static std::atomic<uint64_t> next_instance{1};
    const auto now =
        std::chrono::steady_clock::now().time_since_epoch().count();
    endpoint.instance_id =
        (uint64_t(getpid()) << 32) ^ uint64_t(now) ^
        next_instance.fetch_add(1, std::memory_order_relaxed);
    if (!endpoint.instance_id) endpoint.instance_id = 1;

    // Value-initialize every flag before publishing the header.
    inbox_ = std::construct_at(owner->inbox);
    inbox_->version = endpoint.version;
    inbox_->instance_id = endpoint.instance_id;
    std::atomic_ref(inbox_->magic)
        .store(kInboxMagic, std::memory_order_release);
    owner_ = std::move(owner);
    endpoint_ = std::move(endpoint);
    self_ = self;
#else
    LOG(WARNING) << "[PG] Local sync is unavailable on this host; rank " << self
                 << " uses Transfer Engine for collective flags";
#endif
}

void CollectiveLocalSync::updatePeers(
    const GroupView& view, const std::vector<uint64_t>& rank_epochs) {
    if (!hasLocalInbox()) return;
    // Founders are Active at registration, before publishing their endpoints.
    // BootstrapSyncing is the first view with all those endpoints. Never
    // add a route later, even if an import failed or a peer came back.
    if (!bound_ && (view.status != GroupStatus::BootstrapSyncing ||
                    static_cast<size_t>(self_) >= view.rank_order.size() ||
                    !view.members[view.rank_order[self_]].isActive())) {
        return;
    }
    for (size_t slot = 0; slot < view.rank_order.size(); ++slot) {
        const auto global = view.rank_order[slot];
        const auto& member = view.members[global];
        const auto& ep = member.endpoint;
        auto& peer = peers_[slot];
        if (!bound_) {
            if (member.isActive() && ep) {
                peer.founding_seen = true;
                peer.founding_instance_id =
                    ep->collective_local_sync
                        ? ep->collective_local_sync->instance_id
                        : 0;
                peer.founding_recv_sync = ep->recv_sync[0];
            }
        } else if (ep && peer.founding_seen) {
            const uint64_t current_id =
                ep->collective_local_sync
                    ? ep->collective_local_sync->instance_id
                    : 0;
            if (current_id != peer.founding_instance_id ||
                ep->recv_sync[0] != peer.founding_recv_sync) {
                replaced_mask_.fetch_or(uint64_t{1} << slot,
                                        std::memory_order_release);
            }
        }
        if (!member.isActive() || !ep || !ep->collective_local_sync) {
            invalidatePeer(slot);
        } else if (!bound_) {
            bindPeer(slot, ep->endpoint_epoch, rank_epochs[global],
                     *ep->collective_local_sync);
        } else if (!canPublish(slot, ep->endpoint_epoch, rank_epochs[global])) {
            invalidatePeer(slot);
        }
    }
    bound_ = true;
}

bool CollectiveLocalSync::bindPeer(
    InGroupRank peer, uint64_t endpoint_epoch, uint64_t rank_epoch,
    const CollectiveLocalSyncEndpoint& endpoint) {
#if defined(__linux__)
    if (peer < 0 || static_cast<uint32_t>(peer) >= kMaxNumRanks ||
        !hasLocalInbox() || endpoint.version != endpoint_->version ||
        !endpoint.instance_id || peers_[peer].inbox) {
        return false;
    }
    auto& slot = peers_[peer];
    if (peer == self_) {
        if (endpoint != *endpoint_) return false;
        slot.inbox = inbox_;
    } else {
        auto mapping = std::make_unique<Mapping>();
        if (!mapping->openPeer(endpoint, owner_->bytes)) {
            VLOG(1) << "[PG] Cannot map local sync inbox for in-group rank "
                    << peer << "; its flags use Transfer Engine";
            return false;
        }
        slot.inbox = mapping->inbox;
        slot.imported = std::move(mapping);
        LOG(INFO) << "[PG] Collective flags for same-host in-group rank "
                  << peer << " use local sync";
    }
    slot.endpoint_epoch = endpoint_epoch;
    slot.rank_epoch = rank_epoch;
    slot.active.store(true, std::memory_order_release);
    return true;
#else
    (void)peer;
    (void)endpoint_epoch;
    (void)rank_epoch;
    (void)endpoint;
    return false;
#endif
}

void CollectiveLocalSync::recordSent(uint64_t local, uint64_t te) {
    if (local)
        counters_.local_flags_sent.fetch_add(local, std::memory_order_relaxed);
    if (te) counters_.te_flags_sent.fetch_add(te, std::memory_order_relaxed);
}

void CollectiveLocalSync::recordReceived(uint64_t local, uint64_t te) {
    if (local)
        counters_.local_flags_received.fetch_add(local,
                                                 std::memory_order_relaxed);
    if (te)
        counters_.te_flags_received.fetch_add(te, std::memory_order_relaxed);
}

}  // namespace mooncake
