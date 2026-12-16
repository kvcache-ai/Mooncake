#include "storage/distributed/valkey_efa_direct.h"

// Transfer Engine's runtime-loaded libfabric, before any <rdma/*.h>.
#include "transport/efa_transport/efa_fabric.h"

#include <glog/logging.h>

#include <cstring>
#include <iterator>

namespace mooncake {
namespace {

constexpr uint64_t kAccess =
    FI_REMOTE_READ | FI_REMOTE_WRITE | FI_READ | FI_WRITE;

}  // namespace

std::unique_ptr<ValkeyEfaDirectEndpoint> ValkeyEfaDirectEndpoint::Open(
    const std::string& device) {
    std::string error;
    if (!loadLibfabric(&error)) {
        LOG(ERROR) << "Valkey efa-direct: libfabric unavailable: " << error;
        return nullptr;
    }
    fi_info* hints = fi_allocinfo();
    if (!hints) return nullptr;
    // What valkey-large-object's own efa-direct peers ask for.
    hints->caps =
        FI_MSG | FI_RMA | FI_READ | FI_WRITE | FI_REMOTE_READ | FI_REMOTE_WRITE;
    hints->ep_attr->type = FI_EP_RDM;
    hints->domain_attr->mr_mode =
        FI_MR_LOCAL | FI_MR_ALLOCATED | FI_MR_PROV_KEY | FI_MR_VIRT_ADDR;
    hints->mode = FI_CONTEXT | FI_CONTEXT2;
    hints->fabric_attr->prov_name = strdup("efa");
    hints->fabric_attr->name = strdup("efa-direct");
    fi_info* list = nullptr;
    int rc = fi_getinfo(kEfaRequiredFabricVersion, nullptr, nullptr, 0, hints,
                        &list);
    fi_freeinfo(hints);
    if (rc != 0 || !list) {
        LOG(ERROR) << "Valkey efa-direct: no efa-direct fabric with RDMA read "
                      "and write ("
                   << fi_strerror(-rc)
                   << "); it needs an EFA device with RDMA write support";
        return nullptr;
    }

    // Domains are named <device>-rdm.
    fi_info* chosen = nullptr;
    for (fi_info* cur = list; cur; cur = cur->next) {
        const std::string name =
            cur->domain_attr->name ? cur->domain_attr->name : "";
        if (device.empty() || name == device || name == device + "-rdm") {
            chosen = cur;
            break;
        }
    }
    if (!chosen) {
        LOG(ERROR) << "Valkey efa-direct: no EFA device named " << device;
        fi_freeinfo(list);
        return nullptr;
    }

    std::unique_ptr<ValkeyEfaDirectEndpoint> endpoint(
        new ValkeyEfaDirectEndpoint());
    endpoint->info_ = fi_dupinfo(chosen);
    fi_freeinfo(list);
    endpoint->device_ = endpoint->info_->domain_attr->name;
    auto fail = [&](const char* what, int code) {
        LOG(ERROR) << "Valkey efa-direct: " << what << " on "
                   << endpoint->device_ << " failed: " << fi_strerror(-code);
        return nullptr;
    };
    auto& e = *endpoint;
    if ((rc = fi_fabric(e.info_->fabric_attr, &e.fabric_, nullptr)))
        return fail("fi_fabric", rc);
    if ((rc = fi_domain(e.fabric_, e.info_, &e.domain_, nullptr)))
        return fail("fi_domain", rc);
    fi_av_attr av_attr{};
    av_attr.type = FI_AV_MAP;
    if ((rc = fi_av_open(e.domain_, &av_attr, &e.av_, nullptr)))
        return fail("fi_av_open", rc);
    fi_cq_attr cq_attr{};
    cq_attr.format = FI_CQ_FORMAT_CONTEXT;
    if ((rc = fi_cq_open(e.domain_, &cq_attr, &e.cq_, nullptr)))
        return fail("fi_cq_open", rc);
    if ((rc = fi_endpoint(e.domain_, e.info_, &e.ep_, nullptr)))
        return fail("fi_endpoint", rc);
    if ((rc = fi_ep_bind(e.ep_, &e.av_->fid, 0)))
        return fail("fi_ep_bind(av)", rc);
    if ((rc = fi_ep_bind(e.ep_, &e.cq_->fid, FI_TRANSMIT | FI_RECV)))
        return fail("fi_ep_bind(cq)", rc);
    if ((rc = fi_enable(e.ep_))) return fail("fi_enable", rc);
    char address[64];
    size_t length = sizeof(address);
    if ((rc = fi_getname(&e.ep_->fid, address, &length)))
        return fail("fi_getname", rc);
    e.address_.assign(address, length);
    LOG(INFO) << "Valkey efa-direct endpoint open on " << e.device_;
    return endpoint;
}

ValkeyEfaDirectEndpoint::~ValkeyEfaDirectEndpoint() {
    for (auto& [base, registration] : registrations_) {
        fi_close(&registration.mr->fid);
    }
    if (ep_) fi_close(&ep_->fid);
    if (cq_) fi_close(&cq_->fid);
    if (av_) fi_close(&av_->fid);
    if (domain_) fi_close(&domain_->fid);
    if (fabric_) fi_close(&fabric_->fid);
    if (info_) fi_freeinfo(info_);
}

bool ValkeyEfaDirectEndpoint::AddPeer(const std::string& address) {
    std::lock_guard<std::mutex> lock(peers_mutex_);
    if (peers_.count(address)) return true;
    fi_addr_t peer = FI_ADDR_UNSPEC;
    if (fi_av_insert(av_, address.data(), 1, &peer, 0, nullptr) != 1) {
        LOG(ERROR) << "Valkey efa-direct: fi_av_insert of a server address "
                      "failed";
        return false;
    }
    peers_.insert(address);
    return true;
}

bool ValkeyEfaDirectEndpoint::Register(void* base, size_t size) {
    if (!base || size == 0) return false;
    std::unique_lock<std::shared_mutex> lock(registrations_mutex_);
    const auto start = reinterpret_cast<uintptr_t>(base);
    if (registrations_.count(start)) return true;
    fid_mr* mr = nullptr;
    const int rc =
        fi_mr_reg(domain_, base, size, kAccess, 0, 0, 0, &mr, nullptr);
    if (rc != 0) {
        LOG(WARNING) << "Valkey efa-direct: registering " << size
                     << " bytes at " << base << " failed (" << fi_strerror(-rc)
                     << "); requests on it use TCP";
        return false;
    }
    registrations_.emplace(start, Registration{size, mr, fi_mr_key(mr)});
    VLOG(1) << "Valkey efa-direct: registered " << size << " bytes at " << base;
    return true;
}

void ValkeyEfaDirectEndpoint::Unregister(void* base) {
    std::unique_lock<std::shared_mutex> lock(registrations_mutex_);
    auto it = registrations_.find(reinterpret_cast<uintptr_t>(base));
    if (it == registrations_.end()) return;
    fi_close(&it->second.mr->fid);
    registrations_.erase(it);
}

std::optional<uint64_t> ValkeyEfaDirectEndpoint::KeyFor(const void* addr,
                                                        size_t len) const {
    const auto start = reinterpret_cast<uintptr_t>(addr);
    std::shared_lock<std::shared_mutex> lock(registrations_mutex_);
    auto it = registrations_.upper_bound(start);
    if (it == registrations_.begin()) return std::nullopt;
    --it;
    if (start + len > it->first + it->second.size) return std::nullopt;
    return it->second.key;
}

}  // namespace mooncake
