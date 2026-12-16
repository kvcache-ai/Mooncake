#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>

struct fi_info;
struct fid_fabric;
struct fid_domain;
struct fid_av;
struct fid_cq;
struct fid_ep;
struct fid_mr;

namespace mooncake {

/**
 * @brief A passive libfabric efa-direct endpoint that a valkey-large-object
 * server reads and writes with one-sided RDMA (BLOB.RDMA_SET / BLOB.RDMA_GET),
 * as Amazon ElastiCache distributed KV caching does.
 *
 * This side posts no operations. It holds an address the server learns from
 * BLOB.RDMA_HELLO, the server addresses from the HELLO reply (efa-direct only
 * accepts RMA from peers in its address vector), and memory registrations
 * whose keys travel with each request. One endpoint serves every connection:
 * the server accepts the same address from many connections.
 *
 * Thread-safe.
 */
class ValkeyEfaDirectEndpoint {
   public:
    // Opens an endpoint on `device` (e.g. rdmap159s0), or on the first
    // efa-direct device when empty. Returns null, logged, on failure.
    static std::unique_ptr<ValkeyEfaDirectEndpoint> Open(
        const std::string& device);
    ~ValkeyEfaDirectEndpoint();
    ValkeyEfaDirectEndpoint(const ValkeyEfaDirectEndpoint&) = delete;
    ValkeyEfaDirectEndpoint& operator=(const ValkeyEfaDirectEndpoint&) = delete;

    // The endpoint's fabric address (raw bytes, as fi_getname returns it).
    const std::string& Address() const { return address_; }
    const std::string& Device() const { return device_; }

    // Accepts RMA from the server at `address` (raw bytes).
    bool AddPeer(const std::string& address);

    // Registers [base, base + size) for remote read and write. A range already
    // registered at `base` is kept.
    bool Register(void* base, size_t size);
    // Drops the registration at `base`; the memory must not be in flight.
    void Unregister(void* base);
    // The key of the registration that holds [addr, addr + len), if any.
    std::optional<uint64_t> KeyFor(const void* addr, size_t len) const;

   private:
    ValkeyEfaDirectEndpoint() = default;

    struct Registration {
        size_t size;
        fid_mr* mr;
        uint64_t key;
    };

    fi_info* info_ = nullptr;
    fid_fabric* fabric_ = nullptr;
    fid_domain* domain_ = nullptr;
    fid_av* av_ = nullptr;
    fid_cq* cq_ = nullptr;
    fid_ep* ep_ = nullptr;
    std::string address_;
    std::string device_;

    std::mutex peers_mutex_;
    std::set<std::string> peers_;

    mutable std::shared_mutex registrations_mutex_;
    std::map<uintptr_t, Registration> registrations_;  // by base address
};

}  // namespace mooncake
