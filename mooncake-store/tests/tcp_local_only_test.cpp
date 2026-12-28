// Classic TCP must not publish buffers registered with
// remote_accessible=false. The TE arm checks both a public and a local-only
// buffer from a peer engine. The Store arm checks a DummyClient buffer that
// RealClient maps and registers local-only while another buffer stays public.
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/mman.h>
#include <unistd.h>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include <algorithm>
#include <chrono>
#include <cstring>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common/network.h"
#include "dummy_client.h"
#include "real_client.h"
#include "test_server_helpers.h"
#include "transfer_engine.h"

namespace mooncake {
namespace testing {

static void RegisterRpcHandlers(coro_rpc::coro_rpc_server &server,
                                RealClient &rc) {
    server.register_handler<&RealClient::service_ready_internal>(&rc);
    server.register_handler<&RealClient::ping>(&rc);
    server.register_handler<&RealClient::map_shm_internal>(&rc);
    server.register_handler<&RealClient::unmap_shm_internal>(&rc);
    server.register_handler<&RealClient::unregister_shm_buffer_internal>(&rc);
    server.register_handler<&RealClient::put_dummy_helper>(&rc);
    server.register_handler<&RealClient::remove_internal>(&rc);
    server.register_handler<&RealClient::isExist_internal>(&rc);
    server.register_handler<&RealClient::getSize_internal>(&rc);
    server.register_handler<&RealClient::batch_get_into_dummy_helper>(&rc);
    server.register_handler<&RealClient::batch_put_from_dummy_helper>(&rc);
    server.register_handler<&RealClient::allocate_buffer_dummy>(&rc);
    server.register_handler<&RealClient::get_replica_desc>(&rc);
}

static constexpr size_t kMB = 1024ULL * 1024;
static const std::string kStaged =
    "STAGED-NEVER-PUT-7f3a91c2d8e04b65-private-bytes";
static const std::string kStored =
    "STORED-VALUE-1b2c3d4e5f60718293a4b5c6d7e8f901";
static const std::string kForged =
    "FORGED-BY-TCP-DATA-PEER-0123456789abcdef-----";

// The data peer: its own TransferEngine with one 4 MB buffer.
struct Peer {
    std::unique_ptr<TransferEngine> eng;
    void *buf = nullptr;
    bool start(const std::string &name, int port) {
        eng = std::make_unique<TransferEngine>(false);
        if (eng->init("P2PHANDSHAKE", name, "localhost", port) != 0)
            return false;
        if (!eng->installTransport("tcp", nullptr)) return false;
        buf = mmap(nullptr, 4 * kMB, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        return buf != MAP_FAILED &&
               eng->registerLocalMemory(buf, 4 * kMB, kWildcardLocation) == 0;
    }
    // One TCP transfer of len bytes between the peer buffer and the remote
    // address. True if COMPLETED.
    bool xfer(SegmentHandle seg, uint64_t remote, size_t len, bool write) {
        auto b = eng->allocateBatchID(1);
        TransferRequest r;
        r.opcode = write ? TransferRequest::WRITE : TransferRequest::READ;
        r.length = len;
        r.source = (uint8_t *)buf;
        r.target_id = seg;
        r.target_offset = remote;
        TransferStatus st;
        st.s = TransferStatusEnum::FAILED;
        if (eng->submitTransfer(b, {r}).ok()) {
            auto t0 = std::chrono::steady_clock::now();
            while (eng->getTransferStatus(b, 0, st).ok() &&
                   st.s != TransferStatusEnum::COMPLETED &&
                   st.s != TransferStatusEnum::FAILED &&
                   st.s != TransferStatusEnum::TIMEOUT &&
                   std::chrono::steady_clock::now() - t0 <
                       std::chrono::seconds(20))
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        eng->freeBatchID(b);
        return st.s == TransferStatusEnum::COMPLETED;
    }
    // Read a remote buffer in 1 MB pieces; true if the marker is in it. Failed
    // reads are skipped.
    bool find(SegmentHandle seg, uint64_t addr, uint64_t len,
              const std::string &marker, uint64_t *at = nullptr) {
        for (uint64_t off = 0; off < len; off += kMB) {
            size_t n = std::min<uint64_t>(kMB, len - off);
            std::memset(buf, 0, n);
            if (!xfer(seg, addr + off, n, false)) continue;
            if (void *p = memmem(buf, n, marker.data(), marker.size())) {
                if (at) *at = addr + off + ((char *)p - (char *)buf);
                return true;
            }
        }
        return false;
    }
};

static const char *yn(bool v) { return v ? "yes" : "no"; }

TEST(TcpLocalOnly, TransferEngineArm) {
    google::InitGoogleLogging("tcp_local_only");
    FLAGS_logtostderr = 1;
    std::cout << "== TE arm: E1 registers X (remote_accessible=true) and Y "
                 "(remote_accessible=false) ==\n";
    TransferEngine e1(false);
    const auto ports = getFreeTcpPorts(2);
    ASSERT_EQ(ports.size(), 2u);
    const int e1_port = ports[0];
    const int e2_port = ports[1];
    ASSERT_EQ(e1.init("P2PHANDSHAKE", "localhost:" + std::to_string(e1_port),
                      "localhost", e1_port),
              0);
    ASSERT_NE(e1.installTransport("tcp", nullptr), nullptr);
    void *x = mmap(nullptr, 4 * kMB, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    void *y = mmap(nullptr, 4 * kMB, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    std::memcpy((char *)x + 4096, kStored.data(), kStored.size());
    std::memcpy((char *)y + 4096, kStaged.data(), kStaged.size());
    ASSERT_EQ(e1.registerLocalMemory(x, 4 * kMB, kWildcardLocation, true, true),
              0);
    ASSERT_EQ(
        e1.registerLocalMemory(y, 4 * kMB, kWildcardLocation, false, true), 0);

    Peer e2;
    ASSERT_TRUE(e2.start("localhost:" + std::to_string(e2_port), e2_port));
    auto seg = e2.eng->openSegment(e1.getLocalIpAndPort());
    auto desc = e2.eng->getMetadata()->getSegmentDescByID(seg);
    ASSERT_NE(desc, nullptr);
    std::cout << "E2 opened E1's segment; the descriptor lists "
              << desc->buffers.size() << " buffer(s)\n";

    bool read_x =
        e2.xfer(seg, (uint64_t)x + 4096, kStored.size(), false) &&
        memmem(e2.buf, kStored.size(), kStored.data(), kStored.size());
    bool read_y =
        e2.xfer(seg, (uint64_t)y + 4096, kStaged.size(), false) &&
        memmem(e2.buf, kStaged.size(), kStaged.data(), kStaged.size());
    std::memcpy(e2.buf, kForged.data(), kForged.size());
    bool wrote_y = e2.xfer(seg, (uint64_t)y + 4096, kForged.size(), true);
    bool changed =
        std::memcmp((char *)y + 4096, kForged.data(), kForged.size()) == 0;
    std::cout << "E2 READ  X (true) : expected served,  actual "
              << (read_x ? "served" : "refused") << "   (control)\n"
              << "E2 READ  Y (false): expected refused, actual "
              << (read_y ? "served: E1's marker returned" : "refused") << "\n"
              << "E2 WRITE Y (false): expected refused, actual "
              << (wrote_y ? "completed" : "refused")
              << "; E1's own bytes in Y changed: " << yn(changed) << "\n";
    EXPECT_TRUE(read_x)
        << "control: X is remote-accessible and must be readable";
    EXPECT_FALSE(read_y) << "a buffer registered remote_accessible=false was "
                            "read by a TCP data peer";
    EXPECT_FALSE(changed) << "a buffer registered remote_accessible=false was "
                             "overwritten by a TCP data peer";
    EXPECT_EQ(e1.unregisterLocalMemory(y, true), 0)
        << "a local-only registration must unregister cleanly";
    EXPECT_NE(e1.unregisterLocalMemory(y, true), 0)
        << "the local-only registration must be cleared after unregister";
    EXPECT_EQ(e1.unregisterLocalMemory(x, true), 0);
}

TEST(TcpLocalOnly, StoreArm) {
    std::cout << "== Store arm: RealClient (tcp) with a DummyClient; the dummy "
                 "stages bytes in its shared-memory pool ==\n";
    InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto rc = RealClient::create();
    std::string ipc = "@tcp_local_only_" + std::to_string(getpid()) + ".sock";
    const auto ports = getFreeTcpPorts(3);
    ASSERT_EQ(ports.size(), 3u);
    const int real_port = ports[0];
    const int port = ports[1];
    const int peer_port = ports[2];
    ASSERT_EQ(rc->setup_real("localhost:" + std::to_string(real_port),
                             "P2PHANDSHAKE", 64 * kMB, 32 * kMB, "tcp", "",
                             master.master_address(), nullptr, ipc),
              0);
    auto srv = std::make_unique<coro_rpc::coro_rpc_server>(
        2, port, "127.0.0.1", std::chrono::seconds(0), true);
    RegisterRpcHandlers(*srv, *rc);
    ASSERT_FALSE(srv->async_start().hasResult());
    const auto rpc_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool rpc_ready = false;
    while (!rpc_ready && std::chrono::steady_clock::now() < rpc_deadline) {
        coro_rpc::coro_rpc_client probe;
        if (!async_simple::coro::syncAwait(
                probe.connect("127.0.0.1", std::to_string(port)))) {
            auto result = async_simple::coro::syncAwait(
                probe.call_for<&RealClient::service_ready_internal>(
                    std::chrono::seconds(1)));
            rpc_ready = result.has_value() && result.value().has_value();
        }
        if (!rpc_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
    ASSERT_TRUE(rpc_ready) << "Dummy RPC server did not become ready";
    auto dummy = std::make_shared<DummyClient>();
    ASSERT_EQ(dummy->setup_dummy(48 * kMB, 32 * kMB,
                                 "127.0.0.1:" + std::to_string(port), ipc),
              0);

    // Two buffers from the dummy's pool. register_buffer makes the real client
    // map each one and call RegisterLocalMemory(..., false, true). Only the
    // second value is Put into the store.
    uint64_t pa = dummy->alloc_from_mem_pool(4096),
             pb = dummy->alloc_from_mem_pool(4096);
    ASSERT_NE(pa, 0u);
    ASSERT_NE(pb, 0u);
    std::memset((void *)pa, 0, 4096);
    std::memset((void *)pb, 0, 4096);
    std::memcpy((void *)pa, kStaged.data(), kStaged.size());
    std::memcpy((void *)pb, kStored.data(), kStored.size());
    ASSERT_EQ(dummy->register_buffer((void *)pa, 4096), 0);
    ASSERT_EQ(dummy->register_buffer((void *)pb, 4096), 0);
    ASSERT_EQ(dummy->put_from("key", (void *)pb, kStored.size()), 0);

    Peer peer;
    ASSERT_TRUE(
        peer.start("localhost:" + std::to_string(peer_port), peer_port));
    auto rd = dummy->get_replica_desc(
        "key");  // the normal client path to the real client's endpoint
    ASSERT_FALSE(rd.empty());
    auto seg = peer.eng->openSegment(
        rd[0].get_memory_descriptor().buffer_descriptor.transport_endpoint_);
    auto desc = peer.eng->getMetadata()->getSegmentDescByID(seg);
    ASSERT_NE(desc, nullptr);
    std::cout << "peer opened the real client's segment; the descriptor lists "
              << desc->buffers.size() << " buffer(s):";
    for (auto &b : desc->buffers) std::cout << " " << b.length / 1024 << "KB";
    std::cout << "\n";

    int staged_buffers = 0;
    bool stored_found = false;
    uint64_t at = 0;
    for (auto &b : desc->buffers) {
        uint64_t hit;
        if (peer.find(seg, b.addr, b.length, kStaged, &hit)) {
            ++staged_buffers;
            at = hit;
        }
        if (peer.find(seg, b.addr, b.length, kStored)) stored_found = true;
    }
    std::cout << "peer READ of the stored (Put) value in a published buffer: "
                 "expected found,  actual "
              << (stored_found ? "found" : "not found") << "   (control)\n"
              << "peer READ of the staged, never-Put value of the dummy:     "
                 "expected not found, actual found in "
              << staged_buffers << " buffer(s)\n";
    bool changed = false;
    if (at) {
        std::memcpy(peer.buf, kForged.data(), kForged.size());
        bool wrote = peer.xfer(seg, at, kForged.size(), true);
        changed = std::memcmp((void *)pa, kForged.data(), kForged.size()) == 0;
        std::cout << "peer WRITE at that address: expected refused, actual "
                  << (wrote ? "completed" : "refused")
                  << "; the dummy's own view of its staged bytes changed: "
                  << yn(changed) << "\n";
    }
    EXPECT_TRUE(stored_found) << "control: the stored value must be readable "
                                 "in the remote-accessible segment";
    EXPECT_EQ(staged_buffers, 0) << "a TCP data peer read bytes from a mapping "
                                    "the real client registered local-only";
    EXPECT_FALSE(changed)
        << "a TCP data peer overwrote the dummy client's shared-memory bytes";
    easylog::set_min_severity(easylog::Severity::FATAL);
    dummy->tearDownAll();
    srv->stop();
    EXPECT_EQ(rc->tearDownAll(), 0)
        << "local-only Store mappings must not be left quarantined";
    master.Stop();
}

}  // namespace testing
}  // namespace mooncake
