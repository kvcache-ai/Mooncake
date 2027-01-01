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

// Private implementation fragment included by tcp_transport.cpp from inside
// namespace mooncake. Keeping the protocol/session state here makes the public
// transport entry points and the lane scheduler independently reviewable
// without changing linkage or lifetime behavior.

#include "gpu_staging_pool.h"

static size_t getChunkSize() {
    static const size_t val = [] {
        const char* env = std::getenv("MC_TCP_SLICE_SIZE");
        if (env) {
            try {
                size_t v = std::stoull(env);
                if (v > 0) return v;
                LOG(WARNING)
                    << "Ignore non-positive MC_TCP_SLICE_SIZE value: " << env
                    << ", using default 65536";
            } catch (const std::exception& e) {
                // A non-numeric or out-of-range value makes std::stoull throw;
                // fall through to the default instead of letting the exception
                // propagate out of this static initializer and abort the
                // transfer that first reads the chunk size.
                LOG(WARNING)
                    << "Invalid MC_TCP_SLICE_SIZE value: " << env
                    << ". Error: " << e.what() << ", using default 65536";
            }
        }
        return size_t(65536);  // 64KB default
    }();
    return val;
}

static bool parseTcpBoolEnv(const char* name, const char* env_value,
                            bool default_value) {
    if (!env_value) return default_value;
    if (auto parsed = TryParseBool(env_value)) return *parsed;
    LOG(WARNING) << "Invalid " << name << " value: " << env_value
                 << ", using default " << (default_value ? "true" : "false");
    return default_value;
}

static std::optional<uint8_t> parseOptionalTcpDscp(const char* env_value) {
    if (!env_value || env_value[0] == '\0') return std::nullopt;
    const std::string text(env_value);
    uint32_t parsed = 0;
    bool valid = true;
    for (char c : text) {
        if (c < '0' || c > '9') {
            valid = false;
            break;
        }
        const uint32_t digit = static_cast<uint32_t>(c - '0');
        if (parsed > (63u - digit) / 10u) {
            valid = false;
            break;
        }
        parsed = parsed * 10u + digit;
    }
    if (valid && parsed <= 63u) return static_cast<uint8_t>(parsed);
    LOG(WARNING) << "Invalid MC_TCP_DSCP value: " << text
                 << " (expected integer in [0, 63]), disabling TCP DSCP";
    return std::nullopt;
}

static void logTcpDscpWarningRateLimited(const std::string& warning) {
    if (warning.empty()) return;
    static std::atomic<uint64_t> warning_count{0};
    const uint64_t n =
        warning_count.fetch_add(1, std::memory_order_relaxed) + 1;
    if ((n & (n - 1)) == 0) {
        LOG(WARNING) << warning << " (occurrence #" << n << ")";
    }
}

static void applyTcpFdDscp(int fd, uint8_t dscp, bool is_v6, bool is_v4_mapped,
                           std::string* warning_out = nullptr) {
    const int value = static_cast<int>(dscp) << 2;
    auto record_err = [&](const char* opt_name, int err) {
        std::string msg =
            std::string("TcpTransport: setsockopt(") + opt_name +
            ", dscp=" + std::to_string(static_cast<int>(dscp)) + ") failed: " +
            std::error_code(err, std::system_category()).message();
        if (warning_out) {
            if (!warning_out->empty()) *warning_out += "; ";
            *warning_out += msg;
        } else {
            logTcpDscpWarningRateLimited(msg);
        }
    };
    if (!is_v6) {
        if (::setsockopt(fd, IPPROTO_IP, IP_TOS, &value, sizeof(value)) != 0) {
            record_err("IP_TOS", errno);
        }
        return;
    }
    if (::setsockopt(fd, IPPROTO_IPV6, IPV6_TCLASS, &value, sizeof(value)) !=
        0) {
        record_err("IPV6_TCLASS", errno);
    }
#ifdef __linux__
    if (is_v4_mapped) {
        // On Linux dual-stack IPv6 sockets with IPv4-mapped peers, emitted
        // IPv4 headers read inet_sk(sk)->tos rather than np->tclass.
        if (::setsockopt(fd, IPPROTO_IP, IP_TOS, &value, sizeof(value)) != 0) {
            record_err("IP_TOS (IPv4-mapped)", errno);
        }
    }
#else
    (void)is_v4_mapped;
#endif
}

static void applyTcpSocketDscp(tcpsocket& socket, uint8_t dscp, bool is_v6,
                               bool is_v4_mapped,
                               std::string* warning_out = nullptr) {
    applyTcpFdDscp(socket.native_handle(), dscp, is_v6, is_v4_mapped,
                   warning_out);
}

static bool resolveBindSrcAddress(asio::io_context& ioc,
                                  const std::string& local_host,
                                  asio::ip::address& out, std::string& error) {
    if (local_host.empty()) {
        error = "local RPC host address is empty";
        return false;
    }

    asio::error_code ec;
    auto literal = asio::ip::make_address(local_host, ec);
    if (ec) {
        error = "local RPC host '" + local_host +
                "' is not a valid IP address (hostnames are not supported "
                "when MC_TCP_ENABLE_BIND_SRC is enabled)";
        return false;
    }

    const bool is_v4_mapped = literal.is_v6() && literal.to_v6().is_v4_mapped();
    if (literal.is_unspecified() ||
        (is_v4_mapped &&
         asio::ip::make_address_v4(asio::ip::v4_mapped, literal.to_v6())
             .is_unspecified())) {
        error = "cannot bind egress source to unspecified address '" +
                local_host + "'";
        return false;
    }

    // Verify that the address belongs to a local interface so install() fails
    // early rather than failing every outbound transfer at runtime.
    tcpsocket probe(ioc);
    const auto proto =
        literal.is_v6() ? asio::ip::tcp::v6() : asio::ip::tcp::v4();
    probe.open(proto, ec);
    if (ec) {
        error = "failed to open probe socket for '" + local_host +
                "': " + ec.message();
        return false;
    }
    if (is_v4_mapped) {
        asio::error_code v6only_ec;
        probe.set_option(asio::ip::v6_only(false), v6only_ec);
    }
#ifdef IP_BIND_ADDRESS_NO_PORT
    const int one = 1;
    (void)::setsockopt(probe.native_handle(), IPPROTO_IP,
                       IP_BIND_ADDRESS_NO_PORT, &one, sizeof(one));
#endif
    probe.bind(asio::ip::tcp::endpoint(literal, 0), ec);
    asio::error_code close_ec;
    probe.close(close_ec);
    if (ec) {
        error = "local address '" + local_host +
                "' is not bindable on this host: " + ec.message();
        return false;
    }

    out = literal;
    return true;
}

static std::vector<TcpConnectAttempt> buildConnectAttempts(
    const asio::ip::tcp::resolver::results_type& results,
    const std::optional<asio::ip::address>& bind_src_addr) {
    std::vector<TcpConnectAttempt> attempts;
    for (const auto& entry : results) {
        const auto ep = entry.endpoint();
        if (!bind_src_addr.has_value()) {
            attempts.push_back(TcpConnectAttempt{ep, std::nullopt});
            continue;
        }
        const auto& src = *bind_src_addr;
        const bool src_v4 = src.is_v4();
        const bool src_v4_mapped = src.is_v6() && src.to_v6().is_v4_mapped();
        const auto target_addr = ep.address();
        const bool target_v4 = target_addr.is_v4();
        const bool target_v4_mapped =
            target_addr.is_v6() && target_addr.to_v6().is_v4_mapped();

        if (target_v4) {
            if (src_v4) {
                attempts.push_back(TcpConnectAttempt{ep, src});
            } else if (src_v4_mapped) {
                attempts.push_back(TcpConnectAttempt{
                    ep, asio::ip::make_address_v4(asio::ip::v4_mapped,
                                                  src.to_v6())});
            }
        } else if (target_v4_mapped) {
            if (src_v4_mapped) {
                attempts.push_back(TcpConnectAttempt{ep, src});
            } else if (src_v4) {
                attempts.push_back(TcpConnectAttempt{
                    ep, asio::ip::make_address_v6(asio::ip::v4_mapped,
                                                  src.to_v4())});
            }
        } else {
            if (src.is_v6() && !src_v4_mapped) {
                attempts.push_back(TcpConnectAttempt{ep, src});
            }
        }
    }
    return attempts;
}

static bool openAndPrepareClientSocket(
    tcpsocket& socket, const asio::ip::tcp::endpoint& target,
    const std::optional<asio::ip::address>& bind_src_addr,
    std::optional<uint8_t> dscp, asio::error_code& ec, std::string* stage_out,
    std::string* dscp_warning_out) {
    if (socket.is_open()) {
        asio::error_code close_ec;
        socket.close(close_ec);
    }
    socket.open(target.protocol(), ec);
    if (ec) {
        if (stage_out) *stage_out = "open";
        return false;
    }
    const bool is_v6 = target.protocol() == asio::ip::tcp::v6();
    const bool is_v4_mapped = is_v6 && target.address().is_v6() &&
                              target.address().to_v6().is_v4_mapped();
    if (bind_src_addr.has_value()) {
        if (is_v4_mapped) {
            asio::error_code v6only_ec;
            socket.set_option(asio::ip::v6_only(false), v6only_ec);
        }
#ifdef IP_BIND_ADDRESS_NO_PORT
        const int one = 1;
        (void)::setsockopt(socket.native_handle(), IPPROTO_IP,
                           IP_BIND_ADDRESS_NO_PORT, &one, sizeof(one));
#endif
        socket.bind(asio::ip::tcp::endpoint(*bind_src_addr, 0), ec);
        if (ec) {
            if (stage_out) *stage_out = "bind";
            asio::error_code close_ec;
            socket.close(close_ec);
            return false;
        }
    }
    if (dscp.has_value()) {
        applyTcpSocketDscp(socket, *dscp, is_v6, is_v4_mapped,
                           dscp_warning_out);
    }
    return true;
}

struct SessionHeader {
    uint64_t size;
    uint64_t addr;
    uint8_t opcode;
};

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
// Returns the CUDA device ordinal if addr is device memory, or -1 otherwise.
// Callers must call cudaSetDevice before any cudaMemcpy to avoid implicit
// GPU 0 context creation.
static int getCudaDeviceId(void* addr) {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    recordStagingDeviceQueryForTest();
#endif
    cudaPointerAttributes attributes;
    auto status = cudaPointerGetAttributes(&attributes, addr);
    if (status != cudaSuccess) return -1;
    if (attributes.type == cudaMemoryTypeDevice) return attributes.device;
    return -1;
}
#endif

#ifdef MOONCAKE_TCP_ASCEND
static int getAscendDeviceId(void* addr) {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    recordStagingDeviceQueryForTest();
#endif
    aclrtPtrAttributes attributes{};
    if (aclrtPointerGetAttributes(addr, &attributes) != ACL_SUCCESS ||
        attributes.location.type != ACL_MEM_LOCATION_TYPE_DEVICE)
        return -1;
    // ACL returns a user device ID, as accepted by aclrtSetDevice.
    return static_cast<int>(attributes.location.id);
}

static aclError copyTcpAscendMemory(void* dst, const void* src, size_t size,
                                    int device, aclrtMemcpyKind kind) {
    auto status = aclrtSetDevice(device);
    if (status != ACL_SUCCESS) return status;
    return aclrtMemcpy(dst, size, src, size, kind);
}
#endif

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(MOONCAKE_TCP_ASCEND)
class TcpStagingBuffer {
   public:
    char* ensure(size_t size) {
        if (buffer_.size() < size) {
            buffer_.resize(size);
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
            recordStagingBufferAllocationForTest();
#endif
        }
        return buffer_.data();
    }

   private:
    std::vector<char> buffer_;
};
#endif

#ifdef USE_MACA
static cudaError_t copyTcpCudaMemory(void* dst, const void* src, size_t size) {
    cudaStream_t stream;
    cudaError_t status =
        cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking);
    if (status != cudaSuccess) return status;

    status = cudaMemcpyAsync(dst, src, size, cudaMemcpyDefault, stream);
    if (status == cudaSuccess) {
        status = cudaStreamSynchronize(stream);
    }

    cudaError_t destroy_status = cudaStreamDestroy(stream);
    return status == cudaSuccess ? destroy_status : status;
}
#endif

// Forward declaration
class TcpTransport;

using ValidateAddrFn = std::function<bool(uint64_t, uint64_t)>;

// --- Acknowledged framing (protocol v2, #2086) ------------------------------
// v1 framing gives the initiator no channel to learn whether the receiver
// applied (or even accepted) a WRITE: COMPLETED fires when the final chunk
// enters the initiator's kernel socket buffer, while megabytes may still be
// in flight toward destination memory, and a rejected request is silently
// "successful". v2 requests set the high bit of the opcode; the server then
// (a) prefixes every READ response with an 8-byte status frame and (b) sends
// an 8-byte status frame for WRITE only after the final chunk has been
// applied to destination memory. Initiators enable v2 only when the target
// segment advertises tcp_proto_version >= 2, so old servers never see
// flagged opcodes and old initiators keep receiving v1 framing.
static constexpr uint8_t kOpcodeV2Flag = 0x80;
// Status frames carry a magic in the high 32 bits so that a v2 initiator
// which reaches a v1 server through a stale descriptor (v1 treats unknown
// opcodes as READ and immediately streams payload bytes) fails fast on the
// first frame instead of misinterpreting the stream. Residual risk: payload
// bytes that happen to equal a valid frame (2^-64 per request, data
// dependent) are indistinguishable in-band; eliminating that would need a
// nonce/checksum handshake, which this deliberately avoids.
static constexpr uint64_t kStatusMagic = 0x4D435456ull << 32;  // "MCTV"
static constexpr uint64_t kStatusOk = kStatusMagic | 0;
static constexpr uint64_t kStatusAddrRejected = kStatusMagic | 1;
static inline bool statusFrameValid(uint64_t frame) {
    return (frame & 0xFFFFFFFF00000000ull) == kStatusMagic;
}

// Operational escape hatch: MC_TCP_PROTO=1 forces initiators to speak the
// legacy unacknowledged framing even to v2-capable servers. Also used by
// tests to cover the mixed-version matrix in one process.
static bool forceLegacyTcpProto() {
    // Read per call (startTransfer already does metadata lookups; getenv is
    // noise) so tests can cover both protocol modes in one process.
    const char* env = std::getenv("MC_TCP_PROTO");
    return env && env[0] == '1' && env[1] == '\0';
}

template <typename Session>
void awaitStagingCopy(std::shared_ptr<Session> session,
                      std::function<void()> next) {
    auto timer =
        std::make_shared<asio::steady_timer>(session->socket_->get_executor());
    timer->expires_after(std::chrono::microseconds(100));
    timer->async_wait(
        [session, timer, next = std::move(next)](const asio::error_code&) {
            auto* slot = session->staging_slot_;
            if (!slot || !session->staging_copy_pending_) return;
            if (!session->socket_->is_open()) {
                session->staging_copy_pending_ = false;
                session->releaseStaging();
                return;
            }
            auto status = GpuStagingPool::copyStatus(slot);
            if (status == GpuStagingPool::CopyStatus::kPending) {
                awaitStagingCopy(session, std::move(next));
                return;
            }
            session->staging_copy_pending_ = false;
            if (status == GpuStagingPool::CopyStatus::kComplete) {
                next();
                return;
            }
            LOG(ERROR) << "GPU staging copy failed";
            session->releaseStaging();
            session->failStagingCopy();
        });
}

// Server-side session: handles transfer requests on a persistent connection.
// The session owns the socket; ending the callback chain without rearming
// (start()/next handler) drops the last reference and closes the connection.
struct ServerSession : public std::enable_shared_from_this<ServerSession> {
    explicit ServerSession(std::shared_ptr<tcpsocket> socket,
                           ValidateAddrFn validate_addr)
        : socket_(std::move(socket)),
          validate_addr_(std::move(validate_addr)) {}

    ~ServerSession() { releaseStaging(); }

    std::shared_ptr<tcpsocket> socket_;
    ValidateAddrFn validate_addr_;
    SessionHeader header_;
    uint64_t total_transferred_bytes_;
    char* local_buffer_;
    bool v2_ = false;
    uint64_t status_frame_;
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
    int cuda_device_ = -1;
#endif
#ifdef MOONCAKE_TCP_ASCEND
    int ascend_device_ = -1;
#endif
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(MOONCAKE_TCP_ASCEND)
    TcpStagingBuffer staging_buffer_;
#endif
    // Pinned staging slot held while a GPU transfer uses the pool fast path.
    GpuStagingPool::Slot* staging_slot_ = nullptr;
    bool staging_copy_pending_ = false;
    bool staging_copy_submitted_ = false;

    void releaseStaging() {
        if (staging_copy_pending_) return;
        if (staging_slot_) {
            GpuStagingPool::instance()->release(staging_slot_);
            staging_slot_ = nullptr;
        }
        staging_copy_submitted_ = false;
    }

    void failStagingCopy() {}

    void start() {
        total_transferred_bytes_ = 0;
        readHeader();
    }

   private:
    // Send an 8-byte status frame, then run `next` (or end the session —
    // closing the connection — when `next` is empty or the send fails).
    void sendStatus(uint64_t status, std::function<void()> next) {
        status_frame_ = htole64(status);
        auto self(shared_from_this());
        asio::async_write(*socket_,
                          asio::buffer(&status_frame_, sizeof(status_frame_)),
                          [this, self, next = std::move(next)](
                              const asio::error_code& ec, std::size_t) {
                              if (ec)
                                  return;  // connection closes with the session
                              if (next) next();
                          });
    }

    void readHeader() {
        auto self(shared_from_this());
        asio::async_read(
            *socket_, asio::buffer(&header_, sizeof(SessionHeader)),
            [this, self](const asio::error_code& ec, std::size_t len) {
                if (ec || len != sizeof(SessionHeader)) {
                    if (ec.value() != asio::error::eof) {
                        LOG(WARNING)
                            << "ServerSession::readHeader failed. Error: "
                            << ec.message() << " (value: " << ec.value() << ")"
                            << ", bytes read: " << len;
                    }
                    return;
                }

                v2_ = (header_.opcode & kOpcodeV2Flag) != 0;
                const uint8_t opcode = header_.opcode & ~kOpcodeV2Flag;
                local_buffer_ = (char*)(le64toh(header_.addr));
                uint64_t size = le64toh(header_.size);
                if (validate_addr_ &&
                    !validate_addr_((uint64_t)local_buffer_, size)) {
                    LOG(ERROR) << "ServerSession: remote-supplied address 0x"
                               << std::hex << (uint64_t)local_buffer_
                               << std::dec << " with size " << size
                               << " is not within any registered buffer";
                    // v2 initiators learn of the rejection; v1 initiators
                    // only see the connection close (and, for small WRITEs,
                    // may have already reported success — the defect v2
                    // exists to fix).
                    if (v2_) sendStatus(kStatusAddrRejected, nullptr);
                    return;
                }
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
                cuda_device_ = getCudaDeviceId(local_buffer_);
#endif
#ifdef MOONCAKE_TCP_ASCEND
                ascend_device_ = getAscendDeviceId(local_buffer_);
#endif
                if (opcode == (uint8_t)TransferRequest::WRITE) {
                    readBody();
                } else if (v2_) {
                    // READ, v2: status frame precedes the data.
                    sendStatus(kStatusOk, [this] { writeBody(); });
                } else {
                    writeBody();
                }
            });
    }

    void writeBody() {
        auto self(shared_from_this());
        uint64_t size = le64toh(header_.size);
        char* addr = local_buffer_;

        size_t buffer_size =
            std::min(getChunkSize(), size - total_transferred_bytes_);
        if (buffer_size == 0) {
            // Transfer complete, wait for next request on this connection
            releaseStaging();
            start();
            return;
        }

        char* dram_buffer = addr + total_transferred_bytes_;

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
        if (cuda_device_ >= 0) {
            if (staging_slot_) {
                // Whole request already staged into the pinned slot; stream
                // the remaining bytes straight from it.
                dram_buffer = staging_slot_->buffer + total_transferred_bytes_;
            } else {
                if (total_transferred_bytes_ == 0) {
                    // Fast path: stage the whole request into a pinned slot
                    // with one async copy, then send from it. Any failure
                    // falls through to the legacy per-chunk staging below.
                    auto* pool = GpuStagingPool::instance();
                    if (auto* slot = pool->acquire(static_cast<size_t>(size),
                                                   cuda_device_)) {
                        if (pool->stageDeviceToHostAsync(
                                slot, addr, static_cast<size_t>(size))) {
                            staging_slot_ = slot;
                            staging_copy_submitted_ = true;
                            staging_copy_pending_ = true;
                            awaitStagingCopy(self, [this] { writeBody(); });
                            return;
                        }
                        pool->release(slot);
                    }
                }
                dram_buffer = staging_buffer_.ensure(buffer_size);
                cudaSetDevice(cuda_device_);
#ifdef USE_MACA
                cudaError_t cuda_status = copyTcpCudaMemory(
                    dram_buffer, addr + total_transferred_bytes_, buffer_size);
#else
                cudaError_t cuda_status =
                    cudaMemcpy(dram_buffer, addr + total_transferred_bytes_,
                               buffer_size, cudaMemcpyDefault);
#endif
                if (cuda_status != cudaSuccess) {
                    LOG(ERROR) << "ServerSession::writeBody failed to copy "
                                  "from CUDA memory. "
                               << "Error: " << cudaGetErrorString(cuda_status);
                    return;  // Connection will be closed
                }
            }
        }
#endif

#ifdef MOONCAKE_TCP_ASCEND
        if (ascend_device_ >= 0) {
            dram_buffer = staging_buffer_.ensure(buffer_size);
            auto status = copyTcpAscendMemory(
                dram_buffer, addr + total_transferred_bytes_, buffer_size,
                ascend_device_, ACL_MEMCPY_DEVICE_TO_HOST);
            if (status != ACL_SUCCESS) {
                LOG(ERROR) << "TCP Ascend D2H copy failed: " << status;
                return;
            }
        }
#endif

        asio::async_write(
            *socket_, asio::buffer(dram_buffer, buffer_size),
            [this, addr, dram_buffer, self](const asio::error_code& ec,
                                            std::size_t transferred_bytes) {
                if (ec) {
                    LOG(ERROR)
                        << "ServerSession::writeBody failed. "
                        << "Attempt to write data " << static_cast<void*>(addr)
                        << " using buffer " << static_cast<void*>(dram_buffer)
                        << ". Error: " << ec.message()
                        << " (value: " << ec.value() << ")";
                    return;  // Connection will be closed
                }
                total_transferred_bytes_ += transferred_bytes;
                writeBody();
            });
    }

    void readBody() {
        auto self(shared_from_this());
        uint64_t size = le64toh(header_.size);
        char* addr = local_buffer_;

        size_t buffer_size =
            std::min(getChunkSize(), size - total_transferred_bytes_);
        if (buffer_size == 0) {
            // Destination memory now holds the complete payload. Under v2,
            // acknowledge before accepting the next request — this is what
            // makes the initiator's COMPLETED mean "applied at the
            // destination" rather than "left my socket buffer".
            if (staging_slot_) {
                auto* pool = GpuStagingPool::instance();
                if (!staging_copy_submitted_) {
                    if (!pool->stageHostToDeviceAsync(
                            staging_slot_, addr, static_cast<size_t>(size))) {
                        pool->release(staging_slot_);
                        staging_slot_ = nullptr;
                        return;
                    }
                    staging_copy_submitted_ = true;
                    staging_copy_pending_ = true;
                    awaitStagingCopy(self, [this] { readBody(); });
                    return;
                }
                pool->release(staging_slot_);
                staging_slot_ = nullptr;
                staging_copy_submitted_ = false;
            }
            if (v2_) {
                sendStatus(kStatusOk, [this] { start(); });
            } else {
                start();
            }
            return;
        }

        char* dram_buffer = addr + total_transferred_bytes_;
        bool staged = false;

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
        if (cuda_device_ >= 0) {
            if (!staging_slot_ && total_transferred_bytes_ == 0) {
                // Fast path: receive the whole request into a pinned slot,
                // flushed to device memory at completion. nullptr (pool
                // disabled/oversized/exhausted) keeps the legacy path.
                staging_slot_ = GpuStagingPool::instance()->acquire(
                    static_cast<size_t>(size), cuda_device_);
            }
            if (staging_slot_) {
                dram_buffer = staging_slot_->buffer + total_transferred_bytes_;
                staged = true;
            } else {
                dram_buffer = staging_buffer_.ensure(buffer_size);
            }
        }
#endif

#ifdef MOONCAKE_TCP_ASCEND
        if (ascend_device_ >= 0)
            dram_buffer = staging_buffer_.ensure(buffer_size);
#endif

        asio::async_read(
            *socket_, asio::buffer(dram_buffer, buffer_size),
            [this, addr, dram_buffer, staged, self](
                const asio::error_code& ec, std::size_t transferred_bytes) {
                if (ec) {
                    // If client closed connection (EOF), this is normal - don't
                    // log
                    if (ec.value() != asio::error::eof) {
                        LOG(WARNING)
                            << "ServerSession::readBody failed. "
                            << "Attempt to read data "
                            << static_cast<void*>(addr) << " using buffer "
                            << static_cast<void*>(dram_buffer)
                            << ". Error: " << ec.message()
                            << " (value: " << ec.value() << ")";
                    }
                    return;  // Connection will be closed
                }

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
                if (cuda_device_ >= 0 && !staged) {
                    cudaSetDevice(cuda_device_);
#ifdef USE_MACA
                    cudaError_t cuda_status =
                        copyTcpCudaMemory(addr + total_transferred_bytes_,
                                          dram_buffer, transferred_bytes);
#else
                    cudaError_t cuda_status =
                        cudaMemcpy(addr + total_transferred_bytes_, dram_buffer,
                                   transferred_bytes, cudaMemcpyDefault);
#endif
                    if (cuda_status != cudaSuccess) {
                        LOG(ERROR)
                            << "ServerSession::readBody failed to copy to CUDA "
                               "memory. "
                            << "Error: " << cudaGetErrorString(cuda_status);
                        return;  // Connection will be closed
                    }
                }
#endif
#ifdef MOONCAKE_TCP_ASCEND
                if (ascend_device_ >= 0) {
                    auto status = copyTcpAscendMemory(
                        addr + total_transferred_bytes_, dram_buffer,
                        transferred_bytes, ascend_device_,
                        ACL_MEMCPY_HOST_TO_DEVICE);
                    if (status != ACL_SUCCESS) {
                        LOG(ERROR) << "TCP Ascend H2D copy failed: " << status;
                        return;
                    }
                }
#endif
                total_transferred_bytes_ += transferred_bytes;
                readBody();
            });
    }
};

// Client-side session: initiates one transfer request
struct ClientSession : public std::enable_shared_from_this<ClientSession> {
    using OnTerminal =
        std::function<void(TransferStatusEnum, bool connection_clean)>;

    explicit ClientSession(std::shared_ptr<tcpsocket> socket, bool use_v2,
                           OnTerminal on_terminal)
        : socket_(std::move(socket)),
          v2_(use_v2),
          on_terminal_(std::move(on_terminal)) {}

    std::shared_ptr<tcpsocket> socket_;
    SessionHeader header_;
    uint64_t total_transferred_bytes_;
    char* local_buffer_;
    bool v2_;
    uint64_t status_frame_;
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
    int cuda_device_ = -1;
#endif
#ifdef MOONCAKE_TCP_ASCEND
    int ascend_device_ = -1;
#endif
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA) || defined(MOONCAKE_TCP_ASCEND)
    TcpStagingBuffer staging_buffer_;
#endif
    // v2 WRITE runs the body stream and the ack read concurrently (one
    // async op per direction; handlers serialize on the io thread). The
    // concurrent read lets a rejection — or a v1 server's bogus payload —
    // abort a large in-flight WRITE instead of deadlocking on mutually
    // full socket buffers, and delivers rejection frames before the close.
    bool write_body_done_ = false;
    bool write_acked_ok_ = false;
    // An early negative/malformed ack can arrive while asio::async_write still
    // owns a buffer pointing into the caller's source memory. Do not publish a
    // terminal status until that body operation has completed or been
    // cancelled: callers are allowed to release the source buffer as soon as
    // the transfer becomes terminal.
    bool write_body_in_flight_ = false;
    bool write_abort_requested_ = false;
    // A v2 status frame is prompt by construction: a READ status precedes
    // any payload, and a WRITE ack follows at most one chunk's apply after
    // the body is done. The only peer that never sends one is a legacy
    // server reached through a stale v2 descriptor — and for requests
    // shorter than a frame it also keeps the connection open (it streamed
    // size < 8 bytes of "READ payload" and is waiting for our next header),
    // so without a deadline both sides wait forever. Bound that wait; the
    // default is generous so no healthy slow path can trip it, since it only
    // covers the frame itself, never payload streaming.
    static int statusFrameTimeoutSec() {
        const char* env = std::getenv("MC_TCP_STATUS_TIMEOUT_SEC");
        if (env) {
            int v = std::atoi(env);
            if (v > 0) return v;
        }
        return 30;
    }
    std::optional<asio::steady_timer> status_timer_;
    bool status_deadline_disarmed_ = false;
    // Unlike the status-frame deadline above, this is a sliding liveness
    // deadline for the whole request. It is refreshed only after an Asio
    // completion reports actual protocol or payload progress.
    static int progressTimeoutSec() {
        const char* env = std::getenv("MC_TCP_PROGRESS_TIMEOUT_SEC");
        if (env) {
            int v = std::atoi(env);
            if (v > 0) return v;
        }
        return 30;
    }
    std::optional<asio::steady_timer> progress_timer_;
    uint64_t progress_epoch_ = 0;
    bool progress_deadline_disarmed_ = true;
    bool progress_timeout_committed_ = false;
    bool terminal_reported_ = false;
    OnTerminal on_terminal_;
    // Pinned staging slot held while a GPU transfer uses the pool fast path.
    GpuStagingPool::Slot* staging_slot_ = nullptr;
    bool staging_copy_pending_ = false;
    bool staging_copy_submitted_ = false;

    ~ClientSession() { releaseStaging(); }

    void releaseStaging() {
        if (staging_copy_pending_) return;
        if (staging_slot_) {
            GpuStagingPool::instance()->release(staging_slot_);
            staging_slot_ = nullptr;
        }
        staging_copy_submitted_ = false;
    }

    void failStagingCopy() { finalize(TransferStatusEnum::FAILED, false); }

    void initiate(void* buffer, uint64_t dest_addr, size_t size,
                  TransferRequest::OpCode opcode) {
        local_buffer_ = (char*)buffer;
#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
        cuda_device_ = getCudaDeviceId(local_buffer_);
#endif
#ifdef MOONCAKE_TCP_ASCEND
        ascend_device_ = getAscendDeviceId(local_buffer_);
#endif
        header_.addr = htole64(dest_addr);
        header_.size = htole64(size);
        header_.opcode = (uint8_t)opcode | (v2_ ? kOpcodeV2Flag : 0);
        total_transferred_bytes_ = 0;
        writeHeader();
    }

    void cancel() noexcept {
        cancelStatusDeadline();
        cancelProgressDeadline();
        releaseStaging();
        if (!socket_) return;
        asio::error_code cancel_ec;
        socket_->cancel(cancel_ec);
        asio::error_code close_ec;
        socket_->close(close_ec);
    }

   private:
    // The status-frame deadline is separate from the sliding progress
    // deadline below. Its expiry closes the socket, but a status completion
    // already ready in the executor queue retains its original result; the
    // status handler still owns the terminal path.
    void armStatusDeadline() {
        auto self(shared_from_this());
        status_deadline_disarmed_ = false;
        status_timer_.emplace(socket_->get_executor());
        status_timer_->expires_after(
            std::chrono::seconds(statusFrameTimeoutSec()));
        status_timer_->async_wait([this, self](const asio::error_code& ec) {
            // The disarmed flag also covers an expiry that was already
            // queued when cancel() ran (cancel cannot revoke those, and by
            // then the socket may have been re-pooled).
            if (ec == asio::error::operation_aborted ||
                status_deadline_disarmed_) {
                return;
            }
            LOG(ERROR) << "ClientSession: no status frame within "
                       << statusFrameTimeoutSec()
                       << "s (peer likely speaks the legacy protocol); "
                          "dropping connection";
            if (socket_ && socket_->is_open()) {
                asio::error_code cec;
                socket_->close(cec);
            }
        });
    }

    void cancelStatusDeadline() {
        status_deadline_disarmed_ = true;
        if (status_timer_) {
            try {
                status_timer_->cancel();
            } catch (const std::exception&) {
            }
        }
    }

    void refreshProgressDeadline() {
        if (terminal_reported_ || progress_timeout_committed_) return;
        auto self(shared_from_this());
        progress_deadline_disarmed_ = false;
        ++progress_epoch_;
        if (progress_epoch_ == 0) ++progress_epoch_;
        const uint64_t progress_epoch = progress_epoch_;
        if (!progress_timer_) progress_timer_.emplace(socket_->get_executor());
        progress_timer_->expires_after(
            std::chrono::seconds(progressTimeoutSec()));
        progress_timer_->async_wait(
            [this, self, progress_epoch](const asio::error_code& ec) {
                handleProgressDeadline(progress_epoch, ec);
            });
    }

    void handleProgressDeadline(uint64_t progress_epoch,
                                const asio::error_code& ec) {
        if (ec == asio::error::operation_aborted ||
            progress_deadline_disarmed_ || terminal_reported_ ||
            progress_epoch != progress_epoch_) {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
            (void)invokeSessionProgressHook(kSessionTimeoutStale, false);
#endif
            return;
        }
        progress_timeout_committed_ = true;
        progress_deadline_disarmed_ = true;
        ++progress_epoch_;
        if (progress_epoch_ == 0) ++progress_epoch_;
        if ((header_.opcode & ~kOpcodeV2Flag) ==
            static_cast<uint8_t>(TransferRequest::WRITE)) {
            write_abort_requested_ = true;
        }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        (void)invokeSessionProgressHook(kSessionTimeoutCommitted,
                                        write_body_in_flight_);
#endif
        LOG(ERROR) << "ClientSession: no transfer progress within "
                   << progressTimeoutSec() << "s; dropping connection";
        if (socket_ && socket_->is_open()) {
            asio::error_code cancel_ec;
            socket_->cancel(cancel_ec);
            asio::error_code close_ec;
            socket_->close(close_ec);
        }
    }

    bool acceptProgress() {
        if (progress_timeout_committed_) return false;
        refreshProgressDeadline();
        return !progress_timeout_committed_;
    }

#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
    bool acceptProgressForTest(int event) {
        const uint64_t previous_epoch = progress_epoch_;
        const int action = invokeSessionProgressHook(event, false);
        if (action == kSessionCommitTimeoutBeforeProgress)
            handleProgressDeadline(previous_epoch, asio::error_code{});
        if (!acceptProgress()) return false;
        if (action == kSessionReplayPreviousTimeoutAfterProgress)
            handleProgressDeadline(previous_epoch, asio::error_code{});
        return !progress_timeout_committed_;
    }
#endif

    void cancelProgressDeadline() {
        progress_deadline_disarmed_ = true;
        ++progress_epoch_;
        if (progress_epoch_ == 0) ++progress_epoch_;
        if (progress_timer_) {
            try {
                progress_timer_->cancel();
            } catch (const std::exception&) {
            }
        }
    }

    // Single terminal path. The invoking Asio operation has already released
    // its buffer before entering its completion handler. The lane posts any
    // follow-up pump, so a clean socket cannot be reused inline here.
    void finalize(TransferStatusEnum status, bool clean) {
        if (terminal_reported_) return;
        terminal_reported_ = true;
        cancelStatusDeadline();
        cancelProgressDeadline();
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
        (void)invokeSessionProgressHook(kSessionTerminal, clean);
#endif
        auto on_terminal = std::move(on_terminal_);
        if (on_terminal) on_terminal(status, clean);
    }

    // Abort a v2 WRITE and cancel any body operation. If asio still owns the
    // current source buffer, its completion handler is responsible for
    // finalizing after the buffer is quiescent.
    void abortWrite() {
        write_abort_requested_ = true;
        if (socket_ && socket_->is_open()) {
            asio::error_code ec;
            socket_->close(ec);
        }
        if (!write_body_in_flight_) finalize(TransferStatusEnum::FAILED, false);
    }

    void writeHeader() {
        auto self(shared_from_this());
        asio::async_write(
            *socket_, asio::buffer(&header_, sizeof(SessionHeader)),
            [this, self](const asio::error_code& ec, std::size_t len) {
                if (ec || len != sizeof(SessionHeader)) {
                    LOG(ERROR)
                        << "ClientSession::writeHeader failed. Error: "
                        << ec.message() << " (value: " << ec.value() << ")"
                        << ", bytes written: " << len;
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                if (!acceptProgress()) {
                    if ((header_.opcode & ~kOpcodeV2Flag) ==
                        static_cast<uint8_t>(TransferRequest::WRITE)) {
                        abortWrite();
                    } else {
                        finalize(TransferStatusEnum::FAILED, false);
                    }
                    return;
                }
                if ((header_.opcode & ~kOpcodeV2Flag) ==
                    (uint8_t)TransferRequest::WRITE) {
                    if (v2_) readWriteAck();  // concurrent with the body
                    writeBody();
                } else if (v2_) {
                    readReadStatus();
                } else {
                    readBody();
                }
            });
        // Asio does not invoke the completion handler inline. Arm only after
        // initiation succeeds so a synchronous initiation exception cannot
        // leave a timer handler retaining this otherwise-abandoned session.
        refreshProgressDeadline();
    }

    // v2 READ: the server prefixes the data with a status frame.
    void readReadStatus() {
        auto self(shared_from_this());
        armStatusDeadline();
        asio::async_read(
            *socket_, asio::buffer(&status_frame_, sizeof(status_frame_)),
            [this, self](const asio::error_code& ec, std::size_t len) {
                cancelStatusDeadline();
                if (ec || len != sizeof(status_frame_)) {
                    LOG(ERROR)
                        << "ClientSession: failed to read READ status "
                           "frame. Error: "
                        << ec.message() << " (value: " << ec.value() << ")";
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                if (!acceptProgress()) {
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                uint64_t frame = le64toh(status_frame_);
                if (!statusFrameValid(frame)) {
                    LOG(ERROR) << "ClientSession: malformed READ status "
                                  "frame (peer likely speaks the legacy "
                                  "protocol); dropping connection";
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                if (frame != kStatusOk) {
                    LOG(ERROR) << "ClientSession: READ rejected by server, "
                                  "status "
                               << (frame & 0xFFFFFFFFull);
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                readBody();
            });
    }

    // v2 WRITE: completion is the server's acknowledgment that the payload
    // has been applied to destination memory. Armed concurrently with the
    // body stream; a well-behaved v2 server only sends the frame after the
    // final chunk, so a frame arriving before the body is done is either a
    // rejection or a legacy peer's payload — both close the socket immediately
    // and publish failure only after the outstanding body write is quiescent.
    void readWriteAck() {
        auto self(shared_from_this());
        asio::async_read(
            *socket_, asio::buffer(&status_frame_, sizeof(status_frame_)),
            [this, self](const asio::error_code& ec, std::size_t len) {
                cancelStatusDeadline();
                if (ec || len != sizeof(status_frame_)) {
                    // The body path may have already finalized a failure and
                    // closed the socket; finalize() is idempotent (moved-from
                    // callbacks are null-checked).
                    if (ec != asio::error::operation_aborted) {
                        LOG(ERROR)
                            << "ClientSession: failed to read WRITE "
                               "ack frame. Error: "
                            << ec.message() << " (value: " << ec.value() << ")";
                    }
                    abortWrite();
                    return;
                }
                bool progress_accepted = false;
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
                progress_accepted =
                    acceptProgressForTest(kSessionWriteAckSuccess);
#else
                progress_accepted = acceptProgress();
#endif
                if (!progress_accepted) {
                    abortWrite();
                    return;
                }
                uint64_t frame = le64toh(status_frame_);
                if (!statusFrameValid(frame)) {
                    LOG(ERROR) << "ClientSession: malformed WRITE ack frame "
                                  "(peer likely speaks the legacy protocol); "
                                  "dropping connection";
                    abortWrite();
                    return;
                }
                if (frame != kStatusOk) {
                    LOG(ERROR) << "ClientSession: WRITE rejected by server, "
                                  "status "
                               << (frame & 0xFFFFFFFFull);
                    abortWrite();
                    return;
                }
                if (!write_body_done_) {
                    // The server's ack can legitimately overtake the final
                    // local write-completion handler (both become ready
                    // together for small writes; the io thread may run this
                    // handler first). Record it; the body path finalizes.
                    write_acked_ok_ = true;
                    return;
                }
                finalize(TransferStatusEnum::COMPLETED, true);
            });
    }

    void readBody() {
        auto self(shared_from_this());
        uint64_t size = le64toh(header_.size);
        char* addr = local_buffer_;

        size_t buffer_size =
            std::min(getChunkSize(), size - total_transferred_bytes_);
        if (buffer_size == 0) {
            // Whole payload received. With staged GPU data, flush it into
            // device memory before reporting completion so that COMPLETED
            // still means "applied at the destination".
            if (staging_slot_) {
                auto* pool = GpuStagingPool::instance();
                if (!staging_copy_submitted_) {
                    if (!pool->stageHostToDeviceAsync(
                            staging_slot_, addr, static_cast<size_t>(size))) {
                        pool->release(staging_slot_);
                        staging_slot_ = nullptr;
                        finalize(TransferStatusEnum::FAILED, false);
                        return;
                    }
                    staging_copy_submitted_ = true;
                    staging_copy_pending_ = true;
                    awaitStagingCopy(self, [this] { readBody(); });
                    return;
                }
                pool->release(staging_slot_);
                staging_slot_ = nullptr;
                staging_copy_submitted_ = false;
            }
            finalize(TransferStatusEnum::COMPLETED, true);
            return;
        }

        char* dram_buffer = addr + total_transferred_bytes_;
        bool staged = false;

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
        if (cuda_device_ >= 0) {
            if (!staging_slot_ && total_transferred_bytes_ == 0) {
                // Fast path: receive the whole request into a pinned slot,
                // flushed to device memory at completion. nullptr (pool
                // disabled/oversized/exhausted) keeps the legacy path.
                staging_slot_ = GpuStagingPool::instance()->acquire(
                    static_cast<size_t>(size), cuda_device_);
            }
            if (staging_slot_) {
                dram_buffer = staging_slot_->buffer + total_transferred_bytes_;
                staged = true;
            } else {
                dram_buffer = staging_buffer_.ensure(buffer_size);
            }
        }
#endif

#ifdef MOONCAKE_TCP_ASCEND
        if (ascend_device_ >= 0)
            dram_buffer = staging_buffer_.ensure(buffer_size);
#endif

        asio::async_read(
            *socket_, asio::buffer(dram_buffer, buffer_size),
            [this, addr, dram_buffer, staged, self](
                const asio::error_code& ec, std::size_t transferred_bytes) {
                if (ec) {
                    LOG(ERROR)
                        << "ClientSession::readBody failed. "
                        << "Attempt to read data " << static_cast<void*>(addr)
                        << " using buffer " << static_cast<void*>(dram_buffer)
                        << ". Error: " << ec.message()
                        << " (value: " << ec.value() << ")";
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }

                bool progress_accepted = !progress_timeout_committed_;
                if (progress_accepted && transferred_bytes > 0) {
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
                    progress_accepted =
                        acceptProgressForTest(kSessionReadBodySuccess);
#else
                    progress_accepted = acceptProgress();
#endif
                }
                if (!progress_accepted) {
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
                if (cuda_device_ >= 0 && !staged) {
                    cudaSetDevice(cuda_device_);
#ifdef USE_MACA
                    cudaError_t cuda_status =
                        copyTcpCudaMemory(addr + total_transferred_bytes_,
                                          dram_buffer, transferred_bytes);
#else
                    cudaError_t cuda_status =
                        cudaMemcpy(addr + total_transferred_bytes_, dram_buffer,
                                   transferred_bytes, cudaMemcpyDefault);
#endif
                    if (cuda_status != cudaSuccess) {
                        LOG(ERROR)
                            << "ClientSession::readBody failed to copy to CUDA "
                               "memory. "
                            << "Error: " << cudaGetErrorString(cuda_status);
                        finalize(TransferStatusEnum::FAILED, false);
                        return;
                    }
                }
#endif
#ifdef MOONCAKE_TCP_ASCEND
                if (ascend_device_ >= 0) {
                    auto status = copyTcpAscendMemory(
                        addr + total_transferred_bytes_, dram_buffer,
                        transferred_bytes, ascend_device_,
                        ACL_MEMCPY_HOST_TO_DEVICE);
                    if (status != ACL_SUCCESS) {
                        LOG(ERROR) << "TCP Ascend H2D copy failed: " << status;
                        finalize(TransferStatusEnum::FAILED, false);
                        return;
                    }
                }
#endif
                total_transferred_bytes_ += transferred_bytes;
                readBody();
            });
    }

    void writeBody() {
        auto self(shared_from_this());
        uint64_t size = le64toh(header_.size);
        char* addr = local_buffer_;

        size_t buffer_size =
            std::min(getChunkSize(), size - total_transferred_bytes_);
        if (buffer_size == 0) {
            releaseStaging();
            if (v2_) {
                if (write_abort_requested_) {
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                // Completion comes from the server's acknowledgment, whose
                // read is already in flight (armed in writeHeader) and may
                // have finished first.
                write_body_done_ = true;
                if (write_acked_ok_) {
                    finalize(TransferStatusEnum::COMPLETED, true);
                } else {
                    // From here a well-behaved server owes at most one
                    // chunk's apply plus the frame; a legacy peer behind a
                    // stale descriptor may owe nothing, ever.
                    armStatusDeadline();
                }
            } else {
                // v1: no acknowledgment exists in the protocol; this only
                // means the payload left the initiator (#2086).
                finalize(TransferStatusEnum::COMPLETED, true);
            }
            return;
        }

        char* dram_buffer = addr + total_transferred_bytes_;

#if defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_HIP) ||  \
    defined(USE_MLU) || defined(USE_MACA) || defined(USE_HYGON) || \
    defined(USE_COREX) || defined(USE_SUPA)
        if (cuda_device_ >= 0) {
            if (staging_slot_) {
                // Whole request already staged into the pinned slot; stream
                // the remaining bytes straight from it.
                dram_buffer = staging_slot_->buffer + total_transferred_bytes_;
            } else {
                if (total_transferred_bytes_ == 0) {
                    // Fast path: stage the whole request into a pinned slot
                    // with one async copy, then send from it. Any failure
                    // falls through to the legacy per-chunk staging below.
                    auto* pool = GpuStagingPool::instance();
                    if (auto* slot = pool->acquire(static_cast<size_t>(size),
                                                   cuda_device_)) {
                        if (pool->stageDeviceToHostAsync(
                                slot, addr, static_cast<size_t>(size))) {
                            staging_slot_ = slot;
                            staging_copy_submitted_ = true;
                            staging_copy_pending_ = true;
                            awaitStagingCopy(self, [this] { writeBody(); });
                            return;
                        }
                        pool->release(slot);
                    }
                }
                dram_buffer = staging_buffer_.ensure(buffer_size);
                cudaSetDevice(cuda_device_);
#ifdef USE_MACA
                cudaError_t cuda_status = copyTcpCudaMemory(
                    dram_buffer, addr + total_transferred_bytes_, buffer_size);
#else
                cudaError_t cuda_status =
                    cudaMemcpy(dram_buffer, addr + total_transferred_bytes_,
                               buffer_size, cudaMemcpyDefault);
#endif
                if (cuda_status != cudaSuccess) {
                    LOG(ERROR) << "ClientSession::writeBody failed to copy "
                                  "from CUDA memory. "
                               << "Error: " << cudaGetErrorString(cuda_status);
                    abortWrite();
                    return;
                }
            }
        }
#endif

#ifdef MOONCAKE_TCP_ASCEND
        if (ascend_device_ >= 0) {
            dram_buffer = staging_buffer_.ensure(buffer_size);
            auto status = copyTcpAscendMemory(
                dram_buffer, addr + total_transferred_bytes_, buffer_size,
                ascend_device_, ACL_MEMCPY_DEVICE_TO_HOST);
            if (status != ACL_SUCCESS) {
                LOG(ERROR) << "TCP Ascend D2H copy failed: " << status;
                abortWrite();
                return;
            }
        }
#endif

        write_body_in_flight_ = true;
        asio::async_write(
            *socket_, asio::buffer(dram_buffer, buffer_size),
            [this, addr, dram_buffer, self](const asio::error_code& ec,
                                            std::size_t transferred_bytes) {
                write_body_in_flight_ = false;
                if (ec) {
                    LOG(ERROR)
                        << "ClientSession::writeBody failed. "
                        << "Attempt to write data " << static_cast<void*>(addr)
                        << " using buffer " << static_cast<void*>(dram_buffer)
                        << ". Error: " << ec.message()
                        << " (value: " << ec.value() << ")";
                    abortWrite();
                    return;
                }
                if (write_abort_requested_) {
                    // An early ACK failure or a committed progress timeout
                    // closed the socket while this operation still owned the
                    // caller's source buffer. It is safe to publish failure
                    // now that the handler has run.
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                if (transferred_bytes > 0 && !acceptProgress()) {
                    finalize(TransferStatusEnum::FAILED, false);
                    return;
                }
                total_transferred_bytes_ += transferred_bytes;
                writeBody();
            });
    }
};

struct TcpContext {
    TcpContext(TcpIoPool& pool, uint16_t port, ValidateAddrFn validate_addr,
               std::optional<uint8_t> dscp = std::nullopt)
        : pool_(pool),
          io_context(pool.context(0)),
          acceptor(io_context),
          validate_addr_(std::move(validate_addr)),
          dscp_(dscp) {
        // The acceptor binds without SO_REUSEADDR. TcpTransport::install()
        // finds a free port by binding candidates, and with the option a bind
        // succeeds on a port that another socket has bound with the same
        // option but does not listen on yet.
        std::error_code ec;
        asio::ip::tcp::endpoint endpoint(asio::ip::tcp::v6(), port);

        acceptor.open(endpoint.protocol(), ec);
        if (!ec) {
            acceptor.set_option(asio::ip::v6_only(false), ec);
            if (!ec) acceptor.bind(endpoint, ec);
            if (!ec)
                acceptor.listen(asio::socket_base::max_listen_connections, ec);
            if (!ec) {
                if (dscp_.has_value()) {
                    applyTcpFdDscp(acceptor.native_handle(), *dscp_,
                                   /*is_v6=*/true, /*is_v4_mapped=*/true);
                }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
                recordListenerDscpForTest(acceptor.native_handle(),
                                          /*is_v6=*/true);
#endif
                return;
            }
            std::error_code close_ec;
            acceptor.close(close_ec);
        }
        const std::error_code ipv6_error = ec;
        // The IPv4 listener is for hosts without IPv6. A port that another
        // socket holds over IPv6 is busy even when its IPv4 side is free.
        if (ipv6_error == asio::error::address_in_use) {
            listen_error_ = ipv6_error;
            return;
        }
        asio::ip::tcp::endpoint endpoint_v4(asio::ip::tcp::v4(), port);
        acceptor.open(endpoint_v4.protocol(), ec);
        if (!ec) acceptor.bind(endpoint_v4, ec);
        if (!ec) acceptor.listen(asio::socket_base::max_listen_connections, ec);
        if (!ec) {
            if (dscp_.has_value()) {
                applyTcpFdDscp(acceptor.native_handle(), *dscp_,
                               /*is_v6=*/false, /*is_v4_mapped=*/false);
            }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
            recordListenerDscpForTest(acceptor.native_handle(),
                                      /*is_v6=*/false);
#endif
            LOG(ERROR) << "Failed to set up IPv6 dual-stack listener: "
                       << ipv6_error.message()
                       << " (error code: " << ipv6_error.value() << ")";
            return;
        }
        // Not logged here: the caller tries other ports and reports the last
        // error if none of them can be used.
        listen_error_ = ec;
        acceptor.close(ec);
    }

    // Empty when the acceptor listens on the port.
    const std::error_code& listenError() const { return listen_error_; }

    void doAccept() {
        // Round-robin each accepted connection onto a shard so ServerSession
        // I/O spreads across io threads. The accept handler runs on shard 0
        // (the acceptor's context); the accepted socket lives on the target
        // shard, so start its session there.
        acceptor.async_accept(
            pool_.context(pool_.nextShardIndex()),
            [this](asio::error_code ec, tcpsocket socket) {
                if (!ec) {
                    asio::error_code nodelay_ec;
                    socket.set_option(asio::ip::tcp::no_delay(true),
                                      nodelay_ec);
                    if (dscp_.has_value()) {
                        asio::error_code ep_ec;
                        auto local_ep = socket.local_endpoint(ep_ec);
                        const bool is_v6 = !ep_ec && local_ep.protocol() ==
                                                         asio::ip::tcp::v6();
                        asio::error_code remote_ec;
                        auto remote_ep = socket.remote_endpoint(remote_ec);
                        const bool is_v4_mapped =
                            is_v6 && !remote_ec &&
                            remote_ep.address().is_v6() &&
                            remote_ep.address().to_v6().is_v4_mapped();
                        applyTcpSocketDscp(socket, *dscp_, is_v6, is_v4_mapped);
                    }
#ifdef MOONCAKE_TCP_TRANSPORT_TEST_HOOKS
                    invokeSocketOptionsObserverHook(true, socket);
#endif
                    auto socket_ptr =
                        std::make_shared<tcpsocket>(std::move(socket));
                    auto session = std::make_shared<ServerSession>(
                        socket_ptr, validate_addr_);
                    asio::post(socket_ptr->get_executor(),
                               [session] { session->start(); });
                }
                doAccept();
            });
    }

    TcpIoPool& pool_;
    asio::io_context& io_context;
    asio::ip::tcp::acceptor acceptor;
    ValidateAddrFn validate_addr_;
    std::optional<uint8_t> dscp_;
    std::error_code listen_error_;
};
