// Copyright 2026 KVCache.AI
#include "tent/transport/hp_tcp/hp_tcp_server.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <functional>
#include <future>
#include <utility>

#include <glog/logging.h>

#include "tent/metrics/tent_metrics.h"
#include "tent/transport/hp_tcp/hp_tcp_protocol.h"
#include "tent/transport/hp_tcp/hp_tcp_socket_observability.h"

namespace mooncake::tent {
#if TENT_METRICS_ENABLED
namespace {
TentMetrics::ProtocolErrorKind protocolErrorKind(
    HighPerformanceTcpFrameError error) {
    switch (error) {
        case HighPerformanceTcpFrameError::kInvalidSize:
            return TentMetrics::ProtocolErrorKind::InvalidSize;
        case HighPerformanceTcpFrameError::kBadMagic:
            return TentMetrics::ProtocolErrorKind::BadMagic;
        case HighPerformanceTcpFrameError::kBadVersion:
            return TentMetrics::ProtocolErrorKind::BadVersion;
        case HighPerformanceTcpFrameError::kInvalidReserved:
            return TentMetrics::ProtocolErrorKind::InvalidReserved;
        case HighPerformanceTcpFrameError::kBadOpcode:
            return TentMetrics::ProtocolErrorKind::BadOpcode;
        case HighPerformanceTcpFrameError::kBadLength:
            return TentMetrics::ProtocolErrorKind::BadLength;
        case HighPerformanceTcpFrameError::kInvalidStatus:
            return TentMetrics::ProtocolErrorKind::InvalidStatus;
        case HighPerformanceTcpFrameError::kNone:
            return TentMetrics::ProtocolErrorKind::InvalidReserved;
    }
    return TentMetrics::ProtocolErrorKind::InvalidReserved;
}
}  // namespace
#endif

class HighPerformanceTcpServer::Session
    : public std::enable_shared_from_this<HighPerformanceTcpServer::Session> {
   public:
    Session(HighPerformanceTcpServer* parent, size_t worker_id,
            std::shared_ptr<asio::ip::tcp::socket> socket, Config config,
            HighPerformanceTcpBufferRegistry* registry)
        : parent_(parent),
          worker_id_(worker_id),
          socket_(std::move(socket)),
          config_(std::move(config)),
          registry_(registry),
          timer_(socket_->get_executor()) {}

    void start() { readHeader(); }

    void cancel() {
        forced_close_ = true;
        cancelTimer();
#if TENT_METRICS_ENABLED
        sampleSocket(true);
#endif
        std::error_code ignored;
        socket_->cancel(ignored);
        socket_->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
        socket_->close(ignored);
        // Every live session always has exactly one async socket operation
        // outstanding. Its callback performs the final lease release and
        // registry removal, so cancel() never publishes closure early.
    }

   private:
    template <typename Function>
    void runHandler(Function&& function) noexcept {
        try {
            function();
        } catch (const std::exception& error) {
            LOG(ERROR) << "HP TCP server handler failed: " << error.what();
            finishClosed();
        } catch (...) {
            LOG(ERROR) << "HP TCP server handler failed";
            finishClosed();
        }
    }

    void readHeader() {
        if (forced_close_) {
            finishClosed();
            return;
        }
#if TENT_METRICS_ENABLED
        if (request_epoch_ != 0) sampleSocket(false);
#endif
        lease_.reset();
        body_offset_ = 0;
        header_offset_ = 0;
        ++request_epoch_;
        cancelTimer();
        // A newly accepted peer must send its first byte within the progress
        // deadline so an empty connection cannot hold a bounded session slot.
        // Once a request has completed, waiting for the next request is
        // connection-pool idle time rather than stalled I/O.
        if (request_epoch_ == 1) armProgressTimer(request_epoch_);
        readHeaderChunk();
    }

    void readHeaderChunk() {
        auto self = shared_from_this();
        socket_->async_read_some(
            asio::buffer(request_bytes_.data() + header_offset_,
                         request_bytes_.size() - header_offset_),
            [self](const std::error_code& error, size_t bytes) {
                self->runHandler([&] {
                    if (self->forced_close_) {
                        self->finishClosed();
                        return;
                    }
                    if (error || bytes == 0) {
                        self->finishClosed();
                        return;
                    }
                    self->header_offset_ += bytes;
                    // A reused stream may remain idle indefinitely. Once any
                    // byte of its next frame arrives, each partial read must
                    // make progress before the deadline.
                    if (self->header_offset_ == self->request_bytes_.size()) {
                        self->handleHeader();
                    } else {
                        self->armProgressTimer(self->request_epoch_);
                        self->readHeaderChunk();
                    }
                });
            });
    }

    void handleHeader() {
        HighPerformanceTcpStatus wire_error =
            HighPerformanceTcpStatus::kInternalError;
        HighPerformanceTcpFrameError frame_error =
            HighPerformanceTcpFrameError::kNone;
        const Status decoded = DecodeHighPerformanceTcpRequest(
            request_bytes_.data(), request_bytes_.size(), &request_,
            &wire_error, &frame_error);
        if (!decoded.ok()) {
#if TENT_METRICS_ENABLED
            TentMetrics::instance().recordProtocolError(
                TransportType::HP_TCP, protocolErrorKind(frame_error));
#endif
            request_.request_id = 0;
            sendResponse(wire_error, 0, true);
            return;
        }
        if (request_.length > config_.max_transfer_bytes) {
#if TENT_METRICS_ENABLED
            TentMetrics::instance().recordProtocolError(
                TransportType::HP_TCP,
                TentMetrics::ProtocolErrorKind::BadLength);
#endif
            sendResponse(HighPerformanceTcpStatus::kBadLength, 0, true);
            return;
        }

        HighPerformanceTcpStatus wire_status =
            HighPerformanceTcpStatus::kInternalError;
        const Status lease_status = registry_->acquireRemoteLease(
            request_.remote_addr, request_.length, request_.registration_id,
            request_.opcode, &lease_, &wire_status);
        if (!lease_status.ok()) {
            if (request_.opcode == HighPerformanceTcpOpcode::kWrite) {
                // The client sends the complete WRITE body before reading the
                // response. Consume exactly this rejected frame under the
                // normal progress deadline, then reply and close the stream.
                body_offset_ = 0;
                discardRejectedWriteBody(wire_status);
            } else {
                sendResponse(wire_status, 0, true);
            }
            return;
        }

        armProgressTimer(request_epoch_);
        if (request_.opcode == HighPerformanceTcpOpcode::kRead) {
            // The response says the entire requested range is valid. The
            // client still completes only after all payload bytes arrive.
            sendResponse(HighPerformanceTcpStatus::kOk, request_.length, false,
                         [self = shared_from_this()] {
                             self->body_offset_ = 0;
                             self->writeReadBodyChunk();
                         });
        } else {
            body_offset_ = 0;
            readWriteBodyChunk();
        }
    }

    void discardRejectedWriteBody(HighPerformanceTcpStatus status) {
        if (body_offset_ == request_.length) {
            sendResponse(status, 0, true);
            return;
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            discard_bytes_.size(), request_.length - body_offset_));
        armProgressTimer(request_epoch_);
        auto self = shared_from_this();
        asio::async_read(
            *socket_, asio::buffer(discard_bytes_.data(), chunk),
            [self, status, chunk](const std::error_code& error, size_t bytes) {
                self->runHandler([&] {
                    if (self->forced_close_) {
                        self->finishClosed();
                        return;
                    }
                    if (error || bytes != chunk) {
                        self->finishClosed();
                        return;
                    }
                    self->body_offset_ += bytes;
                    self->discardRejectedWriteBody(status);
                });
            });
    }

    uint8_t* remoteDataAt(uint64_t offset) {
        return static_cast<uint8_t*>(lease_.data()) +
               (request_.remote_addr - lease_.base()) + offset;
    }

    void writeReadBodyChunk() {
        if (body_offset_ == request_.length) {
            lease_.reset();
            readHeader();
            return;
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            config_.chunk_size, request_.length - body_offset_));
        auto self = shared_from_this();
        asio::async_write(
            *socket_, asio::buffer(remoteDataAt(body_offset_), chunk),
            [self, chunk](const std::error_code& error, size_t bytes) {
                self->runHandler([&] {
                    if (self->forced_close_) {
                        self->finishClosed();
                        return;
                    }
                    if (error || bytes != chunk) {
                        self->finishClosed();
                        return;
                    }
                    self->body_offset_ += bytes;
                    self->armProgressTimer(self->request_epoch_);
                    self->writeReadBodyChunk();
                });
            });
    }

    void readWriteBodyChunk() {
        if (body_offset_ == request_.length) {
            // The final async_read callback has returned: every byte is now in
            // destination DRAM and no socket callback can touch the range.
            lease_.reset();
            armProgressTimer(request_epoch_);
            sendResponse(HighPerformanceTcpStatus::kOk, request_.length, false,
                         [self = shared_from_this()] { self->readHeader(); });
            return;
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            config_.chunk_size, request_.length - body_offset_));
        auto self = shared_from_this();
        asio::async_read(
            *socket_, asio::buffer(remoteDataAt(body_offset_), chunk),
            [self, chunk](const std::error_code& error, size_t bytes) {
                self->runHandler([&] {
                    if (self->forced_close_) {
                        self->finishClosed();
                        return;
                    }
                    if (error || bytes != chunk) {
                        self->finishClosed();
                        return;
                    }
                    self->body_offset_ += bytes;
                    self->armProgressTimer(self->request_epoch_);
                    self->readWriteBodyChunk();
                });
            });
    }

    void sendResponse(HighPerformanceTcpStatus status, uint64_t committed,
                      bool close_after,
                      std::function<void()> continuation = {}) {
        response_bytes_ = EncodeHighPerformanceTcpResponse(
            {status, request_.request_id, committed});
        // Error responses are I/O too: arm a deadline even when request
        // validation failed before a lease was acquired.
        armProgressTimer(request_epoch_);
        auto self = shared_from_this();
        asio::async_write(
            *socket_, asio::buffer(response_bytes_),
            [self, close_after, continuation = std::move(continuation)](
                const std::error_code& error, size_t bytes) mutable {
                self->runHandler([&] {
                    if (self->forced_close_) {
                        self->finishClosed();
                        return;
                    }
                    if (error || bytes != kHighPerformanceTcpResponseSize) {
                        self->finishClosed();
                        return;
                    }
                    if (close_after) {
                        self->finishClosed();
                        return;
                    }
                    self->armProgressTimer(self->request_epoch_);
                    if (continuation) {
                        continuation();
                    } else {
                        self->readHeader();
                    }
                });
            });
    }

    void armProgressTimer(uint64_t epoch) {
        const uint64_t generation = ++timer_generation_;
        timer_.expires_after(
            std::chrono::milliseconds(config_.progress_timeout_ms));
        auto self = shared_from_this();
        timer_.async_wait(
            [self, epoch, generation](const std::error_code& error) {
                if (error == asio::error::operation_aborted) return;
                if (error || epoch != self->request_epoch_ ||
                    generation != self->timer_generation_) {
                    return;
                }
                self->forced_close_ = true;
#if TENT_METRICS_ENABLED
                self->sampleSocket(true);
#endif
                std::error_code ignored;
                self->socket_->cancel(ignored);
                self->socket_->shutdown(asio::ip::tcp::socket::shutdown_both,
                                        ignored);
                self->socket_->close(ignored);
                // Finalization waits for the canceled body/response callback.
            });
    }

    void cancelTimer() {
        ++timer_generation_;
        try {
            timer_.cancel();
        } catch (const std::exception&) {
        }
    }

    void finishClosed() {
        if (closed_) return;
        closed_ = true;
        cancelTimer();
#if TENT_METRICS_ENABLED
        sampleSocket(true);
#endif
        std::error_code ignored;
        socket_->cancel(ignored);
        socket_->shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
        socket_->close(ignored);
        lease_.reset();
        parent_->onSessionClosed(worker_id_, shared_from_this());
    }

#if TENT_METRICS_ENABLED
    void sampleSocket(bool force) {
        constexpr uint64_t kSampleInterval = 256;
        if (force && socket_observation_finalized_) return;
        if (!force && ++socket_sample_tick_ % kSampleInterval != 0) return;
        if (force) socket_observation_finalized_ = true;
        TcpSocketObservation observation;
        if (!ReadTcpSocketObservation(*socket_, &observation)) return;
        const uint32_t retransmit_delta =
            observation.total_retransmissions >= last_total_retransmissions_
                ? observation.total_retransmissions -
                      last_total_retransmissions_
                : observation.total_retransmissions;
        last_total_retransmissions_ = observation.total_retransmissions;
        TentMetrics::instance().recordTcpSocketSample(
            TransportType::HP_TCP, TentMetrics::StreamConnectionRole::Server,
            retransmit_delta, observation.rtt_us,
            observation.congestion_window_segments);
    }
#endif

    HighPerformanceTcpServer* parent_;
    size_t worker_id_;
    std::shared_ptr<asio::ip::tcp::socket> socket_;
    Config config_;
    HighPerformanceTcpBufferRegistry* registry_;
    asio::steady_timer timer_;

    std::array<uint8_t, kHighPerformanceTcpRequestSize> request_bytes_{};
    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes_{};
    std::array<uint8_t, 4096> discard_bytes_{};
    HighPerformanceTcpRequestFrame request_;
    HighPerformanceTcpBufferRegistry::Lease lease_;
    size_t header_offset_{0};
    uint64_t body_offset_{0};
    uint64_t request_epoch_{0};
    uint64_t timer_generation_{0};
    bool forced_close_{false};
    bool closed_{false};
#if TENT_METRICS_ENABLED
    uint32_t last_total_retransmissions_{0};
    uint64_t socket_sample_tick_{0};
    bool socket_observation_finalized_{false};
#endif
};

HighPerformanceTcpServer::HighPerformanceTcpServer(
    Config config, HighPerformanceTcpBufferRegistry* registry,
    HighPerformanceTcpWorkers* workers)
    : config_(std::move(config)), registry_(registry), workers_(workers) {
    if (workers_ != nullptr) sessions_.resize(workers_->workerCount());
}

HighPerformanceTcpServer::~HighPerformanceTcpServer() {
    (void)stop();
    DCHECK(workers_ == nullptr ||
           active_sessions_.load(std::memory_order_acquire) == 0)
        << "HP TCP server destroyed with active sessions";
}

bool HighPerformanceTcpServer::reserveConnection() {
    size_t current = active_sessions_.load(std::memory_order_acquire);
    while (current < config_.max_connections) {
        if (active_sessions_.compare_exchange_weak(current, current + 1,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
#if TENT_METRICS_ENABLED
            TentMetrics::instance().recordStreamConnection(
                TransportType::HP_TCP,
                TentMetrics::StreamConnectionRole::Server, 1);
#endif
            return true;
        }
    }
    return false;
}

void HighPerformanceTcpServer::releaseConnection() {
    size_t previous = active_sessions_.load(std::memory_order_acquire);
    while (previous != 0 &&
           !active_sessions_.compare_exchange_weak(previous, previous - 1,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
    }
    if (previous == 0) {
        LOG(ERROR) << "HP TCP active-session accounting underflow";
        return;
    }
#if TENT_METRICS_ENABLED
    TentMetrics::instance().recordStreamConnection(
        TransportType::HP_TCP, TentMetrics::StreamConnectionRole::Server, -1);
#endif
    if (previous == 1) {
        std::lock_guard<std::mutex> lock(sessions_wait_mutex_);
        sessions_wait_cv_.notify_all();
    }
}

Status HighPerformanceTcpServer::start(uint16_t* bound_port) {
    if (bound_port == nullptr || registry_ == nullptr || workers_ == nullptr ||
        workers_->workerCount() == 0 || config_.chunk_size == 0 ||
        config_.max_transfer_bytes == 0 || config_.progress_timeout_ms == 0 ||
        config_.max_connections == 0) {
        return Status::InvalidArgument(
            "invalid HP TCP server configuration" LOC_MARK);
    }
    if (started_.exchange(true, std::memory_order_acq_rel)) {
        return Status::InvalidArgument(
            "HP TCP server already started" LOC_MARK);
    }

    try {
        asio::ip::tcp::endpoint endpoint;
        if (config_.bind_address.empty()) {
            endpoint =
                asio::ip::tcp::endpoint(asio::ip::tcp::v4(), config_.port);
        } else {
            endpoint = asio::ip::tcp::endpoint(
                asio::ip::make_address(config_.bind_address), config_.port);
        }
        acceptor_ = std::make_unique<asio::ip::tcp::acceptor>(accept_io_);
        acceptor_->open(endpoint.protocol());
        acceptor_->set_option(asio::socket_base::reuse_address(true));
        acceptor_->bind(endpoint);
        acceptor_->listen(asio::socket_base::max_listen_connections);
        *bound_port = acceptor_->local_endpoint().port();
        accept_guard_.emplace(asio::make_work_guard(accept_io_));
        stopping_.store(false, std::memory_order_release);
        Status accept_status = startAccept();
        if (!accept_status.ok()) {
            std::error_code ignored;
            acceptor_->close(ignored);
            accept_guard_->reset();
            started_.store(false, std::memory_order_release);
            acceptor_.reset();
            accept_guard_.reset();
            return accept_status;
        }
        accept_thread_ = std::thread([this] {
            try {
                accept_io_.run();
            } catch (const std::exception& error) {
                LOG(ERROR) << "HP TCP accept loop failed: " << error.what();
                stopping_.store(true, std::memory_order_release);
            } catch (...) {
                LOG(ERROR) << "HP TCP accept loop failed";
                stopping_.store(true, std::memory_order_release);
            }
        });
        return Status::OK();
    } catch (const std::exception& error) {
        started_.store(false, std::memory_order_release);
        acceptor_.reset();
        accept_guard_.reset();
        return Status::InternalError(
            std::string("HP TCP listener start failed: ") + error.what() +
            LOC_MARK);
    }
}

Status HighPerformanceTcpServer::startAccept() {
    if (stopping_.load(std::memory_order_acquire) || !acceptor_ ||
        !acceptor_->is_open()) {
        return Status::OK();
    }
    try {
        const size_t worker_id =
            next_worker_.fetch_add(1, std::memory_order_relaxed) %
            workers_->workerCount();
        auto socket = std::make_shared<asio::ip::tcp::socket>(
            workers_->ioContext(worker_id));
        acceptor_->async_accept(*socket, [this, worker_id, socket](
                                             const std::error_code& error) {
            if (!error && !stopping_.load(std::memory_order_acquire)) {
                if (reserveConnection()) {
                    try {
                        asio::post(workers_->ioContext(worker_id),
                                   [this, worker_id, socket] {
                                       installAcceptedSocket(worker_id, socket);
                                   });
                    } catch (const std::exception& post_error) {
                        LOG(ERROR) << "HP TCP accepted-socket dispatch failed: "
                                   << post_error.what();
                        releaseConnection();
                        std::error_code ignored;
                        socket->close(ignored);
                    } catch (...) {
                        LOG(ERROR) << "HP TCP accepted-socket dispatch failed";
                        releaseConnection();
                        std::error_code ignored;
                        socket->close(ignored);
                    }
                } else {
                    std::error_code ignored;
                    socket->close(ignored);
                }
            }
            if (!stopping_.load(std::memory_order_acquire)) {
                Status next = startAccept();
                if (!next.ok()) {
                    LOG(ERROR)
                        << "HP TCP accept re-arm failed: " << next.ToString();
                    stopping_.store(true, std::memory_order_release);
                    std::error_code ignored;
                    if (acceptor_) acceptor_->close(ignored);
                    if (accept_guard_) accept_guard_->reset();
                }
            }
        });
        return Status::OK();
    } catch (const std::exception& error) {
        return Status::InternalError(
            std::string("HP TCP accept initiation failed: ") + error.what() +
            LOC_MARK);
    } catch (...) {
        return Status::InternalError(
            "HP TCP accept initiation failed" LOC_MARK);
    }
}

void HighPerformanceTcpServer::installAcceptedSocket(
    size_t worker_id, std::shared_ptr<asio::ip::tcp::socket> socket) {
    if (stopping_.load(std::memory_order_acquire)) {
        std::error_code ignored;
        socket->close(ignored);
        releaseConnection();
        return;
    }
    std::shared_ptr<Session> session;
    try {
        // READ response headers and payloads are separate writes. Do not wait
        // for a delayed ACK before sending a short payload on a reused socket.
        socket->set_option(asio::ip::tcp::no_delay(true));
        session = std::make_shared<Session>(this, worker_id, socket, config_,
                                            registry_);
        sessions_[worker_id].insert(session);
        session->start();
    } catch (const std::exception& start_error) {
        LOG(ERROR) << "HP TCP server session start failed: "
                   << start_error.what();
        if (session) sessions_[worker_id].erase(session);
        std::error_code ignored;
        socket->cancel(ignored);
        socket->close(ignored);
        releaseConnection();
    } catch (...) {
        LOG(ERROR) << "HP TCP server session start failed";
        if (session) sessions_[worker_id].erase(session);
        std::error_code ignored;
        socket->cancel(ignored);
        socket->close(ignored);
        releaseConnection();
    }
}

void HighPerformanceTcpServer::onSessionClosed(
    size_t worker_id, const std::shared_ptr<Session>& session) {
    if (worker_id < sessions_.size()) sessions_[worker_id].erase(session);
    releaseConnection();
}

Status HighPerformanceTcpServer::stopAccepting() {
    if (!started_.load(std::memory_order_acquire)) return Status::OK();
    if (stopping_.exchange(true, std::memory_order_acq_rel)) {
        if (accept_thread_.joinable()) accept_thread_.join();
        return Status::OK();
    }

    if (accept_thread_.joinable()) {
        auto done = std::make_shared<std::promise<void>>();
        auto future = done->get_future();
        try {
            asio::post(accept_io_, [this, done] {
                std::error_code ignored;
                if (acceptor_) {
                    acceptor_->cancel(ignored);
                    acceptor_->close(ignored);
                }
                if (accept_guard_) accept_guard_->reset();
                done->set_value();
            });
            future.wait();
        } catch (...) {
            std::error_code ignored;
            if (acceptor_) acceptor_->close(ignored);
            if (accept_guard_) accept_guard_->reset();
        }
        accept_thread_.join();
    }
    return Status::OK();
}

void HighPerformanceTcpServer::cancelWorkerSessions(size_t worker_id) {
    if (worker_id >= sessions_.size()) return;
    // Copy because Session::finishClosed erases from this set later.
    std::vector<std::shared_ptr<Session>> copy(sessions_[worker_id].begin(),
                                               sessions_[worker_id].end());
    for (const auto& session : copy) session->cancel();
}

Status HighPerformanceTcpServer::cancelAll() {
    if (workers_ == nullptr || active_sessions_.load() == 0) {
        return Status::OK();
    }
    if (workers_->onWorkerThread()) {
        return Status::InvalidArgument(
            "HP TCP server cancelAll cannot block a worker" LOC_MARK);
    }
    if (!workers_->controlContextAvailable()) {
        return active_sessions_.load() == 0
                   ? Status::OK()
                   : Status::InternalError(
                         "HP TCP worker contexts unavailable with live "
                         "sessions" LOC_MARK);
    }

    try {
        for (size_t i = 0; i < workers_->workerCount(); ++i) {
            asio::post(workers_->ioContext(i),
                       [this, i] { cancelWorkerSessions(i); });
        }
    } catch (const std::exception& error) {
        return Status::InternalError(
            std::string("HP TCP server cancellation post failed: ") +
            error.what() + LOC_MARK);
    }
    CHECK_STATUS(workers_->barrier());

    std::unique_lock<std::mutex> lock(sessions_wait_mutex_);
    sessions_wait_cv_.wait(lock, [&] {
        return active_sessions_.load(std::memory_order_acquire) == 0;
    });
    return Status::OK();
}

Status HighPerformanceTcpServer::stop() {
    Status first = stopAccepting();
    Status canceled = cancelAll();
    acceptor_.reset();
    accept_guard_.reset();
    started_.store(false, std::memory_order_release);
    if (!first.ok()) return first;
    return canceled;
}

}  // namespace mooncake::tent
