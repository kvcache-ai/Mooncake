// Copyright 2026 KVCache.AI
#include "tent/transport/hp_tcp/hp_tcp_client.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <deque>
#include <limits>
#include <optional>
#include <utility>

#include <glog/logging.h>

namespace mooncake::tent {
class HighPerformanceTcpClient::Lane
    : public std::enable_shared_from_this<HighPerformanceTcpClient::Lane> {
   public:
    Lane(HighPerformanceTcpClient* parent, asio::io_context& io, Config config,
         LaneKey key)
        : parent_(parent),
          config_(std::move(config)),
          key_(std::move(key)),
          resolver_(io),
          socket_(io),
          timer_(io) {}

    void enqueue(Operation operation) {
        try {
            queue_.push_back(std::move(operation));
        } catch (const std::exception& error) {
            LOG(ERROR) << "HP TCP lane enqueue failed: " << error.what();
            completeStandalone(std::move(operation), FAILED, 0);
            return;
        } catch (...) {
            LOG(ERROR) << "HP TCP lane enqueue failed";
            completeStandalone(std::move(operation), FAILED, 0);
            return;
        }
        if (!current_) startNext();
    }

    void cancelAll(TransferStatusEnum terminal) {
        cancelTimer();
        while (!queue_.empty()) {
            Operation operation = std::move(queue_.front());
            queue_.pop_front();
            completeStandalone(std::move(operation), terminal, 0);
        }
        if (!current_) {
            closeDirty();
            return;
        }
        forced_terminal_ = terminal;
        resolver_.cancel();
        closeDirty();
        // The outstanding async callback owns the final completion. Releasing
        // the operation (and its memory lease in the adapter) here would be a
        // use-after-free risk because Asio still owns the user buffer.
    }

    bool cancelRequest(uint64_t request_id) {
        for (auto it = queue_.begin(); it != queue_.end(); ++it) {
            if (it->request_id != request_id) continue;
            Operation operation = std::move(*it);
            queue_.erase(it);
            completeStandalone(std::move(operation), CANCELED, 0);
            return true;
        }
        if (!current_ || current_->request_id != request_id) return false;
        forced_terminal_ = CANCELED;
        cancelTimer();
        resolver_.cancel();
        closeDirty();
        // The live Asio callback owns final completion and buffer retirement.
        return true;
    }

   private:
    template <typename Function>
    void runHandler(uint64_t epoch, Function&& function) noexcept {
        if (!matches(epoch)) return;
        try {
            function();
        } catch (const std::exception& error) {
            LOG(ERROR) << "HP TCP client handler failed: " << error.what();
            if (matches(epoch)) {
                finishCurrent(FAILED, 0, false);
            }
        } catch (...) {
            LOG(ERROR) << "HP TCP client handler failed";
            if (matches(epoch)) {
                finishCurrent(FAILED, 0, false);
            }
        }
    }

    void startNext() {
        if (current_ || queue_.empty()) return;
        current_.emplace(std::move(queue_.front()));
        queue_.pop_front();
        ++operation_epoch_;
        forced_terminal_.reset();
        body_offset_ = 0;
        remote_write_outcome_unknown_ = false;
        request_bytes_ = EncodeHighPerformanceTcpRequest(
            {current_->opcode, current_->request_id, current_->registration_id,
             current_->remote_addr, current_->length});

        try {
            if (socket_.is_open()) {
                writeHeader(operation_epoch_);
            } else {
                resolve(operation_epoch_);
            }
        } catch (const std::exception& error) {
            LOG(ERROR) << "HP TCP async initiation failed: " << error.what();
            finishCurrent(FAILED, 0, false);
        } catch (...) {
            LOG(ERROR) << "HP TCP async initiation failed";
            finishCurrent(FAILED, 0, false);
        }
    }

    void resolve(uint64_t epoch) {
        armTimer(config_.connect_timeout_ms);
        auto self = shared_from_this();
        resolver_.async_resolve(
            key_.host, std::to_string(key_.port),
            [self, epoch](const std::error_code& error,
                          asio::ip::tcp::resolver::results_type results) {
                self->runHandler(epoch, [&] {
                    if (self->finishForcedIfAny()) return;
                    if (error) {
                        if (error == asio::error::host_not_found)
                            self->finishCurrent(
                                FAILED, 0, false,
                                HighPerformanceTcpStatus::kStaleRegistration);
                        else
                            self->finishIoError(error);
                        return;
                    }
                    self->connect(epoch, std::move(results));
                });
            });
    }

    void connect(uint64_t epoch,
                 asio::ip::tcp::resolver::results_type results) {
        std::error_code ignored;
        socket_.close(ignored);
        if (!current_->local_host.empty()) {
            if (results.empty()) {
                finishCurrent(FAILED, 0, false,
                              HighPerformanceTcpStatus::kStaleRegistration);
                return;
            }
            std::error_code error;
            socket_.open(results.begin()->endpoint().protocol(), error);
            if (error) {
                finishIoError(error);
                return;
            }
            const auto source =
                asio::ip::make_address(current_->local_host, error);
            if (error) {
                finishIoError(error);
                return;
            }
            socket_.bind(asio::ip::tcp::endpoint(source, 0), error);
            if (error) {
                finishIoError(error);
                return;
            }
        }
        auto self = shared_from_this();
        const auto connected = [self, epoch](const std::error_code& error) {
            self->runHandler(epoch, [&] {
                if (self->finishForcedIfAny()) return;
                if (error) {
                    if (error == asio::error::connection_refused)
                        self->finishCurrent(
                            FAILED, 0, false,
                            HighPerformanceTcpStatus::kStaleRegistration);
                    else
                        self->finishIoError(error);
                    return;
                }
                std::error_code option_error;
                self->socket_.set_option(asio::ip::tcp::no_delay(true),
                                         option_error);
                if (option_error) {
                    self->finishIoError(option_error);
                    return;
                }
                self->parent_->connections_created_.fetch_add(
                    1, std::memory_order_relaxed);
                self->writeHeader(epoch);
            });
        };
        if (!current_->local_host.empty()) {
            // The endpoint-range overload closes and reopens the socket while
            // trying endpoints, which discards the source bind above.
            socket_.async_connect(results.begin()->endpoint(), connected);
        } else {
            asio::async_connect(socket_, results,
                                [connected](const std::error_code& error,
                                            const asio::ip::tcp::endpoint&) {
                                    connected(error);
                                });
        }
    }

    void writeHeader(uint64_t epoch) {
        armTimer(config_.progress_timeout_ms);
        auto self = shared_from_this();
        if (current_->opcode == HighPerformanceTcpOpcode::kWrite) {
            const size_t first_chunk = static_cast<size_t>(
                std::min<uint64_t>(config_.chunk_size, current_->length));
            const size_t expected =
                kHighPerformanceTcpRequestSize + first_chunk;
            std::array<asio::const_buffer, 2> buffers = {
                asio::buffer(request_bytes_),
                asio::buffer(current_->local_addr, first_chunk)};
            asio::async_write(
                socket_, buffers,
                [self, epoch, first_chunk, expected](
                    const std::error_code& error, size_t bytes) {
                    self->runHandler(epoch, [&] {
                        // Any reported byte makes replay conservative: the
                        // peer may subsequently observe a complete request.
                        self->remote_write_outcome_unknown_ = bytes > 0;
                        if (self->finishForcedIfAny()) return;
                        if (error || bytes != expected) {
                            self->finishIoError(
                                error ? error : asio::error::operation_aborted);
                            return;
                        }
                        self->body_offset_ = first_chunk;
                        self->armTimer(self->config_.progress_timeout_ms);
                        if (self->body_offset_ == self->current_->length) {
                            self->readResponse(epoch);
                        } else {
                            self->writeBodyChunk(epoch);
                        }
                    });
                });
            return;
        }
        asio::async_write(
            socket_, asio::buffer(request_bytes_),
            [self, epoch](const std::error_code& error, size_t bytes) {
                self->runHandler(epoch, [&] {
                    if (self->finishForcedIfAny()) return;
                    if (error || bytes != kHighPerformanceTcpRequestSize) {
                        self->finishIoError(
                            error ? error : asio::error::operation_aborted);
                        return;
                    }
                    self->armTimer(self->config_.progress_timeout_ms);
                    self->readResponse(epoch);
                });
            });
    }

    void writeBodyChunk(uint64_t epoch) {
        if (body_offset_ == current_->length) {
            readResponse(epoch);
            return;
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            config_.chunk_size, current_->length - body_offset_));
        auto* data = static_cast<uint8_t*>(current_->local_addr) + body_offset_;
        auto self = shared_from_this();
        asio::async_write(
            socket_, asio::buffer(data, chunk),
            [self, epoch, chunk](const std::error_code& error, size_t bytes) {
                self->runHandler(epoch, [&] {
                    if (self->finishForcedIfAny()) return;
                    if (error || bytes != chunk) {
                        self->finishIoError(
                            error ? error : asio::error::operation_aborted);
                        return;
                    }
                    self->body_offset_ += bytes;
                    self->armTimer(self->config_.progress_timeout_ms);
                    self->writeBodyChunk(epoch);
                });
            });
    }

    void readResponse(uint64_t epoch) {
        auto self = shared_from_this();
        asio::async_read(
            socket_, asio::buffer(response_bytes_),
            [self, epoch](const std::error_code& error, size_t bytes) {
                self->runHandler(epoch, [&] {
                    if (self->finishForcedIfAny()) return;
                    if (error || bytes != kHighPerformanceTcpResponseSize) {
                        self->finishIoError(
                            error ? error : asio::error::operation_aborted);
                        return;
                    }
                    self->armTimer(self->config_.progress_timeout_ms);
                    HighPerformanceTcpResponseFrame response;
                    const Status decoded = DecodeHighPerformanceTcpResponse(
                        self->response_bytes_.data(),
                        self->response_bytes_.size(), &response);
                    if (!decoded.ok()) {
                        self->finishProtocolError();
                        return;
                    }
                    if (response.request_id != self->current_->request_id) {
                        self->finishProtocolError();
                        return;
                    }
                    if (response.status != HighPerformanceTcpStatus::kOk) {
                        self->finishRemoteError(response.status);
                        return;
                    }
                    if (response.committed_bytes != self->current_->length) {
                        self->finishProtocolError();
                        return;
                    }
                    if (self->current_->opcode ==
                        HighPerformanceTcpOpcode::kWrite) {
                        self->finishClean();
                    } else {
                        self->body_offset_ = 0;
                        self->readBodyChunk(epoch);
                    }
                });
            });
    }

    void readBodyChunk(uint64_t epoch) {
        if (body_offset_ == current_->length) {
            finishClean();
            return;
        }
        const size_t chunk = static_cast<size_t>(std::min<uint64_t>(
            config_.chunk_size, current_->length - body_offset_));
        auto* data = static_cast<uint8_t*>(current_->local_addr) + body_offset_;
        auto self = shared_from_this();
        asio::async_read(
            socket_, asio::buffer(data, chunk),
            [chunk](const std::error_code& error, size_t received) -> size_t {
                return error ? 0 : chunk - received;
            },
            [self, epoch, chunk](const std::error_code& error, size_t bytes) {
                self->runHandler(epoch, [&] {
                    if (self->finishForcedIfAny()) return;
                    if (error || bytes != chunk) {
                        self->finishIoError(
                            error ? error : asio::error::operation_aborted);
                        return;
                    }
                    self->body_offset_ += bytes;
                    self->armTimer(self->config_.progress_timeout_ms);
                    self->readBodyChunk(epoch);
                });
            });
    }

    void scheduleTimer(std::chrono::steady_clock::time_point target) {
        // Keep the existing wait armed when the new deadline is at or after it:
        // on expiry the callback checks active_deadline_ and re-arms if needed.
        // Re-arm immediately only when no timer is armed or the new deadline is
        // earlier (e.g. a shorter idle or connect timeout).
        if (timer_armed_ && target >= armed_deadline_) return;
        const uint64_t generation = ++timer_generation_;
        timer_armed_ = true;
        armed_deadline_ = target;
        timer_.expires_at(target);
        auto self = shared_from_this();
        timer_.async_wait([self, generation](const std::error_code& error) {
            if (error == asio::error::operation_aborted) return;
            if (error || generation != self->timer_generation_) return;
            self->timer_armed_ = false;
            const auto now = std::chrono::steady_clock::now();
            if (self->current_.has_value()) {
                if (!self->progress_active_) return;
                if (now < self->active_deadline_) {
                    self->scheduleTimer(self->active_deadline_);
                    return;
                }
                self->forced_terminal_ = TIMEOUT;
                self->resolver_.cancel();
                self->closeDirty();
                // The active resolve/socket callback completes the operation.
                // This makes timeout sticky without releasing the caller buffer
                // before the canceled I/O handler has quiesced.
                return;
            }
            if (self->idle_active_ && self->queue_.empty() &&
                self->socket_.is_open()) {
                if (now < self->active_deadline_) {
                    self->scheduleTimer(self->active_deadline_);
                    return;
                }
                self->idle_active_ = false;
                // Only the client knows that no request is in transit. Closing
                // here releases receiver capacity without racing a reused WRITE
                // against server-side eviction. The next operation reconnects.
                self->closeDirty();
            }
        });
    }

    void armTimer(uint64_t timeout_ms) {
        idle_active_ = false;
        progress_active_ = true;
        active_deadline_ = std::chrono::steady_clock::now() +
                           std::chrono::milliseconds(timeout_ms);
        scheduleTimer(active_deadline_);
    }

    void cancelTimer() {
        progress_active_ = false;
        idle_active_ = false;
        if (!timer_armed_) return;
        timer_armed_ = false;
        ++timer_generation_;
        try {
            timer_.cancel();
        } catch (const std::exception&) {
        }
    }

    void armIdleTimer() {
        if (current_ || !queue_.empty()) return;
        if (!socket_.is_open()) {
            cancelTimer();
            return;
        }
        progress_active_ = false;
        idle_active_ = true;
        active_deadline_ =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(config_.idle_connection_timeout_ms);
        scheduleTimer(active_deadline_);
    }

    bool matches(uint64_t epoch) const {
        return current_.has_value() && epoch == operation_epoch_;
    }

    bool finishForcedIfAny() {
        if (!forced_terminal_.has_value()) return false;
        const TransferStatusEnum terminal = *forced_terminal_;
        finishCurrent(terminal, 0, false);
        return true;
    }

    void closeDirty() {
        std::error_code ignored;
        if (socket_.is_open()) {
            socket_.cancel(ignored);
            socket_.shutdown(asio::ip::tcp::socket::shutdown_both, ignored);
            socket_.close(ignored);
        }
    }

    void finishProtocolError() { finishCurrent(FAILED, 0, false); }

    void finishRemoteError(HighPerformanceTcpStatus status) {
        finishCurrent(FAILED, 0, false, status);
    }

    void finishIoError(const std::error_code&) {
        const TransferStatusEnum terminal = forced_terminal_.value_or(FAILED);
        finishCurrent(terminal, 0, false);
    }

    void finishClean() {
        remote_write_outcome_unknown_ = false;
        finishCurrent(COMPLETED, current_->length, true);
    }

    void finishCurrent(
        TransferStatusEnum terminal, size_t bytes, bool keep_stream,
        std::optional<HighPerformanceTcpStatus> remote_status = std::nullopt) {
        if (!keep_stream) {
            cancelTimer();
            closeDirty();
        } else {
            progress_active_ = false;
        }
        Operation operation = std::move(*current_);
        if (terminal == FAILED && remote_write_outcome_unknown_ &&
            !remote_status.has_value()) {
            // A WRITE may have reached the peer without a valid ACK. Reuse the
            // existing terminal protocol classification so it cannot be
            // replayed through another transport.
            remote_status = HighPerformanceTcpStatus::kInternalError;
        }
        current_.reset();
        ++operation_epoch_;  // invalidate late timer/cancel callbacks
        forced_terminal_.reset();
        remote_write_outcome_unknown_ = false;
        completeStandalone(std::move(operation), terminal, bytes,
                           remote_status);
        startNext();
        armIdleTimer();
    }

    void completeStandalone(
        Operation operation, TransferStatusEnum terminal, size_t bytes,
        std::optional<HighPerformanceTcpStatus> remote_status = std::nullopt) {
        try {
            if (operation.complete)
                operation.complete(terminal, bytes, remote_status);
        } catch (const std::exception& error) {
            LOG(ERROR) << "HP TCP completion callback threw: " << error.what();
        } catch (...) {
            LOG(ERROR) << "HP TCP completion callback threw";
        }
        parent_->operationFinished();
    }

    HighPerformanceTcpClient* parent_;
    Config config_;
    LaneKey key_;
    asio::ip::tcp::resolver resolver_;
    asio::ip::tcp::socket socket_;
    asio::steady_timer timer_;
    std::deque<Operation> queue_;
    std::optional<Operation> current_;
    std::array<uint8_t, kHighPerformanceTcpRequestSize> request_bytes_{};
    std::array<uint8_t, kHighPerformanceTcpResponseSize> response_bytes_{};
    uint64_t operation_epoch_{0};
    uint64_t timer_generation_{0};
    bool timer_armed_{false};
    bool progress_active_{false};
    bool idle_active_{false};
    std::chrono::steady_clock::time_point armed_deadline_{};
    std::chrono::steady_clock::time_point active_deadline_{};
    uint64_t body_offset_{0};
    bool remote_write_outcome_unknown_{false};
    std::optional<TransferStatusEnum> forced_terminal_;
};

bool HighPerformanceTcpClient::LaneKey::operator==(const LaneKey& other) const {
    return peer_id == other.peer_id && incarnation == other.incarnation &&
           host == other.host && port == other.port && lane_id == other.lane_id;
}

size_t HighPerformanceTcpClient::LaneKeyHash::operator()(
    const LaneKey& key) const {
    size_t hash = std::hash<uint64_t>{}(key.peer_id);
    const auto mix = [&hash](size_t value) {
        hash ^= value + static_cast<size_t>(0x9e3779b97f4a7c15ULL) +
                (hash << 6U) + (hash >> 2U);
    };
    mix(std::hash<std::string>{}(key.incarnation));
    mix(std::hash<std::string>{}(key.host));
    mix(std::hash<uint16_t>{}(key.port));
    mix(std::hash<uint32_t>{}(key.lane_id));
    return hash;
}

HighPerformanceTcpClient::HighPerformanceTcpClient(
    Config config, HighPerformanceTcpWorkers* workers)
    : config_(std::move(config)), workers_(workers) {
    if (workers_ != nullptr) worker_states_.resize(workers_->workerCount());
}

HighPerformanceTcpClient::~HighPerformanceTcpClient() {
    if (workers_ != nullptr && workers_->controlContextAvailable() &&
        !workers_->onWorkerThread()) {
        (void)cancelAll(CANCELED);
    }
    DCHECK(workers_ == nullptr ||
           active_operations_.load(std::memory_order_acquire) == 0)
        << "HP TCP client destroyed with active operations";
}

void HighPerformanceTcpClient::operationStarted() {
    active_operations_.fetch_add(1, std::memory_order_acq_rel);
}

void HighPerformanceTcpClient::operationFinished() {
    const uint64_t previous =
        active_operations_.fetch_sub(1, std::memory_order_acq_rel);
    if (previous == 1) {
        std::lock_guard<std::mutex> lock(active_mutex_);
        active_cv_.notify_all();
    }
}

void HighPerformanceTcpClient::enqueueOnOwner(size_t owner_worker,
                                              Operation operation) {
    if (workers_ == nullptr || owner_worker >= worker_states_.size() ||
        !operation.complete) {
        if (operation.complete) {
            try {
                operation.complete(FAILED, 0, std::nullopt);
            } catch (...) {
                LOG(ERROR) << "HP TCP rejected-operation callback threw";
            }
        }
        return;
    }

    operationStarted();
    try {
        if (stopping_.load(std::memory_order_acquire) ||
            operation.local_addr == nullptr || operation.length == 0 ||
            operation.length > config_.max_transfer_bytes ||
            operation.host.empty() || operation.port == 0 ||
            operation.lane_id >= config_.connections_per_peer) {
            try {
                operation.complete(CANCELED, 0, std::nullopt);
            } catch (...) {
                LOG(ERROR) << "HP TCP rejected-operation callback threw";
            }
            operationFinished();
            return;
        }

        auto& lanes = worker_states_[owner_worker].lanes;
        for (auto it = lanes.begin(); it != lanes.end();) {
            if (it->first.peer_id == operation.peer_id &&
                it->first.incarnation != operation.incarnation) {
                it->second->cancelAll(CANCELED);
                it = lanes.erase(it);
            } else {
                ++it;
            }
        }

        LaneKey key{operation.peer_id, operation.incarnation, operation.host,
                    operation.port, operation.lane_id};
        auto it = lanes.find(key);
        if (it == lanes.end()) {
            auto lane = std::make_shared<Lane>(
                this, workers_->ioContext(owner_worker), config_, key);
            it = lanes.emplace(std::move(key), std::move(lane)).first;
        }
        // Lane::enqueue owns completion + active-operation retirement from
        // this point forward, including allocation/initiation failures.
        it->second->enqueue(std::move(operation));
    } catch (const std::exception& error) {
        LOG(ERROR) << "HP TCP lane setup failed: " << error.what();
        try {
            operation.complete(FAILED, 0, std::nullopt);
        } catch (...) {
            LOG(ERROR) << "HP TCP failed-operation callback threw";
        }
        operationFinished();
    } catch (...) {
        LOG(ERROR) << "HP TCP lane setup failed";
        try {
            operation.complete(FAILED, 0, std::nullopt);
        } catch (...) {
            LOG(ERROR) << "HP TCP failed-operation callback threw";
        }
        operationFinished();
    }
}

void HighPerformanceTcpClient::cancelWorker(size_t worker_id,
                                            TransferStatusEnum terminal) {
    if (worker_id >= worker_states_.size()) return;
    auto& lanes = worker_states_[worker_id].lanes;
    for (auto& [key, lane] : lanes) {
        (void)key;
        lane->cancelAll(terminal);
    }
    lanes.clear();
}

void HighPerformanceTcpClient::cancelRequestOnWorker(size_t worker_id,
                                                     uint64_t request_id) {
    if (worker_id >= worker_states_.size()) return;
    for (auto& [key, lane] : worker_states_[worker_id].lanes) {
        (void)key;
        (void)lane->cancelRequest(request_id);
    }
}

Status HighPerformanceTcpClient::cancelRequest(uint64_t request_id) {
    if (workers_ == nullptr || request_id == 0) {
        return Status::InvalidArgument(
            "invalid HP TCP cancellation request" LOC_MARK);
    }
    if (!workers_->controlContextAvailable()) {
        return Status::InternalError(
            "HP TCP worker contexts are unavailable" LOC_MARK);
    }
    try {
        for (size_t worker_id = 0; worker_id < worker_states_.size();
             ++worker_id) {
            asio::post(workers_->ioContext(worker_id),
                       [this, worker_id, request_id] {
                           cancelRequestOnWorker(worker_id, request_id);
                       });
        }
    } catch (const std::exception& error) {
        return Status::InternalError(
            std::string("HP TCP cancellation post failed: ") + error.what() +
            LOC_MARK);
    }
    return Status::OK();
}

Status HighPerformanceTcpClient::cancelAll(TransferStatusEnum terminal) {
    if (workers_ == nullptr) return Status::OK();
    if (workers_->onWorkerThread()) {
        return Status::InvalidArgument(
            "HP TCP client cancelAll cannot block a worker" LOC_MARK);
    }
    stopping_.store(true, std::memory_order_release);

    if (workers_->controlContextAvailable()) {
        try {
            // Post cancellation to every owner before waiting for active I/O.
            for (size_t i = 0; i < workers_->workerCount(); ++i) {
                asio::post(workers_->ioContext(i),
                           [this, i, terminal] { cancelWorker(i, terminal); });
            }
        } catch (const std::exception& error) {
            return Status::InternalError(
                std::string("HP TCP client cancellation post failed: ") +
                error.what() + LOC_MARK);
        }
        CHECK_STATUS(workers_->barrier());
    }

    std::unique_lock<std::mutex> lock(active_mutex_);
    active_cv_.wait(lock, [&] {
        return active_operations_.load(std::memory_order_acquire) == 0;
    });
    return Status::OK();
}

}  // namespace mooncake::tent
