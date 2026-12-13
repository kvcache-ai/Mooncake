#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include <asio/executor_work_guard.hpp>
#include <asio/thread_pool.hpp>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/util/tl/expected.hpp>

#include "rpc_types.h"
#include "types.h"

namespace mooncake {

inline constexpr size_t kKvcsMaxProbeKeys = 4096;

class KvcsProbeService {
   public:
    using ProbeFunction =
        std::function<std::vector<tl::expected<bool, ErrorCode>>(
            std::span<const KvcsProbeObject>,
            std::chrono::steady_clock::time_point)>;

    KvcsProbeService(std::function<std::string()> backend_id,
                     ProbeFunction probe)
        : backend_id_(std::move(backend_id)), probe_(std::move(probe)) {}

    ~KvcsProbeService() { Drain(); }

    void Drain() {
        {
            std::lock_guard lock(admission_mutex_);
            accepting_ = false;
        }
        executor_.join();
    }

    async_simple::coro::Lazy<std::vector<int>> Probe(
        const std::string& backend_id,
        const std::vector<KvcsProbeObject>& objects, uint64_t timeout_ms) {
        if (backend_id.empty() || backend_id != backend_id_() ||
            objects.size() > kKvcsMaxProbeKeys || timeout_ms == 0 ||
            timeout_ms > 30000 ||
            std::any_of(objects.begin(), objects.end(), [](const auto& object) {
                return object.key.empty() ||
                       object.chunk_size > object.object_size;
            })) {
            co_return std::vector<int>(objects.size(),
                                       toInt(ErrorCode::INVALID_PARAMS));
        }
        struct CallState {
            std::vector<KvcsProbeObject> objects;
            std::chrono::steady_clock::time_point deadline;
            std::optional<
                asio::executor_work_guard<asio::thread_pool::executor_type>>
                work;
        };
        std::unique_ptr<CallState> state;
        bool admitted = false;
        try {
            state = std::make_unique<CallState>();
            state->objects = objects;
            state->deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms);
            {
                std::lock_guard lock(admission_mutex_);
                bool expected = false;
                if (!accepting_ ||
                    !inflight_.compare_exchange_strong(expected, true)) {
                    co_return std::vector<int>(
                        objects.size(),
                        toInt(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS));
                }
                admitted = true;
                state->work.emplace(executor_.get_executor());
            }
            auto* call = state.get();
            auto result = co_await coro_io::post(
                [this, call] {
                    try {
                        auto results = probe_(call->objects, call->deadline);
                        inflight_.store(false);
                        call->work->reset();
                        return results;
                    } catch (...) {
                        inflight_.store(false);
                        call->work->reset();
                        throw;
                    }
                },
                executor_.get_executor());
            auto results = std::move(result).value();
            if (results.size() != objects.size()) {
                co_return std::vector<int>(objects.size(),
                                           toInt(ErrorCode::INTERNAL_ERROR));
            }
            if (std::chrono::steady_clock::now() >= call->deadline) {
                co_return std::vector<int>(objects.size(),
                                           toInt(ErrorCode::RPC_TIMEOUT));
            }
            std::vector<int> statuses;
            statuses.reserve(results.size());
            for (const auto& item : results) {
                statuses.push_back(item ? (*item ? 1 : 0)
                                        : toInt(item.error()));
            }
            co_return statuses;
        } catch (...) {
            if (admitted && (!state->work || state->work->owns_work())) {
                inflight_.store(false);
                if (state->work) state->work->reset();
            }
            co_return std::vector<int>(objects.size(),
                                       toInt(ErrorCode::INTERNAL_ERROR));
        }
    }

   private:
    std::function<std::string()> backend_id_;
    ProbeFunction probe_;
    asio::thread_pool executor_{1};
    std::mutex admission_mutex_;
    bool accepting_ = true;
    std::atomic<bool> inflight_{false};
};

}  // namespace mooncake
