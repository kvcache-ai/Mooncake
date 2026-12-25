#pragma once

#include <exception>
#include <memory>

#include <glog/logging.h>
#include <async_simple/Executor.h>
#include <async_simple/Future.h>
#include <async_simple/Promise.h>
#include <async_simple/coro/FutureAwaiter.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <csignal>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/util/tl/expected.hpp>

#include "common/types.h"

namespace mooncake {

// Await a Future and resume off the completing thread.
// Prefer CurrentExecutor; if unbound (e.g. syncAwait without via), use
// caller-provided fallback, then coro_io's global executor.
template <typename V>
inline async_simple::coro::Lazy<tl::expected<V, ErrorCode>> AwaitExpectedFuture(
    async_simple::Future<tl::expected<V, ErrorCode>> fut,
    async_simple::Executor* fallback_ex = nullptr) {
    async_simple::Executor* ex = co_await async_simple::CurrentExecutor{};
    if (ex == nullptr) {
        ex = fallback_ex != nullptr ? fallback_ex
                                    : coro_io::get_global_executor();
        LOG(WARNING) << "AwaitExpectedFuture: no CurrentExecutor; resuming via "
                     << (fallback_ex != nullptr
                             ? "caller fallback executor"
                             : "coro_io::get_global_executor()");
    }
    try {
        co_return co_await std::move(fut).via(ex);
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100)
            << "AwaitExpectedFuture failed, error=" << ErrorCode::INTERNAL_ERROR
            << ": " << e.what();
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "AwaitExpectedFuture unknown exception, error="
            << ErrorCode::INTERNAL_ERROR;
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

// ============================================================================
// TaskHandle<V> — abstract base for pending operations.
// wait() returns tl::expected<V, ErrorCode>, where ErrorCode is the error type
// and V is the value type on success.
// wait_async() is the coroutine-friendly entry; default falls back to wait()
// (sync block on the coroutine's current thread). Subclasses backed by an
// asynchronously-completed future (see FutureHandle) override it for true
// suspension.
// ============================================================================

template <typename V>
class TaskHandle {
   public:
    virtual ~TaskHandle() = default;
    virtual tl::expected<V, ErrorCode> wait() = 0;
    virtual async_simple::coro::Lazy<tl::expected<V, ErrorCode>> wait_async() {
        co_return wait();
    }
};

template <typename V>
class ImmediateHandle : public TaskHandle<V> {
   public:
    tl::expected<V, ErrorCode> wait() override { return {}; }

    static std::unique_ptr<ImmediateHandle<V>> create() {
        return std::make_unique<ImmediateHandle<V>>();
    }
};

template <typename V>
class CallableTaskHandle : public TaskHandle<V> {
   public:
    template <typename F>
    explicit CallableTaskHandle(F&& fn)
        : impl_(
              std::make_unique<Wrapper<std::decay_t<F>>>(std::forward<F>(fn))) {
    }

    tl::expected<V, ErrorCode> wait() override {
        try {
            return impl_->invoke();
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "CallableTaskHandle::wait failed, error="
                << ErrorCode::INTERNAL_ERROR << ": " << e.what();
        } catch (...) {
            LOG_EVERY_N(ERROR, 100)
                << "CallableTaskHandle::wait unknown exception, error="
                << ErrorCode::INTERNAL_ERROR;
        }
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    template <typename F>
    static std::unique_ptr<CallableTaskHandle<V>> create(F&& fn) {
        return std::make_unique<CallableTaskHandle<V>>(std::forward<F>(fn));
    }

   private:
    struct Impl {
        virtual ~Impl() = default;
        virtual tl::expected<V, ErrorCode> invoke() = 0;
    };

    template <typename F>
    struct Wrapper final : Impl {
        explicit Wrapper(F&& f) : fn(std::move(f)) {}
        tl::expected<V, ErrorCode> invoke() override { return fn(); }

        F fn;
    };

    std::unique_ptr<Impl> impl_;
};

template <typename V>
class FutureHandle : public TaskHandle<V> {
   public:
    FutureHandle(std::shared_ptr<void> request_storage,
                 async_simple::Future<tl::expected<V, ErrorCode>> future)
        : request_storage_(std::move(request_storage)),
          future_(std::move(future)) {}

    // Block on the Future via CV. Do not syncAwait(wait_async()): that can
    // resume on the completing thread and run caller continuation there.
    tl::expected<V, ErrorCode> wait() override {
        try {
            return std::move(future_).get();
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "FutureHandle::wait failed, error="
                << ErrorCode::INTERNAL_ERROR << ": " << e.what();
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        } catch (...) {
            LOG_EVERY_N(ERROR, 100)
                << "FutureHandle::wait unknown exception, error="
                << ErrorCode::INTERNAL_ERROR;
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    async_simple::coro::Lazy<tl::expected<V, ErrorCode>> wait_async() override {
        co_return co_await AwaitExpectedFuture(std::move(future_));
    }

    template <typename T>
    static std::unique_ptr<FutureHandle<V>> create(
        std::shared_ptr<T> request_storage,
        async_simple::Future<tl::expected<V, ErrorCode>> future) {
        return std::make_unique<FutureHandle<V>>(std::move(request_storage),
                                                 std::move(future));
    }

   private:
    std::shared_ptr<void> request_storage_;
    async_simple::Future<tl::expected<V, ErrorCode>> future_;
};

}  // namespace mooncake
