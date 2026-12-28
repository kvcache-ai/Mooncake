#pragma once

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <functional>
#include <system_error>
#include <charconv>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "transport/fast_ub_transport/fast_ub_transport_types.h"

namespace mooncake::fast_ub_transport {

constexpr int EOK = 0;
constexpr int RPC_LOG_LEVEL = 1;
constexpr int RPC_LOG_LEVEL_2 = 2;
constexpr int RPC_DEBUG_LOG_LEVEL = 2;
constexpr int URMA_PORT_UNAVAILABLE_STATUS = 4;
constexpr int URMA_REMOTE_ACK_TIMEOUT_STATUS = 9;
constexpr uint32_t UB_NUMA_INFLIGHT_WR_DIFF_THRESHOLD = 15;
constexpr uint32_t URMA_COMPLETION_POLL_BATCH_SIZE = 16;
constexpr uint32_t URMA_SEND_LANE_REFILL_HEADROOM = 200;
constexpr uint64_t URMA_WRITE_BALANCE_THRESHOLD_BYTES = 4ULL * 1024 * 1024;

const FastUbTransportConfig &RuntimeConfig();
void ConfigureRuntime(const FastUbTransportConfig &config);
std::string GetStringUuid();

class DeadlineScope {
public:
    explicit DeadlineScope(const RemainingTime &remaining);
    ~DeadlineScope();
    DeadlineScope(const DeadlineScope &) = delete;
    DeadlineScope &operator=(const DeadlineScope &) = delete;

private:
    const RemainingTime *previous_;
};

int64_t RemainingTimeMs();
int64_t RemainingTimeUs();

inline int memcpy_s(void *dst, size_t size, const void *src, size_t count)
{
    if (count > size) return ERANGE;
    std::memcpy(dst, src, count);
    return EOK;
}

inline int memset_s(void *dst, size_t size, int value, size_t count)
{
    if (count > size) return ERANGE;
    std::memset(dst, value, count);
    return EOK;
}

inline const char *PrintfArg(const std::string &value) { return value.c_str(); }
template <typename T>
T PrintfArg(T value) { return value; }

template <typename... Args>
std::string FormatString(const char *format, const Args &...args)
{
    const auto size = std::snprintf(nullptr, 0, format, PrintfArg(args)...);
    if (size <= 0) return {};
    std::string result(static_cast<size_t>(size), '\0');
    std::snprintf(result.data(), result.size() + 1, format, PrintfArg(args)...);
    return result;
}

inline std::string StrErr(int error) { return std::system_category().message(error); }

class HostPort {
public:
    HostPort() = default;
    HostPort(std::string host, int32_t port) : host_(std::move(host)), port_(port) {}
    bool Empty() const { return host_.empty(); }
    const std::string &Host() const { return host_; }
    int32_t Port() const { return port_; }
    std::string ToString() const
    {
        if (host_.empty()) return {};
        const auto host = host_.find(':') == std::string::npos ? host_ : "[" + host_ + "]";
        return host + ":" + std::to_string(port_);
    }
    Status ParseString(const std::string &address);
    bool operator==(const HostPort &) const = default;
    friend std::ostream &operator<<(std::ostream &stream, const HostPort &address)
    {
        return stream << address.ToString();
    }

private:
    std::string host_;
    int32_t port_ = 0;
};

template <typename F>
class Raii {
public:
    explicit Raii(F action) : action_(std::move(action)) {}
    ~Raii() { action_(); }
    Raii(const Raii &) = delete;
    Raii &operator=(const Raii &) = delete;

private:
    F action_;
};

template <typename T>
class NoDestructor {
public:
    NoDestructor() { std::construct_at(reinterpret_cast<T *>(storage_)); }
    T &operator*() { return *std::launder(reinterpret_cast<T *>(storage_)); }
    T *operator->() { return &**this; }

private:
    alignas(T) unsigned char storage_[sizeof(T)];
};

inline int64_t GetSteadyClockTimeStampUs()
{
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::steady_clock::now().time_since_epoch()).count();
}

inline int64_t GetSteadyClockTimeStampMs() { return GetSteadyClockTimeStampUs() / 1000; }

class Timer {
public:
    void Stop() { end_ = GetSteadyClockTimeStampUs(); }
    int64_t GetStartTimeStampUs() const { return start_; }
    int64_t GetEndTimeStampUs() const { return end_; }
    int64_t ElapsedMicroSecond() const { return (end_ == 0 ? GetSteadyClockTimeStampUs() : end_) - start_; }
    double ElapsedMilliSecond() const { return ElapsedMicroSecond() / 1000.0; }

private:
    int64_t start_ = GetSteadyClockTimeStampUs();
    int64_t end_ = 0;
};

class WaitPost {
public:
    void Wait()
    {
        std::unique_lock lock(mutex_);
        ready_.wait(lock, [this] { return posted_; });
    }

    void Set()
    {
        {
            std::lock_guard lock(mutex_);
            posted_ = true;
        }
        ready_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable ready_;
    bool posted_ = false;
};

class ThreadPool {
public:
    explicit ThreadPool(size_t concurrency);
    ~ThreadPool();
    void Submit(std::function<void()> task);

private:
    void Run();

    std::mutex mutex_;
    std::condition_variable ready_;
    std::deque<std::function<void()>> tasks_;
    std::vector<std::thread> threads_;
    bool stopping_ = false;
};

}  // namespace mooncake::fast_ub_transport

#define RETURN_STATUS(code, msg) return Status((code), (msg))
#define RETURN_STATUS_LOG_ERROR(code, msg) \
    do { auto status = Status((code), (msg)); LOG(ERROR) << status.ToString(); return status; } while (false)
#define RETURN_IF_NOT_OK(expr) \
    do { auto status = (expr); if (status.IsError()) return status; } while (false)
#define RETURN_IF_NOT_OK_APPEND_MSG(expr, msg) \
    do { auto status = (expr); if (status.IsError()) { status.AppendMsg(msg); return status; } } while (false)
#define RETURN_IF_NOT_OK_PRINT_ERROR_MSG(expr, msg) \
    do { auto status = (expr); if (status.IsError()) { status.AppendMsg(msg); LOG(ERROR) << status.ToString(); return status; } } while (false)
#define CHECK_FAIL_RETURN_STATUS(condition, code, msg) \
    do { if (!(condition)) { RETURN_STATUS(code, msg); } } while (false)
#define CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(condition, code, msg) \
    do { if (!(condition)) { RETURN_STATUS_LOG_ERROR(code, msg); } } while (false)
#define RETURN_OK_IF_TRUE(condition) do { if (condition) return Status::OK(); } while (false)
#define LOG_IF_ERROR(expr, msg) \
    do { auto status = (expr); if (status.IsError()) LOG(ERROR) << (msg) << ": " << status.ToString(); } while (false)
#define SLOW_LOG_IF_OR_VLOG(severity, slow, verbose, msg) \
    do { if (slow) { LOG(severity) << msg; } else { VLOG(verbose) << msg; } } while (false)
