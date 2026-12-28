#include "common/support.h"

#include <exception>
#include <fstream>

namespace mooncake::fast_ub_transport {
namespace {
thread_local const RemainingTime *currentBudget = nullptr;

FastUbTransportConfig &MutableRuntimeConfig()
{
    static NoDestructor<FastUbTransportConfig> config;
    return *config;
}
}  // namespace

const FastUbTransportConfig &RuntimeConfig() { return MutableRuntimeConfig(); }
void ConfigureRuntime(const FastUbTransportConfig &config) { MutableRuntimeConfig() = config; }

DeadlineScope::DeadlineScope(const RemainingTime &remaining) : previous_(currentBudget)
{
    currentBudget = remaining ? &remaining : nullptr;
}

DeadlineScope::~DeadlineScope() { currentBudget = previous_; }

int64_t RemainingTimeMs()
{
    return currentBudget ? std::max<int64_t>(0, (*currentBudget)()) : 0;
}

int64_t RemainingTimeUs()
{
    return std::min(RemainingTimeMs(), std::numeric_limits<int64_t>::max() / 1000) * 1000;
}

std::string GetStringUuid()
{
    std::ifstream source("/proc/sys/kernel/random/uuid");
    std::string instanceId;
    source >> instanceId;
    return instanceId;
}

ThreadPool::ThreadPool(size_t concurrency)
{
    threads_.reserve(concurrency);
    try {
        for (size_t i = 0; i < concurrency; ++i) threads_.emplace_back([this] { Run(); });
    } catch (...) {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        ready_.notify_all();
        for (auto &thread : threads_) thread.join();
        throw;
    }
}

ThreadPool::~ThreadPool()
{
    {
        std::lock_guard lock(mutex_);
        stopping_ = true;
    }
    ready_.notify_all();
    for (auto &thread : threads_) thread.join();
}

void ThreadPool::Submit(std::function<void()> task)
{
    {
        std::lock_guard lock(mutex_);
        tasks_.push_back(std::move(task));
    }
    ready_.notify_one();
}

void ThreadPool::Run()
{
    for (;;) {
        std::function<void()> task;
        {
            std::unique_lock lock(mutex_);
            ready_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
            if (tasks_.empty()) return;
            task = std::move(tasks_.front());
            tasks_.pop_front();
        }
        task();
    }
}

Status HostPort::ParseString(const std::string &address)
{
    const auto split = address.rfind(':');
    if (split == std::string::npos || split == 0 || split + 1 == address.size()) {
        return {K_INVALID, "Expected a peer address with a port"};
    }
    auto host = address.substr(0, split);
    if (host.front() == '[' && host.back() == ']') host = host.substr(1, host.size() - 2);
    int32_t port = 0;
    const char *end = address.data() + address.size();
    const auto parsed = std::from_chars(address.data() + split + 1, end, port);
    if (host.empty() || parsed.ec != std::errc{} || parsed.ptr != end || port < 0 || port > 65535) {
        return {K_INVALID, "Invalid URMA peer address"};
    }
    host_ = std::move(host);
    port_ = port;
    return Status::OK();
}

}  // namespace mooncake::fast_ub_transport
