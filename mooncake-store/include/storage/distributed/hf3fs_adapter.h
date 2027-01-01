#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "storage/distributed/fs_adapter.h"

namespace mooncake {

// Forward declarations: avoid including hf3fs/hf3fs.h in the header.
// Full types are only used in hf3fs_adapter.cpp.
class USRBIOResourceManager;
struct ThreadUSRBIOResource;

class Hf3fsAdapter : public FileSystemAdapter {
   public:
    static constexpr int kDefaultIoWaitTimeoutMs = 30000;
    static constexpr int kDefaultRecoveryProbeIntervalMs = 200;

    Hf3fsAdapter();
    explicit Hf3fsAdapter(
        int io_wait_timeout_ms,
        int recovery_probe_interval_ms = kDefaultRecoveryProbeIntervalMs);
    ~Hf3fsAdapter() override;  // defined in .cpp (needs complete type for
                               // unique_ptr deleter)

    tl::expected<void, ErrorCode> DeleteFile(const std::string& path) override;

    tl::expected<bool, ErrorCode> FileExists(const std::string& path) override;

    tl::expected<std::vector<std::string>, ErrorCode> ListFiles(
        const std::string& dir) override;

    tl::expected<size_t, ErrorCode> GetFileSize(
        const std::string& path) override;

    tl::expected<int, ErrorCode> OpenFile(const std::string& path) override;

    tl::expected<int, ErrorCode> OpenExistingFile(
        const std::string& path) override;

    tl::expected<void, ErrorCode> CloseFile(int fd) override;

    tl::expected<void, ErrorCode> PreallocateFile(const std::string& path,
                                                  uint64_t size) override;

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override;

    bool SupportsBatchIo() const override { return true; }

    uint64_t RecoveryEpoch() const override {
        return recovery_epoch_.load(std::memory_order_acquire);
    }

    bool IsHealthy() const { return healthy_.load(std::memory_order_acquire); }

    tl::expected<void, ErrorCode> Init(const std::string& mount_path) override;

    tl::expected<void, ErrorCode> Shutdown() override;

    const char* GetName() const override { return "hf3fs"; }

   private:
    void EnterUnhealthyState(
        std::unique_ptr<ThreadUSRBIOResource> retired_resource = nullptr);
    void RecoveryLoop();
    bool ProbeMountHealthy(std::string* resolved_mount_root) const;

    std::unique_ptr<USRBIOResourceManager> resource_manager_;
    std::string mount_path_;
    int configured_io_wait_timeout_ms_ = 0;
    int io_wait_timeout_ms_ = kDefaultIoWaitTimeoutMs;
    int recovery_probe_interval_ms_ = kDefaultRecoveryProbeIntervalMs;

    std::atomic<bool> healthy_{true};
    std::atomic<uint64_t> recovery_epoch_{0};

    std::mutex recovery_mutex_;
    std::condition_variable recovery_cv_;
    uint64_t unhealthy_seq_ = 0;
    bool shutting_down_ = false;
    std::vector<std::unique_ptr<ThreadUSRBIOResource>> retired_resources_;
    std::thread recovery_thread_;
};

}  // namespace mooncake
