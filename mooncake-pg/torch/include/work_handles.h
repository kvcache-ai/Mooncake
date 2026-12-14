#ifndef MOONCAKE_WORK_HANDLES_H
#define MOONCAKE_WORK_HANDLES_H

#include <mooncake_pg.h>

#include <c10/core/Event.h>
#include <torch/csrc/distributed/c10d/Types.hpp>
#include <torch/csrc/distributed/c10d/Work.hpp>
#include <torch/torch.h>

#include <atomic>
#include <any>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

namespace mooncake {

// Per-operation failedRanksHint buffer
struct FailedRanksHint {
    at::Tensor tensor;

    FailedRanksHint() = default;
    explicit FailedRanksHint(at::Tensor tensor_in)
        : tensor(std::move(tensor_in)) {}

    int32_t* data() { return tensor.data_ptr<int32_t>(); }
    const int32_t* data() const { return tensor.data_ptr<int32_t>(); }

    bool isLocalSuccess() const;

    static FailedRanksHint allocate(int size);
};

// Owns resources for operations whose c10d::Work was released before the
// operation completed. Eviction is deliberately opportunistic so Tensor
// destruction and post-completion callbacks run on a user thread. Captured
// CUDA operations remain retained until shutdown because their graph may
// replay.
class MooncakeWorkTracker final {
   public:
    MooncakeWorkTracker();
    ~MooncakeWorkTracker();

    void evictCompleted() noexcept;
    void shutdown() noexcept;

    // Captured CUDA work stays retained while graph capture is active because
    // querying its event is illegal on a capturing CUDA context.
    void notifyCapture(bool capturing) noexcept;
    bool hasActiveCapture() const noexcept {
        return capture_depth_.load(std::memory_order_relaxed) > 0;
    }

   private:
    friend class MooncakeWorkCpu;
    friend class MooncakeWorkCuda;
    friend class MooncakeP2PWork;

    struct RetiredResources {
        // The tracker only owns this payload; it never inspects its type.
        std::any resources;
        std::function<bool()> ready_to_release;
    };

    void retire(std::any resources,
                std::function<bool()> ready_to_release) noexcept;
    void retainUntilShutdown(std::any resources) noexcept;

    std::mutex mutex_;
    std::vector<RetiredResources> retired_;
    std::vector<std::any> retained_until_shutdown_;
    bool is_shutdown_ = false;
    std::atomic<int> capture_depth_{0};
};

// Collective Work handles
class MooncakeWorkCpu : public ::c10d::Work {
   public:
    MooncakeWorkCpu(c10d::OpType opType, mooncakePgCompletion_t completion,
                    FailedRanksHint failedRanksHint,
                    std::shared_ptr<MooncakeWorkTracker> tracker,
                    std::vector<at::Tensor> keepAlive = {},
                    std::function<void()> postCompletion = {});
    ~MooncakeWorkCpu() override;

    bool isCompleted() override;
    bool wait(std::chrono::milliseconds timeout) override;

    at::Tensor getFailedRanksHint() const;
    bool getLocalSuccess() const;

   private:
    std::shared_ptr<::mooncakePgCompletion> completion_;
    FailedRanksHint failed_ranks_hint_;
    std::shared_ptr<MooncakeWorkTracker> tracker_;
    std::mutex mutex_;
    std::vector<at::Tensor> keep_alive_;
    // Idempotent wrapper around the optional callback.
    std::function<void()> post_completion_;
    std::atomic<bool> released_{false};
    void releaseCompleted();
};

class MooncakeWorkCuda : public ::c10d::Work {
   public:
    // The capture state is supplied by the collective's actual CUDA stream.
    MooncakeWorkCuda(c10d::OpType opType, std::shared_ptr<c10::Event> event,
                     FailedRanksHint failedRanksHint,
                     std::shared_ptr<MooncakeWorkTracker> tracker,
                     std::vector<at::Tensor> keepAlive = {},
                     bool is_captured = false);
    ~MooncakeWorkCuda() override;

    bool isCompleted() override { return event_->query(); }
    bool wait(std::chrono::milliseconds timeout) override;

    at::Tensor getFailedRanksHint() const;
    bool getLocalSuccess() const;

   protected:
    std::shared_ptr<c10::Event> event_;

   private:
    bool is_captured_ = false;
    FailedRanksHint failed_ranks_hint_;
    std::shared_ptr<MooncakeWorkTracker> tracker_;
    std::mutex mutex_;
    std::vector<at::Tensor> keep_alive_;
    std::atomic<bool> keep_alive_released_{false};
};

class MooncakeBarrierWorkCuda : public MooncakeWorkCuda {
   public:
    using MooncakeWorkCuda::MooncakeWorkCuda;
    bool wait(std::chrono::milliseconds timeout) override;
};

// P2P Work handle
class MooncakeP2PWork : public ::c10d::Work {
   public:
    MooncakeP2PWork(c10d::OpType opType, mooncakePgCompletion_t completion,
                    FailedRanksHint failedRanksHint,
                    std::shared_ptr<MooncakeWorkTracker> tracker,
                    std::vector<at::Tensor> keepAlive = {},
                    std::function<void()> postCompletion = {});
    ~MooncakeP2PWork() override;

    bool isCompleted() override;
    bool isSuccess() const override;
    bool wait(std::chrono::milliseconds timeout) override;
    at::Tensor getFailedRanksHint() const;
    bool getLocalSuccess() const;

   private:
    std::shared_ptr<::mooncakePgCompletion> completion_;
    FailedRanksHint failed_ranks_hint_;
    std::shared_ptr<MooncakeWorkTracker> tracker_;
    std::mutex mutex_;
    std::vector<at::Tensor> keep_alive_;
    // Idempotent wrapper around the optional callback.
    std::function<void()> post_completion_;
    std::atomic<bool> released_{false};
    void releaseCompleted();
};

}  // namespace mooncake

#endif  // MOONCAKE_WORK_HANDLES_H
