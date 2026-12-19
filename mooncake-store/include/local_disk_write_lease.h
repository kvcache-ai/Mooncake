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

#pragma once

#include <memory>
#include <span>
#include <string>
#include <utility>

namespace mooncake {

// Move-only RAII settlement handle returned by local-disk direct writes.
// Keeps backend eviction pins and per-key write serialization held across
// Client::FinalizeBatchPut's single Master RPC, and releases any unsettled
// pins safely on destruction.
class LocalDiskWriteLease {
   public:
    class Impl {
       public:
        virtual ~Impl() = default;
        virtual void CommitKeys(std::span<const std::string> ok_keys) = 0;
        virtual void RollbackKeys(std::span<const std::string> failed_keys) = 0;
        virtual void PreserveUnknownKeys(std::span<const std::string> keys) = 0;
    };

    LocalDiskWriteLease() noexcept = default;
    explicit LocalDiskWriteLease(std::unique_ptr<Impl> impl) noexcept
        : impl_(std::move(impl)) {}
    ~LocalDiskWriteLease() = default;

    LocalDiskWriteLease(LocalDiskWriteLease&&) noexcept = default;
    LocalDiskWriteLease& operator=(LocalDiskWriteLease&&) noexcept = default;
    LocalDiskWriteLease(const LocalDiskWriteLease&) = delete;
    LocalDiskWriteLease& operator=(const LocalDiskWriteLease&) = delete;

    [[nodiscard]] explicit operator bool() const noexcept {
        return impl_ != nullptr;
    }

    void CommitKeys(std::span<const std::string> ok_keys) {
        if (impl_ && !ok_keys.empty()) {
            impl_->CommitKeys(ok_keys);
        }
    }

    void RollbackKeys(std::span<const std::string> failed_keys) {
        if (impl_ && !failed_keys.empty()) {
            impl_->RollbackKeys(failed_keys);
        }
    }

    void PreserveUnknownKeys(std::span<const std::string> keys) {
        if (impl_ && !keys.empty()) {
            impl_->PreserveUnknownKeys(keys);
        }
    }

    void Reset() noexcept { impl_.reset(); }

   private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
