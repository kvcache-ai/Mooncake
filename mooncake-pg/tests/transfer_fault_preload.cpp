// Copyright 2026 KVCache.AI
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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <dlfcn.h>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "control_plane/link_manager.h"
#include "transfer_engine.h"

namespace {

std::atomic<bool> fault_enabled{false};
std::atomic<uint64_t> injected_failure_count{0};

std::mutex fault_config_mutex;
std::set<mooncake::GlobalRank> failed_targets;

// Fault rules use global ranks, while transfer requests identify targets by
// segment ID. Capture both mappings so we can apply rank-level rules to
// individual transfer tasks.
std::mutex mapping_mutex;
std::unordered_map<mooncake::SegmentID, mooncake::GlobalRank>
    segment_id_to_rank;
std::unordered_map<mooncake::BatchID, std::vector<mooncake::GlobalRank>>
    batch_id_to_target_ranks;

// While set, a batch of sync flag writes is sent at once but reports completion
// only after this delay, so its rank finishes the collective late.
std::atomic<int64_t> flag_completion_delay_us{0};
// The bytes of a sync flag that the collective worker sends: kSyncFlagBytes in
// mooncake_worker.cuh, which needs the GPU toolchain's headers.
constexpr size_t kSyncFlagBytes = 2 * sizeof(uint64_t);
std::unordered_map<mooncake::BatchID, std::chrono::steady_clock::time_point>
    held_flag_batches;
std::atomic<uint64_t> held_flag_batch_count{0};
// Batches that hold only writes of a flag's length. The worker sends one with
// the flags of each chunk of a collective, and one with the data of a chunk
// whose pieces have that length too.
std::atomic<uint64_t> flag_batch_count{0};
// The bytes of a READ of a peer's read counts, which the worker sends before it
// stores into a half that the peer may still be reading:
// sizeof(ReadCounts::halfReads) in mooncake_worker.cuh. An admitted rank's
// READ that also takes the peer's admission words, sizeof(ReadCounts), is
// counted apart.
constexpr size_t kReadCountsBytes = 2 * sizeof(uint32_t);
constexpr size_t kAdmissionReadBytes = kReadCountsBytes + 2 * sizeof(uint64_t);
std::atomic<uint64_t> count_read_count{0};
std::atomic<uint64_t> admission_read_count{0};

// The location of every registerLocalMemory call, so that a test can check
// which locations PG gives the transfer engine.
std::mutex registration_mutex;
std::vector<std::string> registration_locations;

// While reject_period is set, submitTransfer fails for every reject_period-th
// batch of at least reject_min_writes writes. The engine creates no task for
// it or, with reject_after_tasks, takes it and reports its requests FAILED, as
// when a transport fails a whole submission.
std::atomic<int> reject_period{0};
std::atomic<size_t> reject_min_writes{1};
std::atomic<bool> reject_after_tasks{false};
std::atomic<uint64_t> write_batch_count{0};
std::set<mooncake::BatchID> rejected_batches;

constexpr char kGetTransferStatusSymbol[] =
    "_ZN8mooncake14TransferEngine17getTransferStatusEmmRNS_"
    "9Transport14TransferStatusE";
constexpr char kSubmitTransferSymbol[] =
    "_ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_"
    "9Transport15TransferRequestESaIS3_EE";
constexpr char kResolvePeerSymbol[] =
    "_ZNK8mooncake11LinkManager11resolvePeerEi";
constexpr char kRegisterLocalMemorySymbol[] =
    "_ZN8mooncake14TransferEngine19registerLocalMemoryEPvmRKNSt7__cxx1112basic_"
    "stringIcSt11char_traitsIcESaIcEEEbb";

using GetTransferStatus = mooncake::Status (*)(mooncake::TransferEngine*,
                                               mooncake::BatchID, size_t,
                                               mooncake::TransferStatus&);
using SubmitTransfer =
    mooncake::Status (*)(mooncake::TransferEngine*, mooncake::BatchID,
                         const std::vector<mooncake::TransferRequest>&);
using ResolvePeer = std::optional<mooncake::SegmentID> (*)(
    const mooncake::LinkManager*, mooncake::GlobalRank);
using RegisterLocalMemory = int (*)(mooncake::TransferEngine*, void*, size_t,
                                    const std::string&, bool, bool);

void* findRealSymbol(const char* name) {
    if (auto symbol = dlsym(RTLD_NEXT, name)) return symbol;

    // Python loads extension dependencies in a local ELF scope, where
    // RTLD_NEXT cannot see libmooncake_pg even though interposition still
    // applies to its PLT calls. Look up the original definition directly
    // from the already-loaded library in that case.
    static auto handle = dlopen("libmooncake_pg.so", RTLD_LAZY | RTLD_NOLOAD);
    return handle ? dlsym(handle, name) : nullptr;
}

GetTransferStatus findRealGetTransferStatus() {
    static auto real = reinterpret_cast<GetTransferStatus>(
        findRealSymbol(kGetTransferStatusSymbol));
    return real;
}

SubmitTransfer findRealSubmitTransfer() {
    static auto real =
        reinterpret_cast<SubmitTransfer>(findRealSymbol(kSubmitTransferSymbol));
    return real;
}

ResolvePeer findRealResolvePeer() {
    static auto real =
        reinterpret_cast<ResolvePeer>(findRealSymbol(kResolvePeerSymbol));
    return real;
}

RegisterLocalMemory findRealRegisterLocalMemory() {
    static auto real = reinterpret_cast<RegisterLocalMemory>(
        findRealSymbol(kRegisterLocalMemorySymbol));
    return real;
}

bool shouldInjectFailure(mooncake::GlobalRank target_rank) {
    if (!fault_enabled.load(std::memory_order_acquire)) return false;

    std::lock_guard<std::mutex> lock(fault_config_mutex);
    return failed_targets.contains(target_rank);
}

}  // namespace

namespace mooncake {

std::optional<TransferMetadata::SegmentID> LinkManager::resolvePeer(
    GlobalRank peer) const {
    auto real = findRealResolvePeer();
    if (!real) std::abort();
    auto target_id = real(this, peer);
    if (target_id.has_value()) {
        std::lock_guard<std::mutex> lock(mapping_mutex);
        segment_id_to_rank[*target_id] = peer;
    }
    return target_id;
}

Status TransferEngine::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest>& entries) {
    auto real = findRealSubmitTransfer();
    if (!real) std::abort();
    {
        std::lock_guard<std::mutex> lock(mapping_mutex);
        rejected_batches.erase(batch_id);
    }
    const int period = reject_period.load(std::memory_order_acquire);
    if (period > 0 &&
        entries.size() >= reject_min_writes.load(std::memory_order_acquire) &&
        entries[0].opcode == TransferRequest::WRITE &&
        write_batch_count.fetch_add(1, std::memory_order_relaxed) % period ==
            0) {
        injected_failure_count.fetch_add(1, std::memory_order_relaxed);
        if (reject_after_tasks.load(std::memory_order_acquire) &&
            real(this, batch_id, entries).ok()) {
            std::lock_guard<std::mutex> lock(mapping_mutex);
            rejected_batches.insert(batch_id);
        }
        // The engine's own error for a batch that it cannot take.
        return real(this, INVALID_BATCH_ID, entries);
    }
    auto result = real(this, batch_id, entries);
    if (result.ok()) {
        std::vector<GlobalRank> target_ranks(entries.size(),
                                             kInvalidGlobalRank);
        std::lock_guard<std::mutex> lock(mapping_mutex);
        for (size_t task_id = 0; task_id < entries.size(); ++task_id) {
            auto rank_it = segment_id_to_rank.find(entries[task_id].target_id);
            if (rank_it != segment_id_to_rank.end()) {
                target_ranks[task_id] = rank_it->second;
            }
        }
        batch_id_to_target_ranks.insert_or_assign(batch_id,
                                                  std::move(target_ranks));
        const auto delay_us =
            flag_completion_delay_us.load(std::memory_order_acquire);
        bool flags_only = !entries.empty();
        uint64_t count_reads = 0;
        uint64_t admission_reads = 0;
        for (const auto& entry : entries) {
            flags_only &= entry.opcode == TransferRequest::WRITE &&
                          entry.length == kSyncFlagBytes;
            if (entry.opcode == TransferRequest::READ &&
                entry.length == kReadCountsBytes) {
                ++count_reads;
            }
            if (entry.opcode == TransferRequest::READ &&
                entry.length == kAdmissionReadBytes) {
                ++admission_reads;
            }
        }
        count_read_count.fetch_add(count_reads, std::memory_order_relaxed);
        admission_read_count.fetch_add(admission_reads,
                                       std::memory_order_relaxed);
        if (flags_only) {
            flag_batch_count.fetch_add(1, std::memory_order_relaxed);
        }
        held_flag_batches.erase(batch_id);
        if (delay_us > 0 && flags_only) {
            held_flag_batches.emplace(batch_id,
                                      std::chrono::steady_clock::now() +
                                          std::chrono::microseconds(delay_us));
            held_flag_batch_count.fetch_add(1, std::memory_order_relaxed);
        }
    }
    return result;
}

int TransferEngine::registerLocalMemory(void* addr, size_t length,
                                        const std::string& location,
                                        bool remote_accessible,
                                        bool update_metadata) {
    auto real = findRealRegisterLocalMemory();
    if (!real) std::abort();
    {
        std::lock_guard<std::mutex> lock(registration_mutex);
        registration_locations.push_back(location);
    }
    return real(this, addr, length, location, remote_accessible,
                update_metadata);
}

Status TransferEngine::getTransferStatus(BatchID batch_id, size_t task_id,
                                         TransferStatus& status) {
    auto real = findRealGetTransferStatus();
    if (!real) std::abort();
    auto result = real(this, batch_id, task_id, status);
    if (result.ok() && status.s == TransferStatusEnum::COMPLETED) {
        std::lock_guard<std::mutex> lock(mapping_mutex);
        if (rejected_batches.contains(batch_id)) {
            status.s = TransferStatusEnum::FAILED;
            return result;
        }
        auto held = held_flag_batches.find(batch_id);
        if (held != held_flag_batches.end() &&
            std::chrono::steady_clock::now() < held->second) {
            status.s = TransferStatusEnum::WAITING;
        }
    }
    if (result.ok() && status.s == TransferStatusEnum::COMPLETED &&
        fault_enabled.load(std::memory_order_acquire)) {
        GlobalRank target_rank = kInvalidGlobalRank;
        {
            std::lock_guard<std::mutex> lock(mapping_mutex);
            auto batch_it = batch_id_to_target_ranks.find(batch_id);
            if (batch_it != batch_id_to_target_ranks.end() &&
                task_id < batch_it->second.size()) {
                target_rank = batch_it->second[task_id];
            }
        }
        if (shouldInjectFailure(target_rank)) {
            status.s = TransferStatusEnum::FAILED;
            injected_failure_count.fetch_add(1, std::memory_order_relaxed);
        }
    }
    return result;
}

}  // namespace mooncake

extern "C" int mooncakePgTestFaultAvailable() {
    return findRealGetTransferStatus() != nullptr &&
           findRealSubmitTransfer() != nullptr &&
           findRealResolvePeer() != nullptr &&
           findRealRegisterLocalMemory() != nullptr;
}

extern "C" void mooncakePgTestClearFailedTargets() {
    std::lock_guard<std::mutex> lock(fault_config_mutex);
    failed_targets.clear();
}

extern "C" void mooncakePgTestAddFailedTarget(int target_rank) {
    std::lock_guard<std::mutex> lock(fault_config_mutex);
    failed_targets.insert(target_rank);
}

extern "C" void mooncakePgTestSetFaultEnabled(int enabled) {
    fault_enabled.store(enabled != 0, std::memory_order_release);
}

extern "C" void mooncakePgTestResetFailureCount() {
    injected_failure_count.store(0, std::memory_order_release);
}

extern "C" void mooncakePgTestDelayFlagCompletion(int64_t delay_us) {
    flag_completion_delay_us.store(delay_us, std::memory_order_release);
}

extern "C" void mooncakePgTestRejectWrites(int period, int after_tasks,
                                           int min_writes) {
    reject_min_writes.store(min_writes, std::memory_order_release);
    reject_after_tasks.store(after_tasks != 0, std::memory_order_release);
    reject_period.store(period, std::memory_order_release);
}

extern "C" uint64_t mooncakePgTestGetFailureCount() {
    return injected_failure_count.load(std::memory_order_acquire);
}

extern "C" void mooncakePgTestResetTransferCounts() {
    held_flag_batch_count.store(0, std::memory_order_release);
    flag_batch_count.store(0, std::memory_order_release);
    count_read_count.store(0, std::memory_order_release);
    admission_read_count.store(0, std::memory_order_release);
}

extern "C" uint64_t mooncakePgTestGetHeldFlagBatchCount() {
    return held_flag_batch_count.load(std::memory_order_acquire);
}

extern "C" uint64_t mooncakePgTestGetFlagBatchCount() {
    return flag_batch_count.load(std::memory_order_acquire);
}

extern "C" uint64_t mooncakePgTestGetCountReadCount() {
    return count_read_count.load(std::memory_order_acquire);
}

extern "C" uint64_t mooncakePgTestGetAdmissionReadCount() {
    return admission_read_count.load(std::memory_order_acquire);
}

// The registerLocalMemory calls so far whose location starts with
// `location_prefix`; "" counts them all.
extern "C" uint64_t mooncakePgTestCountRegistrations(
    const char* location_prefix) {
    const std::string_view prefix(location_prefix);
    std::lock_guard<std::mutex> lock(registration_mutex);
    return std::count_if(registration_locations.begin(),
                         registration_locations.end(),
                         [&](const std::string& location) {
                             return location.starts_with(prefix);
                         });
}
