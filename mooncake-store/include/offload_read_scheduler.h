// Bounded, chunked reads of one owner's LOCAL_DISK (SSD offload) objects.
//
// A batch get sends every LOCAL_DISK key that lives on one owner as a single
// batch_get_offload_object RPC, so the owner has to stage the whole request in
// its offload staging buffer (MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES) at
// once. A request larger than the free part of that buffer fails with
// BUFFER_OVERFLOW for every key on the owner, however long it waits.
//
// ReadOffloadObjectsInChunks splits one owner's objects into chunks of at most
// chunk_bytes (an object larger than that gets a chunk of its own) and reads
// them with at most `concurrency` chunks in flight. Each chunk is one owner
// RPC + transfer + release, so a read holds at most about concurrency x
// chunk_bytes of the owner's staging buffer (ignoring per-object alignment
// padding), whatever the size of the batch. chunk_bytes == 0 (the default), a
// single object, or a read that fits in one chunk keeps the single read of all
// the owner's objects.
//
// Chunks are formed from the keys in sorted order, so concurrent readers of
// the same batch send the same chunks, and the owner's cold-read singleflight
// (keyed by a batch's keys and sizes, see BuildColdReadFlightKey in
// file_storage.cpp) still serves each chunk with one SSD read.
//
// Failures: a chunk that fails with an error about the owner or the read as a
// whole (see OffloadReadErrorIsKeyLocal) stops the read: no further chunk is
// started, and the chunks already in flight are waited for. A chunk that
// fails because the owner could not find or read its keys does not stop the
// read. The keys of the chunks that were read keep their data; a failed
// chunk's keys fail with its error, and the keys of the chunks that were not
// started fail with the error of the failed chunk with the lowest index among
// those that stopped the read.
//
// ReadOffloadObjectsPooled (MOONCAKE_OFFLOAD_READ_POOL, off by default) reads
// every owner of one batch call through one pool of chunk slots instead of
// one owner after another, with failures per chunk; see its section below.
//
// The splitter, the pipeline and the pool are independent of RealClient so
// they can be tested with a fake chunk reader.

#pragma once

#include <glog/logging.h>
#include <ylt/util/tl/expected.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "types.h"

namespace mooncake {

// key -> destination slices of one owner's objects.
using OffloadReadObjects = std::unordered_map<std::string, std::vector<Slice>>;

// One owner RPC's worth of keys.
struct OffloadReadChunk {
    OffloadReadObjects objects;
    uint64_t bytes = 0;
};

inline uint64_t OffloadReadObjectBytes(const std::vector<Slice> &slices) {
    uint64_t total = 0;
    for (const auto &slice : slices) total += slice.size;
    return total;
}

// Whether a read of `objects` is split into more than one chunk.
inline bool OffloadReadIsSplit(const OffloadReadObjects &objects,
                               uint64_t chunk_bytes) {
    if (chunk_bytes == 0 || objects.size() <= 1) return false;
    uint64_t total = 0;
    for (const auto &object : objects) {
        total += OffloadReadObjectBytes(object.second);
        if (total > chunk_bytes) return true;
    }
    return false;
}

// Greedy split in key order: a chunk closes before an object that would take
// it past chunk_bytes, and an object larger than chunk_bytes gets a chunk of
// its own. chunk_bytes == 0 keeps every object in one chunk. The keys of one
// owner's map are unique, so the key order is total and the chunks depend
// only on the keys, their sizes and chunk_bytes, not on the map's iteration
// order. Slices point into the caller's destinations, so the chunks only copy
// (pointer, size) descriptors.
inline std::vector<OffloadReadChunk> SplitOffloadReadChunks(
    const OffloadReadObjects &objects, uint64_t chunk_bytes) {
    std::vector<OffloadReadObjects::const_pointer> sorted;
    sorted.reserve(objects.size());
    for (const auto &object : objects) sorted.push_back(&object);
    std::sort(sorted.begin(), sorted.end(),
              [](OffloadReadObjects::const_pointer lhs,
                 OffloadReadObjects::const_pointer rhs) {
                  return lhs->first < rhs->first;
              });

    std::vector<OffloadReadChunk> chunks;
    for (const auto *object : sorted) {
        const uint64_t bytes = OffloadReadObjectBytes(object->second);
        if (chunks.empty() || (chunk_bytes != 0 && chunks.back().bytes > 0 &&
                               chunks.back().bytes + bytes > chunk_bytes)) {
            chunks.emplace_back();
        }
        chunks.back().objects.emplace(object->first, object->second);
        chunks.back().bytes += bytes;
    }
    return chunks;
}

// Whether a chunk's error is about that chunk's keys only: the owner could
// not find or read their data. The next chunk, with other keys, may well
// succeed, so the read goes on. Every other error stops the read: the RPC or
// the transfer failing (RPC_FAIL, TRANSFER_FAIL, ...), the owner out of
// staging space (BUFFER_OVERFLOW), the owner's staging lease ending before
// the transfer did (OBJECT_HAS_LEASE), the master lease expiring
// (LEASE_EXPIRED), and any error not listed here. Further chunks would most
// likely fail the same way, and they would add load to an owner that is
// already failing.
inline bool OffloadReadErrorIsKeyLocal(ErrorCode error) {
    switch (error) {
        case ErrorCode::INVALID_KEY:  // not in the owner's storage index
        case ErrorCode::OBJECT_NOT_FOUND:
        case ErrorCode::BUCKET_NOT_FOUND:
        case ErrorCode::FILE_NOT_FOUND:
        case ErrorCode::FILE_OPEN_FAIL:
        case ErrorCode::FILE_READ_FAIL:
            return true;
        default:
            return false;
    }
}

// Reads one chunk: (owner endpoint, the chunk's objects) -> ok or error.
using OffloadChunkReader = std::function<tl::expected<void, ErrorCode>(
    const std::string &, OffloadReadObjects &)>;

// Called for each key of a chunk right after the chunk was read, on the
// thread that read it (so it must be thread-safe): OK if the key's data can be
// used, or the error to fail the key with. RealClient rechecks the key's
// master lease here and returns LEASE_EXPIRED once it has run out.
using OffloadKeyCheck = std::function<ErrorCode(const std::string &)>;

// Starts a helper thread running its argument. The default is std::thread,
// which throws std::system_error when no thread can be started (e.g. EAGAIN
// at the process's thread limit). Injectable so tests can make it fail.
using OffloadThreadSpawner = std::function<std::thread(std::function<void()>)>;

// The outcome of one chunk of a pipelined read.
struct OffloadChunkResult {
    // False for a chunk that was not sent because the read had stopped.
    bool started = false;
    // The read's error; OK if the chunk was read.
    ErrorCode error = ErrorCode::OK;
    // Keys of a chunk that was read but failed the key check, with the
    // check's error.
    std::vector<std::pair<std::string, ErrorCode>> failed_keys;

    bool failed() const {
        return error != ErrorCode::OK || !failed_keys.empty();
    }

    // The error that stops the read, OK if none: the read's error unless it
    // is key-local, else the first key-check error that is not key-local.
    ErrorCode stop_error() const {
        if (error != ErrorCode::OK) {
            return OffloadReadErrorIsKeyLocal(error) ? ErrorCode::OK : error;
        }
        for (const auto &failed_key : failed_keys) {
            if (!OffloadReadErrorIsKeyLocal(failed_key.second)) {
                return failed_key.second;
            }
        }
        return ErrorCode::OK;
    }
};

struct OffloadReadPipelineStats {
    size_t chunks = 0;
    size_t started = 0;  // chunks whose read began; the rest were not sent
    size_t failed = 0;   // started chunks that failed (read or key check)
    size_t threads = 0;  // threads that read chunks, the calling thread too
};

// Reads one chunk, then checks its keys; a reader or a check that throws
// fails the chunk with INTERNAL_ERROR.
inline OffloadChunkResult ReadOffloadChunk(const OffloadChunkReader &read_chunk,
                                           const OffloadKeyCheck &check_key,
                                           const std::string &endpoint,
                                           OffloadReadChunk &chunk) {
    OffloadChunkResult result;
    result.started = true;
    try {
        auto read = read_chunk(endpoint, chunk.objects);
        if (!read) {
            result.error = read.error();
            return result;
        }
        if (check_key) {
            for (const auto &object : chunk.objects) {
                const ErrorCode error = check_key(object.first);
                if (error != ErrorCode::OK) {
                    result.failed_keys.emplace_back(object.first, error);
                }
            }
        }
        return result;
    } catch (const std::exception &e) {
        LOG(ERROR) << "Offload read chunk from " << endpoint
                   << " threw: " << e.what();
    } catch (...) {
        LOG(ERROR) << "Offload read chunk from " << endpoint
                   << " threw a non-std exception";
    }
    result.error = ErrorCode::INTERNAL_ERROR;
    result.failed_keys.clear();
    return result;
}

// Runs `work` on the calling thread and on up to workers - 1 helper threads
// started with `spawn` (std::thread if empty), returns once all of them are
// done, and returns how many threads ran it. If a helper thread cannot be
// started, the threads that did start (at least the calling thread) do the
// work; `what` starts the warning logged then.
inline size_t RunOffloadReadWorkers(size_t workers,
                                    const std::function<void()> &work,
                                    const OffloadThreadSpawner &spawn,
                                    const std::string &what) {
    std::vector<std::thread> helpers;
    helpers.reserve(workers - 1);  // push_back below never reallocates
    auto join_helpers = [&helpers]() {
        for (auto &helper : helpers) {
            if (helper.joinable()) helper.join();
        }
    };
    try {
        for (size_t i = 1; i < workers; ++i) {
            try {
                helpers.push_back(spawn ? spawn(work) : std::thread(work));
            } catch (const std::exception &e) {
                LOG(WARNING)
                    << what << ": could not start a helper thread (" << e.what()
                    << "); reading with " << helpers.size() + 1 << " of "
                    << workers << " threads";
                break;
            }
        }
        work();
    } catch (...) {
        // Nothing above is expected to throw past the handlers, but the
        // helpers refer to the caller's frame and must not outlive it.
        join_helpers();
        throw;
    }
    join_helpers();
    return helpers.size() + 1;
}

// Reads `chunks` of one owner on up to `concurrency` threads: the calling
// thread and at most concurrency - 1 helper threads, each taking the next
// unread chunk in index order as soon as its previous one is done, so a slow
// chunk holds up only its own thread. Returns one result per chunk.
//
// Once a chunk has failed with an error that stops the read
// (OffloadChunkResult::stop_error), no further chunk is started; the chunks
// already in flight are still read and waited for (each releases its owner
// staging when its own read returns, and none may outlive `chunks`).
// check_key, if set, runs on every key of each chunk that was read.
//
// If a helper thread cannot be started, the read goes on with the threads
// that did start (at least the calling thread): fewer chunks in flight, same
// result. Failing the read would turn a transient thread shortage into a
// failed get, although a chunk read needs no thread of its own.
inline std::vector<OffloadChunkResult> RunOffloadReadPipeline(
    const std::string &endpoint, std::vector<OffloadReadChunk> &chunks,
    size_t concurrency, const OffloadChunkReader &read_chunk,
    const OffloadKeyCheck &check_key = nullptr,
    OffloadReadPipelineStats *stats = nullptr,
    const OffloadThreadSpawner &spawn = nullptr) {
    std::vector<OffloadChunkResult> results(chunks.size());
    if (stats) *stats = OffloadReadPipelineStats{.chunks = chunks.size()};
    if (chunks.empty()) return results;
    const size_t workers = std::clamp<size_t>(concurrency, 1, chunks.size());

    // Each chunk index is taken by exactly one thread, which alone writes
    // that chunk's result; the caller reads the results after joining every
    // helper.
    std::atomic<size_t> next{0};
    std::atomic<bool> stopped{false};
    auto work = [&]() {
        for (;;) {
            const size_t index = next.fetch_add(1, std::memory_order_relaxed);
            if (index >= chunks.size() ||
                stopped.load(std::memory_order_relaxed)) {
                return;
            }
            auto &result = results[index];
            result = ReadOffloadChunk(read_chunk, check_key, endpoint,
                                      chunks[index]);
            VLOG(1) << "Offload read chunk " << index << " of " << chunks.size()
                    << " from " << endpoint << ": "
                    << chunks[index].objects.size() << " keys, "
                    << chunks[index].bytes << " bytes, " << result.error << ", "
                    << result.failed_keys.size() << " keys failed the check";
            if (result.stop_error() != ErrorCode::OK) {
                stopped.store(true, std::memory_order_relaxed);
            }
        }
    };

    const size_t threads = RunOffloadReadWorkers(
        workers, work, spawn, "Offload read from " + endpoint);

    if (stats) {
        stats->threads = threads;
        for (const auto &result : results) {
            stats->started += result.started ? 1 : 0;
            stats->failed += result.started && result.failed() ? 1 : 0;
        }
    }
    return results;
}

// "BUFFER_OVERFLOW: 3, LEASE_EXPIRED: 2": how many keys failed with each
// error, by error name.
inline std::string FormatOffloadReadErrorCounts(
    const std::unordered_map<std::string, ErrorCode> &failed_keys) {
    std::map<std::string, size_t> counts;
    for (const auto &failed_key : failed_keys) {
        ++counts[toString(failed_key.second)];
    }
    std::ostringstream out;
    bool first = true;
    for (const auto &[error, count] : counts) {
        out << (first ? "" : ", ") << error << ": " << count;
        first = false;
    }
    return out.str();
}

struct OffloadReadResult {
    // Keys that were not read, or were read but failed the key check, with
    // their error; empty when every key was read.
    std::unordered_map<std::string, ErrorCode> failed_keys;
    // The read was split into chunks and check_key ran on every key that was
    // read, right after its chunk.
    bool keys_checked = false;
};

// Reads one owner's `objects`, split into chunks of at most chunk_bytes with
// at most `concurrency` in flight (see the top of this file). check_key runs
// on each key of a chunk right after the chunk was read.
//
// chunk_bytes == 0, a single object, or a read that fits in one chunk calls
// read_chunk once with all of `objects` on the calling thread, exactly as
// before chunking: on error every key fails with it, and check_key is not
// called (keys_checked stays false).
inline OffloadReadResult ReadOffloadObjectsInChunks(
    const std::string &endpoint, OffloadReadObjects &objects,
    uint64_t chunk_bytes, size_t concurrency,
    const OffloadChunkReader &read_chunk,
    const OffloadKeyCheck &check_key = nullptr,
    OffloadReadPipelineStats *stats = nullptr,
    const OffloadThreadSpawner &spawn = nullptr) {
    OffloadReadResult read;
    auto fail_all = [&read](const OffloadReadObjects &keys, ErrorCode error) {
        for (const auto &object : keys) {
            read.failed_keys.emplace(object.first, error);
        }
    };

    if (!OffloadReadIsSplit(objects, chunk_bytes)) {
        auto result = read_chunk(endpoint, objects);
        if (!result) fail_all(objects, result.error());
        if (stats) {
            *stats = OffloadReadPipelineStats{.chunks = 1,
                                              .started = 1,
                                              .failed = result ? 0u : 1u,
                                              .threads = 1};
        }
        return read;
    }

    const auto start = std::chrono::steady_clock::now();
    auto chunks = SplitOffloadReadChunks(objects, chunk_bytes);
    OffloadReadPipelineStats local_stats;
    const auto results =
        RunOffloadReadPipeline(endpoint, chunks, concurrency, read_chunk,
                               check_key, &local_stats, spawn);
    read.keys_checked = static_cast<bool>(check_key);

    // Unsent chunks fail with the stop error of the lowest-index chunk that
    // had one. Only such an error stops the read, so one exists whenever a
    // chunk was not started.
    ErrorCode stop_error = ErrorCode::INTERNAL_ERROR;
    for (const auto &result : results) {
        if (result.started && result.stop_error() != ErrorCode::OK) {
            stop_error = result.stop_error();
            break;
        }
    }
    uint64_t total_bytes = 0;
    for (size_t i = 0; i < chunks.size(); ++i) {
        total_bytes += chunks[i].bytes;
        const auto &result = results[i];
        if (!result.started) {
            fail_all(chunks[i].objects, stop_error);
        } else if (result.error != ErrorCode::OK) {
            fail_all(chunks[i].objects, result.error);
        } else {
            for (const auto &[key, error] : result.failed_keys) {
                read.failed_keys.emplace(key, error);
            }
        }
    }

    // One line per owner read; the chunks log at VLOG(1).
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start)
            .count();
    std::ostringstream summary;
    summary << "Offload read from " << endpoint << ": " << objects.size()
            << " keys, " << total_bytes << " bytes in " << chunks.size()
            << " chunks (cap " << chunk_bytes << " bytes) on "
            << local_stats.threads << " threads, " << elapsed_ms << " ms";
    if (read.failed_keys.empty()) {
        LOG(INFO) << summary.str();
    } else {
        LOG(WARNING) << summary.str() << "; " << local_stats.failed << " of "
                     << local_stats.started << " sent chunks failed, "
                     << local_stats.chunks - local_stats.started
                     << " not sent; " << read.failed_keys.size() << " of "
                     << objects.size() << " keys failed ("
                     << FormatOffloadReadErrorCounts(read.failed_keys) << ")";
    }
    if (stats) *stats = local_stats;
    return read;
}

// ---- One pool for every owner of a batch call (MOONCAKE_OFFLOAD_READ_POOL)
//
// Without the pool, a batch get reads its owners one after another, each with
// ReadOffloadObjectsInChunks. A call then takes about the sum of the owners'
// read times, even when the owners could serve it in parallel, and a chunk
// error about the owner fails all of that owner's unsent keys.
//
// With the pool, every owner's chunks of the call are planned up front (the
// same split), interleaved round-robin across owners, and read by one pool of
// `slots` readers: each takes the next chunk as soon as its own is done, so a
// slow chunk holds up only its own slot. At most `slots` chunks of the call
// are in flight, so the call holds at most about slots x chunk_bytes of the
// owners' staging buffers, as one owner's chunked read does. While another
// owner still has chunks to send, one owner may have at most slots - 1 (and
// at least one) chunks in flight, so an owner that hangs cannot take every
// slot; the chunks are then taken out of plan order.
//
// Failures with the pool:
// - A chunk that fails with TRANSFER_FAIL is read once more in its slot while
//   the call's retry budget lasts: at most `retry_budget` re-reads per call,
//   however many chunks fail. No other error is retried.
// - OBJECT_HAS_LEASE, BUFFER_OVERFLOW and RPC_TIMEOUT say the owner is
//   overloaded, and RPC_FAIL that it could not be reached. They trip the
//   owner: its chunks not yet started are not sent and fail with that error,
//   so the slots go to the other owners. The chunks already in flight
//   finish. An owner is also tripped by its second chunk in a row to fail
//   with an error that is not key-local (a chunk that reads resets the
//   count).
// - Any other error fails only the keys of its own chunk.
// - The key check (RealClient: the master lease) runs on a chunk's keys
//   right after the chunk is read, and also after a read that failed. A key
//   check error that is not key-local (LEASE_EXPIRED) stops the call: no
//   further chunk is sent to any owner, and a failed chunk is not retried.
//   The call's keys were queried together, so the leases of the keys not yet
//   read have run out too. A key whose chunk was read but whose lease had
//   run out fails with LEASE_EXPIRED; the keys of a failed read keep the
//   read's error.

// One chunk of a pooled read and the owner it is read from.
struct OffloadPoolChunk {
    size_t owner = 0;  // index into OffloadReadPlan::endpoints
    OffloadReadChunk chunk;
};

// Every owner's chunks of one batch call, in the order the pool reads them.
struct OffloadReadPlan {
    std::vector<std::string> endpoints;
    std::vector<OffloadPoolChunk> chunks;
};

// Splits each owner's objects with SplitOffloadReadChunks, the same chunks as
// ReadOffloadObjectsInChunks, and interleaves the owners' chunks round-robin,
// so that the pool's slots spread over the owners instead of draining one
// owner at a time. Owners with more chunks come first in each round, ties by
// endpoint, so the plan depends only on the keys, their sizes and
// chunk_bytes. An owner without objects gets no chunk.
inline OffloadReadPlan PlanOffloadReadChunks(
    const std::unordered_map<std::string, OffloadReadObjects> &owners,
    uint64_t chunk_bytes) {
    struct OwnerChunks {
        const std::string *endpoint;
        std::vector<OffloadReadChunk> chunks;
    };
    std::vector<OwnerChunks> per_owner;
    per_owner.reserve(owners.size());
    size_t total = 0;
    for (const auto &[endpoint, objects] : owners) {
        if (objects.empty()) continue;
        per_owner.push_back(
            {&endpoint, SplitOffloadReadChunks(objects, chunk_bytes)});
        total += per_owner.back().chunks.size();
    }
    std::sort(per_owner.begin(), per_owner.end(),
              [](const OwnerChunks &lhs, const OwnerChunks &rhs) {
                  if (lhs.chunks.size() != rhs.chunks.size()) {
                      return lhs.chunks.size() > rhs.chunks.size();
                  }
                  return *lhs.endpoint < *rhs.endpoint;
              });

    OffloadReadPlan plan;
    plan.endpoints.reserve(per_owner.size());
    for (const auto &owner : per_owner) {
        plan.endpoints.push_back(*owner.endpoint);
    }
    plan.chunks.reserve(total);
    for (size_t round = 0; plan.chunks.size() < total; ++round) {
        for (size_t owner = 0; owner < per_owner.size(); ++owner) {
            auto &chunks = per_owner[owner].chunks;
            if (round < chunks.size()) {
                plan.chunks.push_back({owner, std::move(chunks[round])});
            }
        }
    }
    return plan;
}

// The error after which a pooled read reads the chunk once more: the
// transfer failed, which may well not happen again. RPC_FAIL is not retried
// (it trips the owner, see below): it mostly means the owner could not be
// reached, after the RPC client has already tried to connect, so a second
// attempt would about double the time the call takes to fail.
inline bool OffloadReadErrorIsRetried(ErrorCode error) {
    return error == ErrorCode::TRANSFER_FAIL;
}

// Errors that say the owner is overloaded or out of reach: the read outlived
// the owner's staging lease (OBJECT_HAS_LEASE), the owner had no staging
// space for it (BUFFER_OVERFLOW), the owner did not answer in time
// (RPC_TIMEOUT), or the RPC to it failed (RPC_FAIL). Reading from it again
// would only add to its load, or wait for the same connect timeout once
// more, so a pooled read sends it no further chunk. Without the pool, each
// of these stops the owner's read too.
inline bool OffloadReadErrorTripsOwner(ErrorCode error) {
    switch (error) {
        case ErrorCode::OBJECT_HAS_LEASE:
        case ErrorCode::BUFFER_OVERFLOW:
        case ErrorCode::RPC_TIMEOUT:
        case ErrorCode::RPC_FAIL:
            return true;
        default:
            return false;
    }
}

// Chunks of one owner in a row that fail with an error that is not key-local
// (after their retry, if any) and trip the owner. A chunk that reads resets
// the count. This bounds the chunks sent to an owner that fails fast with an
// error that is neither retried nor trips it on its own (INTERNAL_ERROR,
// INVALID_PARAMS, a TRANSFER_FAIL that keeps failing, ...).
inline constexpr int kOffloadReadFailuresInARowToTrip = 2;

struct OffloadReadPoolStats {
    size_t owners = 0;
    size_t chunks = 0;
    size_t started = 0;  // chunks sent; the rest were not
    size_t failed = 0;   // sent chunks that failed (read or key check)
    size_t retries = 0;  // chunk re-reads
    size_t tripped_owners = 0;
    size_t threads = 0;  // threads that read chunks, the calling thread too
};

// Hands out the chunks of a pooled read to its slots: the first chunk in
// plan order whose owner may take another, where an owner may have at most
// max(1, slots - 1) chunks in flight while another owner still has chunks
// to hand out. A slot that is free can always get a chunk while any is left:
// at most slots - 1 chunks are then in flight, fewer than two capped owners
// would hold. The cap counts the slots asked for, not the threads that
// started: if helper threads cannot be started, the fewer threads share the
// same cap, so an owner that hangs can then hold all of them. Thread-safe.
class OffloadReadChunkSelector {
   public:
    static constexpr size_t kNone = static_cast<size_t>(-1);

    OffloadReadChunkSelector(const OffloadReadPlan &plan, size_t slots)
        : cap_(slots > 1 ? slots - 1 : 1),
          chunks_(plan.endpoints.size()),
          next_(plan.endpoints.size(), 0),
          in_flight_(plan.endpoints.size(), 0) {
        for (size_t index = 0; index < plan.chunks.size(); ++index) {
            chunks_[plan.chunks[index].owner].push_back(index);
        }
        for (const auto &chunks : chunks_) owners_left_ += !chunks.empty();
    }

    // The index of the next chunk to read, now in flight, or kNone once every
    // chunk was handed out.
    size_t Take() {
        std::lock_guard<std::mutex> lock(mu_);
        size_t owner = Pick(/*capped=*/owners_left_ > 1);
        // Not expected (see above); progress over the cap.
        if (owner == kNone) owner = Pick(/*capped=*/false);
        if (owner == kNone) return kNone;
        const size_t index = chunks_[owner][next_[owner]++];
        ++in_flight_[owner];
        if (next_[owner] == chunks_[owner].size()) --owners_left_;
        return index;
    }

    // The chunk taken for `owner` is done.
    void Done(size_t owner) {
        std::lock_guard<std::mutex> lock(mu_);
        --in_flight_[owner];
    }

   private:
    // The owner whose next chunk comes first in plan order, among those with
    // chunks left (and below the cap, if `capped`); kNone if none.
    size_t Pick(bool capped) const {
        size_t best = kNone;
        size_t best_index = kNone;
        for (size_t owner = 0; owner < chunks_.size(); ++owner) {
            if (next_[owner] == chunks_[owner].size()) continue;
            if (capped && in_flight_[owner] >= cap_) continue;
            if (chunks_[owner][next_[owner]] < best_index) {
                best = owner;
                best_index = chunks_[owner][next_[owner]];
            }
        }
        return best;
    }

    const size_t cap_;
    std::mutex mu_;
    std::vector<std::vector<size_t>> chunks_;  // per owner, in plan order
    std::vector<size_t> next_;       // per owner: next chunk to hand out
    std::vector<size_t> in_flight_;  // per owner
    size_t owners_left_ = 0;         // owners with chunks to hand out
};

// Reads the chunks of `plan` on up to `slots` threads: the calling thread and
// at most slots - 1 helper threads, each taking the next chunk from an
// OffloadReadChunkSelector as soon as its previous one is done. Returns one
// result per chunk. A chunk that was not sent has started == false and, as
// its error, the error its keys fail with: the error that tripped its owner,
// or the key check's error that stopped the call. A retried chunk's result is
// that of its last read. check_key, if set, runs on every key of each chunk
// that was read, right after the read, on the thread that read it, and on the
// keys of a failed read until one fails the check. See the top of this
// section for the failure handling. As in RunOffloadReadPipeline, if a helper
// thread cannot be started, the threads that did start read the rest.
inline std::vector<OffloadChunkResult> RunOffloadReadPool(
    OffloadReadPlan &plan, size_t slots, size_t retry_budget,
    const OffloadChunkReader &read_chunk,
    const OffloadKeyCheck &check_key = nullptr,
    OffloadReadPoolStats *stats = nullptr,
    const OffloadThreadSpawner &spawn = nullptr) {
    std::vector<OffloadChunkResult> results(plan.chunks.size());
    if (stats) {
        *stats = OffloadReadPoolStats{.owners = plan.endpoints.size(),
                                      .chunks = plan.chunks.size()};
    }
    if (plan.chunks.empty()) return results;
    const size_t workers = std::clamp<size_t>(slots, 1, plan.chunks.size());

    struct OwnerState {
        // The error that tripped the owner; OK while it is not tripped.
        std::atomic<ErrorCode> trip{ErrorCode::OK};
        std::atomic<int> failures_in_a_row{0};
    };
    std::vector<OwnerState> owners(plan.endpoints.size());
    // The key check's error that stopped the call; OK while it goes on.
    std::atomic<ErrorCode> stop{ErrorCode::OK};
    std::atomic<size_t> retries_left{retry_budget};
    std::atomic<size_t> retries{0};
    OffloadReadChunkSelector selector(plan, workers);

    // Sets `flag` to `error` unless it is already set; true if this did.
    auto set_once = [](std::atomic<ErrorCode> &flag, ErrorCode error) {
        ErrorCode unset = ErrorCode::OK;
        return flag.compare_exchange_strong(unset, error,
                                            std::memory_order_relaxed);
    };
    auto take_retry = [&retries_left]() {
        size_t left = retries_left.load(std::memory_order_relaxed);
        while (left > 0 && !retries_left.compare_exchange_weak(
                               left, left - 1, std::memory_order_relaxed)) {
        }
        return left > 0;
    };
    auto trip = [&](size_t owner, ErrorCode error, const char *why) {
        if (set_once(owners[owner].trip, error)) {
            LOG(WARNING) << "Offload read from " << plan.endpoints[owner]
                         << ": " << error << why
                         << "; no further chunk of this read is sent to it";
        }
    };
    // One read of chunk `index`, tripping its owner on an error that says it
    // is overloaded or out of reach. After a failed read, the chunk's keys
    // are checked too: once their leases have run out, neither a retry nor
    // any later chunk of the call can be used, so the call stops.
    auto read_once = [&](size_t index) {
        auto &planned = plan.chunks[index];
        auto result =
            ReadOffloadChunk(read_chunk, check_key,
                             plan.endpoints[planned.owner], planned.chunk);
        if (OffloadReadErrorTripsOwner(result.error)) {
            trip(planned.owner, result.error, "");
        }
        if (result.error != ErrorCode::OK && check_key) {
            try {
                for (const auto &object : planned.chunk.objects) {
                    const ErrorCode error = check_key(object.first);
                    if (error != ErrorCode::OK &&
                        !OffloadReadErrorIsKeyLocal(error)) {
                        set_once(stop, error);
                        break;
                    }
                }
            } catch (...) {
                // The read failed already; its error stands.
            }
        }
        return result;
    };

    // Each chunk index is handed to exactly one thread, which alone writes
    // that chunk's result; the caller reads the results after the join.
    auto work = [&]() {
        for (;;) {
            const size_t index = selector.Take();
            if (index == OffloadReadChunkSelector::kNone) return;
            auto &planned = plan.chunks[index];
            struct Release {
                OffloadReadChunkSelector &selector;
                size_t owner;
                ~Release() { selector.Done(owner); }
            } release{selector, planned.owner};
            auto &owner = owners[planned.owner];
            auto &result = results[index];
            if (const ErrorCode stopped = stop.load(std::memory_order_relaxed);
                stopped != ErrorCode::OK) {
                result.error = stopped;
                continue;
            }
            if (const ErrorCode tripped =
                    owner.trip.load(std::memory_order_relaxed);
                tripped != ErrorCode::OK) {
                result.error = tripped;
                continue;
            }
            result = read_once(index);
            if (OffloadReadErrorIsRetried(result.error) &&
                owner.trip.load(std::memory_order_relaxed) == ErrorCode::OK &&
                stop.load(std::memory_order_relaxed) == ErrorCode::OK &&
                take_retry()) {
                retries.fetch_add(1, std::memory_order_relaxed);
                LOG(WARNING) << "Offload read chunk " << index << " of "
                             << plan.chunks.size() << " from "
                             << plan.endpoints[planned.owner] << " ("
                             << planned.chunk.objects.size() << " keys, "
                             << planned.chunk.bytes << " bytes) failed with "
                             << result.error << "; reading it once more";
                result = read_once(index);
            }
            if (result.error == ErrorCode::OK) {
                owner.failures_in_a_row.store(0, std::memory_order_relaxed);
            } else if (!OffloadReadErrorIsKeyLocal(result.error) &&
                       owner.failures_in_a_row.fetch_add(
                           1, std::memory_order_relaxed) +
                               1 >=
                           kOffloadReadFailuresInARowToTrip) {
                trip(planned.owner, result.error,
                     " on the second chunk in a row");
            }
            VLOG(1) << "Offload read chunk " << index << " of "
                    << plan.chunks.size() << " from "
                    << plan.endpoints[planned.owner] << ": "
                    << planned.chunk.objects.size() << " keys, "
                    << planned.chunk.bytes << " bytes, " << result.error << ", "
                    << result.failed_keys.size() << " keys failed the check";
            for (const auto &failed_key : result.failed_keys) {
                if (!OffloadReadErrorIsKeyLocal(failed_key.second)) {
                    set_once(stop, failed_key.second);
                    break;
                }
            }
        }
    };
    const size_t threads =
        RunOffloadReadWorkers(workers, work, spawn, "Offload read pool");

    if (stats) {
        stats->threads = threads;
        stats->retries = retries.load(std::memory_order_relaxed);
        for (const auto &result : results) {
            stats->started += result.started ? 1 : 0;
            stats->failed += result.started && result.failed() ? 1 : 0;
        }
        for (const auto &owner : owners) {
            stats->tripped_owners +=
                owner.trip.load(std::memory_order_relaxed) != ErrorCode::OK;
        }
    }
    return results;
}

// Reads the objects of every owner of one batch call (endpoint -> objects)
// through one pool of `slots` chunk readers, with chunks of at most
// chunk_bytes and at most retry_budget chunk re-reads; see the top of this
// section. check_key runs on each key of a chunk right after the chunk was
// read. Returns each owner's result, by endpoint: the keys that were not read,
// or were read but failed the key check, with their error.
//
// The plan is read even when it is a single chunk, and check_key then runs
// on its keys too: with the pool, keys_checked is set whenever check_key is.
// One summary line is logged per call; the chunks log at VLOG(1).
inline std::unordered_map<std::string, OffloadReadResult>
ReadOffloadObjectsPooled(
    const std::unordered_map<std::string, OffloadReadObjects> &owners,
    uint64_t chunk_bytes, size_t slots, size_t retry_budget,
    const OffloadChunkReader &read_chunk,
    const OffloadKeyCheck &check_key = nullptr,
    OffloadReadPoolStats *stats = nullptr,
    const OffloadThreadSpawner &spawn = nullptr) {
    std::unordered_map<std::string, OffloadReadResult> reads;
    for (const auto &owner : owners) {
        reads[owner.first].keys_checked = static_cast<bool>(check_key);
    }

    const auto start = std::chrono::steady_clock::now();
    auto plan = PlanOffloadReadChunks(owners, chunk_bytes);
    OffloadReadPoolStats local_stats;
    const auto results = RunOffloadReadPool(
        plan, slots, retry_budget, read_chunk, check_key, &local_stats, spawn);
    if (plan.chunks.empty()) {
        if (stats) *stats = local_stats;
        return reads;
    }

    size_t keys = 0;
    uint64_t total_bytes = 0;
    std::unordered_map<std::string, ErrorCode> failed_keys;
    for (size_t i = 0; i < plan.chunks.size(); ++i) {
        const auto &planned = plan.chunks[i];
        const auto &result = results[i];
        auto &read = reads[plan.endpoints[planned.owner]];
        keys += planned.chunk.objects.size();
        total_bytes += planned.chunk.bytes;
        // A chunk that was not sent carries the error its keys fail with;
        // should one not, its keys fail rather than count as read.
        const ErrorCode chunk_error =
            !result.started && result.error == ErrorCode::OK
                ? ErrorCode::INTERNAL_ERROR
                : result.error;
        if (chunk_error != ErrorCode::OK) {
            for (const auto &object : planned.chunk.objects) {
                read.failed_keys.emplace(object.first, chunk_error);
                failed_keys.emplace(object.first, chunk_error);
            }
        } else {
            for (const auto &[key, error] : result.failed_keys) {
                read.failed_keys.emplace(key, error);
                failed_keys.emplace(key, error);
            }
        }
    }

    // One line per call; the chunks log at VLOG(1).
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start)
            .count();
    std::ostringstream summary;
    summary << "Offload read pool: " << local_stats.owners << " owners, "
            << keys << " keys, " << total_bytes << " bytes in "
            << local_stats.chunks << " chunks (cap " << chunk_bytes
            << " bytes) on " << local_stats.threads << " threads, "
            << elapsed_ms << " ms";
    if (failed_keys.empty()) {
        LOG(INFO) << summary.str();
    } else {
        LOG(WARNING) << summary.str() << "; " << local_stats.failed << " of "
                     << local_stats.started << " sent chunks failed, "
                     << local_stats.chunks - local_stats.started
                     << " not sent, " << local_stats.retries << " retries, "
                     << local_stats.tripped_owners << " owners tripped; "
                     << failed_keys.size() << " of " << keys << " keys failed ("
                     << FormatOffloadReadErrorCounts(failed_keys) << ")";
    }
    if (stats) *stats = local_stats;
    return reads;
}

// Runs `read` on a thread of its own from construction until Join(), so that
// the caller can do other work meanwhile (batch_get_into_multi_buffers: the
// DRAM BatchGet). If no thread can be started, Join() runs `read` on the
// calling thread instead: the same result, without the overlap. The
// destructor waits for the thread, so everything `read` refers to must
// outlive this object.
template <typename Result>
class OffloadReadInBackground {
   public:
    explicit OffloadReadInBackground(
        std::function<Result()> read,
        const OffloadThreadSpawner &spawn = nullptr)
        : read_(std::move(read)) {
        auto work = [this]() {
            try {
                result_ = read_();
            } catch (...) {
                error_ = std::current_exception();
            }
        };
        try {
            thread_ = spawn ? spawn(work) : std::thread(work);
        } catch (const std::exception &e) {
            LOG(WARNING) << "Offload read: could not start a thread to read "
                            "alongside the caller ("
                         << e.what() << "); reading when it is joined";
        }
    }

    OffloadReadInBackground(const OffloadReadInBackground &) = delete;
    OffloadReadInBackground &operator=(const OffloadReadInBackground &) =
        delete;

    ~OffloadReadInBackground() {
        if (thread_.joinable()) thread_.join();
    }

    // Whether the read runs on a thread of its own.
    bool in_background() const { return thread_.joinable(); }

    // Waits for the read and returns its result (rethrowing what it threw).
    // The result is moved out, so a second call throws std::logic_error
    // instead of reading again.
    Result Join() {
        if (joined_) {
            throw std::logic_error("OffloadReadInBackground joined twice");
        }
        joined_ = true;
        if (!thread_.joinable()) return read_();
        thread_.join();
        if (error_) std::rethrow_exception(error_);
        return std::move(result_);
    }

   private:
    std::function<Result()> read_;
    Result result_{};
    std::exception_ptr error_;
    bool joined_ = false;
    std::thread thread_;  // last: started after the members it uses
};

}  // namespace mooncake
