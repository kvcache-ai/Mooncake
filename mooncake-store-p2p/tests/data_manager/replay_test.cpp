// Replay a trace on two fresh managers and compare observable behavior.
// Normalize generated IDs and addresses, and drain background callbacks
// before comparing each step.

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <json/json.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "drain_test_helper.h"
#include "transfer_engine.h"
#include "common/types.h"
#include "common/utils.h"

namespace mooncake {
namespace {

constexpr const char* TIERS = R"({
    "tiers": [
        {
            "type": "DRAM",
            "capacity": 134217728,
            "priority": 100,
            "tags": ["dram"]
        },
        {
            "type": "SSD",
            "capacity": 268435456,
            "priority": 10,
            "tags": ["ssd"]
        }
    ]
})";

/** Deterministic payload: same bytes for the same (key, size) in both runs. */
std::string Payload(const std::string& key, size_t size) {
    std::string out(size, '\0');
    uint64_t state = StringHash{}(key) | 1u;
    for (size_t i = 0; i < size; ++i) {
        state = state * 6364136223846793005ULL + 1442695040888963407ULL;
        out[i] = static_cast<char>((state >> 33) & 0xff);
    }
    return out;
}

/** Short, stable digest so a mismatch names the content without dumping it. */
std::string Digest(const std::string& bytes) {
    uint64_t hash = 1469598103934665603ULL;
    for (char c : bytes) {
        hash ^= static_cast<unsigned char>(c);
        hash *= 1099511628211ULL;
    }
    return std::to_string(bytes.size()) + ":" + std::to_string(hash);
}

struct CallbackLog {
    mutable std::mutex mu;
    std::vector<std::string> entries;

    void add(std::string entry) {
        std::lock_guard<std::mutex> lock(mu);
        entries.push_back(std::move(entry));
    }
    std::vector<std::string> take_sorted() {
        std::lock_guard<std::mutex> lock(mu);
        std::vector<std::string> out;
        out.swap(entries);
        // Sorted, not sequenced: two replicas of one step may be reported by
        // different threads, and no caller can depend on which lands first.
        std::sort(out.begin(), out.end());
        return out;
    }
};

class Replay {
   public:
    explicit Replay(const std::filesystem::path& storage_file) {
        transfer_engine_ = std::make_shared<TransferEngine>(false);

        Json::Value tier_config;
        Json::CharReaderBuilder builder;
        std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
        std::string errs;
        const std::string text(TIERS);
        CHECK(reader->parse(text.data(), text.data() + text.size(),
                            &tier_config, &errs))
            << errs;

        tier_config["tiers"][1]["file_path"] = storage_file.string();
        auto options = ParseDataManagerOptions(tier_config);
        CHECK(options.has_value())
            << "Invalid replay tiers: " << options.error();
        options->local_transfer.mode = LocalTransferMode::MEMCPY;
        options->local_transfer.local_io_worker_num = 0;
        options->local_transfer.te_async_poll_worker_num = 0;
        options->register_tiers_with_transfer_engine = false;
        options->stop_drain_timeout = std::chrono::milliseconds(300);

        MetadataCallbacks callbacks;
        callbacks.add_replica =
            [this](std::string_view key, const UUID& tier_id,
                   size_t size) -> tl::expected<void, ErrorCode> {
            callbacks_.add("add " + std::string(key) +
                           " tier=" + std::to_string(rank_of(tier_id)) +
                           " size=" + std::to_string(size));
            return {};
        };
        callbacks.remove_replica =
            [this](std::string_view key,
                   const UUID& tier_id) -> tl::expected<void, ErrorCode> {
            callbacks_.add("remove " + std::string(key) +
                           " tier=" + std::to_string(rank_of(tier_id)));
            return {};
        };
        callbacks.segment_sync = [](const P2PSegment&,
                                    bool) -> tl::expected<void, ErrorCode> {
            return {};
        };
        // Rectify is best-effort and unordered against a concurrent write,
        // so count its calls separately from the replica callback log.
        callbacks.rectify_route = [this](std::string_view key,
                                         std::optional<UUID>) {
            ++rectify_calls_;
            (void)key;
        };

        auto created = DataManager::create(*options, transfer_engine_,
                                           std::move(callbacks), {});
        CHECK(created.has_value())
            << "DataManager::Create failed: " << ToString(created.error());
        manager_ = std::move(created.value());

        // Priority order is stable across initializations. UUIDs are not.
        auto views = manager_->get_tier_views();
        std::sort(views.begin(), views.end(),
                  [](const TierView& lhs, const TierView& rhs) {
                      return lhs.priority > rhs.priority;
                  });
        for (size_t i = 0; i < views.size(); ++i) {
            rank_.emplace(views[i].id, static_cast<int>(i));
        }
    }

    ~Replay() {
        if (manager_) {
            manager_->stop();
            manager_->destroy();
        }
    }

    DataManager& manager() { return *manager_; }

    int rank_of(const UUID& tier_id) const {
        auto it = rank_.find(tier_id);
        return it == rank_.end() ? -1 : it->second;
    }

    /** Tier id at a placement rank, so a step can name a tier portably. */
    UUID tier_at_rank(int rank) const {
        for (const auto& [id, r] : rank_) {
            if (r == rank) return id;
        }
        return UUID{0, 0};
    }

    void drain() { DrainDataManagerForTest(*manager_); }

    std::vector<std::string> take_callbacks() {
        return callbacks_.take_sorted();
    }
    uint64_t rectify_calls() const { return rectify_calls_; }

    /** Tokens minted during the trace, addressed by name rather than value. */
    std::map<std::string, UUID> tokens_;
    /** Buffers handed out by PreWrite, so a later step can fill them. */
    std::map<std::string, RemoteBufferDesc> buffers_;

   private:
    std::shared_ptr<TransferEngine> transfer_engine_;
    std::unique_ptr<DataManager> manager_;
    std::map<UUID, int> rank_;
    CallbackLog callbacks_;
    std::atomic<uint64_t> rectify_calls_{0};
};

std::string Err(ErrorCode code) { return std::string("err:") + ToString(code); }

// --- step helpers ----------------------------------------------------------

std::string DoPut(Replay& replay, const std::string& key, size_t size) {
    const std::string payload = Payload(key, size);
    std::vector<Slice> slices = {
        {const_cast<char*>(payload.data()), payload.size()}};
    auto handle = replay.manager().put(key, slices);
    if (!handle) return Err(handle.error());
    auto waited = handle.value()->wait();
    if (!waited) return Err(waited.error());
    return "ok";
}

std::string DoGet(Replay& replay, const std::string& key, size_t size) {
    std::string out(size, '\0');
    std::vector<Slice> slices = {{out.data(), out.size()}};
    auto handle = replay.manager().get(key, slices);
    if (!handle) return Err(handle.error());
    auto waited = handle.value().task_handle->wait();
    if (!waited) return Err(waited.error());
    return "ok " + Digest(out);
}

std::string DoQuery(Replay& replay, const std::string& key) {
    auto result = replay.manager().query(key);
    if (!result) return Err(result.error());
    return "ok tier=" + std::to_string(replay.rank_of(result->first)) +
           " size=" + std::to_string(result->second);
}

std::string DoReplicaTiers(Replay& replay, const std::string& key) {
    auto ids = replay.manager().get_replica_tier_ids(key);
    std::vector<int> ranks;
    ranks.reserve(ids.size());
    for (const auto& id : ids) ranks.push_back(replay.rank_of(id));
    std::sort(ranks.begin(), ranks.end());
    std::string out = "tiers=[";
    for (size_t i = 0; i < ranks.size(); ++i) {
        if (i != 0) out += ",";
        out += std::to_string(ranks[i]);
    }
    return out + "]";
}

std::string DoWalk(Replay& replay) {
    replay.drain();
    std::vector<std::string> rows;
    replay.manager().for_each_key_batch(
        [&](std::vector<ReplicaLocation>&& batch) {
            for (const auto& entry : batch) {
                rows.push_back(entry.key + "@" +
                               std::to_string(replay.rank_of(entry.tier_id)) +
                               ":" + std::to_string(entry.size));
            }
            return true;
        });
    std::sort(rows.begin(), rows.end());
    std::string out = "walk=";
    for (const auto& row : rows) out += row + ";";
    return out;
}

/**
 * @struct Step
 * @brief One operation in the trace.
 */
struct Step {
    Step(std::string name, std::function<std::string(Replay&)> run)
        : name(std::move(name)), run(std::move(run)) {}

    std::string name;
    std::function<std::string(Replay&)> run;
};

// Stay below the fast tier's capacity. Reclaim has separate contract tests.
std::vector<Step> BuildTrace() {
    std::vector<Step> steps;
    const size_t SMALL = 4096;
    const size_t LARGE = 256 * 1024;

    // --- writes and reads ---
    for (int i = 0; i < 6; ++i) {
        const std::string key = "diff/obj/" + std::to_string(i);
        const size_t size = (i % 2 == 0) ? SMALL : LARGE;
        steps.emplace_back("put " + key, [key, size](Replay& r) {
            return DoPut(r, key, size);
        });
        steps.emplace_back("get " + key, [key, size](Replay& r) {
            return DoGet(r, key, size);
        });
        steps.emplace_back("query " + key,
                           [key](Replay& r) { return DoQuery(r, key); });
        steps.emplace_back("replicas " + key,
                           [key](Replay& r) { return DoReplicaTiers(r, key); });
    }

    // --- argument validation ---
    steps.emplace_back("put empty key", [](Replay& r) {
        const std::string payload = Payload("x", 16);
        std::vector<Slice> slices = {
            {const_cast<char*>(payload.data()), payload.size()}};
        auto handle = r.manager().put("", slices);
        if (!handle) return Err(handle.error());
        auto waited = handle.value()->wait();
        return waited ? std::string("ok") : Err(waited.error());
    });
    steps.emplace_back("put duplicate", [SMALL](Replay& r) {
        return DoPut(r, "diff/obj/0", SMALL);
    });
    steps.emplace_back("get missing", [SMALL](Replay& r) {
        return DoGet(r, "diff/absent", SMALL);
    });
    steps.emplace_back("query missing",
                       [](Replay& r) { return DoQuery(r, "diff/absent"); });
    steps.emplace_back("size missing", [](Replay& r) {
        auto result = r.manager().query_object_size("diff/absent");
        return result ? "ok size=" + std::to_string(*result)
                      : Err(result.error());
    });
    steps.emplace_back("exist missing", [](Replay& r) {
        return r.manager().exist("diff/absent") ? "true" : "false";
    });
    steps.emplace_back("exist present", [](Replay& r) {
        return r.manager().exist("diff/obj/1") ? "true" : "false";
    });
    steps.emplace_back("exist on fast tier", [](Replay& r) {
        return r.manager().exist("diff/obj/1", r.tier_at_rank(0)) ? "true"
                                                                  : "false";
    });
    steps.emplace_back("exist on slow tier", [](Replay& r) {
        return r.manager().exist("diff/obj/1", r.tier_at_rank(1)) ? "true"
                                                                  : "false";
    });

    // --- the forward write protocol ---
    steps.emplace_back("prewrite", [SMALL](Replay& r) {
        auto result = r.manager().pre_write("diff/forward", SMALL);
        if (!result) return Err(result.error());
        r.tokens_["forward"] = result->write_operation_id;
        r.buffers_["forward"] = result->remote_buffer;
        // The size is stable across runs.
        return "ok size=" + std::to_string(result->remote_buffer.size);
    });
    steps.emplace_back("prewrite same key again", [SMALL](Replay& r) {
        auto result = r.manager().pre_write("diff/forward", SMALL);
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("commit wrong token", [](Replay& r) {
        auto result = r.manager().write_commit("diff/forward", GenerateUuid());
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("commit", [SMALL](Replay& r) {
        auto pre = r.tokens_.find("forward");
        auto buffer = r.buffers_.find("forward");
        if (pre == r.tokens_.end() || buffer == r.buffers_.end()) {
            return std::string("err:no-token");
        }
        // Filled through the address PreWrite published, exactly as a peer
        // would over RDMA. Committing an untouched buffer would compare only
        // error codes and never notice a forward-write path that corrupts
        // what it stores.
        const std::string payload = Payload("diff/forward", SMALL);
        if (buffer->second.addr == 0 || buffer->second.size != payload.size()) {
            return std::string("err:unusable-buffer");
        }
        std::memcpy(reinterpret_cast<void*>(buffer->second.addr),
                    payload.data(), payload.size());
        auto result = r.manager().write_commit("diff/forward", pre->second);
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back(
        "read what the forward write stored",
        [SMALL](Replay& r) { return DoGet(r, "diff/forward", SMALL); });
    steps.emplace_back("query forward-written key",
                       [](Replay& r) { return DoQuery(r, "diff/forward"); });
    steps.emplace_back("commit again", [](Replay& r) {
        auto result =
            r.manager().write_commit("diff/forward", r.tokens_["forward"]);
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("revoke unknown", [](Replay& r) {
        auto result = r.manager().write_revoke("diff/never", GenerateUuid());
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("prewrite then revoke", [SMALL](Replay& r) {
        auto pre = r.manager().pre_write("diff/revoked", SMALL);
        if (!pre) return Err(pre.error());
        auto revoked =
            r.manager().write_revoke("diff/revoked", pre->write_operation_id);
        if (!revoked) return Err(revoked.error());
        return r.manager().exist("diff/revoked") ? std::string("visible")
                                                 : std::string("gone");
    });

    // --- pin protocol ---
    steps.emplace_back("pin", [](Replay& r) {
        auto result = r.manager().pin_key("diff/obj/1");
        if (!result) return Err(result.error());
        r.tokens_["pin1"] = result->read_operation_id;
        return "ok size=" + std::to_string(result->remote_buffer.size);
    });
    steps.emplace_back("pin again", [](Replay& r) {
        auto result = r.manager().pin_key("diff/obj/1");
        if (!result) return Err(result.error());
        return std::string(result->read_operation_id == r.tokens_["pin1"]
                               ? "ok same-token"
                               : "ok new-token");
    });
    steps.emplace_back("unpin wrong token", [](Replay& r) {
        auto result = r.manager().unpin_key("diff/obj/1", GenerateUuid());
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("unpin missing key", [](Replay& r) {
        auto result = r.manager().unpin_key("diff/absent", GenerateUuid());
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("unpin twice", [](Replay& r) {
        auto first = r.manager().unpin_key("diff/obj/1", r.tokens_["pin1"]);
        auto second = r.manager().unpin_key("diff/obj/1", r.tokens_["pin1"]);
        return (first ? std::string("ok") : Err(first.error())) + "/" +
               (second ? std::string("ok") : Err(second.error()));
    });
    steps.emplace_back("pin missing key", [](Replay& r) {
        auto result = r.manager().pin_key("diff/absent");
        return result ? std::string("ok") : Err(result.error());
    });

    // --- deletes ---
    steps.emplace_back("delete", [](Replay& r) {
        auto result = r.manager().delete_key("diff/obj/2");
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("delete again", [](Replay& r) {
        auto result = r.manager().delete_key("diff/obj/2");
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("exist after delete", [](Replay& r) {
        return r.manager().exist("diff/obj/2") ? "true" : "false";
    });
    steps.emplace_back("replicas after delete", [](Replay& r) {
        return DoReplicaTiers(r, "diff/obj/2");
    });
    steps.emplace_back("delete on wrong tier", [](Replay& r) {
        auto result = r.manager().delete_key("diff/obj/3", r.tier_at_rank(1));
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("survives wrong-tier delete", [](Replay& r) {
        return r.manager().exist("diff/obj/3") ? "true" : "false";
    });
    steps.emplace_back("delete on right tier", [](Replay& r) {
        auto result = r.manager().delete_key("diff/obj/3", r.tier_at_rank(0));
        return result ? std::string("ok") : Err(result.error());
    });
    steps.emplace_back("recreate deleted key", [SMALL](Replay& r) {
        return DoPut(r, "diff/obj/2", SMALL);
    });
    steps.emplace_back("read recreated key", [SMALL](Replay& r) {
        return DoGet(r, "diff/obj/2", SMALL);
    });

    // --- traversal and topology ---
    steps.emplace_back("walk", [](Replay& r) { return DoWalk(r); });
    steps.emplace_back("tier views", [](Replay& r) {
        auto views = r.manager().get_tier_views();
        std::sort(views.begin(), views.end(),
                  [](const TierView& lhs, const TierView& rhs) {
                      return lhs.priority > rhs.priority;
                  });
        std::string out = "views=";
        for (const auto& view : views) {
            // Not the id: it is a fresh UUID in every run.
            out += std::to_string(static_cast<int>(view.type)) + "/" +
                   std::to_string(view.capacity) + "/" +
                   std::to_string(view.priority) + ";";
        }
        return out;
    });

    // --- route rectification: fires only on a local miss ---
    steps.emplace_back("rectify present key", [](Replay& r) {
        const uint64_t before = r.rectify_calls();
        r.manager().rectify_read_route("diff/obj/1");
        return "delta=" + std::to_string(r.rectify_calls() - before);
    });
    steps.emplace_back("rectify missing key", [](Replay& r) {
        const uint64_t before = r.rectify_calls();
        r.manager().rectify_read_route("diff/absent");
        return "delta=" + std::to_string(r.rectify_calls() - before);
    });

    steps.emplace_back("prewrite onto the slow tier", [SMALL](Replay& r) {
        auto result =
            r.manager().pre_write("diff/slow", SMALL, r.tier_at_rank(1));
        if (!result) {
            EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            return Err(result.error());
        }
        ADD_FAILURE() << "PreWrite returned a descriptor for the SSD tier";
        (void)r.manager().write_revoke("diff/slow", result->write_operation_id);
        return std::string("ok");
    });
    steps.emplace_back("pin a recreated key", [](Replay& r) {
        const std::string key = "diff/obj/4";
        auto first = r.manager().pin_key(key);
        EXPECT_TRUE(first);
        if (!first) return Err(first.error());
        // Keep the old lease alive until the replacement is pinned.
        auto removed = r.manager().delete_key(key);
        EXPECT_TRUE(removed);
        if (!removed) return Err(removed.error());
        auto written = DoPut(r, key, 4096);
        EXPECT_EQ(written, "ok");
        auto again = r.manager().pin_key(key);
        EXPECT_TRUE(again);
        if (!again) return Err(again.error());
        EXPECT_NE(again->read_operation_id, first->read_operation_id);
        return std::string(again->read_operation_id == first->read_operation_id
                               ? "reused-token"
                               : "new-token");
    });

    // --- teardown ---
    steps.emplace_back("remove all", [](Replay& r) {
        auto result = r.manager().remove_all();
        return result ? "ok removed=" + std::to_string(*result)
                      : Err(result.error());
    });
    steps.emplace_back("walk after remove all",
                       [](Replay& r) { return DoWalk(r); });
    steps.emplace_back("remove all again", [](Replay& r) {
        auto result = r.manager().remove_all();
        return result ? "ok removed=" + std::to_string(*result)
                      : Err(result.error());
    });

    return steps;
}

/**
 * @struct StepResult
 */
struct StepResult {
    std::string answer;
    std::vector<std::string> callbacks;
};

std::vector<StepResult> RunTrace(const std::vector<Step>& steps,
                                 const std::filesystem::path& storage_file) {
    Replay replay(storage_file);
    std::vector<StepResult> results;
    results.reserve(steps.size());
    for (const auto& step : steps) {
        StepResult result;
        result.answer = step.run(replay);
        replay.drain();
        result.callbacks = replay.take_callbacks();
        results.push_back(std::move(result));
    }
    return results;
}

}  // namespace

class DataManagerReplayTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("DataManagerReplayTest");
            FLAGS_logtostderr = 1;
        });
    }

    void TearDown() override { std::filesystem::remove(storage_file_); }

    const std::filesystem::path storage_file_ =
        std::filesystem::temp_directory_path() /
        ("mooncake_dm_replay_" + std::to_string(GenerateUuid().first) +
         ".data");
};

TEST_F(DataManagerReplayTest, TraceIsDeterministicAcrossRestarts) {
    const auto steps = BuildTrace();
    ASSERT_FALSE(steps.empty());
    const auto first = RunTrace(steps, storage_file_);
    const auto second = RunTrace(steps, storage_file_);
    ASSERT_EQ(first.size(), steps.size());
    ASSERT_EQ(first.size(), second.size());
    for (size_t i = 0; i < steps.size(); ++i) {
        EXPECT_EQ(first[i].answer, second[i].answer)
            << "step " << i << " '" << steps[i].name << "' is not stable";
        EXPECT_EQ(first[i].callbacks, second[i].callbacks)
            << "step " << i << " '" << steps[i].name
            << "' produced unstable callbacks";
    }
}

}  // namespace mooncake
