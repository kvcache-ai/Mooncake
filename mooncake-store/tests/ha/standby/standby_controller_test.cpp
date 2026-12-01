#include "ha/standby_controller.h"

#include "ha/leadership/master_service_supervisor.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>

namespace mooncake::test {

namespace {

constexpr char kSnapshotLocalPathEnv[] = "MOONCAKE_SNAPSHOT_LOCAL_PATH";

std::string MakeTempDir(const std::string& prefix) {
    std::string templ =
        (std::filesystem::temp_directory_path() / (prefix + "XXXXXX")).string();
    if (::mkdtemp(templ.data()) == nullptr) {
        throw std::runtime_error("failed to create temp directory");
    }
    return templ;
}

// Points MOONCAKE_SNAPSHOT_LOCAL_PATH at a fresh directory for one test and
// restores the environment afterwards.
class ScopedSnapshotLocalPath {
   public:
    explicit ScopedSnapshotLocalPath(const std::string& prefix)
        : path_(MakeTempDir(prefix)) {
        if (const char* previous = std::getenv(kSnapshotLocalPathEnv)) {
            previous_ = previous;
        }
        ::setenv(kSnapshotLocalPathEnv, path_.c_str(), 1);
    }

    ~ScopedSnapshotLocalPath() {
        if (previous_) {
            ::setenv(kSnapshotLocalPathEnv, previous_->c_str(), 1);
        } else {
            ::unsetenv(kSnapshotLocalPathEnv);
        }
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

   private:
    std::string path_;
    std::optional<std::string> previous_;
};

}  // namespace

TEST(StandbyControllerTest, OplogEnablementControlsReaderController) {
    ha::HABackendSpec spec{
        .type = ha::HABackendType::ETCD,
        .connstring = "http://localhost:2379",
        .cluster_namespace = "oplog-reader-gate-test",
    };
    MasterServiceSupervisorConfig config;

    auto disabled = ha::CreateStandbyController(spec, config);
    ASSERT_NE(disabled, nullptr);
    EXPECT_EQ(ErrorCode::OK, disabled->PromoteStandby());

    config.enable_oplog = true;
    auto enabled = ha::CreateStandbyController(spec, config);
    ASSERT_NE(enabled, nullptr);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              enabled->PromoteStandby());

    spec.type = ha::HABackendType::REDIS;
    auto redis = ha::CreateStandbyController(spec, config);
    ASSERT_NE(redis, nullptr);
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              redis->PromoteStandby());

    spec.type = ha::HABackendType::K8S;
    auto unsupported = ha::CreateStandbyController(spec, config);
    ASSERT_NE(unsupported, nullptr);
    EXPECT_EQ(ErrorCode::OK, unsupported->PromoteStandby());
}

namespace {
StandbySyncStatus SyncStatus(StandbyState state, bool polled_once,
                             uint64_t lag_entries) {
    StandbySyncStatus status;
    status.state = state;
    status.polled_once = polled_once;
    status.lag_entries = lag_entries;
    return status;
}
}  // namespace

// A cold replacement pod must stay out of an election a warm standby can win:
// it is far behind until it has polled the OpLog and its lag is small.
TEST(StandbyControllerTest, FarBehindCoversBootstrapUnknownLagAndLargeLag) {
    constexpr uint64_t kMax = 1000;
    for (auto state : {StandbyState::CONNECTING, StandbyState::SYNCING,
                       StandbyState::RECOVERING, StandbyState::RECONNECTING,
                       StandbyState::FAILED}) {
        EXPECT_TRUE(ha::IsStandbyFarBehind(SyncStatus(state, true, 0), kMax));
    }
    // Watching, but no poll has finished yet: the lag is unknown.
    EXPECT_TRUE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::WATCHING, false, 0), kMax));
    // Millions of entries behind, as the cold pod was in the 2026-11-03 run.
    EXPECT_TRUE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::WATCHING, true, 4900000), kMax));
    EXPECT_TRUE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::WATCHING, true, kMax + 1), kMax));
    // Warm and caught up, or within the threshold.
    EXPECT_FALSE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::WATCHING, true, 0), kMax));
    EXPECT_FALSE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::WATCHING, true, kMax), kMax));
    // A rebootstrap keeps the state at WATCHING and only sets is_recovering;
    // the lag it reports is stale or zero.
    auto recovering = SyncStatus(StandbyState::WATCHING, true, 0);
    recovering.is_recovering = true;
    EXPECT_TRUE(ha::IsStandbyFarBehind(recovering, kMax));
    // Not replicating: nothing to hold back for.
    EXPECT_FALSE(ha::IsStandbyFarBehind(
        SyncStatus(StandbyState::STOPPED, false, 0), kMax));
}

TEST(StandbyControllerTest, FarBehindElectionGateBoundsHoldbackAndResets) {
    using namespace std::chrono_literals;
    const auto holdback = 10s;
    const auto t0 = std::chrono::steady_clock::time_point{};

    ha::detail::FarBehindElectionGate gate(holdback);
    auto decision = gate.Evaluate(false, t0);
    EXPECT_FALSE(decision.hold_back);
    EXPECT_FALSE(decision.started_hold);
    EXPECT_FALSE(gate.IsTrackingEmptyView());

    decision = gate.Evaluate(true, t0);
    EXPECT_TRUE(decision.hold_back);
    EXPECT_TRUE(decision.started_hold);
    decision = gate.Evaluate(true, t0 + 9s);
    EXPECT_TRUE(decision.hold_back);
    EXPECT_FALSE(decision.started_hold);
    decision = gate.Evaluate(true, t0 + 10s);
    EXPECT_FALSE(decision.hold_back);
    EXPECT_FALSE(decision.started_hold);

    ha::detail::FarBehindElectionGate catching_up(holdback);
    EXPECT_TRUE(catching_up.Evaluate(true, t0).hold_back);
    decision = catching_up.Evaluate(false, t0 + 3s);
    EXPECT_FALSE(decision.hold_back);
    EXPECT_FALSE(decision.started_hold);

    // Coordinator errors leave the gate untouched, so they cannot extend the
    // original deadline between supervisor iterations.
    ha::detail::FarBehindElectionGate retained(holdback);
    EXPECT_TRUE(retained.Evaluate(true, t0).hold_back);
    decision = retained.Evaluate(true, t0 + 4s);
    EXPECT_TRUE(decision.hold_back);
    EXPECT_FALSE(decision.started_hold);
    EXPECT_FALSE(retained.Evaluate(true, t0 + 10s).hold_back);

    // Observing a leader or acquiring leadership resets the hold-back window.
    retained.Reset();
    EXPECT_FALSE(retained.IsTrackingEmptyView());
    decision = retained.Evaluate(true, t0 + 12s);
    EXPECT_TRUE(decision.hold_back);
    EXPECT_TRUE(decision.started_hold);
    EXPECT_TRUE(retained.Evaluate(true, t0 + 21s).hold_back);
    EXPECT_FALSE(retained.Evaluate(true, t0 + 22s).hold_back);
}

TEST(StandbyControllerTest, PromotionReportsStandbyStartFailure) {
    // Inject a synchronous startup failure so this test does not depend on
    // asynchronous HA backend connection behavior.
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    MasterServiceSupervisorConfig config;
    config.cluster_id = "promotion-start-failure-test";
    config.enable_oplog = true;

    auto controller = ha::CreateStandbyController(
        spec, config, [] { return ErrorCode::INVALID_PARAMS; });
    ASSERT_NE(controller, nullptr);

    auto not_started = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(not_started.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, not_started.error());

    const ErrorCode start_error = controller->StartStandby(std::nullopt);
    ASSERT_NE(ErrorCode::OK, start_error);
    EXPECT_EQ(start_error, controller->PromoteStandby());
    auto failed = controller->PromoteStandbyAndExport();
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(start_error, failed.error());
}

TEST(StandbyControllerTest, ShutdownPredicatePreventsStandbyStartup) {
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    MasterServiceSupervisorConfig config;
    config.enable_oplog = true;
    config.cluster_id = "cancelled-standby-start";
    auto controller =
        ha::CreateStandbyController(spec, config, {}, [] { return true; });
    ASSERT_NE(nullptr, controller);
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED,
              controller->StartStandby(std::nullopt));
    EXPECT_EQ(ha::MasterRuntimeState::kStandby,
              controller->GetStandbyRuntimeState());
    controller->StopStandby();
}

TEST(StandbyControllerTest, BatchSnapshotDependencyFailureThrowsBeforeStart) {
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    MasterServiceSupervisorConfig config;
    config.enable_oplog = true;
    config.enable_oplog_snapshot = true;
    config.snapshot_object_store_type = "invalid";
    EXPECT_THROW(ha::CreateStandbyController(spec, config), std::runtime_error);

    // The same unused snapshot setting must not prevent pure OpLog startup.
    config.enable_oplog_snapshot = false;
    EXPECT_NO_THROW(ha::CreateStandbyController(spec, config));
}

TEST(StandbyControllerTest, BatchSnapshotRepeatedStartStopAndPromotion) {
    const char* endpoints = std::getenv("MOONCAKE_TEST_ETCD_ENDPOINTS");
    if (!endpoints) GTEST_SKIP() << "Run with the real-etcd snapshot smoke";
    ScopedSnapshotLocalPath local_path("batch-lifecycle-");
    MasterServiceSupervisorConfig config;
    config.cluster_id = "batch-lifecycle-" + UuidToString(generate_uuid());
    config.enable_oplog = true;
    config.enable_oplog_snapshot = true;
    config.snapshot_object_store_type = "local";
    config.ha_backend_connstring = endpoints;
    config.snapshot_interval_seconds = 1;
    ha::HABackendSpec spec{};
    spec.type = ha::HABackendType::ETCD;
    auto controller = ha::CreateStandbyController(spec, config);
    for (int cycle = 0; cycle < 2; ++cycle) {
        ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
        ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
        controller->StopStandby();
        controller->StopStandby();
    }
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    auto promoted = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(promoted.has_value());
    EXPECT_NE(nullptr, promoted->metadata_store);
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));
    controller.reset();  // Destruction while both workers are running.
}

TEST(StandbyControllerTest, HaWithoutOplogPromotesWithEmptyContext) {
    ha::HABackendSpec spec{
        .type = ha::HABackendType::ETCD,
        .connstring = "http://localhost:2379",
        .cluster_namespace = "ha-without-oplog-test",
    };
    MasterServiceSupervisorConfig config;
    config.enable_oplog = false;

    auto controller = ha::CreateStandbyController(spec, config);
    ASSERT_EQ(ErrorCode::OK, controller->StartStandby(std::nullopt));

    auto result = controller->PromoteStandbyAndExport();
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(0u, result->applied_seq_id);
    EXPECT_TRUE(result->objects.empty());
    EXPECT_TRUE(result->segments.empty());
}

}  // namespace mooncake::test
