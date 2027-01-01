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

#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/control_plane.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <limits>
#include <map>
#include <optional>
#include <random>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <unordered_set>

#include "tent/common/config.h"
#include "tent/common/status.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/segment.h"
#include "tent/runtime/segment_tracker.h"
#include "tent/runtime/progress_worker.h"
#include "tent/runtime/proxy_manager.h"
#include "tent/runtime/transport.h"
#include "tent/runtime/topology.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/slab.h"
#include "tent/common/utils/ip.h"
#include "tent/common/utils/random.h"
#include "tent/metrics/tent_metrics.h"
#include "tent/metrics/config_loader.h"
#include "tent/transport/hp_tcp/hp_tcp_protocol.h"
#ifdef USE_XPU
#include "tent/transport/xpu/xpu_transport.h"
#endif
#ifdef USE_MLU
#include "tent/transport/mlu/mlu_transport.h"
#endif

#ifdef USE_CUDA
#include "tent/platform/cuda.h"
#include "tent/platform/cuda_utils.h"
#endif
#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || defined(USE_MEMFABRIC)
#include "tent/platform/ascend.h"
#endif

namespace mooncake {
namespace tent {

namespace {
constexpr uint8_t kRedisMaxDbIndex = 255;
constexpr uint8_t kRedisDefaultDbIndex = 0;

// After this many consecutive failed reclaim attempts, lazyFreeBatch stops
// retrying a batch (see Batch::reclaim_abandoned). Transient errors heal in a
// pass or two and a healthy-but-inflight batch reports PENDING (which resets
// the counter), so only a permanently failing poll or queue retire gets here.
constexpr size_t kMaxReclaimAttempts = 4096;
constexpr int kMaxHpTcpMetadataRefreshRetries = 1;

std::chrono::steady_clock::time_point metricsNow() noexcept {
#if TENT_METRICS_ENABLED
    if (TentMetrics::isEnabled()) {
        return std::chrono::steady_clock::now();
    }
#endif
    return {};
}
}  // namespace

struct Batch {
    Batch() : max_size(0) { sub_batch.fill(nullptr); }

    ~Batch() {}

    std::array<Transport::SubBatchRef, kSupportedTransportTypes> sub_batch;
    std::vector<TaskInfo> task_list;
    size_t max_size;
    size_t runtime_refs{0};
    bool free_requested{false};
    bool sealed_for_stream_wait{false};
    uint64_t queue_token{0};
    // Consecutive lazyFreeBatch passes that failed to reclaim this batch
    // (poll error or queue retire error). Reset when a pass observes the
    // batch healthy (PENDING). At kMaxReclaimAttempts the batch is marked
    // reclaim_abandoned: the sweep stops retrying (and warning) and leaves
    // it for deconstruct(), which reclaims the freelist unconditionally.
    size_t reclaim_failures{0};
    bool reclaim_abandoned{false};
    // Number of tasks the last finished getBatchStatus() found all terminal,
    // 0 if it found any pending or a poll is under way. freeBatch() trusts
    // it only while the task list still has that many tasks.
    size_t all_terminal_tasks{0};

    struct SubmitHook {
        size_t start_task_id{0};
        size_t end_task_id{0};  // [start, end)
        Notification notifi;
        bool fired{false};
        std::unordered_set<SegmentID> targets;
    };
    std::vector<SubmitHook> submit_hooks;
};

std::optional<long long> tryParseConfigIntString(const std::string& value) {
    try {
        size_t parsed_chars = 0;
        long long parsed_value = std::stoll(value, &parsed_chars);
        if (parsed_chars == value.size()) {
            return parsed_value;
        }
    } catch (...) {
    }
    return std::nullopt;
}

Status validateRpcServerPortValue(long long value, const std::string& source,
                                  uint16_t& port) {
    constexpr long long kMinPort = 0;
    constexpr long long kMaxPort = std::numeric_limits<uint16_t>::max();
    if (value < kMinPort || value > kMaxPort) {
        return Status::InvalidArgument("Invalid rpc_server_port '" + source +
                                       "', expected value in range [0, " +
                                       std::to_string(kMaxPort) + "]" +
                                       LOC_MARK);
    }

    port = static_cast<uint16_t>(value);
    return Status::OK();
}

Status parseRpcServerPort(const json& raw_value, uint16_t default_value,
                          uint16_t& port) {
    if (raw_value.is_null()) {
        port = default_value;
        return Status::OK();
    }
    if (raw_value.is_number_integer() || raw_value.is_number_unsigned()) {
        long long numeric_value = raw_value.get<long long>();
        return validateRpcServerPortValue(numeric_value,
                                          std::to_string(numeric_value), port);
    }

    if (raw_value.is_string()) {
        auto string_value = raw_value.get<std::string>();
        auto parsed_value = tryParseConfigIntString(string_value);
        if (!parsed_value.has_value()) {
            return Status::InvalidArgument(
                "Invalid rpc_server_port, expected integer in range [0, "
                "65535]" LOC_MARK);
        }
        return validateRpcServerPortValue(*parsed_value, string_value, port);
    }

    return Status::InvalidArgument(
        "rpc_server_port must be an integer or integer string" LOC_MARK);
}

Status parseRpcServerThreads(const json& raw_value, size_t default_value,
                             size_t& threads) {
    constexpr long long kMinThreads = 1;
    constexpr long long kMaxThreads = 1024;
    auto validate = [&](long long value, const std::string& source) -> Status {
        if (value < kMinThreads || value > kMaxThreads) {
            return Status::InvalidArgument(
                "Invalid rpc_server_threads '" + source +
                "', expected value in range [1, " +
                std::to_string(kMaxThreads) + "]" LOC_MARK);
        }
        threads = static_cast<size_t>(value);
        return Status::OK();
    };
    if (raw_value.is_null()) {
        threads = default_value;
        return Status::OK();
    }

    if (raw_value.is_number_integer() || raw_value.is_number_unsigned()) {
        long long numeric_value = raw_value.get<long long>();
        return validate(numeric_value, std::to_string(numeric_value));
    }
    if (raw_value.is_string()) {
        auto string_value = raw_value.get<std::string>();
        auto parsed_value = tryParseConfigIntString(string_value);
        if (!parsed_value.has_value()) {
            return Status::InvalidArgument(
                "Invalid rpc_server_threads, expected integer in range [1, " +
                std::to_string(kMaxThreads) + "]" LOC_MARK);
        }
        return validate(*parsed_value, string_value);
    }

    return Status::InvalidArgument(
        "rpc_server_threads must be an integer or integer string" LOC_MARK);
}

static size_t readBatchSubmitSetting(
    const BootstrapConfig& config, ConfigResolver& resolver,
    const TentConfigKeys::ReportedKey<size_t>& key, size_t fallback, size_t low,
    size_t high) {
    // get<size_t>() would silently truncate floats or wrap negative values.
    const auto value = resolver.raw(config, key);
    if (value.is_null()) return fallback;
    if (value.is_number_unsigned() ||
        (value.is_number_integer() && value.get<int64_t>() >= 0)) {
        const auto number = value.get<uint64_t>();
        if (number >= low && number <= high) return static_cast<size_t>(number);
    }
    resolver.select(key, "native_default");
    LOG(WARNING) << "Invalid " << key.path << ", using default " << fallback;
    return fallback;
}

static BatchSubmitExecutor::Config resolveBatchSubmitConfig(
    const BootstrapConfig& config, ConfigResolver& resolver) {
    const auto& keys = TentConfigKeys::all();
    const BatchSubmitExecutor::Config defaults;
    auto settings = defaults;
    settings.threads = readBatchSubmitSetting(
        config, resolver, keys.batch_submit_threads, defaults.threads, 0,
        BatchSubmitExecutor::Config::kMaxThreads);
    settings.min_descriptors = readBatchSubmitSetting(
        config, resolver, keys.batch_submit_min_descriptors,
        defaults.min_descriptors, 1, SIZE_MAX);
    const auto* workers = "MC_BATCH_SUBMIT_THREADS";
    const auto* minimum = "MC_BATCH_SUBMIT_MIN_SIZE";
    const char* raw_threads = resolver.env.get(workers);
    const char* raw_minimum = resolver.env.get(minimum);
    const auto [valid_threads, valid_minimum] =
        settings.applyOverrides(raw_threads, raw_minimum);
    auto finish = [&](const auto& key, const char* name, const char* raw,
                      size_t value, size_t fallback, bool valid) {
        if (raw) {
            resolver.observe(key, name, valid ? json(value) : json(raw));
            resolver.select(key, valid ? name : "native_default");
        }
        resolver.resolve(key, value, fallback);
    };
    finish(keys.batch_submit_threads, workers, raw_threads, settings.threads,
           defaults.threads, valid_threads);
    finish(keys.batch_submit_min_descriptors, minimum, raw_minimum,
           settings.min_descriptors, defaults.min_descriptors, valid_minimum);
    return settings;
}

TransferEngineImpl::TransferEngineImpl()
    : TransferEngineImpl(std::make_shared<Config>()) {}

TransferEngineImpl::TransferEngineImpl(std::shared_ptr<Config> conf,
                                       bool config_loaded)
    : conf_(std::move(conf)) {
    ConfigResolver resolver;
    initialize(config_loaded, resolver);
    if (available_) config_report_ = resolver.freezeReport();
}

TransferEngineImpl::TransferEngineImpl(std::shared_ptr<Config> conf,
                                       bool config_loaded,
                                       ConfigResolver& resolver)
    : conf_(std::move(conf)) {
    initialize(config_loaded, resolver);
}

Status TransferEngineImpl::getConfigReportJson(std::string& out) const {
    if (!available_)
        return Status::InvalidArgument("Transfer engine is unavailable");
    out = config_report_;
    return Status::OK();
}

void TransferEngineImpl::initialize(bool config_loaded,
                                    ConfigResolver& resolver) {
    if (!config_loaded) return;
    if (!conf_) {
        LOG(ERROR) << "Cannot construct Transfer Engine with a null config";
        return;
    }
    auto status = resolver.prepare(*conf_);
    if (status.ok()) status = construct(resolver);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to construct Transfer Engine instance: "
                   << status.ToString();
    } else {
        available_ = true;
    }
}

TransferEngineImpl::~TransferEngineImpl() { deconstruct(); }

std::string randomSegmentName() {
    std::string name = "segment_noname_";
    for (int i = 0; i < 8; ++i) name += 'a' + SimpleRandom::Get().next(26);
    return name;
}

void setLogLevel(const std::string level) {
    if (level == "info")
        FLAGS_minloglevel = google::INFO;
    else if (level == "warning")
        FLAGS_minloglevel = google::WARNING;
    else if (level == "error")
        FLAGS_minloglevel = google::ERROR;
}

static std::optional<std::string> getLogLevel() {
    switch (FLAGS_minloglevel) {
        case google::INFO:
            return "info";
        case google::WARNING:
            return "warning";
        case google::ERROR:
            return "error";
        default:
            return std::nullopt;
    }
}

static void recordTopologyResults(ConfigResolver& resolver,
                                  const Config& config,
                                  const Topology& topology,
                                  const Platform& loader) {
    const bool discovered = topology.usedPlatformDiscovery();
    const auto filters =
        discovered ? loader.rdmaFilters() : Platform::RdmaFilters{};
    const auto& keys = TentConfigKeys::all();
    auto record = [&](const auto& key, const std::vector<std::string>& applied,
                      bool active) {
        resolver.get(config, key);
        resolver.record(key, active ? json(applied) : json(nullptr),
                        active ? "singleton_reused" : "inactive");
    };
    record(keys.rdma_whitelist, filters.whitelist, discovered);
    record(keys.rdma_blacklist, filters.blacklist,
           discovered && filters.whitelist.empty());
}

static void recordMetricsResults(ConfigResolver& resolver,
                                 const MetricsConfig& requested,
                                 bool validation_failed) {
    const auto& keys = TentConfigKeys::all();
    const auto state = TentMetrics::instance().snapshot();
    const bool compiled = TentMetrics::isCompiledIn();
    const bool running = compiled && state.initialized;
    const bool listening = running && state.port != 0;

    const char* enabled_reason = "singleton_reused";
    const char* port_reason = "inactive";
    const char* threads_reason = "inactive";
    if (!compiled) {
        enabled_reason = "not_compiled";
    } else if (listening) {
        port_reason = "singleton_reused";
        threads_reason = "singleton_reused";
    } else if (running && state.http_start_failed) {
        port_reason = "http_start_failed";
    } else if (!running && validation_failed) {
        enabled_reason = "invalid_config";
        // validateConfig() stops at the first invalid field.
        if (requested.http_port == 0) {
            port_reason = "invalid_config";
        } else if (requested.http_server_threads == 0) {
            threads_reason = "invalid_config";
        }
    }

    resolver.record(keys.metrics_enabled, running && state.enabled,
                    enabled_reason);
    resolver.record(keys.metrics_http_host, nullptr, "inactive");
    resolver.record(keys.metrics_http_port,
                    listening ? json(state.port) : json(nullptr), port_reason);
    resolver.record(
        keys.metrics_http_server_threads,
        listening ? json(state.config.http_server_threads) : json(nullptr),
        threads_reason);
    resolver.record(
        keys.metrics_report_interval,
        running ? json(state.config.report_interval_seconds) : json(nullptr),
        running ? "singleton_reused" : "inactive");
}

static std::string readIdentityFile(const char* path) {
    std::ifstream file(path);
    if (!file) return "";
    std::string content((std::istreambuf_iterator<char>(file)),
                        std::istreambuf_iterator<char>());
    if (!content.empty() && content.back() == '\n') content.pop_back();
    return content;
}

std::string getMachineID() {
    const std::string boot_id =
        readIdentityFile("/proc/sys/kernel/random/boot_id");
    const std::string machine_id = readIdentityFile("/etc/machine-id");

    if (!boot_id.empty() && !machine_id.empty()) {
        return boot_id + ":" + machine_id;
    }

    if (!boot_id.empty()) return boot_id;
    if (!machine_id.empty()) return machine_id;

    std::string content = "undefined_machine_";
    for (int i = 0; i < 16; ++i) content += 'a' + SimpleRandom::Get().next(26);
    LOG(WARNING) << "TENT getMachineID source=fallback value=" << content;
    return content;
}

Status TransferEngineImpl::setupLocalSegment() {
    auto& manager = metadata_->segmentManager();
    CHECK_STATUS(manager.updateLocal([&](SegmentDesc& segment) -> Status {
        segment.name = local_segment_name_;
        segment.type = SegmentType::Memory;
        segment.machine_id = getMachineID();
        segment.rpc_server_addr = buildIpAddrWithPort(hostname_, port_, ipv6_);
        auto& detail = std::get<MemorySegmentDesc>(segment.detail);
        detail.topology = *(topology_.get());
        return Status::OK();
    }));
    local_segment_tracker_ = std::make_unique<SegmentTracker>(manager);
    return manager.synchronizeLocal();
}

Status TransferEngineImpl::construct(ConfigResolver& resolver) {
    const auto& keys = TentConfigKeys::all();
    const auto bundle = buildTentConfigBundle(*conf_, resolver);
    batch_submit_config_ =
        resolveBatchSubmitConfig(*bundle.bootstrap, resolver);
    // Publish the snapshot before any setup step can return an error.
    std::atomic_store_explicit(&runtime_config_snapshot_, bundle.runtime,
                               std::memory_order_relaxed);
    CHECK_STATUS(parseMnnvlConfig(*conf_, mnnvl_config_));
#ifndef USE_CUDA
    if (mnnvl_config_.require_fabric)
        return Status::InvalidArgument("Strict MNNVL requires a CUDA build");
#endif
    CHECK_STATUS(ParseHpTcpTransportConfig(*conf_, &hp_tcp_transport_config_));
    // MNNVL loads when the strict engine flag asks for it, when
    // MC_ENABLE_MNNVL is set (presence-based), or when the document selects it
    // through transports/mnnvl/enable. The document leaf cannot drop the env
    // trigger, but an explicit enable=false still gates the transport off.
    const auto transports = TransportConfig::fromConfig(
        *conf_, hp_tcp_transport_config_.enabled,
        mnnvl_config_.require_fabric ||
            resolver.env.get("MC_ENABLE_MNNVL") != nullptr ||
            conf_->get("transports/mnnvl/enable", false),
        resolver);
    auto metadata_type = resolver.get(*conf_, keys.metadata_type);
    auto metadata_servers = resolver.get(*conf_, keys.metadata_servers);

    setLogLevel(resolver.get(*conf_, keys.log_level));
    const auto actual_log_level = getLogLevel();
    resolver.record(keys.log_level,
                    actual_log_level ? json(*actual_log_level) : json(nullptr),
                    actual_log_level ? "ignored_log_level" : "unavailable");

    hostname_ = resolver.get(*conf_, keys.rpc_server_hostname);
    local_segment_name_ = resolver.get(*conf_, keys.local_segment_name);
    CHECK_STATUS(parseRpcServerPort(resolver.raw(*conf_, keys.rpc_server_port),
                                    *keys.rpc_server_port.fallback, port_));
    resolver.resolve(keys.rpc_server_port, port_);
    // TCP SendData/RecvData copies are offloaded, but the RPC io_context still
    // reads the full attachment. One thread serializes concurrent bulk TCP.
    // Leave RDMA-only at 1; when TCP is on and the user did not set
    // rpc_server_threads, use several so attachments can be read in parallel.
    size_t rpc_server_threads = 1;
    const size_t rpc_threads_default =
        transports.isEnabled(TCP)
            ? std::min<size_t>(
                  8, std::max<size_t>(4, std::thread::hardware_concurrency()))
            : 1;
    CHECK_STATUS(
        parseRpcServerThreads(resolver.raw(*conf_, keys.rpc_server_threads),
                              rpc_threads_default, rpc_server_threads));
    resolver.resolve(keys.rpc_server_threads, rpc_server_threads,
                     rpc_threads_default);
    merge_requests_ = resolver.get(*conf_, keys.merge_requests);
    submit_segment_size_ = resolver.get(*conf_, keys.submit_segment_size);
    notify_rpc_fallback_ = conf_->get("notification/rpc_fallback", true);
    enable_progress_worker_ = resolver.get(*conf_, keys.enable_progress_worker);
    runtime_queue_config_.enabled =
        resolver.get(*conf_, keys.enable_runtime_queue);
    if (runtime_queue_config_.enabled) enable_progress_worker_ = true;
    runtime_queue_config_.limits.max_outstanding_owners =
        conf_->get("runtime_queue/max_outstanding_owners", 1024UL);
    runtime_queue_config_.limits.max_outstanding_bytes =
        conf_->get("runtime_queue/max_outstanding_bytes", 1UL << 30);
    runtime_queue_config_.limits.staging_owner_reserve =
        conf_->get("runtime_queue/staging_owner_reserve", 0UL);
    runtime_queue_config_.limits.staging_byte_reserve =
        conf_->get("runtime_queue/staging_byte_reserve", 0UL);
    runtime_queue_config_.limits.deadline_aware =
        conf_->get("runtime_queue/deadline_aware", false);
    runtime_queue_config_.limits.mlu_local_threshold =
        conf_->get("runtime_queue/mlu_local_threshold", 0.0);
    runtime_queue_config_.limits.promotion_slack_ns =
        conf_->get("runtime_queue/promotion_slack_ns", 0UL);
    runtime_queue_config_.max_dispatch_owners =
        conf_->get("runtime_queue/max_dispatch_owners", 64UL);
    runtime_queue_config_.max_dispatch_bytes =
        conf_->get("runtime_queue/max_dispatch_bytes", 64UL << 20);
    runtime_queue_config_.progress_fallback_interval =
        std::chrono::microseconds(
            conf_->get("runtime_queue/progress_fallback_interval_us", 50000UL));
    if (runtime_queue_config_.enabled &&
        (runtime_queue_config_.max_dispatch_owners == 0 ||
         runtime_queue_config_.max_dispatch_bytes == 0)) {
        return Status::InvalidArgument(
            "runtime queue dispatch window must be non-zero" LOC_MARK);
    }
    runtime_queue_ = std::make_unique<LocalTransferAdmissionQueue>(
        runtime_queue_config_.limits);
    const auto requested_hostname = hostname_;
    const auto requested_port = port_;
    if (!hostname_.empty())
        CHECK_STATUS(checkLocalIpAddress(hostname_, ipv6_));
    else
        CHECK_STATUS(discoverLocalIpAddress(hostname_, ipv6_));

    topology_ = std::make_shared<Topology>();
    auto loader = &Platform::getLoader(conf_);
    CHECK_STATUS(topology_->loadFromConfig(*conf_, {loader}));
    recordTopologyResults(resolver, *conf_, *topology_, *loader);

    metadata_ =
        std::make_shared<ControlService>(metadata_type, metadata_servers, this);

    CHECK_STATUS(metadata_->start(port_, ipv6_, rpc_server_threads));

    if (metadata_type == "p2p")
        local_segment_name_ = buildIpAddrWithPort(hostname_, port_, ipv6_);
    else if (local_segment_name_.empty())
        local_segment_name_ = randomSegmentName();

    CHECK_STATUS(setupLocalSegment());

    resolver.record(keys.metadata_type, metadata_type);
    resolver.record(keys.local_segment_name, local_segment_name_,
                    metadata_type == "p2p" ? "p2p_generated" : "auto_selected");
    resolver.record(
        keys.rpc_server_hostname, hostname_,
        requested_hostname.empty() ? "auto_discovered" : "dns_resolved");
    resolver.record(keys.rpc_server_port, port_,
                    requested_port ? "port_bind_fallback" : "auto_selected");
    resolver.record(keys.rpc_server_threads, rpc_server_threads);

    // Initialize transport selector
    transport_selector_ =
        std::make_unique<TransportSelector>(conf_, transports.force_mode);
    transport_selector_->setTopology(topology_);

    // Check if legacy mode is enabled (use original getTransportType logic)
    bool legacy_mode = conf_->get("use_legacy_transport_selection", false);
    transport_selector_->setLegacyMode(legacy_mode);
    if (legacy_mode) {
        LOG(INFO) << "Using legacy transport selection (original logic)";
    }

    auto load_status = loadTransports(transports);
    if (!load_status.ok()) {
        (void)deconstruct();
        return load_status;
    }
    const bool fabric_required =
        transports.force_mode == TransportConfig::ForceMode::Fabric;
    if (fabric_required && !transport_list_[FABRIC]) {
        const Status cleanup = deconstruct();
        if (!cleanup.ok()) {
            LOG(ERROR) << "Failed to unwind TENT without required Fabric: "
                       << cleanup.ToString();
        }
        return Status::NotImplemented(
            "Required Fabric transport is not built or enabled" LOC_MARK);
    }

    // A notification that arrives over the control plane - the RPC fallback
    // in sendNotification(), or a peer whose only notification path is RPC -
    // reaches ControlService::onNotify(), which drops it unless a callback is
    // registered. Queue such notifications in-process so receiveNotification()
    // hands them out. ControlService keeps a single callback: the TCP
    // transports register their own in install() below and take over.
    metadata_->setNotifyCallback([this](const Notification& notifi) -> int {
        std::lock_guard<std::mutex> lk(local_notifi_mutex_);
        local_notifi_list_.push_back(notifi);
        return 0;
    });

    std::string transport_string;
    for (size_t transport_index = 0; transport_index < transport_list_.size();
         ++transport_index) {
        auto& transport = transport_list_[transport_index];
        if (transport) {
            auto status = transport->installWithConfig(local_segment_name_,
                                                       metadata_, topology_,
                                                       conf_, bundle, resolver);
            if (!status.ok()) {
                const bool required =
                    (mnnvl_config_.require_fabric &&
                     transport_index == static_cast<size_t>(MNNVL)) ||
                    (hp_tcp_transport_config_.enabled &&
                     transport_index ==
                         static_cast<size_t>(TransportType::HP_TCP)) ||
                    (fabric_required &&
                     transport_index ==
                         static_cast<size_t>(TransportType::FABRIC));
                if (required) {
                    if (mnnvl_config_.require_fabric &&
                        transport_index == static_cast<size_t>(MNNVL)) {
                        TentMetrics::instance().recordMnnvlEvent(
                            TentMetrics::MnnvlEvent::StrictFailure);
                    }
                    // Unwind the already-started control service and any
                    // preceding transports immediately; the destructor's later
                    // deconstruct() call is intentionally idempotent.
                    const std::string transport_name = transport->getName();
                    const Status cleanup = deconstruct();
                    if (!cleanup.ok()) {
                        LOG(ERROR)
                            << "Failed to unwind TENT after required "
                            << transport_name
                            << " install failure: " << cleanup.ToString();
                    }
                    return status;
                }
                LOG(WARNING) << "Transport " << transport->getName()
                             << " skipped: " << status.ToString();
                transport = nullptr;
                continue;
            }
            transport_string += transport->getName();
            transport_string += " ";
        }
    }

    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        const auto type = static_cast<TransportType>(i);
        resolver.record(type, transport_list_[i] != nullptr);
    }
    resolver.record(keys.force_tcp, transport_selector_->isForceTcp());
    resolver.record(keys.force_fabric, transport_selector_->isForceFabric());

    // A staging worker overlaps the chunks of one request only, and a TPU
    // KV-cache batch holds a small request per layer and shard. TPU engines
    // get more workers, and stage buffers for them; others keep the defaults.
    if (transport_list_[TPU])
        staging_proxy_ = std::make_unique<ProxyManager>(this, 4 * 1024 * 1024,
                                                        /*chunk_count=*/256,
                                                        /*worker_count=*/32);
    else
        staging_proxy_ = std::make_unique<ProxyManager>(this);

    if (runtime_queue_config_.limits.deadline_aware &&
        runtime_queue_config_.limits.mlu_local_threshold > 0.0) {
        std::array<std::weak_ptr<Transport>, kSupportedTransportTypes>
            bandwidth_providers;
        bool has_bandwidth_provider = false;
        for (auto type : {TransportType::RDMA, TransportType::UB}) {
            auto& transport = transport_list_[static_cast<int>(type)];
            if (transport) {
                bandwidth_providers[static_cast<int>(type)] = transport;
                has_bandwidth_provider = true;
            }
        }
        if (has_bandwidth_provider) {
            runtime_queue_->setTransportDegradationPolicy(
                [bandwidth_providers](TransportType type) -> double {
                    if (type < 0 || type >= kSupportedTransportTypes)
                        return -1.0;
                    if (auto transport =
                            bandwidth_providers[static_cast<int>(type)]
                                .lock()) {
                        return transport->getEstimatedBandwidth();
                    }
                    return -1.0;
                },
                DegradationHooks{}, nullptr);
            LOG(INFO) << "Admission queue degradation: live network bw"
                      << ", theta_local="
                      << runtime_queue_config_.limits.mlu_local_threshold;
        } else {
            LOG(WARNING)
                << "Admission queue degradation requested but RDMA and UB "
                   "transports are unavailable";
        }
    }

    if (enable_progress_worker_) {
        progress_worker_ = std::make_unique<ProgressWorker>(
            this, runtime_queue_config_.progress_fallback_interval);
        progress_worker_->start();
    }

    // Initialize and start Metrics system
    auto metrics_config =
        MetricsConfigLoader::loadWithDefaults(conf_.get(), resolver);
    bool validation_failed = false;
    if (metrics_config.enabled) {
        std::string validation_error;
        if (!MetricsConfigLoader::validateConfig(metrics_config,
                                                 &validation_error)) {
            validation_failed = true;
            LOG(WARNING) << "Invalid metrics configuration: "
                         << validation_error << ", Metrics system disabled";
        } else {
            // Initialize metrics
            auto status = TentMetrics::instance().initialize(metrics_config);
            if (!status.ok()) {
                LOG(WARNING) << "Failed to initialize TENT metrics: "
                             << status.ToString();
            } else {
                LOG(INFO) << "TENT Metrics system initialized";
            }
        }
    } else {
        LOG(INFO) << "Metrics system disabled by configuration";
    }
    recordMetricsResults(resolver, metrics_config, validation_failed);
    resolver.record(keys.merge_requests, merge_requests_);
    resolver.record(keys.submit_segment_size,
                    runtime_queue_config_.enabled ? json(nullptr)
                                                  : json(submit_segment_size_),
                    "inactive");
    resolver.record(keys.enable_runtime_queue, runtime_queue_config_.enabled);
    resolver.record(keys.enable_progress_worker, progress_worker_ != nullptr,
                    "runtime_queue_required");
    const auto& snapshot = *bundle.runtime;
    resolver.record(keys.max_failover_attempts, snapshot.max_failover_attempts);
    resolver.record(keys.enable_auto_failover_on_poll,
                    snapshot.enable_auto_failover_on_poll);

    if (conf_->get("verbose", false)) {
        LOG(INFO) << "========== Transfer Engine Parameters ==========";
        LOG(INFO) << " - Segment Name:       " << local_segment_name_;
        LOG(INFO) << " - RPC Server Address: "
                  << buildIpAddrWithPort(hostname_, port_, ipv6_);
        LOG(INFO) << " - Metadata Type:      " << metadata_type;
        LOG(INFO) << " - Metadata Servers:   "
                  << (metadata_servers.empty() ? "" : "<redacted>");
        LOG(INFO) << " - Loaded Transports:  " << transport_string;
        LOG(INFO) << "================================================";
    } else {
        LOG(INFO) << "Transfer Engine " << local_segment_name_
                  << " started successfully";
    }

    return Status::OK();
}

Status TransferEngineImpl::deconstruct() {
    // Metrics cleanup is handled automatically by TentMetrics destructor

    // Stop the progress worker first so it cannot race with batch teardown
    // below (it dereferences BatchID into Batch* via progressBatch). Keep the
    // object alive until transports are destroyed: completion paths may still
    // issue a final no-op wake while their workers are joining.
    if (progress_worker_) {
        progress_worker_->stop();
    }

    for (auto& transport : transport_list_) {
        if (!transport) continue;
        const Status status = transport->quiesce();
        if (!status.ok()) {
            LOG(ERROR) << "Transport " << transport->getName()
                       << " quiesce failed during teardown: "
                       << status.ToString();
        }
    }

    // Destroy staging_proxy_ first: its destructor calls back into
    // unregisterLocalMemory/freeLocalMemory, which require
    // local_segment_tracker_ and metadata_ to be alive.
    staging_proxy_.reset();

    if (local_segment_tracker_) {
        local_segment_tracker_->forEach([&](const BufferDesc& desc) -> Status {
            // Snapshot entries are immutable; transports may scrub fields of
            // their deregistration argument, so hand them a copy.
            BufferDesc copy = desc;
            for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
                if (transport_list_[type])
                    transport_list_[type]->removeMemoryBuffer(copy);
            }
            return Status::OK();
        });
    }

    // Free all batches BEFORE destroying transports, so that
    // freeSubBatch() can properly return SubBatch/Slice objects
    // to the global Slab/allocator instances used by the transports.
    //
    // Safety note: freeSubBatch() only performs Slab deallocation and
    // does not access transport-internal state (workers, connections).
    // Callers must ensure no transfers are in-flight before calling
    // deconstruct().
    {
        std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
        std::unordered_set<Batch*> released_batches;
        auto release_batch = [&](Batch* batch) {
            if (!released_batches.insert(batch).second) return;
            for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
                auto& transport = transport_list_[type];
                auto& sub_batch = batch->sub_batch[type];
                if (!transport || !sub_batch) continue;
                transport->freeSubBatch(sub_batch);
            }
            Slab<Batch>::Get().deallocate(batch);
        };
        // Registry state is sharded; collect members under each shard.
        // Shutdown is quiesced (progress_mutex_ held, no pollers expected),
        // so a brief per-shard lock per batch is sufficient.
        for (auto& shard : batch_shards_) {
            std::lock_guard<std::recursive_mutex> shard_lk(shard.mtx);
            for (auto* batch : shard.active_batches) release_batch(batch);
            shard.active_batches.clear();
            shard.alive_batches.clear();
        }
        for (auto* batch : batch_freelist_) release_batch(batch);
        batch_freelist_.clear();
    }

    // Now safe to destroy transports (workers join here)
    for (auto& transport : transport_list_) transport.reset();

    // Staging resources adopted from a timed-out ProxyManager drain may only
    // be touched now that the workers above have joined and their completion
    // queues are drained. Reclaiming them cleanly is not possible here:
    // freeSubBatch() is a virtual on the transports just destroyed, and
    // freeLocalMemory()/unregisterLocalMemory() route through raw Transport
    // pointers captured in allocated_memory_. Following the
    // resource_abandoned_ precedent in mooncake-pg, leak them on purpose
    // until process exit instead of risking a use-after-free. The abandoned
    // holder is kept reachable from a static registry (and the Batch shells
    // stay inside the Slab arenas) so LeakSanitizer stays quiet.
    {
        std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
        if (!deferred_stage_teardown_.empty()) {
            LOG(WARNING) << "Abandoning "
                         << deferred_stage_teardown_.batches.size()
                         << " undrained staging batches and "
                         << deferred_stage_teardown_.stage_buffers.size()
                         << " local stage buffer arenas until process exit";
            for (auto& entry : deferred_stage_teardown_.stage_buffers) {
                // The bitmap is plain host memory only the (already joined)
                // staging workers touched; the chunks are what the transport
                // slices pointed at, so only they must be kept.
                delete[] entry.bitmap;
                entry.bitmap = nullptr;
            }
            static std::mutex abandoned_mu;
            static auto* abandoned = new std::vector<DeferredStageTeardown>();
            std::lock_guard<std::mutex> alk(abandoned_mu);
            abandoned->push_back(std::move(deferred_stage_teardown_));
            deferred_stage_teardown_ = DeferredStageTeardown();
        }
    }

    progress_worker_.reset();
    local_segment_tracker_.reset();
    if (metadata_) {
        // The in-process notify callback registered by construct() captures
        // this engine; the transports already dropped theirs.
        metadata_->setNotifyCallback(nullptr);
        metadata_->segmentManager().deleteLocal();
        metadata_.reset();
    }
    return Status::OK();
}

const std::string TransferEngineImpl::getSegmentName() const {
    return local_segment_name_;
}

const std::string TransferEngineImpl::getRpcServerAddress() const {
    return hostname_;
}

uint16_t TransferEngineImpl::getRpcServerPort() const { return port_; }

std::shared_ptr<Topology> TransferEngineImpl::getLocalTopology() const {
    return topology_;
}

Status TransferEngineImpl::exportLocalSegment(std::string& shared_handle) {
    return Status::NotImplemented(
        "exportLocalSegment not implemented" LOC_MARK);
}

Status TransferEngineImpl::importRemoteSegment(
    SegmentID& handle, const std::string& shared_handle) {
    return Status::NotImplemented(
        "importRemoteSegment not implemented" LOC_MARK);
}

Status TransferEngineImpl::openSegment(SegmentID& handle,
                                       const std::string& segment_name) {
    if (segment_name.empty() || segment_name == local_segment_name_) {
        handle = LOCAL_SEGMENT_ID;
        return Status::OK();
    }
    return metadata_->segmentManager().openRemote(handle, segment_name);
}

Status TransferEngineImpl::closeSegment(SegmentID handle) {
    if (handle == LOCAL_SEGMENT_ID) return Status::OK();
#ifdef USE_XPU
    // Unmap the peer XPU buffers imported for this segment (IPC).
    if (auto* xpu = dynamic_cast<XpuTransport*>(transport_list_[XPU].get()))
        xpu->closeRemoteSegment(handle);
#endif
#ifdef USE_MLU
    if (auto* mlu = dynamic_cast<MluTransport*>(transport_list_[MLU].get()))
        mlu->closeRemoteSegment(handle);
#endif
    return metadata_->segmentManager().closeRemote(handle);
}

Status TransferEngineImpl::getSegmentInfo(SegmentID handle, SegmentInfo& info) {
    // Owning reference: keeps the snapshot alive while we read through it.
    SegmentDescRef desc;
    if (handle == LOCAL_SEGMENT_ID) {
        desc = metadata_->segmentManager().getLocal();
    } else {
        CHECK_STATUS(metadata_->segmentManager().getRemoteCached(desc, handle));
    }
    info.buffers.clear();
    if (desc->type == SegmentType::File) {
        info.type = SegmentInfo::File;
        auto& detail = std::get<FileSegmentDesc>(desc->detail);
        for (auto& entry : detail.buffers) {
            info.buffers.emplace_back(
                SegmentInfo::Buffer{.base = entry.offset,
                                    .length = entry.length,
                                    .location = kWildcardLocation});
        }
    } else {
        info.type = SegmentInfo::Memory;
        auto& detail = std::get<MemorySegmentDesc>(desc->detail);
        for (auto& entry : detail.buffers) {
            if (entry.internal) continue;
            info.buffers.emplace_back(
                SegmentInfo::Buffer{.base = (uint64_t)entry.addr,
                                    .length = entry.length,
                                    .location = entry.location});
        }
    }
    return Status::OK();
}

Status TransferEngineImpl::allocateLocalMemory(void** addr, size_t size,
                                               Location location) {
    return allocateLocalMemory(addr, size, location, false);
}

Status TransferEngineImpl::allocateLocalMemory(void** addr, size_t size,
                                               Location location,
                                               bool internal) {
    // Decide transport type based on location
    MemoryOptions options;
    options.location = location;
    options.internal = internal;
    if (location == kWildcardLocation ||
        LocationParser(location).type() == "cpu") {
        if (transport_list_[MNNVL] &&
            transport_list_[MNNVL]->capabilities().dram_to_dram)
            options.type = MNNVL;  // EGM: host memory NVLink peers can address
        else if (transport_list_[SHM])
            options.type = SHM;
        else if (transport_list_[RDMA])
            options.type = RDMA;
        else if (transport_list_[UB])
            options.type = UB;
        else if (transport_list_[FABRIC])
            options.type = FABRIC;
        else if (transport_list_[TCP])
            options.type = TCP;
        else
            options.type = HP_TCP;
    } else {
        if (transport_list_[MNNVL])
            options.type = MNNVL;
        else if (transport_list_[RDMA])
            options.type = RDMA;
        else if (transport_list_[UB])
            options.type = UB;
        else if (transport_list_[FABRIC])
            options.type = FABRIC;
        else if (transport_list_[TCP])
            options.type = TCP;
        else
            options.type = HP_TCP;
    }
    return allocateLocalMemory(addr, size, options);
}

Status TransferEngineImpl::allocateLocalMemory(void** addr, size_t size,
                                               MemoryOptions& options) {
    TransportType selected_type = options.type;
    if (options.global_address && selected_type == UNSPEC) {
        for (auto type : getSupportedTransports(UNSPEC)) {
            if (transport_list_[type]->supportsGlobalAddressing()) {
                selected_type = type;
                break;
            }
        }
        if (selected_type == UNSPEC)
            return Status::NotImplemented(
                "No global-address transport" LOC_MARK);
    }
    const auto location_type = LocationParser(options.location).type();
    const bool host_location =
        options.location == kWildcardLocation || location_type == "cpu";
    if (selected_type == UNSPEC) {
        if (mnnvl_config_.require_fabric &&
            (location_type == "cuda" ||
             (host_location && mnnvl_config_.egm_enabled)))
            selected_type = MNNVL;
        else if (host_location && transport_list_[MNNVL] &&
                 transport_list_[MNNVL]->capabilities().dram_to_dram)
            selected_type = MNNVL;  // EGM: host memory NVLink peers can address
        else if (transport_list_[RDMA])
            selected_type = RDMA;
        else if (transport_list_[UB])
            selected_type = UB;
        else if (transport_list_[FABRIC])
            selected_type = FABRIC;
        else if (transport_list_[TCP])
            selected_type = TCP;
        else if (transport_list_[HP_TCP])
            selected_type = HP_TCP;
        else if (host_location && transport_list_[SHM])
            selected_type = SHM;
        else
            return Status::InvalidArgument(
                "Not supported type in memory options" LOC_MARK);
    }
    if (options.require_remote_export &&
        (options.type != MNNVL || !transport_list_[MNNVL])) {
        // The flag is a requirement, not a preference: auto-selection must
        // not hand out an RDMA/TCP range that can never be exported.
        return Status::InvalidArgument(
            "require_remote_export requires the MNNVL transport" LOC_MARK);
    }
    if (mnnvl_config_.require_fabric &&
        (location_type == "cuda" ||
         (mnnvl_config_.egm_enabled && host_location)) &&
        selected_type != MNNVL)
        return Status::InvalidArgument(
            "Strict MNNVL allocation cannot use another transport");
    if (selected_type <= UNSPEC || selected_type >= kNumTransportTypes)
        return Status::InvalidArgument(
            "Invalid memory transport type" LOC_MARK);
    auto& transport = transport_list_[selected_type];
    if (!transport)
        return Status::InvalidArgument(
            "Not supported type in memory options" LOC_MARK);
    if (options.global_address && !transport->supportsGlobalAddressing())
        return Status::NotImplemented(
            "Transport has no global-address allocator" LOC_MARK);
    const bool transport_owned =
        selected_type == SHM || selected_type == MNNVL ||
        selected_type == NVLINK || selected_type == MEMFABRIC;
    const bool default_shm =
        selected_type == SHM && options.location == kWildcardLocation;
    MemoryOptions alloc_options = options;
    alloc_options.type = selected_type;
    if (default_shm) alloc_options.location = "cpu:0";
    auto status = transport->allocateLocalMemory(addr, size, alloc_options);
    if (!status.ok()) return status;
    // Keep wildcard registration based on the actual memory-location probe.
    if (default_shm) alloc_options.location = kWildcardLocation;
    alloc_options.type = selected_type;
    AllocatedMemory entry{.addr = *addr,
                          .size = size,
                          .transport = transport.get(),
                          .options = alloc_options};
    const TransportType caller_type = options.type;
    options = std::move(alloc_options);
    // Only transport-owned allocators tie the buffer or its MemoryOptions
    // metadata to that transport; generic Platform::allocate-backed transports
    // leave an unspecified caller type as UNSPEC so registerLocalMemory()
    // registers across all enabled transports.
    options.type = transport_owned ? selected_type : caller_type;
    std::lock_guard<std::mutex> lock(mutex_);
    allocated_memory_.push_back(entry);
    return Status::OK();
}

bool TransferEngineImpl::requiresStagedCleanup(uint64_t base,
                                               size_t size) const {
    auto covers = [&](const BufferDesc& desc) {
        return desc.addr <= base && base - desc.addr < desc.length &&
               (!size || size <= desc.length - (base - desc.addr));
    };
    if (pending_mnnvl_metadata_.count(base)) return true;
    for (const auto& pending : pending_mnnvl_unregister_)
        if (covers(pending.second)) return true;
    auto segment = metadata_->segmentManager().getLocal();
    if (!segment) return false;
    for (const auto& buffer :
         std::get<MemorySegmentDesc>(segment->detail).buffers)
        if (buffer.require_remote_export && covers(buffer)) return true;
    return false;
}

bool TransferEngineImpl::overlapsStrictRegistration(uint64_t base,
                                                    size_t size) const {
    if (!size) return false;
    const uint64_t end = base + size;
    // Any overlap counts: a 16-byte export inside a 64-byte allocation still
    // pins the allocation, so freeing it would leave the descriptor live.
    auto overlaps = [&](const BufferDesc& desc) {
        return desc.addr < end && base < desc.addr + desc.length;
    };
    for (const auto& pending : pending_mnnvl_unregister_)
        if (overlaps(pending.second)) return true;
    for (uint64_t pending : pending_mnnvl_metadata_)
        if (pending >= base && pending - base < size) return true;
    auto segment = metadata_->segmentManager().getLocal();
    if (!segment) return false;
    for (const auto& buffer :
         std::get<MemorySegmentDesc>(segment->detail).buffers)
        if (buffer.require_remote_export && overlaps(buffer)) return true;
    return false;
}

bool TransferEngineImpl::overlapsDrainingRange(uint64_t base,
                                               size_t length) const {
    if (draining_ranges_.empty() || !length) return false;
    if (length > UINT64_MAX - base) return true;
    const uint64_t end = base + length;
    for (const auto& range : draining_ranges_)
        if (base < range.end && range.base < end) return true;
    return false;
}

Status TransferEngineImpl::rejectDrainingRequests(
    const std::vector<Request>& request_list) const {
    for (const auto& request : request_list) {
        if (overlapsDrainingRange(reinterpret_cast<uint64_t>(request.source),
                                  request.length) ||
            (request.target_id == LOCAL_SEGMENT_ID &&
             overlapsDrainingRange(request.target_offset, request.length)))
            return Status::InvalidArgument(
                "Memory range is being unregistered" LOC_MARK);
    }
    return Status::OK();
}

Status TransferEngineImpl::drainLocalMemoryRange(void* addr, size_t length) {
    const uint64_t base = reinterpret_cast<uint64_t>(addr);
    if (!base || !length || length > UINT64_MAX - base)
        return Status::InvalidArgument("Invalid drain range" LOC_MARK);
    DrainBarrier barrier(this, base, base + length);
    return drainPublishedRange(base, base + length);
}

TransferEngineImpl::DrainBarrier::DrainBarrier(TransferEngineImpl* engine,
                                               uint64_t base, uint64_t end)
    : engine_(engine), range_{base, end} {
    std::unique_lock<std::shared_mutex> gate(engine_->drain_gate_);
    engine_->draining_ranges_.push_back(range_);
}

TransferEngineImpl::DrainBarrier::~DrainBarrier() {
    std::unique_lock<std::shared_mutex> gate(engine_->drain_gate_);
    auto& ranges = engine_->draining_ranges_;
    auto it = std::find_if(
        ranges.begin(), ranges.end(), [&](const DrainingRange& entry) {
            return entry.base == range_.base && entry.end == range_.end;
        });
    if (it != ranges.end()) ranges.erase(it);
}

Status TransferEngineImpl::drainPublishedRange(uint64_t base, uint64_t end) {
    // The range is already published by DrainBarrier: submissions accepted
    // before that point have reached their transport, so the drain below
    // covers them, and submissions arriving later are rejected by
    // submitTransfer().
    auto overlaps = [&](uint64_t address, size_t len) {
        if (!address || !len || len > UINT64_MAX - address) return false;
        return address < end && base < address + len;
    };
    Status first = Status::OK();
    {
        // Hold the progress lock across cancel and drain so the dispatcher
        // cannot hand a queued owner to a transport after the drain snapshot.
        std::lock_guard<std::recursive_mutex> lock(progress_mutex_);
        if (runtime_queue_config_.enabled) {
            std::vector<QueueOwnerId> touched;
            for (const auto& entry : queued_owners_) {
                if (entry.second.in_dispatch_window) continue;
                auto* batch = entry.second.batch;
                if (!batch ||
                    entry.second.owner_task_id >= batch->task_list.size())
                    continue;
                const auto& request =
                    batch->task_list[entry.second.owner_task_id].request;
                if (overlaps(reinterpret_cast<uint64_t>(request.source),
                             request.length) ||
                    (request.target_id == LOCAL_SEGMENT_ID &&
                     overlaps(request.target_offset, request.length)))
                    touched.push_back(entry.first);
            }
            for (const auto owner_id : touched) {
                auto status = cancelQueuedOwner(owner_id);
                if (!status.ok())
                    LOG(WARNING)
                        << "range drain: queued owner " << owner_id
                        << " could not be canceled: " << status.ToString();
            }
        }
        // Strict ranges are pinned to MNNVL, the only export transport, so
        // draining it covers every local write already issued to this range.
        // Remote peers are fenced only by the export removal that follows, and
        // a poll-time failover resubmit (resubmitTransferTask) posts a new
        // transport task without passing this gate.
        // TCP/RDMA quiesce() is permanent and must stay on the teardown path.
        if (transport_list_[MNNVL]) first = transport_list_[MNNVL]->quiesce();
    }
    return first;
}

Status TransferEngineImpl::quiesce() {
    // Serialize against polling/deferred free; caller stops new submissions.
    std::lock_guard<std::recursive_mutex> lock(progress_mutex_);
    if (runtime_queue_config_.enabled) {
        // An admitted-but-undispatched owner has not touched a transport yet,
        // so the drain below cannot cover it, and dispatching it afterwards
        // could target memory the caller is about to release. Abort those
        // owners; ones already in the dispatch window are on a transport and
        // are covered by the drain.
        std::vector<QueueOwnerId> waiting;
        for (const auto& entry : queued_owners_)
            if (!entry.second.in_dispatch_window)
                waiting.push_back(entry.first);
        for (const auto owner_id : waiting) {
            auto status = cancelQueuedOwner(owner_id);
            if (!status.ok())
                LOG(WARNING) << "quiesce: queued owner " << owner_id
                             << " could not be canceled: " << status.ToString();
        }
    }
    Status first = Status::OK();
    for (const auto& transport : transport_list_) {
        if (!transport) continue;
        auto status = transport->quiesce();
        if (!status.ok() && first.ok()) first = status;
    }
    return first;
}

Status TransferEngineImpl::freeLocalMemory(void* addr) {
    // Staged cleanup follows the range, not the engine: either the allocation
    // asked for a remote export or a registration of the same range did. The
    // lookup runs first so the contract travels with the memory it frees.
    size_t size = 0;
    bool exported_allocation = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& entry : allocated_memory_) {
            if (entry.addr != addr) continue;
            size = entry.size;
            exported_allocation = entry.options.require_remote_export;
            break;
        }
    }
    const uint64_t base = reinterpret_cast<uint64_t>(addr);
    std::unique_lock<std::recursive_mutex> strict_lock(strict_memory_mutex_);
    const bool strict =
        exported_allocation || overlapsStrictRegistration(base, size);
    if (!strict) {
        // Release before the ordinary free so engines that never export do not
        // serialize their frees on the staged-cleanup lock.
        strict_lock.unlock();
    } else {
        // Releasing one exported allocation must not stop transports that
        // still serve the rest of the engine: quiesce() is permanent for TCP
        // and RDMA, so drain the range this allocation covered instead.
        CHECK_STATUS(drainLocalMemoryRange(addr, size));
    }
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = allocated_memory_.begin(); it != allocated_memory_.end();
         ++it) {
        if (it->addr == addr) {
            if (it->options.global_address) {
                auto segment = metadata_->segmentManager().getLocal();
                if (segment) {
                    const auto base = reinterpret_cast<uint64_t>(addr);
                    for (const auto& buffer :
                         std::get<MemorySegmentDesc>(segment->detail).buffers) {
                        if (buffer.addr < base + it->size &&
                            base < buffer.addr + buffer.length)
                            return Status::InvalidArgument(
                                "Unregister GVA memory before freeing "
                                "it" LOC_MARK);
                    }
                }
            }
            if (strict) {
                const uint64_t base = reinterpret_cast<uint64_t>(addr);
                auto overlaps = [&](const BufferDesc& buffer) {
                    return buffer.addr < base + it->size &&
                           base < buffer.addr + buffer.length;
                };
                auto snapshot = metadata_->segmentManager().getLocal();
                for (const auto& buffer :
                     std::get<MemorySegmentDesc>(snapshot->detail).buffers)
                    if (overlaps(buffer))
                        return Status::InvalidArgument(
                            "EGM allocation remains registered" LOC_MARK);
                for (const auto& pending : pending_mnnvl_unregister_)
                    if (overlaps(pending.second))
                        return Status::InvalidArgument(
                            "EGM deregistration remains pending" LOC_MARK);
                for (uint64_t pending : pending_mnnvl_metadata_)
                    if (pending >= base && pending - base < it->size)
                        return Status::InvalidArgument(
                            "EGM metadata removal remains pending" LOC_MARK);
            }
            auto status = it->transport->freeLocalMemory(addr, it->size);
            if (!status.ok()) {
                LOG(WARNING)
                    << "Failed to free local memory, addr=" << addr
                    << ", size=" << it->size << ": " << status.ToString();
                return status;
            }
            allocated_memory_.erase(it);
            return Status::OK();
        }
    }
    return Status::InvalidArgument("Address region not registered" LOC_MARK);
}

Status TransferEngineImpl::mapRemoteMemory(SegmentID peer, void* gva,
                                           size_t size, TransportType type) {
    const auto address = reinterpret_cast<uint64_t>(gva);
    if (peer == LOCAL_SEGMENT_ID || !address || !size ||
        size > UINT64_MAX - address || type < UNSPEC ||
        type >= kNumTransportTypes)
        return Status::InvalidArgument(
            "Invalid global mapping range or transport" LOC_MARK);
    std::vector<TransportType> exported;
    if (type == UNSPEC) {
        SegmentDescRef pin;
        CHECK_STATUS(metadata_->segmentManager().withCachedSegment(
            peer, pin, [&](SegmentDesc* segment) -> Status {
                auto* buffer = segment->findBuffer(address, size);
                if (!buffer)
                    return Status::NeedsRefreshCache(
                        "Memory range is not registered" LOC_MARK);
                exported = buffer->transports;
                return Status::OK();
            }));
    }
    for (auto candidate : getSupportedTransports(type)) {
        if (transport_list_[candidate]->supportsGlobalAddressing() &&
            (type != UNSPEC || std::find(exported.begin(), exported.end(),
                                         candidate) != exported.end()))
            return transport_list_[candidate]->mapRemoteMemory(peer, gva, size);
    }
    return Status::NotImplemented("No global-address transport" LOC_MARK);
}

Status TransferEngineImpl::unmapRemoteMemory(SegmentID peer, void* gva,
                                             TransportType type) {
    if (peer == LOCAL_SEGMENT_ID || !gva || type < UNSPEC ||
        type >= kNumTransportTypes)
        return Status::InvalidArgument(
            "Invalid global mapping or transport" LOC_MARK);
    Status status =
        Status::NotImplemented("No global-address transport" LOC_MARK);
    for (auto candidate : getSupportedTransports(type)) {
        if (!transport_list_[candidate]->supportsGlobalAddressing()) continue;
        status = transport_list_[candidate]->unmapRemoteMemory(peer, gva);
        if (status.ok() ||
            (!status.IsInvalidArgument() && !status.IsNotImplemented()))
            return status;
    }
    return status;
}

// Forward declaration: getTypeEnum() is defined below but is needed by the
// registerLocalMemory location-override validation.
static MemoryType getTypeEnum(const std::string& type);

Status TransferEngineImpl::registerLocalMemory(void* addr, size_t size,
                                               Permission permission) {
    MemoryOptions options;
    options.perm = permission;
    return registerLocalMemory({addr}, {size}, options);
}

Status TransferEngineImpl::registerLocalMemory(std::vector<void*> addr_list,
                                               std::vector<size_t> size_list,
                                               Permission permission) {
    MemoryOptions options;
    options.perm = permission;
    return registerLocalMemory(addr_list, size_list, options);
}

std::vector<TransportType> TransferEngineImpl::getSupportedTransports(
    TransportType request_type) {
    std::vector<TransportType> result;
    if (request_type != UNSPEC) {
        if (request_type >= 0 && request_type < kSupportedTransportTypes &&
            transport_list_[request_type]) {
            result.push_back(request_type);
        }
        return result;
    }
    if (transport_list_[MNNVL]) result.push_back(MNNVL);
    if (transport_list_[NVLINK]) result.push_back(NVLINK);
    // Prefer TPU/XPU/MLU local copies over TCP's device-copy fallback. None
    // advertises host-to-host capability, so host network order is intact.
    if (transport_list_[TPU]) result.push_back(TPU);
    if (transport_list_[XPU]) result.push_back(XPU);
    if (transport_list_[MLU]) result.push_back(MLU);
    if (transport_list_[RDMA]) result.push_back(RDMA);
    if (transport_list_[UB]) result.push_back(UB);
    if (transport_list_[FABRIC]) result.push_back(FABRIC);
    if (transport_list_[SUNRISE_LINK]) result.push_back(SUNRISE_LINK);
    if (transport_list_[AscendDirect]) result.push_back(AscendDirect);
    if (transport_list_[SHM]) result.push_back(SHM);
    if (transport_list_[TCP]) result.push_back(TCP);
    if (transport_list_[HP_TCP]) result.push_back(HP_TCP);
    if (transport_list_[GDS]) result.push_back(GDS);
    if (transport_list_[MPCOMM]) result.push_back(MPCOMM);
    if (transport_list_[HYLINK]) result.push_back(HYLINK);
    if (transport_list_[MEMFABRIC]) result.push_back(MEMFABRIC);
    return result;
}

Status TransferEngineImpl::registerLocalMemory(std::vector<void*> addr_list,
                                               std::vector<size_t> size_list,
                                               MemoryOptions& options) {
    // A plain registration still clears a retry marker left by an earlier
    // export, so it has to serialize with the staged paths. One engine can
    // now serve exported and ordinary ranges at the same time, which the
    // engine-wide profile made impossible.
    std::lock_guard<std::recursive_mutex> strict_lock(strict_memory_mutex_);
    if (addr_list.size() != size_list.size()) {
        return Status::InvalidArgument(
            "Mismatched addresses and sizes in registerLocalMemory" LOC_MARK);
    }
    if (options.require_remote_export && options.perm == kLocalReadWrite) {
        return Status::InvalidArgument(
            "require_remote_export conflicts with a local-only "
            "permission" LOC_MARK);
    }
    auto transports = getSupportedTransports(options.type);
    if (transports.empty()) {
        return Status::InvalidArgument(
            "No available transport for registerLocalMemory" LOC_MARK);
    }

    // Build BufferDescs: warm-up → NUMA probe → fill location
    std::vector<BufferDesc> desc_list;
    desc_list.reserve(addr_list.size());
    for (size_t i = 0; i < addr_list.size(); ++i) {
        BufferDesc desc;
        desc.addr = (uint64_t)addr_list[i];
        desc.length = size_list[i];

        auto& platform = Platform::getLoader();
#ifdef USE_CUDA
        // Warm-up can register memory temporarily, so validate it first.
        auto* cuda = dynamic_cast<CudaPlatform*>(&platform);
        CudaPointerInfo pointer_info;
        if (cuda)
            CHECK_STATUS(
                cuda->validateMemoryRegistration(addr_list[i], pointer_info));
#endif

        // MR warm-up: pin pages via temp ibv_reg_mr, benefits both
        // subsequent RDMA registration and NUMA probing
        bool pages_pinned = false;
        for (auto type : transports) {
            if (transport_list_[type]->warmupMemory(addr_list[i],
                                                    size_list[i])) {
                pages_pinned = true;
                break;
            }
        }

        // NUMA probe: skip prefault if warm-up already pinned pages
        std::vector<RangeLocation> entries;
#ifdef USE_CUDA
        if (cuda) {
            entries = cuda->getLocation(addr_list[i], size_list[i],
                                        pages_pinned, pointer_info);
        } else
#endif
#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || defined(USE_MEMFABRIC)
            if (auto* ascend = dynamic_cast<AscendPlatform*>(&platform)) {
            entries = ascend->getLocation(addr_list[i], size_list[i],
                                          pages_pinned, options.location);
        } else
#endif
        {
            entries =
                platform.getLocation(addr_list[i], size_list[i], pages_pinned);
        }
        if (entries.empty())
            return Status::InvalidArgument(
                "Unable to locate registered memory range" LOC_MARK);
        if (entries.size() == 1) {
            desc.location = entries[0].location;
        } else {
            desc.location = entries[0].location;
            desc.regions = coalesceRegions(entries);
        }
        desc.ref_count = 1;
        // The probe is the source of truth for transport selection: it
        // classifies the memory (cpu/cuda/...). A caller-supplied location
        // may refine the probe within the SAME memory type (e.g. probe
        // "cpu:0" -> caller "cpu:1"), but must not replace it with an
        // incompatible or unknown type. Classic TE encodes NUMA-segmented
        // host DRAM as "segments:4096:0,1"; that is a TE dialect TENT's
        // type system does not understand, and blindly adopting it would
        // make getTypeEnum() return MTYPE_UNKNOWN and break transport
        // selection. Validate before overriding: keep the probe when the
        // caller is a wildcard, unknown, or a different type.
        if (options.location != kWildcardLocation &&
            !options.location.empty()) {
            auto probed_type =
                getTypeEnum(LocationParser(desc.location).type());
            auto caller_type =
                getTypeEnum(LocationParser(options.location).type());
            if (caller_type == MTYPE_UNKNOWN) {
                LOG(WARNING)
                    << "Ignoring unknown caller location '" << options.location
                    << "' for registered memory at " << addr_list[i]
                    << " (probed '" << desc.location
                    << "'); keeping probed location";
            } else if (caller_type != probed_type) {
                LOG(WARNING) << "Ignoring caller location '" << options.location
                             << "' (type mismatch with probed '"
                             << desc.location << "') for registered memory at "
                             << addr_list[i] << "; keeping probed location";
            } else {
                desc.location = options.location;
            }
        }
        if (options.internal) desc.internal = options.internal;
        desc.permission = options.perm;
        desc.require_remote_export = options.require_remote_export;
        desc_list.push_back(std::move(desc));
    }

    auto needs_export = [&](const BufferDesc& desc) {
        if (options.perm == kLocalReadWrite) return false;
        return options.require_remote_export ||
               (mnnvl_config_.require_fabric &&
                (LocationParser(desc.location).type() == "cuda" ||
                 mnnvl_config_.egm_enabled));
    };
    auto valid_export = [](const BufferDesc& desc) {
        return desc.permission != kLocalReadWrite &&
               !desc.mnnvl_handle.empty() &&
               std::find(desc.transports.begin(), desc.transports.end(),
                         MNNVL) != desc.transports.end();
    };
    const bool required_export =
        std::any_of(desc_list.begin(), desc_list.end(), needs_export);
    const auto requested_descs =
        required_export ? desc_list : std::vector<BufferDesc>{};
    if (required_export && ((options.type != UNSPEC && options.type != MNNVL) ||
                            !transport_list_[MNNVL]))
        return Status::InvalidArgument(
            "Strict MNNVL registration requires MNNVL");
    bool need_sync = false;
    auto status = local_segment_tracker_->addInBatch(
        desc_list,
        [&](std::vector<BufferDesc>& descs) -> Status {
            // Duplicate ranges are pinned by SegmentTracker before this
            // callback. Never turn an existing local-only registration into a
            // successful remotely accessible strict registration without an
            // actual export.
            if (required_export) {
                auto existing_status = local_segment_tracker_->forEach(
                    [&](const BufferDesc& existing) {
                        for (const auto& requested : requested_descs) {
                            if (existing.addr == requested.addr &&
                                existing.length == requested.length &&
                                needs_export(requested) &&
                                !valid_export(existing))
                                return Status::InvalidArgument(
                                    "Existing registration has no MNNVL fabric "
                                    "export");
                        }
                        return Status::OK();
                    });
                if (!existing_status.ok()) return existing_status;
            }
            const bool hp_tcp_required =
                options.type == HP_TCP ||
                (options.type == UNSPEC && transports.size() == 1 &&
                 transports.front() == HP_TCP);
            const bool fabric_required =
                options.type == FABRIC ||
                (options.type == UNSPEC &&
                 conf_->get(TentConfigKeys::all().force_fabric.path, false));
            std::vector<TransportType> registered_transports;
            auto rollbackRegisteredTransports = [&] {
                for (auto registered : registered_transports) {
                    for (auto& desc : descs) {
                        auto cleanup =
                            transport_list_[registered]->removeMemoryBuffer(
                                desc);
                        if (!cleanup.ok()) LOG(WARNING) << cleanup.ToString();
                    }
                }
            };
            Status first_error = Status::OK();
            for (auto type : transports) {
                const auto before = descs;
                auto s = transport_list_[type]->addMemoryBuffer(descs, options);
                if (s.ok() && type == MNNVL && required_export) {
                    for (const auto& desc : descs) {
                        if (needs_export(desc) && !valid_export(desc)) {
                            s = Status::InvalidArgument(
                                "MNNVL registration returned no fabric export");
                            break;
                        }
                    }
                }
                if (!s.ok()) {
                    // addMemoryBuffer implementations are required to be
                    // transactional, but invoke remove on the failing
                    // transport as defensive cleanup for a partially
                    // constructed backend.
                    for (auto& desc : descs) {
                        auto cleanup =
                            transport_list_[type]->removeMemoryBuffer(desc);
                        if (!cleanup.ok()) {
                            LOG(WARNING) << cleanup.ToString();
                            if (desc.require_remote_export)
                                pending_mnnvl_unregister_[desc.addr] = desc;
                        }
                    }
                    descs = before;
                    if (first_error.ok()) first_error = s;
                    if (type == MNNVL && required_export) {
                        TentMetrics::instance().recordMnnvlEvent(
                            TentMetrics::MnnvlEvent::StrictFailure);
                        for (auto registered : registered_transports) {
                            for (auto desc : descs)
                                (void)transport_list_[registered]
                                    ->removeMemoryBuffer(desc);
                        }
                        return s;
                    }
                    if (type == HP_TCP && hp_tcp_required) return s;
                    if (type == FABRIC && fabric_required) {
                        rollbackRegisteredTransports();
                        return s;
                    }
                    LOG(WARNING) << s.ToString();
                    // Explicit transport registration is strict. UNSPEC keeps
                    // the long-standing best-effort behavior across several
                    // installed transports, but may not publish a buffer for
                    // which every backend failed.
                    if (options.type != UNSPEC) return s;
                    continue;
                }
                registered_transports.push_back(type);
            }
            if (registered_transports.empty() && !first_error.ok()) {
                return first_error;
            }
            if (fabric_required) {
                for (const auto& desc : descs) {
                    if (transport_list_[FABRIC]->tracksLocalBuffer(desc)) {
                        continue;
                    }
                    rollbackRegisteredTransports();
                    return Status::InternalError(
                        "Required Fabric transport did not register "
                        "memory" LOC_MARK);
                }
            }
            // desc.transports lists the transports that actually registered
            // the buffer (each transport appends itself on success).
            for (auto& desc : descs) {
                for (auto type : desc.transports) {
                    TentMetrics::instance().recordRegisteredBufferBytes(
                        type, static_cast<int64_t>(desc.length));
                }
                // A successful registration supersedes the bookkeeping left
                // behind by an earlier failure on the same range: unregister
                // prefers pending entries over the tracker, and a metadata
                // retry marker must not shadow this registration.
                pending_mnnvl_unregister_.erase(desc.addr);
                pending_mnnvl_metadata_.erase(desc.addr);
            }
            return Status::OK();
        },
        [&](BufferDesc& desc) {
            need_sync = true;
            // The tracker restores failed removals with their remaining
            // transport state; only unpublished buffers need a pending copy.
            return deregisterRemovedBuffer(desc);
        });
    // Synchronize local segment to metadata server so remote peers can see the
    // new buffers
    if (status.ok()) return metadata_->segmentManager().synchronizeLocal();
    if (need_sync) {
        auto sync_status = metadata_->segmentManager().synchronizeLocal();
        if (!sync_status.ok()) LOG(WARNING) << sync_status.ToString();
    }
    return status;
}

// WARNING: before exiting TE, make sure that all local memory are
// unregistered, otherwise the CUDA may halt!
Status TransferEngineImpl::unregisterLocalMemory(void* addr, size_t size) {
    // A range registered with require_remote_export keeps the staged contract:
    // drain the transports before removal and retry a failed publication
    // through the pending markers instead of losing the range. Only that path
    // holds the lock; an ordinary removal stays independent of it.
    const uint64_t requested_base = reinterpret_cast<uint64_t>(addr);
    std::unique_lock<std::recursive_mutex> lock(strict_memory_mutex_);
    if (requiresStagedCleanup(requested_base, size)) {
        if (pending_mnnvl_metadata_.count(requested_base)) {
            // The local removal already happened; only its publication is
            // retried here. Removing again would drop a second reference to a
            // shared registration. A distinct registration of the same base
            // clears this marker before it can be observed here. The removal
            // was already drained, so a live drain is not repeated.
            CHECK_STATUS(metadata_->segmentManager().synchronizeLocal());
            pending_mnnvl_metadata_.erase(requested_base);
            return Status::OK();
        }
        uint64_t base = requested_base;
        auto covers = [&](const BufferDesc& desc) {
            return desc.addr <= base && base - desc.addr < desc.length &&
                   (!size || size <= desc.length - (base - desc.addr));
        };
        auto pending = pending_mnnvl_unregister_.find(base);
        if (pending == pending_mnnvl_unregister_.end()) {
            pending = std::find_if(
                pending_mnnvl_unregister_.begin(),
                pending_mnnvl_unregister_.end(),
                [&](const auto& entry) { return covers(entry.second); });
        }
        // Resolve the registered extent before draining: the drain is scoped
        // to this range and a caller may name the range by its base alone.
        size_t drain_size = size;
        if (pending != pending_mnnvl_unregister_.end()) {
            base = pending->second.addr;
            drain_size = pending->second.length;
        } else {
            // MNNVL may expand a supplied subrange to the exported VMM base.
            auto snapshot = metadata_->segmentManager().getLocal();
            const auto& buffers =
                std::get<MemorySegmentDesc>(snapshot->detail).buffers;
            auto buffer = std::find_if(
                buffers.begin(), buffers.end(), [&](const auto& desc) {
                    return desc.addr == base && (!size || desc.length == size);
                });
            if (buffer == buffers.end())
                buffer = std::find_if(buffers.begin(), buffers.end(), covers);
            if (buffer != buffers.end()) {
                base = buffer->addr;
                drain_size = buffer->length;
            }
        }
        // Drain only this range. quiesce() is permanent for TCP/RDMA, so a
        // live segment unmount must not take every other segment with it. The
        // publication stays up until the removal is complete: withdrawing it
        // first would let a submission into the range slip through.
        std::optional<DrainBarrier> drain_barrier;
        if (drain_size) {
            drain_barrier.emplace(this, base, base + drain_size);
            CHECK_STATUS(drainPublishedRange(base, base + drain_size));
        }
        if (pending != pending_mnnvl_unregister_.end()) {
            // Failed registrations were never published to the tracker.
            CHECK_STATUS(deregisterRemovedBuffer(pending->second));
            pending_mnnvl_unregister_.erase(pending);
        } else {
            CHECK_STATUS(local_segment_tracker_->remove(
                base, drain_size ? drain_size : size, [&](BufferDesc& desc) {
                    // On failure the tracker restores this descriptor. Retry
                    // through it so success removes the restored entry too.
                    return deregisterRemovedBuffer(desc);
                }));
        }
        // Record the completed unregister before publishing. A metadata-only
        // retry must not drop a second reference to a shared registration.
        pending_mnnvl_metadata_.insert(requested_base);
        CHECK_STATUS(metadata_->segmentManager().synchronizeLocal());
        pending_mnnvl_metadata_.erase(requested_base);
        return Status::OK();
    }
    // Ordinary removal: no staged range, so release the lock before the
    // tracker removal and the metadata round-trip.
    lock.unlock();
    bool removed = false;
    auto status = local_segment_tracker_->remove(
        (uint64_t)addr, size, [&](BufferDesc& desc) -> Status {
            removed = true;
            return deregisterRemovedBuffer(desc);
        });
    if (!removed) return status;
    auto synced = metadata_->segmentManager().synchronizeLocal();
    return status.ok() ? synced : status;
}

Status TransferEngineImpl::unregisterLocalMemory(
    std::vector<void*> addr_list, std::vector<size_t> size_list) {
    if (!size_list.empty() && addr_list.size() != size_list.size()) {
        return Status::InvalidArgument(
            "Mismatched addresses and sizes in unregisterLocalMemory" LOC_MARK);
    }
    // Any exported range routes the whole batch through the per-range path so
    // its staged cleanup and retry markers stay consistent.
    bool staged = false;
    {
        std::lock_guard<std::recursive_mutex> lock(strict_memory_mutex_);
        for (size_t i = 0; i < addr_list.size() && !staged; ++i)
            staged =
                requiresStagedCleanup(reinterpret_cast<uint64_t>(addr_list[i]),
                                      size_list.empty() ? 0 : size_list[i]);
    }
    if (staged) {
        for (size_t i = 0; i < addr_list.size(); ++i)
            CHECK_STATUS(unregisterLocalMemory(
                addr_list[i], size_list.empty() ? 0 : size_list[i]));
        return Status::OK();
    }
    bool removed_any = false;
    Status first_error;
    for (size_t i = 0; i < addr_list.size(); ++i) {
        bool removed = false;
        auto status = local_segment_tracker_->remove(
            (uint64_t)addr_list[i], size_list.empty() ? 0 : size_list[i],
            [&](BufferDesc& desc) -> Status {
                removed = true;
                return deregisterRemovedBuffer(desc);
            });
        if (removed) removed_any = true;
        if (!status.ok()) {
            first_error = status;
            break;
        }
    }
    if (!removed_any) return first_error;
    auto synced = metadata_->segmentManager().synchronizeLocal();
    return first_error.ok() ? synced : first_error;
}

Status TransferEngineImpl::deregisterRemovedBuffer(BufferDesc& desc) {
    const BufferDesc original_desc = desc;
    Status first_error = Status::OK();
    const auto& registered_transports = original_desc.transports;
    for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
        auto& transport = transport_list_[type];
        if (!transport) continue;
        const auto transport_type = static_cast<TransportType>(type);
        const bool advertised =
            std::find(registered_transports.begin(),
                      registered_transports.end(),
                      transport_type) != registered_transports.end();
        BufferDesc transport_desc = desc;
        if (!advertised && !transport->tracksLocalBuffer(transport_desc))
            continue;
        auto status = transport->removeMemoryBuffer(transport_desc);
        if (!status.ok()) {
            if (first_error.ok()) first_error = status;
            continue;
        }
        desc = std::move(transport_desc);
        desc.transports.erase(
            std::remove(desc.transports.begin(), desc.transports.end(),
                        transport_type),
            desc.transports.end());
        if (advertised) {
            TentMetrics::instance().recordRegisteredBufferBytes(
                transport_type, -static_cast<int64_t>(original_desc.length));
        }
    }
    return first_error;
}

BatchID TransferEngineImpl::allocateBatch(size_t batch_size) {
    Batch* batch = Slab<Batch>::Get().allocate();
    if (!batch) return (BatchID)0;
    batch->max_size = batch_size;
    batch->task_list.reserve(batch_size);
    BatchID batch_id = (BatchID)batch;
    // Registry insert under the batch's own shard; no global lock.
    {
        BatchShard& shard = batchShard(batch_id);
        std::lock_guard<std::recursive_mutex> lk(shard.mtx);
        shard.active_batches.insert(batch);
        shard.alive_batches.insert(batch_id);
    }
    return batch_id;
}

bool TransferEngineImpl::supportsParallelBatchSubmit(SegmentID peer) const {
    if (!available_) return false;
    auto local = metadata_->segmentManager().getLocal();
    SegmentDescRef remote;
    if (peer == LOCAL_SEGMENT_ID)
        remote = local;
    else if (!metadata_->segmentManager().getRemoteCached(remote, peer).ok())
        return false;
    if (!local || !remote) return false;
    // Equal unknown ids must remain conservative, matching the native selector.
    const bool same_machine =
        peer == LOCAL_SEGMENT_ID || local->machine_id == remote->machine_id;
    bool found = false;
    for (size_t i = 0; i < transport_list_.size(); ++i) {
        const auto& transport = transport_list_[i];
        if (!transport || !TransportSelector::isPeerReachable(
                              static_cast<TransportType>(i), same_machine))
            continue;
        const auto caps = transport->capabilities();
        const bool candidate = remote->type == SegmentType::File
                                   ? caps.dram_to_file || caps.gpu_to_file
                                   : caps.dram_to_dram || caps.dram_to_gpu ||
                                         caps.gpu_to_dram || caps.gpu_to_gpu;
        if (!candidate) continue;
        // Cover possible direct submissions without planning requests. Native
        // failover can select another candidate. Internal staging submissions
        // remain on ProxyManager's own threads, as on the ordinary path.
        if (!transport->supportsParallelBatchSubmit()) return false;
        found = true;
    }
    return found;
}

Status TransferEngineImpl::freeBatch(BatchID batch_id) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    Batch* batch = (Batch*)(batch_id);
    // Fast path (queue off, no refs, tasks terminal): free under the batch
    // shard only. tebench / sglang take this path. Shard is released before
    // the deferred path takes progress_mutex_ (lock-order safety).
    bool already_requested = false;
    bool deferred = false;
    {
        std::lock_guard<std::recursive_mutex> shard_lk(
            progressLockFor(batch_id));
        if (!isBatchAlive(batch_id))
            return Status::InvalidArgument("Batch is not alive" LOC_MARK);
        if (!runtime_queue_config_.enabled && batch->runtime_refs == 0 &&
            !batch->free_requested) {
            // Only free inline when the final poll succeeds and reports a
            // terminal state. A poll error defers the batch instead of
            // failing freeBatch(): the lazy sweep retries, rate-limits and
            // eventually quarantines a permanently stuck batch.
            TransferStatus overall_status;
            // The caller's last poll usually found every task terminal
            // already; a terminal task stays terminal, so polling all of
            // them again would find the same. A poll also sends again a
            // notification that an earlier one could not deliver, so poll
            // while one is owed.
            const bool known_terminal =
                !batch->task_list.empty() &&
                batch->all_terminal_tasks == batch->task_list.size() &&
                std::all_of(
                    batch->submit_hooks.begin(), batch->submit_hooks.end(),
                    [](const Batch::SubmitHook& hook) { return hook.fired; });
            auto status = known_terminal
                              ? Status::OK()
                              : getTransferStatus(batch_id, overall_status);
            if (known_terminal) overall_status.s = COMPLETED;
            if (status.ok() && overall_status.s != PENDING) {
                for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
                    auto& transport = transport_list_[type];
                    auto& sub_batch = batch->sub_batch[type];
                    if (transport && sub_batch)
                        transport->freeSubBatch(sub_batch);
                }
                {
                    BatchShard& shard = batchShard(batch_id);
                    std::lock_guard<std::recursive_mutex> shard_reg_lk(
                        shard.mtx);
                    shard.active_batches.erase(batch);
                    shard.alive_batches.erase(batch_id);
                }
                Slab<Batch>::Get().deallocate(batch);
                return Status::OK();
            }
        }
        already_requested = batch->free_requested;
        batch->free_requested = true;
        deferred = true;
    }

    if (deferred) {
        std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
        // The shard lock was released before taking progress_mutex_ to keep
        // the lock order one-way. In the default queue-off mode,
        // progress_mutex_ does not protect the per-shard registry, so
        // reacquire that shard before reading alive_batches_. Queue mode
        // already makes progress_mutex_ the caller's lock and isBatchAlive()
        // takes the shard for this check.
        bool batch_alive = false;
        if (runtime_queue_config_.enabled) {
            batch_alive = isBatchAlive(batch_id);
        } else {
            std::lock_guard<std::recursive_mutex> shard_lk(
                batchShardMutex(batch_id));
            batch_alive = isBatchAlive(batch_id);
        }
        if (!batch_alive) {
            // We marked free_requested; another thread already reaped it.
            return Status::OK();
        }
        if (runtime_queue_config_.enabled && batch->queue_token != 0) {
            auto retire_status = retireQueueForBatch(batch);
            if (!retire_status.ok() && !retire_status.IsInvalidEntry()) {
                return retire_status;
            }
        }
        if (!already_requested) {
            // First free request: accepted unconditionally; the lazy sweep
            // result is dropped (retry/quarantine happens in background).
            batch_freelist_.push_back(batch);
            lazyFreeBatch();
            return Status::OK();
        }
        // Re-free of an already-requested batch: surface the sweep status —
        // callers polling a stuck batch observe the reclaim error until the
        // batch is quarantined or reclaimed.
        CHECK_STATUS(lazyFreeBatch());
        return Status::OK();
    }
    return Status::OK();
}

Status TransferEngineImpl::lazyFreeBatch() {
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    // freelist is insertion-ordered. A batch that cannot be reclaimed on this
    // pass (poll error, queue owners not yet terminal) must not stop the sweep:
    // returning early would strand every batch queued behind it, and a
    // permanent error would strand them for good. Skip it, keep going, and
    // report the first error once the pass is complete. Most callers drop the
    // returned status (the ProgressWorker sweeps on every step), so the skip is
    // also logged here, rate-limited, or a permanently stuck batch would be
    // re-polled forever without a trace.
    Status first_error = Status::OK();
    for (auto it = batch_freelist_.begin(); it != batch_freelist_.end();) {
        auto& batch = *it;
        if (batch->reclaim_abandoned) {
            it++;
            continue;
        }
        BatchID batch_id = (BatchID)batch;
        // Hold the shard through deallocate so a poller waiting on the
        // same shard cannot observe a dangling Batch*. runtime_refs is
        // read under the shard because retain/release mutate it there.
        {
            std::lock_guard<std::recursive_mutex> shard_lk(
                progressLockFor(batch_id));
            if (!isBatchAlive(batch_id)) {
                // Another thread already reaped this batch.
                it = batch_freelist_.erase(it);
                continue;
            }
            if (batch->runtime_refs > 0) {
                it++;
                continue;
            }
            TransferStatus overall_status;
            auto status = getTransferStatus(batch_id, overall_status);
            if (status.ok() && overall_status.s == PENDING) {
                batch->reclaim_failures = 0;
                it++;
                continue;
            }
            if (status.ok() && runtime_queue_config_.enabled &&
                batch->queue_token != 0) {
                status = retireQueueForBatch(batch);
            }
            if (!status.ok()) {
                if (++batch->reclaim_failures >= kMaxReclaimAttempts) {
                    batch->reclaim_abandoned = true;
                    TENT_RECORD_BATCH_QUARANTINED();
                    // The sweep stops touching this batch, so its queue
                    // owners would keep their dispatch-window slots for
                    // good. Give those back; the batch stays quarantined.
                    if (runtime_queue_config_.enabled &&
                        batch->queue_token != 0) {
                        if (auto detach =
                                detachQueuedOwnersOfBatch(batch, CANCELED);
                            !detach.ok()) {
                            LOG(WARNING)
                                << "lazyFreeBatch: quarantined batch " << batch
                                << ": could not release its queue "
                                   "owners: "
                                << detach.ToString();
                        } else if (auto retire = retireQueueForBatch(batch);
                                   !retire.ok()) {
                            LOG(WARNING)
                                << "lazyFreeBatch: quarantined batch " << batch
                                << ": could not retire its queue "
                                   "records: "
                                << retire.ToString();
                        }
                    }
                    LOG(ERROR) << "lazyFreeBatch: batch " << batch << " failed "
                               << batch->reclaim_failures
                               << " consecutive reclaim attempts; giving up "
                                  "until engine teardown reclaims it "
                                  "unconditionally. Last error: "
                               << status.ToString();
                } else {
                    LOG_EVERY_N(WARNING, 100)
                        << "lazyFreeBatch: batch " << batch
                        << " cannot be reclaimed yet, left in freelist: "
                        << status.ToString();
                }
                if (first_error.ok()) first_error = status;
                it++;
                continue;
            }
            for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
                auto& transport = transport_list_[type];
                auto& sub_batch = batch->sub_batch[type];
                if (transport && sub_batch) transport->freeSubBatch(sub_batch);
            }
            {
                BatchShard& shard = batchShard(batch_id);
                std::lock_guard<std::recursive_mutex> shard_reg_lk(shard.mtx);
                shard.active_batches.erase(batch);
                shard.alive_batches.erase(batch_id);
            }
            Slab<Batch>::Get().deallocate(batch);
        }
        it = batch_freelist_.erase(it);
    }
    return first_error;
}

Status TransferEngineImpl::retainBatch(BatchID batch_id, Batch*& batch) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    std::lock_guard<std::recursive_mutex> shard_lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id)) {
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    }
    batch = (Batch*)batch_id;
    if (batch->free_requested) {
        return Status::InvalidArgument("Batch is being freed" LOC_MARK);
    }
    ++batch->runtime_refs;
    return Status::OK();
}

Status TransferEngineImpl::releaseBatch(Batch* batch) {
    if (!batch) return Status::InvalidArgument("Invalid batch" LOC_MARK);
    // Refcount under the batch lock; deferred free runs on the global path
    // after that lock is released (lock-order safety).
    bool deferred_free = false;
    {
        std::lock_guard<std::recursive_mutex> shard_lk(
            progressLockFor((BatchID)batch));
        if (batch->runtime_refs == 0) {
            return Status::InternalError(
                "Batch runtime ref underflow" LOC_MARK);
        }
        --batch->runtime_refs;
        deferred_free = (batch->runtime_refs == 0 && batch->free_requested);
    }
    if (deferred_free) {
        CHECK_STATUS(lazyFreeBatch());
    }
    return Status::OK();
}

void TransferEngineImpl::adoptDeferredStageTeardown(
    DeferredStageTeardown&& deferred) {
    if (deferred.empty()) return;
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    for (auto batch_id : deferred.batches) {
        Batch* batch = (Batch*)batch_id;
        // Nothing will poll this batch to a terminal state any more, so its
        // queue owners would otherwise hold their dispatch-window slots and
        // queue bytes until process exit -- enough of them and nothing is
        // dispatched again. Settle them as CANCELED and retire the batch's
        // queue records; the batch itself is still parked below.
        if (runtime_queue_config_.enabled && batch->queue_token != 0) {
            // Retire only once every owner is terminal; retireBatch() would
            // refuse otherwise, and the detach failure is the message.
            if (auto status = detachQueuedOwnersOfBatch(batch, CANCELED);
                !status.ok()) {
                LOG(WARNING) << "Deferred staging batch " << batch
                             << ": could not release its queue owners: "
                             << status.ToString();
            } else if (auto retire = retireQueueForBatch(batch); !retire.ok()) {
                LOG(WARNING) << "Deferred staging batch " << batch
                             << ": could not retire its queue records: "
                             << retire.ToString();
            }
        }
        // Detach from the normal lifecycle: an undrained batch sits in its
        // shard's active_batches / alive_batches and possibly
        // batch_freelist_ (free_requested, still referenced), so the sweep
        // in deconstruct() would hand its SubBatch/Slice objects back to
        // the Slab while a transport worker can still write their status.
        BatchShard& shard = batchShard(batch_id);
        std::lock_guard<std::recursive_mutex> shard_lk(shard.mtx);
        shard.active_batches.erase(batch);
        shard.alive_batches.erase(batch_id);
        auto it =
            std::find(batch_freelist_.begin(), batch_freelist_.end(), batch);
        if (it != batch_freelist_.end()) batch_freelist_.erase(it);
        deferred_stage_teardown_.batches.push_back(batch_id);
    }
    deferred_stage_teardown_.stage_buffers.insert(
        deferred_stage_teardown_.stage_buffers.end(),
        std::make_move_iterator(deferred.stage_buffers.begin()),
        std::make_move_iterator(deferred.stage_buffers.end()));
}

class TransferEngineImpl::BatchRef {
   public:
    BatchRef(TransferEngineImpl& engine, Batch* batch)
        : engine_(engine), batch_(batch) {}

    ~BatchRef() {
        if (!batch_) return;
        auto status = engine_.releaseBatch(batch_);
        if (!status.ok()) {
            LOG(WARNING) << "failed to release batch ref: "
                         << status.ToString();
        }
    }

    BatchRef(const BatchRef&) = delete;
    BatchRef& operator=(const BatchRef&) = delete;

    Batch* get() const { return batch_; }

    Status release() {
        if (!batch_) return Status::OK();
        auto status = engine_.releaseBatch(batch_);
        batch_ = nullptr;
        return status;
    }

   private:
    TransferEngineImpl& engine_;
    Batch* batch_{nullptr};
};

static bool isGpuType(MemoryType t) {
    // Delegates to the single isGpuMemoryType() in platform.h so this staging
    // path and the selector's routing predicate share one device-type list and
    // cannot disagree. TPU HBM and Intel XPU VRAM behave like a GPU without NIC
    // access: their device<->host hop routes to the matching staging transport
    // (gpu_to_dram / dram_to_gpu) while gpu_to_gpu stays unsatisfiable, forcing
    // host-DRAM staging.
    return isGpuMemoryType(t);
}

static bool checkAvailability(const std::shared_ptr<Transport>& xport,
                              MemoryType local) {
    if (local == MTYPE_CPU) return xport && xport->capabilities().dram_to_file;
    if (isGpuType(local)) return xport && xport->capabilities().gpu_to_file;
    return false;
}

static bool checkAvailability(const std::shared_ptr<Transport>& xport,
                              MemoryType local, MemoryType remote) {
    if (local == MTYPE_CPU && remote == MTYPE_CPU)
        return xport && xport->capabilities().dram_to_dram;
    if (isGpuType(local) && isGpuType(remote))
        return xport && xport->capabilities().gpu_to_gpu;
    if (local == MTYPE_CPU && isGpuType(remote))
        return xport && xport->capabilities().dram_to_gpu;
    if (isGpuType(local) && remote == MTYPE_CPU)
        return xport && xport->capabilities().gpu_to_dram;
    return false;
}

// Presence-only check matching NVLinkTransport::resolveNvlinkBufferAttr();
// malformed non-empty handles are still rejected at relocation time.
static bool hasRemoteNvlinkExport(const BufferDesc& entry) {
    auto it = entry.transport_attrs.find(NVLINK);
    if (it != entry.transport_attrs.end() && !it->second.empty()) {
        return true;
    }
    return !entry.shm_path.empty() &&
           LocationParser(entry.location).type() == "cuda";
}

static MemoryType getTypeEnum(const std::string& type) {
    if (type == "cpu" || type == "*") return MTYPE_CPU;
    if (type == "cuda") return MTYPE_CUDA;
    if (type == "npu") return MTYPE_CUDA;
    if (isAmdGpuLocationType(type)) return MTYPE_ROCM;
    if (type == "tpu") return MTYPE_TPU;
    if (type == "xpu") return MTYPE_XPU;
    if (type == "mlu") return MTYPE_MLU;
    return MTYPE_UNKNOWN;
}

Status TransferEngineImpl::validateTransportHint(const Request& req,
                                                 size_t request_index) {
    if (req.transport_hint == UNSPEC) return Status::OK();
    if ((int)req.transport_hint < 0 ||
        (int)req.transport_hint >= kSupportedTransportTypes) {
        return Status::InvalidArgument(
            "transport_hint out of range for request[" +
            std::to_string(request_index) + "]" LOC_MARK);
    }
    if (!transport_list_[req.transport_hint]) {
        return Status::InvalidArgument(
            "transport_hint=" +
            std::string(transportTypeName(req.transport_hint)) +
            " is not enabled in config (request[" +
            std::to_string(request_index) + "])" LOC_MARK);
    }
    return Status::OK();
}

bool TransferEngineImpl::producerEventHonored(const Request& req,
                                              TransportType type,
                                              bool staging) const {
    if (!req.producer_event) return true;
    // Staging re-issues fresh chunk requests that do not carry the event.
    if (staging || type == UNSPEC || type < 0 ||
        type >= static_cast<TransportType>(kSupportedTransportTypes))
        return false;
    return transport_list_[type] &&
           transport_list_[type]->supportsProducerEvent();
}

SelectionResult TransferEngineImpl::getTransportType(const Request& request,
                                                     int transport_index) {
    bool device_direct = false;
    auto result =
        planTransport(request, transport_index, true, true, &device_direct);
    // The direct plan left device buffers unstaged, but the selector policy
    // admitted no transport able to address device memory (e.g. a policy that
    // permits only host transports). Fall back to the staged plan, where the
    // host stage buffers can be carried by any host-DRAM transport.
    if (result.transport == UNSPEC && device_direct)
        result = planTransport(request, transport_index, false, true, nullptr);
    return result;
}

SelectionResult TransferEngineImpl::planTransport(const Request& request,
                                                  int transport_index,
                                                  bool allow_device_direct,
                                                  bool allow_local_ipc,
                                                  bool* device_direct) {
    // Owning reference: keeps the snapshot alive while we read through it.
    SegmentDescRef desc;
    if (request.target_id == LOCAL_SEGMENT_ID) {
        desc = metadata_->segmentManager().getLocal();
    } else {
        auto status = metadata_->segmentManager().getRemoteCached(
            desc, request.target_id);
        if (!status.ok()) return SelectionResult{};
    }
    auto local_mtype = Platform::getLoader().getMemoryType(request.source);

    TransportType hint = request.transport_hint;
    bool strict_route = false;
    if (mnnvl_config_.require_fabric && desc->type == SegmentType::Memory) {
        auto* peer = desc->findBuffer(request.target_offset, request.length);
        strict_route =
            hint == MNNVL || local_mtype == MTYPE_CUDA ||
            (peer && LocationParser(peer->location).type() == "cuda") ||
            mnnvl_config_.egm_enabled;
        if (strict_route) {
            if (transport_index != 0 || (hint != UNSPEC && hint != MNNVL) ||
                !peer ||
                (request.opcode == Request::WRITE &&
                 peer->permission == kGlobalReadOnly) ||
                (request.target_id != LOCAL_SEGMENT_ID &&
                 (peer->permission == kLocalReadWrite ||
                  peer->mnnvl_handle.empty() ||
                  std::find(peer->transports.begin(), peer->transports.end(),
                            MNNVL) == peer->transports.end()))) {
                TentMetrics::instance().recordMnnvlEvent(
                    TentMetrics::MnnvlEvent::StrictFailure);
                return SelectionResult{};
            }
            hint = MNNVL;
        }
    }

    // Plan TPU/XPU/MLU staging before selecting a host-only network transport.
    // XPU/MLU can bypass staging through verified dma-buf RDMA, in which case
    // nothing is staged. A same-host peer's XPU or MLU buffer can also be
    // reached through an IPC mapping. The device transport is offered first,
    // unstaged, ahead of the staged network transports, which stay available
    // for failover and for policies whose explicit transports list does not
    // name the device transport. The peer buffer is mapped only once that
    // route is selected; if mapping fails, the request is planned again
    // without IPC. Other transport hints or a policy rejecting direct access
    // require staging; TPU always requires it. XPU
    // staging needs the local XpuTransport; without it, selection is left to
    // transport capabilities (e.g. TCP copies device memory itself). Keep the
    // original memory types for policy matching.
    std::vector<std::string> host_staging_params;
    std::vector<TransportType> staging_transports;
    bool local_mlu_staging = false;
#ifdef USE_MLU
    if (desc->type == SegmentType::Memory &&
        request.target_id == LOCAL_SEGMENT_ID && local_mtype == MTYPE_MLU &&
        transport_list_[MLU]) {
        auto* entry = desc->findBuffer(request.target_offset, request.length);
        if (!entry) return SelectionResult{};
        void* copy_src = request.source;
        void* copy_dst = reinterpret_cast<void*>(request.target_offset);
        if (request.opcode == Request::READ) std::swap(copy_src, copy_dst);
        if (getTypeEnum(LocationParser(entry->location).type()) == MTYPE_MLU &&
            !MluTransport::canCopyPeer(copy_src, copy_dst)) {
            findStagingPolicy(request, host_staging_params);
            // An inaccessible device pair must not fall back to unstaged MLU.
            if (host_staging_params.empty()) return SelectionResult{};
            local_mlu_staging = true;
            if (std::find(entry->transports.begin(), entry->transports.end(),
                          MLU) != entry->transports.end())
                staging_transports.push_back(MLU);
        }
    }
#endif
    bool xpu_ipc = false;
    bool mlu_ipc = false;
    bool direct = false;
    bool rdma_direct = true;
    const BufferDesc* ipc_entry = nullptr;
    if (desc->type == SegmentType::Memory &&
        request.target_id != LOCAL_SEGMENT_ID) {
        auto* entry = desc->findBuffer(request.target_offset, request.length);
        if (!entry) return SelectionResult{};
        auto remote_mtype = getTypeEnum(LocationParser(entry->location).type());
        const bool cuda_side =
            local_mtype == MTYPE_CUDA || remote_mtype == MTYPE_CUDA;
        const bool tpu_side =
            local_mtype == MTYPE_TPU || remote_mtype == MTYPE_TPU;
        const bool xpu_side =
            local_mtype == MTYPE_XPU || remote_mtype == MTYPE_XPU;
        const bool mlu_side =
            local_mtype == MTYPE_MLU || remote_mtype == MTYPE_MLU;
        if (!tpu_side && (cuda_side || xpu_side || mlu_side)) {
            rdma_direct = allow_device_direct &&
                          (hint == UNSPEC || hint == RDMA) &&
                          deviceDirectRdmaReady(request, entry, local_mtype,
                                                remote_mtype);
        }
        direct = !tpu_side &&
                 (((xpu_side || mlu_side) && rdma_direct) ||
                  (cuda_side && !xpu_side && !mlu_side && allow_device_direct));
        xpu_ipc = xpu_side && !mlu_side && !tpu_side && allow_local_ipc &&
                  (hint == UNSPEC || hint == XPU) &&
                  xpuIpcCandidate(request, desc.get(), entry);
        mlu_ipc = mlu_side && !xpu_side && !tpu_side && allow_local_ipc &&
                  (hint == UNSPEC || hint == MLU) &&
                  mluIpcCandidate(request, desc.get(), entry);
        if (xpu_ipc || mlu_ipc) ipc_entry = entry;
        if (device_direct) *device_direct = direct;
        if (tpu_side || (xpu_side && !direct && transport_list_[XPU]) ||
            (mlu_side && !direct)) {
            findStagingPolicy(request, host_staging_params,
                              allow_device_direct);
            if (host_staging_params.empty() && !xpu_ipc && !mlu_ipc)
                return SelectionResult{};
        } else if (cuda_side && !direct) {
            findStagingPolicy(request, host_staging_params,
                              allow_device_direct);
        }
        if (!host_staging_params.empty()) {
            // A staged side is replaced by a freshly registered host stage
            // buffer, so its own tags are irrelevant. An unstaged host buffer
            // on either side is used as-is and must already carry the
            // network transport. When the peer side is staged, check that the
            // peer actually runs the candidate network transport.
            const BufferDesc* local_entry = nullptr;
            if (host_staging_params[1].empty()) {
                auto local_desc = metadata_->segmentManager().getLocal();
                if (local_desc)
                    local_entry = local_desc->findBuffer(
                        (uint64_t)request.source, request.length);
            }
            const bool remote_staged = !host_staging_params[2].empty();
            const auto& remote_mem = desc->getMemory();
            auto has_transport = [](const BufferDesc* buffer,
                                    TransportType type) {
                return buffer && std::find(buffer->transports.begin(),
                                           buffer->transports.end(),
                                           type) != buffer->transports.end();
            };
            auto local_supports = [&](TransportType type) {
                return !local_entry || has_transport(local_entry, type);
            };
            auto peer_supports = [&](TransportType type) {
                if (!remote_staged) return has_transport(entry, type);
                if (has_transport(entry, type)) return true;
                if (type == RDMA) {
                    return std::any_of(
                        remote_mem.devices.begin(), remote_mem.devices.end(),
                        [](const DeviceDesc& dev) {
                            return dev.transport_attrs.find(UB) ==
                                   dev.transport_attrs.end();
                        });
                }
                return remote_mem.getTransportAttrs(type) != nullptr;
            };
            for (auto type : {RDMA, FABRIC, TCP, HP_TCP}) {
                if (transport_list_[type] && local_supports(type) &&
                    peer_supports(type)) {
                    staging_transports.push_back(type);
                }
            }
        }
    }
    const bool host_staging =
        !host_staging_params.empty() && !local_mlu_staging;
    // IPC copies the original device buffers; network fallbacks use host
    // stage buffers. Without a staging route, only IPC may see the device.
    const bool ipc_mixed = (xpu_ipc || mlu_ipc) && !direct;
    std::vector<TransportType> mixed_transports;
    if (ipc_mixed) {
        mixed_transports.push_back(xpu_ipc ? XPU : MLU);
        mixed_transports.insert(mixed_transports.end(),
                                staging_transports.begin(),
                                staging_transports.end());
    }
    // Map the peer buffer only now that IPC won the selection; if that is
    // not possible, plan again without the IPC route.
    auto finish = [&](SelectionResult result) {
        if (result.transport != XPU && result.transport != MLU) return result;
        if ((result.transport == XPU && !xpu_ipc) ||
            (result.transport == MLU && !mlu_ipc))
            return result;
        const bool ready = result.transport == XPU
                               ? xpuIpcReady(request, desc.get(), ipc_entry)
                               : mluIpcReady(request, desc.get(), ipc_entry);
        if (!ready)
            return planTransport(request, transport_index, allow_device_direct,
                                 false, device_direct);
        result.staging_params.clear();
        return result;
    };

    // Legacy mode: use original logic (before TransportSelector). Strict
    // routes must honor policy authorization even in legacy mode.
    if (!strict_route && transport_selector_ &&
        transport_selector_->isLegacyMode() &&
        !transport_selector_->isForceTcp() &&
        !transport_selector_->isForceFabric()) {
        SelectionResult result;
        std::vector<TransportType> raw;
        if (desc->type == SegmentType::File) {
            if (checkAvailability(transport_list_[GDS], local_mtype))
                raw.push_back(GDS);
            if (checkAvailability(transport_list_[IOURING], local_mtype))
                raw.push_back(IOURING);
        } else {
            auto entry =
                desc->findBuffer(request.target_offset, request.length);
            if (entry) {
                bool same_machine = (request.target_id == LOCAL_SEGMENT_ID);
                if (!same_machine) {
                    auto local_desc = metadata_->segmentManager().getLocal();
                    same_machine = local_desc && !desc->machine_id.empty() &&
                                   !local_desc->machine_id.empty() &&
                                   desc->machine_id == local_desc->machine_id;
                }
                auto remote_mtype =
                    getTypeEnum(LocationParser(entry->location).type());
                const auto& candidates = ipc_mixed ? mixed_transports
                                         : (host_staging || local_mlu_staging)
                                             ? staging_transports
                                             : entry->transports;
                for (auto type : candidates) {
                    if (local_mlu_staging) {
                        if (type == MLU) raw.push_back(type);
                        continue;
                    }
                    // XPU/MLU may access same-host peer buffers over IPC.
                    if (type == MLU && request.target_id != LOCAL_SEGMENT_ID &&
                        !mlu_ipc)
                        continue;
                    if (type == XPU && request.target_id != LOCAL_SEGMENT_ID &&
                        !xpu_ipc)
                        continue;
                    if (type == NVLINK &&
                        request.target_id != LOCAL_SEGMENT_ID &&
                        !hasRemoteNvlinkExport(*entry))
                        continue;
                    if (!TransportSelector::isPeerReachable(type, same_machine))
                        continue;
                    const bool staged = host_staging &&
                                        !(xpu_ipc && type == XPU) &&
                                        !(mlu_ipc && type == MLU);
                    if (type == RDMA && !staged && !rdma_direct &&
                        (isGpuType(local_mtype) || isGpuType(remote_mtype))) {
                        continue;
                    }
                    if (checkAvailability(transport_list_[type],
                                          staged ? MTYPE_CPU : local_mtype,
                                          staged ? MTYPE_CPU : remote_mtype)) {
                        raw.push_back(type);
                    }
                }
            }
        }

        auto candidates = TransportSelector::reorderWithHint(raw, hint);
        if (!candidates) {
            return result;  // UNSPEC: hint not authorized for this req
        }
        if (transport_index >= 0 &&
            (size_t)transport_index < candidates->size()) {
            result.transport = (*candidates)[transport_index];
            result.staging_params = std::move(host_staging_params);
        }
        return finish(std::move(result));
    }

    // Selector mode: build ctx, then defer everything to
    // TransportSelector::select().
    std::vector<TransportType> local_copy_transports;
    SelectionContext ctx;
    ctx.transfer_size = request.length;
    ctx.priority_level =
        request.priority;  // Use request priority for selection
    ctx.policy_name = request.policy_name;  // Optional: bind to specific policy
    ctx.intent_type = request.intent_type;  // Business intent policy filter
    ctx.local_segment = request.target_id == LOCAL_SEGMENT_ID;
    ctx.host_staging = host_staging;
    ctx.local_mlu_staging = local_mlu_staging;
    ctx.xpu_ipc = xpu_ipc;
    ctx.mlu_ipc = mlu_ipc;
    ctx.xpu_ipc_only = xpu_ipc && ipc_mixed && !host_staging;
    ctx.mlu_ipc_only = mlu_ipc && ipc_mixed && !host_staging;
    ctx.rdma_device_direct = rdma_direct;

    if (desc->type == SegmentType::File) {
        // File segment: use selector with empty buffer_transports
        ctx.segment_type = SegmentType::File;
        ctx.same_machine = true;  // File is always local
        ctx.local_memory_type = local_mtype;
        ctx.remote_memory_type = MTYPE_CPU;
        ctx.buffer_transports = nullptr;  // Empty - use policy priority
    } else {
        // Memory segment
        auto entry = desc->findBuffer(request.target_offset, request.length);
        if (!entry) return SelectionResult{};
        bool same_machine =
            (desc->machine_id ==
             metadata_->segmentManager().getLocal()->machine_id);
        auto remote_mtype = getTypeEnum(LocationParser(entry->location).type());

        ctx.segment_type = SegmentType::Memory;
        ctx.same_machine = same_machine;
        ctx.local_memory_type = local_mtype;
        ctx.remote_memory_type = remote_mtype;
        ctx.nvlink_peer_ready =
            ctx.local_segment || hasRemoteNvlinkExport(*entry);
        ctx.buffer_transports = ipc_mixed ? &mixed_transports
                                : (host_staging || local_mlu_staging)
                                    ? &staging_transports
                                    : &entry->transports;
        if (strict_route && ctx.local_segment &&
            std::find(entry->transports.begin(), entry->transports.end(),
                      MNNVL) == entry->transports.end()) {
            // Local-only registrations have no remote export tag, but MNNVL
            // can copy directly to their process-local addresses. Supply a
            // private fallback candidate without changing published metadata;
            // explicit policy lists still take precedence in the selector.
            local_copy_transports = entry->transports;
            local_copy_transports.push_back(MNNVL);
            ctx.buffer_transports = &local_copy_transports;
        }
    }

    auto result = transport_selector_->select(ctx, transport_list_,
                                              transport_index, hint);
    if (strict_route && result.transport != MNNVL) {
        TentMetrics::instance().recordMnnvlEvent(
            TentMetrics::MnnvlEvent::StrictFailure);
        return SelectionResult{};
    }
    if (result.transport != UNSPEC)
        result.staging_params = std::move(host_staging_params);
    return finish(std::move(result));
}

std::string printRequest(const Request& request) {
    std::stringstream ss;
    ss << "opcode " << request.opcode << " source " << request.source
       << " target_id " << request.target_id << " target_offset "
       << (void*)request.target_offset << " length " << request.length
       << " transport_hint " << transportTypeName(request.transport_hint);
    return ss.str();
}

struct BufferKey {
    uint64_t addr{0};
    uint64_t length{0};

    bool operator==(const BufferKey&) const = default;
};

struct RequestBoundaryInfo {
    std::optional<BufferKey> source_key;
    std::optional<BufferKey> target_key;
    uint64_t max_merge_bytes{std::numeric_limits<uint64_t>::max()};
};

struct MergeResult {
    std::vector<Request> request_list;
    // Original request index -> merged request index. Every input has one
    // entry.
    std::vector<size_t> task_lookup;
};

struct TransferEngineImpl::PreparedSubmit {
    struct Task {
        size_t merged_task_index{0};
        size_t task_id{0};
        size_t public_length{0};
    };

    struct Owner {
        size_t owner_task_id{0};
        bool has_owner_task_id{false};
        std::vector<size_t> derived_task_ids;
        Request request{};
        SelectionResult route{};
        std::shared_ptr<const std::vector<Request>> queued_request;
        bool unreachable{false};
        bool staging{false};
        std::vector<std::string> staging_params;
        std::shared_ptr<const StagedRoute> staged_route;
    };

    std::chrono::steady_clock::time_point submit_time{};
    LogicalTransferRuntimePolicy runtime_policy;
    bool require_post_submit_cancellation{false};
    bool identity_requests{false};
    std::vector<Task> tasks;
    std::vector<Owner> owners;

    using Group = std::vector<size_t>;
    struct DirectPlan {
        size_t owner_count{0};
        std::vector<Group> groups;
        std::vector<std::vector<Request>> requests;
    };
    using DirectPlans = std::array<DirectPlan, kSupportedTransportTypes>;
    std::unique_ptr<DirectPlans> direct;
    // Rebuild only reusable plans when a cached descriptor is replaced.
    // Keep the original ranges because new boundaries can change merging.
    struct Routes {
        bool refresh = false;
        std::vector<Request> requests;
        SegmentDescRef local;
        std::unordered_map<SegmentID, SegmentDescRef> remote;
    };
    std::unique_ptr<Routes> routes;

    std::vector<Group> groupRequests(size_t type,
                                     std::vector<size_t>& ids) const {
        // Each RDMA/UB post carries one device mask and QP pool.
        std::vector<Group> groups;
        if (ids.empty()) return groups;
        auto ownerFor = [&](size_t id) -> const Owner& {
            return owners[tasks[id - tasks.front().task_id].merged_task_index];
        };
        // A single owner never needs a policy map on the ordinary submit path.
        if (ids.size() > 1 && (type == RDMA || type == UB)) {
            std::map<std::pair<uint64_t, std::string>, size_t> by_policy;
            for (size_t id : ids) {
                const auto& route = ownerFor(id).route;
                auto [it, inserted] = by_policy.emplace(
                    std::make_pair(route.device_mask,
                                   route.qp_pool.value_or("")),
                    groups.size());
                if (inserted) groups.emplace_back();
                groups[it->second].push_back(id);
            }
        } else {
            groups.emplace_back(std::move(ids));
        }
        return groups;
    }
};

namespace {

bool tryAddUint64(uint64_t lhs, uint64_t rhs, uint64_t& out) {
    if (rhs > std::numeric_limits<uint64_t>::max() - lhs) return false;
    out = lhs + rhs;
    return true;
}

MergeResult makePassThroughMergeResult(const std::vector<Request>& requests) {
    MergeResult result;
    result.request_list.reserve(requests.size());
    result.task_lookup.resize(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        result.request_list.push_back(requests[i]);
        result.task_lookup[i] = i;
    }
    return result;
}

// With fewer than two fully registered requests, can_merge always fails.
bool hasMergeablePair(const std::vector<RequestBoundaryInfo>& boundaries) {
    bool found = false;
    for (const auto& b : boundaries) {
        if (!b.source_key || !b.target_key) continue;
        if (found) return true;
        found = true;
    }
    return false;
}

// Preserve findBuffer's first-match rule for overlapping registrations. Only
// reuse a hit when the segment is ordered and its buffers are disjoint.
class CachedBufferLookup {
   public:
    explicit CachedBufferLookup(SegmentDesc* desc) : desc_(desc) {
        if (desc->type != SegmentType::Memory) return;
        const auto& buffers = desc->getMemory().buffers;
        // Bound the scan even for a single request to a large segment.
        if (buffers.size() > 64) return;
        for (size_t i = 1; i < buffers.size(); ++i) {
            const auto& prev = buffers[i - 1];
            if (buffers[i].addr < prev.addr ||
                buffers[i].addr - prev.addr < prev.length)
                return;
        }
        disjoint_ = true;
    }

    BufferDesc* find(uint64_t addr, size_t length) {
        // A zero-length range may match both sides of a shared endpoint.
        if (last_ && length && addr >= last_->addr && length <= last_->length &&
            addr - last_->addr <= last_->length - length)
            return last_;
        auto* buffer = desc_->findBuffer(addr, length);
        if (disjoint_) last_ = buffer;
        return buffer;
    }

   private:
    SegmentDesc* desc_;
    BufferDesc* last_ = nullptr;
    bool disjoint_ = false;
};

// Small stack-local 4-way set-associative LRU cache (8 sets x 4 ways = 32
// slots, zero heap allocation) for direct (non-staged) route selection inside
// one submit, including all its segments.
//
// Design trade-offs for 8 sets x 4 ways (vs 32x1 direct-mapped or 1x32 scan):
// - Indexing mixes `target_id` with `target_key->addr` so requests targeting
//   multiple remote buffers under the same `target_id` (e.g., multi-device
//   standalone holders) spread across all 8 sets instead of colliding in one
//   4-way set, while single-buffer peers remain O(1) with 1 comparison on hit.
// - Even when no size-constrained policy is configured (key_by_length_ ==
//   false), kWays = 4 prevents thrashing when one target_id accesses multiple
//   separately registered local/remote buffers (distinct source_key/target_key)
//   or when non-consecutive target_ids collide in the same set in large
//   clusters; when size constraints are configured, 4-way LRU also keeps
//   alternating slice sizes resident per peer.
// - In large clusters with >32 distinct targets in one batch, slices belonging
//   to the same object are emitted consecutively for the same target_id and
//   still achieve (N - 1) / N intra-object hit rate.
//
// When no selector policy configures min_size/max_size, req.length is omitted
// from the key so variable-length slices share one slot per (target_id, buffer
// pair). Disabled for the remainder of the batch if any request triggers
// invalidateRemote().
struct DirectRouteCache {
    static constexpr size_t kSets = 8;
    static constexpr size_t kWays = 4;
    struct Entry {
        bool valid = false;
        uint64_t last_used = 0;
        SegmentID target_id = 0;
        std::optional<BufferKey> source_key;
        std::optional<BufferKey> target_key;
        MemoryType local_mtype = MTYPE_UNKNOWN;
        Request::OpCode opcode = Request::READ;
        TransportType transport_hint = UNSPEC;
        int priority = 0;
        std::optional<std::string> policy_name;
        IntentType intent_type = IntentType::INTENT_UNSPEC;
        size_t length = 0;
        SelectionResult route;
    };
    struct Set {
        Entry ways[kWays];
    };
    explicit DirectRouteCache(bool key_by_length = true)
        : key_by_length_(key_by_length) {}

    Set sets[kSets];
    uint64_t use_clock = 0;
    bool key_by_length_ = true;
    std::optional<BufferKey> last_source_key;
    MemoryType last_source_mtype = MTYPE_UNKNOWN;

    static size_t setFor(SegmentID target_id,
                         const std::optional<BufferKey>& target_key) {
        size_t h = static_cast<size_t>(target_id);
        if (target_key.has_value()) {
            // Hash the raw address bytes rather than std::hash<uint64_t> (which
            // is identity on libstdc++), so upper bits of MiB/GiB-aligned
            // remote buffers spread across sets.
            const uint64_t addr = target_key->addr;
            h ^= std::hash<std::string_view>{}(std::string_view(
                reinterpret_cast<const char*>(&addr), sizeof(addr)));
        }
        return h & (kSets - 1);
    }

    void clear() {
        for (auto& s : sets) {
            for (auto& e : s.ways) {
                e.valid = false;
                e.last_used = 0;
            }
        }
        use_clock = 0;
        last_source_key.reset();
        last_source_mtype = MTYPE_UNKNOWN;
    }

    bool tryGet(const Request& req, const RequestBoundaryInfo& boundary,
                MemoryType& out_local_mtype, SelectionResult& out_route) {
        if (!boundary.target_key.has_value()) return false;
        if (boundary.source_key.has_value() &&
            last_source_key == boundary.source_key) {
            out_local_mtype = last_source_mtype;
        } else {
            out_local_mtype = Platform::getLoader().getMemoryType(req.source);
        }
        if ((out_local_mtype == MTYPE_XPU &&
             !boundary.source_key.has_value()) ||
            out_local_mtype == MTYPE_MLU || out_local_mtype == MTYPE_TPU) {
            return false;
        }
        const size_t key_len = key_by_length_ ? req.length : 0;
        auto& set = sets[setFor(req.target_id, boundary.target_key)];
        for (size_t w = 0; w < kWays; ++w) {
            auto& e = set.ways[w];
            if (!e.valid || e.target_id != req.target_id ||
                e.length != key_len || e.source_key != boundary.source_key ||
                e.target_key != boundary.target_key ||
                e.local_mtype != out_local_mtype || e.opcode != req.opcode ||
                e.transport_hint != req.transport_hint ||
                e.priority != req.priority ||
                e.policy_name != req.policy_name ||
                e.intent_type != req.intent_type) {
                continue;
            }
            e.last_used = ++use_clock;
            out_route = e.route;
            return true;
        }
        return false;
    }

    // Whether tryGet() would find for `req` what it just found for `last`.
    // Sharing the registered source buffer implies the same memory type.
    bool sharesEntry(const Request& last,
                     const RequestBoundaryInfo& last_boundary,
                     const Request& req,
                     const RequestBoundaryInfo& boundary) const {
        return req.target_id == last.target_id &&
               boundary.source_key.has_value() &&
               boundary.source_key == last_boundary.source_key &&
               boundary.target_key == last_boundary.target_key &&
               req.opcode == last.opcode &&
               req.transport_hint == last.transport_hint &&
               req.priority == last.priority &&
               req.intent_type == last.intent_type &&
               (!key_by_length_ || req.length == last.length) &&
               req.policy_name == last.policy_name;
    }

    void store(const Request& req, const RequestBoundaryInfo& boundary,
               MemoryType mtype, const SelectionResult& resolved_route,
               bool is_staging,
               const std::vector<std::string>& staging_params) {
        if (!boundary.target_key.has_value() ||
            (mtype == MTYPE_XPU && !boundary.source_key.has_value()) ||
            mtype == MTYPE_MLU || mtype == MTYPE_TPU ||
            resolved_route.transport == UNSPEC ||
            resolved_route.transport == TPU ||
            resolved_route.transport == XPU ||
            resolved_route.transport == MLU ||
            !resolved_route.staging_params.empty() || is_staging ||
            !staging_params.empty()) {
            return;
        }
        if (boundary.source_key.has_value()) {
            last_source_key = boundary.source_key;
            last_source_mtype = mtype;
        }
        const size_t key_len = key_by_length_ ? req.length : 0;
        auto& set = sets[setFor(req.target_id, boundary.target_key)];
        size_t slot = 0;
        uint64_t oldest_use = std::numeric_limits<uint64_t>::max();
        for (size_t w = 0; w < kWays; ++w) {
            if (!set.ways[w].valid) {
                slot = w;
                break;
            }
            if (set.ways[w].last_used < oldest_use) {
                oldest_use = set.ways[w].last_used;
                slot = w;
            }
        }
        auto& e = set.ways[slot];
        e.valid = true;
        e.last_used = ++use_clock;
        e.target_id = req.target_id;
        e.source_key = boundary.source_key;
        e.target_key = boundary.target_key;
        e.local_mtype = mtype;
        e.opcode = req.opcode;
        e.transport_hint = req.transport_hint;
        e.priority = req.priority;
        e.policy_name = req.policy_name;
        e.intent_type = req.intent_type;
        e.length = key_len;
        e.route = resolved_route;
    }
};

uint64_t requestSourceAddr(const Request& request) {
    return static_cast<uint64_t>(reinterpret_cast<uintptr_t>(request.source));
}

// The order mergeRequests() sorts in: negative if `a` comes before `b`,
// positive if after, 0 if their keys are equal.
int compareMergeOrder(const Request& a, const Request& b) {
    if (a.opcode != b.opcode) return a.opcode < b.opcode ? -1 : 1;
    if (a.target_id != b.target_id) return a.target_id < b.target_id ? -1 : 1;
    if (a.transport_hint != b.transport_hint)
        return a.transport_hint < b.transport_hint ? -1 : 1;
    if (a.target_offset != b.target_offset)
        return a.target_offset < b.target_offset ? -1 : 1;
    const uint64_t a_source = requestSourceAddr(a);
    const uint64_t b_source = requestSourceAddr(b);
    if (a_source != b_source) return a_source < b_source ? -1 : 1;
    return 0;
}

// Whether the requests already come in that order, as a sequential layout
// does. Sorting them would then change nothing.
bool inMergeOrder(const Request* requests, size_t count) {
    for (size_t i = 1; i < count; ++i)
        if (compareMergeOrder(requests[i], requests[i - 1]) < 0) return false;
    return true;
}

// Whether `curr` joins the merged request `last`, whose first input had
// `last_boundary`.
bool canJoinMerged(const Request& last,
                   const RequestBoundaryInfo& last_boundary,
                   const Request& curr,
                   const RequestBoundaryInfo& curr_boundary) {
    if (last.opcode != curr.opcode || last.target_id != curr.target_id) {
        return false;
    }
    // Mixed transport_hint inside one batch must not be merged.
    if (last.transport_hint != curr.transport_hint) {
        return false;
    }
    // These fields affect transport selection. Merging
    // requests with different values would silently apply the first
    // request's policy to the whole combined transfer.
    if (last.priority != curr.priority ||
        last.policy_name != curr.policy_name ||
        last.intent_type != curr.intent_type) {
        return false;
    }
    if (last.deadline_ns != curr.deadline_ns) return false;
    // A merged request carries one producer dependency; mixing events
    // would drop the ordering of the other half.
    if (last.producer_event != curr.producer_event) return false;
    if (!last_boundary.source_key || !curr_boundary.source_key ||
        !last_boundary.target_key || !curr_boundary.target_key) {
        return false;
    }
    if (last_boundary.source_key != curr_boundary.source_key ||
        last_boundary.target_key != curr_boundary.target_key) {
        return false;
    }
    if (curr.length > std::numeric_limits<size_t>::max() - last.length) {
        return false;
    }
    // Requests to the same peer share the resolved transfer-size limit.
    if (last.length + curr.length > last_boundary.max_merge_bytes) {
        return false;
    }

    uint64_t last_source_end = 0;
    uint64_t last_target_end = 0;
    if (!tryAddUint64(requestSourceAddr(last), last.length, last_source_end) ||
        !tryAddUint64(last.target_offset, last.length, last_target_end)) {
        return false;
    }
    return last_source_end == requestSourceAddr(curr) &&
           last_target_end == curr.target_offset;
}

}  // namespace

MergeResult mergeRequests(const std::vector<Request>& requests,
                          const std::vector<RequestBoundaryInfo>& boundaries,
                          bool do_merge) {
    if (requests.empty()) return {};
    if (!do_merge || boundaries.size() != requests.size()) {
        return makePassThroughMergeResult(requests);
    }

    // Sort indices, not copies: a Request with its boundary is well over a
    // hundred bytes, and a large fragmented batch has tens of thousands of
    // them. Ties keep the input order, so the result is deterministic. A list
    // already in merge order needs no sort.
    std::vector<size_t> order(requests.size());
    for (size_t i = 0; i < order.size(); ++i) order[i] = i;
    if (!inMergeOrder(requests.data(), requests.size())) {
        std::sort(order.begin(), order.end(), [&](size_t lhs, size_t rhs) {
            const int by_key = compareMergeOrder(requests[lhs], requests[rhs]);
            return by_key != 0 ? by_key < 0 : lhs < rhs;
        });
    }

    MergeResult result;
    result.task_lookup.resize(requests.size());
    result.request_list.reserve(requests.size());
    // The input that opened the last merged request: its boundary is the one
    // every later input of the group matches.
    size_t group_head = 0;
    for (const size_t idx : order) {
        if (result.request_list.empty() ||
            !canJoinMerged(result.request_list.back(), boundaries[group_head],
                           requests[idx], boundaries[idx])) {
            result.request_list.push_back(requests[idx]);
            group_head = idx;
        } else {
            result.request_list.back().length += requests[idx].length;
        }
        result.task_lookup[idx] = result.request_list.size() - 1;
    }
    return result;
}

std::optional<BufferKey> toBufferKey(BufferDesc* buffer) {
    if (!buffer) return std::nullopt;
    return BufferKey{buffer->addr, buffer->length};
}

// The registered buffers and merge limit of `request_count` requests from
// `requests`.
std::vector<RequestBoundaryInfo> resolveRequestBoundaries(
    ControlService* metadata, const Request* requests, size_t request_count,
    const HpTcpTransportConfig& hp_tcp_config,
    const std::unordered_set<SegmentID>& unreachable) {
    // Group requests by target_id so withCachedSegment fires at most once per
    // peer.
    std::vector<RequestBoundaryInfo> boundaries(request_count);
    // Owning reference: keeps the snapshot alive while we read through it.
    auto local_desc = metadata->segmentManager().getLocal();

    if (local_desc) {
        const bool skip_empty_local = local_desc->type == SegmentType::Memory &&
                                      local_desc->getMemory().buffers.empty();
        if (!skip_empty_local) {
            CachedBufferLookup local_lookup(local_desc.get());
            for (size_t i = 0; i < request_count; ++i) {
                auto source_addr = static_cast<uint64_t>(
                    reinterpret_cast<uintptr_t>(requests[i].source));
                boundaries[i].source_key = toBufferKey(
                    local_lookup.find(source_addr, requests[i].length));
            }
        }
    }

    auto resolve_target_group = [&](SegmentID target_id, size_t count,
                                    auto&& for_each_index) {
        if (unreachable.count(target_id)) return;
        metadata->segmentManager().withCachedSegment(
            target_id, [&](SegmentDesc* target_desc) {
                auto hp_tcp_limit = hp_tcp_config.params.max_transfer_bytes;
                if (hp_tcp_config.enabled && count > 1 &&
                    target_desc->type == SegmentType::Memory) {
                    const auto* encoded =
                        target_desc->getMemory().getTransportAttrs(HP_TCP);
                    HighPerformanceTcpEndpointAttr endpoint;
                    if (encoded && DecodeHighPerformanceTcpEndpointAttr(
                                       *encoded, &endpoint)
                                       .ok()) {
                        hp_tcp_limit =
                            std::min(hp_tcp_limit, endpoint.max_transfer_bytes);
                    }
                }
                CachedBufferLookup target_lookup(target_desc);
                bool any_missing = false;
                for_each_index([&](size_t i) {
                    const auto& r = requests[i];
                    // UNSPEC may select HP TCP after merging. Respect both
                    // endpoints' limits without changing explicit other hints.
                    if (hp_tcp_config.enabled && (r.transport_hint == HP_TCP ||
                                                  r.transport_hint == UNSPEC)) {
                        boundaries[i].max_merge_bytes = hp_tcp_limit;
                    }
                    auto* buffer =
                        target_lookup.find(r.target_offset, r.length);
                    if (!buffer) {
                        any_missing = true;
                        boundaries[i].target_key = std::nullopt;
                    } else {
                        boundaries[i].target_key = toBufferKey(buffer);
                    }
                });
                // Invariant: when this lambda returns NeedsRefreshCache, all
                // writes it made in this pass are wiped before it returns.
                // Reason: withCachedSegment will invalidate the cache and try
                // ONE refetch; if that refetch fails (e.g. peer RPC down) the
                // retry pass never runs, and any tentative writes from this
                // (stale) pass would leak downstream into mergeRequests. By
                // clearing here we leave a clean nullopt state for the group,
                // and the retry pass (if it does run) repopulates from the
                // fresh desc so the wipe is harmless.
                if (any_missing) {
                    for_each_index([&](size_t i) {
                        boundaries[i].target_key = std::nullopt;
                    });
                    return Status::NeedsRefreshCache(
                        "Requested address is not in registered "
                        "buffer" LOC_MARK);
                }
                return Status::OK();
            });
    };

    bool single_target = request_count != 0;
    const SegmentID first_target = single_target ? requests[0].target_id : 0;
    for (size_t i = 1; i < request_count; ++i) {
        if (requests[i].target_id != first_target) {
            single_target = false;
            break;
        }
    }
    if (single_target) {
        resolve_target_group(first_target, request_count, [&](auto&& fn) {
            for (size_t i = 0; i < request_count; ++i) fn(i);
        });
    } else {
        std::unordered_map<SegmentID, std::vector<size_t>> by_target;
        SegmentID last_tid = 0;
        std::vector<size_t>* last_tid_vec = nullptr;
        for (size_t i = 0; i < request_count; ++i) {
            const SegmentID tid = requests[i].target_id;
            if (last_tid_vec != nullptr && tid == last_tid) {
                last_tid_vec->push_back(i);
            } else {
                auto& vec = by_target[tid];
                vec.push_back(i);
                last_tid = tid;
                last_tid_vec = &vec;
            }
        }
        for (auto& [target_id, idxs] : by_target) {
            resolve_target_group(target_id, idxs.size(), [&](auto&& fn) {
                for (size_t i : idxs) fn(i);
            });
        }
    }
    return boundaries;
}

std::vector<RequestBoundaryInfo> resolveRequestBoundaries(
    ControlService* metadata, const std::vector<Request>& requests,
    const HpTcpTransportConfig& hp_tcp_config,
    const std::unordered_set<SegmentID>& unreachable) {
    return resolveRequestBoundaries(metadata, requests.data(), requests.size(),
                                    hp_tcp_config, unreachable);
}

bool TransferEngineImpl::deviceDirectRdmaReady(const Request& request,
                                               const BufferDesc* remote_entry,
                                               MemoryType local_mtype,
                                               MemoryType remote_mtype) {
    if (!remote_entry || !transport_list_[RDMA]) return false;
    const auto& caps = transport_list_[RDMA]->capabilities();
    const bool local_gpu = isGpuType(local_mtype);
    const bool remote_gpu = isGpuType(remote_mtype);
    bool cap_ok;
    if (local_gpu && remote_gpu)
        cap_ok = caps.gpu_to_gpu;
    else if (local_gpu)
        cap_ok = caps.gpu_to_dram;
    else if (remote_gpu)
        cap_ok = caps.dram_to_gpu;
    else
        cap_ok = caps.dram_to_dram;
    if (!cap_ok) return false;

    auto carries_rdma = [](const BufferDesc* buffer) {
        return buffer &&
               std::find(buffer->transports.begin(), buffer->transports.end(),
                         RDMA) != buffer->transports.end();
    };
    if (!carries_rdma(remote_entry)) return false;
    auto local_desc = metadata_->segmentManager().getLocal();
    if (!local_desc) return false;
    return carries_rdma(
        local_desc->findBuffer((uint64_t)request.source, request.length));
}

bool TransferEngineImpl::xpuIpcCandidate(const Request& request,
                                         const SegmentDesc* desc,
                                         const BufferDesc* remote_entry) {
#ifdef USE_XPU
    if (!desc || !remote_entry) return false;
    auto* xpu = dynamic_cast<XpuTransport*>(transport_list_[XPU].get());
    return xpu && xpu->mayMapRemoteBuffer(request.target_id, *desc,
                                          *remote_entry, request.source);
#else
    (void)request;
    (void)desc;
    (void)remote_entry;
    return false;
#endif
}

bool TransferEngineImpl::xpuIpcReady(const Request& request,
                                     const SegmentDesc* desc,
                                     const BufferDesc* remote_entry) {
#ifdef USE_XPU
    if (!desc || !remote_entry) return false;
    auto* xpu = dynamic_cast<XpuTransport*>(transport_list_[XPU].get());
    return xpu && xpu->prepareRemoteBuffer(request.target_id, *desc,
                                           *remote_entry, request.source);
#else
    (void)request;
    (void)desc;
    (void)remote_entry;
    return false;
#endif
}

bool TransferEngineImpl::mluIpcCandidate(const Request& request,
                                         const SegmentDesc* desc,
                                         const BufferDesc* remote_entry) {
#ifdef USE_MLU
    if (!desc || !remote_entry) return false;
    auto* mlu = dynamic_cast<MluTransport*>(transport_list_[MLU].get());
    return mlu &&
           mlu->mayMapRemoteBuffer(request.target_id, *desc, *remote_entry);
#else
    (void)request;
    (void)desc;
    (void)remote_entry;
    return false;
#endif
}

bool TransferEngineImpl::mluIpcReady(const Request& request,
                                     const SegmentDesc* desc,
                                     const BufferDesc* remote_entry) {
#ifdef USE_MLU
    if (!desc || !remote_entry) return false;
    auto* mlu = dynamic_cast<MluTransport*>(transport_list_[MLU].get());
    return mlu &&
           mlu->prepareRemoteBuffer(request.target_id, *desc, *remote_entry,
                                    request.source, request.opcode);
#else
    (void)request;
    (void)desc;
    (void)remote_entry;
    return false;
#endif
}

void TransferEngineImpl::findStagingPolicy(const Request& request,
                                           std::vector<std::string>& policy,
                                           bool allow_device_direct) {
    policy.clear();
    if (request.target_id == LOCAL_SEGMENT_ID) {
#ifdef USE_MLU
        // planTransport has established that this local MLU pair needs staging.
        auto locations = Platform::getLoader().getLocation(request.source, 1);
        if (locations.empty()) return;
        auto stage = topology_->findNearMem(locations[0].location);
        // PRE/CROSS (WRITE) or CROSS/POST (READ) performs two local
        // MLU copies. No remote stage or RPC is needed, and both legs
        // reuse one chunk pool even when the devices share a NUMA node.
        if (!stage.empty()) policy = {"", stage, ""};
#endif
        return;
    }

    SegmentDesc* desc = nullptr;
    BufferDesc* entry = nullptr;
    // Owning reference: `entry` is used after the lambda returns.
    SegmentDescRef pin;
    auto status = metadata_->segmentManager().withCachedSegment(
        request.target_id, pin, [&](SegmentDesc* segment) {
            desc = segment;
            entry = desc->findBuffer(request.target_offset, request.length);
            if (!entry)
                return Status::NeedsRefreshCache(
                    "Requested address is not in registered buffer" LOC_MARK);
            return Status::OK();
        });

    if (!status.ok()) return;
    policy.clear();
    auto locations = Platform::getLoader().getLocation(request.source, 1);
    if (locations.empty()) return;
    auto local = locations[0].location;
    auto remote = entry->location;
    auto local_mtype = getTypeEnum(LocationParser(local).type());
    auto remote_mtype = getTypeEnum(LocationParser(remote).type());
    auto server_addr = desc->rpc_server_addr;
    policy.clear();
    // case 1: rdma without gpu direct
    if (transport_list_[RDMA] && transport_list_[NVLINK] &&
        !(allow_device_direct &&
          deviceDirectRdmaReady(request, entry, local_mtype, remote_mtype))) {
        if (local_mtype == MTYPE_CUDA && remote_mtype == MTYPE_CUDA) {
            policy.push_back(server_addr);
            policy.push_back(topology_->findNearMem(local));
            policy.push_back(desc->getMemory().topology.findNearMem(remote));
        } else if (local_mtype == MTYPE_CUDA && remote_mtype == MTYPE_CPU) {
            policy.push_back(server_addr);
            policy.push_back(topology_->findNearMem(local));
            policy.push_back("");  // no remote stage
        } else if (local_mtype == MTYPE_CPU && remote_mtype == MTYPE_CUDA) {
            policy.push_back(server_addr);
            policy.push_back("");  // no local stage
            policy.push_back(desc->getMemory().topology.findNearMem(remote));
        }
    }
    // case 2: pure mnnvl
    if (transport_list_[MNNVL] && transport_list_[NVLINK]) {
        auto& xport = transport_list_[MNNVL];
        auto& caps = xport->capabilities();
        // A remote host buffer is directly addressable only when the peer
        // exported it over MNNVL (EGM); plain host memory still needs the
        // staging path even if this side advertises dram_to_dram.
        const bool remote_mnnvl =
            std::find(entry->transports.begin(), entry->transports.end(),
                      MNNVL) != entry->transports.end();
        if (local_mtype == MTYPE_CPU && remote_mtype == MTYPE_CPU &&
            !(caps.dram_to_dram && remote_mnnvl)) {
            policy.push_back(server_addr);
            policy.push_back(topology_->findNearMem(local, Topology::MEM_CUDA));
            policy.push_back("");  // remote stage
        } else if (local_mtype == MTYPE_CUDA && remote_mtype == MTYPE_CPU &&
                   !(caps.gpu_to_dram && remote_mnnvl)) {
            policy.push_back(server_addr);
            policy.push_back("");  // no local stage
            policy.push_back(desc->getMemory().topology.findNearMem(
                remote, Topology::MEM_CUDA));
        }
    }
    // TPU, XPU and MLU stage device memory through host DRAM. The local device
    // needs its copy transport; a host-only caller can delegate a peer's TPU
    // or MLU copy to that peer. Each device side needs a resolvable host
    // stage. Fail closed when topology or the local copy transport is
    // unavailable.
    // planTransport bypasses this policy for a verified dma-buf RDMA
    // route; otherwise, when XpuTransport is present, every device side,
    // including a mixed-vendor peer, must stage rather than exposing device
    // memory to a host-only transport.
    const bool wants_host_staging =
        (local_mtype == MTYPE_TPU || remote_mtype == MTYPE_TPU) ||
        (transport_list_[XPU] &&
         (local_mtype == MTYPE_XPU || remote_mtype == MTYPE_XPU)) ||
        (local_mtype == MTYPE_MLU || remote_mtype == MTYPE_MLU);
    const bool has_local_copy_transport =
        (local_mtype != MTYPE_TPU || transport_list_[TPU]) &&
        (local_mtype != MTYPE_XPU || transport_list_[XPU]) &&
        (local_mtype != MTYPE_MLU || transport_list_[MLU]);
    if (wants_host_staging && has_local_copy_transport &&
        (transport_list_[RDMA] || transport_list_[FABRIC] ||
         transport_list_[TCP] || transport_list_[HP_TCP])) {
        std::string local_stage, remote_stage;
        if (isGpuType(local_mtype)) {
            local_stage = topology_->findNearMem(local);
            if (local_stage.empty()) {
                LOG(WARNING) << "No host DRAM stage location for local "
                             << local << "; refusing to route device memory";
                policy.clear();
                return;
            }
        }
        if (isGpuType(remote_mtype)) {
            remote_stage = desc->getMemory().topology.findNearMem(remote);
            if (remote_stage.empty()) {
                LOG(WARNING) << "No host DRAM stage location for remote "
                             << remote << "; refusing to route device memory";
                policy.clear();
                return;
            }
        }
        policy.clear();
        policy.push_back(server_addr);
        policy.push_back(local_stage);
        policy.push_back(remote_stage);
    }
}

SelectionResult TransferEngineImpl::resolveTransport(const Request& req,
                                                     int transport_index,
                                                     bool invalidate_on_fail,
                                                     bool* invalidated) {
    auto result = getTransportType(req, transport_index);
    if (result.transport == UNSPEC && invalidate_on_fail) {
        if (invalidated) *invalidated = true;
        metadata_->segmentManager().invalidateRemote(req.target_id);
        result = getTransportType(req, transport_index);
    }
    return result;
}

SelectionResult TransferEngineImpl::resolveRoute(const Request& req,
                                                 const StagedRoute* staged,
                                                 int transport_index,
                                                 bool* invalidated) {
    if (!staged)
        return resolveTransport(req, transport_index, true, invalidated);
    // Reuse the planned route: re-planning on a ProxyManager thread, with its
    // own segment cache, could pick another one.
    if (transport_index == 0) return staged->route;
    if (transport_index < 0) return SelectionResult{};
    // Walk only the staged-only candidates anchored at staged->route.transport
    // so a transient XPU/MLU IPC fallback cannot shift indices and retry the
    // failed transport. If the failed transport has left peer metadata,
    // advance onto the remaining staged candidates from index 0.
    auto plan_staged = [&](int idx) {
        return planTransport(staged->request, idx,
                             /*allow_device_direct=*/false,
                             /*allow_local_ipc=*/false, nullptr);
    };
    auto find_base = [&]() -> int {
        for (int idx = 0; idx < static_cast<int>(kSupportedTransportTypes);
             ++idx) {
            auto candidate = plan_staged(idx);
            if (candidate.transport == UNSPEC) break;
            if (candidate.transport == staged->route.transport) return idx;
        }
        return -1;
    };
    auto pick = [&](int base_idx) {
        const int candidate_idx =
            base_idx >= 0 ? base_idx + transport_index : transport_index - 1;
        return plan_staged(candidate_idx);
    };
    bool refreshed = false;
    int base_idx = find_base();
    if (base_idx < 0 && staged->request.target_id != LOCAL_SEGMENT_ID) {
        if (invalidated) *invalidated = true;
        metadata_->segmentManager().invalidateRemote(staged->request.target_id);
        refreshed = true;
        base_idx = find_base();
    }
    auto route = pick(base_idx);
    if (route.transport == UNSPEC && !refreshed &&
        staged->request.target_id != LOCAL_SEGMENT_ID) {
        if (invalidated) *invalidated = true;
        metadata_->segmentManager().invalidateRemote(staged->request.target_id);
        route = pick(find_base());
    }
    // A candidate without staging cannot carry a host-to-host hop.
    if (route.staging_params.empty()) return SelectionResult{};
    route.staging_params.clear();
    return route;
}

std::shared_ptr<const StagedRoute> TransferEngineImpl::hopRoute(
    const SelectionResult& route, const Request& request) {
    // Staging that findStagingPolicy adds after selection, rather than
    // staging planned with the route, leaves each hop to route by itself.
    if (route.staging_params.empty()) return nullptr;
    auto hop = route;
    hop.staging_params.clear();
    return std::make_shared<const StagedRoute>(
        StagedRoute{request, std::move(hop)});
}

void TransferEngineImpl::startPreparedSubmit(
    PreparedSubmit& prepared, bool require_post_submit_cancellation) {
    prepared = PreparedSubmit{};
    prepared.require_post_submit_cancellation =
        require_post_submit_cancellation;
    auto runtime_config = std::atomic_load_explicit(&runtime_config_snapshot_,
                                                    std::memory_order_acquire);
    prepared.runtime_policy.config_generation = runtime_config->generation;
    prepared.runtime_policy.max_failover_attempts =
        runtime_config->max_failover_attempts;
    prepared.runtime_policy.enable_auto_failover_on_poll =
        runtime_config->enable_auto_failover_on_poll;
    if (require_post_submit_cancellation) {
        prepared.runtime_policy.max_failover_attempts = 0;
        prepared.runtime_policy.enable_auto_failover_on_poll = false;
    }
    prepared.submit_time = metricsNow();
}

// Keep the boundary keys and their cache together for the whole submit.
// Clearing the segment's owners must not re-enable a cache invalidated by
// an earlier segment.
struct TransferEngineImpl::SubmitRoutes {
    explicit SubmitRoutes(const TransportSelector* selector)
        : cache(selector && selector->hasSizeConstraint()) {}

    std::vector<RequestBoundaryInfo> boundaries;
    DirectRouteCache cache;
    bool disabled{false};
};

namespace {
// Whether `b` starts, on the source and on the target, exactly where `a` ends,
// with the same opcode, target and hint: the only pairs mergeRequests() joins.
bool continuesRequest(const Request& a, const Request& b) {
    if (a.opcode != b.opcode || a.target_id != b.target_id ||
        a.transport_hint != b.transport_hint)
        return false;
    uint64_t source_end = 0;
    uint64_t target_end = 0;
    return tryAddUint64(requestSourceAddr(a), a.length, source_end) &&
           tryAddUint64(a.target_offset, a.length, target_end) &&
           source_end == requestSourceAddr(b) && target_end == b.target_offset;
}
}  // namespace

// Whether mergeRequests() could join any two of these requests. Without such
// a pair it returns every request on its own, only sorted, so a caller can
// skip the sort and the merged copy. One pass over a hash of the target
// starts; a target start shared by two requests is left to the full merge.
bool anyMergeablePair(const std::vector<Request>& requests) {
    const size_t n = requests.size();
    if (n < 2) return false;
    // A hash of the target starts. A slot keeps the request index + 1 in its
    // low bits and more bits of the key's hash above them, so walking a
    // chain reads a request only when those bits match: the slots fit in
    // cache, the requests often do not.
    constexpr unsigned kIndexBits = 24;
    constexpr uint64_t kIndexMask = (uint64_t{1} << kIndexBits) - 1;
    if (n >= kIndexMask) {
        // Left to the full merge, after the cheap look at neighbours.
        for (size_t i = 0; i + 1 < n; ++i) {
            if (continuesRequest(requests[i], requests[i + 1]) ||
                continuesRequest(requests[i + 1], requests[i]))
                return true;
        }
        return true;
    }
    size_t capacity = 16;
    while (capacity < 2 * n) capacity <<= 1;
    const size_t mask = capacity - 1;
    // Kept per thread up to a bound, so a large submit does not fault in new
    // tables each time.
    constexpr size_t kKeptSlots = size_t{1} << 22;
    thread_local std::vector<uint64_t> kept_slots, kept_ends;
    std::vector<uint64_t> own_slots, own_ends;
    const bool keep = capacity <= kKeptSlots;
    std::vector<uint64_t>& slots = keep ? kept_slots : own_slots;
    std::vector<uint64_t>& ends = keep ? kept_ends : own_ends;
    slots.assign(capacity, 0);
    ends.resize(n);
    auto hash_of = [](SegmentID target_id, uint64_t offset) {
        uint64_t h = offset * 0x9E3779B97F4A7C15ull ^
                     static_cast<uint64_t>(target_id) * 0xC2B2AE3D27D4EB4Full;
        return h ^ (h >> 29);
    };
    // Finds the request starting at (target_id, offset), or returns null.
    auto find = [&](SegmentID target_id, uint64_t offset,
                    uint64_t h) -> const Request* {
        const uint64_t tag = h >> kIndexBits;
        for (size_t slot = h & mask; const uint64_t entry = slots[slot];
             slot = (slot + 1) & mask) {
            if ((entry >> kIndexBits) != tag) continue;
            const Request& other = requests[(entry & kIndexMask) - 1];
            if (other.target_id == target_id && other.target_offset == offset)
                return &other;
        }
        return nullptr;
    };
    // One pass over the requests: neighbours, and the starts into the
    // table; each request's end hash is kept for the second pass, which
    // then reads only these and the table. A request whose end overflows
    // can continue into nothing and is skipped there.
    std::vector<size_t> no_end;
    for (size_t i = 0; i < n; ++i) {
        const Request& request = requests[i];
        // Most mergeable lists have a mergeable pair next to each other.
        if (i > 0 && (continuesRequest(requests[i - 1], request) ||
                      continuesRequest(request, requests[i - 1])))
            return true;
        const uint64_t h = hash_of(request.target_id, request.target_offset);
        if (find(request.target_id, request.target_offset, h)) return true;
        size_t slot = h & mask;
        while (slots[slot]) slot = (slot + 1) & mask;
        slots[slot] = ((h >> kIndexBits) << kIndexBits) | (i + 1);
        uint64_t target_end = 0;
        if (tryAddUint64(request.target_offset, request.length, target_end)) {
            ends[i] = hash_of(request.target_id, target_end);
        } else {
            ends[i] = 0;
            no_end.push_back(i);
        }
    }
    size_t next_no_end = 0;
    for (size_t i = 0; i < n; ++i) {
        if (next_no_end < no_end.size() && no_end[next_no_end] == i) {
            ++next_no_end;
            continue;
        }
        const Request& request = requests[i];
        const uint64_t h = ends[i];
        const uint64_t tag = h >> kIndexBits;
        for (size_t slot = h & mask; const uint64_t entry = slots[slot];
             slot = (slot + 1) & mask) {
            if ((entry >> kIndexBits) != tag) continue;
            const Request& other = requests[(entry & kIndexMask) - 1];
            const uint64_t target_end = request.target_offset + request.length;
            if (other.target_id == request.target_id &&
                other.target_offset == target_end) {
                if (continuesRequest(request, other)) return true;
                break;
            }
        }
    }
    return false;
}

bool TransferEngineImpl::mergeForSubmit(
    const std::vector<Request>& request_list,
    const std::unordered_set<SegmentID>& unreachable, MergeResult& merged,
    SubmitRoutes& routes) {
    auto& merge_boundaries = routes.boundaries;
    merge_boundaries =
        merge_requests_
            ? resolveRequestBoundaries(metadata_.get(), request_list,
                                       hp_tcp_transport_config_, unreachable)
            : std::vector<RequestBoundaryInfo>{};
    // Queue admission observes the sorted owner order even without merges.
    const bool pass_through =
        !merge_requests_ || merge_boundaries.size() != request_list.size() ||
        (!runtime_queue_config_.enabled && !hasMergeablePair(merge_boundaries));
    if (pass_through) return true;
    // The direct route cache still needs the registered buffer keys.
    // Skip only the sort and merge, never the queue's owner ordering.
    if (!runtime_queue_config_.enabled && !anyMergeablePair(request_list))
        return true;
    merged = mergeRequests(request_list, merge_boundaries, true);

    // Limit only oversized merges that would use standard TCP. In
    // particular, an UNSPEC request selected for RDMA/HP TCP keeps its own
    // transport's limits. Ordinary-size submissions need no extra route lookup
    // or allocation here, and a too-large single request remains independent.
    // This bounds initial TCP selection only. A later route change/failover
    // to TCP can still reject an oversized owner; it is not split on retry.
    if (merged.request_list.size() < request_list.size()) {
        std::vector<bool> tcp_limited;
        for (size_t i = 0; i < merged.request_list.size(); ++i) {
            const auto& request = merged.request_list[i];
            if (request.length <= tcpMaxTransferBytes(request.opcode)) continue;
            if (request.transport_hint == TCP ||
                (request.transport_hint == UNSPEC &&
                 !unreachable.count(request.target_id) &&
                 getTransportType(request, 0).transport == TCP)) {
                if (tcp_limited.empty())
                    tcp_limited.resize(merged.request_list.size(), false);
                tcp_limited[i] = true;
            }
        }
        if (!tcp_limited.empty()) {
            for (size_t public_id = 0; public_id < merged.task_lookup.size();
                 ++public_id) {
                const size_t owner_id = merged.task_lookup[public_id];
                if (tcp_limited[owner_id]) {
                    auto& limit = merge_boundaries[public_id].max_merge_bytes;
                    limit = std::min<uint64_t>(
                        limit,
                        tcpMaxTransferBytes(request_list[public_id].opcode));
                }
            }
            merged = mergeRequests(request_list, merge_boundaries, true);
        }
    }
    return false;
}

Status TransferEngineImpl::addPreparedOwner(
    PreparedSubmit& prepared, const Request& request,
    const std::unordered_set<SegmentID>& unreachable, SubmitRoutes& routes,
    size_t public_idx, const std::shared_ptr<const StagedRoute>& staged_route) {
    PreparedSubmit::Owner owner;
    owner.request = request;
    owner.unreachable = unreachable.count(request.target_id) != 0;
    owner.staged_route = staged_route;
    // A staged hop routes with its staged request, not through the cache.
    const auto* boundary = !staged_route && !routes.disabled &&
                                   public_idx < routes.boundaries.size()
                               ? &routes.boundaries[public_idx]
                               : nullptr;
    bool route_cache_hit = false;
    MemoryType cached_local_mtype = MTYPE_UNKNOWN;
    if (!owner.unreachable && boundary != nullptr) {
        route_cache_hit = routes.cache.tryGet(request, *boundary,
                                              cached_local_mtype, owner.route);
    }
    if (!owner.unreachable && !route_cache_hit) {
        bool invalidated = false;
        owner.route =
            resolveRoute(request, staged_route.get(), 0, &invalidated);
        if (invalidated) {
            // Remote segment metadata was refreshed; disable the batch
            // route cache because pre-computed merge_boundaries may refer
            // to the stale snapshot.
            routes.cache.clear();
            routes.disabled = true;
        }
    }
    if (prepared.require_post_submit_cancellation) {
        const auto type = owner.route.transport;
        if (type == UNSPEC || type < 0 ||
            type >= static_cast<TransportType>(kSupportedTransportTypes) ||
            !transport_list_[type] ||
            !transport_list_[type]->supportsCancellation()) {
            return Status::NotImplemented(
                "scatter transfer requires a cancellable "
                "transport" LOC_MARK);
        }
    }
    owner.staging_params = owner.route.staging_params;
    if (!staged_route && !route_cache_hit &&
        request.target_id != LOCAL_SEGMENT_ID && owner.staging_params.empty() &&
        (owner.route.transport == TCP || owner.route.transport == HP_TCP)) {
        findStagingPolicy(request, owner.staging_params);
    }
    owner.staging = !owner.staging_params.empty() && staging_proxy_;
    if (!owner.unreachable && !route_cache_hit && !routes.disabled &&
        boundary != nullptr) {
        routes.cache.store(request, *boundary, cached_local_mtype, owner.route,
                           owner.staging, owner.staging_params);
    }
    if (prepared.require_post_submit_cancellation && owner.staging) {
        return Status::NotImplemented(
            "scatter transfer does not support staged TENT "
            "routes" LOC_MARK);
    }
    if (owner.route.transport != UNSPEC &&
        !producerEventHonored(request, owner.route.transport, owner.staging)) {
        return Status::InvalidArgument(
            "producer_event is not supported by the selected "
            "transport route" LOC_MARK);
    }
    prepared.owners.push_back(std::move(owner));
    return Status::OK();
}

Status TransferEngineImpl::prepareSubmit(
    Batch* batch, const std::vector<Request>& request_list,
    PreparedSubmit& prepared, const std::unordered_set<SegmentID>& unreachable,
    bool require_post_submit_cancellation,
    std::shared_ptr<const StagedRoute> staged_route) {
    if (!batch) return Status::InvalidArgument("Invalid batch" LOC_MARK);
    for (size_t i = 0; i < request_list.size(); ++i) {
        auto st = validateTransportHint(request_list[i], i);
        if (!st.ok()) return st;
    }

    startPreparedSubmit(prepared, require_post_submit_cancellation);
    const size_t start_task_id = batch->task_list.size();
    MergeResult merged;
    SubmitRoutes routes(transport_selector_.get());
    const bool pass_through =
        mergeForSubmit(request_list, unreachable, merged, routes);
    prepared.identity_requests = pass_through;

    const auto& requests = pass_through ? request_list : merged.request_list;
    std::vector<size_t> owner_sample_public_idx;
    if (!pass_through) {
        owner_sample_public_idx.assign(requests.size(), request_list.size());
        for (size_t public_idx = 0; public_idx < merged.task_lookup.size();
             ++public_idx) {
            const size_t owner_idx = merged.task_lookup[public_idx];
            if (owner_idx < owner_sample_public_idx.size() &&
                owner_sample_public_idx[owner_idx] == request_list.size()) {
                owner_sample_public_idx[owner_idx] = public_idx;
            }
        }
    }
    prepared.owners.reserve(requests.size());
    for (size_t owner_idx = 0; owner_idx < requests.size(); ++owner_idx) {
        const size_t public_idx =
            pass_through ? owner_idx : owner_sample_public_idx[owner_idx];
        CHECK_STATUS(addPreparedOwner(prepared, requests[owner_idx],
                                      unreachable, routes, public_idx,
                                      staged_route));
    }

    const size_t public_count = request_list.size();
    prepared.tasks.reserve(public_count);
    for (size_t public_task_index = 0; public_task_index < public_count;
         ++public_task_index) {
        const size_t merged_task_index =
            pass_through ? public_task_index
                         : merged.task_lookup[public_task_index];
        const size_t task_id = start_task_id + public_task_index;
        auto& owner = prepared.owners[merged_task_index];
        if (!owner.has_owner_task_id) {
            owner.owner_task_id = task_id;
            owner.has_owner_task_id = true;
        } else {
            owner.derived_task_ids.push_back(task_id);
        }
        prepared.tasks.push_back({merged_task_index, task_id,
                                  request_list[public_task_index].length});
    }
    return Status::OK();
}

uint64_t TransferEngineImpl::nextBatchToken() { return next_batch_token_++; }

void TransferEngineImpl::attachProgressNotifier(
    Batch* batch, Transport::SubBatchRef sub_batch) {
    if (!batch || !sub_batch) return;
    sub_batch->progress_batch_id = (BatchID)batch;
    sub_batch->notify_progress =
        [this, poll = sub_batch->needsProgressPolling()](BatchID batch_id) {
            notifyBatchMaybeReady(batch_id, poll);
        };
}

Status TransferEngineImpl::commitPreparedSubmit(
    Batch* batch, const PreparedSubmit& prepared, QueueOwnerKind owner_kind,
    const std::vector<Request>* original_requests) {
    if (!batch) return Status::InvalidArgument("Invalid batch" LOC_MARK);
    if (batch->task_list.size() > batch->max_size ||
        prepared.tasks.size() > batch->max_size - batch->task_list.size()) {
        return Status::TooManyRequests(
            "batch public task capacity exceeded" LOC_MARK);
    }

    std::vector<size_t> physical_task_id_list[kSupportedTransportTypes];
    const size_t start_task_id = batch->task_list.size();
    batch->task_list.resize(start_task_id + prepared.tasks.size());

    // prepareSubmit assigns ownership to the first public task in input order.
    for (const auto& task_plan : prepared.tasks) {
        size_t task_id = task_plan.task_id;
        size_t merged_task_id = task_plan.merged_task_index;
        auto& task = batch->task_list[task_id];
        const auto& owner = prepared.owners[merged_task_id];
        auto& merged_request = owner.request;
        if (task_id != owner.owner_task_id) {
            task = batch->task_list[owner.owner_task_id];
            task.derived = true;
            task.public_length = task_plan.public_length;
            task.physical_owner_task_id = owner.owner_task_id;
            continue;
        }

        task.failover_count = 0;
        task.xport_priority = 0;
        task.runtime_policy = prepared.runtime_policy;
        task.status = PENDING;
        task.request = merged_request;
        task.staged_route = owner.staged_route;
        task.public_length = task_plan.public_length;
        task.staging = false;
        task.staged_retried = false;
        task.start_time =
            prepared.submit_time;  // Record start time for latency tracking
        task.dispatch_time = prepared.submit_time;  // No queue wait on direct
        task.type = owner.route.transport;
        task.device_mask = owner.route.device_mask;
        if (owner.route.qp_pool) task.qp_pool = *owner.route.qp_pool;
        task.physical_owner_task_id = task_id;
        if (task.type == UNSPEC) {
            LOG(WARNING) << "Unable to find registered buffer for request: "
                         << printRequest(merged_request);
            continue;
        }

        if (owner.staging) {
            task.staging = true;
            // Staging is an orchestration step, not a concrete transport
            // attempt. ProxyManager chunks the transfer and issues the real
            // Transport::submitTransferTasks() calls, which are counted where
            // they recurse through the non-staging path below. Only stamp the
            // logical request's first post time for stage decomposition here.
            auto status = staging_proxy_->submit(
                &task, (BatchID)batch, owner.staging_params,
                hopRoute(owner.route, task.request));
            if (!status.ok()) {
                task.staging = false;
                task.type = UNSPEC;
            } else {
                task.post_time = metricsNow();
            }
            continue;
        }

        if (!batch->sub_batch[task.type]) {
            auto& transport = transport_list_[task.type];
            auto status = transport->allocateSubBatch(
                batch->sub_batch[task.type], batch->max_size);
            if (!status.ok()) {
                LOG(WARNING) << "Failed to allocate SubBatch " << task.type
                             << ":" << status.ToString();
                // No transport task was published, so this owner is already
                // terminal. Keep the selected type for failure attribution;
                // the completion pass below closes its logical accounting
                // after the start token has been established.
                task.status = FAILED;
                task.failure_stage = 0;
                task.suppress_failover.store(true, std::memory_order_release);
                continue;
            }
            attachProgressNotifier(batch, batch->sub_batch[task.type]);
        }

        task.sub_task_id = -1;
        task.derived = false;
        physical_task_id_list[task.type].push_back(task_id);
    }

    auto forEachPublicTask = [&](size_t physical_task_id, auto&& fn) {
        fn(physical_task_id);
        const size_t rel_idx = physical_task_id - start_task_id;
        const auto& owner =
            prepared.owners[prepared.tasks[rel_idx].merged_task_index];
        for (const auto derived_id : owner.derived_task_ids) {
            fn(derived_id);
        }
    };

    // Staging-internal submissions are physical implementation details of an
    // already-counted user request. Count only user-visible owner tasks as
    // logical requests, after their TaskInfo state is fully published and
    // before any transport attempt can complete.
    for (const auto& owner : prepared.owners) {
        auto& task = batch->task_list[owner.owner_task_id];
        if (owner_kind == QueueOwnerKind::User) {
            startLogicalRequestObservability(task);
        }
        // A synchronous pre-attempt failure has no transport completion to
        // poll. Settle it now, after logical start pairing is available.
        if (task.status != PENDING)
            recordTaskCompletionMetrics(task, PENDING, task.status);
    }

    for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
        if (physical_task_id_list[type].empty()) continue;
        auto& transport = transport_list_[type];
        auto& sub_batch = batch->sub_batch[type];

        std::vector<PreparedSubmit::Group> scratch;
        const auto* cached =
            prepared.direct ? &(*prepared.direct)[type] : nullptr;
        // Allocation failure can omit individual owners. Rebuild just that
        // transport's groups from the owners that actually obtained a slot.
        if (!cached ||
            cached->owner_count != physical_task_id_list[type].size()) {
            scratch = prepared.groupRequests(type, physical_task_id_list[type]);
            cached = nullptr;
        }
        const auto& submit_groups = cached ? cached->groups : scratch;
        for (size_t i = 0; i < submit_groups.size(); ++i) {
            const auto& group = submit_groups[i];

            // A synchronous failure is allowed to return without appending
            // anything to the SubBatch. Resolve IDs from the actual current
            // size for each group so a failed earlier group cannot leave a gap
            // in the IDs assigned to a later successful group. Propagate the
            // physical ID to every merged public alias before submission so
            // synchronous failure handling still sees a consistent mapping.
            int next_sub_task_id = static_cast<int>(sub_batch->size());
            for (const auto physical_task_id : group) {
                forEachPublicTask(physical_task_id, [&](size_t public_task_id) {
                    batch->task_list[public_task_id].sub_task_id =
                        next_sub_task_id;
                });
                ++next_sub_task_id;
            }

            if (type == RDMA || type == UB) {
                const auto& first_task = batch->task_list[group.front()];
                sub_batch->device_mask = first_task.device_mask;
                if (type == RDMA) sub_batch->qp_pool = first_task.qp_pool;
            }

            const bool reuse_original_requests =
                original_requests != nullptr && prepared.identity_requests &&
                submit_groups.size() == 1 &&
                group.size() == original_requests->size();
            std::vector<Request> requests;
            const std::vector<Request>* submit_requests = original_requests;
            if (cached) {
                submit_requests = &cached->requests[i];
            } else if (!reuse_original_requests) {
                requests.reserve(group.size());
                for (const auto task_id : group)
                    requests.push_back(batch->task_list[task_id].request);
                submit_requests = &requests;
            }

            auto attempt_start = metricsNow();
            for (const auto task_id : group) {
                startTransportAttempt(batch->task_list[task_id],
                                      static_cast<TransportType>(type),
                                      attempt_start);
            }
            auto status =
                transport->submitTransferTasks(sub_batch, *submit_requests);
            if (!status.ok()) {
                auto attempt_end = metricsNow();
                // failure_stage must be marked in this first segment, before
                // any recovery/failover attempt on the failure: a task that
                // recovers and later fails at poll must still attribute its
                // root cause to submit.
                for (const auto physical_task_id : group) {
                    forEachPublicTask(
                        physical_task_id, [&](size_t public_task_id) {
                            auto& task = batch->task_list[public_task_id];
                            if (task.failure_stage < 0) task.failure_stage = 0;
                            finishTransportAttempt(task, FAILED, attempt_end);
                        });
                }
                // Recover by failing over to the remaining candidate
                // transports instead of terminal-failing the tasks. Only
                // physical (owner) tasks carry a submission: resubmitting a
                // public alias would re-post the merged transfer (see
                // docs/source/design/tent/failover.md, hazard 1).
                for (const auto physical_task_id : group) {
                    attemptSubmitStageFailover(batch, physical_task_id);
                }
                // Public aliases mirror their owner's recovered (or
                // terminally failed) route so per-task status queries observe
                // the same transport and sub-batch slot as the owner.
                for (const auto physical_task_id : group) {
                    const auto& owner_task = batch->task_list[physical_task_id];
                    forEachPublicTask(
                        physical_task_id, [&](size_t public_task_id) {
                            if (public_task_id == physical_task_id) return;
                            auto& task = batch->task_list[public_task_id];
                            task.type = owner_task.type;
                            task.sub_task_id = owner_task.sub_task_id;
                            task.status = owner_task.status;
                            task.failover_count = owner_task.failover_count;
                            task.xport_priority = owner_task.xport_priority;
                        });
                }
            }
        }
    }

    return Status::OK();
}

// commitPreparedSubmit() for a list in which nothing merges, without the
// owners and task plans in between: such a list needs none of the ownership
// they record. Nearly all neighbours take the same route, so a request is
// only compared with the one before it, and the transport reads the requests
// from the caller's list.
//
// The general path keeps everything unusual: unreachable, staged and
// unroutable requests, routes that must not be cached, a failed sub-batch
// allocation, and lists that switch policy so often that few requests would
// go into one transport call. All of that is known before anything is
// published.
bool TransferEngineImpl::submitUnmergedSegment(
    Batch* batch, const std::vector<Request>& request_list, size_t begin,
    size_t end, size_t first_boundary,
    const std::unordered_set<SegmentID>& unreachable, QueueOwnerKind owner_kind,
    PreparedSubmit& segment, SubmitRoutes& routes) {
    if (!unreachable.empty() || begin >= end ||
        routes.boundaries.size() < first_boundary + (end - begin))
        return false;

    // Neighbours that share the policy of a transport call.
    struct Group {
        size_t begin;
        TransportType type;
        uint64_t device_mask;
        std::string qp_pool;
    };
    constexpr size_t kMaxGroups = 8;
    std::vector<Group> groups;
    const RequestBoundaryInfo* boundaries =
        routes.boundaries.data() + first_boundary;
    // The previous request, if the route cache holds its route.
    const Request* last = nullptr;
    for (size_t i = begin; i < end; ++i) {
        const Request& request = request_list[i];
        const RequestBoundaryInfo& boundary = boundaries[i - begin];
        if (last && routes.cache.sharesEntry(*last, boundaries[i - begin - 1],
                                             request, boundary)) {
            last = &request;
            continue;
        }
        if (routes.disabled) return false;
        SelectionResult route;
        MemoryType local_mtype = MTYPE_UNKNOWN;
        if (routes.cache.tryGet(request, boundary, local_mtype, route)) {
            last = &request;
        } else {
            last = nullptr;
            segment.owners.clear();
            if (!addPreparedOwner(segment, request, unreachable, routes,
                                  first_boundary + (i - begin))
                     .ok())
                return false;
            const auto& owner = segment.owners.back();
            if (owner.staging || !owner.staging_params.empty()) return false;
            route = owner.route;
        }
        if (route.transport == UNSPEC) return false;
        const std::string qp_pool = route.qp_pool.value_or("");
        if (!groups.empty() && groups.back().type == route.transport &&
            groups.back().device_mask == route.device_mask &&
            groups.back().qp_pool == qp_pool)
            continue;
        if (groups.size() == kMaxGroups) return false;
        groups.push_back({i, route.transport, route.device_mask, qp_pool});
    }
    for (const auto& group : groups) {
        auto& sub_batch = batch->sub_batch[group.type];
        if (sub_batch) continue;
        if (!transport_list_[group.type]
                 ->allocateSubBatch(sub_batch, batch->max_size)
                 .ok())
            return false;
        attachProgressNotifier(batch, sub_batch);
    }

    size_t task_id = batch->task_list.size();
    batch->task_list.resize(task_id + (end - begin));
    for (size_t g = 0; g < groups.size(); ++g) {
        const auto& group = groups[g];
        const size_t group_end =
            g + 1 < groups.size() ? groups[g + 1].begin : end;
        const size_t first_task_id = task_id;
        auto& sub_batch = batch->sub_batch[group.type];
        if (group.type == RDMA || group.type == UB) {
            sub_batch->device_mask = group.device_mask;
            if (group.type == RDMA) sub_batch->qp_pool = group.qp_pool;
        }
        // Resolved only now, as a failed group appends nothing.
        int sub_task_id = static_cast<int>(sub_batch->size());
        const auto attempt_start = std::chrono::steady_clock::now();
        for (size_t i = group.begin; i < group_end; ++i, ++task_id) {
            auto& task = batch->task_list[task_id];
            task.type = group.type;
            task.sub_task_id = sub_task_id++;
            task.physical_owner_task_id = task_id;
            task.runtime_policy = segment.runtime_policy;
            task.device_mask = group.device_mask;
            if (!group.qp_pool.empty()) task.qp_pool = group.qp_pool;
            task.request = request_list[i];
            task.public_length = request_list[i].length;
            // No queue wait on direct dispatch.
            task.start_time = segment.submit_time;
            task.dispatch_time = segment.submit_time;
            if (owner_kind == QueueOwnerKind::User)
                startLogicalRequestObservability(task);
            startTransportAttempt(task, group.type, attempt_start);
        }

        if (transport_list_[group.type]
                ->submitTransferRange(
                    sub_batch,
                    std::span(request_list)
                        .subspan(group.begin, group_end - group.begin))
                .ok())
            continue;
        // As in commitPreparedSubmit(): attribute the failure to the submit
        // before any recovery, then fail over task by task.
        const auto attempt_end = std::chrono::steady_clock::now();
        for (size_t id = first_task_id; id < task_id; ++id) {
            auto& task = batch->task_list[id];
            if (task.failure_stage < 0) task.failure_stage = 0;
            finishTransportAttempt(task, FAILED, attempt_end);
        }
        for (size_t id = first_task_id; id < task_id; ++id)
            attemptSubmitStageFailover(batch, id);
    }
    return true;
}

// A submit prepares its whole request list and books every task before its
// first request reaches a transport, so for a large list the NIC idles until
// all of that is done. A segmented submit validates and merges the whole list
// as before, then resolves routes, books tasks and posts one segment at a
// time, so the workers post a segment while the next is booked.
//
// A segment ends only where no merged request continues past it: it holds
// every public task of each merged request it touches, so requests merge
// exactly as in a single submit. A list whose merged requests span it whole
// is submitted in one segment.
//
// A submit that fails must still publish nothing. Up front, the segmented
// path makes the checks a single submit could fail on later: transport hints
// and batch capacity. It is used only where nothing after those can fail:
// with no post-submit cancellation (which needs cancellable, unstaged routes)
// and no producer_event (which needs a route that honors it). The runtime
// queue admits each prepared submit as a whole and is left as is.
bool TransferEngineImpl::shouldSubmitInSegments(
    const std::vector<Request>& request_list, QueueOwnerKind owner_kind,
    bool require_post_submit_cancellation) const {
    if (submit_segment_size_ == 0 ||
        request_list.size() <= submit_segment_size_)
        return false;
    if (require_post_submit_cancellation || runtime_queue_config_.enabled ||
        owner_kind != QueueOwnerKind::User)
        return false;
    return std::none_of(
        request_list.begin(), request_list.end(),
        [](const Request& request) { return request.producer_event; });
}

Status TransferEngineImpl::submitInSegments(
    Batch* batch, const std::vector<Request>& request_list,
    const std::unordered_set<SegmentID>& unreachable,
    QueueOwnerKind owner_kind) {
    if (!batch) return Status::InvalidArgument("Invalid batch" LOC_MARK);
    for (size_t i = 0; i < request_list.size(); ++i)
        CHECK_STATUS(validateTransportHint(request_list[i], i));
    if (batch->task_list.size() > batch->max_size ||
        request_list.size() > batch->max_size - batch->task_list.size()) {
        return Status::TooManyRequests(
            "batch public task capacity exceeded" LOC_MARK);
    }

    PreparedSubmit segment;
    startPreparedSubmit(segment, false);
    const size_t start_task_id = batch->task_list.size();
    if (merge_requests_ &&
        inMergeOrder(request_list.data(), request_list.size()))
        return submitMergeOrderedInSegments(batch, request_list, unreachable,
                                            owner_kind, segment, start_task_id);
    MergeResult merged;
    SubmitRoutes routes(transport_selector_.get());
    if (mergeForSubmit(request_list, unreachable, merged, routes)) {
        // Nothing merges: each request owns itself, in order, and a segment
        // is just the next submit_segment_size_ of them. The requests are
        // read where they are, with no merged copy and no owner lookup.
        const size_t count = request_list.size();
        for (size_t begin = 0; begin < count; begin += submit_segment_size_) {
            const size_t end = std::min(count, begin + submit_segment_size_);
            if (submitUnmergedSegment(batch, request_list, begin, end, begin,
                                      unreachable, owner_kind, segment, routes))
                continue;
            segment.owners.clear();
            segment.tasks.clear();
            for (size_t i = begin; i < end; ++i) {
                const size_t task_id = start_task_id + i;
                // Cannot fail: no producer_event and no cancellation.
                CHECK_STATUS(addPreparedOwner(segment, request_list[i],
                                              unreachable, routes, i));
                segment.owners.back().owner_task_id = task_id;
                segment.owners.back().has_owner_task_id = true;
                segment.tasks.push_back(
                    {i - begin, task_id, request_list[i].length});
            }
            CHECK_STATUS(commitPreparedSubmit(batch, segment, owner_kind));
        }
        return Status::OK();
    }

    // First and last public task of each merged request, and its index in
    // the owners of the segment being built.
    constexpr size_t kNone = std::numeric_limits<size_t>::max();
    std::vector<size_t> first(merged.request_list.size(), kNone);
    std::vector<size_t> last(merged.request_list.size());
    std::vector<size_t> owner_index(merged.request_list.size());
    for (size_t i = 0; i < merged.task_lookup.size(); ++i) {
        const size_t merged_index = merged.task_lookup[i];
        if (first[merged_index] == kNone) first[merged_index] = i;
        last[merged_index] = i;
    }

    size_t begin = 0;
    size_t reach = 0;
    for (size_t end = 0; end < merged.task_lookup.size(); ++end) {
        reach = std::max(reach, last[merged.task_lookup[end]]);
        const bool full = end + 1 - begin >= submit_segment_size_;
        if (reach != end || (!full && end + 1 < merged.task_lookup.size()))
            continue;

        segment.owners.clear();
        segment.tasks.clear();
        for (size_t i = begin; i <= end; ++i) {
            const size_t merged_index = merged.task_lookup[i];
            const size_t task_id = start_task_id + i;
            if (first[merged_index] == i) {
                owner_index[merged_index] = segment.owners.size();
                // Cannot fail: no producer_event and no cancellation.
                CHECK_STATUS(addPreparedOwner(segment,
                                              merged.request_list[merged_index],
                                              unreachable, routes, i));
                segment.owners.back().owner_task_id = task_id;
                segment.owners.back().has_owner_task_id = true;
            } else {
                segment.owners[owner_index[merged_index]]
                    .derived_task_ids.push_back(task_id);
            }
            segment.tasks.push_back(
                {owner_index[merged_index], task_id, request_list[i].length});
        }
        CHECK_STATUS(commitPreparedSubmit(batch, segment, owner_kind));
        begin = end + 1;
    }
    return Status::OK();
}

// submitInSegments() for a list already in merge order, as a sequential
// layout is. Merged requests are then runs of neighbours, so the list is
// merged a segment at a time, and each segment goes to the transport before
// the next is looked at: the transport starts on the first segment while the
// rest is still being merged. A merged request takes at most a segment's
// worth of inputs, so a list that merges whole still reaches the transport
// in segments. Shorter runs merge exactly as in a single submit.
Status TransferEngineImpl::submitMergeOrderedInSegments(
    Batch* batch, const std::vector<Request>& request_list,
    const std::unordered_set<SegmentID>& unreachable, QueueOwnerKind owner_kind,
    PreparedSubmit& segment, size_t start_task_id) {
    const size_t count = request_list.size();
    const size_t limit = submit_segment_size_;
    // Boundaries of the requests from window_begin on, a segment's worth at
    // a time.
    std::vector<RequestBoundaryInfo> window;
    size_t window_begin = 0;
    SubmitRoutes routes(transport_selector_.get());
    MergeResult merged;
    // The boundary of the open merged request's first input, and how many
    // inputs it has taken.
    RequestBoundaryInfo head;
    size_t run = 0;
    constexpr size_t kNone = std::numeric_limits<size_t>::max();
    std::vector<size_t> owner_index;
    // Whether `b` starts where `a` ends, without which they cannot merge.
    auto touches = [](const Request& a, const Request& b) {
        return a.target_offset + a.length == b.target_offset &&
               requestSourceAddr(a) + a.length == requestSourceAddr(b);
    };
    size_t begin = 0;
    while (begin < count) {
        // Requests that touch neither each other nor the one after them are
        // a segment of their own as they are.
        size_t apart = begin + 1;
        while (apart < count && apart - begin < limit &&
               !touches(request_list[apart - 1], request_list[apart]))
            ++apart;
        if (unreachable.empty() &&
            (apart == count ||
             (apart - begin == limit &&
              !touches(request_list[apart - 1], request_list[apart])))) {
            routes.boundaries = resolveRequestBoundaries(
                metadata_.get(), request_list.data() + begin, apart - begin,
                hp_tcp_transport_config_, unreachable);
            if (submitUnmergedSegment(batch, request_list, begin, apart, 0,
                                      unreachable, owner_kind, segment,
                                      routes)) {
                begin = apart;
                continue;
            }
        }

        merged.request_list.clear();
        merged.task_lookup.clear();
        routes.boundaries.clear();
        size_t end = begin;
        for (; end < count; ++end) {
            if (end >= window_begin + window.size()) {
                window_begin = end;
                window = resolveRequestBoundaries(
                    metadata_.get(), request_list.data() + end,
                    std::min(limit, count - end), hp_tcp_transport_config_,
                    unreachable);
            }
            const RequestBoundaryInfo& boundary = window[end - window_begin];
            const Request& request = request_list[end];
            if (!merged.request_list.empty() && run < limit &&
                canJoinMerged(merged.request_list.back(), head, request,
                              boundary)) {
                merged.request_list.back().length += request.length;
                ++run;
            } else {
                // The open merged request is complete. End the segment here
                // once it has a segment's worth of inputs.
                if (end - begin >= limit) break;
                merged.request_list.push_back(request);
                head = boundary;
                run = 1;
            }
            // A run can cross a window refill. Keep its inputs' keys until
            // all owners in this segment have been routed.
            routes.boundaries.push_back(boundary);
            merged.task_lookup.push_back(merged.request_list.size() - 1);
        }

        // As in mergeForSubmit(): a merged request over the TCP limit that
        // would go over TCP is merged again within that limit. Rare, so the
        // segment's inputs are simply merged again as a single submit would.
        if (merged.request_list.size() < end - begin) {
            for (const auto& request : merged.request_list) {
                if (request.length <= tcpMaxTransferBytes(request.opcode))
                    continue;
                if (request.transport_hint == TCP ||
                    (request.transport_hint == UNSPEC &&
                     !unreachable.count(request.target_id) &&
                     getTransportType(request, 0).transport == TCP)) {
                    const std::vector<Request> inputs(
                        request_list.begin() + begin,
                        request_list.begin() + end);
                    MergeResult remerged;
                    if (mergeForSubmit(inputs, unreachable, remerged, routes))
                        remerged = makePassThroughMergeResult(inputs);
                    merged = std::move(remerged);
                    break;
                }
            }
        }

        segment.owners.clear();
        segment.tasks.clear();
        owner_index.assign(merged.request_list.size(), kNone);
        for (size_t i = begin; i < end; ++i) {
            const size_t merged_index = merged.task_lookup[i - begin];
            const size_t task_id = start_task_id + i;
            if (owner_index[merged_index] == kNone) {
                owner_index[merged_index] = segment.owners.size();
                // Cannot fail: no producer_event and no cancellation.
                CHECK_STATUS(addPreparedOwner(segment,
                                              merged.request_list[merged_index],
                                              unreachable, routes, i - begin));
                segment.owners.back().owner_task_id = task_id;
                segment.owners.back().has_owner_task_id = true;
            } else {
                segment.owners[owner_index[merged_index]]
                    .derived_task_ids.push_back(task_id);
            }
            segment.tasks.push_back(
                {owner_index[merged_index], task_id, request_list[i].length});
        }
        CHECK_STATUS(commitPreparedSubmit(batch, segment, owner_kind));
        begin = end;
    }
    return Status::OK();
}

Status TransferEngineImpl::enqueuePreparedSubmit(Batch* batch,
                                                 const PreparedSubmit& prepared,
                                                 QueueOwnerKind owner_kind) {
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (mnnvl_config_.gpu_wait)
        return Status::InvalidArgument(
            "MNNVL gpu_wait prohibits deferred runtime dispatch");
    if (prepared.tasks.empty()) return Status::OK();
    if (prepared.tasks.size() > batch->max_size - batch->task_list.size()) {
        return Status::TooManyRequests(
            "batch public task capacity exceeded" LOC_MARK);
    }

    const uint64_t batch_token =
        batch->queue_token != 0 ? batch->queue_token : nextBatchToken();
    QueueSubmit submit;
    submit.batch_token = batch_token;
    submit.batch_slots_left = batch->max_size - batch->task_list.size();
    submit.owners.reserve(prepared.owners.size());
    for (const auto& owner : prepared.owners) {
        if (owner.request.length > runtime_queue_config_.max_dispatch_bytes) {
            return Status::TooManyRequests(
                "request exceeds runtime queue dispatch byte window" LOC_MARK);
        }
        QueueOwnerInput input;
        input.owner_task_id = owner.owner_task_id;
        input.derived_task_ids = owner.derived_task_ids;
        input.request = owner.request;
        input.kind = owner_kind;
        // The transport is snapshotted with the admission decision, so the
        // degradation prediction reads the bandwidth of the transport selected
        // here. A later transport failover does not revisit this owner: the
        // prediction is a pre-dispatch heuristic, and re-scoring an admitted
        // owner would let the drop decision change underneath it.
        input.transport = owner.route.transport;
        // Never drop a staged request's hop: that fails the request part-way.
        input.degradation_eligible =
            (owner.route.transport == RDMA || owner.route.transport == UB) &&
            !owner.staging && !owner.staged_route;
        submit.owners.push_back(std::move(input));
    }

    std::vector<QueueOwnerId> admitted_owner_ids;
    CHECK_STATUS(runtime_queue_->tryAdmit(submit, admitted_owner_ids));
    batch->queue_token = batch_token;

    batch->task_list.insert(batch->task_list.end(), prepared.tasks.size(),
                            TaskInfo{});
    for (const auto& task_plan : prepared.tasks) {
        auto& task = batch->task_list[task_plan.task_id];
        const auto& owner = prepared.owners[task_plan.merged_task_index];
        task.failover_count = 0;
        task.xport_priority = 0;
        task.runtime_policy = prepared.runtime_policy;
        task.status = PENDING;
        task.request = owner.request;
        task.staged_route = owner.staged_route;
        task.public_length = task_plan.public_length;
        task.staging = false;
        task.staged_retried = false;
        task.start_time = prepared.submit_time;
        task.type = UNSPEC;
        task.sub_task_id = -1;
        task.device_mask = owner.route.device_mask;
        if (owner.route.qp_pool) task.qp_pool = *owner.route.qp_pool;
        task.derived = task_plan.task_id != owner.owner_task_id;
    }

    if (owner_kind == QueueOwnerKind::User) {
        for (const auto& owner : prepared.owners) {
            startLogicalRequestObservability(
                batch->task_list[owner.owner_task_id]);
        }
    }

    for (size_t i = 0; i < admitted_owner_ids.size(); ++i) {
        QueuedOwnerState queued;
        queued.batch = batch;
        queued.owner_task_id = prepared.owners[i].owner_task_id;
        queued.byte_charge = prepared.owners[i].request.length;
        queued.unreachable = prepared.owners[i].unreachable;
        queued.prepared_request = prepared.owners[i].queued_request;
        queued.public_task_ids.push_back(prepared.owners[i].owner_task_id);
        queued.public_task_ids.insert(
            queued.public_task_ids.end(),
            prepared.owners[i].derived_task_ids.begin(),
            prepared.owners[i].derived_task_ids.end());
        queued_owners_.emplace(admitted_owner_ids[i], queued);
    }
    return Status::OK();
}

Status TransferEngineImpl::finishQueuedOwner(
    QueueOwnerId owner_id, TransferStatusEnum terminal_status) {
    auto queued_it = queued_owners_.find(owner_id);
    if (queued_it == queued_owners_.end()) {
        return Status::InvalidEntry("queued owner not found" LOC_MARK);
    }
    auto& queued = queued_it->second;
    if (queued.in_dispatch_window) {
        if (dispatch_inflight_owners_ == 0 ||
            dispatch_inflight_bytes_ < queued.byte_charge) {
            return Status::InternalError(
                "runtime dispatch window accounting underflow" LOC_MARK);
        }
    }
    CHECK_STATUS(runtime_queue_->complete(owner_id, terminal_status));
    if (queued.in_dispatch_window) {
        --dispatch_inflight_owners_;
        dispatch_inflight_bytes_ -= queued.byte_charge;
        queued.in_dispatch_window = false;
    }
    for (const auto task_id : queued.public_task_ids) {
        queued.batch->task_list[task_id].status = terminal_status;
    }
    for (const auto task_id : queued.public_task_ids) {
        recordTaskCompletionMetrics(queued.batch->task_list[task_id], PENDING,
                                    terminal_status);
    }
    queued_owners_.erase(queued_it);
    return Status::OK();
}

Status TransferEngineImpl::cancelQueuedOwner(QueueOwnerId owner_id) {
    auto queued_it = queued_owners_.find(owner_id);
    if (queued_it == queued_owners_.end()) {
        return Status::InvalidEntry("queued owner not found" LOC_MARK);
    }
    if (queued_it->second.in_dispatch_window) {
        return Status::InvalidEntry(
            "queued owner is already dispatching" LOC_MARK);
    }
    CHECK_STATUS(runtime_queue_->cancel(owner_id));
    for (const auto task_id : queued_it->second.public_task_ids) {
        auto& task = queued_it->second.batch->task_list[task_id];
        task.cancel_requested = true;
        task.status = CANCELED;
    }
    for (const auto task_id : queued_it->second.public_task_ids) {
        recordTaskCompletionMetrics(queued_it->second.batch->task_list[task_id],
                                    PENDING, CANCELED);
    }
    queued_owners_.erase(queued_it);
    return Status::OK();
}

Status TransferEngineImpl::finishDroppedOwner(QueueOwnerId owner_id) {
    auto queued_it = queued_owners_.find(owner_id);
    if (queued_it == queued_owners_.end()) {
        return Status::InvalidEntry("queued owner not found" LOC_MARK);
    }
    auto& queued = queued_it->second;
    if (queued.in_dispatch_window) {
        return Status::InternalError(
            "dropped queue owner was in the dispatch window" LOC_MARK);
    }
    // No complete(): the queue turned the owner terminal when it dropped it,
    // and complete() only accepts a dispatching owner.
    for (const auto task_id : queued.public_task_ids) {
        queued.batch->task_list[task_id].status = CANCELED;
    }
    for (const auto task_id : queued.public_task_ids) {
        recordTaskCompletionMetrics(queued.batch->task_list[task_id], PENDING,
                                    CANCELED);
    }
    queued_owners_.erase(queued_it);
    return Status::OK();
}

Status TransferEngineImpl::cancelQueuedOwners(BatchID batch_id) {
    if (!runtime_queue_config_.enabled) return Status::OK();
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (!isBatchAlive(batch_id)) {
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    }
    auto* batch = reinterpret_cast<Batch*>(batch_id);
    // Submitted owners are already on a transport; the caller cancels those
    // through the transport and they release their window slot when polled.
    std::vector<QueueOwnerId> owner_ids;
    for (const auto& entry : queued_owners_) {
        if (entry.second.batch == batch && !entry.second.in_dispatch_window)
            owner_ids.push_back(entry.first);
    }
    for (const auto owner_id : owner_ids) {
        CHECK_STATUS(cancelQueuedOwner(owner_id));
    }
    return Status::OK();
}

Status TransferEngineImpl::detachQueuedOwnersOfBatch(
    Batch* batch, TransferStatusEnum terminal_status) {
    std::vector<QueueOwnerId> owner_ids;
    for (const auto& entry : queued_owners_) {
        if (entry.second.batch == batch) owner_ids.push_back(entry.first);
    }
    // Every owner is tried even after one fails: each one released is a
    // dispatch-window slot given back, and the first error is still reported.
    Status first_error = Status::OK();
    for (const auto owner_id : owner_ids) {
        auto queued_it = queued_owners_.find(owner_id);
        if (queued_it == queued_owners_.end()) continue;
        // A dispatched owner completes with the given status, which frees its
        // dispatch-window slot; one still queued is cancelled where it stands.
        auto status = queued_it->second.in_dispatch_window
                          ? finishQueuedOwner(owner_id, terminal_status)
                          : cancelQueuedOwner(owner_id);
        if (!status.ok() && first_error.ok()) first_error = status;
    }
    return first_error;
}

Status TransferEngineImpl::retireQueueForBatch(Batch* batch) {
    if (!batch || batch->queue_token == 0) return Status::OK();
    auto status = runtime_queue_->retireBatch(batch->queue_token);
    if (!status.ok()) return status;
    batch->queue_token = 0;
    return Status::OK();
}

Status TransferEngineImpl::markQueuedOwnerSubmitted(QueueOwnerId owner_id) {
    auto queued_it = queued_owners_.find(owner_id);
    if (queued_it == queued_owners_.end()) {
        return Status::InternalError("queued owner metadata missing" LOC_MARK);
    }
    auto& queued = queued_it->second;
    if (!queued.in_dispatch_window) {
        queued.in_dispatch_window = true;
        ++dispatch_inflight_owners_;
        dispatch_inflight_bytes_ += queued.byte_charge;
    }
    return Status::OK();
}

Status TransferEngineImpl::dispatchQueuedOwner(QueueOwnerId owner_id) {
    auto queued_it = queued_owners_.find(owner_id);
    if (queued_it == queued_owners_.end()) {
        return Status::InternalError("queued owner metadata missing" LOC_MARK);
    }
    const auto queued = queued_it->second;
    auto* batch = queued.batch;
    auto& task = batch->task_list[queued.owner_task_id];
    task.dispatch_time = metricsNow();
    if (queued.unreachable) return finishQueuedOwner(owner_id, FAILED);
    auto route = resolveRoute(task.request, task.staged_route.get(), 0);
    task.type = route.transport;
    task.device_mask = route.device_mask;
    task.qp_pool = route.qp_pool.value_or("");
    if (task.type == UNSPEC) {
        return finishQueuedOwner(owner_id, FAILED);
    }

    if (!task.staged_route && (!route.staging_params.empty() ||
                               task.type == TCP || task.type == HP_TCP)) {
        auto staging_params = route.staging_params;
        if (task.request.target_id != LOCAL_SEGMENT_ID &&
            staging_params.empty())
            findStagingPolicy(task.request, staging_params);
        if (!staging_params.empty() && staging_proxy_) {
            if (!producerEventHonored(task.request, task.type, true))
                return finishQueuedOwner(owner_id, FAILED);
            task.staging = true;
            // Orchestration only; the real transport submissions issued by
            // ProxyManager are counted where they recurse through the
            // non-staging path below.
            auto status =
                staging_proxy_->submit(&task, (BatchID)batch, staging_params,
                                       hopRoute(route, task.request));
            if (!status.ok()) return finishQueuedOwner(owner_id, FAILED);
            task.post_time = metricsNow();
            return markQueuedOwnerSubmitted(owner_id);
        }
    }

    if (!batch->sub_batch[task.type]) {
        auto& transport = transport_list_[task.type];
        if (!transport) return finishQueuedOwner(owner_id, FAILED);
        auto status = transport->allocateSubBatch(batch->sub_batch[task.type],
                                                  batch->max_size);
        if (!status.ok()) return finishQueuedOwner(owner_id, FAILED);
        attachProgressNotifier(batch, batch->sub_batch[task.type]);
    }

    auto& transport = transport_list_[task.type];
    if (!transport) return finishQueuedOwner(owner_id, FAILED);
    if (!producerEventHonored(task.request, task.type, false))
        return finishQueuedOwner(owner_id, FAILED);
    auto& sub_batch = batch->sub_batch[task.type];
    if (task.type == RDMA || task.type == UB) {
        sub_batch->device_mask = task.device_mask;
        if (task.type == RDMA) sub_batch->qp_pool = task.qp_pool;
    }
    task.sub_task_id = sub_batch->size();
    startTransportAttempt(task, task.type, metricsNow());
    auto status =
        queued.prepared_request
            ? transport->submitTransferTasks(sub_batch,
                                             *queued.prepared_request)
            : transport->submitTransferTasks(sub_batch, {task.request});
    if (!status.ok()) {
        if (task.failure_stage < 0) task.failure_stage = 0;
        finishTransportAttempt(task, FAILED, metricsNow());
        // Submit-stage failover: walk the remaining candidate transports
        // before giving up (the queued path dispatches one owner task at a
        // time, so there are no derived aliases to mirror here).
        if (attemptSubmitStageFailover(batch, queued.owner_task_id)) {
            return markQueuedOwnerSubmitted(owner_id);
        }
        return finishQueuedOwner(owner_id, FAILED);
    }
    return markQueuedOwnerSubmitted(owner_id);
}

void TransferEngineImpl::linkBoundedWait(BoundedWait& wait) {
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (wait.linked || !isBatchAlive(wait.batch_id)) return;
    wait.next = bounded_waits_;
    bounded_waits_ = &wait;
    wait.linked = true;
}

void TransferEngineImpl::unlinkBoundedWait(BoundedWait& wait) {
    // The owning thread is the only writer of `linked`. Skip the global lock
    // when this wait never armed, which is every wait with the queue off.
    if (!wait.linked) return;
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (!wait.linked) return;
    BoundedWait** link = &bounded_waits_;
    while (*link != nullptr) {
        if (*link == &wait) {
            *link = wait.next;
            break;
        }
        link = &(*link)->next;
    }
    wait.next = nullptr;
    wait.linked = false;
}

Status TransferEngineImpl::refillDispatchWindow() {
    // Queue is off by default; skip the global lock on the poll hot path.
    if (!runtime_queue_config_.enabled) return Status::OK();
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (bounded_waits_ != nullptr) {
        const auto now = std::chrono::steady_clock::now();
        for (BoundedWait* wait = bounded_waits_; wait != nullptr;
             wait = wait->next) {
            if (now < wait->deadline || !isBatchAlive(wait->batch_id)) continue;
            CHECK_STATUS(cancelQueuedOwners(wait->batch_id));
        }
    }
    if (dispatch_inflight_owners_ >=
            runtime_queue_config_.max_dispatch_owners ||
        dispatch_inflight_bytes_ >= runtime_queue_config_.max_dispatch_bytes) {
        return Status::OK();
    }

    const size_t owner_budget =
        runtime_queue_config_.max_dispatch_owners - dispatch_inflight_owners_;
    const size_t byte_budget =
        runtime_queue_config_.max_dispatch_bytes - dispatch_inflight_bytes_;
    std::vector<QueueOwnerId> dropped;
    auto picked =
        runtime_queue_->pickForDispatch(owner_budget, byte_budget, &dropped);
    // The queue has already cancelled these; the impl still holds a record
    // for each and the batch's own task statuses still read PENDING. Left
    // alone they would keep the runtime queue "active" and grow the progress
    // scan for good. A failure here is an accounting bug worth a log line,
    // not a reason to leave the picked owners undispatched below.
    for (const auto owner_id : dropped) {
        if (auto status = finishDroppedOwner(owner_id); !status.ok()) {
            LOG(ERROR) << "Dropped queue owner " << owner_id
                       << " could not be settled: " << status.ToString();
        }
    }
    for (const auto owner_id : picked) {
        CHECK_STATUS(dispatchQueuedOwner(owner_id));
    }
    return Status::OK();
}

Status TransferEngineImpl::progressRuntimeQueue() {
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    if (!runtime_queue_config_.enabled) return Status::OK();

    CHECK_STATUS(refillDispatchWindow());

    std::vector<QueueOwnerId> owner_ids;
    owner_ids.reserve(queued_owners_.size());
    for (const auto& entry : queued_owners_) {
        if (entry.second.in_dispatch_window) owner_ids.push_back(entry.first);
    }

    bool released_window = false;
    for (const auto owner_id : owner_ids) {
        auto queued_it = queued_owners_.find(owner_id);
        if (queued_it == queued_owners_.end()) continue;

        auto& queued = queued_it->second;
        if (!queued.in_dispatch_window) continue;
        auto* batch = queued.batch;
        if (!batch || !isBatchAlive((BatchID)batch)) continue;
        if (queued.owner_task_id >= batch->task_list.size()) {
            return Status::InternalError(
                "queued owner task id out of range" LOC_MARK);
        }

        TransferStatus task_status;
        CHECK_STATUS(pollTaskStatus(batch, queued.owner_task_id, task_status));
        updateTaskStatusAfterPoll(batch, queued.owner_task_id, task_status,
                                  true);

        if (task_status.s == PENDING) continue;

        CHECK_STATUS(finishQueuedOwner(owner_id, task_status.s));
        if (task_status.s == COMPLETED)
            CHECK_STATUS(maybeFireSubmitHooks(batch));
        released_window = true;
    }

    if (released_window) CHECK_STATUS(refillDispatchWindow());
    return Status::OK();
}

bool TransferEngineImpl::hasActiveRuntimeQueue() {
    std::lock_guard<std::recursive_mutex> lk(progress_mutex_);
    return runtime_queue_config_.enabled && !queued_owners_.empty();
}

bool TransferEngineImpl::shouldQueueSubmit(const PreparedSubmit& prepared,
                                           QueueOwnerKind owner_kind) const {
    if (!runtime_queue_config_.enabled) return false;
    if (prepared.require_post_submit_cancellation) return false;
    if (owner_kind == QueueOwnerKind::StagingInternal) return true;
    return std::none_of(
        prepared.owners.begin(), prepared.owners.end(),
        [](const PreparedSubmit::Owner& owner) { return owner.staging; });
}

std::unordered_set<SegmentID> TransferEngineImpl::prefetchTargets(
    const std::vector<Request>& request_list) {
    // A descriptor cache miss is a remote fetch, which waits out its timeout
    // when the remote hangs. Fetch before taking the batch lock, which other
    // batches share. A target that fails here is not fetched again under the
    // lock; its requests fail as before.
    std::unordered_set<SegmentID> unreachable;
    SegmentID prefetched = LOCAL_SEGMENT_ID;
    for (const auto& request : request_list) {
        const SegmentID target = request.target_id;
        if (target == LOCAL_SEGMENT_ID || target == prefetched ||
            unreachable.count(target))
            continue;
        prefetched = target;
        SegmentDescRef desc;
        if (!metadata_->segmentManager().getRemoteCached(desc, target).ok())
            unreachable.insert(target);
    }
    return unreachable;
}

Status TransferEngineImpl::postPreparedSubmit(Batch* batch,
                                              const PreparedSubmit& prepared,
                                              QueueOwnerKind owner_kind) {
    if (shouldQueueSubmit(prepared, owner_kind)) {
        CHECK_STATUS(enqueuePreparedSubmit(batch, prepared, owner_kind));
        auto dispatch_status = refillDispatchWindow();
        if (!dispatch_status.ok()) {
            LOG(WARNING) << "runtime queue dispatch failed after admission: "
                         << dispatch_status.ToString();
        }
        notifyRuntimeQueueReady();
    } else {
        CHECK_STATUS(commitPreparedSubmit(batch, prepared, owner_kind));
    }

    return Status::OK();
}

Status TransferEngineImpl::prepareReusableBatch(
    BatchID id, const std::vector<Request>& requests,
    std::shared_ptr<PreparedSubmit>& plan) {
    Batch* batch = nullptr;
    CHECK_STATUS(retainBatch(id, batch));
    BatchRef ref(*this, batch);
    auto routes = std::make_unique<PreparedSubmit::Routes>();
    routes->requests = requests;
    auto& segments = metadata_->segmentManager();
    routes->local = segments.getLocal();
    for (const auto& req : requests) {
        if (req.target_id == LOCAL_SEGMENT_ID) continue;
        auto& peer = routes->remote[req.target_id];
        if (!peer) CHECK_STATUS(segments.getRemoteCached(peer, req.target_id));
    }
    std::lock_guard<std::recursive_mutex> lock(progressLockFor(id));
    if (!batch->task_list.empty())
        return Status::InvalidArgument("Prepared batch is not empty");
    plan = std::make_shared<PreparedSubmit>();
    CHECK_STATUS(prepareSubmit(batch, requests, *plan, {}, false));
    // prepareSubmit initializes the entire plan, including optional caches.
    plan->routes = std::move(routes);
    std::array<std::vector<size_t>, kSupportedTransportTypes> ids;
    const bool queued = shouldQueueSubmit(*plan, QueueOwnerKind::User);
    for (const auto& task : plan->tasks) {
        auto& owner = plan->owners[task.merged_task_index];
        if (task.task_id != owner.owner_task_id) continue;
        if (owner.route.transport == UNSPEC)
            return Status::AddressNotRegistered(
                "No route for prepared transfer");
        if (queued) {
            owner.queued_request =
                std::make_shared<const std::vector<Request>>(1, owner.request);
        } else if (!owner.staging) {
            ids[owner.route.transport].push_back(task.task_id);
        }
    }
    if (!queued) {
        plan->direct = std::make_unique<PreparedSubmit::DirectPlans>();
        for (size_t i = 0; i < ids.size(); ++i) {
            auto& cached = (*plan->direct)[i];
            cached.owner_count = ids[i].size();
            cached.groups = plan->groupRequests(i, ids[i]);
            for (const auto& group : cached.groups) {
                auto& entries = cached.requests.emplace_back();
                entries.reserve(group.size());
                for (const auto id : group)
                    entries.push_back(
                        plan->owners[plan->tasks[id].merged_task_index]
                            .request);
            }
        }
    }
    return Status::OK();
}

Status TransferEngineImpl::submitPreparedBatch(BatchID id,
                                               PreparedSubmit& plan) {
    Batch* batch = nullptr;
    CHECK_STATUS(retainBatch(id, batch));
    BatchRef ref(*this, batch);
    // A TTL miss can do network I/O. Validate outside the progress lock.
    auto& segments = metadata_->segmentManager();
    bool changed =
        plan.routes->refresh || plan.routes->local != segments.getLocal();
    for (const auto& [target, old] : plan.routes->remote) {
        SegmentDescRef current;
        CHECK_STATUS(segments.getRemoteCached(current, target));
        changed |= current != old;
    }
    if (changed) {
        std::shared_ptr<PreparedSubmit> fresh;
        CHECK_STATUS(prepareReusableBatch(id, plan.routes->requests, fresh));
        plan = std::move(*fresh);
    }
    std::lock_guard<std::recursive_mutex> lock(progressLockFor(id));
    // Cached task IDs are relative to an empty batch.
    if (!batch->task_list.empty())
        return Status::InvalidArgument("Prepared batch has outstanding tasks");
    plan.submit_time = metricsNow();
    return postPreparedSubmit(batch, plan, QueueOwnerKind::User);
}

int TransferEngineImpl::pollPreparedBatch(BatchID id, PreparedSubmit& plan,
                                          bool failed, bool& replayable) {
    Batch* batch = nullptr;
    if (!retainBatch(id, batch).ok()) return -2;
    BatchRef ref(*this, batch);
    std::lock_guard<std::recursive_mutex> lock(progressLockFor(id));
    TransferStatus status{};
    bool observed_failure = false;
    if (!getBatchStatus(id, status, false, &observed_failure).ok()) return -2;
    failed |= observed_failure;
    // Only our own BatchRef may remain while recycling the task array.
    if (status.s == PENDING || batch->runtime_refs != 1) return failed ? -2 : 0;
    std::array<bool, kSupportedTransportTypes> uncertain{};
    for (const auto& task : batch->task_list) {
        if (task.derived) continue;
        // A successful failover can change the route without replacing
        // the segment. Resolve it again before the next post.
        if (task.failover_count || task.metadata_refresh_retry_count)
            plan.routes->refresh = true;
        if (task.status == COMPLETED || task.status == FAILED) continue;
        if (task.type == UNSPEC && !task.staging) continue;
        if (task.staging || task.type == UNSPEC || !batch->sub_batch[task.type])
            return -2;
        uncertain[task.type] = true;
    }
    for (size_t i = 0; i < kSupportedTransportTypes; ++i) {
        auto* sub = batch->sub_batch[i];
        if (!sub || sub->drainedForReuse(uncertain[i])) continue;
        if (!sub->drainedForRelease(uncertain[i])) return failed ? -2 : 0;
        replayable = false;
        failed = true;
    }
    if (batch->queue_token && !retireQueueForBatch(batch).ok()) return -2;

    // All work has drained. Retire task IDs before a transport can release
    // their storage. A partial recycle failure leaves a release-only batch;
    // freeBatch owns any sub-batches that have not yet been released.
    batch->task_list.clear();
    batch->all_terminal_tasks = 0;
    for (size_t i = 0; i < kSupportedTransportTypes; ++i) {
        auto& sub = batch->sub_batch[i];
        if (!sub) continue;
        auto rc = transport_list_[i]->recycleSubBatch(sub);
        if (!rc.ok()) {
            LOG(ERROR) << "Prepared sub-batch recycle failed for transport "
                       << i << ": " << rc.ToString();
            replayable = false;
            return -1;
        }
    }
    return failed ? -1 : 1;
}

Status TransferEngineImpl::submitTransfer(
    BatchID batch_id, const std::vector<Request>& request_list,
    const Notification* notifi, QueueOwnerKind owner_kind,
    bool require_post_submit_cancellation,
    std::shared_ptr<const StagedRoute> staged_route) {
    Batch* batch = nullptr;
    CHECK_STATUS(retainBatch(batch_id, batch));
    BatchRef batch_ref(*this, batch);
    auto unreachable = prefetchTargets(request_list);
    {
        // Publish the task list, sub-batch IDs and submit hook together with
        // respect to polling, cancellation and other submits on this batch.
        // Queue mode uses the global progress lock; direct mode uses its shard.
        std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
        if (batch_ref.get()->sealed_for_stream_wait) {
            return Status::InvalidArgument(
                "Cannot submit to a batch after waitBatchOnStream" LOC_MARK);
        }
        const size_t start_task_id = batch_ref.get()->task_list.size();
        if (shouldSubmitInSegments(request_list, owner_kind,
                                   require_post_submit_cancellation)) {
            // The segmented path commits each segment straight to its
            // transport, so the commit point is inside submitInSegments() and
            // the gate has to cover it here.
            std::shared_lock<std::shared_mutex> drain_gate(drain_gate_);
            CHECK_STATUS(rejectDrainingRequests(request_list));
            CHECK_STATUS(submitInSegments(batch_ref.get(), request_list,
                                          unreachable, owner_kind));
        } else {
            PreparedSubmit prepared;
            // Resolution may refresh the segment cache and fetch a peer's
            // metadata; it touches no transport, so it runs outside the gate
            // to keep a drain's exclusive window as short as a commit.
            CHECK_STATUS(prepareSubmit(
                batch_ref.get(), request_list, prepared, unreachable,
                require_post_submit_cancellation, std::move(staged_route)));
            const bool queued = shouldQueueSubmit(prepared, owner_kind);
            {
                // The commit point. A live unmount publishes its range under
                // the exclusive side, so either this request sees that range
                // and is rejected, or it has reached its transport before the
                // drain snapshots. The gate is needed here because in
                // direct-submit mode the progress lock is a per-batch shard,
                // which a drain never takes.
                std::shared_lock<std::shared_mutex> drain_gate(drain_gate_);
                CHECK_STATUS(rejectDrainingRequests(request_list));
                if (queued) {
                    CHECK_STATUS(enqueuePreparedSubmit(batch_ref.get(),
                                                       prepared, owner_kind));
                } else {
                    // original_requests lets the commit reuse this vector when
                    // the prepared submit is an identity mapping.
                    CHECK_STATUS(commitPreparedSubmit(
                        batch_ref.get(), prepared, owner_kind, &request_list));
                }
            }

            if (queued) {
                auto dispatch_status = refillDispatchWindow();
                if (!dispatch_status.ok()) {
                    LOG(WARNING)
                        << "runtime queue dispatch failed after admission: "
                        << dispatch_status.ToString();
                }
                notifyRuntimeQueueReady();
            }
        }

        if (notifi) {
            addSubmitHook(batch_ref.get(), start_task_id, request_list,
                          *notifi);
        }
    }
    // releaseBatch may sweep deferred frees under progress_mutex_. Drop the
    // shard first so this path preserves the global -> shard lock order.
    return batch_ref.release();
}

Status TransferEngineImpl::submitTransfer(
    BatchID batch_id, const std::vector<Request>& request_list) {
    return submitTransfer(batch_id, request_list, nullptr,
                          QueueOwnerKind::User);
}

Status TransferEngineImpl::submitTransferRequiringPostSubmitCancellation(
    BatchID batch_id, const std::vector<Request>& request_list) {
    return submitTransfer(batch_id, request_list, nullptr, QueueOwnerKind::User,
                          true);
}

Status TransferEngineImpl::submitStagingTransfer(
    BatchID batch_id, const std::vector<Request>& request_list,
    std::shared_ptr<const StagedRoute> staged_route) {
    return submitTransfer(batch_id, request_list, nullptr,
                          QueueOwnerKind::StagingInternal, false,
                          std::move(staged_route));
}

void TransferEngineImpl::addSubmitHook(Batch* batch, size_t start_task_id,
                                       const std::vector<Request>& request_list,
                                       const Notification& notifi) {
    Batch::SubmitHook hook;
    hook.start_task_id = start_task_id;
    hook.end_task_id = start_task_id + request_list.size();
    hook.notifi = notifi;
    hook.fired = false;
    for (const auto& request : request_list)
        hook.targets.insert(request.target_id);
    batch->submit_hooks.emplace_back(std::move(hook));
}

Status TransferEngineImpl::maybeFireSubmitHooks(Batch* batch, bool check) {
    for (auto& hook : batch->submit_hooks) {
        if (hook.fired) continue;
        bool all_completed = true;
        if (check) {
            for (size_t tid = hook.start_task_id; tid < hook.end_task_id;
                 ++tid) {
                auto& t = batch->task_list[tid];
                // Merged requests are carried by one owning task; the derived
                // ones keep their initial status forever, so checking them
                // would make this hook never fire. getBatchStatus() skips them
                // for the same reason.
                if (t.derived) continue;
                if (t.status != COMPLETED) {
                    all_completed = false;
                    break;
                }
            }
        }
        if (!all_completed) continue;
        // Drop each target as it takes delivery and carry the rest to a later
        // poll. The hook is only marked fired once every target has, so the
        // ones that already succeeded must not be notified again.
        //
        // Every remaining target is attempted on every pass, including the
        // ones after a failure. targets is an unordered_set, so stopping at
        // the first failure would make delivery to the others depend on
        // iteration order: an unreachable peer visited first would hold back
        // a self-targeted notification that cannot fail, and its receiver
        // would block until that unrelated peer came back.
        for (auto it = hook.targets.begin(); it != hook.targets.end();) {
            auto status = sendNotification(*it, hook.notifi);
            if (status.ok()) {
                it = hook.targets.erase(it);
                continue;
            }
            LOG(WARNING) << "sendNotification failed: " << status.ToString();
            ++it;
        }
        if (hook.targets.empty()) hook.fired = true;
    }
    return Status::OK();
}

Status TransferEngineImpl::submitTransfer(
    BatchID batch_id, const std::vector<Request>& request_list,
    const Notification& notifi) {
    return submitTransfer(batch_id, request_list, &notifi,
                          QueueOwnerKind::User);
}

Status TransferEngineImpl::cancelBatch(BatchID batch_id) {
    std::lock_guard<std::recursive_mutex> lock(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id))
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    auto* batch = reinterpret_cast<Batch*>(batch_id);
    for (auto& task : batch->task_list) task.cancel_requested = true;
    CHECK_STATUS(cancelQueuedOwners(batch_id));
    Status first_error;
    // All aliases are already marked. Cancel each physical owner once.
    for (auto& task : batch->task_list) {
        if (task.derived || task.status != PENDING) continue;
        auto status = cancelOwnerTask(*batch, task);
        if (!status.ok() && first_error.ok()) first_error = std::move(status);
    }
    return first_error;
}

Status TransferEngineImpl::cancelTransfer(BatchID batch_id, size_t task_id) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id)) {
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    }
    auto* batch = reinterpret_cast<Batch*>(batch_id);
    if (task_id >= batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task ID" LOC_MARK);
    }

    size_t owner_task_id = task_id;
    bool queued_owner_resolved = false;
    if (runtime_queue_config_.enabled && batch->queue_token != 0) {
        QueueOwnerId owner_id = 0;
        auto resolve_status =
            runtime_queue_->resolveOwner(batch->queue_token, task_id, owner_id);
        if (resolve_status.ok()) {
            auto queued_it = queued_owners_.find(owner_id);
            if (queued_it == queued_owners_.end()) {
                TransferStatusEnum public_status = PENDING;
                CHECK_STATUS(runtime_queue_->getPublicStatus(
                    batch->queue_token, task_id, public_status));
                return public_status != PENDING
                           ? Status::OK()
                           : Status::InvalidEntry(
                                 "queued owner metadata missing" LOC_MARK);
            }
            owner_task_id = queued_it->second.owner_task_id;
            queued_owner_resolved = true;
            if (!queued_it->second.in_dispatch_window) {
                CHECK_STATUS(cancelQueuedOwner(owner_id));
                CHECK_STATUS(refillDispatchWindow());
                notifyRuntimeQueueReady();
                return Status::OK();
            }
        }
    }
    const auto& public_task = batch->task_list[task_id];
    if (public_task.derived && !queued_owner_resolved) {
        if (public_task.physical_owner_task_id >= batch->task_list.size()) {
            return Status::InvalidArgument(
                "derived task has no physical owner" LOC_MARK);
        }
        owner_task_id = public_task.physical_owner_task_id;
    }

    auto& owner = batch->task_list[owner_task_id];
    CHECK_STATUS(cancelOwnerTask(*batch, owner));
    if (owner.status != PENDING) return Status::OK();
    // Merged public tasks share one physical transport task. Mark every alias
    // so polling any of them cannot trigger failover after cancellation.
    for (size_t alias_id = 0; alias_id < batch->task_list.size(); ++alias_id) {
        auto& task = batch->task_list[alias_id];
        if (alias_id == owner_task_id ||
            (task.derived && task.physical_owner_task_id == owner_task_id)) {
            task.cancel_requested = true;
        }
    }
    return Status::OK();
}

Status TransferEngineImpl::cancelOwnerTask(Batch& batch, TaskInfo& owner) {
    if (owner.status != PENDING) return Status::OK();
    if (owner.staging) {
        return Status::NotImplemented(
            "staging transfer cancellation is not implemented" LOC_MARK);
    }
    if (owner.type == UNSPEC) {
        owner.cancel_requested = true;
        owner.status = CANCELED;
        recordTaskCompletionMetrics(owner, PENDING, CANCELED);
        return Status::OK();
    }
    auto& transport = transport_list_[owner.type];
    auto& sub_batch = batch.sub_batch[owner.type];
    if (!transport || !sub_batch) {
        return Status::InvalidArgument("Transport not available" LOC_MARK);
    }
    if (!transport->supportsCancellation()) {
        return Status::NotImplemented(
            "selected transport does not support cancellation" LOC_MARK);
    }

    return transport->cancelTransferTask(sub_batch, owner.sub_task_id);
}

bool TransferEngineImpl::batchSuppressesFailover(BatchID batch_id) {
    if (!batch_id) return false;
    std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id)) return false;
    const auto* batch = reinterpret_cast<const Batch*>(batch_id);
    for (const auto& task : batch->task_list) {
        if (task.suppress_failover.load(std::memory_order_acquire)) return true;
    }
    return false;
}

Status TransferEngineImpl::resubmitTransferTask(Batch* batch, size_t task_id) {
    auto& task = batch->task_list[task_id];
    auto prev_type = task.type;
    if (batch->sealed_for_stream_wait) {
        task.suppress_failover = true;
        return Status::InvalidEntry(
            "Cannot fail over a batch sealed for stream wait" LOC_MARK);
    }
    if (mnnvl_config_.require_fabric && prev_type == MNNVL) {
        task.suppress_failover.store(true, std::memory_order_release);
        TentMetrics::instance().recordMnnvlEvent(
            TentMetrics::MnnvlEvent::StrictFailure);
        return Status::InvalidEntry(
            "Strict MNNVL prohibits transport failover");
    }

    const bool was_staging = task.staging;
    if (was_staging && task.staged_retried) {
        task.suppress_failover.store(true, std::memory_order_release);
        return Status::InvalidEntry(
            "Staged transfer retry already exhausted" LOC_MARK);
    }

    if (++task.failover_count > task.runtime_policy.max_failover_attempts) {
        LOG(WARNING) << "Task failover limit reached ("
                     << task.runtime_policy.max_failover_attempts
                     << "), last transport=" << transportTypeName(prev_type);
        return Status::InvalidEntry(
            "Failover limit exceeded, all transports exhausted");
    }

    if (was_staging)
        task.staging = false;
    else
        task.xport_priority = task.failover_count;

    auto result = resolveRoute(task.request, task.staged_route.get(),
                               task.xport_priority);
    auto type = result.transport;
    if (type == UNSPEC) {
        VLOG(1) << "No more transports available after "
                << transportTypeName(prev_type) << " failed";
        LOG_EVERY_N(WARNING, 100) << "No more transports available after "
                                  << transportTypeName(prev_type) << " failed";
        return Status::InvalidEntry("All available transports are failed");
    }
    // Never fail over to a route that would drop the producer dependency.
    if (!producerEventHonored(task.request, type,
                              !result.staging_params.empty())) {
        return Status::InvalidEntry(
            "fallback transport cannot honor producer_event" LOC_MARK);
    }

    if (type != prev_type) {
        LOG_EVERY_N(INFO, 1000)
            << "Transport failover: " << transportTypeName(prev_type) << " -> "
            << transportTypeName(type) << " (attempt " << task.failover_count
            << "/" << task.runtime_policy.max_failover_attempts
            << ", generation " << task.runtime_policy.config_generation << ")";
        VLOG(1) << "Transport failover: " << transportTypeName(prev_type)
                << " -> " << transportTypeName(type) << " (attempt "
                << task.failover_count << "/"
                << task.runtime_policy.max_failover_attempts << ", generation "
                << task.runtime_policy.config_generation << ")";
        TENT_RECORD_TRANSPORT_FAILOVER(prev_type, type);
    } else {
        VLOG(1) << "Retrying staged transfer on " << transportTypeName(type)
                << " (attempt " << task.failover_count << "/"
                << task.runtime_policy.max_failover_attempts << ", generation "
                << task.runtime_policy.config_generation << ")";
    }

    // A failed device staging operation must never fall through to submitting
    // the original VRAM addresses to a host-only network transport.
    if (!result.staging_params.empty()) {
        task.type = type;
        task.device_mask = result.device_mask;
        task.qp_pool = result.qp_pool.value_or("");
        task.staging = true;
        task.staged_retried = was_staging;
        return staging_proxy_->submit(&task, (BatchID)batch,
                                      result.staging_params,
                                      hopRoute(result, task.request));
    }

    auto& transport = transport_list_[type];
    if (!batch->sub_batch[type]) {
        CHECK_STATUS(transport->allocateSubBatch(batch->sub_batch[type],
                                                 batch->max_size));
        attachProgressNotifier(batch, batch->sub_batch[type]);
    }
    auto& sub_batch = batch->sub_batch[type];
    task.device_mask = result.device_mask;
    task.qp_pool = result.qp_pool.value_or("");
    if (type == RDMA) {
        sub_batch->device_mask = task.device_mask;
        sub_batch->qp_pool = task.qp_pool;
    }
    task.sub_task_id = sub_batch->size();
    task.type = type;
    startTransportAttempt(task, type, metricsNow());
    auto status = transport->submitTransferTasks(sub_batch, {task.request});
    if (!status.ok()) {
        if (task.failure_stage < 0) task.failure_stage = 0;
        finishTransportAttempt(task, FAILED, metricsNow());
    }
    return status;
}

bool TransferEngineImpl::attemptSubmitStageFailover(Batch* batch,
                                                    size_t task_id) {
    auto& task = batch->task_list[task_id];
    // Mark terminal first so a concurrent poll cannot observe a task that is
    // half-migrated to its fallback transport (mirrors the poll-time
    // failover in updateTaskStatusAfterPoll, which sets task.status = FAILED
    // before calling resubmitTransferTask).
    task.status = FAILED;
    for (int attempt = 0;
         !task.suppress_failover.load(std::memory_order_acquire) &&
         attempt < task.runtime_policy.max_failover_attempts;
         ++attempt) {
        if (resubmitTransferTask(batch, task_id).ok()) {
            task.status = PENDING;
            return true;
        }
        // resubmitTransferTask() already finished the failed attempt, logged
        // the reason and advanced the candidate cursor; the next iteration
        // tries the following transport until the candidates or the failover
        // budget are exhausted.
    }
    // Terminally failed: record the logical outcome here. The poll paths only
    // record tasks transitioning out of PENDING, so they would never observe
    // this task's PENDING -> FAILED transition. Record BEFORE resetting
    // task.type so the failure is attributed to the last attempted transport.
    recordTaskCompletionMetrics(task, PENDING, FAILED);
    // Reset to UNSPEC so pollTaskStatus()'s UNSPEC short-circuit applies: the
    // last failed submit never created a sub-batch entry for this task, so
    // there is nothing to poll on the transport.
    task.type = UNSPEC;
    return false;
}

Status TransferEngineImpl::pollTaskStatus(Batch* batch, size_t task_id,
                                          TransferStatus& task_status) {
    auto& task = batch->task_list[task_id];
    // Match batch polling: every published terminal state is stable. In
    // particular, an UNSPEC task canceled before publication must not be
    // reinterpreted as FAILED merely because it has no transport SubBatch.
    if (task.status != PENDING) {
        task_status = {task.status, 0};
        return Status::OK();
    }
    if (task.staging) {
        return staging_proxy_->getStatus(&task, task_status);
    }

    if (task.type == UNSPEC) {
        task_status.s = FAILED;
        task_status.transferred_bytes = 0;
        return Status::OK();
    }

    auto& transport = transport_list_[task.type];
    auto& sub_batch = batch->sub_batch[task.type];
    if (!transport || !sub_batch) {
        return Status::InvalidArgument("Transport not available" LOC_MARK);
    }
    // HP TCP classifies transport errors using the terminal output. Other
    // transports retain their existing error-output contract.
    if (task.type == HP_TCP) task_status = {PENDING, 0};
    Status result =
        transport->getTransferStatus(sub_batch, task.sub_task_id, task_status);
    if (task.type == TCP && task_status.s == FAILED &&
        result.IsRpcServiceError()) {
        // Standard TCP reports an uncertain WRITE through this error result.
        finishTransportAttempt(task, FAILED, metricsNow());
        task.suppress_failover.store(true, std::memory_order_release);
        return Status::OK();
    }
    if (result.ok() || task.type != HP_TCP || task_status.s != FAILED) {
        return result;
    }

    if (result.IsNeedsRefreshCache()) {
        finishTransportAttempt(task, FAILED, metricsNow());
        if (task.metadata_refresh_retry_count >=
            kMaxHpTcpMetadataRefreshRetries) {
            task.suppress_failover.store(true, std::memory_order_release);
            return Status::OK();
        }
        ++task.metadata_refresh_retry_count;
        Status invalidated = metadata_->segmentManager().invalidateRemote(
            task.request.target_id);
        if (!invalidated.ok()) {
            task.suppress_failover.store(true, std::memory_order_release);
            LOG(WARNING) << "HP TCP metadata cache invalidation failed: "
                         << invalidated.ToString();
            return Status::OK();
        }

        const auto retry_start = metricsNow();
        startTransportAttempt(task, HP_TCP, retry_start);
        Status retried = transport->retryTransferTask(
            sub_batch, task.sub_task_id, task.request);
        if (!retried.ok()) {
            finishTransportAttempt(task, FAILED, metricsNow());
            task.suppress_failover.store(true, std::memory_order_release);
            LOG(WARNING) << "HP TCP metadata refresh retry failed: "
                         << retried.ToString();
            return Status::OK();
        }
        task.status = PENDING;
        task_status.s = PENDING;
        task_status.transferred_bytes = 0;
        return Status::OK();
    }

    // A valid remote permission/range/protocol rejection, or a WRITE whose
    // remote outcome is unknown because its ACK was lost, is permanent for
    // this logical request. ShuttingDown maps to TooManyRequests and remains
    // transient, so the existing failover policy may act on it.
    if (!result.IsTooManyRequests()) {
        finishTransportAttempt(task, FAILED, metricsNow());
        task.suppress_failover.store(true, std::memory_order_release);
    }
    return Status::OK();
}

void TransferEngineImpl::updateTaskStatusAfterPoll(Batch* batch, size_t task_id,
                                                   TransferStatus& task_status,
                                                   bool allow_failover) {
    auto& task = batch->task_list[task_id];
    task.status = task_status.s;
    // First-failure attribution: a terminal failure observed by polling marks
    // the poll stage. Submit-stage failures were already marked at their
    // origin and are not overwritten (a poll failure followed by a rejected
    // failover resubmit still counts as poll).
    if (task_status.s == FAILED || task_status.s == TIMEOUT ||
        task_status.s == CANCELED) {
        if (task.failure_stage < 0) task.failure_stage = 1;
    }
    if (!allow_failover || task.cancel_requested || task_status.s != FAILED ||
        task.suppress_failover.load(std::memory_order_acquire) ||
        task.type == UNSPEC)
        return;

    // The current physical transport attempt has failed even if the logical
    // request will recover through failover. Close it before task.type is
    // overwritten by resubmitTransferTask().
    finishTransportAttempt(task, FAILED, metricsNow());
    // A synchronous rejection dispatches no work, so keep trying candidates
    // within the original budget. An accepted attempt is polled on the next
    // progress step, rather than spinning here until it completes.
    while (!task.suppress_failover.load(std::memory_order_acquire) &&
           task.failover_count < task.runtime_policy.max_failover_attempts) {
        if (resubmitTransferTask(batch, task_id).ok()) {
            task_status.s = PENDING;
            task.status = PENDING;
            break;
        }
    }
    for (size_t alias_id = 0; alias_id < batch->task_list.size(); ++alias_id) {
        auto& alias = batch->task_list[alias_id];
        if (!alias.derived || alias.physical_owner_task_id != task_id) continue;
        alias.type = task.type;
        alias.sub_task_id = task.sub_task_id;
        alias.status = task.status;
        alias.failover_count = task.failover_count;
        alias.xport_priority = task.xport_priority;
        alias.device_mask = task.device_mask;
        alias.qp_pool = task.qp_pool;
        alias.staging = task.staging;
        alias.staged_retried = task.staged_retried;
        alias.suppress_failover.store(
            task.suppress_failover.load(std::memory_order_acquire),
            std::memory_order_release);
    }
}

Status TransferEngineImpl::sendNotification(SegmentID target_id,
                                            const Notification& notifi) {
    if (target_id == LOCAL_SEGMENT_ID) {
        // Self-targeted notification: deliver in-process. The data plane
        // already short-circuits LOCAL_SEGMENT_ID transfers to the local
        // path; notifications need the same treatment. Routing them through
        // a transport cannot work: the RDMA local pseudo-endpoint never
        // establishes a notification QP, so sending fails and the receiver
        // polls forever.
        std::lock_guard<std::mutex> lk(local_notifi_mutex_);
        local_notifi_list_.push_back(notifi);
        return Status::OK();
    }
    // Transports are tried in slot order, RDMA before TCP, so with TCP loaded
    // the fallback is its own RPC-based sendNotification(); the explicit RPC
    // below is for engines without one. Only a transport whose channel is
    // unavailable is skipped - the endpoint could not be brought up or the
    // notification channel on it is gone, so nothing left this host. Any
    // other error (bad argument, stale cache) is the caller's to see, and a
    // notification that was posted but lost in flight is out of scope here:
    // resending it would need receiver-side deduplication first.
    bool attempted = false;
    Status status;
    for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
        auto& transport = transport_list_[type];
        if (!transport || !transport->supportNotification()) continue;
        Status attempt = transport->sendNotification(target_id, notifi);
        // A transport that advertises notifications without implementing
        // them (SunriseLink) is not a channel at all.
        if (attempt.IsNotImplemented()) continue;
        attempted = true;
        status = attempt;
        if (status.ok()) return status;
        if (!notify_rpc_fallback_ ||
            !(status.IsRdmaError() || status.IsDeviceNotFound())) {
            return status;
        }
        LOG_EVERY_N(WARNING, 100)
            << "Notification transport " << transport->getName()
            << " unavailable for segment " << target_id
            << ", falling back to the next path (" << google::COUNTER
            << " so far): " << status.ToString();
    }
    if (!attempted)
        return Status::InvalidArgument("Notification not supported" LOC_MARK);
    // Every loaded notification transport reported its channel unavailable;
    // the control plane the peer answers bootstrap on is still there.
    return sendNotificationViaRpc(target_id, notifi);
}

Status TransferEngineImpl::sendNotificationViaRpc(SegmentID target_id,
                                                  const Notification& notifi) {
    return metadata_->segmentManager().withCachedSegment(
        target_id, [&](SegmentDesc* segment) {
            auto rpc_server_addr = segment->rpc_server_addr;
            if (rpc_server_addr.empty()) {
                return Status::NeedsRefreshCache(
                    "Empty RPC server addr" LOC_MARK);
            }
            auto status = ControlClient::notify(rpc_server_addr, notifi);
            if (status.IsRpcServiceError()) {
                // Perhaps rpc_server_addr can be updated in the future
                return Status::NeedsRefreshCache(
                    "RPC service error: " + std::string{status.message()} +
                    LOC_MARK);
            }
            return status;
        });
}

Status TransferEngineImpl::probePeerAliveByID(SegmentID target_id) {
    return metadata_->segmentManager().withCachedSegment(
        target_id, [&](SegmentDesc* segment) {
            auto rpc_server_addr = segment->rpc_server_addr;
            if (rpc_server_addr.empty()) {
                return Status::NeedsRefreshCache(
                    "Empty RPC server addr" LOC_MARK);
            }
            auto status = ControlClient::probe(rpc_server_addr);
            if (status.IsRpcServiceError()) {
                // Perhaps rpc_server_addr can be updated in the future
                return Status::NeedsRefreshCache(
                    "RPC service error: " + std::string{status.message()} +
                    LOC_MARK);
            }
            return status;
        });
}

Status TransferEngineImpl::receiveNotification(
    std::vector<Notification>& notifi_list) {
    // Each poll reports what this poll delivered. Callers reuse one vector
    // across polls, and appending to leftovers would redeliver what the
    // caller already handled.
    notifi_list.clear();
    Status status = Status::OK();
    bool has_transport = false;
    // A notification is queued by whichever transport carried it: the RDMA
    // transport for its notify QP, the TCP transport for anything that came
    // over the control plane. Draining only the first transport would strand
    // the rest. Each one is polled into its own vector because
    // TcpTransport::receiveNotification() clears its argument first.
    for (size_t type = 0; type < kSupportedTransportTypes; ++type) {
        auto& transport = transport_list_[type];
        if (!transport || !transport->supportNotification()) continue;
        std::vector<Notification> part;
        Status part_status = transport->receiveNotification(part);
        // Advertised but not implemented (SunriseLink): no queue to drain.
        if (part_status.IsNotImplemented()) continue;
        has_transport = true;
        if (!part_status.ok()) {
            status = part_status;
            continue;
        }
        if (notifi_list.empty()) {
            notifi_list.swap(part);
        } else {
            notifi_list.insert(notifi_list.end(),
                               std::make_move_iterator(part.begin()),
                               std::make_move_iterator(part.end()));
        }
    }
    // Append self-targeted notifications queued by sendNotification(). They
    // are deliverable even when no transport supports notifications at all,
    // and they do not depend on the transport poll having succeeded.
    {
        std::lock_guard<std::mutex> lk(local_notifi_mutex_);
        if (!local_notifi_list_.empty()) {
            notifi_list.insert(
                notifi_list.end(),
                std::make_move_iterator(local_notifi_list_.begin()),
                std::make_move_iterator(local_notifi_list_.end()));
            local_notifi_list_.clear();
        }
    }
    // Whatever landed in the list has been consumed from its queue, so the
    // caller has to see it: report success here and let a later poll -- which
    // comes back empty -- surface a persistent transport error.
    if (!notifi_list.empty()) return Status::OK();
    if (!has_transport)
        return Status::InvalidArgument("Notification not supported" LOC_MARK);
    return status;
}

Status TransferEngineImpl::getTransferStatus(BatchID batch_id, size_t task_id,
                                             TransferStatus& task_status) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id))
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    Batch* batch = (Batch*)(batch_id);
    if (task_id >= batch->task_list.size())
        return Status::InvalidArgument("Invalid task ID" LOC_MARK);
    const size_t public_task_id = task_id;
    size_t poll_task_id = task_id;
    const auto& public_task = batch->task_list[public_task_id];
    bool queued_owner_resolved = false;
    CHECK_STATUS(refillDispatchWindow());
    if (runtime_queue_config_.enabled && batch->queue_token != 0) {
        QueueOwnerId owner_id = 0;
        auto resolve_status = runtime_queue_->resolveOwner(
            batch->queue_token, public_task_id, owner_id);
        if (resolve_status.ok()) {
            TransferStatusEnum public_status = PENDING;
            CHECK_STATUS(runtime_queue_->getPublicStatus(
                batch->queue_token, public_task_id, public_status));
            auto queued_it = queued_owners_.find(owner_id);
            if (public_status != PENDING ||
                (queued_it != queued_owners_.end() &&
                 !queued_it->second.in_dispatch_window)) {
                task_status.s = public_status;
                task_status.transferred_bytes =
                    public_status == COMPLETED
                        ? batch->task_list[public_task_id].public_length
                        : 0;
                return Status::OK();
            }
            if (batch->task_list[public_task_id].derived &&
                queued_it != queued_owners_.end()) {
                poll_task_id = queued_it->second.owner_task_id;
                queued_owner_resolved = true;
            }
        }
    }
    if (public_task.derived && !queued_owner_resolved) {
        if (public_task.physical_owner_task_id >= batch->task_list.size()) {
            return Status::InvalidArgument(
                "derived task has no physical owner" LOC_MARK);
        }
        poll_task_id = public_task.physical_owner_task_id;
    }
    auto& task = batch->task_list[poll_task_id];
    auto prev_status = task.status;
    CHECK_STATUS(pollTaskStatus(batch, poll_task_id, task_status));
    updateTaskStatusAfterPoll(batch, poll_task_id, task_status,
                              task.runtime_policy.enable_auto_failover_on_poll);
    bool settled_queued_owner = false;
    if (runtime_queue_config_.enabled && batch->queue_token != 0 &&
        task_status.s != PENDING) {
        QueueOwnerId owner_id = 0;
        auto resolve_status = runtime_queue_->resolveOwner(
            batch->queue_token, public_task_id, owner_id);
        if (resolve_status.ok()) {
            CHECK_STATUS(finishQueuedOwner(owner_id, task_status.s));
            settled_queued_owner = true;
            CHECK_STATUS(refillDispatchWindow());
        }
    }

    // Record metrics when task transitions to terminal state
    if (!settled_queued_owner) {
        recordTaskCompletionMetrics(batch->task_list[poll_task_id], prev_status,
                                    task_status.s);
    }

    if (task_status.s == COMPLETED) {
        task_status.transferred_bytes =
            batch->task_list[public_task_id].public_length;
        CHECK_STATUS(maybeFireSubmitHooks(batch));
    }
    return Status::OK();
}

Status TransferEngineImpl::getTransferStatus(
    BatchID batch_id, std::vector<TransferStatus>& status_list) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id))
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    Batch* batch = (Batch*)(batch_id);
    status_list.clear();
    for (size_t task_id = 0; task_id < batch->task_list.size(); ++task_id) {
        TransferStatus task_status;
        CHECK_STATUS(getTransferStatus(batch_id, task_id, task_status));
        status_list.push_back(task_status);
    }
    return Status::OK();
}

Status TransferEngineImpl::getBatchStatus(BatchID batch_id,
                                          TransferStatus& overall_status,
                                          bool force_failover,
                                          bool* observed_failure) {
    if (!batch_id) return Status::InvalidArgument("Invalid batch ID" LOC_MARK);
    std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
    if (!isBatchAlive(batch_id))
        return Status::InvalidArgument("Batch is not alive" LOC_MARK);
    CHECK_STATUS(refillDispatchWindow());
    Batch* batch = (Batch*)(batch_id);
    // A poll can resubmit a task through failover and still return early;
    // until it reaches the end, nothing is known to be terminal.
    batch->all_terminal_tasks = 0;
    overall_status.s = PENDING;
    overall_status.transferred_bytes = 0;
    size_t success_tasks = 0;
    size_t failed_tasks = 0;
    size_t total_tasks = 0;
    TransferStatusEnum worst_failure = PENDING;
    auto isWorse = [](TransferStatusEnum cur, TransferStatusEnum best) {
        return transferStatusSeverity(cur) > transferStatusSeverity(best);
    };
    for (size_t task_id = 0; task_id < batch->task_list.size(); ++task_id) {
        auto& task = batch->task_list[task_id];
        if (task.derived) continue;  // This task is performed by other tasks
        total_tasks++;
        if (runtime_queue_config_.enabled && batch->queue_token != 0) {
            QueueOwnerId owner_id = 0;
            auto resolve_status = runtime_queue_->resolveOwner(
                batch->queue_token, task_id, owner_id);
            if (resolve_status.ok()) {
                TransferStatusEnum public_status = PENDING;
                CHECK_STATUS(runtime_queue_->getPublicStatus(
                    batch->queue_token, task_id, public_status));
                auto queued_it = queued_owners_.find(owner_id);
                if (public_status == PENDING) {
                    if (queued_it != queued_owners_.end() &&
                        !queued_it->second.in_dispatch_window) {
                        continue;
                    }
                }
                if (public_status == COMPLETED) {
                    success_tasks++;
                    overall_status.transferred_bytes += task.request.length;
                    continue;
                }
                if (public_status != PENDING) {
                    failed_tasks++;
                    if (isWorse(public_status, worst_failure))
                        worst_failure = public_status;
                    continue;
                }
            }
        }
        TransferStatus task_status;
        if (task.status != PENDING) {
            if (task.status == COMPLETED) {
                success_tasks++;
                overall_status.transferred_bytes += task.request.length;
            } else {
                failed_tasks++;
                if (isWorse(task.status, worst_failure))
                    worst_failure = task.status;
            }
            continue;
        }
        auto prev_status = task.status;
        CHECK_STATUS(pollTaskStatus(batch, task_id, task_status));
        updateTaskStatusAfterPoll(
            batch, task_id, task_status,
            force_failover || task.runtime_policy.enable_auto_failover_on_poll);
        bool settled_queued_owner = false;
        if (runtime_queue_config_.enabled && batch->queue_token != 0 &&
            task_status.s != PENDING) {
            QueueOwnerId owner_id = 0;
            auto resolve_status = runtime_queue_->resolveOwner(
                batch->queue_token, task_id, owner_id);
            if (resolve_status.ok()) {
                CHECK_STATUS(finishQueuedOwner(owner_id, task_status.s));
                settled_queued_owner = true;
                CHECK_STATUS(refillDispatchWindow());
            }
        }

        if (task_status.s == COMPLETED) {
            success_tasks++;
            overall_status.transferred_bytes += task_status.transferred_bytes;
        } else if (task_status.s != PENDING) {
            failed_tasks++;
            if (isWorse(task_status.s, worst_failure))
                worst_failure = task_status.s;
        }

        // Record metrics when task transitions to terminal state
        if (!settled_queued_owner) {
            recordTaskCompletionMetrics(batch->task_list[task_id], prev_status,
                                        task_status.s);
        }
    }
    if (observed_failure) *observed_failure = failed_tasks != 0;
    // Determine overall status: COMPLETED only when all succeed; FAILED only
    // when all tasks are terminal (no in-flight work) and at least one failed;
    // otherwise PENDING (some tasks still running).
    if (success_tasks == total_tasks) {
        overall_status.s = COMPLETED;
    } else if (success_tasks + failed_tasks == total_tasks) {
        overall_status.s = worst_failure;
    }
    // else: some tasks still PENDING → overall_status.s stays PENDING
    if (overall_status.s != PENDING)
        batch->all_terminal_tasks = batch->task_list.size();
    // A hook belongs to its own submit interval. Other intervals can still
    // be pending or failed without withholding this interval's notification.
    CHECK_STATUS(maybeFireSubmitHooks(batch));
    return Status::OK();
}

Status TransferEngineImpl::getTransferStatus(BatchID batch_id,
                                             TransferStatus& overall_status) {
    return getBatchStatus(batch_id, overall_status, false);
}

Status TransferEngineImpl::progressBatch(BatchID batch_id,
                                         TransferStatus& overall_status) {
    return getBatchStatus(batch_id, overall_status, true);
}

Status TransferEngineImpl::getNicLoadStats(
    std::vector<NicLoadStats>& stats) const {
    stats.clear();
    for (const auto& transport : transport_list_) {
        if (transport) {
            CHECK_STATUS(transport->getNicLoadStats(stats));
        }
    }
    return Status::OK();
}

void TransferEngineImpl::notifyBatchMaybeReady(BatchID batch_id,
                                               bool poll_until_terminal) {
    if (progress_worker_)
        progress_worker_->notifyBatchMaybeReady(batch_id, poll_until_terminal);
}

void TransferEngineImpl::notifyRuntimeQueueReady() {
    if (progress_worker_) progress_worker_->notifyRuntimeQueueReady();
}

std::chrono::microseconds nextPollDelay(uint64_t poll_count) {
    // Covers a fast completion, so short transfers usually finish before the
    // sleeping phase.
    constexpr uint64_t kHotPolls = 128;
    constexpr auto kMaxDelay = std::chrono::microseconds(200);
    if (poll_count < kHotPolls) return std::chrono::microseconds(0);
    const uint64_t shift = std::min<uint64_t>(poll_count - kHotPolls, 20);
    const auto delay = std::chrono::microseconds(uint64_t(1) << shift);
    return delay < kMaxDelay ? delay : kMaxDelay;
}

void waitBeforeNextPoll(uint64_t poll_count) {
    const auto delay = nextPollDelay(poll_count);
    if (delay.count() == 0)
        std::this_thread::yield();
    else
        std::this_thread::sleep_for(delay);
}

namespace {
// Frees the batch on every exit unless reset() already did. The wait loops
// below leave through CHECK_STATUS early returns that used to skip freeBatch()
// and leak the Batch slab with whatever SubBatches it held.
class BatchGuard {
   public:
    BatchGuard(TransferEngineImpl& engine, BatchID batch_id)
        : engine_(engine), batch_id_(batch_id) {}

    ~BatchGuard() {
        auto status = reset();
        if (!status.ok())
            LOG(WARNING) << "failed to free batch: " << status.ToString();
    }

    BatchGuard(const BatchGuard&) = delete;
    BatchGuard& operator=(const BatchGuard&) = delete;

    Status reset() {
        if (!batch_id_) return Status::OK();
        auto batch_id = batch_id_;
        batch_id_ = 0;
        return engine_.freeBatch(batch_id);
    }

   private:
    TransferEngineImpl& engine_;
    BatchID batch_id_;
};
}  // namespace

Status TransferEngineImpl::submitAndWaitTransfer(
    const std::vector<Request>& request_list) {
    auto batch_id = allocateBatch(request_list.size());
    if (!batch_id)
        return Status::TooManyRequests(
            "No free batch slot for a synchronous transfer" LOC_MARK);
    BatchGuard batch_guard(*this, batch_id);
    CHECK_STATUS(submitTransfer(batch_id, request_list));
    CHECK_STATUS(waitTransfer(batch_id));
    return batch_guard.reset();
}

Status TransferEngineImpl::waitBatchOnStream(BatchID batch_id, void* stream) {
    if (!stream) {
        return Status::InvalidArgument(
            "waitBatchOnStream requires a non-default stream" LOC_MARK);
    }
    Batch* batch = nullptr;
    CHECK_STATUS(retainBatch(batch_id, batch));
    BatchRef batch_ref(*this, batch);
    {
        std::lock_guard<std::recursive_mutex> lk(progressLockFor(batch_id));
        auto* b = batch_ref.get();
        if (b->free_requested) {
            return Status::InvalidArgument("Batch is being freed" LOC_MARK);
        }
        if (b->sealed_for_stream_wait) {
            return Status::InvalidArgument(
                "Batch is already sealed for stream wait" LOC_MARK);
        }
        if (b->task_list.empty()) {
            return Status::InvalidArgument(
                "Cannot wait on an empty batch" LOC_MARK);
        }
        if (runtime_queue_config_.enabled || b->queue_token != 0) {
            return Status::InvalidArgument(
                "waitBatchOnStream is not supported with runtime queue "
                "enabled" LOC_MARK);
        }
        for (const auto& task : b->task_list) {
            if (task.staging) {
                return Status::NotImplemented(
                    "waitBatchOnStream does not support staging "
                    "transfers" LOC_MARK);
            }
            if (task.failover_count > 0) {
                return Status::NotImplemented(
                    "waitBatchOnStream does not support failed-over "
                    "batches" LOC_MARK);
            }
            if (task.cancel_requested ||
                task.status == TransferStatusEnum::CANCELED) {
                return Status::InvalidArgument(
                    "Cannot wait on a canceled batch" LOC_MARK);
            }
            if (task.status == TransferStatusEnum::FAILED ||
                task.status == TransferStatusEnum::TIMEOUT) {
                return Status::InternalError(
                    "Cannot wait on a failed or timed-out batch" LOC_MARK);
            }
        }

        std::array<std::pair<Transport*, Transport::SubBatchRef>,
                   kSupportedTransportTypes>
            active{};
        size_t active_count = 0;
        for (int i = 0; i < kSupportedTransportTypes; ++i) {
            if (!b->sub_batch[i] || b->sub_batch[i]->size() == 0) continue;
            auto* transport = transport_list_[i].get();
            if (!transport) {
                return Status::NotImplemented(
                    "Transport does not support waitBatchOnStream" LOC_MARK);
            }
            CHECK_STATUS(
                transport->validateSubBatchStreamWait(b->sub_batch[i], stream));
            active[active_count++] = {transport, b->sub_batch[i]};
        }
        if (active_count == 0) {
            return Status::InvalidArgument(
                "Batch has no active transport sub-batches" LOC_MARK);
        }

        // Preflight passed for every active sub-batch. Seal before enqueueing
        // because even the first transport can enqueue waits before failing.
        b->sealed_for_stream_wait = true;
        for (auto& task : b->task_list) {
            task.suppress_failover = true;
        }
        for (size_t i = 0; i < active_count; ++i) {
            CHECK_STATUS(active[i].first->waitSubBatchOnStream(active[i].second,
                                                               stream));
        }
    }
    return batch_ref.release();
}

Status TransferEngineImpl::waitTransfer(
    BatchID batch_id, std::vector<TransferStatus>* status_list,
    uint64_t timeout_ms) {
    // A deadline beyond a year is treated as unbounded: converting a larger
    // unsigned value to the clock duration overflows.
    constexpr auto kMaxTimeout =
        std::chrono::milliseconds(std::chrono::hours(24 * 365));
    const auto deadline =
        timeout_ms > static_cast<uint64_t>(kMaxTimeout.count())
            ? std::chrono::steady_clock::time_point::max()
            : std::chrono::steady_clock::now() +
                  std::chrono::milliseconds(timeout_ms);
    const auto timed_out = [&] {
        return timeout_ms != 0 && std::chrono::steady_clock::now() >= deadline;
    };
    // A poll can outlast this deadline and complete the in-window request
    // before the loop below notices. Link the deadline first so the refill
    // that follows that completion cancels owners still in the queue.
    BoundedWait bounded_wait;
    struct WaitDeadlineGuard {
        TransferEngineImpl& engine;
        BoundedWait& wait;
        ~WaitDeadlineGuard() { engine.unlinkBoundedWait(wait); }
    };
    if (runtime_queue_config_.enabled && timeout_ms != 0 &&
        deadline != std::chrono::steady_clock::time_point::max()) {
        bounded_wait.batch_id = batch_id;
        bounded_wait.deadline = deadline;
        linkBoundedWait(bounded_wait);
    }
    [[maybe_unused]] WaitDeadlineGuard deadline_guard{*this, bounded_wait};

    TransferStatus overall_status{};
    for (uint64_t poll_count = 0;; ++poll_count) {
        CHECK_STATUS(progressBatch(batch_id, overall_status));
        if (overall_status.s != PENDING) break;
        if (!timed_out()) {
            waitBeforeNextPoll(poll_count);
            continue;
        }

        // Stop admitting more of this batch before looking at its tasks:
        // polling below frees dispatch window slots, and a refill would start
        // another owner of a batch that is being torn down.
        CHECK_STATUS(cancelQueuedOwners(batch_id));
        std::vector<TransferStatus> task_status;
        CHECK_STATUS(getTransferStatus(batch_id, task_status));
        for (size_t task_id = 0; task_id < task_status.size(); ++task_id)
            if (task_status[task_id].s == PENDING)
                (void)cancelTransfer(batch_id, task_id);
        CHECK_STATUS(refillDispatchWindow());
        if (!status_list)
            return Status::TimedOut("waitTransfer timed out" LOC_MARK);
        return getTransferStatus(batch_id, *status_list);
    }

    if (status_list) return getTransferStatus(batch_id, *status_list);
    if (overall_status.s == COMPLETED) return Status::OK();
    // progressBatch can finish the in-window request after the deadline and
    // refill then cancels the last queued owner. overall_status leaves
    // PENDING there, so the loop never reaches the timed_out() branch
    // above. Keep TimedOut for callers that did not ask for a status list.
    if (timeout_ms != 0 && timed_out())
        return Status::TimedOut("waitTransfer timed out" LOC_MARK);
    return Status::InternalError("Transfer via stage buffer failed" LOC_MARK);
}

Status TransferEngineImpl::waitTransferCompletion(BatchID batch_id) {
    BatchGuard batch_guard(*this, batch_id);
    auto status = waitTransfer(batch_id);
    (void)batch_guard.reset();
    return status;
}

uint64_t TransferEngineImpl::lockStageBuffer(const std::string& location) {
    uint64_t addr = 0;
    auto status = staging_proxy_->pinStageBuffer(location, addr);
    // A full pool is transient: a peer pinning remotely backs off and retries.
    if (!status.ok() && !status.IsTooManyRequests())
        LOG(ERROR) << status.ToString();
    return addr;
}

Status TransferEngineImpl::unlockStageBuffer(uint64_t addr) {
    return staging_proxy_->unpinStageBuffer(addr);
}

void TransferEngineImpl::recordTaskCompletionMetrics(
    TaskInfo& task, TransferStatusEnum prev_status,
    TransferStatusEnum new_status) {
#if TENT_METRICS_ENABLED
    if (prev_status == PENDING && new_status != PENDING && !task.derived) {
        if (task.start_time.time_since_epoch().count() == 0 &&
            !task.logical_observability_active &&
            !task.attempt_observability_active) {
            task.attempt_active = false;
            task.start_time = std::chrono::steady_clock::time_point{};
            return;
        }
        // Queue settlement can observe a task that a submit-stage exhaustion
        // path already recorded. The first terminal observation consumes the
        // pairing tokens and clears start_time; treat that existing lifecycle
        // state as the idempotency guard for all metric families.
        auto end_time = std::chrono::steady_clock::now();
        // Close the physical attempt only after the task has transitioned to
        // its terminal state. Consume each pairing token before observing so
        // metrics can never affect transfer control flow or be emitted twice.
        finishTransportAttempt(task, new_status, end_time);
        if (task.logical_observability_active) {
            task.logical_observability_active = false;
            TentMetrics::instance().recordLogicalRequestFinished(
                task.request.opcode, new_status);
        }
        // Failure reason: task.failure_stage marks where the first failure
        // originated (0 = submit, 1 = poll), set at the failure site — a
        // poll-observed failure stays "poll" even when the failover resubmit
        // is synchronously rejected. TIMEOUT/CANCELED come from the status
        // itself and were previously not recorded anywhere.
        if (new_status == FAILED || new_status == TIMEOUT ||
            new_status == CANCELED) {
            TentMetrics::TaskFailureReason reason;
            if (new_status == TIMEOUT) {
                reason = TentMetrics::TaskFailureReason::Timeout;
            } else if (new_status == CANCELED) {
                reason = TentMetrics::TaskFailureReason::Canceled;
            } else if (task.failure_stage == 0) {
                reason = TentMetrics::TaskFailureReason::Submit;
            } else if (task.failure_stage == 1) {
                reason = TentMetrics::TaskFailureReason::Poll;
            } else {
                // Unmarked path: an attempt still in flight means the
                // failure was observed by polling.
                reason = task.attempt_active
                             ? TentMetrics::TaskFailureReason::Poll
                             : TentMetrics::TaskFailureReason::Submit;
            }
            // Prefer the attempt transport: task.type may already be UNSPEC
            // after a submit-stage failure.
            TransportType failure_tp =
                task.attempt_type != UNSPEC ? task.attempt_type : task.type;
            TentMetrics::instance().recordTaskFailure(failure_tp, reason);
        }
        auto start_time = task.start_time;
        if (start_time.time_since_epoch().count() > 0) {
            double latency_seconds =
                std::chrono::duration<double>(end_time - start_time).count();
            if (new_status == COMPLETED) {
                if (task.request.opcode == Request::READ) {
                    TentMetrics::instance().recordReadCompleted(
                        task.type, task.request.length, latency_seconds);
                } else {
                    TentMetrics::instance().recordWriteCompleted(
                        task.type, task.request.length, latency_seconds);
                }
                // Causal chain stage decomposition. These stage metrics stay
                // attributed to the final (task.type) transport and measure the
                // full request span for backward compatibility; per-attempt and
                // initial-transport breakdowns live in the additive
                // tent_transport_attempt_* metrics instead.
                if (task.dispatch_time.time_since_epoch().count() > 0) {
                    double queue_wait_us =
                        std::chrono::duration<double, std::micro>(
                            task.dispatch_time - start_time)
                            .count();
                    TENT_RECORD_STAGE_LATENCY(TentMetrics::Stage::QueueWait,
                                              task.type, queue_wait_us);
                    if (task.post_time.time_since_epoch().count() > 0) {
                        double dispatch_us =
                            std::chrono::duration<double, std::micro>(
                                task.post_time - task.dispatch_time)
                                .count();
                        double transport_us =
                            std::chrono::duration<double, std::micro>(
                                end_time - task.post_time)
                                .count();
                        TENT_RECORD_STAGE_LATENCY(TentMetrics::Stage::Dispatch,
                                                  task.type, dispatch_us);
                        TENT_RECORD_STAGE_LATENCY(TentMetrics::Stage::Transport,
                                                  task.type, transport_us);
                    }
                }
            } else if (new_status == FAILED) {
                // A task whose type is UNSPEC (no candidate ever resolved,
                // or a legacy submit-stage failure clobbered it) has lost its
                // transport attribution; fall back to the last physical
                // attempt's transport so terminal failures are not
                // mislabeled "unspec".
                const auto attributed_type =
                    task.type != UNSPEC ? task.type : task.attempt_type;
                if (task.request.opcode == Request::READ) {
                    TentMetrics::instance().recordReadFailed(attributed_type);
                } else {
                    TentMetrics::instance().recordWriteFailed(attributed_type);
                }
            }
            // Observability only (RFC #2519): deadline feasibility. The
            // infeasible-at-submit case (deadline already in the past when
            // the transfer was submitted) is independent of whether the
            // transfer ultimately completed or failed, so it is recorded for
            // both outcomes. The feasible MLU ratio requires the actual
            // transfer latency, so it is only recorded on COMPLETED.
            // Staged hops carry their request's deadline; skip them.
            if (task.request.deadline_ns != 0 && !task.staged_route) {
                uint64_t start_ns = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        start_time.time_since_epoch())
                        .count());
                if (task.request.deadline_ns > start_ns) {
                    if (new_status == COMPLETED) {
                        double window_seconds =
                            (task.request.deadline_ns - start_ns) / 1e9;
                        TentMetrics::instance().recordDeadlineMLU(
                            task.type, latency_seconds / window_seconds);
                    }
                } else {
                    // Deadline already in the past at submit: infeasible.
                    // Recorded into a dedicated counter so it does not
                    // pollute the MLU histogram with a sentinel value.
                    TentMetrics::instance().recordDeadlineInfeasible(task.type);
                }
            }
            // Reset start_time to prevent duplicate recording
            task.start_time = std::chrono::steady_clock::time_point{};
        }
    }
#endif  // TENT_METRICS_ENABLED
}

void TransferEngineImpl::startLogicalRequestObservability(TaskInfo& task) {
#if TENT_METRICS_ENABLED
    if (task.derived || task.logical_observability_active ||
        !TentMetrics::isEnabled()) {
        return;
    }
    task.logical_observability_active =
        TentMetrics::instance().recordLogicalRequestStarted(
            task.request.opcode);
#else
    (void)task;
#endif
}

void TransferEngineImpl::startTransportAttempt(
    TaskInfo& task, TransportType type,
    std::chrono::steady_clock::time_point post_time) {
    if (task.derived) return;
    if (task.post_time.time_since_epoch().count() == 0) {
        task.post_time = post_time;
    }
    task.attempt_post_time = post_time;
    // Capture the transport now so the attempt is attributed correctly even if
    // task.type is overwritten by failover before finishTransportAttempt().
    task.attempt_type = type;
    task.attempt_active = true;
#if TENT_METRICS_ENABLED
    if (TentMetrics::isEnabled()) {
        task.attempt_observability_active =
            TentMetrics::instance().recordTransportAttemptStarted(
                type, task.request.opcode);
    } else {
        task.attempt_observability_active = false;
    }
#else
    (void)type;
#endif
}

void TransferEngineImpl::finishTransportAttempt(
    TaskInfo& task, TransferStatusEnum status,
    std::chrono::steady_clock::time_point end_time) {
    if (!task.attempt_active) return;
    task.attempt_active = false;
#if TENT_METRICS_ENABLED
    if (!task.attempt_observability_active) return;
    task.attempt_observability_active = false;
    auto post_time = task.attempt_post_time;
    double latency_us = -1.0;
    if (post_time.time_since_epoch().count() > 0) {
        if (end_time.time_since_epoch().count() == 0) {
            end_time = std::chrono::steady_clock::now();
        }
        latency_us =
            std::chrono::duration<double, std::micro>(end_time - post_time)
                .count();
    }
    TentMetrics::instance().recordTransportAttemptFinished(
        task.attempt_type, task.request.opcode, status, latency_us);
#else
    (void)status;
    (void)end_time;
#endif
}

}  // namespace tent
}  // namespace mooncake
