#include "master_admin_service.h"

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <map>
#include <sstream>
#include <string_view>
#include <utility>
#include <vector>

#include <asio/executor_work_guard.hpp>
#include <asio/ip/address.hpp>
#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/reflection/user_reflect_macro.hpp>
#include <ylt/struct_json/json_reader.h>
#include <ylt/struct_json/json_writer.h>
#include <ylt/util/tl/expected.hpp>

#include "allocator.h"
#include "ha_metric_manager.h"
#include "http_body_limit.h"
#include "master_metric_manager.h"
#include "rpc_service.h"
#include "types.h"
#include "version.h"

namespace mooncake {

const uint64_t kMetricReportIntervalSeconds = 10;

namespace {

constexpr const char* kAdminTokenEnv = "MC_MASTER_ADMIN_TOKEN";
constexpr const char* kAdminAllowInsecureEnv = "MC_MASTER_ADMIN_ALLOW_INSECURE";

std::string ReadEnvString(const char* name) {
    const char* value = std::getenv(name);
    return value ? std::string(value) : std::string();
}

bool ReadEnvFlag(const char* name) {
    std::string value = ReadEnvString(name);
    std::transform(value.begin(), value.end(), value.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return value == "1" || value == "true" || value == "yes";
}

bool ConstantTimeEquals(std::string_view a, std::string_view b) {
    // Iterate over the expected secret (b) regardless of the presented length
    // so timing does not reveal a matching prefix.
    unsigned char diff = a.size() == b.size() ? 0 : 1;
    for (size_t i = 0; i < b.size(); ++i) {
        const unsigned char lhs =
            i < a.size() ? static_cast<unsigned char>(a[i]) : 0;
        diff |= lhs ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
}

bool IsLoopbackHost(const std::string& host) {
    std::error_code ec;
    auto address = asio::ip::make_address(host, ec);
    return !ec && address.is_loopback();
}

std::string AppendMetricSections(std::string primary, std::string secondary) {
    if (!primary.empty() && primary.back() != '\n') {
        primary.push_back('\n');
    }
    primary += secondary;
    return primary;
}

struct HttpErrorResponse {
    bool success{false};
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpErrorResponse, success, error_code, error_message);

struct HttpSimpleErrorResponse {
    bool success{false};
    std::string error;
};
YLT_REFL(HttpSimpleErrorResponse, success, error);

template <typename T>
void WriteJsonResponse(coro_http::coro_http_response& resp,
                       coro_http::status_type status, const T& payload) {
    std::string json;
    struct_json::to_json(payload, json);
    resp.add_header("Content-Type", "application/json; charset=utf-8");
    resp.set_status_and_content(status, std::move(json));
}

template <typename T>
std::string EnumToString(const T& value) {
    std::ostringstream oss;
    oss << value;
    return oss.str();
}

coro_http::status_type ErrorCodeToHttpStatus(ErrorCode error) {
    switch (error) {
        case ErrorCode::INVALID_PARAMS:
            return coro_http::status_type::bad_request;
        case ErrorCode::JOB_NOT_FOUND:
        case ErrorCode::SEGMENT_NOT_FOUND:
        case ErrorCode::OBJECT_NOT_FOUND:
        case ErrorCode::TENANT_NOT_REGISTERED:
            return coro_http::status_type::not_found;
        case ErrorCode::UNAVAILABLE_IN_CURRENT_MODE:
        case ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS:
        case ErrorCode::TENANT_NOT_EMPTY:
            return coro_http::status_type::conflict;
        default:
            return coro_http::status_type::internal_server_error;
    }
}

void WriteErrorResponse(coro_http::coro_http_response& resp,
                        coro_http::status_type status, ErrorCode error,
                        std::string message = {}) {
    HttpErrorResponse payload;
    payload.error_code = toInt(error);
    payload.error_message =
        message.empty() ? toString(error) : std::move(message);
    WriteJsonResponse(resp, status, payload);
}

void WriteSimpleErrorResponse(coro_http::coro_http_response& resp,
                              coro_http::status_type status,
                              std::string error) {
    HttpSimpleErrorResponse payload;
    payload.error = std::move(error);
    WriteJsonResponse(resp, status, payload);
}

void SetServiceUnavailable(coro_http::coro_http_response& resp,
                           std::string message) {
    WriteErrorResponse(resp, coro_http::status_type::service_unavailable,
                       ErrorCode::UNAVAILABLE_IN_CURRENT_MODE,
                       std::move(message));
}

tl::expected<UUID, ErrorCode> ParseJobId(std::string_view job_id_view) {
    if (job_id_view.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    UUID job_id;
    if (!StringToUuid(std::string(job_id_view), job_id)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    return job_id;
}

std::string EscapeJson(std::string_view input) {
    std::string escaped;
    escaped.reserve(input.size());
    for (char ch : input) {
        switch (ch) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            case '\t':
                escaped += "\\t";
                break;
            default:
                escaped.push_back(ch);
                break;
        }
    }
    return escaped;
}

std::string EscapePrometheusLabel(std::string_view input) {
    std::string escaped;
    escaped.reserve(input.size());
    for (char ch : input) {
        switch (ch) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            default:
                escaped.push_back(ch);
                break;
        }
    }
    return escaped;
}

struct HttpDfsShardCountResponse {
    bool success{true};
    int shard_count{0};
};
YLT_REFL(HttpDfsShardCountResponse, success, shard_count);

struct HttpTenantQuotaSnapshot {
    std::string tenant_id;
    uint64_t requested_quota_bytes{0};
    uint64_t effective_quota_bytes{0};
    uint64_t charged_bytes{0};
    bool admission_closed{true};
    bool over_quota{false};
    bool has_explicit_policy{false};
};
YLT_REFL(HttpTenantQuotaSnapshot, tenant_id, requested_quota_bytes,
         effective_quota_bytes, charged_bytes, admission_closed, over_quota,
         has_explicit_policy);

HttpTenantQuotaSnapshot ToHttpTenantQuotaSnapshot(
    const TenantQuotaSnapshot& snapshot) {
    return HttpTenantQuotaSnapshot{
        .tenant_id = snapshot.tenant_id.value(),
        .requested_quota_bytes = snapshot.requested_quota_bytes,
        .effective_quota_bytes = snapshot.effective_quota_bytes,
        .charged_bytes = snapshot.charged_bytes,
        .admission_closed = snapshot.admission_closed,
        .over_quota = snapshot.over_quota,
        .has_explicit_policy = snapshot.has_explicit_policy,
    };
}

struct HttpTenantQuotaListResponse {
    bool success{true};
    std::vector<HttpTenantQuotaSnapshot> data;
};
YLT_REFL(HttpTenantQuotaListResponse, success, data);

struct HttpTenantQuotaResponse {
    bool success{true};
    HttpTenantQuotaSnapshot data;
};
YLT_REFL(HttpTenantQuotaResponse, success, data);

struct HttpTenantQuotaDeleteResponse {
    bool success{true};
    std::optional<HttpTenantQuotaSnapshot> data;
};
YLT_REFL(HttpTenantQuotaDeleteResponse, success, data);

struct HttpTenantQuotaPolicyRequest {
    uint64_t requested_quota_bytes{0};
};
YLT_REFL(HttpTenantQuotaPolicyRequest, requested_quota_bytes);

tl::expected<std::string, ErrorCode> ParseAdminTenantId(
    coro_http::coro_http_request& req) {
    auto tenant_id_view = req.get_decode_query_value("tenant_id");
    if (tenant_id_view.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId tenant_id{std::string(tenant_id_view)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tenant_id.value();
}

tl::expected<HttpTenantQuotaPolicyRequest, std::string> ParseQuotaPolicyBody(
    coro_http::coro_http_request& req) {
    HttpTenantQuotaPolicyRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        return tl::make_unexpected(std::string("Invalid JSON body: ") +
                                   e.what());
    }
    return request;
}

}  // namespace

MasterAdminServer::MasterAdminServer(uint16_t http_port,
                                     bool enable_metric_reporting,
                                     std::string http_host)
    : http_port_(http_port),
      http_host_(std::move(http_host)),
      enable_metric_reporting_(enable_metric_reporting),
      admin_token_(ReadEnvString(kAdminTokenEnv)),
      allow_insecure_key_inspection_(ReadEnvFlag(kAdminAllowInsecureEnv)),
      http_server_(4, http_port, http_host_) {
    // Copied onto each connection at accept time.
    http_server_.set_max_http_body_size(kMaxHttpBodyBytes);
}

MasterAdminServer::~MasterAdminServer() { Stop(); }

bool MasterAdminServer::Start() {
    if (started_.load()) {
        return true;
    }

    RegisterHandler();

    auto ec = http_server_.async_start();
    if (ec.hasResult()) {
        LOG(ERROR) << "Failed to start master admin server on " << http_host_
                   << ":" << http_port_ << ": " << ec.value().message();
        return false;
    }

    started_.store(true);
    if (enable_metric_reporting_) {
        metric_report_timer_ = metric_report_scheduler_.CreateTimer(
            [this](TimerScheduler::Timer& self) {
                RefreshStorageMetrics();
                const auto snapshot = SnapshotState();
                std::ostringstream log_stream;
                log_stream << "Master Admin Metrics: role="
                           << ha::MasterRuntimeRoleToString(snapshot.state)
                           << ", state="
                           << ha::MasterRuntimeStateToString(snapshot.state)
                           << ", service_ready="
                           << (snapshot.service_available ? "true" : "false")
                           << ", master={"
                           << MasterMetricManager::instance()
                                  .get_summary_string_and_update_snapshot()
                           << "}"
                           << ", ha={"
                           << HAMetricManager::instance().get_summary_string()
                           << "}";
                if (snapshot.leader_view.has_value()) {
                    log_stream
                        << ", leader=" << snapshot.leader_view->leader_address
                        << ", view_version="
                        << snapshot.leader_view->view_version;
                }
                LOG(INFO) << log_stream.str();
                self.Enable(std::chrono::seconds(kMetricReportIntervalSeconds));
            });
        metric_report_timer_->Enable();
        metric_report_scheduler_.Start();
    }

    LOG(INFO) << "Master admin server started on port " << http_server_.port();
    if (admin_token_.empty() && !IsLoopbackHost(http_host_)) {
        if (allow_insecure_key_inspection_) {
            LOG(WARNING) << "Master admin server is bound to " << http_host_
                         << " with " << kAdminAllowInsecureEnv
                         << " set: /get_all_keys, /query_key and "
                            "/batch_query_keys are served without "
                            "authentication to any peer. Set "
                         << kAdminTokenEnv << " to require a bearer token.";
        } else {
            LOG(WARNING) << "Master admin server is bound to " << http_host_
                         << " with no " << kAdminTokenEnv
                         << ": /get_all_keys, /query_key and "
                            "/batch_query_keys only answer loopback clients. "
                            "Set "
                         << kAdminTokenEnv
                         << " to allow authenticated remote access.";
        }
    }
    return true;
}

bool MasterAdminServer::IsLoopbackRemoteAddress(
    std::string_view remote_address) {
    // coro_http formats the peer as "<ip>:<port>" without IPv6 brackets.
    const auto colon = remote_address.rfind(':');
    if (colon == std::string_view::npos || colon == 0) {
        return false;
    }
    std::error_code ec;
    auto address = asio::ip::make_address(
        std::string(remote_address.substr(0, colon)), ec);
    if (ec) {
        return false;
    }
    if (address.is_v6() && address.to_v6().is_v4_mapped()) {
        return asio::ip::make_address_v4(asio::ip::v4_mapped, address.to_v6())
            .is_loopback();
    }
    return address.is_loopback();
}

bool MasterAdminServer::AuthorizeKeyInspection(
    coro_http::coro_http_request& req,
    coro_http::coro_http_response& resp) const {
    if (!admin_token_.empty()) {
        std::string_view header = req.get_header_value("Authorization");
        constexpr std::string_view kBearer = "bearer ";
        bool ok = false;
        if (header.size() > kBearer.size()) {
            bool scheme_matches = true;
            for (size_t i = 0; i < kBearer.size(); ++i) {
                if (std::tolower(static_cast<unsigned char>(header[i])) !=
                    kBearer[i]) {
                    scheme_matches = false;
                    break;
                }
            }
            ok =
                scheme_matches &&
                ConstantTimeEquals(header.substr(kBearer.size()), admin_token_);
        }
        if (!ok) {
            resp.add_header("WWW-Authenticate", "Bearer");
            WriteSimpleErrorResponse(resp, coro_http::status_type::unauthorized,
                                     "missing or invalid admin bearer token");
        }
        return ok;
    }
    if (allow_insecure_key_inspection_) {
        return true;
    }
    auto* conn = req.get_conn();
    if (conn != nullptr && IsLoopbackRemoteAddress(conn->remote_address())) {
        return true;
    }
    WriteSimpleErrorResponse(
        resp, coro_http::status_type::forbidden,
        std::string("key inspection is restricted to loopback clients; set ") +
            kAdminTokenEnv + " on the master and send it as a bearer token");
    return false;
}

void MasterAdminServer::Stop() {
    SetServiceDelegate(nullptr);
    if (started_.exchange(false)) {
        http_server_.stop();
    }
    metric_report_scheduler_.Stop();
    metric_report_timer_.reset();
    std::function<ha::MasterRuntimeState()> prev_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        prev_provider = std::move(runtime_state_provider_);
        runtime_state_provider_ = {};
    }
    WaitForActiveServiceRequests();
}

void MasterAdminServer::WaitForActiveServiceRequests() {
    std::unique_lock<std::mutex> lock(state_mutex_);
    active_service_cv_.wait(lock,
                            [this] { return active_service_users_ == 0; });
}

void MasterAdminServer::SetRuntimeState(ha::MasterRuntimeState state) {
    std::function<ha::MasterRuntimeState()> prev_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        prev_provider = std::move(runtime_state_provider_);
        runtime_state_provider_ = {};
        state_ = state;
    }
}

void MasterAdminServer::SetRuntimeStateProvider(
    std::function<ha::MasterRuntimeState()> provider) {
    std::function<ha::MasterRuntimeState()> prev_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        prev_provider = std::move(runtime_state_provider_);
        runtime_state_provider_ = std::move(provider);
    }
}

void MasterAdminServer::SetObservedLeader(
    const std::optional<ha::MasterView>& leader_view) {
    std::lock_guard<std::mutex> lock(state_mutex_);
    leader_view_ = leader_view;
}

void MasterAdminServer::SetServiceDelegate(
    std::shared_ptr<WrappedMasterService> service) {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    bool clear_storage_metrics = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        service_ = std::move(service);
        if (!service_) {
            service_available_ = false;
        }
        clear_storage_metrics = !service_available_;
    }
    if (clear_storage_metrics) {
        MasterMetricManager::instance().project_storage_usage({});
    }
}

void MasterAdminServer::SetServiceAvailable(bool available) {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    bool service_available = false;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        service_available_ = available && service_ != nullptr;
        service_available = service_available_;
    }
    if (!service_available) {
        MasterMetricManager::instance().project_storage_usage({});
    }
}

MasterAdminServer::RuntimeSnapshot MasterAdminServer::SnapshotState() const {
    RuntimeSnapshot snapshot;
    std::function<ha::MasterRuntimeState()> state_provider;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        snapshot = RuntimeSnapshot{
            .state = state_,
            .leader_view = leader_view_,
            .service_available = service_available_,
        };
        state_provider = runtime_state_provider_;
    }
    if (state_provider) {
        snapshot.state = state_provider();
    }
    return snapshot;
}

std::string MasterAdminServer::BuildMetricsText() const {
    RefreshStorageMetrics();
    std::string metrics = AppendMetricSections(
        MasterMetricManager::instance().serialize_metrics(),
        HAMetricManager::instance().serialize_metrics());
    auto tenant_metrics = BuildTenantQuotaMetricsText();
    if (tenant_metrics.empty()) {
        return metrics;
    }
    return AppendMetricSections(std::move(metrics), std::move(tenant_metrics));
}

std::string MasterAdminServer::BuildTenantQuotaMetricsText() const {
    auto lease = AcquireActiveService();
    if (!lease) {
        return "";
    }
    auto snapshots_result = lease->ListTenantQuotaSnapshots();
    auto capacity_result = lease->GetTenantQuotaAllocatableCapacityBytes();
    if (!snapshots_result || !capacity_result) {
        return "";
    }

    const auto& snapshots = snapshots_result.value();
    uint64_t requested_sum = 0;
    uint64_t effective_sum = 0;
    std::ostringstream tenant_metrics;
    tenant_metrics
        << "# HELP mooncake_tenant_quota_requested_bytes Requested tenant "
           "quota policy in bytes\n"
        << "# TYPE mooncake_tenant_quota_requested_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_effective_bytes Effective tenant "
           "quota in bytes\n"
        << "# TYPE mooncake_tenant_quota_effective_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_charged_bytes Tenant quota charge in "
           "bytes\n"
        << "# TYPE mooncake_tenant_quota_charged_bytes gauge\n"
        << "# HELP mooncake_tenant_quota_admission_closed Tenant quota "
           "admission-closed flag\n"
        << "# TYPE mooncake_tenant_quota_admission_closed gauge\n"
        << "# HELP mooncake_tenant_quota_over_quota Tenant over-quota flag\n"
        << "# TYPE mooncake_tenant_quota_over_quota gauge\n"
        << "# HELP mooncake_tenant_quota_explicit_policy Tenant explicit "
           "policy flag\n"
        << "# TYPE mooncake_tenant_quota_explicit_policy gauge\n";
    for (const auto& snapshot : snapshots) {
        requested_sum += snapshot.requested_quota_bytes;
        effective_sum += snapshot.effective_quota_bytes;
        const auto tenant = EscapePrometheusLabel(snapshot.tenant_id.value());
        tenant_metrics << "mooncake_tenant_quota_requested_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.requested_quota_bytes
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_effective_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.effective_quota_bytes
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_charged_bytes{tenant_id=\""
                       << tenant << "\"} " << snapshot.charged_bytes << "\n";
        tenant_metrics << "mooncake_tenant_quota_admission_closed{tenant_id=\""
                       << tenant << "\"} "
                       << (snapshot.admission_closed ? 1 : 0) << "\n";
        tenant_metrics << "mooncake_tenant_quota_over_quota{tenant_id=\""
                       << tenant << "\"} " << (snapshot.over_quota ? 1 : 0)
                       << "\n";
        tenant_metrics << "mooncake_tenant_quota_explicit_policy{tenant_id=\""
                       << tenant << "\"} "
                       << (snapshot.has_explicit_policy ? 1 : 0) << "\n";
    }
    tenant_metrics
        << "# HELP mooncake_tenant_quota_allocatable_capacity_bytes Global "
           "tenant quota allocatable capacity in bytes\n"
        << "# TYPE mooncake_tenant_quota_allocatable_capacity_bytes gauge\n"
        << "mooncake_tenant_quota_allocatable_capacity_bytes "
        << capacity_result.value() << "\n"
        << "# HELP mooncake_tenant_quota_requested_bytes_sum Global requested "
           "tenant quota sum in bytes\n"
        << "# TYPE mooncake_tenant_quota_requested_bytes_sum gauge\n"
        << "mooncake_tenant_quota_requested_bytes_sum " << requested_sum << "\n"
        << "# HELP mooncake_tenant_quota_effective_bytes_sum Global effective "
           "tenant quota sum in bytes\n"
        << "# TYPE mooncake_tenant_quota_effective_bytes_sum gauge\n"
        << "mooncake_tenant_quota_effective_bytes_sum " << effective_sum
        << "\n";

    return tenant_metrics.str();
}

std::string MasterAdminServer::BuildMetricsSummaryText() const {
    RefreshStorageMetrics();
    const auto snapshot = SnapshotState();
    std::ostringstream oss;
    oss << "role=" << ha::MasterRuntimeRoleToString(snapshot.state)
        << ", state=" << ha::MasterRuntimeStateToString(snapshot.state)
        << ", service_ready=" << (snapshot.service_available ? "true" : "false")
        << ", master={" << MasterMetricManager::instance().get_summary_string()
        << "}, ha={" << HAMetricManager::instance().get_summary_string() << "}";
    if (snapshot.leader_view.has_value()) {
        oss << ", leader=" << snapshot.leader_view->leader_address
            << ", view_version=" << snapshot.leader_view->view_version;
    }
    return oss.str();
}

struct HttpHealthResponse {
    std::string status;
    std::string role;
    std::string ha_state;
    bool service_ready{false};
    std::optional<std::string> leader_address;
    std::optional<uint64_t> view_version;
};
YLT_REFL(HttpHealthResponse, status, role, ha_state, service_ready,
         leader_address, view_version);

void MasterAdminServer::HandleHealth(coro_http::coro_http_request&,
                                     coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    HttpHealthResponse payload;
    payload.status = "ok";
    payload.role = ha::MasterRuntimeRoleToString(snapshot.state);
    payload.ha_state = ha::MasterRuntimeStateToString(snapshot.state);
    payload.service_ready = snapshot.service_available;
    if (snapshot.leader_view.has_value()) {
        payload.leader_address = snapshot.leader_view->leader_address;
        payload.view_version = snapshot.leader_view->view_version;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok, payload);
}

struct HttpVersionResponse {
    std::string version;
    std::string display_version;
};
YLT_REFL(HttpVersionResponse, version, display_version);

void MasterAdminServer::HandleVersion(coro_http::coro_http_request&,
                                      coro_http::coro_http_response& resp) {
    WriteJsonResponse(
        resp, coro_http::status_type::ok,
        HttpVersionResponse{.version = GetMooncakeStoreVersion(),
                            .display_version = MOONCAKE_DISPLAY_VERSION});
}

struct HttpLeaderResponse {
    bool present{false};
    std::optional<std::string> leader_address;
    std::optional<uint64_t> view_version;
};
YLT_REFL(HttpLeaderResponse, present, leader_address, view_version);

void MasterAdminServer::HandleLeader(coro_http::coro_http_request&,
                                     coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    HttpLeaderResponse payload;
    payload.present = snapshot.leader_view.has_value();
    if (snapshot.leader_view.has_value()) {
        payload.leader_address = snapshot.leader_view->leader_address;
        payload.view_version = snapshot.leader_view->view_version;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok, payload);
}

std::shared_ptr<WrappedMasterService> MasterAdminServer::AcquireActiveService()
    const {
    std::shared_ptr<WrappedMasterService> service;
    {
        std::lock_guard<std::mutex> lock(state_mutex_);
        if (!service_available_ || !service_) {
            return {};
        }
        service = service_;
        ++active_service_users_;
    }
    // Per [util.smartptr.shared.const], if control-block allocation throws,
    // the deleter is still invoked before propagating, keeping
    // active_service_users_ balanced.
    WrappedMasterService* raw = service.get();
    return std::shared_ptr<WrappedMasterService>(
        raw, [this, owner = std::move(service)](
                 WrappedMasterService*) mutable noexcept {
            owner.reset();
            ReleaseActiveServiceUser();
        });
}

void MasterAdminServer::ReleaseActiveServiceUser() const noexcept {
    std::lock_guard<std::mutex> lock(state_mutex_);
    if (active_service_users_ > 0) {
        --active_service_users_;
    }
    if (active_service_users_ == 0) {
        active_service_cv_.notify_all();
    }
}

void MasterAdminServer::RefreshStorageMetrics() const {
    std::lock_guard<std::mutex> refresh_lock(storage_metrics_refresh_mutex_);
    const auto service = AcquireActiveService();
    const auto storage = service ? service->GetStorageUsageSnapshot()
                                 : TieredStorageUsageSnapshot{};
    MasterMetricManager::instance().project_storage_usage(storage);
}

template <typename Handler>
void MasterAdminServer::WithActiveService(coro_http::coro_http_response& resp,
                                          Handler&& handler) const {
    auto service = AcquireActiveService();
    if (!service) {
        SetServiceUnavailable(resp, "service plane is not active");
        return;
    }
    std::forward<Handler>(handler)(std::move(service));
}

void MasterAdminServer::HandleMetrics(coro_http::coro_http_request&,
                                      coro_http::coro_http_response& resp) {
    resp.add_header("Content-Type", "text/plain; version=0.0.4");
    resp.set_status_and_content(coro_http::status_type::ok, BuildMetricsText());
}

void MasterAdminServer::HandleMetricsSummary(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    resp.add_header("Content-Type", "text/plain; version=0.0.4");
    resp.set_status_and_content(coro_http::status_type::ok,
                                BuildMetricsSummaryText());
}

void MasterAdminServer::HandleRole(coro_http::coro_http_request&,
                                   coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    resp.add_header("Content-Type", "text/plain; charset=utf-8");
    resp.set_status_and_content(coro_http::status_type::ok,
                                ha::MasterRuntimeRoleToString(snapshot.state));
}

void MasterAdminServer::HandleHaStatus(coro_http::coro_http_request&,
                                       coro_http::coro_http_response& resp) {
    const auto snapshot = SnapshotState();
    resp.add_header("Content-Type", "text/plain; charset=utf-8");
    resp.set_status_and_content(coro_http::status_type::ok,
                                ha::MasterRuntimeStateToString(snapshot.state));
}

struct HttpKvEventsStatusResponse {
    bool enabled{false};
    uint64_t published_batches{0};
    uint64_t published_events{0};
    uint64_t dropped_events{0};
    uint64_t skipped_keyless_events{0};
};
YLT_REFL(HttpKvEventsStatusResponse, enabled, published_batches,
         published_events, dropped_events, skipped_keyless_events);

void MasterAdminServer::HandleKvEventsStatus(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(
        resp, [&](const std::shared_ptr<WrappedMasterService>& service) {
            const auto stats = service->GetKvEventStats();
            HttpKvEventsStatusResponse payload;
            payload.enabled = service->KvEventsEnabled();
            payload.published_batches = stats.published_batches;
            payload.published_events = stats.published_events;
            payload.dropped_events = stats.dropped_events;
            payload.skipped_keyless_events = stats.skipped_keyless_events;
            WriteJsonResponse(resp, coro_http::status_type::ok, payload);
        });
}

void MasterAdminServer::HandleQueryKey(coro_http::coro_http_request& req,
                                       coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto key = req.get_query_value("key");
        auto get_result =
            service->GetReplicaListForAdmin(std::string(key), "default");
        resp.add_header("Content-Type", "application/json; charset=utf-8");
        if (get_result) {
            std::string ss = "{\"success\":true,\"data\":[";
            const auto& replicas = get_result.value().replicas;
            bool first = true;
            for (const auto& replica : replicas) {
                if (!replica.is_memory_replica()) {
                    continue;
                }
                std::string tmp;
                struct_json::to_json(
                    replica.get_memory_descriptor().buffer_descriptor, tmp);
                if (!first) {
                    ss += ",";
                }
                ss += tmp;
                first = false;
            }
            ss += "]}";
            resp.set_status_and_content(coro_http::status_type::ok,
                                        std::move(ss));
            return;
        }

        resp.set_status_and_content(
            coro_http::status_type::not_found,
            std::string("{\"success\":false,\"error_code\":") +
                std::to_string(toInt(get_result.error())) +
                ",\"error_message\":\"" +
                EscapeJson(toString(get_result.error())) + "\"}");
    });
}

void MasterAdminServer::HandleGetAllKeys(coro_http::coro_http_request&,
                                         coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->GetAllKeysForAdmin();
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to get all keys");
            return;
        }

        std::string body;
        for (const auto& key : result.value()) {
            body += key;
            body += "\n";
        }
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

void MasterAdminServer::HandleGetAllSegments(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->GetAllSegmentsForAdmin();
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to get all segments");
            return;
        }

        std::string body;
        for (const auto& segment_name : result.value()) {
            body += segment_name;
            body += "\n";
        }
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

struct HttpSegmentDetailItem {
    std::string segment_name;
    std::string segment_id;
    std::string client_id;
    std::string base_address;
    uint64_t size_bytes{0};
    std::string size_human;
    std::string te_endpoint;
    std::string protocol;
    std::string status;
    uint64_t allocator_used_bytes{0};
    uint64_t allocator_capacity_bytes{0};
    double allocator_usage_percent{0.0};
};
YLT_REFL(HttpSegmentDetailItem, segment_name, segment_id, client_id,
         base_address, size_bytes, size_human, te_endpoint, protocol, status,
         allocator_used_bytes, allocator_capacity_bytes,
         allocator_usage_percent);

struct HttpSegmentsDetailResponse {
    uint64_t total_segments{0};
    std::vector<HttpSegmentDetailItem> segments;
};
YLT_REFL(HttpSegmentsDetailResponse, total_segments, segments);

void MasterAdminServer::HandleGetSegmentsDetail(
    coro_http::coro_http_request&, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto result = service->GetSegmentsDetailForAdmin();
        if (!result) {
            WriteErrorResponse(resp,
                               coro_http::status_type::internal_server_error,
                               result.error(), "Failed to get segments detail");
            return;
        }

        HttpSegmentsDetailResponse payload;
        payload.total_segments = result.value().size();
        for (const auto& info : result.value()) {
            HttpSegmentDetailItem item;
            item.segment_name = info.segment_name;
            item.segment_id = UuidToString(info.segment_id);
            item.client_id = UuidToString(info.client_id);

            std::ostringstream addr_oss;
            addr_oss << "0x" << std::hex << info.base_address;
            item.base_address = addr_oss.str();

            item.size_bytes = info.size_bytes;
            std::ostringstream size_oss;
            size_oss << (info.size_bytes / 1024.0 / 1024.0 / 1024.0) << " GiB";
            item.size_human = size_oss.str();

            item.te_endpoint = info.te_endpoint;
            item.protocol = info.protocol;
            item.status = EnumToString(info.status);
            item.allocator_used_bytes = info.allocator_used_bytes;
            item.allocator_capacity_bytes = info.allocator_capacity_bytes;
            item.allocator_usage_percent =
                info.allocator_capacity_bytes > 0
                    ? (static_cast<double>(info.allocator_used_bytes) /
                       info.allocator_capacity_bytes * 100.0)
                    : 0.0;
            payload.segments.push_back(std::move(item));
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

void MasterAdminServer::HandleQuerySegment(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto segment = req.get_query_value("segment");
        resp.add_header("Content-Type", "text/plain; version=0.0.4");
        auto result = service->QuerySegmentForAdmin(std::string(segment));
        if (!result) {
            resp.set_status_and_content(
                coro_http::status_type::internal_server_error,
                "Failed to query segment");
            return;
        }

        const auto [used, capacity] = result.value();
        std::string body(segment);
        body += "\nUsed(bytes): ";
        body += std::to_string(used);
        body += "\nCapacity(bytes) : ";
        body += std::to_string(capacity);
        body += "\n";
        resp.set_status_and_content(coro_http::status_type::ok,
                                    std::move(body));
    });
}

struct HttpCreateDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCreateDrainJobResponse, success, job_id, status, error_code,
         error_message);

void MasterAdminServer::HandleGetDfsShardCount(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto result = service->GetDfsShardCount();
        if (!result) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          HttpDfsShardCountResponse{true, *result});
    });
}

async_simple::coro::Lazy<void> MasterAdminServer::HandleExpandDfsShards(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    Json::CharReaderBuilder builder;
    builder["rejectDupKeys"] = true;
    builder["failIfExtra"] = true;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    Json::Value body;
    std::string errors;
    const auto text = req.get_body();
    const bool parsed =
        reader->parse(text.data(), text.data() + text.size(), &body, &errors);
    if (!parsed || !body.isObject() || !body.isMember("shard_count") ||
        (body["shard_count"].type() != Json::intValue &&
         body["shard_count"].type() != Json::uintValue) ||
        !body["shard_count"].isInt() || body["shard_count"].asInt() <= 0) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "shard_count must be an integer in [1, INT_MAX]");
        co_return;
    }
    const int shard_count = body["shard_count"].asInt();
    auto service = AcquireActiveService();
    if (!service) {
        SetServiceUnavailable(resp, "Master service is not available");
        co_return;
    }
    auto running = dfs_expansion_running_;
    if (running->exchange(true)) {
        WriteErrorResponse(resp, coro_http::status_type::conflict,
                           ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
                           "A DFS expansion is already in progress");
        co_return;
    }
    struct ResetRunning {
        std::shared_ptr<std::atomic<bool>> flag;
        ~ResetRunning() { flag->store(false); }
    } reset{running};
    // Filesystem preparation can block, especially on a shared filesystem.
    // Retain the HTTP executor until the worker finishes: server stop() drains
    // that executor, but does not wait for the global blocking pool itself.
    const auto io_executor =
        req.get_conn()->get_executor()->get_asio_executor();
    auto work = asio::make_work_guard(io_executor);
    // Keep the leased service alive until the blocking worker and post-hop
    // resume finish.
    auto expand = [service, shard_count]() {
        return service->ExpandDfsShards(shard_count);
    };
    auto completion = co_await coro_io::post(std::move(expand));
    // post() resumes on the worker. Response/socket handling must return to
    // the connection's executor before releasing its outstanding work.
    co_await coro_io::dispatch(io_executor);
    service.reset();
    if (completion.hasError()) {
        WriteErrorResponse(resp, coro_http::status_type::internal_server_error,
                           ErrorCode::INTERNAL_ERROR);
        co_return;
    }
    auto result = std::move(completion).value();
    if (!result) {
        WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                           result.error());
        co_return;
    }
    WriteJsonResponse(resp, coro_http::status_type::ok,
                      HttpDfsShardCountResponse{true, *result});
}

void MasterAdminServer::HandleCreateDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    CreateDrainJobRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->CreateDrainJob(request);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpCreateDrainJobResponse payload;
        payload.success = true;
        payload.job_id = UuidToString(result.value());
        payload.status = "CREATED";
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpQueryDrainJobResponse {
    bool success{false};
    std::string job_id;
    int32_t type{0};
    std::string type_name;
    int32_t status{0};
    std::string status_name;
    int64_t created_at_ms_epoch{0};
    int64_t last_updated_at_ms_epoch{0};
    std::vector<std::string> segments;
    uint64_t succeeded_units{0};
    uint64_t failed_units{0};
    uint64_t blocked_units{0};
    uint64_t active_units{0};
    uint64_t migrated_bytes{0};
    std::string message;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpQueryDrainJobResponse, success, job_id, type, type_name, status,
         status_name, created_at_ms_epoch, last_updated_at_ms_epoch, segments,
         succeeded_units, failed_units, blocked_units, active_units,
         migrated_bytes, message, error_code, error_message);

namespace {

HttpQueryDrainJobResponse ToHttpQueryDrainJobResponse(
    const QueryJobResponse& job) {
    HttpQueryDrainJobResponse payload;
    payload.success = true;
    payload.job_id = UuidToString(job.id);
    payload.type = static_cast<int32_t>(job.type);
    payload.type_name = EnumToString(job.type);
    payload.status = static_cast<int32_t>(job.status);
    payload.status_name = EnumToString(job.status);
    payload.created_at_ms_epoch = job.created_at_ms_epoch;
    payload.last_updated_at_ms_epoch = job.last_updated_at_ms_epoch;
    payload.segments = job.segments;
    payload.succeeded_units = job.succeeded_units;
    payload.failed_units = job.failed_units;
    payload.blocked_units = job.blocked_units;
    payload.active_units = job.active_units;
    payload.migrated_bytes = job.migrated_bytes;
    payload.message = job.message;
    return payload;
}

}  // namespace

void MasterAdminServer::HandleQueryDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto job_id_result = ParseJobId(req.get_decode_query_value("job_id"));
    if (!job_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           job_id_result.error(), "Missing or invalid job_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->QueryDrainJob(job_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        WriteJsonResponse(resp, coro_http::status_type::ok,
                          ToHttpQueryDrainJobResponse(result.value()));
    });
}

struct HttpCancelDrainJobResponse {
    bool success{false};
    std::string job_id;
    std::string status;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpCancelDrainJobResponse, success, job_id, status, error_code,
         error_message);

void MasterAdminServer::HandleCancelDrainJob(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto job_id_result = ParseJobId(req.get_decode_query_value("job_id"));
    if (!job_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           job_id_result.error(), "Missing or invalid job_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->CancelDrainJob(job_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpCancelDrainJobResponse payload;
        payload.success = true;
        payload.job_id = UuidToString(job_id_result.value());
        auto job = service->QueryDrainJob(job_id_result.value());
        if (job) {
            std::ostringstream status;
            status << job->status;
            payload.status = status.str();
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSegmentStatusResponse {
    bool success{false};
    std::string segment;
    int32_t status{0};
    std::string status_name;
    int32_t error_code{0};
    std::string error_message;
};
YLT_REFL(HttpSegmentStatusResponse, success, segment, status, status_name,
         error_code, error_message);

void MasterAdminServer::HandleSegmentStatus(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto segment_name = req.get_decode_query_value("segment");
    if (segment_name.empty()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Missing segment query parameter");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->QuerySegmentStatus(std::string(segment_name));
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpSegmentStatusResponse payload;
        payload.success = true;
        payload.segment = std::string(segment_name);
        payload.status = static_cast<int32_t>(result.value());
        payload.status_name = EnumToString(result.value());
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSetSegmentStatusRequest {
    std::string status;
};
YLT_REFL(HttpSetSegmentStatusRequest, status);

void MasterAdminServer::HandleSetSegmentStatus(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    const std::string segment_name(req.get_decode_query_value("segment"));
    if (segment_name.empty()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Missing segment query parameter");
        return;
    }

    HttpSetSegmentStatusRequest request;
    try {
        struct_json::from_json(request, req.get_body());
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }
    SegmentStatus status;
    if (request.status == "OK") {
        status = SegmentStatus::OK;
    } else if (request.status == "DRAINING") {
        status = SegmentStatus::DRAINING;
    } else {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "status must be OK or DRAINING");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->SetSegmentStatus(segment_name, status);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }

        HttpSegmentStatusResponse payload;
        payload.success = true;
        payload.segment = segment_name;
        payload.status = static_cast<int32_t>(status);
        payload.status_name = EnumToString(status);
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpDiskReplicaInfo {
    std::string file_path;
    uint64_t object_size = 0;
    YLT_REFL(HttpDiskReplicaInfo, file_path, object_size);
};

struct HttpLocalDiskReplicaInfo {
    std::string client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    YLT_REFL(HttpLocalDiskReplicaInfo, client_id, object_size,
             transport_endpoint);
};

struct HttpBatchQueryKeyResult {
    bool ok{false};
    std::optional<std::string> error;
    std::optional<std::vector<AllocatedBuffer::Descriptor>> values;
    std::optional<std::vector<HttpDiskReplicaInfo>> disk_values;
    std::optional<std::vector<HttpLocalDiskReplicaInfo>> local_disk_values;
    std::optional<std::vector<AllocatedBuffer::Descriptor>> nof_values;
};
YLT_REFL(HttpBatchQueryKeyResult, ok, error, values, disk_values,
         local_disk_values, nof_values);

struct HttpBatchQueryKeysResponse {
    bool success{false};
    std::map<std::string, HttpBatchQueryKeyResult> data;
};
YLT_REFL(HttpBatchQueryKeysResponse, success, data);

void MasterAdminServer::HandleBatchQueryKeys(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    WithActiveService(resp, [&](auto service) {
        auto keys_str = req.get_decode_query_value("keys");
        std::vector<std::string> keys;
        if (!keys_str.empty()) {
            std::string_view sv(keys_str);
            size_t pos = 0;
            while ((pos = sv.find(',')) != std::string_view::npos) {
                keys.emplace_back(sv.substr(0, pos));
                sv.remove_prefix(pos + 1);
            }
            keys.emplace_back(sv);
        }

        if (keys.empty()) {
            WriteSimpleErrorResponse(
                resp, coro_http::status_type::bad_request,
                "No keys provided. Use ?keys=key1,key2,...");
            return;
        }

        auto results = service->BatchGetReplicaListForAdmin(keys, "default");
        const size_t n = std::min(keys.size(), results.size());
        HttpBatchQueryKeysResponse payload;
        payload.success = true;

        for (size_t i = 0; i < n; ++i) {
            const auto& result = results[i];
            HttpBatchQueryKeyResult item;
            if (!result.has_value()) {
                item.error = toString(result.error());
                payload.data.emplace(keys[i], std::move(item));
                continue;
            }

            item.ok = true;
            item.values = std::vector<AllocatedBuffer::Descriptor>{};
            for (const auto& replica : result.value().replicas) {
                if (replica.is_memory_replica()) {
                    item.values->emplace_back(
                        replica.get_memory_descriptor().buffer_descriptor);
                } else if (replica.is_disk_replica()) {
                    if (!item.disk_values.has_value()) {
                        item.disk_values = std::vector<HttpDiskReplicaInfo>{};
                    }
                    auto& d = replica.get_disk_descriptor();
                    item.disk_values->emplace_back(
                        HttpDiskReplicaInfo{d.file_path, d.object_size});
                } else if (replica.is_local_disk_replica()) {
                    if (!item.local_disk_values.has_value()) {
                        item.local_disk_values =
                            std::vector<HttpLocalDiskReplicaInfo>{};
                    }
                    auto& d = replica.get_local_disk_descriptor();
                    item.local_disk_values->emplace_back(
                        HttpLocalDiskReplicaInfo{UuidToString(d.client_id),
                                                 d.object_size,
                                                 d.transport_endpoint});
                } else if (replica.is_nof_replica()) {
                    if (!item.nof_values.has_value()) {
                        item.nof_values =
                            std::vector<AllocatedBuffer::Descriptor>{};
                    }
                    item.nof_values->emplace_back(
                        replica.get_nof_descriptor().buffer_descriptor);
                }
            }
            payload.data.emplace(keys[i], std::move(item));
        }

        if (results.size() != keys.size()) {
            LOG(WARNING) << "BatchGetReplicaListForAdmin size mismatch: keys="
                         << keys.size() << " results=" << results.size();
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

void MasterAdminServer::HandleGetTenantQuotas(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_view = req.get_decode_query_value("tenant_id");
    WithActiveService(resp, [&](auto service) {
        if (tenant_id_view.empty()) {
            auto result = service->ListTenantQuotaSnapshots();
            if (!result.has_value()) {
                WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                                   result.error());
                return;
            }
            HttpTenantQuotaListResponse payload;
            payload.data.reserve(result->size());
            for (const auto& snapshot : result.value()) {
                payload.data.push_back(ToHttpTenantQuotaSnapshot(snapshot));
            }
            WriteJsonResponse(resp, coro_http::status_type::ok, payload);
            return;
        }

        auto tenant_id_result = ParseAdminTenantId(req);
        if (!tenant_id_result.has_value()) {
            WriteErrorResponse(resp, coro_http::status_type::bad_request,
                               ErrorCode::INVALID_PARAMS, "Invalid tenant_id");
            return;
        }
        auto result = service->GetTenantQuotaSnapshot(tenant_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(
            resp, coro_http::status_type::ok,
            HttpTenantQuotaResponse{
                .data = ToHttpTenantQuotaSnapshot(result.value())});
    });
}

void MasterAdminServer::HandleUpsertTenantQuota(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_result = ParseAdminTenantId(req);
    if (!tenant_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           tenant_id_result.error(),
                           "Missing or invalid tenant_id");
        return;
    }
    auto body_result = ParseQuotaPolicyBody(req);
    if (!body_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS, body_result.error());
        return;
    }
    if (body_result->requested_quota_bytes == 0 ||
        body_result->requested_quota_bytes >
            TenantQuotaAccount::kMaxChargedBytes) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Tenant quota must be in [1, 2^63 - 1] bytes");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result = service->UpsertTenantQuotaPolicy(
            tenant_id_result.value(), body_result->requested_quota_bytes);
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        WriteJsonResponse(
            resp, coro_http::status_type::ok,
            HttpTenantQuotaResponse{
                .data = ToHttpTenantQuotaSnapshot(result.value())});
    });
}

void MasterAdminServer::HandleDeleteTenantQuota(
    coro_http::coro_http_request& req, coro_http::coro_http_response& resp) {
    auto tenant_id_result = ParseAdminTenantId(req);
    if (!tenant_id_result.has_value()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           tenant_id_result.error(),
                           "Missing or invalid tenant_id");
        return;
    }

    WithActiveService(resp, [&](auto service) {
        auto result =
            service->DeleteTenantQuotaPolicy(tenant_id_result.value());
        if (!result.has_value()) {
            WriteErrorResponse(resp, ErrorCodeToHttpStatus(result.error()),
                               result.error());
            return;
        }
        HttpTenantQuotaDeleteResponse payload;
        if (result.value().has_value()) {
            payload.data = ToHttpTenantQuotaSnapshot(result.value().value());
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpSoftPinRequest {
    std::string tenant_id{"default"};
    std::vector<std::string> keys;
    std::optional<uint64_t> ttl_ms;
};
YLT_REFL(HttpSoftPinRequest, tenant_id, keys, ttl_ms);

struct HttpSoftPinResult {
    std::string key;
    int32_t error_code{0};
};
YLT_REFL(HttpSoftPinResult, key, error_code);

struct HttpSoftPinResponse {
    std::vector<HttpSoftPinResult> results;
};
YLT_REFL(HttpSoftPinResponse, results);

void MasterAdminServer::HandleSoftPin(coro_http::coro_http_request& req,
                                      coro_http::coro_http_response& resp,
                                      bool unpin) {
    HttpSoftPinRequest request;
    try {
        const auto body = req.get_body();
        auto cursor = body.begin();
        auto end = body.end();
        struct_json::from_json(request, cursor, end);
        if (!std::all_of(cursor, end, [](char ch) {
                return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
            })) {
            WriteErrorResponse(resp, coro_http::status_type::bad_request,
                               ErrorCode::INVALID_PARAMS,
                               "Unexpected content after JSON body");
            return;
        }
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }
    if (request.keys.empty() || request.keys.size() > 4096 ||
        !TenantId(request.tenant_id).IsValid() ||
        (unpin ? request.ttl_ms.has_value() : !request.ttl_ms.has_value())) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Expected 1..4096 keys, a valid tenant, and ttl_ms "
                           "only for soft_pin");
        return;
    }
    WithActiveService(resp, [&](auto service) {
        const auto results = service->BatchUpdateSoftPin(
            request.keys, unpin ? 0 : *request.ttl_ms, request.tenant_id);
        HttpSoftPinResponse payload;
        payload.results.reserve(results.size());
        for (size_t i = 0; i < results.size(); ++i) {
            payload.results.push_back(
                {request.keys[i],
                 static_cast<int32_t>(results[i] ? ErrorCode::OK
                                                 : results[i].error())});
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpBatchRemoveRequest {
    std::string tenant_id{"default"};
    std::vector<std::string> keys;
};
YLT_REFL(HttpBatchRemoveRequest, tenant_id, keys);

struct HttpBatchRemoveResult {
    std::string key;
    int32_t error_code{0};
};
YLT_REFL(HttpBatchRemoveResult, key, error_code);

struct HttpBatchRemoveResponse {
    std::vector<HttpBatchRemoveResult> results;
};
YLT_REFL(HttpBatchRemoveResponse, results);

void MasterAdminServer::HandleBatchRemove(coro_http::coro_http_request& req,
                                          coro_http::coro_http_response& resp) {
    HttpBatchRemoveRequest request;
    try {
        const auto body = req.get_body();
        auto cursor = body.begin();
        auto end = body.end();
        struct_json::from_json(request, cursor, end);
        if (!std::all_of(cursor, end, [](char ch) {
                return ch == ' ' || ch == '\t' || ch == '\r' || ch == '\n';
            })) {
            WriteErrorResponse(resp, coro_http::status_type::bad_request,
                               ErrorCode::INVALID_PARAMS,
                               "Unexpected content after JSON body");
            return;
        }
    } catch (const std::exception& e) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           std::string("Invalid JSON body: ") + e.what());
        return;
    }
    if (request.keys.empty() || request.keys.size() > 4096 ||
        !TenantId(request.tenant_id).IsValid()) {
        WriteErrorResponse(resp, coro_http::status_type::bad_request,
                           ErrorCode::INVALID_PARAMS,
                           "Expected 1..4096 keys and a valid tenant_id");
        return;
    }
    WithActiveService(resp, [&](auto service) {
        const auto results = service->BatchRemove(request.keys, /*force=*/false,
                                                  request.tenant_id);
        HttpBatchRemoveResponse payload;
        payload.results.reserve(results.size());
        for (size_t i = 0; i < results.size(); ++i) {
            payload.results.push_back(
                {request.keys[i],
                 static_cast<int32_t>(results[i] ? ErrorCode::OK
                                                 : results[i].error())});
        }
        WriteJsonResponse(resp, coro_http::status_type::ok, payload);
    });
}

struct HttpRemoveAllResponse {
    bool success{true};
    long removed_count{0};
};
YLT_REFL(HttpRemoveAllResponse, success, removed_count);

void MasterAdminServer::HandleRemoveAll(coro_http::coro_http_request& req,
                                        coro_http::coro_http_response& resp) {
    bool force = false;
    if (auto it = req.get_query_value("force"); !it.empty()) {
        force = (it == "true" || it == "1");
    }
    std::string tenant_id;
    if (auto it = req.get_query_value("tenant_id"); !it.empty()) {
        tenant_id = std::string(it);
    }

    WithActiveService(resp, [&](auto service) {
        // Empty tenant_id => clear all tenants; pass "" so WrappedMasterService
        // dispatches to the global (broadcast) RemoveAll, not the "default"
        // tenant-scoped one.
        long count = service->RemoveAll(force, tenant_id);
        WriteJsonResponse(resp, coro_http::status_type::ok,
                          HttpRemoveAllResponse{.removed_count = count});
    });
}

void MasterAdminServer::RegisterHandler() {
    using namespace coro_http;

    http_server_.set_http_handler<POST>(
        "/api/v1/soft_pin",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSoftPin(req, resp, false);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/soft_unpin",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSoftPin(req, resp, true);
        });

    http_server_.set_http_handler<GET>(
        "/metrics", [this](coro_http_request& req, coro_http_response& resp) {
            HandleMetrics(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleMetricsSummary(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/health", [this](coro_http_request& req, coro_http_response& resp) {
            HandleHealth(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/version", [this](coro_http_request& req, coro_http_response& resp) {
            HandleVersion(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/role", [this](coro_http_request& req, coro_http_response& resp) {
            HandleRole(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/ha_status", [this](coro_http_request& req, coro_http_response& resp) {
            HandleHaStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/kv_events/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleKvEventsStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/leader", [this](coro_http_request& req, coro_http_response& resp) {
            HandleLeader(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/query_key", [this](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeKeyInspection(req, resp)) return;
            HandleQueryKey(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_all_keys",
        [this](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeKeyInspection(req, resp)) return;
            HandleGetAllKeys(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_all_segments",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetAllSegments(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/get_segments_detail",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetSegmentsDetail(req, resp);
        });

    http_server_.set_http_handler<GET>(
        "/query_segment",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleQuerySegment(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/dfs/shard_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetDfsShardCount(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/dfs/shard_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            return HandleExpandDfsShards(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/drain_jobs",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleCreateDrainJob(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/drain_jobs/query",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleQueryDrainJob(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/drain_jobs/cancel",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleCancelDrainJob(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/segments/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSegmentStatus(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/segments/status",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleSetSegmentStatus(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleGetTenantQuotas(req, resp);
        });
    http_server_.set_http_handler<PUT>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleUpsertTenantQuota(req, resp);
        });
    http_server_.set_http_handler<DEL>(
        "/api/v1/tenant_quotas",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleDeleteTenantQuota(req, resp);
        });
    http_server_.set_http_handler<GET>(
        "/batch_query_keys",
        [this](coro_http_request& req, coro_http_response& resp) {
            if (!AuthorizeKeyInspection(req, resp)) return;
            HandleBatchQueryKeys(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/batch_remove",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleBatchRemove(req, resp);
        });
    http_server_.set_http_handler<POST>(
        "/api/v1/remove_all",
        [this](coro_http_request& req, coro_http_response& resp) {
            HandleRemoveAll(req, resp);
        });
}
}  // namespace mooncake
