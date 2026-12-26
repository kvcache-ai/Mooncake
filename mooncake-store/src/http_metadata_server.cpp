#include "http_metadata_server.h"
#include "http_body_limit.h"

#include <csignal>
#include <ylt/coro_http/coro_http_server.hpp>
#include <glog/logging.h>

#include <json/json.h>

#include <memory>
#include <mutex>
#include <string>

namespace mooncake {

namespace {
// A republish of an rpc_meta entry carries a fresh metadata_version, so the
// body differs even though the endpoint is unchanged. Treat it as the same
// registration when ip_or_host_name and rpc_port match.
bool IsSameRpcEndpoint(const std::string& a, const std::string& b) {
    Json::Value va, vb;
    Json::CharReaderBuilder builder;
    std::string errs;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    if (!reader->parse(a.data(), a.data() + a.size(), &va, &errs) ||
        !reader->parse(b.data(), b.data() + b.size(), &vb, &errs)) {
        return false;
    }
    return va.isObject() && vb.isObject() && va.isMember("ip_or_host_name") &&
           va.isMember("rpc_port") &&
           va["ip_or_host_name"] == vb["ip_or_host_name"] &&
           va["rpc_port"] == vb["rpc_port"];
}
}  // namespace

HttpMetadataServer::HttpMetadataServer(uint16_t port, const std::string& host)
    : port_(port),
      host_(host),
      server_(std::make_unique<coro_http::coro_http_server>(4, port, host_)),
      running_(false) {
    // Copied onto each connection at accept time.
    server_->set_max_http_body_size(kMaxHttpBodyBytes);
    init_server();
}

HttpMetadataServer::~HttpMetadataServer() { stop(); }

void HttpMetadataServer::init_server() {
    using namespace coro_http;

    // Clients send the key percent-encoded (curl_easy_escape), so every
    // handler decodes it. Stored keys then match the plain names that
    // MasterService::cleanupHttpMetadata removes.

    // GET /metadata?key=<key>
    server_->set_http_handler<GET>(
        "/metadata", [this](coro_http_request& req, coro_http_response& resp) {
            auto key = req.get_decode_query_value("key");
            if (key.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }

            std::lock_guard<std::mutex> lock(store_mutex_);
            auto it = store_.find(std::string(key));
            if (it == store_.end()) {
                resp.set_status_and_content(status_type::not_found,
                                            "metadata not found");
                return;
            }

            resp.add_header("Content-Type", "application/json");
            resp.set_status_and_content(status_type::ok, it->second);
        });

    // PUT /metadata?key=<key>
    server_->set_http_handler<PUT>(
        "/metadata", [this](coro_http_request& req, coro_http_response& resp) {
            auto key = req.get_decode_query_value("key");
            if (key.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }

            std::string body(req.get_body());
            {
                std::lock_guard<std::mutex> lock(store_mutex_);
                std::string key_str(key);
                if (key_str.find("rpc_meta") != std::string::npos) {
                    auto it = store_.find(key_str);
                    if (it != store_.end()) {
                        if (it->second == body) {
                            resp.set_status_and_content(status_type::ok,
                                                        "metadata unchanged");
                            return;
                        }
                        if (IsSameRpcEndpoint(it->second, body)) {
                            it->second = body;
                            resp.set_status_and_content(status_type::ok,
                                                        "metadata updated");
                            return;
                        }
                        resp.set_status_and_content(
                            status_type::bad_request,
                            "Duplicate rpc_meta key not allowed");
                        return;
                    }
                }
                store_[std::move(key_str)] = body;
            }

            resp.set_status_and_content(status_type::ok, "metadata updated");
        });

    // DELETE /metadata?key=<key>
    server_->set_http_handler<coro_http::http_method::DEL>(
        "/metadata", [this](coro_http_request& req, coro_http_response& resp) {
            auto key = req.get_decode_query_value("key");
            if (key.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }

            std::lock_guard<std::mutex> lock(store_mutex_);
            auto it = store_.find(std::string(key));
            if (it == store_.end()) {
                resp.set_status_and_content(status_type::not_found,
                                            "metadata not found");
                return;
            }

            store_.erase(it);
            resp.set_status_and_content(status_type::ok, "metadata deleted");
        });

    // Health check endpoint
    server_->set_http_handler<GET>(
        "/health", [](coro_http_request& req, coro_http_response& resp) {
            resp.set_status_and_content(status_type::ok, "OK");
        });
}

bool HttpMetadataServer::start() {
    if (running_) {
        return true;
    }

    // async_start() binds synchronously and hands back a future that is already
    // resolved (hasResult()) when the bind failed; otherwise the server keeps
    // running. Mirror MasterAdminServer::Start() so a failed bind is surfaced
    // instead of reporting a healthy server that never came up.
    auto ec = server_->async_start();
    if (ec.hasResult()) {
        LOG(ERROR) << "Failed to start HTTP metadata server on " << host_ << ":"
                   << port_;
        return false;
    }
    port_ = server_->port();
    running_ = true;
    LOG(INFO) << "HTTP metadata server started on " << host_ << ":" << port_;
    return true;
}

void HttpMetadataServer::stop() {
    if (!running_) {
        return;
    }

    server_->stop();
    running_ = false;
    LOG(INFO) << "HTTP metadata server stopped";
}

KVPoll HttpMetadataServer::poll() const {
    if (!running_) {
        return KVPoll::Failed;
    }
    return KVPoll::Success;
}

bool HttpMetadataServer::removeKey(const std::string& key) {
    std::lock_guard<std::mutex> lock(store_mutex_);
    if (store_.erase(key) > 0) {
        LOG(INFO) << "HttpMetadataServer: removed key=" << key;
        return true;
    }
    return false;
}

size_t HttpMetadataServer::removeKeys(const std::vector<std::string>& keys) {
    std::lock_guard<std::mutex> lock(store_mutex_);
    size_t removed = 0;
    for (const auto& key : keys) {
        if (store_.erase(key) > 0) {
            LOG(INFO) << "HttpMetadataServer: removed key=" << key;
            ++removed;
        }
    }
    return removed;
}

}  // namespace mooncake
