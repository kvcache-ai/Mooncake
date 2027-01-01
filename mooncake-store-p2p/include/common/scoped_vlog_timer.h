#pragma once

#include <glog/logging.h>

#include <chrono>
#include <sstream>
#include <string>
#include <string_view>
#include <type_traits>  // Required for std::true_type, std::false_type
#include <utility>

#include "common/types.h"
#include "common/result.h"
#include "ylt/struct_json/json_reader.h"
#include "ylt/struct_json/json_writer.h"
#include "ylt/util/tl/expected.hpp"

namespace mooncake {

/**
 * @brief RAII-style timer class for VLOG logging with request/response timing
 *
 * Usage example:
 * ScopedVLogTimer timer(1, "GetReplicaList");
 * timer.log_request("key=", key);
 * // ... do work ...
 * timer.log_response("replica_list=", replica_list);
 */
class ScopedVLogTimer {
   public:
    ScopedVLogTimer(int level, std::string_view function_name)
        : level_(level),
          function_name_(function_name),
          active_(VLOG_IS_ON(level_)) {
        if (active_) {
            start_time_ = std::chrono::steady_clock::now();
        }
    }

    // Call this *after* constructing the ScopedVLogTimer
    template <typename... Args>
    void log_request(Args&&... args) {
        if (active_) {
            std::ostringstream oss;
            static_cast<void>((oss << ... << std::forward<Args>(args)));
            VLOG(level_) << function_name_ << " request: " << oss.str();
        }
    }

    // Call this *before* the ScopedVLogTimer goes out of scope
    // For non-serializable types
    template <typename... Args>
    void log_response(Args&&... args) {
        if (active_) {
            auto end_time = std::chrono::steady_clock::now();
            auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time_);

            std::ostringstream oss;
            (oss << ... << std::forward<Args>(args));

            VLOG(level_) << function_name_ << " response: " << oss.str()
                         << ", latency=" << latency.count() << "us";
            logged_response_ = true;
        }
    }

    // Lazy evaluation version to avoid computing expensive arguments when
    // logging is disabled
    template <typename Func, typename... Args>
    void log_response_lazy(Func&& func, Args&&... args) {
        if (active_) {
            auto result = func();
            log_response(std::forward<Args>(args)..., result);
        }
    }

    // Specialized method for logging tl::expected types efficiently
    template <typename T, typename... Args>
    void log_response_expected(const tl::expected<T, ErrorCode>& expected) {
        if (active_) {
            auto end_time = std::chrono::steady_clock::now();
            auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time_);

            std::ostringstream oss;
            oss << ExpectedToStr(expected);
            VLOG(level_) << function_name_ << " response: " << oss.str()
                         << ", latency=" << latency.count() << "us";
            logged_response_ = true;
        }
    }

    // For serializable types
    template <typename T>
    void log_response_json(const T& obj) {
        if (active_) {
            auto end_time = std::chrono::steady_clock::now();
            auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time_);

            std::string json;
            struct_json::to_json(obj, json);

            VLOG(level_) << function_name_ << " response: " << json
                         << ", latency=" << latency.count() << "us";
            logged_response_ = true;
        }
    }

    // Destructor logs *only* latency if LogResponse wasn't called
    ~ScopedVLogTimer() {
        if (active_ && !logged_response_) {
            auto end_time = std::chrono::steady_clock::now();
            auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time_);
            VLOG(level_) << function_name_
                         << " finished, latency=" << latency.count() << "us";
        }
    }

   private:
    int level_;
    std::string_view function_name_;
    std::chrono::steady_clock::time_point start_time_;
    bool active_;
    bool logged_response_ = false;
};

}  // namespace mooncake
