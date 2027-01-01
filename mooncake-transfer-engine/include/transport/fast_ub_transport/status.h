#pragma once

#include <string>
#include <utility>

namespace mooncake::fast_ub_transport {

enum StatusCode {
    K_OK,
    K_INVALID,
    K_NOT_READY,
    K_NOT_SUPPORTED,
    K_NOT_FOUND,
    K_DUPLICATED,
    K_OUT_OF_RANGE,
    K_OUT_OF_MEMORY,
    K_SHUTTING_DOWN,
    K_RUNTIME_ERROR,
    K_TRY_AGAIN,
    K_RPC_DEADLINE_EXCEEDED,
    K_URMA_ERROR,
    K_URMA_CONNECT_FAILED,
    K_URMA_NEED_CONNECT,
    K_URMA_NEED_CONNECT,
    K_URMA_TRY_AGAIN,
    K_URMA_WAIT_TIMEOUT,
};

class Status {
public:
    Status() = default;
    Status(StatusCode code, std::string message) : code_(code), message_(std::move(message)) {}
    Status(StatusCode code, int, const char *, std::string message) : Status(code, std::move(message)) {}

    static Status OK() { return {}; }
    bool IsOk() const { return code_ == K_OK; }
    bool IsError() const { return !IsOk(); }
    StatusCode GetCode() const { return code_; }
    const std::string &GetMsg() const { return message_; }
    const std::string &GetExtra() const { return extra_; }
    void AppendMsg(const std::string &message) { message_ += ": " + message; }
    void WithExtra(std::string extra) { extra_ = std::move(extra); }

    std::string ToString() const
    {
        return IsOk() ? "OK" : std::to_string(code_) + ": " + message_;
    }

private:
    StatusCode code_ = K_OK;
    std::string message_;
    std::string extra_;
};

}  // namespace mooncake::fast_ub_transport
