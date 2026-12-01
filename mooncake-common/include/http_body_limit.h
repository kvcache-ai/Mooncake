#pragma once

#include <cstdint>

namespace mooncake {

// cinatra reserves a request body of Content-Length before routing. Its
// default maximum is INT64_MAX, and the allocation runs inside a noexcept
// coroutine, so std::bad_alloc terminates the process. Every embedded HTTP
// server must install this cap before it accepts connections.
inline constexpr int64_t kMaxHttpBodyBytes = 64 * 1024 * 1024;

}  // namespace mooncake
