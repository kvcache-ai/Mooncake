#pragma once

namespace mooncake {

// Base class that disables copy construction and copy assignment while
// preserving move operations for RAII handles and value-like owners.
class NonCopyable {
   protected:
    NonCopyable() = default;
    ~NonCopyable() = default;
    NonCopyable(const NonCopyable&) = delete;
    NonCopyable& operator=(const NonCopyable&) = delete;
    NonCopyable(NonCopyable&&) = default;
    NonCopyable& operator=(NonCopyable&&) = default;
};

// Base class that disables both copying and moving for pinned/stateful
// services, storage handles, and synchronization owners.
class NonMovable {
   protected:
    NonMovable() = default;
    ~NonMovable() = default;
    NonMovable(const NonMovable&) = delete;
    NonMovable& operator=(const NonMovable&) = delete;
    NonMovable(NonMovable&&) = delete;
    NonMovable& operator=(NonMovable&&) = delete;
};

}  // namespace mooncake
