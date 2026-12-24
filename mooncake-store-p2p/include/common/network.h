#pragma once

#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

namespace mooncake {

bool isPortAvailable(int port);

class AutoPortBinder {
   public:
    AutoPortBinder(int min_port = 12300, int max_port = 14300);
    ~AutoPortBinder();

    AutoPortBinder(const AutoPortBinder&) = delete;
    AutoPortBinder& operator=(const AutoPortBinder&) = delete;
    AutoPortBinder(AutoPortBinder&&) = delete;
    AutoPortBinder& operator=(AutoPortBinder&&) = delete;

    int getPort() const { return port_; }

    // Release the current port and retry in the original range.
    int rebind();

   private:
    int try_bind_port_();

    int socket_fd_;
    int port_;
    int min_port_;
    int max_port_;
};

tl::expected<std::string, int> httpGet(const std::string& url);

tl::expected<std::string, std::string> GetInterfaceIPv4Address(
    const std::string& interface_name);

int getFreeTcpPort();

// Returns up to count distinct loopback ports. All sockets are released
// before returning, so callers must check the size and handle bind failures.
std::vector<int> getFreeTcpPorts(int count);

}  // namespace mooncake
