#include "common/network.h"

#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <gtest/gtest.h>

using namespace mooncake;

TEST(UtilsTest, IsPortAvailable) {
    // Find an available port
    int test_port = -1;
    for (int port = 50000; port < 50010; ++port) {
        if (IsPortAvailable(port)) {
            test_port = port;
            break;
        }
    }
    ASSERT_NE(test_port, -1) << "Could not find available port for testing";

    // Initially the port should be available
    EXPECT_TRUE(IsPortAvailable(test_port));

    // Bind to the port to make it unavailable
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_NE(sock, -1);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(test_port);

    ASSERT_EQ(bind(sock, (struct sockaddr*)&addr, sizeof(addr)), 0);
    ASSERT_EQ(listen(sock, 1), 0);

    // Now the port should be unavailable
    EXPECT_FALSE(IsPortAvailable(test_port));

    // Clean up
    close(sock);

    // Port should be available again
    EXPECT_TRUE(IsPortAvailable(test_port));
}

TEST(UtilsTest, IsPortAvailableWithBindingConflict) {
    // Find an available port
    int test_port = -1;
    for (int port = 40000; port < 40010; ++port) {
        if (IsPortAvailable(port)) {
            test_port = port;
            break;
        }
    }

    ASSERT_NE(test_port, -1) << "Could not find available port for testing";

    // Initially the port should be available
    EXPECT_TRUE(IsPortAvailable(test_port));

    // Bind to the port to make it unavailable
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_NE(sock, -1);

    int opt = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(test_port);

    ASSERT_EQ(bind(sock, (struct sockaddr*)&addr, sizeof(addr)), 0);
    ASSERT_EQ(listen(sock, 1), 0);

    // Now the port should be unavailable
    EXPECT_FALSE(IsPortAvailable(test_port));

    // Clean up
    close(sock);

    // Port should be available again
    EXPECT_TRUE(IsPortAvailable(test_port));
}

TEST(UtilsTest, AutoPortBinderMultipleInstances) {
    // Test that multiple binders get different ports
    AutoPortBinder binder1;
    AutoPortBinder binder2;

    int port1 = binder1.get_port();
    int port2 = binder2.get_port();

    EXPECT_GT(port1, 0);
    EXPECT_GT(port2, 0);

    EXPECT_GE(port1, 12300);  // Should be in default range
    EXPECT_LE(port1, 14300);
    EXPECT_GE(port2, 12300);  // Should be in default range
    EXPECT_LE(port2, 14300);

    // If both successfully bound, they should have different ports
    EXPECT_NE(port1, port2);
}

TEST(UtilsTest, GetInterfaceIPv4AddressLoopback) {
    auto address = GetInterfaceIPv4Address("lo");
    ASSERT_TRUE(address.has_value()) << address.error();
    EXPECT_EQ(address.value(), "127.0.0.1");
}

TEST(UtilsTest, GetInterfaceIPv4AddressMissingInterface) {
    auto address = GetInterfaceIPv4Address("mooncake_missing_if");
    ASSERT_FALSE(address.has_value());
    EXPECT_NE(address.error().find("not found"), std::string::npos);
}

TEST(UtilsTest, AutoPortBinderRAII) {
    // Test RAII behavior - port should be released when binder is destroyed
    int port;
    {
        AutoPortBinder binder;
        port = binder.get_port();
        EXPECT_GT(port, 0);  // Should successfully get a port

        // Try to bind to the same port - should fail due to conflict
        int test_socket = socket(AF_INET, SOCK_STREAM, 0);
        ASSERT_GE(test_socket, 0);

        sockaddr_in addr = {};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(port);

        // This should fail because port is already bound by AutoPortBinder
        int bind_result = bind(test_socket, (sockaddr*)&addr, sizeof(addr));
        EXPECT_EQ(bind_result, -1);    // Should fail
        EXPECT_EQ(errno, EADDRINUSE);  // Should be "address already in use"

        close(test_socket);

    }  // AutoPortBinder destroyed here, port should be released

    // Now try to bind to the same port again - should succeed
    int test_socket2 = socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(test_socket2, 0);

    sockaddr_in addr2 = {};
    addr2.sin_family = AF_INET;
    addr2.sin_addr.s_addr = INADDR_ANY;
    addr2.sin_port = htons(port);

    // This should succeed because port was released
    int bind_result2 = bind(test_socket2, (sockaddr*)&addr2, sizeof(addr2));
    EXPECT_EQ(bind_result2, 0);  // Should succeed

    close(test_socket2);
}

TEST(UtilsTest, AutoPortBinderCustomRange) {
    // Test custom port range
    AutoPortBinder binder(50000, 50100);
    int port = binder.get_port();

    EXPECT_GE(port, 50000);
    EXPECT_LE(port, 50100);
}

TEST(UtilsTest, AutoPortBinderRebindRecoversAndReleasesPort) {
    struct ScopedSocket {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        ~ScopedSocket() {
            if (fd >= 0) {
                EXPECT_EQ(close(fd), 0) << "close failed, errno=" << errno;
            }
        }
    } occupied, probe;
    ASSERT_GE(occupied.fd, 0) << "socket failed, errno=" << errno;
    ASSERT_GE(probe.fd, 0) << "socket failed, errno=" << errno;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(0);
    ASSERT_EQ(
        bind(occupied.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0)
        << "bind failed, errno=" << errno;
    socklen_t addr_len = sizeof(addr);
    ASSERT_EQ(
        getsockname(occupied.fd, reinterpret_cast<sockaddr*>(&addr), &addr_len),
        0)
        << "getsockname failed, errno=" << errno;
    const int port = ntohs(addr.sin_port);
    ASSERT_GT(port, 0);

    {
        // A single-port range makes the conflict deterministic.
        AutoPortBinder binder(port, port);
        ASSERT_EQ(binder.get_port(), -1);
        ASSERT_EQ(binder.rebind(), -1);
        EXPECT_EQ(binder.get_port(), -1);

        const int close_result = close(occupied.fd);
        occupied.fd = -1;
        ASSERT_EQ(close_result, 0) << "close failed, errno=" << errno;

        // Recover from failure, then rebind an already reserved port.
        for (int attempt = 0; attempt < 2; ++attempt) {
            SCOPED_TRACE(attempt);
            ASSERT_EQ(binder.rebind(), port);
            EXPECT_EQ(binder.get_port(), port);

            const int bind_result = bind(
                probe.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
            const int bind_error = errno;
            ASSERT_EQ(bind_result, -1);
            EXPECT_EQ(bind_error, EADDRINUSE);
        }
    }

    // Destruction must release the socket acquired by the last rebind.
    EXPECT_EQ(bind(probe.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
              0)
        << "port was not released, errno=" << errno;
}
