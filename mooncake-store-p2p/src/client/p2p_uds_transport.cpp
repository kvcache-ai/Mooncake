#include "client/p2p_uds_transport.h"

#include <glog/logging.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstring>
#include <exception>
#include <utility>

#include "client/p2p_pyclient.h"
#include "environ.h"

namespace mooncake::p2p_uds {
namespace {

int OpenSocket(const std::string& name, sockaddr_un& addr, socklen_t& len) {
    if (name.size() > sizeof(addr.sun_path) - 2) {
        LOG(ERROR) << "IPC socket path too long";
        return -1;
    }
    addr = {};
    addr.sun_family = AF_UNIX;
    memcpy(addr.sun_path + 1, name.data(), name.size());
    len = static_cast<socklen_t>(offsetof(sockaddr_un, sun_path) + 1 +
                                 name.size());

    const int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        LOG(ERROR) << "Failed to create IPC socket: " << strerror(errno);
    }
    return fd;
}

void CloseIpcFd(int& fd, const char* resource) {
    const int closing_fd = std::exchange(fd, -1);
    if (closing_fd >= 0 && close(closing_fd) != 0) {
        LOG(ERROR) << "Failed to close IPC " << resource << ": "
                   << strerror(errno);
    }
}

void ShutdownSocket(int fd, const char* resource) {
    if (fd < 0) return;
    int result;
    do {
        result = shutdown(fd, SHUT_RDWR);
    } while (result < 0 && errno == EINTR);
    if (result < 0) {
        LOG(ERROR) << "Failed to shut down IPC " << resource << ": "
                   << strerror(errno);
    }
}

}  // namespace

int ListenBacklog(const Environ& env) {
    constexpr int DEFAULT_LISTEN_BACKLOG = 128;
    if (auto value = env.Get("MOONCAKE_UDS_LISTEN_BACKLOG")) {
        auto parsed = TryParseEnvironmentValue<int>(*value);
        if (parsed && *parsed > 0) return *parsed;
        LOG(WARNING) << "Invalid MOONCAKE_UDS_LISTEN_BACKLOG, using "
                     << DEFAULT_LISTEN_BACKLOG;
    }
    return DEFAULT_LISTEN_BACKLOG;
}

Connection::Connection(Connection&& other) noexcept
    : fd_(std::exchange(other.fd_, -1)) {}

Connection::~Connection() { close(); }

void Connection::close() { CloseIpcFd(fd_, "connection"); }

Connection Connect(const std::string& name) {
    sockaddr_un addr;
    socklen_t len;
    Connection connection(OpenSocket(name, addr, len));
    if (connection.fd() < 0) return connection;

    // Bound connect when the listen queue is full. The registration and its
    // integer acknowledgement have no separate send or receive deadline.
    const timeval connect_timeout{5, 0};
    if (setsockopt(connection.fd(), SOL_SOCKET, SO_SNDTIMEO, &connect_timeout,
                   sizeof(connect_timeout)) != 0) {
        LOG(ERROR) << "Failed to set IPC connect timeout: " << strerror(errno);
        return Connection(-1);
    }
    LOG(INFO) << "Connecting to IPC socket: " << name;
    if (connect(connection.fd(), reinterpret_cast<sockaddr*>(&addr), len) < 0) {
        const int error = errno;
        if (error == EAGAIN || error == EINPROGRESS) {
            LOG(ERROR) << "Timed out connecting to RealClient IPC socket "
                       << name;
        } else {
            LOG(ERROR) << "Failed to connect to RealClient IPC socket " << name
                       << ": " << strerror(error);
        }
        return Connection(-1);
    }

    const timeval send_timeout{};
    if (setsockopt(connection.fd(), SOL_SOCKET, SO_SNDTIMEO, &send_timeout,
                   sizeof(send_timeout)) != 0) {
        LOG(ERROR) << "Failed to clear IPC connect timeout: "
                   << strerror(errno);
        return Connection(-1);
    }
    return connection;
}

bool Connection::send_registration(int fd, ShmRegisterRequest& request) {
    iovec iov{&request, sizeof(request)};
    alignas(cmsghdr) char control[CMSG_SPACE(sizeof(fd))]{};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);

    auto* cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(fd));
    memcpy(CMSG_DATA(cmsg), &fd, sizeof(fd));

    ssize_t sent;
    do {
        sent = sendmsg(fd_, &msg, MSG_NOSIGNAL);
    } while (sent < 0 && errno == EINTR);
    if (sent < 0) {
        LOG(ERROR) << "Failed to send FD to RealClient: " << strerror(errno);
        return false;
    }
    if (sent != static_cast<ssize_t>(sizeof(request))) {
        LOG(ERROR) << "Incomplete IPC registration sent: " << sent << "/"
                   << sizeof(request);
        return false;
    }
    return true;
}

bool Connection::receive_status(int& status) {
    auto* bytes = reinterpret_cast<char*>(&status);
    size_t received = 0;
    while (received < sizeof(status)) {
        const ssize_t count =
            recv(fd_, bytes + received, sizeof(status) - received, 0);
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) {
            LOG(ERROR) << "Failed to receive response from RealClient: "
                       << strerror(errno);
            return false;
        }
        if (count == 0) {
            LOG(ERROR) << "Incomplete IPC response from RealClient: "
                       << received << "/" << sizeof(status);
            return false;
        }
        received += static_cast<size_t>(count);
    }
    return true;
}

int Connection::receive_registration(ShmRegisterRequest& request) const {
    iovec iov{&request, sizeof(request)};
    // Accept enough control space to detect a second fd even when the
    // one-fd control message has padding.
    alignas(cmsghdr) char control[CMSG_SPACE(2 * sizeof(int))]{};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);

    ssize_t received;
    do {
        received = recvmsg(fd_, &msg, 0);
    } while (received < 0 && errno == EINTR);
    if (received < 0) {
        LOG(ERROR) << "Failed to receive IPC registration: " << strerror(errno);
        return -1;
    }

    if (received == 0 && msg.msg_controllen == 0) {
        // A normal Stop also wakes a blocked recvmsg with EOF.
        LOG(INFO) << "IPC connection closed before registration";
        return -1;
    }

    int received_fd = -1;
    size_t descriptor_count = 0;
    bool valid_control = true;
    for (auto* cmsg = CMSG_FIRSTHDR(&msg); cmsg;
         cmsg = CMSG_NXTHDR(&msg, cmsg)) {
        const size_t offset = reinterpret_cast<const char*>(cmsg) - control;
        if (cmsg->cmsg_len < CMSG_LEN(0) || offset > msg.msg_controllen ||
            cmsg->cmsg_len > msg.msg_controllen - offset) {
            valid_control = false;
            break;
        }
        if (cmsg->cmsg_level != SOL_SOCKET || cmsg->cmsg_type != SCM_RIGHTS) {
            continue;
        }
        const size_t descriptor_bytes = cmsg->cmsg_len - CMSG_LEN(0);
        if (descriptor_bytes == 0 || descriptor_bytes % sizeof(int) != 0) {
            valid_control = false;
        }
        for (size_t i = 0; i < descriptor_bytes / sizeof(int); ++i) {
            int fd;
            memcpy(&fd, CMSG_DATA(cmsg) + i * sizeof(fd), sizeof(fd));
            if (++descriptor_count == 1) {
                received_fd = fd;
            } else {
                CloseIpcFd(fd, "extra SHM descriptor");
            }
        }
    }

    // Linux closes rights that do not fit in the control buffer. The fds it
    // did deliver still belong to this process even if the message is invalid.
    if (received != static_cast<ssize_t>(sizeof(request)) ||
        (msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) || !valid_control ||
        descriptor_count != 1) {
        LOG(ERROR) << "Invalid IPC registration: received=" << received << "/"
                   << sizeof(request) << ", flags=" << msg.msg_flags
                   << ", valid_control=" << valid_control
                   << ", delivered_fds=" << descriptor_count;
        CloseIpcFd(received_fd, "rejected SHM descriptor");
        return -1;
    }
    return received_fd;
}

void Connection::send_status(int status) const {
    const auto* bytes = reinterpret_cast<const char*>(&status);
    size_t sent = 0;
    while (sent < sizeof(status)) {
        const ssize_t count =
            send(fd_, bytes + sent, sizeof(status) - sent, MSG_NOSIGNAL);
        if (count < 0 && errno == EINTR) continue;
        if (count < 0) {
            LOG(ERROR) << "Failed to send IPC response: " << strerror(errno);
            return;
        }
        if (count == 0) {
            LOG(ERROR) << "Incomplete IPC response sent: " << sent << "/"
                       << sizeof(status);
            return;
        }
        sent += static_cast<size_t>(count);
    }
}

Acceptor::~Acceptor() { stop(); }

bool Acceptor::start(const std::string& name, int backlog, Handler handler) {
    if (listener_ >= 0 || backlog <= 0 || !handler) {
        LOG(ERROR) << "Invalid IPC listener start: listener=" << listener_
                   << ", backlog=" << backlog
                   << ", handler=" << static_cast<bool>(handler);
        return false;
    }

    sockaddr_un addr;
    socklen_t len;
    listener_ = OpenSocket(name, addr, len);
    if (listener_ < 0) return false;

    if (bind(listener_, reinterpret_cast<sockaddr*>(&addr), len) != 0) {
        LOG(ERROR) << "Failed to bind IPC socket: " << strerror(errno);
        CloseIpcFd(listener_, "listener");
        return false;
    }
    if (listen(listener_, backlog) != 0) {
        LOG(ERROR) << "Failed to listen on IPC socket: " << strerror(errno);
        CloseIpcFd(listener_, "listener");
        return false;
    }

    try {
        std::lock_guard lock(mutex_);
        thread_ = std::jthread(&Acceptor::run_, this, std::move(handler));
        running_ = true;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start IPC worker, socket=" << name << ": "
                   << e.what();
        CloseIpcFd(listener_, "listener");
        return false;
    }
    LOG(INFO) << "IPC server is listening at " << name
              << ", backlog=" << backlog;
    return true;
}

Connection Acceptor::accept_() {
    const int fd = accept(listener_, nullptr, nullptr);
    if (fd < 0) {
        const int error = errno;
        if (error != EINTR && running()) {
            LOG(ERROR) << "IPC accept failed: " << strerror(error);
        }
        return Connection(-1);
    }

    Connection connection(fd);
    const timeval receive_timeout{5, 0};
    if (setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &receive_timeout,
                   sizeof(receive_timeout)) != 0) {
        LOG(ERROR) << "Failed to set IPC receive timeout: " << strerror(errno);
        return Connection(-1);
    }
    return connection;
}

bool Acceptor::running() const {
    std::lock_guard lock(mutex_);
    return running_;
}

bool Acceptor::stop() {
    if (listener_ < 0) return true;
    {
        std::lock_guard lock(mutex_);
        running_ = false;
        // Only borrow these descriptors while their owners cannot close them.
        ShutdownSocket(listener_, "listener");
        ShutdownSocket(active_fd_, "connection");
    }

    // The worker needs mutex_ to withdraw the connection. A handler already
    // inside mmap or registration must finish before Real releases mappings.
    if (thread_.joinable()) {
        try {
            thread_.join();
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to join IPC worker, listener=" << listener_
                       << ": " << e.what();
            return false;
        }
    }
    CloseIpcFd(listener_, "listener");
    LOG(INFO) << "IPC server stopped";
    return true;
}

void Acceptor::run_(Handler handler) {
    while (running()) {
        auto connection = accept_();
        if (connection.fd() < 0) continue;

        {
            std::lock_guard lock(mutex_);
            if (!running_) break;
            active_fd_ = connection.fd();
        }
        try {
            handler(connection);
        } catch (const std::exception& e) {
            LOG_EVERY_N(ERROR, 100)
                << "IPC registration handler failed, fd=" << connection.fd()
                << ": " << e.what();
        }
        {
            std::lock_guard lock(mutex_);
            active_fd_ = -1;
        }
        // Only the worker closes the connection, after withdrawing the fd.
    }
}

}  // namespace mooncake::p2p_uds
