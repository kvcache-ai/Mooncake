#pragma once

#include <functional>
#include <mutex>
#include <string>
#include <thread>

namespace mooncake {

class Environ;
struct ShmRegisterRequest;

// P2P's one-request subset of the Store UDS transport. The wire format and
// ownership of the mapped segment stay with the P2P clients.
namespace p2p_uds {

int ListenBacklog(const Environ& env);

class Connection {
   public:
    explicit Connection(int fd) : fd_(fd) {}
    ~Connection();
    Connection(const Connection&) = delete;
    Connection& operator=(const Connection&) = delete;
    Connection(Connection&& other) noexcept;

    int fd() const { return fd_; }
    void close();

    bool send_registration(int fd, ShmRegisterRequest& request);
    bool receive_status(int& status);

    // Returns one owned descriptor, or -1 with no descriptors retained.
    int receive_registration(ShmRegisterRequest& request) const;
    void send_status(int status) const;

   private:
    int fd_;
};

Connection Connect(const std::string& name);

// RealClient serializes Start and Stop with its lifecycle mutex. The worker
// never takes that mutex, including while a registration is draining.
class Acceptor {
   public:
    using Handler = std::function<void(const Connection&)>;
    ~Acceptor();
    bool start(const std::string& name, int backlog, Handler handler);
    bool stop();
    bool running() const;
    bool joinable() const { return thread_.joinable(); }

   private:
    Connection accept_();
    void run_(Handler handler);

    int listener_ = -1;
    mutable std::mutex mutex_;
    bool running_ = false;
    int active_fd_ = -1;  // Borrowed only while holding mutex_.
    std::jthread thread_;
};

}  // namespace p2p_uds
}  // namespace mooncake
