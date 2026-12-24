#pragma once

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <optional>
#include <thread>

#include <poll.h>
#include <spawn.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <glog/logging.h>

namespace mooncake::testing {

struct TestChildReady {
    uint64_t port = 0;
    uint64_t tier_id_first = 0;
    uint64_t tier_id_second = 0;
};

// The child owns one end of a socket on stdin. Closing the parent end requests
// an ordinary shutdown. The death signal also covers a child stuck in startup.
inline bool SetUpTestChild() {
    if (prctl(PR_SET_PDEATHSIG, SIGKILL) == -1) {
        PLOG(ERROR) << "Could not set the test child parent death signal";
        return false;
    }
    pollfd parent{STDIN_FILENO, POLLIN, 0};
    int result;
    do {
        result = poll(&parent, 1, 0);
    } while (result == -1 && errno == EINTR);
    if (result == -1) {
        PLOG(ERROR) << "Could not check the test parent channel";
        return false;
    }
    if (parent.revents & (POLLHUP | POLLERR | POLLNVAL)) {
        LOG(ERROR) << "Test parent exited during child startup";
        return false;
    }
    return true;
}

inline bool SignalReadyAndWaitForParent(const TestChildReady& ready) {
    ssize_t sent;
    do {
        sent = send(STDIN_FILENO, &ready, sizeof(ready), MSG_NOSIGNAL);
    } while (sent == -1 && errno == EINTR);
    if (sent != sizeof(ready)) {
        PLOG_IF(ERROR, sent == -1) << "Could not report test child readiness";
        LOG_IF(ERROR, sent >= 0) << "Incomplete test child readiness message";
        return false;
    }

    char unused;
    ssize_t received;
    do {
        received = recv(STDIN_FILENO, &unused, sizeof(unused), 0);
    } while (received == -1 && errno == EINTR);
    if (received != 0) {
        PLOG_IF(ERROR, received == -1) << "Could not read test parent channel";
        LOG_IF(ERROR, received > 0) << "Unexpected message from test parent";
        return false;
    }
    return true;
}

class ScopedTestProcess {
   public:
    ScopedTestProcess() = default;
    ScopedTestProcess(const ScopedTestProcess&) = delete;
    ScopedTestProcess& operator=(const ScopedTestProcess&) = delete;
    ~ScopedTestProcess() { Stop(); }

    std::optional<TestChildReady> Start(const char* mode) {
        if (!Stop()) return std::nullopt;

        int channels[2];
        if (socketpair(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC, 0, channels) ==
            -1) {
            PLOG(ERROR) << "Could not open a test child channel";
            return std::nullopt;
        }

        posix_spawn_file_actions_t actions;
        int error = posix_spawn_file_actions_init(&actions);
        if (error == 0) {
            // CLOEXEC closes both original descriptors in the child.
            error = posix_spawn_file_actions_adddup2(&actions, channels[1],
                                                     STDIN_FILENO);
            if (error == 0) {
                const char* executable = "/proc/self/exe";
                char* args[] = {const_cast<char*>(executable),
                                const_cast<char*>(mode), nullptr};
                error = posix_spawn(&pid_, executable, &actions, nullptr, args,
                                    environ);
            }
            posix_spawn_file_actions_destroy(&actions);
        }
        close(channels[1]);
        if (error != 0) {
            LOG(ERROR) << "Could not spawn test child " << mode << ": "
                       << std::strerror(error);
            close(channels[0]);
            pid_ = -1;
            return std::nullopt;
        }

        channel_ = channels[0];
        auto ready = wait_for_ready_();
        if (!ready) Stop();
        return ready;
    }

    bool Stop() {
        if (channel_ >= 0) {
            close(channel_);
            channel_ = -1;
        }
        if (pid_ <= 0) return true;

        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        int status = 0;
        while (std::chrono::steady_clock::now() < deadline) {
            const pid_t result = waitpid(pid_, &status, WNOHANG);
            if (result == pid_) return report_exit_(status);
            if (result == -1 && errno != EINTR) return report_wait_error_();
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }

        LOG(ERROR) << "Test child " << pid_ << " did not stop before deadline";
        if (kill(pid_, SIGKILL) == -1 && errno != ESRCH) {
            PLOG(ERROR) << "Could not terminate test child " << pid_;
            return false;
        }
        pid_t result;
        do {
            result = waitpid(pid_, &status, 0);
        } while (result == -1 && errno == EINTR);
        if (result == pid_) {
            report_exit_(status);
        } else {
            report_wait_error_();
        }
        return false;
    }

   private:
    std::optional<TestChildReady> wait_for_ready_() const {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        pollfd child{channel_, POLLIN, 0};
        for (;;) {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now());
            if (remaining.count() <= 0) break;
            const int result =
                poll(&child, 1, static_cast<int>(remaining.count()));
            if (result == -1 && errno == EINTR) continue;
            if (result == -1) {
                PLOG(ERROR) << "Could not wait for test child " << pid_;
                return std::nullopt;
            }
            if (result == 0) break;

            TestChildReady ready;
            const ssize_t received =
                recv(channel_, &ready, sizeof(ready), MSG_TRUNC | MSG_DONTWAIT);
            if (received == -1) {
                if (errno == EINTR || errno == EAGAIN) continue;
                PLOG(ERROR)
                    << "Could not read readiness from test child " << pid_;
                return std::nullopt;
            }
            if (received == sizeof(ready) && ready.port > 0 &&
                ready.port <= UINT16_MAX) {
                return ready;
            }
            LOG(ERROR) << "Test child " << pid_
                       << " exited or sent invalid readiness data";
            return std::nullopt;
        }
        LOG(ERROR) << "Test child " << pid_ << " did not report readiness";
        return std::nullopt;
    }

    bool report_exit_(int status) {
        const auto pid = pid_;
        pid_ = -1;
        if (WIFEXITED(status) && WEXITSTATUS(status) == 0) return true;
        if (WIFEXITED(status)) {
            LOG(ERROR) << "Test child " << pid << " exited with status "
                       << WEXITSTATUS(status);
        } else if (WIFSIGNALED(status)) {
            LOG(ERROR) << "Test child " << pid << " died from signal "
                       << WTERMSIG(status);
        }
        return false;
    }

    bool report_wait_error_() {
        const int error = errno;
        PLOG(ERROR) << "Could not reap test child " << pid_;
        if (error == ECHILD) pid_ = -1;
        return false;
    }

    pid_t pid_ = -1;
    int channel_ = -1;
};

}  // namespace mooncake::testing
