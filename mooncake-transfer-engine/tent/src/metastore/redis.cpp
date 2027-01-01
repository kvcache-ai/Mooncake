// Copyright 2025 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/metastore/redis.h"

#include <glog/logging.h>
#include <signal.h>
#include <sys/socket.h>

#include <algorithm>
#include <cerrno>
#include <ctime>
#include <memory>

namespace mooncake {
namespace tent {

namespace {

// How long to wait for the server each time: for a reply, for sending a command
// and, on a reconnect, for the TCP connect.
constexpr timeval kRedisTimeout{3, 0};

constexpr std::chrono::seconds kMinReconnectDelay{1};
constexpr std::chrono::seconds kMaxReconnectDelay{30};

// hiredis writes to the socket without MSG_NOSIGNAL. A command on a connection
// that the server has closed can therefore raise SIGPIPE, and the default
// action for that signal ends the process. The store does not rely on the
// application, or on another part of the engine, to ignore it: while an object
// of this class exists, SIGPIPE is blocked for the calling thread, so the write
// just fails with EPIPE, and the destructor takes the SIGPIPE that is pending
// for the thread by then. The signal action of the process and the masks of
// other threads stay as they are.
//
// A SIGPIPE that was pending before is left alone, and the one from the write
// then stays pending as well. One that somebody sends to this thread or to the
// whole process during the call may be taken too.
class SigpipeBlock {
   public:
    SigpipeBlock() {
        sigemptyset(&sigpipe_);
        sigaddset(&sigpipe_, SIGPIPE);
        blocked_ = pthread_sigmask(SIG_BLOCK, &sigpipe_, &old_mask_) == 0;
        // Only a signal that was blocked before can be pending already.
        if (blocked_ && sigismember(&old_mask_, SIGPIPE) == 1) {
            sigset_t pending;
            was_pending_ = sigpending(&pending) == 0 &&
                           sigismember(&pending, SIGPIPE) == 1;
        }
    }

    ~SigpipeBlock() {
        if (!blocked_) return;
        const int saved_errno = errno;
        if (!was_pending_) {
            // Takes the signal if there is one, and never waits for one.
            const timespec no_wait{0, 0};
            sigtimedwait(&sigpipe_, nullptr, &no_wait);
        }
        pthread_sigmask(SIG_SETMASK, &old_mask_, nullptr);
        errno = saved_errno;
    }

    SigpipeBlock(const SigpipeBlock &) = delete;
    SigpipeBlock &operator=(const SigpipeBlock &) = delete;

   private:
    sigset_t sigpipe_;
    sigset_t old_mask_;
    bool blocked_ = false;
    bool was_pending_ = false;
};

}  // namespace

// RAII wrapper for redisReply
class RedisReplyGuard {
   public:
    explicit RedisReplyGuard(redisReply *reply) : reply_(reply) {}
    ~RedisReplyGuard() {
        if (reply_) freeReplyObject(reply_);
    }

    redisReply *get() const { return reply_; }
    redisReply *operator->() const { return reply_; }
    operator bool() const { return reply_ != nullptr; }

    // Non-copyable
    RedisReplyGuard(const RedisReplyGuard &) = delete;
    RedisReplyGuard &operator=(const RedisReplyGuard &) = delete;

   private:
    redisReply *reply_;
};

RedisMetaStore::RedisMetaStore() : connected_(false), client_(nullptr) {}

redisReply *RedisMetaStore::command(const char *format, ...) {
    va_list ap;
    va_start(ap, format);
    redisReply *reply = runCommand(format, ap);
    va_end(ap);
    if (!reply && reconnect()) {
        va_start(ap, format);
        reply = runCommand(format, ap);
        va_end(ap);
        if (!reply) {
            deferReconnect(Status::MetadataError(
                "Redis sent no reply on the new connection" LOC_MARK));
        } else if (reply->type == REDIS_REPLY_ERROR) {
            // A server at its client limit accepts a connection, answers with
            // an error and closes it. That error cannot be told from one that
            // leaves the connection usable, so the connection is kept: if the
            // server has closed it, the next command finds out. The next
            // reconnect has to wait, though, and longer every time this
            // happens.
            startPause();
            LOG(WARNING) << "Redis answered the first command on a new "
                            "connection with an error, no reconnect for "
                         << reconnect_delay_.count() << " s";
        }
    }
    // Being able to connect is not enough to end the backoff, and neither is an
    // error reply: the server may accept connections and still not answer any
    // command, or reject every command.
    if (reply && reply->type != REDIS_REPLY_ERROR) {
        if (reconnect_unconfirmed_) {
            reconnect_unconfirmed_ = false;
            LOG(WARNING) << "Reconnected to Redis";
        }
        // The server is usable. That also ends a pause which an error reply
        // has started on this connection.
        reconnect_delay_ = std::chrono::seconds(0);
        next_reconnect_ = {};
    }
    return reply;
}

bool RedisMetaStore::reconnect() {
    closeConnection();
    if (std::chrono::steady_clock::now() < next_reconnect_) return false;
    const Status status = openConnection(/*reconnecting=*/true);
    if (!status.ok()) deferReconnect(status);
    reconnect_unconfirmed_ = status.ok();
    return status.ok();
}

void RedisMetaStore::startPause() {
    reconnect_delay_ = std::clamp(reconnect_delay_ * 2, kMinReconnectDelay,
                                  kMaxReconnectDelay);
    next_reconnect_ = std::chrono::steady_clock::now() + reconnect_delay_;
}

void RedisMetaStore::deferReconnect(const Status &reason) {
    closeConnection();
    startPause();
    LOG(WARNING) << "Redis is not usable, next attempt in "
                 << reconnect_delay_.count() << " s: " << reason.ToString();
}

redisReply *RedisMetaStore::runCommand(const char *format, va_list ap) {
    if (!client_) return nullptr;
    SigpipeBlock sigpipe_block;
    return static_cast<redisReply *>(redisvCommand(client_, format, ap));
}

RedisMetaStore::~RedisMetaStore() { disconnect(); }

Status RedisMetaStore::connect(const std::string &endpoint) {
    return connect(endpoint, "", "", 0);
}

Status RedisMetaStore::connect(const std::string &endpoint,
                               const std::string &password, uint8_t db_index) {
    return connect(endpoint, "", password, db_index);
}

Status RedisMetaStore::connect(const std::string &endpoint,
                               const std::string &username,
                               const std::string &password, uint8_t db_index) {
    std::lock_guard<std::mutex> lock(client_mutex_);
    if (connected_) {
        return Status::MetadataError(
            "Redis connection already established" LOC_MARK);
    }

    // Input validation
    if (endpoint.empty()) {
        return Status::MetadataError(
            std::string("Redis endpoint cannot be empty") + LOC_MARK);
    }

    // Remove password length restriction - let Redis server handle validation
    // Password validation is now handled by Redis server itself

    if (db_index > REDIS_MAX_DB_INDEX) {
        return Status::MetadataError(
            std::string("Redis database index out of range (0-255)") +
            LOC_MARK);
    }

    endpoint_ = endpoint;
    username_ = username;
    password_ = password;
    db_index_ = db_index;
    CHECK_STATUS(openConnection(/*reconnecting=*/false));

    reconnect_delay_ = std::chrono::seconds(0);
    next_reconnect_ = {};
    connected_ = true;
    return Status::OK();
}

Status RedisMetaStore::openConnection(bool reconnecting) {
    // For AUTH and SELECT below.
    SigpipeBlock sigpipe_block;
    auto hostname_port = parseHostNameWithPort(endpoint_, REDIS_DEFAULT_PORT);
    // The first connection has no time limit, because the process exits when it
    // fails (MetaStore::Create()) and a slow server is no reason for that.
    client_ =
        reconnecting
            ? redisConnectWithTimeout(hostname_port.first.c_str(),
                                      hostname_port.second, kRedisTimeout)
            : redisConnect(hostname_port.first.c_str(), hostname_port.second);
    if (!client_) {
        std::string message = "Redis cannot connect to endpoint";
        return Status::MetadataError(message + LOC_MARK);
    }
    if (client_->err) {
        std::string message =
            "Redis connection failed: " + std::string(client_->errstr);
        closeConnection();
        return Status::MetadataError(message + LOC_MARK);
    }

    // Set before AUTH and SELECT: other callers wait for client_mutex_ during a
    // reconnect.
    if (reconnecting && redisSetTimeout(client_, kRedisTimeout) != REDIS_OK) {
        closeConnection();
        return Status::MetadataError(
            "Redis command timeout could not be set" LOC_MARK);
    }

    // Authenticate if password is provided
    if (!password_.empty()) {
        redisReply *reply = nullptr;
        if (!username_.empty()) {
            reply = (redisReply *)redisCommand(
                client_, "AUTH %b %b", username_.data(), username_.size(),
                password_.data(), password_.size());
        } else {
            reply = (redisReply *)redisCommand(
                client_, "AUTH %b", password_.data(), password_.size());
        }
        RedisReplyGuard reply_guard(reply);

        if (!reply || reply->type == REDIS_REPLY_ERROR) {
            // Don't leak specific error details that might contain sensitive
            // info
            std::string message = reply ? "Redis authentication failed"
                                        : "Redis did not answer AUTH";
            closeConnection();
            return Status::MetadataError(message + LOC_MARK);
        }
    }

    // Select database if db_index is not 0
    if (db_index_ != REDIS_DEFAULT_DB_INDEX) {
        redisReply *reply =
            (redisReply *)redisCommand(client_, "SELECT %d", db_index_);
        RedisReplyGuard reply_guard(reply);

        if (!reply || reply->type == REDIS_REPLY_ERROR) {
            std::string message =
                "Redis failed to select database " + std::to_string(db_index_);
            closeConnection();
            return Status::MetadataError(message + LOC_MARK);
        }
    }

    // The connection works without these two. hiredis marks the context as
    // failed when it cannot set a socket option, and would then refuse every
    // command, so clear the mark.
    //
    // With keepalive, a command on a connection that the server closed while it
    // was idle can raise SIGPIPE, since hiredis writes without MSG_NOSIGNAL.
    // SigpipeBlock keeps that signal away from the application.
    if (!reconnecting && redisSetTimeout(client_, kRedisTimeout) != REDIS_OK) {
        LOG(WARNING) << "Redis command timeout could not be set";
        client_->err = 0;
    }
    if (redisEnableKeepAlive(client_) != REDIS_OK) {
        LOG(WARNING) << "Redis keepalive could not be enabled";
        client_->err = 0;
    }
    return Status::OK();
}

Status RedisMetaStore::disconnect() {
    std::lock_guard<std::mutex> lock(client_mutex_);
    closeConnection();
    connected_ = false;
    return Status::OK();
}

void RedisMetaStore::closeConnection() {
    reconnect_unconfirmed_ = false;
    if (!client_) return;
    // Without REDIS_CONNECTED, fd may not be ours: hiredis 0.14 leaves it at 0
    // if the host name does not resolve.
    if (client_->err && (client_->flags & REDIS_CONNECTED)) {
        // TCP keeps trying to deliver a command that got no reply, even after
        // close(). It could reach the server after a newer command and undo it,
        // so reset the connection, which discards what was not delivered yet.
        const linger reset{1, 0};
        ::setsockopt(client_->fd, SOL_SOCKET, SO_LINGER, &reset, sizeof(reset));
    }
    redisFree(client_);
    client_ = nullptr;
}

Status RedisMetaStore::handleRedisReply(redisReply *reply,
                                        const std::string &operation) const {
    if (!reply) {
        return Status::MetadataError("Redis " + operation +
                                     " failed: connection error" + LOC_MARK);
    }

    if (reply->type == REDIS_REPLY_ERROR) {
        // Filter out potentially sensitive information from Redis error
        // messages
        std::string error_msg = reply->str ? reply->str : "unknown error";

        // Generic error message to avoid leaking sensitive information
        std::string message = "Redis " + operation + " failed: operation error";

        // Log detailed error for debugging (ensure logs are properly secured)
        LOG(WARNING) << "Redis operation failed - " << operation << ": "
                     << error_msg;

        return Status::MetadataError(message + LOC_MARK);
    }

    return Status::OK();
}

Status RedisMetaStore::get(const std::string &key, std::string &value) {
    std::lock_guard<std::mutex> lock(client_mutex_);
    if (!connected_) {
        return Status::MetadataError("Redis connection not available" LOC_MARK);
    }

    // Use binary-safe formatting to prevent command injection
    redisReply *resp = command("GET %b", key.data(), key.size());
    RedisReplyGuard reply_guard(resp);

    Status status = handleRedisReply(resp, "GET '" + key + "'");
    if (!status.ok()) {
        return status;
    }

    if (resp->type == REDIS_REPLY_NIL) {
        return Status::InvalidEntry(key);
    }

    // Use (str, len): redis values are binary-safe and may contain NULs.
    value = std::string(resp->str, resp->len);
    return Status::OK();
}

Status RedisMetaStore::set(const std::string &key, const std::string &value) {
    std::lock_guard<std::mutex> lock(client_mutex_);
    if (!connected_) {
        return Status::MetadataError("Redis connection not available" LOC_MARK);
    }

    // Use binary-safe formatting to prevent command injection
    redisReply *resp = command("SET %b %b", key.data(), key.size(),
                               value.data(), value.size());
    RedisReplyGuard reply_guard(resp);

    return handleRedisReply(resp, "SET '" + key + "'");
}

Status RedisMetaStore::remove(const std::string &key) {
    std::lock_guard<std::mutex> lock(client_mutex_);
    if (!connected_) {
        return Status::MetadataError("Redis connection not available" LOC_MARK);
    }

    // Use binary-safe formatting to prevent command injection
    redisReply *resp = command("DEL %b", key.data(), key.size());
    RedisReplyGuard reply_guard(resp);

    return handleRedisReply(resp, "DEL '" + key + "'");
}
}  // namespace tent
}  // namespace mooncake
