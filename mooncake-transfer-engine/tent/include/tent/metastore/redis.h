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

#ifndef TENT_REDIS_H
#define TENT_REDIS_H

#include <glog/logging.h>
#include <hiredis/hiredis.h>

#include <atomic>
#include <chrono>
#include <cstdarg>
#include <mutex>
#include <string>

#include "tent/runtime/metastore.h"
#include "tent/common/utils/ip.h"

namespace mooncake {
namespace tent {

// Redis configuration constants
constexpr uint8_t REDIS_MAX_DB_INDEX = 255;
constexpr uint8_t REDIS_DEFAULT_DB_INDEX = 0;
constexpr int REDIS_DEFAULT_PORT = 6379;

// A write of the store can raise SIGPIPE. The store takes that signal itself,
// so an application does not have to ignore SIGPIPE to use this class (see
// SigpipeBlock in redis.cpp).
class RedisMetaStore : public MetaStore {
   public:
    RedisMetaStore();

    virtual ~RedisMetaStore();

    virtual Status connect(const std::string &endpoint);

    Status connect(const std::string &endpoint, const std::string &username,
                   const std::string &password, uint8_t db_index);

    Status connect(const std::string &endpoint, const std::string &password,
                   uint8_t db_index);

    Status disconnect();

    virtual Status get(const std::string &key, std::string &value);

    virtual Status set(const std::string &key, const std::string &value);

    virtual Status remove(const std::string &key);

   protected:
    // Test seam: run a Redis command on client_. Virtual so tests can inject a
    // fake that fabricates replies without a live server.
    virtual redisReply *runCommand(const char *format, va_list ap);

    // connect() has succeeded and disconnect() has not been called since. Stays
    // true while the connection is down.
    std::atomic<bool> connected_;

   private:
    // Variadic forwarder to runCommand(). If there is no reply, it reconnects
    // and sends the command once more, so only use it for idempotent commands.
    redisReply *command(const char *format, ...);

    // Opens client_ and sends AUTH and SELECT as needed.
    Status openConnection(bool reconnecting);

    // Replaces client_ after a failed command. Returns false if that did not
    // work or if the pause after the last failure is not over yet.
    bool reconnect();

    // Starts the next pause, which is twice as long as the one before, from
    // 1 s up to 30 s.
    void startPause();

    // Closes client_ and starts the next pause.
    void deferReconnect(const Status &reason);

    // Null when the connection is closed.
    redisContext *client_;
    // hiredis' synchronous redisContext is NOT thread-safe: concurrent
    // redisCommand() calls corrupt its shared command/reply buffers. tent's
    // RDMA workers call get() concurrently, so serialize client_ with this
    // lock. It also guards the members below.
    std::mutex client_mutex_;

    // Arguments of connect(), for reconnecting.
    std::string endpoint_;
    std::string username_;
    std::string password_;
    uint8_t db_index_{REDIS_DEFAULT_DB_INDEX};

    // get() runs on the transfer path. Without a pause between reconnects,
    // every caller would wait for the timeouts in turn while Redis is away.
    // reconnect_delay_ is the length of the last pause and next_reconnect_ its
    // end. A reply that is not an error ends the pause and sets the length
    // back to 0, so that the next pause is the shortest one again.
    std::chrono::seconds reconnect_delay_{0};
    std::chrono::steady_clock::time_point next_reconnect_;
    // A reconnect has replaced client_, and no command has succeeded on the new
    // connection yet.
    bool reconnect_unconfirmed_{false};

    // Helper function for handling Redis replies
    Status handleRedisReply(redisReply *reply,
                            const std::string &operation) const;

    void closeConnection();
};
}  // namespace tent
}  // namespace mooncake

#endif  // TENT_REDIS_H
