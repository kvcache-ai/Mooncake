// Copyright 2026 KVCache.AI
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

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

#include "tent/common/config.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transfer_engine.h"

namespace mooncake::tent {
namespace {

class TempConfigFile {
   public:
    explicit TempConfigFile(const std::string& content) {
        auto unique_name =
            "tent-c-api-config-" +
            std::to_string(
                std::chrono::steady_clock::now().time_since_epoch().count()) +
            ".json";
        path_ = std::filesystem::temp_directory_path() / unique_name;
        std::ofstream ofs(path_);
        ofs << content;
    }

    ~TempConfigFile() {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    std::string path() const { return path_.string(); }

   private:
    std::filesystem::path path_;
};

std::string buildLoopbackTcpConfigJson() {
    nlohmann::json cfg = {
        {"metadata_type", "p2p"},
        {"rpc_server_hostname", "127.0.0.1"},
        {"rpc_server_port", 0},
        {"merge_requests", false},
        {"submit_segment_size", 256},
        {"enable_progress_worker", false},
        {"enable_runtime_queue", false},
        {"transports",
         {
             {"tcp", {{"enable", true}}},
             {"rdma", {{"enable", false}}},
             {"shm", {{"enable", false}}},
             {"nvlink", {{"enable", false}}},
             {"mnnvl", {{"enable", false}}},
             {"hp_tcp", {{"enable", false}}},
             {"fabric", {{"enable", false}}},
             {"io_uring", {{"enable", false}}},
             {"gds", {{"enable", false}}},
         }},
    };
    return cfg.dump(2);
}

TEST(TentCApiTest, CreateEngineLoadsConfigFromFile) {
    TempConfigFile config_file(buildLoopbackTcpConfigJson());

    // Run in a dedicated thread so thread_local C API settings start clean.
    std::thread worker([&]() {
        tent_load_config_from_file(config_file.path().c_str());
        tent_engine_t engine = tent_create_engine();
        ASSERT_NE(engine, nullptr);
        ASSERT_EQ(tent_available(engine), 1);

        char addr_buf[64]{};
        uint16_t port = 0;
        ASSERT_EQ(tent_rpc_server_addr_port(engine, addr_buf, sizeof(addr_buf),
                                            &port),
                  0);
        EXPECT_STREQ(addr_buf, "127.0.0.1");
        EXPECT_GT(port, 0u);

        std::string report;
        ASSERT_TRUE(static_cast<TransferEngineImpl*>(engine)
                        ->getConfigReportJson(report)
                        .ok());
        const auto settings = nlohmann::json::parse(report).at("settings");
        EXPECT_EQ(settings.at("mooncake.tent.merge_requests").at("effective"),
                  false);
        EXPECT_EQ(settings.at("mooncake.tent.merge_requests").at("source"),
                  "caller_config");
        EXPECT_EQ(
            settings.at("mooncake.tent.submit_segment_size").at("effective"),
            256);
        EXPECT_EQ(settings.at("mooncake.tent.submit_segment_size").at("source"),
                  "caller_config");

        tent_destroy_engine(engine);

        // Explicit key overrides from tent_set_config must layer on top of the
        // loaded file config.
        tent_set_config("submit_segment_size", "512");
        tent_engine_t overridden = tent_create_engine();
        ASSERT_NE(overridden, nullptr);
        ASSERT_EQ(tent_available(overridden), 1);

        std::string override_report;
        ASSERT_TRUE(static_cast<TransferEngineImpl*>(overridden)
                        ->getConfigReportJson(override_report)
                        .ok());
        const auto override_settings =
            nlohmann::json::parse(override_report).at("settings");
        EXPECT_EQ(override_settings.at("mooncake.tent.merge_requests")
                      .at("effective"),
                  false);
        EXPECT_EQ(override_settings.at("mooncake.tent.submit_segment_size")
                      .at("effective"),
                  512);

        tent_destroy_engine(overridden);
    });
    worker.join();
}

TEST(TentCApiTest, NullConfigAndNotificationPointersDoNotThrow) {
    TempConfigFile config_file(buildLoopbackTcpConfigJson());

    std::thread worker([&]() {
        ASSERT_NO_THROW(tent_load_config_from_file(config_file.path().c_str()));
        ASSERT_NO_THROW(tent_load_config_from_file(nullptr));
        ASSERT_NO_THROW(tent_set_config(nullptr, "value"));
        ASSERT_NO_THROW(tent_set_config("submit_segment_size", nullptr));

        // Reload valid config and verify null notification name returns -1
        // instead of throwing std::logic_error across the extern "C" boundary.
        tent_load_config_from_file(config_file.path().c_str());
        tent_engine_t engine = tent_create_engine();
        ASSERT_NE(engine, nullptr);
        ASSERT_EQ(tent_available(engine), 1);

        int rc = 0;
        ASSERT_NO_THROW(
            rc = tent_send_notifs(engine, LOCAL_SEGMENT_ID, nullptr, "hello"));
        EXPECT_EQ(rc, -1);

        ASSERT_NO_THROW(
            rc = tent_send_notifs(engine, LOCAL_SEGMENT_ID, "name", nullptr));
        EXPECT_EQ(rc, -1);

        tent_destroy_engine(engine);
    });
    worker.join();
}

TEST(TentCApiTest, StringGettersAlwaysNulTerminateAndRejectZeroLength) {
    TempConfigFile config_file(buildLoopbackTcpConfigJson());

    std::thread worker([&]() {
        tent_load_config_from_file(config_file.path().c_str());
        tent_engine_t engine = tent_create_engine();
        ASSERT_NE(engine, nullptr);
        ASSERT_EQ(tent_available(engine), 1);

        char tiny_buf[4];
        uint16_t port = 0;
        EXPECT_EQ(tent_segment_name(engine, tiny_buf, 0), -1);
        EXPECT_EQ(tent_rpc_server_addr_port(engine, tiny_buf, 0, &port), -1);

        std::memset(tiny_buf, 'X', sizeof(tiny_buf));
        ASSERT_EQ(tent_segment_name(engine, tiny_buf, sizeof(tiny_buf)), 0);
        EXPECT_EQ(tiny_buf[sizeof(tiny_buf) - 1], '\0');
        EXPECT_STREQ(tiny_buf, "127");

        std::memset(tiny_buf, 'X', sizeof(tiny_buf));
        port = 0;
        ASSERT_EQ(tent_rpc_server_addr_port(engine, tiny_buf, sizeof(tiny_buf),
                                            &port),
                  0);
        EXPECT_EQ(tiny_buf[sizeof(tiny_buf) - 1], '\0');
        EXPECT_STREQ(tiny_buf, "127");
        EXPECT_GT(port, 0u);

        std::array<char, 4096> mem{};
        ASSERT_EQ(tent_register_memory(engine, mem.data(), mem.size()), 0);
        tent_segment_info_t info{};
        ASSERT_EQ(tent_get_segment_info(engine, LOCAL_SEGMENT_ID, &info), 0);
        ASSERT_EQ(info.num_buffers, 1);
        EXPECT_LT(
            strnlen(info.buffers[0].location, sizeof(info.buffers[0].location)),
            sizeof(info.buffers[0].location));
        tent_free_segment_info(&info);
        EXPECT_EQ(tent_unregister_memory(engine, mem.data(), mem.size()), 0);

        tent_destroy_engine(engine);
    });
    worker.join();
}

}  // namespace
}  // namespace mooncake::tent
