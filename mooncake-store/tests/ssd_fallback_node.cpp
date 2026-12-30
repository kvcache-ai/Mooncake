#include <json/json.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <iostream>
#include <memory>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "client_buffer.h"
#include "real_client.h"

using mooncake::RealClient;

Json::Value parse(const std::string& text) {
    Json::CharReaderBuilder builder;
    Json::Value value;
    std::string error;
    std::istringstream input(text);
    if (!Json::parseFromStream(builder, input, &value, &error)) {
        throw std::runtime_error(error);
    }
    return value;
}

void emit(const Json::Value& value) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    std::cout << Json::writeString(builder, value) << std::endl;
}

Json::Value strings(const std::vector<std::string>& values) {
    Json::Value result(Json::arrayValue);
    for (const auto& value : values) result.append(value);
    return result;
}

int main(int argc, char** argv) {
    if (argc != 2) return 2;
    const auto config = parse(argv[1]);
    auto client = RealClient::create();
    const auto cold_root = config.get("cold_root", "").asString();
    const int setup = client->setup_real(
        config["endpoint"].asString(), "P2PHANDSHAKE", 0, 32 * 1024 * 1024,
        "tcp", "", config["master"].asString(), nullptr, "", !cold_root.empty(),
        cold_root);
    if (setup != 0) {
        emit(Json::Value("setup failed: " + std::to_string(setup)));
        return 3;
    }
    std::vector<std::string> segments;
    if (config.get("storage", false).asBool()) {
        const int mount = client->allocateAndMountSegment(
            32 * 1024 * 1024, "tcp", "cpu:0", segments);
        if (mount != 0) return 4;
    }
    Json::Value ready;
    ready["ready"] = true;
    ready["pid"] = static_cast<Json::Int64>(::getpid());
    ready["segments"] = strings(segments);
    ready["endpoint"] = config["endpoint"];
    emit(ready);
    for (std::string line; std::getline(std::cin, line);) {
        Json::Value reply;
        try {
            const auto request = parse(line);
            const auto op = request["op"].asString();
            const auto key = request.get("key", "").asString();
            Json::Value result;
            if (op == "quit") break;
            if (op == "put") {
                std::string payload(
                    request.get("value_bytes", 4096).asUInt64(),
                    static_cast<char>(request.get("byte", 42).asUInt()));
                mooncake::ReplicateConfig policy;
                policy.replica_num = request.get("replicas", 1).asUInt();
                result["rc"] =
                    client->put(key, std::span<const char>(payload), policy);
            } else if (op == "query") {
                auto queries = client->batch_query({key});
                if (queries.size() != 1 || !queries[0]) {
                    result["found"] = false;
                    if (!queries.empty())
                        result["error"] =
                            mooncake::toString(queries[0].error());
                } else {
                    result["found"] = true;
                    result["replicas"] = Json::Value(Json::arrayValue);
                    for (const auto& replica : queries[0]->replicas) {
                        Json::Value item;
                        item["id"] = static_cast<Json::UInt64>(replica.id);
                        item["complete"] =
                            replica.status == mooncake::ReplicaStatus::COMPLETE;
                        item["bytes"] = static_cast<Json::UInt64>(
                            mooncake::calculate_total_size(replica));
                        if (replica.is_memory_replica()) {
                            item["type"] = "MEMORY";
                            item["endpoint"] =
                                replica.get_memory_descriptor()
                                    .buffer_descriptor.transport_endpoint_;
                        } else if (replica.is_local_disk_replica()) {
                            item["type"] = "LOCAL_DISK";
                            item["endpoint"] =
                                replica.get_local_disk_descriptor()
                                    .transport_endpoint;
                        } else {
                            item["type"] = "OTHER";
                        }
                        result["replicas"].append(item);
                    }
                }
            } else if (op == "get") {
                const auto start = std::chrono::steady_clock::now();
                auto value = client->get_buffer(key);
                result["elapsed_ms"] =
                    std::chrono::duration<double, std::milli>(
                        std::chrono::steady_clock::now() - start)
                        .count();
                result["found"] = static_cast<bool>(value);
                if (value) {
                    const auto* data =
                        static_cast<const unsigned char*>(value->ptr());
                    const auto byte = request.get("byte", 42).asUInt();
                    result["length"] = static_cast<Json::UInt64>(value->size());
                    result["matches"] =
                        std::all_of(data, data + value->size(),
                                    [byte](unsigned char actual) {
                                        return actual == byte;
                                    });
                }
            } else if (op == "get_batch" || op == "get_into") {
                const auto start = std::chrono::steady_clock::now();
                std::vector<std::string> keys{key, key};
                if (request.isMember("keys")) {
                    keys.clear();
                    for (const auto& item : request["keys"])
                        keys.push_back(item.asString());
                }
                std::vector<unsigned char> storage;
                std::vector<std::shared_ptr<mooncake::BufferHandle>> values;
                if (op == "get_into") {
                    constexpr size_t size = 4096;
                    storage.resize(keys.size() * size);
                    std::vector<void*> buffers;
                    for (size_t i = 0; i < keys.size(); ++i)
                        buffers.push_back(storage.data() + i * size);
                    if (client->register_buffer(storage.data(),
                                                storage.size()) != 0)
                        throw std::runtime_error("register_buffer failed");
                    auto lengths = client->batch_get_into(
                        keys, buffers, std::vector<size_t>(keys.size(), size));
                    if (client->unregister_buffer(storage.data()) != 0)
                        throw std::runtime_error("unregister_buffer failed");
                    for (size_t i = 0; i < lengths.size(); ++i) {
                        values.push_back(
                            lengths[i] == static_cast<int64_t>(size)
                                ? std::make_shared<mooncake::BufferHandle>(
                                      buffers.at(i), size, [] {})
                                : nullptr);
                    }
                } else {
                    values = client->batch_get_buffer(keys);
                }
                result["elapsed_ms"] =
                    std::chrono::duration<double, std::milli>(
                        std::chrono::steady_clock::now() - start)
                        .count();
                bool found = !keys.empty() && values.size() == keys.size();
                bool matches = found;
                result["items"] = Json::Value(Json::arrayValue);
                for (size_t i = 0; i < values.size(); ++i) {
                    const auto& value = values[i];
                    Json::Value item;
                    item["key"] = keys.at(i);
                    item["found"] = static_cast<bool>(value);
                    item["length"] =
                        static_cast<Json::UInt64>(value ? value->size() : 0);
                    bool item_matches = false;
                    if (value) {
                        const auto* data =
                            static_cast<const unsigned char*>(value->ptr());
                        const auto byte =
                            request["bytes"].isArray()
                                ? request["bytes"]
                                         [static_cast<Json::ArrayIndex>(i)]
                                             .asUInt()
                                : request.get("byte", 42).asUInt();
                        item_matches =
                            value->size() == 4096 &&
                            std::all_of(data, data + value->size(),
                                        [byte](unsigned char actual) {
                                            return actual == byte;
                                        });
                    }
                    item["matches"] = item_matches;
                    found = found && static_cast<bool>(value);
                    matches = matches && item_matches;
                    result["items"].append(item);
                }
                result["found"] = found;
                result["matches"] = matches;
                result["length"] = matches ? 4096 : 0;
            } else if (op == "unmount") {
                result["rc"] = client->unmountAndFreeSegment(segments);
                if (result["rc"].asInt() == 0) segments.clear();
            } else {
                throw std::runtime_error("unknown operation");
            }
            reply["ok"] = true;
            reply["result"] = result;
        } catch (const std::exception& error) {
            reply["ok"] = false;
            reply["error"] = error.what();
        }
        emit(reply);
    }
    return 0;
}
