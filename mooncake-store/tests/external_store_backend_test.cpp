#include <gtest/gtest.h>

#include <cstdlib>
#include <cstring>
#include <utility>
#include "client_service.h"
#include "device/accelerator_registry.h"
#include "embedded_master.h"
#include "storage/external/external_store_backend.h"

namespace mooncake {
namespace {
const TenantId tenant("tenant");

auto OpenPlugin(const std::string& path, const std::string& config,
                const TenantId& tenant_id) {
    return CreateExternalStoreBackend(
        "plugin", {{"plugin_path", path}, {"config_path", config}}, tenant_id);
}

TEST(ExternalStoreBackendTest, RejectsUnknownBackendAndMissingOptions) {
    EXPECT_EQ(CreateExternalStoreBackend("unknown", {}, tenant).error(),
              ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(CreateExternalStoreBackend("plugin", {}, tenant).error(),
              ErrorCode::INVALID_PARAMS);
}

TEST(ExternalStoreBackendTest, OpenRequiresValidConfigurationAndFunctions) {
    EXPECT_FALSE(OpenPlugin("", "test", tenant));
    EXPECT_FALSE(
        OpenPlugin("/missing/external-store-test-library", "test", tenant));
    EXPECT_FALSE(OpenPlugin(EXTERNAL_TEST_LIBRARY, "bad", tenant));
    for (auto fault : {"incomplete", "version", "size"}) {
        setenv("MC_TEST_ABI_FAULT", fault, 1);
        auto missing = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant);
        unsetenv("MC_TEST_ABI_FAULT");
        ASSERT_FALSE(missing) << fault;
        EXPECT_EQ(missing.error(), ErrorCode::NOT_SUPPORTED);
    }
}

TEST(ExternalStoreBackendTest, HostOnlyPluginOmitsRegistrationAndRanges) {
    setenv("MC_TEST_ABI_FAULT", "host", 1);
    auto opened = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant);
    unsetenv("MC_TEST_ABI_FAULT");
    ASSERT_TRUE(opened);
    auto backend = *opened;
    const auto caps = backend->Capabilities();
    EXPECT_FALSE(caps.supports_device_memory);
    EXPECT_FALSE(caps.supports_range_read);
    EXPECT_FALSE(caps.supports_range_write);
    char data{};
    ASSERT_TRUE(backend->RegisterMemory(&data, 1, "*"));
    EXPECT_EQ(
        backend->BatchPutRangesAsync({"key"}, {{{&data, 1}}}, {{0}}).error(),
        ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(
        backend->BatchGetRangesAsync({"key"}, {{{&data, 1}}}, {{0}}).error(),
        ErrorCode::NOT_SUPPORTED);
    EXPECT_TRUE(backend->UnregisterMemory(&data));
}

TEST(ExternalStoreBackendTest, DispatchesWholeAndRangeIOToPluginCallbacks) {
    auto backend = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant).value();
    char byte{};
    const std::vector<Slice> slices{{&byte, 1}};
    ExternalStoreBackend::TaskOutput output;
    auto completes = [&](auto task) {
        return task && backend->Wait(*task, output).at(0).has_value();
    };
    char value[] = "ok";
    ASSERT_TRUE(completes(backend->BatchPutAsync({"key"}, {{{value, 2}}})));
    EXPECT_TRUE(output.actual_sizes.empty());

    char target[] = "--";
    auto get = backend->BatchGetAsync({"key", "key"},
                                      {{}, {{target, sizeof(target) - 1}}});
    ASSERT_TRUE(get);
    auto reads = backend->Wait(*get, output);
    ASSERT_EQ(reads.size(), 2);
    ASSERT_FALSE(reads[0]);
    EXPECT_EQ(reads[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(reads[1]);
    EXPECT_EQ(output.actual_sizes, (std::vector<size_t>{0, 2}));
    EXPECT_STREQ(target, "ok");

    auto ranged = backend->BatchGetRangesAsync(
        {"bad-offsets", "get"}, {slices, slices}, {{37, 38}, {37}});
    ASSERT_TRUE(ranged);
    auto ranges = backend->Wait(*ranged, output);
    ASSERT_EQ(ranges.size(), 2);
    ASSERT_FALSE(ranges[0]);
    EXPECT_EQ(ranges[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(ranges[1]);
    EXPECT_EQ(output.actual_sizes, (std::vector<size_t>{0, 1}));
    EXPECT_EQ(byte, 'g');
    EXPECT_TRUE(
        completes(backend->BatchPutRangesAsync({"put"}, {slices}, {{4096}})));
    EXPECT_TRUE(output.actual_sizes.empty());
}

TEST(ExternalStoreBackendTest, SharedKeyCallbackDistinguishesQueryAndRemove) {
    setenv("MC_TEST_SHARED_KEY_CALLBACK", "1", 1);
    auto opened = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant);
    unsetenv("MC_TEST_SHARED_KEY_CALLBACK");
    ASSERT_TRUE(opened);
    auto backend = std::move(*opened);
    const std::vector<ObjectKey> keys{std::string("a\0b", 3), "missing",
                                      "failed"};
    ExternalStoreTaskGuard query(backend,
                                 backend->BatchExistsAsync(keys).value());
    ExternalStoreTaskGuard remove(backend,
                                  backend->BatchRemoveAsync(keys).value());
    std::weak_ptr<ExternalStoreBackend> weak = backend;
    backend.reset();

    ExternalStoreBackend::TaskOutput output;
    auto removed = remove.Wait(output);
    ASSERT_FALSE(weak.expired());
    ASSERT_EQ(removed.size(), keys.size());
    ASSERT_FALSE(removed[1]);
    EXPECT_EQ(removed[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(output.exists.empty());
    EXPECT_TRUE(output.object_sizes.empty());

    auto queried = query.Wait(output);
    EXPECT_TRUE(weak.expired());
    ASSERT_EQ(queried.size(), keys.size());
    EXPECT_TRUE(queried[0]);
    EXPECT_TRUE(queried[1]);
    ASSERT_FALSE(queried[2]);
    EXPECT_EQ(queried[2].error(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(output.exists, (std::vector<uint8_t>{1, 0, 0}));
    EXPECT_EQ(output.object_sizes, (std::vector<size_t>{8192, 0, 0}));
    EXPECT_TRUE(output.actual_sizes.empty());
}

TEST(ExternalStoreBackendTest, BatchMissingIsAQueryError) {
    auto backend = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant).value();
    auto query = backend->BatchExistsAsync({"batch-missing"});
    ASSERT_TRUE(query);
    ExternalStoreBackend::TaskOutput output;
    auto results = backend->Wait(*query, output);
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(ExternalStoreBackendTest, GuardConsumesTaskBeforeShutdown) {
    auto backend = OpenPlugin(EXTERNAL_TEST_LIBRARY, "test", tenant).value();
    {
        auto task = backend->BatchExistsAsync(
            {std::string("a\0b", 3), "missing", "failed"});
        ASSERT_TRUE(task);
        ExternalStoreTaskGuard guard(backend, *task);
    }
    ASSERT_TRUE(backend->Shutdown());  // Plugin checks every task was consumed.
    EXPECT_TRUE(backend->Shutdown());
    EXPECT_FALSE(backend->BatchExistsAsync({"closed"}));
}

class TestDevice final : public device::AcceleratorDevice {
   public:
    device::AcceleratorVendor Vendor() const override {
        return device::AcceleratorVendor::kHip;
    }
    bool Available(bool) const override { return true; }
    device::PointerInfo QueryPointer(const void* ptr) const override {
        if ((ptr == data || ptr == data + 8) && visible)
            return {device::MemoryKind::kDevice, 0};
        return {};
    }
    int32_t CurrentDeviceId() const override { return 0; }
    void SetContext(int32_t) const override {}
    bool Copy(void* dst, const void* src, size_t size,
              device::CopyDirection) const override {
        if (fail_copy) return false;
        std::memcpy(dst, src, size);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t) const override { return {}; }
    char data[16]{};
    bool visible = true;
    bool fail_copy = false;
};

TEST(ExternalStoreBackendTest, GuardStagesDeviceSlicesUntilWait) {
    static TestDevice gpu;
    static device::AcceleratorDeviceRegistrar registration(gpu);
    (void)device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    auto open = [&](const char* mode) {
        setenv("MC_TEST_ABI_FAULT", mode, 1);
        setenv("MC_EXTERNAL_STORE_BACKEND", "plugin", 1);
        setenv("MC_EXTERNAL_STORE_OPTIONS",
               R"({"config_path":"test","plugin_path":")" EXTERNAL_TEST_LIBRARY
               R"("})",
               1);
        auto client = Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master.master_address(),
                                     nullptr, {}, tenant.value());
        unsetenv("MC_EXTERNAL_STORE_OPTIONS");
        unsetenv("MC_EXTERNAL_STORE_BACKEND");
        unsetenv("MC_TEST_ABI_FAULT");
        return client;
    };
    {
        auto host = open("host");
        ASSERT_TRUE(host);
        gpu.fail_copy = true;
        auto rejected = (*host)->BatchPutExternalRangesAsync(
            {"put"}, {{{gpu.data, 1}}}, {{4096}});
        gpu.fail_copy = false;
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error(), ErrorCode::NOT_SUPPORTED);
    }
    auto client = open("host_ranges");
    ASSERT_TRUE(client);
    ExternalStoreBackend::TaskOutput output;
    std::memcpy(gpu.data, "data", 4);
    auto put = (*client)->BatchPutExternalAsync({"key"}, {{{gpu.data, 4}}});
    ASSERT_TRUE(put);
    ASSERT_TRUE(put->Wait(output).at(0));
    auto range = (*client)->BatchPutExternalRangesAsync(
        {"put"}, {{{gpu.data, 1}}}, {{4096}});
    ASSERT_TRUE(range);
    ASSERT_TRUE(range->Wait(output).at(0));
    auto get = [&] {
        return (*client)->BatchGetExternalRangesAsync(
            {"get"}, {{{gpu.data, 1}}}, {{37}});
    };
    {
        auto abandoned = get();
        ASSERT_TRUE(abandoned);
    }
    EXPECT_EQ(gpu.data[0], 'd');
    auto pending = get();
    ASSERT_TRUE(pending);
    *pending = ExternalStoreTaskGuard{};
    EXPECT_EQ(gpu.data[0], 'd');
    auto explicit_read = get();
    ASSERT_TRUE(explicit_read);
    ASSERT_TRUE(explicit_read->Wait(output).at(0));
    EXPECT_EQ(gpu.data[0], 'g');
    char host{};
    for (auto* dst : {&host, gpu.data}) {
        auto short_read = (*client)->BatchGetExternalRangesAsync(
            {"short"}, {{{dst, 1}}}, {{37}});
        ASSERT_TRUE(short_read);
        auto result = short_read->Wait(output);
        ASSERT_EQ(result.size(), 1);
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::INVALID_READ);
    }
    auto failed = (*client)->BatchGetExternalAsync({"key"}, {{{gpu.data, 4}}});
    ASSERT_TRUE(failed);
    // The waiting thread may not be able to classify the pointer again.
    gpu.visible = false;
    gpu.fail_copy = true;
    auto status = failed->Wait(output);
    gpu.fail_copy = false;
    gpu.visible = true;
    ASSERT_FALSE(status.at(0));
    EXPECT_EQ(status[0].error(), ErrorCode::TRANSFER_FAIL);

    std::memset(gpu.data, '?', sizeof(gpu.data));
    char prefix{};
    auto read = (*client)->BatchGetExternalAsync(
        {"missing", "key"},
        {{{gpu.data, 4}}, {{&prefix, 1}, {gpu.data + 8, 4}}});
    ASSERT_TRUE(read);
    ExternalStoreTaskGuard guard;
    guard = std::move(*read);
    client.reset();
    EXPECT_EQ(gpu.data[8], '?');
    auto results = guard.Wait(output);
    ASSERT_EQ(results.size(), 2);
    EXPECT_FALSE(results[0]);
    ASSERT_TRUE(results[1]);
    EXPECT_EQ(std::memcmp(gpu.data, "????", 4), 0);
    EXPECT_EQ(prefix, 'd');
    EXPECT_EQ(std::memcmp(gpu.data + 8, "ata?", 4), 0);
}

TEST(ExternalStoreBackendTest, ClientMergesQueryResultsPerKey) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    setenv("MC_EXTERNAL_STORE_BACKEND", "plugin", 1);
    const std::string options =
        R"({"config_path":"test","plugin_path":")" EXTERNAL_TEST_LIBRARY
        R"("})";
    setenv("MC_EXTERNAL_STORE_OPTIONS", options.c_str(), 1);
    auto created =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                       master.master_address(), nullptr, {}, tenant.value());
    unsetenv("MC_EXTERNAL_STORE_OPTIONS");
    unsetenv("MC_EXTERNAL_STORE_BACKEND");
    ASSERT_TRUE(created);
    auto client = *created;
    EXPECT_FALSE(client->IsExist("failed"));
    EXPECT_FALSE(client->ProbeKey("failed"));
    auto invalid_probe = client->BatchProbeKey(
        {"missing", std::string("a\0b", 3)}, {ProbeLeaseMode::LastHitOnly, 3});
    ASSERT_EQ(invalid_probe.size(), 2);
    EXPECT_EQ(invalid_probe[1].error(), ErrorCode::INVALID_PARAMS);
    const std::vector<std::string> keys{"missing", "failed",
                                        std::string("a\0b", 3)};
    std::vector<size_t> external_only;
    for (const auto& hits : {client->BatchIsExist(keys, &external_only),
                             client->BatchProbeKey(keys, {})}) {
        ASSERT_EQ(hits.size(), keys.size());
        EXPECT_FALSE(hits[0].value_or(true));
        EXPECT_FALSE(hits[1]);
        EXPECT_TRUE(hits[2].value_or(false));
    }
    EXPECT_EQ(external_only, (std::vector<size_t>{2}));
    // The test plugin rejects batches larger than three on submission.
    const std::vector<std::string> rejected{"a", "b", "c", "d"};
    EXPECT_FALSE(client->BatchProbeKey(rejected, {}).front());

    char data[] = "data";
    auto write = client->BatchPutExternalAsync({"external"}, {{{data, 4}}});
    ASSERT_TRUE(write);
    ExternalStoreBackend::TaskOutput output;
    ASSERT_TRUE(write->Wait(output).at(0));
    char dest[] = "?????";
    std::vector<Slice> slices{{dest, 5}};
    ASSERT_TRUE(client->Get("external", slices));
    EXPECT_STREQ(dest, "data?");
    dest[0] = '?';
    char missing{};
    std::unordered_map<std::string, std::vector<Slice>> targets{
        {"missing", {{&missing, 1}}}, {"external", slices}};
    auto reads = client->BatchGet(
        {"missing", "external", "no-buffer", "external"}, targets);
    ASSERT_EQ(reads.size(), 4);
    EXPECT_FALSE(reads[0]);
    EXPECT_TRUE(reads[1]);
    ASSERT_FALSE(reads[2]);
    EXPECT_EQ(reads[2].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(reads[3]);
    EXPECT_STREQ(dest, "data?");
}

TEST(ExternalStoreBackendTest, GuardCanWaitAfterClientDestruction) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    setenv("MC_EXTERNAL_STORE_BACKEND", "plugin", 1);
    const std::string options =
        R"({"config_path":"test","plugin_path":")" EXTERNAL_TEST_LIBRARY
        R"("})";
    setenv("MC_EXTERNAL_STORE_OPTIONS", options.c_str(), 1);
    auto client =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                       master.master_address(), nullptr, {}, tenant.value());
    unsetenv("MC_EXTERNAL_STORE_OPTIONS");
    unsetenv("MC_EXTERNAL_STORE_BACKEND");
    ASSERT_TRUE(client);
    auto guard = (*client)->BatchRemoveExternalAsync(
        {std::string("r\0m", 3), "missing", "failed"});
    ASSERT_TRUE(guard);
    std::weak_ptr<Client> weak = *client;
    client.reset();
    ASSERT_TRUE(weak.expired());

    ExternalStoreBackend::TaskOutput output;
    auto statuses = guard->Wait(output);
    ASSERT_EQ(statuses.size(), 3);
    EXPECT_TRUE(statuses[0]);
    ASSERT_FALSE(statuses[2]);
    EXPECT_EQ(statuses[2].error(), ErrorCode::TRANSFER_FAIL);
}

}  // namespace
}  // namespace mooncake
