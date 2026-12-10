#include <gtest/gtest.h>

#include <cstdlib>
#include <utility>
#include "client_service.h"
#include "embedded_master.h"
#include "storage/external/external_store_backend.h"

namespace mooncake {
namespace {
const TenantId tenant("tenant");

TEST(ExternalStoreBackendTest, OpenRequiresValidConfigurationAndFunctions) {
    EXPECT_FALSE(ExternalStoreBackend::Open("", "test", tenant));
    EXPECT_FALSE(ExternalStoreBackend::Open(
        "/missing/external-store-test-library", "test", tenant));
    EXPECT_FALSE(
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "bad", tenant));
    setenv("MC_TEST_ABI_FAULT", "incomplete", 1);
    auto missing =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant);
    unsetenv("MC_TEST_ABI_FAULT");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::NOT_SUPPORTED);
}

TEST(ExternalStoreBackendTest, DispatchesWholeAndRangeIOToPluginCallbacks) {
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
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
    auto opened =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant);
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
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
    auto query = backend->BatchExistsAsync({"batch-missing"});
    ASSERT_TRUE(query);
    ExternalStoreBackend::TaskOutput output;
    auto results = backend->Wait(*query, output);
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(ExternalStoreBackendTest, GuardConsumesTaskBeforeShutdown) {
    auto backend =
        ExternalStoreBackend::Open(EXTERNAL_TEST_LIBRARY, "test", tenant)
            .value();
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

TEST(ExternalStoreBackendTest, GuardCanWaitAfterClientDestruction) {
    EmbeddedMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfig{}));
    setenv("MC_EXTERNAL_STORE_PLUGIN", EXTERNAL_TEST_LIBRARY, 1);
    setenv("MC_EXTERNAL_STORE_OPTIONS", R"({"config_path":"test"})", 1);
    auto client =
        Client::Create("127.0.0.1", "P2PHANDSHAKE", "tcp", std::nullopt,
                       master.master_address(), nullptr, {}, tenant.value());
    unsetenv("MC_EXTERNAL_STORE_OPTIONS");
    unsetenv("MC_EXTERNAL_STORE_PLUGIN");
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
