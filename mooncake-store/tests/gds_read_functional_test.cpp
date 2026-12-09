#include "real_client.h"
#include "test_server_helpers.h"
#include "tenant_id.h"

#include <cuda_runtime.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/wait.h>
#include <sys/mman.h>
#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>

namespace mooncake {
namespace {
const std::vector<std::string> kKeys = {"aligned", "unaligned", "large"};
const std::vector<size_t> kSizes = {65536, 65549, 1024 * 1024};
// InProcMaster uses the default single-tenant configuration.
const std::string kTenant = "default";

std::vector<char> Payload(size_t index) {
    std::vector<char> value(kSizes[index]);
    for (size_t i = 0; i < value.size(); ++i)
        value[i] = (i * 29 + index * 71) % 251;
    return value;
}

void Configure(const std::string& path) {
    setenv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "offset_allocator_storage_backend", 1);
    setenv("MOONCAKE_ENABLE_GDS_READ", "1", 1);
    setenv("MOONCAKE_ENABLE_GDS_WRITE", "0", 1);
    setenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", path.c_str(), 1);
    setenv("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES", "67108864", 1);
    setenv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES", "16777216", 1);
    setenv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1", 1);
    setenv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS", "1", 1);
}

void Require(bool condition, const std::string& message) {
    if (!condition) throw std::runtime_error(message);
}

// Executed in a fresh process: CUDA, RPC threads, allocator and Store index
// are all independent of the requesting client process.
int RunOwner(const std::string& path) {
    try {
        Configure(path);
        testing::InProcMaster master;
        Require(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(1)
                                 .set_http_metadata_port(0)
                                 .build()),
                "master startup");
        RealClient owner;
        Require(owner.setup_real("127.0.0.1", "P2PHANDSHAKE", 16 << 20,
                                 16 << 20, "tcp", "", master.master_address(),
                                 nullptr, "", true, path, kTenant) == 0,
                "owner setup");
        Require(owner.file_storage_ && owner.file_storage_->IsGdsEnabled(),
                "owner cuFile context required to exercise read-only config");
        void* source = nullptr;
        Require(cudaMalloc(&source, kSizes.back()) == cudaSuccess,
                "source alloc");
        Require(owner.register_buffer(source, kSizes.back()) == 0,
                "source registration");
        for (size_t i = 0; i < kKeys.size(); ++i) {
            auto value = Payload(i);
            Require(cudaMemcpy(source, value.data(), value.size(),
                               cudaMemcpyHostToDevice) == cudaSuccess,
                    "source copy");
            auto put =
                owner.batch_put_from({kKeys[i]}, {source}, {value.size()});
            Require(put.size() == 1 && put.front() == 0, "normal GPU PUT");
            // The caller may reuse GPU KV memory when PUT returns, before
            // background CPU-to-SSD offload finishes.
            Require(cudaMemset(source, 0xee, value.size()) == cudaSuccess,
                    "source reuse");
            Require(cudaDeviceSynchronize() == cudaSuccess,
                    "source synchronize");
        }
        Require(owner.unregister_buffer(source) == 0, "source unregister");
        Require(cudaFree(source) == cudaSuccess, "source free");
        for (size_t i = 0; i < kKeys.size(); ++i) {
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(30);
            bool on_disk = false;
            std::string memory_segment;
            while (std::chrono::steady_clock::now() < deadline) {
                auto query = owner.client_->Query(kKeys[i]);
                if (query) {
                    for (const auto& replica : query->replicas) {
                        on_disk |= replica.is_local_disk_replica();
                        if (replica.is_memory_replica()) {
                            memory_segment = owner.local_hostname;
                        }
                    }
                }
                if (on_disk) break;
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
            Require(on_disk && !memory_segment.empty(),
                    "background SSD offload");
            auto pinned = owner.acquire_local_disk_read(
                {TenantId(kTenant).MakeScopedKey(kKeys[i])},
                {static_cast<int64_t>(kSizes[i])});
            Require(pinned.has_value(), "owner read pin");
            const int record_fd =
                open((path + "/kv_cache.data").c_str(), O_RDONLY);
            Require(record_fd >= 0, "open CPU-written record");
            char header_bytes[RecordHeader::SIZE];
            const auto header_read =
                pread(record_fd, header_bytes, sizeof(header_bytes),
                      pinned->records.front().offset);
            close(record_fd);
            Require(header_read == sizeof(header_bytes), "read record header");
            Require(RecordHeader::ReadFrom(header_bytes).flags ==
                        RecordHeader::kFlagHasCrc,
                    "GDS reads enabled must retain the ordinary CRC writer");
            Require(owner.complete_local_disk_read(pinned->id),
                    "owner pin release");
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            Require(
                owner.batch_replica_clear({kKeys[i]}, memory_segment).size() ==
                    1,
                "remove RAM replica to force SSD reload");
        }
        Require(cudaMalloc(&source, kSizes.back()) == cudaSuccess,
                "local read alloc");
        Require(owner.register_buffer(source, kSizes.back()) == 0,
                "local read registration");
        for (size_t i = 0; i < kKeys.size(); ++i) {
            Require(owner.get_into(kKeys[i], source, kSizes[i]) >= 0,
                    "same-process GPU GET");
            std::vector<char> actual(kSizes[i]);
            Require(cudaMemcpy(actual.data(), source, actual.size(),
                               cudaMemcpyDeviceToHost) == cudaSuccess,
                    "local read copy");
            Require(actual == Payload(i), "local read bytes");
        }
        Require(owner.get_gds_read_count() > 0, "same-process GDS route");
        Require(owner.unregister_buffer(source) == 0, "local read unregister");
        Require(cudaFree(source) == cudaSuccess, "local read free");
        {
            std::ofstream ready(path + "/ready.tmp");
            ready << master.master_address() << '\n'
                  << owner.local_rpc_addr << '\n';
        }
        std::filesystem::rename(path + "/ready.tmp", path + "/ready");
        char done;
        (void)::read(STDIN_FILENO, &done, 1);
        owner.tearDownAll();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "OWNER FAILED: " << error.what() << std::endl;
        return 1;
    }
}

struct OwnerProcess {
    pid_t pid = -1;
    int stop = -1;
    std::string path;
    ~OwnerProcess() {
        if (stop >= 0) close(stop);
        if (pid > 0) {
            int status;
            for (int i = 0; i < 100; ++i) {
                if (waitpid(pid, &status, WNOHANG) != 0) return;
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }
            kill(pid, SIGKILL);
            waitpid(pid, &status, 0);
        }
    }
};

TEST(GdsReadFunctionalTest, SeparateStoreProcessGpuReadAndFallback) {
    if (!getenv("MOONCAKE_RUN_GDS_FUNCTIONAL")) {
        GTEST_SKIP()
            << "Set MOONCAKE_RUN_GDS_FUNCTIONAL=1 on a CUDA/cuFile host";
    }
    const char* test_dir = getenv("MOONCAKE_GDS_TEST_DIR");
    std::string directory_template =
        std::string(test_dir ? test_dir : "/tmp") +
        "/mooncake-gds-functional-XXXXXX";
    std::vector<char> directory_buffer(directory_template.begin(),
                                       directory_template.end());
    directory_buffer.push_back('\0');
    char* directory = directory_buffer.data();
    ASSERT_NE(mkdtemp(directory), nullptr);
    OwnerProcess owner;
    owner.path = directory;
    int pipe_fds[2];
    ASSERT_EQ(pipe(pipe_fds), 0);
    owner.pid = fork();
    ASSERT_GE(owner.pid, 0);
    if (owner.pid == 0) {
        dup2(pipe_fds[0], STDIN_FILENO);
        close(pipe_fds[0]);
        close(pipe_fds[1]);
        const int log =
            open((owner.path + "/owner.log").c_str(), O_CREAT | O_WRONLY, 0600);
        dup2(log, STDOUT_FILENO);
        dup2(log, STDERR_FILENO);
        close(log);
        execl("/proc/self/exe", "gds_read_functional_test", "--owner",
              directory, nullptr);
        _exit(127);
    }
    close(pipe_fds[0]);
    owner.stop = pipe_fds[1];
    std::cout << "Functional artifacts: " << owner.path << std::endl;
    for (int i = 0; i < 600 && !std::filesystem::exists(owner.path + "/ready");
         ++i) {
        int status;
        ASSERT_EQ(waitpid(owner.pid, &status, WNOHANG), 0) << "See owner.log";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    std::ifstream ready(owner.path + "/ready");
    std::string master_address, owner_address;
    ASSERT_TRUE(std::getline(ready, master_address));
    ASSERT_TRUE(std::getline(ready, owner_address));
    Configure(owner.path);
    RealClient reader;
    ASSERT_EQ(reader.setup_real("127.0.0.1", "P2PHANDSHAKE", 0, 16 << 20, "tcp",
                                "", master_address, nullptr, "", false,
                                owner.path, kTenant),
              0);
    ASSERT_NE(reader.local_rpc_addr, owner_address);
    ASSERT_TRUE(reader.file_storage_->IsGdsEnabled());
    void* gpu = nullptr;
    constexpr size_t kGpuBytes = 4 << 20;
    ASSERT_EQ(cudaMalloc(&gpu, kGpuBytes), cudaSuccess);
    ASSERT_EQ(reader.register_buffer(gpu, kGpuBytes), 0);
    std::vector<std::vector<void*>> buffers;
    std::vector<std::vector<size_t>> sizes;
    for (size_t i = 0; i < kKeys.size(); ++i) {
        char* base = static_cast<char*>(gpu) + i * (1 << 20);
        const size_t first = kSizes[i] / 2;
        // First/last keys coalesce. The middle key has a gap and unaligned
        // size.
        buffers.push_back({base, base + first + (i == 1 ? 4096 : 0)});
        sizes.push_back({first, kSizes[i] - first});
    }
    auto read_and_verify = [&]() {
        ASSERT_EQ(cudaMemset(gpu, 0, kGpuBytes), cudaSuccess);
        auto results =
            reader.batch_get_into_multi_buffers(kKeys, buffers, sizes, true);
        ASSERT_EQ(results.size(), kKeys.size());
        for (size_t i = 0; i < kKeys.size(); ++i) {
            ASSERT_GE(results[i], 0) << "key=" << kKeys[i];
            std::vector<char> actual(kSizes[i]);
            ASSERT_EQ(cudaMemcpy(actual.data(), buffers[i][0], sizes[i][0],
                                 cudaMemcpyDeviceToHost),
                      cudaSuccess);
            ASSERT_EQ(cudaMemcpy(actual.data() + sizes[i][0], buffers[i][1],
                                 sizes[i][1], cudaMemcpyDeviceToHost),
                      cudaSuccess);
            EXPECT_EQ(actual, Payload(i)) << "key=" << kKeys[i];
        }
    };
    read_and_verify();
    ASSERT_GT(reader.get_gds_read_count(), 0);
    EXPECT_EQ(reader.get_gds_read_bytes(), 1179661);
    EXPECT_EQ(reader.get_offload_rpc_read_count(), 0);
    const int64_t direct = reader.get_gds_read_count();

    // Exhaust the bounded owner pins: a real high-level GET must fall back
    // to SSD -> Store RAM -> requester GPU and still return identical bytes.
    std::vector<UUID> held;
    const std::string scoped = TenantId(kTenant).MakeScopedKey(kKeys.front());
    for (int i = 0; i < 64; ++i) {
        auto lease = reader.client_requester_->acquire_local_disk_read(
            owner_address, {scoped}, {65536});
        ASSERT_TRUE(lease);
        held.push_back(lease->id);
    }
    read_and_verify();
    EXPECT_EQ(reader.get_gds_read_count(), direct);
    EXPECT_GT(reader.get_gds_read_fallback_count(), 0);
    EXPECT_GT(reader.get_offload_rpc_read_count(), 0);
    for (const auto& id : held) {
        auto result = reader.client_requester_->complete_local_disk_read(
            owner_address, id);
        ASSERT_TRUE(result && *result);
    }
    read_and_verify();
    EXPECT_GT(reader.get_gds_read_count(), direct);

    if (GetEnvOr<bool>("MOONCAKE_GDS_READ_STAGING", false) ||
        GetEnvOr<bool>("MOONCAKE_GDS_READ_BATCH", false)) {
        if (GetEnvOr<bool>("MOONCAKE_GDS_READ_STAGING", false))
            ASSERT_GT(reader.file_storage_->GetGdsStagedReadCount(), 0);
        // Independently allocated, non-strided destinations and odd tails.
        // Concurrent requests share one public client and its bounded pool.
        struct Target {
            std::vector<std::vector<void*>> bases, pointers;
        };
        std::vector<Target> targets(8);
        for (auto& target : targets) {
            for (size_t i = 0; i < kKeys.size(); ++i) {
                std::vector<void*> bases, pointers;
                for (auto length : sizes[i]) {
                    void* base = nullptr;
                    ASSERT_EQ(cudaMalloc(&base, length + 64), cudaSuccess);
                    ASSERT_EQ(cudaMemset(base, 0xa5, length + 64), cudaSuccess);
                    ASSERT_EQ(reader.register_buffer(base, length + 64), 0);
                    bases.push_back(base);
                    pointers.push_back(static_cast<char*>(base) + 16);
                }
                target.bases.push_back(bases);
                target.pointers.push_back(pointers);
            }
        }
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        std::vector<std::future<std::vector<int>>> reads;
        for (auto& target : targets) {
            auto* pointer = &target;
            reads.push_back(std::async(std::launch::async, [&, pointer] {
                cudaSetDevice(0);
                return reader.batch_get_into_multi_buffers(
                    kKeys, pointer->pointers, sizes, true);
            }));
        }
        // Always drain all requests before checking or freeing any destination.
        std::vector<std::vector<int>> results;
        for (auto& read : reads) results.push_back(read.get());
        for (size_t t = 0; t < targets.size(); ++t) {
            ASSERT_EQ(results[t].size(), kKeys.size());
            for (size_t i = 0; i < kKeys.size(); ++i) {
                EXPECT_EQ(results[t][i], kSizes[i]);
                std::vector<char> actual;
                for (size_t f = 0; f < sizes[i].size(); ++f) {
                    const auto length = sizes[i][f];
                    std::vector<unsigned char> host(length + 64);
                    auto* base = targets[t].bases[i][f];
                    ASSERT_EQ(cudaMemcpy(host.data(), base, host.size(),
                                         cudaMemcpyDeviceToHost), cudaSuccess);
                    for (size_t j = 0; j < 16; ++j) EXPECT_EQ(host[j], 0xa5);
                    for (size_t j = length + 16; j < host.size(); ++j)
                        EXPECT_EQ(host[j], 0xa5);
                    actual.insert(actual.end(), host.begin() + 16,
                                  host.begin() + 16 + length);
                    EXPECT_EQ(reader.unregister_buffer(base), 0);
                    EXPECT_EQ(cudaFree(base), cudaSuccess);
                }
                EXPECT_EQ(actual, Payload(i));
            }
        }
        if (GetEnvOr<bool>("MOONCAKE_GDS_READ_STAGING", false)) {
            auto original = reader.file_storage_;
            const char* limit = getenv("MOONCAKE_GDS_READ_STAGE_BYTES");
            const std::string saved_limit = limit ? limit : "";
            setenv("MOONCAKE_GDS_READ_STAGE_BYTES", "4096", 1);
            reader.file_storage_ = std::make_shared<FileStorage>(
                original->config_, reader.client_, reader.local_rpc_addr);
            ASSERT_TRUE(reader.file_storage_->Init());
            const auto prior = reader.get_gds_read_fallback_count();
            read_and_verify();
            EXPECT_GT(reader.get_gds_read_fallback_count(), prior);
            EXPECT_EQ(reader.file_storage_->GetGdsStagedReadCount(), 0);
            reader.file_storage_ = original;
            if (saved_limit.empty()) unsetenv("MOONCAKE_GDS_READ_STAGE_BYTES");
            else setenv("MOONCAKE_GDS_READ_STAGE_BYTES", saved_limit.c_str(), 1);
        }
    }

    // A different locally configured file must trigger the ordinary reload,
    // not a successful read from an unrelated inode.
    auto correct_storage = reader.file_storage_;
    auto wrong_config = correct_storage->config_;
    wrong_config.storage_filepath += "/wrong-file";
    std::filesystem::create_directory(wrong_config.storage_filepath);
    const int wrong_fd =
        open((wrong_config.storage_filepath + "/kv_cache.data").c_str(),
             O_CREAT | O_RDWR, 0600);
    ASSERT_GE(wrong_fd, 0);
    ASSERT_EQ(ftruncate(wrong_fd, 1 << 20), 0);
    close(wrong_fd);
    reader.file_storage_ = std::make_shared<FileStorage>(
        wrong_config, reader.client_, reader.local_rpc_addr);
    ASSERT_TRUE(reader.file_storage_->Init());
    const auto before_wrong_file = reader.get_gds_read_count();
    const auto before_fallback = reader.get_gds_read_fallback_count();
    read_and_verify();
    EXPECT_EQ(reader.get_gds_read_count(), before_wrong_file);
    EXPECT_GT(reader.get_gds_read_fallback_count(), before_fallback);
    reader.file_storage_ = correct_storage;
    reader.file_storage_->config_.enable_gds_read = false;
    read_and_verify();
    EXPECT_EQ(reader.get_gds_read_count(), before_wrong_file);
    reader.file_storage_->config_.enable_gds_read = true;

    // Wrong host or different inode must never write a successful result.
    auto lease = reader.client_requester_->acquire_local_disk_read(
        owner_address, {scoped}, {65536});
    ASSERT_TRUE(lease);
    auto wrong = *lease;
    wrong.host_boot_id = "another-host";
    EXPECT_FALSE(reader.file_storage_->ReadDiskLease(wrong, {{{gpu, 65536}}}));
    wrong = *lease;
    ++wrong.inode;
    EXPECT_FALSE(reader.file_storage_->ReadDiskLease(wrong, {{{gpu, 65536}}}));
    auto completed = reader.client_requester_->complete_local_disk_read(
        owner_address, lease->id);
    ASSERT_TRUE(completed && *completed);

    // Dummy clients use separately registered SHM, not register_buffer().
    // Keep their ordinary SSD reload path working with GDS enabled.
    constexpr size_t kShmBytes = 2 << 20;
    constexpr uint64_t kDummyBase = 0x10000000;
    const UUID dummy_id = generate_uuid();
    const int shm_fd = memfd_create("gds-read-shm-regression", MFD_CLOEXEC);
    ASSERT_GE(shm_fd, 0);
    ASSERT_EQ(ftruncate(shm_fd, kShmBytes), 0);
    void* mapped =
        mmap(nullptr, kShmBytes, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ASSERT_TRUE(reader.map_shm_internal(shm_fd, kDummyBase, kShmBytes, true,
                                        dummy_id));  // consumes fd
    auto shm_result = reader.batch_get_into_multi_buffers_dummy_helper(
        {kKeys.front()}, {{kDummyBase}}, {{kSizes.front()}}, true,
        kInvalidPhysicalDeviceId, dummy_id);
    ASSERT_EQ(shm_result.size(), 1);
    ASSERT_TRUE(shm_result.front());
    EXPECT_EQ(std::vector<char>(static_cast<char*>(mapped),
                                static_cast<char*>(mapped) + kSizes.front()),
              Payload(0));
    auto allocated = reader.acquire_buffer_dummy(kKeys.front(), dummy_id);
    ASSERT_TRUE(allocated);
    auto [dummy_address, length] = *allocated;
    ASSERT_GE(dummy_address, kDummyBase);
    ASSERT_LE(dummy_address - kDummyBase + length, kShmBytes);
    const auto* bytes = static_cast<char*>(mapped) + dummy_address - kDummyBase;
    EXPECT_EQ(std::vector<char>(bytes, bytes + length), Payload(0));
    EXPECT_TRUE(reader.release_buffer_dummy(dummy_address, dummy_id));

    // Pause the owner while an admitted read waits for its acquisition RPC.
    // Unregister must wait for the whole batch, including this RPC interval.
    std::unordered_map<std::string, std::vector<Slice>> pending_objects;
    for (size_t i = 0; i < kKeys.size(); ++i) {
        pending_objects[kKeys[i]] = {{buffers[i][0], sizes[i][0]},
                                     {buffers[i][1], sizes[i][1]}};
    }
    ASSERT_EQ(kill(owner.pid, SIGSTOP), 0);
    auto pending = std::async(std::launch::async, [&] {
        return reader.batch_get_into_offload_object_internal(owner_address,
                                                             pending_objects);
    });
    bool admitted = false;
    for (int i = 0; i < 100; ++i) {
        if (!reader.disk_read_buffer_mutex_.try_lock()) {
            admitted = true;
            break;
        }
        reader.disk_read_buffer_mutex_.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(admitted);
    auto unregister = std::async(std::launch::async,
                                 [&] { return reader.unregister_buffer(gpu); });
    EXPECT_EQ(unregister.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    EXPECT_EQ(kill(owner.pid, SIGCONT), 0);
    EXPECT_TRUE(pending.get());
    EXPECT_EQ(unregister.get(), 0);
    // A read queued after unregistration cannot silently re-register the
    // stale address and access memory the caller is about to free.
    EXPECT_FALSE(reader.batch_get_into_offload_object_internal(
        owner_address, pending_objects));
    std::cout << "Verified routes: GDS batches=" << reader.get_gds_read_count()
              << ", GDS bytes=" << reader.get_gds_read_bytes()
              << ", GDS fallbacks=" << reader.get_gds_read_fallback_count()
              << ", ordinary reload batches="
              << reader.get_offload_rpc_read_count() << std::endl;
    EXPECT_EQ(cudaFree(gpu), cudaSuccess);

    // Place a dummy GET between the dummy and disk locks, then close. This
    // detects the inverse lock order that otherwise deadlocks teardown.
    std::unique_lock held_disk(reader.disk_read_buffer_mutex_);
    auto dummy_pending = std::async(std::launch::async, [&] {
        return reader.batch_get_into_multi_buffers_dummy_helper(
            {kKeys.front()}, {{kDummyBase}}, {{kSizes.front()}}, true,
            kInvalidPhysicalDeviceId, dummy_id);
    });
    bool dummy_admitted = false;
    for (int i = 0; i < 100; ++i) {
        if (!reader.dummy_client_mutex_.try_lock()) {
            dummy_admitted = true;
            break;
        }
        reader.dummy_client_mutex_.unlock();
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_TRUE(dummy_admitted);
    auto closing =
        std::async(std::launch::async, [&] { return reader.tearDownAll(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    held_disk.unlock();
    dummy_pending.get();
    EXPECT_EQ(closing.get(), 0);
    EXPECT_EQ(munmap(mapped, kShmBytes), 0);
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    if (argc == 3 && std::string(argv[1]) == "--owner") {
        return mooncake::RunOwner(argv[2]);
    }
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
