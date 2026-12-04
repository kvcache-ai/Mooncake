// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#include "ssd_read_source.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <future>
#include <memory>
#include <vector>

namespace mooncake::ssd_offload {
namespace {

class SourceFile {
   public:
    SourceFile() {
        std::string pattern = (std::filesystem::temp_directory_path() /
                               "mooncake-ssd-source-XXXXXX")
                                  .string();
        fd = mkstemp(pattern.data());
        path = pattern;
        bytes.resize(12017);
        for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = std::byte(i % 251);
        if (fd >= 0) written = write(fd, bytes.data(), bytes.size());
    }
    ~SourceFile() {
        if (fd >= 0) close(fd);
        unlink(path.c_str());
    }
    int fd{-1};
    ssize_t written{-1};
    std::string path;
    std::vector<std::byte> bytes;
};

TEST(SsdReadSource, ReadsRealFileConcurrentlyAcrossThreads) {
    SourceFile file;
    ASSERT_GE(file.fd, 0);
    ASSERT_EQ(file.written, static_cast<ssize_t>(file.bytes.size()));
    auto result = OpenPosixReadSource(file.path, file.bytes.size());
    ASSERT_EQ(result.error, Error::kOk);
    ASSERT_TRUE(result.source);
    EXPECT_EQ(result.source->file_bytes(), file.bytes.size());

    std::vector<std::future<void>> readers;
    for (size_t t = 0; t < 8; ++t) {
        readers.push_back(std::async(std::launch::async, [&, t] {
            for (size_t iter = 0; iter < 16; ++iter) {
                const size_t off =
                    (t * 733 + iter * 211) % (file.bytes.size() - 257);
                std::array<std::byte, 257> buffer{};
                auto read = result.source->ReadAt(buffer, off);
                ASSERT_EQ(read.error, Error::kOk);
                ASSERT_EQ(read.bytes, buffer.size());
                EXPECT_EQ(std::memcmp(buffer.data(), file.bytes.data() + off,
                                      buffer.size()),
                          0);
            }
        }));
    }
    for (auto& reader : readers) reader.get();
}

TEST(SsdReadSource, ReportsShortReadAtEof) {
    SourceFile file;
    auto result = OpenPosixReadSource(file.path, file.bytes.size());
    ASSERT_EQ(result.error, Error::kOk);
    std::array<std::byte, 32> buffer{};
    auto read = result.source->ReadAt(buffer, file.bytes.size() - 5);
    EXPECT_EQ(read.error, Error::kOk);
    EXPECT_EQ(read.bytes, 5u);
    EXPECT_EQ(std::memcmp(buffer.data(),
                          file.bytes.data() + file.bytes.size() - 5, 5),
              0);
}

TEST(SsdReadSource, RejectsShortFileDirectoryAndMissingPath) {
    SourceFile file;
    EXPECT_EQ(OpenPosixReadSource(file.path, file.bytes.size() + 1).error,
              Error::kInvalidArgument);
    const auto directory = file.path + ".directory";
    struct ScopedPath {
        std::string p;
        ~ScopedPath() {
            std::error_code ec;
            std::filesystem::remove_all(p, ec);
        }
    } cleanup_dir{directory};
    std::filesystem::create_directory(directory);
    EXPECT_EQ(OpenPosixReadSource(directory, 1).error, Error::kInvalidArgument);
    EXPECT_EQ(OpenPosixReadSource(file.path + ".missing", 1).error,
              Error::kIoError);
}

TEST(SsdReadSource, PinsFileAndLifetimeAfterUnlink) {
    struct LifetimeToken {
        std::shared_ptr<std::atomic<bool>> flag;
        explicit LifetimeToken(std::shared_ptr<std::atomic<bool>> f)
            : flag(std::move(f)) {}
        ~LifetimeToken() { flag->store(true); }
    };
    SourceFile file;
    auto destroyed = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<void> lifetime = std::make_shared<LifetimeToken>(destroyed);
    auto result = OpenPosixReadSource(file.path, file.bytes.size(), lifetime);
    ASSERT_EQ(result.error, Error::kOk);
    lifetime.reset();
    ASSERT_EQ(unlink(file.path.c_str()), 0);
    EXPECT_FALSE(destroyed->load());
    std::array<std::byte, 32> buffer{};
    EXPECT_EQ(result.source->ReadAt(buffer, 17).bytes, buffer.size());
    EXPECT_EQ(std::memcmp(buffer.data(), file.bytes.data() + 17, buffer.size()),
              0);
    result.source.reset();
    EXPECT_TRUE(destroyed->load());
}

TEST(SsdReadSource, ChecksSignedOffsetsBeforeCallingPosix) {
    SourceFile file;
    auto result = OpenPosixReadSource(file.path, file.bytes.size());
    ASSERT_EQ(result.error, Error::kOk);
    std::array<std::byte, 32> buffer{};
    EXPECT_EQ(result.source->ReadAt(buffer, UINT64_MAX).error,
              Error::kOverflow);
    EXPECT_EQ(result.source->ReadAt(buffer, INT64_MAX).error, Error::kOverflow);
    EXPECT_EQ(
        result.source->ReadAt(buffer, static_cast<uint64_t>(INT64_MAX) - 16)
            .error,
        Error::kOverflow);
    EXPECT_EQ(result.source->ReadAt({}, 0).bytes, 0u);
}

TEST(SsdReadSource, RejectsFifoWithoutWaitingForAWriter) {
    SourceFile file;
    const auto fifo = file.path + ".fifo";
    ASSERT_EQ(mkfifo(fifo.c_str(), 0600), 0);
    struct ScopedUnlink {
        std::string p;
        ~ScopedUnlink() { unlink(p.c_str()); }
    } cleanup_fifo{fifo};
    auto opening = std::async(std::launch::async,
                              [&] { return OpenPosixReadSource(fifo, 0); });
    const auto status = opening.wait_for(std::chrono::seconds(10));
    EXPECT_EQ(status, std::future_status::ready);
    if (status != std::future_status::ready) {
        const int writer = open(fifo.c_str(), O_WRONLY | O_NONBLOCK);
        if (writer >= 0) close(writer);
    }
    EXPECT_EQ(opening.get().error, Error::kInvalidArgument);
}

}  // namespace
}  // namespace mooncake::ssd_offload
