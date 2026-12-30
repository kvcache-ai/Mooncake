#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <fstream>
#include <sys/stat.h>
#include <unistd.h>

#include <fmt/format.h>
#include <glog/logging.h>

#include "config/local_file_snapshot_config.h"

namespace mooncake {
namespace {

std::atomic<uint64_t> g_tmp_file_seq{0};

template <typename ByteContainer>
tl::expected<void, std::string> ReadFileDirect(const fs::path& full_path,
                                               ByteContainer& out) {
    const int fd = ::open(full_path.c_str(), O_RDONLY);
    if (fd < 0) {
        out.clear();
        if (errno == ENOENT) {
            return tl::make_unexpected(
                fmt::format("File not found: {}", full_path.string()));
        }
        return tl::make_unexpected(
            fmt::format("Failed to open file for reading: {}, error: {}",
                        full_path.string(), std::strerror(errno)));
    }
    struct FdGuard {
        int fd;
        ~FdGuard() { ::close(fd); }
    } fd_guard{fd};

    struct stat st{};
    if (::fstat(fd, &st) != 0) {
        out.clear();
        return tl::make_unexpected(
            fmt::format("Failed to get file size: {}, error: {}",
                        full_path.string(), std::strerror(errno)));
    }
    if (!S_ISREG(st.st_mode)) {
        out.clear();
        return tl::make_unexpected(
            fmt::format("Path is not a regular file: {}", full_path.string()));
    }
    if (st.st_size < 0) {
        out.clear();
        return tl::make_unexpected(fmt::format("Invalid file size for {}: {}",
                                               full_path.string(), st.st_size));
    }

    const size_t file_size = static_cast<size_t>(st.st_size);
    out.resize(file_size);
    size_t total_read = 0;
    while (total_read < file_size) {
        const ssize_t n =
            ::read(fd, reinterpret_cast<char*>(out.data()) + total_read,
                   file_size - total_read);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            out.clear();
            return tl::make_unexpected(
                fmt::format("Failed to read data from file: {}, error: {}",
                            full_path.string(), std::strerror(errno)));
        }
        if (n == 0) {
            out.clear();
            return tl::make_unexpected(fmt::format(
                "Unexpected EOF reading file {}: expected {}, got {}",
                full_path.string(), file_size, total_read));
        }
        total_read += static_cast<size_t>(n);
    }

    VLOG(1) << "Successfully downloaded object from: " << full_path
            << ", size: " << out.size();
    return {};
}

bool IsInternalTempFilename(std::string_view filename) {
    return filename.starts_with('.') &&
           filename.find(".tmp.") != std::string_view::npos;
}

}  // namespace

LocalFileSnapshotObjectStore::LocalFileSnapshotObjectStore()
    : LocalFileSnapshotObjectStore(
          LocalFileSnapshotConfig::FromEnvironment().base_path) {}

LocalFileSnapshotObjectStore::LocalFileSnapshotObjectStore(
    const std::string& base_path) {
    if (base_path.empty()) {
        throw std::runtime_error(
            "LocalFileSnapshotObjectStore base_path is empty. "
            "Please provide a valid persistent directory path for snapshot "
            "storage.");
    }

    std::error_code ec;
    fs::create_directories(base_path, ec);
    if (ec) {
        throw std::runtime_error(
            fmt::format("Failed to create base_path directory '{}': {}",
                        base_path, ec.message()));
    }

    base_path_ = fs::canonical(base_path, ec);
    if (ec) {
        throw std::runtime_error(fmt::format(
            "Failed to resolve base_path '{}': {}", base_path, ec.message()));
    }
    if (!fs::is_directory(base_path_)) {
        throw std::runtime_error(fmt::format(
            "base_path '{}' is not a directory", base_path_.string()));
    }

    LOG(INFO) << "LocalFileSnapshotObjectStore initialized with path: "
              << base_path_;
}

fs::path LocalFileSnapshotObjectStore::KeyToPath(const std::string& key) const {
    return base_path_ / key;
}

tl::expected<void, std::string>
LocalFileSnapshotObjectStore::EnsureDirectoryExists(
    const fs::path& dir_path) const {
    std::error_code ec;
    fs::create_directories(dir_path, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Filesystem error creating directory {}: {}",
                        dir_path.string(), ec.message()));
    }
    if (!fs::is_directory(dir_path, ec) || ec) {
        return tl::make_unexpected(
            fmt::format("Failed to create directory: {}", dir_path.string()));
    }
    return {};
}

bool LocalFileSnapshotObjectStore::IsPathWithinBase(
    const fs::path& path) const {
    std::error_code ec;
    fs::path canonical_path = fs::weakly_canonical(path, ec);
    if (ec) {
        return false;
    }

    auto [base_end, path_it] =
        std::mismatch(base_path_.begin(), base_path_.end(),
                      canonical_path.begin(), canonical_path.end());
    (void)path_it;
    return base_end == base_path_.end();
}

tl::expected<void, std::string> LocalFileSnapshotObjectStore::UploadBytes(
    const std::string& key, std::string_view data) {
    fs::path full_path = KeyToPath(key);
    if (!IsPathWithinBase(full_path)) {
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        full_path.string(), base_path_.string()));
    }
    if (full_path.filename().empty()) {
        return tl::make_unexpected(
            fmt::format("Invalid object key '{}': empty filename", key));
    }

    auto dir_result = EnsureDirectoryExists(full_path.parent_path());
    if (!dir_result) {
        return dir_result;
    }

    const uint64_t seq = g_tmp_file_seq.fetch_add(1, std::memory_order_relaxed);
    const fs::path tmp_path =
        full_path.parent_path() /
        fmt::format(".{}.tmp.{}.{}", full_path.filename().string(),
                    static_cast<unsigned long>(getpid()), seq);
    struct TempFileCleanup {
        const fs::path& path;
        bool committed{false};
        ~TempFileCleanup() {
            if (!committed) {
                std::error_code remove_ec;
                fs::remove(path, remove_ec);
            }
        }
    } cleanup{tmp_path};

    {
        std::ofstream file(tmp_path, std::ios::binary | std::ios::trunc);
        if (!file) {
            return tl::make_unexpected(fmt::format(
                "Failed to open temp file for writing: {}", tmp_path.string()));
        }

        if (!data.empty()) {
            file.write(data.data(), static_cast<std::streamsize>(data.size()));
            if (!file) {
                return tl::make_unexpected(fmt::format(
                    "Failed to write data to file: {}", full_path.string()));
            }
        }

        file.close();
        if (!file) {
            return tl::make_unexpected(fmt::format(
                "Failed to flush/close file: {}", full_path.string()));
        }
    }

    std::error_code ec;
    fs::rename(tmp_path, full_path, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Failed to atomically commit file {}: {}",
                        full_path.string(), ec.message()));
    }
    cleanup.committed = true;

    VLOG(1) << "Successfully uploaded object to: " << full_path
            << ", size: " << data.size();
    return {};
}

tl::expected<void, std::string> LocalFileSnapshotObjectStore::DownloadBytes(
    const std::string& key, std::string& data) {
    fs::path full_path = KeyToPath(key);
    if (!IsPathWithinBase(full_path)) {
        data.clear();
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        full_path.string(), base_path_.string()));
    }
    return ReadFileDirect(full_path, data);
}

tl::expected<void, std::string> LocalFileSnapshotObjectStore::DownloadBuffer(
    const std::string& key, std::vector<uint8_t>& buffer) {
    fs::path full_path = KeyToPath(key);
    if (!IsPathWithinBase(full_path)) {
        buffer.clear();
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        full_path.string(), base_path_.string()));
    }
    return ReadFileDirect(full_path, buffer);
}

tl::expected<void, std::string> LocalFileSnapshotObjectStore::DeleteObject(
    const std::string& key) {
    fs::path full_path = KeyToPath(key);
    if (!IsPathWithinBase(full_path)) {
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        full_path.string(), base_path_.string()));
    }
    std::error_code ec;
    fs::remove(full_path, ec);
    if (ec) {
        return tl::make_unexpected(fmt::format(
            "Failed to remove file {}: {}", full_path.string(), ec.message()));
    }
    return {};
}

tl::expected<void, std::string>
LocalFileSnapshotObjectStore::DeleteObjectsWithPrefix(
    const std::string& prefix) {
    fs::path target_dir = KeyToPath(prefix);
    if (!IsPathWithinBase(target_dir)) {
        LOG(ERROR) << "Security violation: Attempted to delete path outside "
                      "base directory. base_path="
                   << base_path_ << ", target_path=" << target_dir;
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        target_dir.string(), base_path_.string()));
    }

    std::error_code ec;
    fs::path canonical_target = fs::weakly_canonical(target_dir, ec);
    if (!ec && canonical_target == base_path_) {
        LOG(ERROR) << "Security violation: Attempted to delete base "
                      "directory itself. base_path="
                   << base_path_;
        return tl::make_unexpected(
            fmt::format("Security error: Cannot delete base directory {}",
                        base_path_.string()));
    }

    if (!fs::exists(target_dir, ec)) {
        if (ec) {
            return tl::make_unexpected(
                fmt::format("Failed to check directory {}: {}",
                            target_dir.string(), ec.message()));
        }
        return {};
    }
    const bool is_dir = fs::is_directory(target_dir, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Failed to inspect directory {}: {}",
                        target_dir.string(), ec.message()));
    }
    if (!is_dir) {
        return tl::make_unexpected(fmt::format(
            "Target path '{}' is not a directory", target_dir.string()));
    }

    auto removed_count = fs::remove_all(target_dir, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Failed to remove directory {}: {}",
                        target_dir.string(), ec.message()));
    }
    VLOG(1) << "Removed directory: " << target_dir
            << ", items removed: " << removed_count;
    return {};
}

tl::expected<void, std::string>
LocalFileSnapshotObjectStore::ListObjectsWithPrefix(
    const std::string& prefix, std::vector<std::string>& object_keys) {
    object_keys.clear();
    fs::path target_dir = KeyToPath(prefix);
    if (!IsPathWithinBase(target_dir)) {
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        target_dir.string(), base_path_.string()));
    }
    std::error_code ec;
    if (!fs::exists(target_dir, ec)) {
        if (ec) {
            return tl::make_unexpected(
                fmt::format("Failed to check directory {}: {}",
                            target_dir.string(), ec.message()));
        }
        return {};
    }
    const bool is_dir = fs::is_directory(target_dir, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Failed to inspect directory {}: {}",
                        target_dir.string(), ec.message()));
    }
    if (!is_dir) {
        return tl::make_unexpected(fmt::format(
            "Target path '{}' is not a directory", target_dir.string()));
    }

    fs::recursive_directory_iterator it(target_dir, ec);
    if (ec) {
        return tl::make_unexpected(
            fmt::format("Failed to list directory {}: {}", target_dir.string(),
                        ec.message()));
    }
    const fs::recursive_directory_iterator end;
    while (it != end) {
        std::error_code entry_ec;
        if (it->is_regular_file(entry_ec) && !entry_ec) {
            const std::string filename = it->path().filename().string();
            if (!IsInternalTempFilename(filename)) {
                fs::path relative = it->path().lexically_relative(base_path_);
                object_keys.push_back(relative.string());
            }
        }
        it.increment(ec);
        if (ec) {
            return tl::make_unexpected(
                fmt::format("Failed while iterating directory {}: {}",
                            target_dir.string(), ec.message()));
        }
    }

    VLOG(1) << "Listed " << object_keys.size()
            << " objects with prefix: " << prefix;
    return {};
}

tl::expected<SnapshotObjectInspection, std::string>
LocalFileSnapshotObjectStore::InspectObject(const std::string& key) {
    fs::path full_path = KeyToPath(key);
    if (!IsPathWithinBase(full_path)) {
        return tl::make_unexpected(
            fmt::format("Security error: Path {} is outside base directory {}",
                        full_path.string(), base_path_.string()));
    }
    std::error_code ec;
    const auto size = fs::file_size(full_path, ec);
    if (ec) {
        if (ec == std::errc::no_such_file_or_directory) {
            return tl::make_unexpected(
                fmt::format("File not found: {}", full_path.string()));
        }
        return tl::make_unexpected(
            fmt::format("Failed to get file size: {}, error: {}",
                        full_path.string(), ec.message()));
    }
    return SnapshotObjectInspection{.stored_size = size,
                                    .crc32c = std::nullopt};
}

bool LocalFileSnapshotObjectStore::IsNotFoundError(
    const std::string& error) const {
    return error.starts_with("File not found:");
}

std::string LocalFileSnapshotObjectStore::GetConnectionInfo() const {
    return fmt::format("LocalFileSnapshotObjectStore: base_path={}",
                       base_path_.string());
}

}  // namespace mooncake
