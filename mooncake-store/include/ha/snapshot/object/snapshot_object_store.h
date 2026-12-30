#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

namespace mooncake {

// Snapshot object store type enumeration
enum class SnapshotObjectStoreType {
    LOCAL_FILE = 0,  // Local file system
    S3 = 1           // S3 storage
};

struct SnapshotObjectInspection {
    uint64_t stored_size{0};
    std::optional<uint32_t> crc32c;
};

// Convert string to SnapshotObjectStoreType
inline SnapshotObjectStoreType ParseSnapshotObjectStoreType(
    const std::string& type_str) {
#if defined(HAVE_AWS_SDK) || defined(HAVE_S3_ADAPTER)
    if (type_str == "s3" || type_str == "S3") {
        return SnapshotObjectStoreType::S3;
    }
#else
    if (type_str == "s3" || type_str == "S3") {
        throw std::invalid_argument(
            "S3 snapshot object store requested but neither AWS SDK nor "
            "S3 REST adapter is available. Please rebuild with HAVE_AWS_SDK "
            "or CURL/OpenSSL, or use the 'local' object store.");
    }
#endif
    if (type_str == "local" || type_str == "LOCAL") {
        return SnapshotObjectStoreType::LOCAL_FILE;
    }

    // Unknown object store type - fail fast.
    throw std::invalid_argument("Unknown snapshot object store type: '" +
                                type_str + "'");
}

// Convert SnapshotObjectStoreType to string
inline std::string SnapshotObjectStoreTypeToString(
    SnapshotObjectStoreType type) {
    switch (type) {
        case SnapshotObjectStoreType::S3:
            return "s3";
        case SnapshotObjectStoreType::LOCAL_FILE:
            return "local";
        default:
            throw std::invalid_argument("Unknown SnapshotObjectStoreType: " +
                                        std::to_string(static_cast<int>(type)));
    }
}

/**
 * @brief Abstract interface for snapshot object storage
 *
 * Defines a unified storage interface for snapshot objects across
 * different implementations (S3, local file system, etc.)
 */
class SnapshotObjectStore {
   public:
    virtual ~SnapshotObjectStore() = default;

    /**
     * @brief Upload binary bytes directly from a contiguous view.
     * @param key Storage key (path)
     * @param data Byte view
     * @return Empty on success, error message on failure
     */
    virtual tl::expected<void, std::string> UploadBytes(
        const std::string& key, std::string_view data) = 0;

    /**
     * @brief Download object bytes into a string.
     * @param key Storage key (path)
     * @param data Output string
     * @return Empty on success, error message on failure
     */
    virtual tl::expected<void, std::string> DownloadString(
        const std::string& key, std::string& data) = 0;

    /**
     * @brief Upload binary data (defaults to UploadBytes; backends with large
     * multipart upload paths may override).
     */
    virtual tl::expected<void, std::string> UploadBuffer(
        const std::string& key, const std::vector<uint8_t>& buffer) {
        return UploadBytes(
            key, std::string_view(reinterpret_cast<const char*>(buffer.data()),
                                  buffer.size()));
    }

    /**
     * @brief Upload string data (defaults to UploadBytes).
     */
    virtual tl::expected<void, std::string> UploadString(
        const std::string& key, const std::string& data) {
        return UploadBytes(key, data);
    }

    /**
     * @brief Download binary data (defaults to DownloadString; backends with
     * chunked/multipart download paths may override).
     */
    virtual tl::expected<void, std::string> DownloadBuffer(
        const std::string& key, std::vector<uint8_t>& buffer) {
        std::string raw;
        auto result = DownloadString(key, raw);
        if (!result) {
            return tl::make_unexpected(std::move(result.error()));
        }
        const auto* begin = reinterpret_cast<const uint8_t*>(raw.data());
        buffer.assign(begin, begin + raw.size());
        return {};
    }

    /**
     * @brief Delete a single exact object key (idempotent when missing)
     */
    virtual tl::expected<void, std::string> DeleteObject(
        const std::string& key) = 0;

    /**
     * @brief Delete all objects with specified prefix
     * @param prefix Prefix
     * @return Empty on success, error message on failure
     */
    virtual tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) = 0;

    /**
     * @brief List all objects with specified prefix
     * @param prefix Prefix
     * @param object_keys Output list of object keys
     * @return Empty on success, error message on failure
     */
    virtual tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix, std::vector<std::string>& object_keys) = 0;

    /**
     * @brief Read stored size and an optional backend-verified CRC32C
     */
    virtual tl::expected<SnapshotObjectInspection, std::string> InspectObject(
        const std::string& key) {
        return tl::make_unexpected("Object inspection is not supported: " +
                                   key);
    }

    /**
     * @brief Tell whether an error means the target object is missing
     * @param error Store-specific error string
     * @return true when the error represents a missing object
     */
    virtual bool IsNotFoundError(const std::string& error) const {
        return false;
    }

    /**
     * @brief Get connection/configuration info (for logging)
     * @return Connection info string
     */
    virtual std::string GetConnectionInfo() const = 0;

    /**
     * @brief Factory method: create object store instance by type
     * @param type Object store type
     * @return Smart pointer to object store instance
     */
    static std::unique_ptr<SnapshotObjectStore> Create(
        SnapshotObjectStoreType type);
};

}  // namespace mooncake
