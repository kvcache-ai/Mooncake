#include "common/s3_helper.h"

#include <aws/s3/model/PutObjectRequest.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/HeadBucketRequest.h>
#include <aws/s3/model/HeadObjectRequest.h>
#include <aws/s3/model/DeleteObjectRequest.h>
#include <aws/core/auth/AWSCredentials.h>
#include <aws/core/auth/AWSCredentialsProviderChain.h>
#include <aws/core/utils/memory/stl/AWSVector.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <aws/s3/model/DeleteObjectsRequest.h>
#include <aws/s3/model/ObjectIdentifier.h>
#include <aws/s3/model/Delete.h>
#include <algorithm>
#include <array>
#include <optional>
#if (defined(HAVE_S3_ADAPTER) || defined(HAVE_OSS_ADAPTER)) && \
    __has_include(<curl/curl.h>)
#include <curl/curl.h>
#define MOONCAKE_S3_HELPER_SHARE_LIBCURL 1
#endif
#include <fstream>
#include <iostream>
#include <cstdint>
#include <cstring>
#include <cctype>
#include <glog/logging.h>
#include <thread>
#include <mutex>
#include <atomic>
#include <vector>
#include <chrono>
#include <aws/s3/model/CreateMultipartUploadRequest.h>
#include <aws/s3/model/CompleteMultipartUploadRequest.h>
#include <aws/s3/model/AbortMultipartUploadRequest.h>
#include <aws/s3/model/ChecksumAlgorithm.h>
#include <aws/s3/model/ChecksumType.h>
#include <aws/s3/model/UploadPartRequest.h>
#include <aws/core/client/ClientConfiguration.h>
#include "crc32c.h"
#include "fmt/format.h"
#include "common/base64.h"
#include "config/s3_client_config.h"

namespace mooncake {

namespace {

constexpr std::string_view kObjectNotFoundPrefix = "S3 object not found: ";

std::string FormatS3Error(
    std::string_view operation,
    const Aws::Client::AWSError<Aws::S3::S3Errors> &error) {
    return fmt::format("{} failed: HTTP {}; error_type={}; exception={}; {}",
                       operation, static_cast<int>(error.GetResponseCode()),
                       static_cast<int>(error.GetErrorType()),
                       error.GetExceptionName(), error.GetMessage());
}

std::string ClassifyObjectReadError(
    std::string_view operation,
    const Aws::Client::AWSError<Aws::S3::S3Errors> &error,
    const Aws::S3::S3Client &client, const std::string &bucket) {
    const auto type = error.GetErrorType();
    const auto status = error.GetResponseCode();
    // An explicit HTTP failure (e.g. 403/503) takes precedence over XML codes.
    const bool not_found =
        type != Aws::S3::S3Errors::NO_SUCH_BUCKET &&
        (status == Aws::Http::HttpResponseCode::NOT_FOUND ||
         (status == Aws::Http::HttpResponseCode::REQUEST_NOT_MADE &&
          (type == Aws::S3::S3Errors::NO_SUCH_KEY ||
           type == Aws::S3::S3Errors::RESOURCE_NOT_FOUND)));
    const auto message = FormatS3Error(operation, error);
    if (not_found && type != Aws::S3::S3Errors::NO_SUCH_KEY) {
        // A bodyless HEAD 404 cannot distinguish a missing object from a
        // missing bucket. Only classify it as object absence after confirming
        // bucket access. Do not cache success: the bucket can later disappear.
        // On AWS, HeadObject's missing-key 404 already requires ListBucket.
        Aws::S3::Model::HeadBucketRequest request;
        request.SetBucket(bucket.c_str());
        const auto outcome = client.HeadBucket(request);
        if (!outcome.IsSuccess()) {
            return fmt::format("{}; bucket access check: {}", message,
                               FormatS3Error("HeadBucket", outcome.GetError()));
        }
    }
    return fmt::format("{}{}",
                       not_found ? kObjectNotFoundPrefix : std::string_view{},
                       message);
}

const S3ClientConfig &GetS3ClientConfig() {
    static const S3ClientConfig config = S3ClientConfig::FromEnvironment();
    return config;
}

// Parse a checksum-mode string ("when_supported" | "when_required") into the
// AWS SDK enum. Returns std::nullopt when the value is unset or invalid — the
// caller should then leave the AWS SDK's default in place. This is purely
// string-to-enum logic (not getenv), so it lives next to the AWS types it
// produces.
template <typename T>
std::optional<T> ParseChecksumMode(const std::string &value) {
    if (value.empty()) return std::nullopt;
    std::string lower = value;
    std::transform(lower.begin(), lower.end(), lower.begin(),
                   [](unsigned char ch) { return std::tolower(ch); });
    if (lower == "when_required") return T::WHEN_REQUIRED;
    if (lower == "when_supported") return T::WHEN_SUPPORTED;
    LOG(WARNING) << "Invalid value: " << value
                 << ", ignoring (keeping AWS SDK default)";
    return std::nullopt;
}

std::string EncodeCrc32c(uint32_t checksum) {
    std::string bytes(sizeof(checksum), '\0');
    bytes[0] = static_cast<char>(checksum >> 24);
    bytes[1] = static_cast<char>(checksum >> 16);
    bytes[2] = static_cast<char>(checksum >> 8);
    bytes[3] = static_cast<char>(checksum);
    return base64::Encode(bytes);
}

struct AwsSdkLifecycleGuard {
    Aws::SDKOptions options;

    AwsSdkLifecycleGuard() {
        options.loggingOptions.logLevel = Aws::Utils::Logging::LogLevel::Error;
#ifdef MOONCAKE_S3_HELPER_SHARE_LIBCURL
        // Keep libcurl initialized for the process lifetime when other
        // adapters share libcurl so Aws::ShutdownAPI never runs
        // curl_global_cleanup() underneath them.
        curl_global_init(CURL_GLOBAL_DEFAULT);
        options.httpOptions.initAndCleanupCurl = false;
#endif
        Aws::InitAPI(options);

        // Cache all MOONCAKE_AWS_* settings once during startup.
        (void)GetS3ClientConfig();
    }

    ~AwsSdkLifecycleGuard() { Aws::ShutdownAPI(options); }

    AwsSdkLifecycleGuard(const AwsSdkLifecycleGuard &) = delete;
    AwsSdkLifecycleGuard &operator=(const AwsSdkLifecycleGuard &) = delete;
};

}  // namespace

bool S3Helper::IsNotFoundError(std::string_view error) {
    return error.starts_with(kObjectNotFoundPrefix);
}

void S3Helper::InitAPI() {
    static AwsSdkLifecycleGuard guard;
    (void)guard;
}

void S3Helper::ShutdownAPI() {
    // AWS SDK C++ forbids re-initializing after Aws::ShutdownAPI(), so
    // teardown runs once at process exit via AwsSdkLifecycleGuard.
}

S3Helper::S3Helper(const std::string &endpoint, const std::string &bucket,
                   const std::string &region) {
    const auto &env = GetS3ClientConfig();
    Aws::Client::ClientConfiguration config(true);

    config.connectTimeoutMs = static_cast<long>(env.connect_timeout.count());
    config.requestTimeoutMs = static_cast<long>(env.request_timeout.count());
    config.scheme =
        env.use_https ? Aws::Http::Scheme::HTTPS : Aws::Http::Scheme::HTTP;
    if (auto request_checksum =
            ParseChecksumMode<Aws::Client::RequestChecksumCalculation>(
                env.request_checksum_calculation)) {
        config.checksumConfig.requestChecksumCalculation = *request_checksum;
    }
    if (auto response_checksum =
            ParseChecksumMode<Aws::Client::ResponseChecksumValidation>(
                env.response_checksum_validation)) {
        config.checksumConfig.responseChecksumValidation = *response_checksum;
    }

    if (!region.empty()) {
        config.region = region;
    } else {
        config.region = env.region;
    }

    if (!endpoint.empty()) {
        config.endpointOverride = endpoint;
    } else {
        config.endpointOverride = env.s3_endpoint;
    }

    bucket_ = env.bucket_name;
    if (!bucket.empty()) {
        bucket_ = bucket;
    }

    // Concatenate log information into member variable connection_info_
    connection_info_ = fmt::format(
        "S3 client config: "
        "region={} "
        "endpoint={} "
        "bucket={} "
        "connectTimeoutMs={} "
        "requestTimeoutMs={} "
        "scheme={} "
        "credentials={} "
        "useVirtualAddressing={}",
        config.region.empty() ? "unset" : config.region,
        config.endpointOverride.empty() ? "unset" : config.endpointOverride,
        bucket_.empty() ? "unset" : bucket_, config.connectTimeoutMs,
        config.requestTimeoutMs,
        config.scheme == Aws::Http::Scheme::HTTPS ? "HTTPS" : "HTTP",
        env.UsesStaticCredentials() ? "static" : "default-chain",
        env.use_virtual_addressing ? "true" : "false");

    // Without static keys, use the default provider chain so that
    // temporary credentials (EKS Pod Identity, IRSA, instance profiles)
    // work and refresh before they expire.
    if (env.UsesStaticCredentials()) {
        Aws::Auth::AWSCredentials credentials(env.access_key_id,
                                              env.secret_access_key);
        s3_client_ = Aws::S3::S3Client(
            credentials, config,
            Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
            env.use_virtual_addressing);
    } else {
        s3_client_ = Aws::S3::S3Client(
            Aws::MakeShared<Aws::Auth::DefaultAWSCredentialsProviderChain>(
                "S3Helper"),
            config, Aws::Client::AWSAuthV4Signer::PayloadSigningPolicy::Never,
            env.use_virtual_addressing);
    }
}

S3Helper::~S3Helper() = default;

namespace {

constexpr size_t kMultipartThresholdBytes = 100 * 1024 * 1024;
constexpr size_t kMultipartPartSizeBytes = 100 * 1024 * 1024;

tl::expected<void, std::string> UploadSingleObject(Aws::S3::S3Client &client,
                                                   const std::string &bucket,
                                                   const std::string &key,
                                                   std::string_view data,
                                                   const char *stream_tag) {
    Aws::S3::Model::PutObjectRequest request;
    request.SetBucket(bucket.c_str());
    request.SetKey(key.c_str());
    request.SetContentLength(static_cast<long long>(data.size()));
    const char *raw = data.empty() ? "" : data.data();
    request.SetChecksumCRC32C(EncodeCrc32c(Crc32cValue(raw, data.size())));

    auto stream = Aws::MakeShared<Aws::StringStream>(stream_tag);
    if (!data.empty()) {
        stream->write(raw, static_cast<std::streamsize>(data.size()));
    }
    request.SetBody(stream);

    auto outcome = client.PutObject(request);
    if (!outcome.IsSuccess()) {
        return tl::make_unexpected(
            fmt::format("Upload failed: {}", outcome.GetError().GetMessage()));
    }
    return {};
}

template <typename ByteContainer>
tl::expected<void, std::string> DownloadSingleObject(Aws::S3::S3Client &client,
                                                     const std::string &bucket,
                                                     const std::string &key,
                                                     ByteContainer &out) {
    Aws::S3::Model::GetObjectRequest request;
    request.SetBucket(bucket.c_str());
    request.SetKey(key.c_str());

    auto outcome = client.GetObject(request);
    if (!outcome.IsSuccess()) {
        return tl::make_unexpected(ClassifyObjectReadError(
            "GetObject", outcome.GetError(), client, bucket));
    }

    auto &result_stream = outcome.GetResult().GetBody();
    const std::streamsize size = outcome.GetResult().GetContentLength();
    if (size < 0) {
        return tl::make_unexpected(
            fmt::format("Invalid content length received: {}", size));
    }

    if (size > 0) {
        out.resize(static_cast<size_t>(size));
        result_stream.read(reinterpret_cast<char *>(out.data()), size);
        if (result_stream.gcount() != size) {
            out.clear();
            return tl::make_unexpected(fmt::format(
                "Failed to read expected number of bytes. Expected: {}, "
                "Actual: {}",
                size, result_stream.gcount()));
        }
        return {};
    }

    out.clear();
    // Chunked responses omit Content-Length, leaving GetContentLength() == 0;
    // drain the body if bytes are present instead of returning an empty result.
    if (result_stream.peek() != std::char_traits<char>::eof()) {
        std::array<char, 16384> chunk;
        while (result_stream.read(chunk.data(), chunk.size()) ||
               result_stream.gcount() > 0) {
            const auto n = static_cast<size_t>(result_stream.gcount());
            const size_t old_size = out.size();
            out.resize(old_size + n);
            std::memcpy(out.data() + old_size, chunk.data(), n);
        }
        if (result_stream.bad()) {
            out.clear();
            return tl::make_unexpected(
                "Failed to read chunked response body stream");
        }
    }
    return {};
}

template <typename ByteContainer>
tl::expected<void, std::string> DownloadMultipartImpl(Aws::S3::S3Client &client,
                                                      const std::string &bucket,
                                                      const std::string &key,
                                                      ByteContainer &out) {
    Aws::S3::Model::HeadObjectRequest head_request;
    head_request.SetBucket(bucket.c_str());
    head_request.SetKey(key.c_str());

    auto head_outcome = client.HeadObject(head_request);
    if (!head_outcome.IsSuccess()) {
        return tl::make_unexpected(ClassifyObjectReadError(
            "HeadObject", head_outcome.GetError(), client, bucket));
    }

    const int64_t total_size = head_outcome.GetResult().GetContentLength();
    if (total_size < 0) {
        return tl::make_unexpected(
            fmt::format("Invalid content length: {}", total_size));
    }

    const size_t file_size = static_cast<size_t>(total_size);
    if (file_size < kMultipartThresholdBytes) {
        return DownloadSingleObject(client, bucket, key, out);
    }

    const size_t part_count =
        (file_size + kMultipartPartSizeBytes - 1) / kMultipartPartSizeBytes;
    out.resize(file_size);

    struct PartInfo {
        std::atomic<bool> completed{false};
    };

    std::vector<PartInfo> parts_info(part_count);
    const size_t max_concurrent = std::min(static_cast<size_t>(2), part_count);
    std::atomic<size_t> next_part_idx{0};
    std::atomic<bool> has_error{false};
    std::string error_message;
    std::mutex error_mutex;

    auto worker = [&]() {
        while (!has_error) {
            const size_t part_idx = next_part_idx.fetch_add(1);
            if (part_idx >= part_count) {
                break;
            }
            const size_t part_num = part_idx + 1;
            try {
                const size_t offset = part_idx * kMultipartPartSizeBytes;
                const size_t current_part_size =
                    std::min(kMultipartPartSizeBytes, file_size - offset);
                char *part_buffer =
                    reinterpret_cast<char *>(out.data()) + offset;

                const int max_retries = 2;
                bool download_success = false;
                for (int retry = 0; retry < max_retries && !has_error;
                     ++retry) {
                    Aws::S3::Model::GetObjectRequest part_request;
                    part_request.SetBucket(bucket.c_str());
                    part_request.SetKey(key.c_str());
                    const std::string range_header = fmt::format(
                        "bytes={}-{}", offset, offset + current_part_size - 1);
                    part_request.SetRange(range_header.c_str());

                    auto part_outcome = client.GetObject(part_request);
                    if (!part_outcome.IsSuccess()) {
                        if (retry == max_retries - 1) {
                            std::lock_guard<std::mutex> lock(error_mutex);
                            has_error = true;
                            error_message = ClassifyObjectReadError(
                                fmt::format("Part {} download after {} retries",
                                            part_num, max_retries),
                                part_outcome.GetError(), client, bucket);
                        } else {
                            std::this_thread::sleep_for(
                                std::chrono::seconds(1 << retry));
                        }
                        continue;
                    }

                    auto &result_stream = part_outcome.GetResult().GetBody();
                    result_stream.read(
                        part_buffer,
                        static_cast<std::streamsize>(current_part_size));

                    if (!result_stream && !result_stream.eof()) {
                        if (retry == max_retries - 1) {
                            std::lock_guard<std::mutex> lock(error_mutex);
                            has_error = true;
                            error_message =
                                fmt::format("Part {} stream error", part_num);
                        } else {
                            std::this_thread::sleep_for(
                                std::chrono::seconds(1 << retry));
                        }
                        continue;
                    }

                    const std::streamsize bytes_read = result_stream.gcount();
                    if (bytes_read !=
                        static_cast<std::streamsize>(current_part_size)) {
                        if (retry == max_retries - 1) {
                            std::lock_guard<std::mutex> lock(error_mutex);
                            has_error = true;
                            error_message = fmt::format(
                                "Part {} read incomplete: expected {}, got {}",
                                part_num, current_part_size, bytes_read);
                        } else {
                            std::this_thread::sleep_for(
                                std::chrono::seconds(1 << retry));
                        }
                        continue;
                    }

                    parts_info[part_idx].completed.store(true);
                    download_success = true;
                    break;
                }
                if (!download_success) {
                    break;
                }
            } catch (const std::exception &e) {
                std::lock_guard<std::mutex> lock(error_mutex);
                has_error = true;
                error_message =
                    fmt::format("Part {} exception: {}", part_num, e.what());
                break;
            } catch (...) {
                std::lock_guard<std::mutex> lock(error_mutex);
                has_error = true;
                error_message = fmt::format("Part {} unknown error", part_num);
                break;
            }
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(max_concurrent);
    for (size_t i = 0; i < max_concurrent; ++i) {
        threads.emplace_back(worker);
    }
    for (auto &thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    if (has_error) {
        out.clear();
        return tl::make_unexpected(error_message);
    }
    for (size_t i = 0; i < part_count; ++i) {
        if (!parts_info[i].completed.load()) {
            out.clear();
            return tl::make_unexpected(
                fmt::format("Part {} was not completed successfully", i + 1));
        }
    }
    return {};
}

}  // namespace

tl::expected<void, std::string> S3Helper::UploadBuffer(
    const std::string &key, const std::vector<uint8_t> &buffer) {
    if (buffer.empty()) {
        return tl::make_unexpected("Error: Buffer is empty");
    }
    return UploadSingleObject(
        s3_client_, bucket_, key,
        std::string_view(reinterpret_cast<const char *>(buffer.data()),
                         buffer.size()),
        "UploadBuffer");
}

tl::expected<void, std::string> S3Helper::UploadString(
    const std::string &key, const std::string &data) {
    return UploadSingleObject(s3_client_, bucket_, key, data, "UploadString");
}

tl::expected<void, std::string> S3Helper::InspectObject(
    const std::string &key, uint64_t &stored_size,
    std::optional<uint32_t> &crc32c) {
    Aws::S3::Model::HeadObjectRequest request;
    request.SetBucket(bucket_.c_str());
    request.SetKey(key.c_str());
    request.SetChecksumMode(Aws::S3::Model::ChecksumMode::ENABLED);

    auto outcome = s3_client_.HeadObject(request);
    if (!outcome.IsSuccess()) {
        return tl::make_unexpected(ClassifyObjectReadError(
            "HeadObject", outcome.GetError(), s3_client_, bucket_));
    }
    const auto content_length = outcome.GetResult().GetContentLength();
    if (content_length < 0) {
        return tl::make_unexpected(
            fmt::format("Invalid content length: {}", content_length));
    }
    stored_size = static_cast<uint64_t>(content_length);
    crc32c.reset();

    if (outcome.GetResult().GetChecksumType() !=
        Aws::S3::Model::ChecksumType::FULL_OBJECT) {
        return {};
    }

    const std::string encoded = outcome.GetResult().GetChecksumCRC32C();
    const std::string decoded = base64::Decode(encoded);
    if (!encoded.empty()) {
        if (decoded.size() != sizeof(uint32_t) ||
            base64::Encode(decoded) != encoded) {
            return tl::make_unexpected("Invalid full-object CRC32C metadata");
        }
        crc32c = (static_cast<uint32_t>(static_cast<unsigned char>(decoded[0]))
                  << 24) |
                 (static_cast<uint32_t>(static_cast<unsigned char>(decoded[1]))
                  << 16) |
                 (static_cast<uint32_t>(static_cast<unsigned char>(decoded[2]))
                  << 8) |
                 static_cast<uint32_t>(static_cast<unsigned char>(decoded[3]));
    }
    return {};
}

tl::expected<void, std::string> S3Helper::DownloadBytes(const std::string &key,
                                                        std::string &data) {
    return DownloadSingleObject(s3_client_, bucket_, key, data);
}

tl::expected<void, std::string> S3Helper::DownloadBuffer(
    const std::string &key, std::vector<uint8_t> &buffer) {
    return DownloadSingleObject(s3_client_, bucket_, key, buffer);
}

tl::expected<void, std::string> S3Helper::DownloadBufferMultipart(
    const std::string &key, std::vector<uint8_t> &buffer) {
    return DownloadMultipartImpl(s3_client_, bucket_, key, buffer);
}

tl::expected<void, std::string> S3Helper::UploadBytes(const std::string &key,
                                                      std::string_view data) {
    const size_t total_size = data.size();
    if (total_size < kMultipartThresholdBytes) {
        return UploadSingleObject(s3_client_, bucket_, key, data,
                                  "UploadBytes");
    }

    const size_t part_count =
        (total_size + kMultipartPartSizeBytes - 1) / kMultipartPartSizeBytes;

    Aws::S3::Model::CreateMultipartUploadRequest create_request;
    create_request.SetBucket(bucket_.c_str());
    create_request.SetKey(key.c_str());
    create_request.SetChecksumAlgorithm(
        Aws::S3::Model::ChecksumAlgorithm::CRC32C);
    create_request.SetChecksumType(Aws::S3::Model::ChecksumType::FULL_OBJECT);

    auto create_outcome = s3_client_.CreateMultipartUpload(create_request);
    if (!create_outcome.IsSuccess()) {
        return tl::make_unexpected(
            fmt::format("Init multipart failed: {}",
                        create_outcome.GetError().GetMessage()));
    }

    std::string upload_id = create_outcome.GetResult().GetUploadId();

    struct PartInfo {
        std::atomic<bool> completed{false};
        std::string e_tag;
        int part_number{0};
    };

    std::vector<PartInfo> parts_info(part_count);
    const size_t max_concurrent = std::min(static_cast<size_t>(2), part_count);
    std::atomic<size_t> next_part_idx{0};
    std::atomic<bool> has_error{false};
    std::string error_message;
    std::mutex error_mutex;
    std::mutex parts_mutex;

    auto worker = [&]() {
        while (!has_error) {
            const size_t part_idx = next_part_idx.fetch_add(1);
            if (part_idx >= part_count) {
                break;
            }
            const size_t part_num = part_idx + 1;
            try {
                const size_t offset = part_idx * kMultipartPartSizeBytes;
                const size_t current_part_size =
                    std::min(kMultipartPartSizeBytes, total_size - offset);
                const char *part_data = data.data() + offset;
                const std::string part_crc32c =
                    EncodeCrc32c(Crc32cValue(part_data, current_part_size));

                const int max_retries = 2;
                bool upload_success = false;
                for (int retry = 0; retry < max_retries && !has_error;
                     ++retry) {
                    Aws::S3::Model::UploadPartRequest part_request;
                    part_request.SetBucket(bucket_.c_str());
                    part_request.SetKey(key.c_str());
                    part_request.SetUploadId(upload_id);
                    part_request.SetPartNumber(static_cast<int>(part_num));
                    part_request.SetContentLength(
                        static_cast<long long>(current_part_size));
                    part_request.SetChecksumCRC32C(part_crc32c);

                    auto stream =
                        Aws::MakeShared<Aws::StringStream>("UploadPart");
                    stream->write(part_data, static_cast<std::streamsize>(
                                                 current_part_size));
                    part_request.SetBody(stream);

                    auto part_outcome = s3_client_.UploadPart(part_request);
                    if (part_outcome.IsSuccess()) {
                        std::lock_guard<std::mutex> lock(parts_mutex);
                        parts_info[part_idx].completed = true;
                        parts_info[part_idx].e_tag =
                            part_outcome.GetResult().GetETag();
                        parts_info[part_idx].part_number =
                            static_cast<int>(part_num);
                        upload_success = true;
                        break;
                    }
                    if (retry == max_retries - 1) {
                        std::lock_guard<std::mutex> lock(error_mutex);
                        has_error = true;
                        error_message = fmt::format(
                            "Part {} upload failed after {} retries: {}",
                            part_num, max_retries,
                            part_outcome.GetError().GetMessage());
                    } else {
                        std::this_thread::sleep_for(
                            std::chrono::seconds(1 << retry));
                    }
                }
                if (!upload_success) {
                    break;
                }
            } catch (const std::exception &e) {
                std::lock_guard<std::mutex> lock(error_mutex);
                has_error = true;
                error_message =
                    fmt::format("Part {} exception: {}", part_num, e.what());
                break;
            } catch (...) {
                std::lock_guard<std::mutex> lock(error_mutex);
                has_error = true;
                error_message = fmt::format("Part {} unknown error", part_num);
                break;
            }
        }
    };

    std::vector<std::thread> threads;
    threads.reserve(max_concurrent);
    for (size_t i = 0; i < max_concurrent; ++i) {
        threads.emplace_back(worker);
    }
    for (auto &thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }

    auto cleanup = [&]() {
        Aws::S3::Model::AbortMultipartUploadRequest abort_request;
        abort_request.SetBucket(bucket_.c_str());
        abort_request.SetKey(key.c_str());
        abort_request.SetUploadId(upload_id);
        s3_client_.AbortMultipartUpload(abort_request);
    };

    if (has_error) {
        cleanup();
        return tl::make_unexpected(error_message);
    }
    for (size_t i = 0; i < part_count; ++i) {
        if (!parts_info[i].completed.load()) {
            cleanup();
            return tl::make_unexpected(
                fmt::format("Part {} was not completed successfully", i + 1));
        }
    }

    Aws::S3::Model::CompleteMultipartUploadRequest complete_request;
    complete_request.SetBucket(bucket_.c_str());
    complete_request.SetKey(key.c_str());
    complete_request.SetUploadId(upload_id);
    complete_request.SetChecksumCRC32C(
        EncodeCrc32c(Crc32cValue(data.data(), data.size())));
    complete_request.SetChecksumType(Aws::S3::Model::ChecksumType::FULL_OBJECT);
    complete_request.SetMpuObjectSize(static_cast<long long>(total_size));

    Aws::S3::Model::CompletedMultipartUpload completed_upload;
    for (size_t i = 0; i < part_count; ++i) {
        Aws::S3::Model::CompletedPart part;
        part.SetPartNumber(parts_info[i].part_number);
        part.SetETag(parts_info[i].e_tag);
        completed_upload.AddParts(std::move(part));
    }
    complete_request.SetMultipartUpload(completed_upload);

    auto complete_outcome =
        s3_client_.CompleteMultipartUpload(complete_request);
    if (!complete_outcome.IsSuccess()) {
        cleanup();
        return tl::make_unexpected(
            fmt::format("Complete multipart failed: {}",
                        complete_outcome.GetError().GetMessage()));
    }
    return {};
}

tl::expected<void, std::string> S3Helper::UploadBufferMultipart(
    const std::string &key, const std::vector<uint8_t> &buffer) {
    if (buffer.empty()) {
        return tl::make_unexpected("Error: Buffer is empty");
    }
    return UploadBytes(
        key, std::string_view(reinterpret_cast<const char *>(buffer.data()),
                              buffer.size()));
}

// Implement DownloadString method
tl::expected<void, std::string> S3Helper::DownloadString(const std::string &key,
                                                         std::string &data) {
    return DownloadSingleObject(s3_client_, bucket_, key, data);
}

tl::expected<void, std::string> S3Helper::DeleteObject(const std::string &key) {
    Aws::S3::Model::DeleteObjectRequest request;
    request.SetBucket(bucket_.c_str());
    request.SetKey(key.c_str());

    auto outcome = s3_client_.DeleteObject(request);
    if (!outcome.IsSuccess()) {
        const auto &error = outcome.GetError();
        const auto type = error.GetErrorType();
        const auto status = error.GetResponseCode();
        const bool missing_key =
            type != Aws::S3::S3Errors::NO_SUCH_BUCKET &&
            (status == Aws::Http::HttpResponseCode::NOT_FOUND ||
             (status == Aws::Http::HttpResponseCode::REQUEST_NOT_MADE &&
              (type == Aws::S3::S3Errors::NO_SUCH_KEY ||
               type == Aws::S3::S3Errors::RESOURCE_NOT_FOUND)));
        if (missing_key) {
            return {};
        }
        return tl::make_unexpected(
            fmt::format("Delete failed: {}", error.GetMessage()));
    }
    return {};
}

tl::expected<void, std::string> S3Helper::DeleteObjects(
    const std::vector<std::string> &keys) {
    // If no objects to delete, return success directly
    if (keys.empty()) {
        return {};
    }

    // Delete objects in batches (S3 can delete up to 1000 objects per request)
    const size_t batch_size = 1000;
    for (size_t i = 0; i < keys.size(); i += batch_size) {
        Aws::S3::Model::DeleteObjectsRequest request;
        request.WithBucket(bucket_);

        Aws::S3::Model::Delete delete_config;
        std::vector<Aws::S3::Model::ObjectIdentifier> objects_to_delete;

        // Build the list of objects to delete for this batch
        size_t end = std::min(i + batch_size, keys.size());
        for (size_t j = i; j < end; ++j) {
            Aws::S3::Model::ObjectIdentifier obj_id;
            obj_id.SetKey(keys[j]);
            objects_to_delete.push_back(obj_id);
        }

        delete_config.SetObjects(objects_to_delete);
        request.SetDelete(delete_config);

        // Execute delete operation
        auto outcome = s3_client_.DeleteObjects(request);
        if (!outcome.IsSuccess()) {
            return tl::make_unexpected(fmt::format(
                "DeleteObjects failed: {}", outcome.GetError().GetMessage()));
        }

        // Check if any objects failed to delete
        const auto &result = outcome.GetResult();
        if (!result.GetErrors().empty()) {
            std::string error_message;
            for (const auto &error : result.GetErrors()) {
                error_message.append(
                    fmt::format("key:{}, code:{}, message:{}", error.GetKey(),
                                error.GetCode(), error.GetMessage()));
            }
            return tl::make_unexpected(error_message);
        }
    }

    return {};
}

tl::expected<void, std::string> S3Helper::UploadFile(
    const Aws::String &file_path, const Aws::String &key) {
    // Determine S3 object name
    Aws::String s3_object_name =
        key.empty() ? file_path.substr(file_path.find_last_of("/\\") + 1) : key;

    // Use AWS SDK's automatic file handling
    auto input_data = Aws::MakeShared<Aws::FStream>(
        "PutObjectInputStream", file_path.c_str(),
        std::ios_base::in | std::ios_base::binary);

    if (!input_data->is_open()) {
        return tl::make_unexpected(
            fmt::format("Failed to open file: {}", file_path));
    }

    // Build upload request
    Aws::S3::Model::PutObjectRequest request;
    request.SetBucket(bucket_);
    request.SetKey(s3_object_name);
    request.SetBody(input_data);

    // Execute upload
    auto outcome = s3_client_.PutObject(request);

    if (!outcome.IsSuccess()) {
        return tl::make_unexpected(
            fmt::format("Upload error: {}", outcome.GetError().GetMessage()));
    }

    return {};
}

tl::expected<void, std::string> S3Helper::DownloadFile(
    const Aws::String &file_path, const Aws::String &key) {
    // Build download request
    Aws::S3::Model::GetObjectRequest request;
    request.SetBucket(bucket_);
    request.SetKey(key);

    // Execute download
    auto outcome = s3_client_.GetObject(request);

    if (!outcome.IsSuccess()) {
        return tl::make_unexpected(
            fmt::format("Download error: {}", outcome.GetError().GetMessage()));
    }

    // Get result stream
    auto &result_stream = outcome.GetResult().GetBody();

    // Open local file for writing
    Aws::OFStream file_stream(file_path.c_str(),
                              std::ios_base::out | std::ios_base::binary);
    if (!file_stream.is_open()) {
        return tl::make_unexpected(fmt::format(
            "Failed to open local file for writing: {}", file_path));
    }

    // Write S3 object content to local file
    file_stream << result_stream.rdbuf();

    if (file_stream.fail()) {
        return tl::make_unexpected(
            fmt::format("Failed to write data to local file: {}", file_path));
    }

    return {};
}

// List objects with specified prefix
tl::expected<void, std::string> S3Helper::ListObjectsWithPrefix(
    const std::string &prefix, std::vector<std::string> &object_keys) {
    object_keys.clear();

    Aws::S3::Model::ListObjectsV2Request request;
    request.WithBucket(bucket_);
    request.WithPrefix(prefix);

    // Set maximum return count, pagination may be needed if there are many
    // objects
    request.WithMaxKeys(1000);

    bool done = false;
    while (!done) {
        auto outcome = s3_client_.ListObjectsV2(request);
        if (!outcome.IsSuccess()) {
            return tl::make_unexpected(fmt::format(
                "ListObjectsV2 error: {}", outcome.GetError().GetMessage()));
        }

        const auto &result = outcome.GetResult();

        // Add all object keys to result list
        for (const auto &object : result.GetContents()) {
            object_keys.push_back(object.GetKey());
        }

        // Check if there are more objects to fetch
        if (result.GetIsTruncated()) {
            const auto &next_token = result.GetNextContinuationToken();
            if (next_token.empty()) {
                return tl::make_unexpected(
                    "ListObjectsV2 error: truncated response missing next "
                    "continuation token");
            }
            request.SetContinuationToken(next_token);
        } else {
            done = true;
        }
    }

    return {};
}

// Delete all objects with specified prefix
tl::expected<void, std::string> S3Helper::DeleteObjectsWithPrefix(
    const std::string &prefix) {
    // First list all objects matching the prefix
    std::vector<std::string> object_keys;
    if (!ListObjectsWithPrefix(prefix, object_keys)) {
        return tl::make_unexpected(
            fmt::format("Failed to list objects with prefix: {}", prefix));
    }

    // If no objects to delete, return success directly
    if (object_keys.empty()) {
        return {};
    }

    // Use existing DeleteObjects method to delete all objects
    return DeleteObjects(object_keys);
}

}  // namespace mooncake
