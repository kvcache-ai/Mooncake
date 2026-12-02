// Measures how fast offload writes reach the disk through the bucket storage
// backend. Each round prepares every bucket of a batch, submits them
// together, and is timed until the last bucket's fdatasync has returned.
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "storage_backend.h"

using namespace mooncake;

namespace {

using SteadyClock = std::chrono::steady_clock;
constexpr double kGiga = 1e9;

struct Options {
    std::string path;
    std::string devices;          // comma-separated block device names
    size_t workers = 0;           // write_io_workers
    bool hybrid = false;          // aligned_uring_write
    bool aligned_layout = false;  // aligned_direct_write
    size_t value_size = 16 << 20;
    size_t slices = 1;
    bool align_stream = false;  // 4 KiB keys put every slice on a block edge
    size_t batches = 48;
    size_t buckets = 64;
    size_t keys = 2;
    size_t write_back = 64 << 20;
    size_t sub_batch_bytes = 0;  // 0 keeps the backend's default
    size_t bucket_size = 32 << 20;
    size_t bucket_keys = 0;      // 0 keeps the backend default (500)
    size_t token_size = 0;       // 0: read_iops counts objects; else bytes/op
    bool verify = true;
    size_t read_threads = 0;  // 0 skips the read phase
    size_t read_secs = 20;
    size_t read_batch = 16;   // objects per BatchLoad call in the read phase
    size_t read_io_workers = 0;  // 0 keeps the backend default
};

bool ParseSize(const std::string& text, size_t& value) {
    char* end = nullptr;
    errno = 0;
    const unsigned long long parsed = std::strtoull(text.c_str(), &end, 10);
    if (errno != 0 || end != text.c_str() + text.size()) return false;
    value = static_cast<size_t>(parsed);
    return true;
}

bool ParseOptions(int argc, char** argv, Options& options) {
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string name = argv[i];
        const std::string& value = argv[i + 1];
        size_t number = 0;
        if (name == "--path") {
            options.path = value;
        } else if (name == "--devices") {
            options.devices = value;
        } else if (name == "--workers" && ParseSize(value, number)) {
            options.workers = number;
        } else if (name == "--hybrid" && ParseSize(value, number)) {
            options.hybrid = number != 0;
        } else if (name == "--aligned" && ParseSize(value, number)) {
            options.aligned_layout = number != 0;
        } else if (name == "--value-size" && ParseSize(value, number)) {
            options.value_size = number;
        } else if (name == "--slices" && ParseSize(value, number)) {
            options.slices = number;
        } else if (name == "--align-stream" && ParseSize(value, number)) {
            options.align_stream = number != 0;
        } else if (name == "--batches" && ParseSize(value, number)) {
            options.batches = number;
        } else if (name == "--buckets" && ParseSize(value, number)) {
            options.buckets = number;
        } else if (name == "--keys" && ParseSize(value, number)) {
            options.keys = number;
        } else if (name == "--write-back" && ParseSize(value, number)) {
            options.write_back = number;
        } else if (name == "--sub-batch-bytes" && ParseSize(value, number)) {
            options.sub_batch_bytes = number;
        } else if (name == "--bucket-size" && ParseSize(value, number)) {
            options.bucket_size = number;
        } else if (name == "--bucket-keys-limit" && ParseSize(value, number)) {
            options.bucket_keys = number;
        } else if (name == "--token-size" && ParseSize(value, number)) {
            options.token_size = number;
        } else if (name == "--verify" && ParseSize(value, number)) {
            options.verify = number != 0;
        } else if (name == "--read-threads" && ParseSize(value, number)) {
            options.read_threads = number;
        } else if (name == "--read-secs" && ParseSize(value, number)) {
            options.read_secs = number;
        } else if (name == "--read-batch" && ParseSize(value, number)) {
            options.read_batch = number;
        } else if (name == "--read-io-workers" && ParseSize(value, number)) {
            options.read_io_workers = number;
        } else {
            return false;
        }
    }
    return !options.path.empty() && options.value_size != 0 &&
           options.slices != 0 && options.value_size % options.slices == 0 &&
           options.batches != 0 && options.buckets != 0 &&
           options.keys != 0 && !(options.hybrid && options.aligned_layout) &&
           (!options.align_stream || options.value_size % 4096 == 0);
}

// Only plain block device names are accepted, e.g. "md127,nvme0n1p2".
bool SplitDevices(const std::string& text, std::vector<std::string>& devices) {
    size_t begin = 0;
    for (;;) {
        const size_t comma = text.find(',', begin);
        const std::string name =
            text.substr(begin, comma == std::string::npos ? std::string::npos
                                                           : comma - begin);
        if (name.empty()) return false;
        for (const char character : name) {
            if (!std::isalnum(static_cast<unsigned char>(character))) {
                return false;
            }
        }
        devices.push_back(name);
        if (comma == std::string::npos) break;
        begin = comma + 1;
    }
    return !devices.empty();
}

// Sectors written to the devices so far: field 8 of /sys/class/block/<dev>/stat.
uint64_t SectorsWritten(const std::vector<std::string>& devices) {
    uint64_t total = 0;
    for (const auto& device : devices) {
        std::ifstream stat("/sys/class/block/" + device + "/stat");
        uint64_t fields[7] = {};
        for (auto& field : fields) {
            if (!(stat >> field)) return 0;
        }
        total += fields[6];
    }
    return total;
}

// CPU seconds this process has used, all threads included.
double CpuSeconds() {
    struct rusage usage {};
    if (getrusage(RUSAGE_SELF, &usage) != 0) return 0;
    return usage.ru_utime.tv_sec + usage.ru_stime.tv_sec +
           (usage.ru_utime.tv_usec + usage.ru_stime.tv_usec) / 1e6;
}

// Samples the device write counters every 200 ms.
class DeviceSampler {
   public:
    explicit DeviceSampler(std::vector<std::string> devices)
        : devices_(std::move(devices)), thread_([this] { Loop(); }) {}

    ~DeviceSampler() {
        stop_.store(true);
        thread_.join();
    }

    // Highest device write rate over any second covered by the samples.
    double PeakBytesPerSecond() const {
        std::lock_guard<std::mutex> lock(mutex_);
        double peak = 0;
        for (size_t first = 0; first < samples_.size(); ++first) {
            size_t last = first;
            while (last < samples_.size() &&
                   samples_[last].time - samples_[first].time <
                       std::chrono::seconds(1)) {
                ++last;
            }
            if (last >= samples_.size()) break;
            const double seconds =
                std::chrono::duration<double>(samples_[last].time -
                                              samples_[first].time)
                    .count();
            if (seconds <= 0) continue;
            peak = std::max(
                peak, static_cast<double>(samples_[last].sectors -
                                          samples_[first].sectors) *
                          512 / seconds);
        }
        return peak;
    }

   private:
    struct Sample {
        SteadyClock::time_point time;
        uint64_t sectors;
    };

    void Loop() {
        while (!stop_.load()) {
            const auto now = SteadyClock::now();
            const uint64_t sectors = SectorsWritten(devices_);
            {
                std::lock_guard<std::mutex> lock(mutex_);
                samples_.push_back({now, sectors});
            }
            std::this_thread::sleep_until(now + std::chrono::milliseconds(200));
        }
    }

    const std::vector<std::string> devices_;
    std::atomic<bool> stop_{false};
    mutable std::mutex mutex_;
    std::vector<Sample> samples_;
    std::thread thread_;
};

using AlignedBuffer = std::unique_ptr<char, decltype(&std::free)>;

AlignedBuffer AllocateAligned(size_t size) {
    void* buffer = nullptr;
    if (posix_memalign(&buffer, 4096, size) != 0) {
        return AlignedBuffer(nullptr, &std::free);
    }
    return AlignedBuffer(static_cast<char*>(buffer), &std::free);
}

void FillPattern(char* data, size_t size, uint64_t seed) {
    uint64_t state = seed;
    auto* words = reinterpret_cast<uint64_t*>(data);
    for (size_t i = 0; i < size / 8; ++i) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        words[i] = state;
    }
    std::memset(data + (size / 8) * 8, static_cast<int>(seed & 0xff),
                size % 8);
}

std::string MakeKey(const Options& options, size_t batch, size_t object) {
    std::string key = "k" + std::to_string(batch) + "_" + std::to_string(object);
    if (options.align_stream) key.resize(4096, 'x');
    return key;
}

// Object `object` of bucket `bucket` reads its slices from the pool entry
// (bucket * keys + object) * slices onward.
size_t PoolIndex(const Options& options, size_t bucket, size_t object) {
    return (bucket * options.keys + object) * options.slices;
}

BucketStorageBackend::OffloadObjects MakeBucket(
    const Options& options, const std::vector<AlignedBuffer>& pool,
    size_t batch, size_t bucket) {
    const size_t slice_size = options.value_size / options.slices;
    BucketStorageBackend::OffloadObjects objects;
    for (size_t object = 0; object < options.keys; ++object) {
        std::vector<Slice> slices;
        for (size_t slice = 0; slice < options.slices; ++slice) {
            const size_t index = PoolIndex(options, bucket, object) + slice;
            slices.push_back(Slice{pool[index].get(), slice_size});
        }
        objects.emplace(MakeKey(options, batch, bucket * options.keys + object),
                        std::move(slices));
    }
    return objects;
}

ErrorCode AcceptAll(const std::vector<std::string>&,
                    std::vector<StorageObjectMetadata>&) {
    return ErrorCode::OK;
}

// Reads 16 random objects back and compares them with the pool.
bool VerifySamples(BucketStorageBackend& backend, const Options& options,
                   const std::vector<AlignedBuffer>& pool, size_t& checked) {
    const size_t slice_size = options.value_size / options.slices;
    std::mt19937_64 random(12345);
    for (int sample = 0; sample < 16; ++sample) {
        const size_t batch = random() % options.batches;
        const size_t bucket = random() % options.buckets;
        const size_t object = random() % options.keys;
        const std::string key =
            MakeKey(options, batch, bucket * options.keys + object);
        // The io_uring read path fills whole 4 KiB blocks around the value.
        AlignedBuffer buffer = AllocateAligned(options.value_size + 8192);
        std::unordered_map<std::string, Slice> load;
        load.emplace(key, Slice{buffer.get(), options.value_size});
        auto loaded = backend.BatchLoad(load);
        if (!loaded) return false;
        const auto& value = load.at(key);
        if (value.size != options.value_size) return false;
        for (size_t slice = 0; slice < options.slices; ++slice) {
            if (std::memcmp(static_cast<const char*>(value.ptr) +
                                slice * slice_size,
                            pool[PoolIndex(options, bucket, object) + slice]
                                .get(),
                            slice_size) != 0) {
                return false;
            }
        }
        ++checked;
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    Options options;
    std::vector<std::string> devices;
    if (!ParseOptions(argc, argv, options) ||
        !SplitDevices(options.devices, devices)) {
        std::cerr << "usage: hybrid_write_bench --path DIR [--devices md127] "
                     "[--workers N] [--hybrid 0|1] [--aligned 0|1] "
                     "[--value-size BYTES] [--slices N] [--align-stream 0|1] "
                     "[--sub-batch-bytes BYTES] "
                     "[--batches N] [--buckets N] [--keys N] "
                     "[--bucket-size BYTES] [--bucket-keys-limit N] "
                     "[--read-threads N] [--read-secs N] [--read-batch N] "
                     "[--read-io-workers N]\n";
        return 2;
    }

    FileStorageConfig config;
    config.storage_filepath = options.path;
    config.use_uring = true;
    BucketBackendConfig bucket_config;
    bucket_config.write_io_workers = options.workers;
    if (options.read_io_workers > 0) {
        bucket_config.read_io_workers =
            static_cast<int64_t>(options.read_io_workers);
    }
    bucket_config.aligned_uring_write = options.hybrid;
    bucket_config.aligned_direct_write = options.aligned_layout;
    bucket_config.write_back_buffer_bytes = options.write_back;
    if (options.sub_batch_bytes > 0) {
        bucket_config.write_sub_batch_bytes = options.sub_batch_bytes;
    }
    bucket_config.bucket_size_limit = options.bucket_size;
    if (options.bucket_keys > 0) {
        bucket_config.bucket_keys_limit =
            static_cast<int64_t>(options.bucket_keys);
    }
    BucketStorageBackend backend(config, bucket_config);
    auto initialized = backend.Init();
    if (!initialized) {
        std::cerr << "backend init failed: " << initialized.error() << "\n";
        return 3;
    }

    const size_t slice_size = options.value_size / options.slices;
    const size_t pool_count = options.buckets * options.keys * options.slices;
    std::vector<AlignedBuffer> pool;
    pool.reserve(pool_count);
    for (size_t index = 0; index < pool_count; ++index) {
        pool.push_back(AllocateAligned(slice_size));
        if (!pool.back()) {
            std::cerr << "out of memory for the source buffers\n";
            return 3;
        }
        FillPattern(pool.back().get(), slice_size, index + 1);
    }

    const uint64_t bytes = static_cast<uint64_t>(options.batches) *
                           options.buckets * options.keys * options.value_size;
    ErrorCode failure = ErrorCode::OK;
    size_t checked = 0;
    double seconds = 0;
    double device_gb_s = 0;
    double peak_gb_s = 0;
    double cpu_seconds = 0;
    uint64_t device_bytes = 0;
    {
        DeviceSampler sampler(devices);
        std::this_thread::sleep_for(std::chrono::milliseconds(400));
        const auto start = SteadyClock::now();
        const uint64_t sectors_before = SectorsWritten(devices);
        const double cpu_before = CpuSeconds();
        for (size_t batch = 0; batch < options.batches; ++batch) {
            if (options.workers > 0) {
                BucketStorageBackend::PendingOffloads pending;
                for (size_t bucket = 0; bucket < options.buckets; ++bucket) {
                    auto prepared = backend.PrepareOffload(
                        pending, MakeBucket(options, pool, batch, bucket),
                        AcceptAll);
                    if (!prepared) {
                        failure = prepared.error();
                        break;
                    }
                }
                if (failure == ErrorCode::OK) {
                    auto written = backend.SubmitOffloadsAndWait(pending);
                    if (!written) failure = written.error();
                }
            } else {
                for (size_t bucket = 0; bucket < options.buckets; ++bucket) {
                    auto written = backend.BatchOffload(
                        MakeBucket(options, pool, batch, bucket), AcceptAll);
                    if (!written) {
                        failure = written.error();
                        break;
                    }
                }
            }
            if (failure != ErrorCode::OK) break;
        }
        const auto end = SteadyClock::now();
        cpu_seconds = CpuSeconds() - cpu_before;
        const uint64_t sectors_after = SectorsWritten(devices);
        seconds = std::chrono::duration<double>(end - start).count();
        device_bytes = (sectors_after - sectors_before) * 512;
        device_gb_s = static_cast<double>(device_bytes) / kGiga / seconds;
        peak_gb_s = sampler.PeakBytesPerSecond() / kGiga;
    }
    if (failure == ErrorCode::OK && options.verify) {
        if (!VerifySamples(backend, options, pool, checked)) {
            failure = ErrorCode::INTERNAL_ERROR;
        }
    }

    double read_gb_s = 0;
    uint64_t read_ops = 0;
    if (failure == ErrorCode::OK && options.read_threads > 0) {
        std::atomic<uint64_t> read_bytes{0};
        std::atomic<uint64_t> read_count{0};
        std::atomic<bool> read_ok{true};
        const auto read_start = SteadyClock::now();
        std::mt19937_64 seed_random(67890);
        std::vector<uint64_t> seeds(options.read_threads);
        for (auto& seed : seeds) seed = seed_random();
        std::vector<std::thread> readers;
        readers.reserve(options.read_threads);
        for (size_t t = 0; t < options.read_threads; ++t) {
            readers.emplace_back([&, t, seed = seeds[t]] {
                std::mt19937_64 random(seed);
                const size_t per_call =
                    std::max<size_t>(1, options.read_batch);
                std::vector<AlignedBuffer> buffers;
                buffers.reserve(per_call);
                for (size_t i = 0; i < per_call; ++i)
                    buffers.push_back(
                        AllocateAligned(options.value_size + 8192));
                uint64_t bytes = 0;
                uint64_t ops = 0;
                while (SteadyClock::now() - read_start <
                       std::chrono::seconds(options.read_secs)) {
                    std::unordered_map<std::string, Slice> load;
                    for (size_t i = 0; i < per_call; ++i) {
                        const size_t batch = random() % options.batches;
                        const size_t bucket = random() % options.buckets;
                        const size_t object = random() % options.keys;
                        const std::string key = MakeKey(
                            options, batch, bucket * options.keys + object);
                        load.emplace(
                            key, Slice{buffers[i].get(), options.value_size});
                    }
                    if (!backend.BatchLoad(load)) {
                        read_ok.store(false, std::memory_order_relaxed);
                        return;
                    }
                    bytes += load.size() * options.value_size;
                    ++ops;
                }
                read_bytes.fetch_add(bytes, std::memory_order_relaxed);
                read_count.fetch_add(ops, std::memory_order_relaxed);
            });
        }
        for (auto& reader : readers) reader.join();
        const double read_seconds = std::chrono::duration<double>(
            SteadyClock::now() - read_start).count();
        read_gb_s = static_cast<double>(read_bytes.load()) / kGiga /
                    read_seconds;
        read_ops = read_count.load();
        if (!read_ok.load(std::memory_order_relaxed)) {
            failure = ErrorCode::INTERNAL_ERROR;
        }
    }

    std::cout << "RESULT"
              << " workers=" << options.workers << " hybrid=" << options.hybrid
              << " aligned_layout=" << options.aligned_layout
              << " value_size=" << options.value_size
              << " slices=" << options.slices
              << " align_stream=" << options.align_stream
              << " buckets=" << options.buckets << " keys=" << options.keys
              << " write_back=" << options.write_back
              << " sub_batch_bytes="
              << bucket_config.write_sub_batch_bytes
              << " batch_keys_limit=" << bucket_config.bucket_keys_limit
              << " batches=" << options.batches << " bytes=" << bytes
              << " seconds=" << seconds
              << " gb_s=" << static_cast<double>(bytes) / kGiga / seconds
              << " device_gb_s=" << device_gb_s
              << " peak1s_device_gb_s=" << peak_gb_s
              << " cpu_seconds=" << cpu_seconds
              << " cpu_ms_per_gib="
              << cpu_seconds * 1000 / (static_cast<double>(bytes) / (1 << 30))
              << " device_bytes=" << device_bytes << " error=" << failure
              << " verified=" << (checked > 0 ? 1 : 0) << "\n";
    if (options.read_threads > 0) {
        std::cout << "READ_RESULT"
                  << " read_threads=" << options.read_threads
                  << " read_batch=" << options.read_batch
                  << " read_io_workers="
                  << bucket_config.read_io_workers
                  << " read_secs=" << options.read_secs
                  << " read_gb_s=" << read_gb_s
                  << " read_iops="
                  << (options.token_size > 0
                          ? read_gb_s * kGiga / options.token_size
                          : (options.value_size > 0
                                 ? read_gb_s * kGiga / options.value_size
                                 : 0))
                  << " read_page_iops="
                  << (options.value_size > 0
                          ? read_gb_s * kGiga / options.value_size
                          : 0)
                  << " read_ops=" << read_ops
                  << " error=" << failure << "\n";
    }
    return failure == ErrorCode::OK ? 0 : 4;
}
