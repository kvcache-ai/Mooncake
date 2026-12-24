#include "hugepage_config.h"

#include <string>

#include <glog/logging.h>

#include "common/byte_size.h"
#include "environ.h"
#include "environment_variables.h"

namespace mooncake {
namespace {

constexpr size_t SIZE_2MB = 2ULL * 1024 * 1024;
constexpr size_t SIZE_512MB = 512ULL * 1024 * 1024;
constexpr size_t SIZE_1GB = 1024ULL * 1024 * 1024;

}  // namespace

bool HugepageConfig::is_enabled_from_environment() {
    using Variables = HugepageEnvironmentVariables;
    return Environ::read(Variables::MC_STORE_USE_HUGEPAGE).has_value();
}

HugepageConfig HugepageConfig::from_environment() {
    HugepageConfig config;
    if (!is_enabled_from_environment()) {
        return config;
    }

    config.enabled = true;
    config.page_size = SIZE_2MB;

    using Variables = HugepageEnvironmentVariables;
    const auto raw_size = Environ::read(Variables::MC_STORE_HUGEPAGE_SIZE);
    if (!raw_size.has_value()) {
        return config;
    }

    const size_t parsed_size = StringToByteSize(*raw_size);
    if (parsed_size == SIZE_2MB || parsed_size == SIZE_512MB ||
        parsed_size == SIZE_1GB) {
        config.page_size = parsed_size;
    } else {
        LOG(WARNING) << "Invalid MC_STORE_HUGEPAGE_SIZE='" << *raw_size
                     << "'. Supported: 2MB, 512MB, 1GB. Fallback to 2MB.";
    }
    return config;
}

}  // namespace mooncake
