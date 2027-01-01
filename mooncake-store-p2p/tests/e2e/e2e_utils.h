#pragma once

#include <gflags/gflags.h>

namespace mooncake {
namespace testing {

// Common flags used in the tests

// Flags for transfer engine
#define FLAG_PROTOCOL \
    DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp")
#define FLAG_DEVICE_NAME                 \
    DEFINE_string(device_name, "ibp6s0", \
                  "Device name to use, valid if protocol=rdma")
#define FLAG_ENGINE_META_URL                                         \
    DEFINE_string(engine_meta_url, "http://127.0.0.1:8080/metadata", \
                  "Metadata connection string for transfer engine")
#define USE_ENGINE_FLAGS \
    FLAG_PROTOCOL;       \
    FLAG_DEVICE_NAME;    \
    FLAG_ENGINE_META_URL

#define FLAG_OUT_DIR \
    DEFINE_string(out_dir, "./output", "Directory for log files")

}  // namespace testing
}  // namespace mooncake
