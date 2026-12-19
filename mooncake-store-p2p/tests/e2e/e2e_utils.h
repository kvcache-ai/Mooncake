#pragma once

#include <gflags/gflags.h>

namespace mooncake {
namespace testing {

// Common flags used in the tests

// Flags for transfer engine
#define FLAG_protocol \
    DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
#define FLAG_device_name                 \
    DEFINE_string(device_name, "ibp6s0", \
                  "Device name to use, valid if protocol=rdma");
#define FLAG_engine_meta_url                                         \
    DEFINE_string(engine_meta_url, "http://127.0.0.1:8080/metadata", \
                  "Metadata connection string for transfer engine");
#define USE_engine_flags FLAG_protocol FLAG_device_name FLAG_engine_meta_url

#define FLAG_out_dir \
    DEFINE_string(out_dir, "./output", "Directory for log files");

}  // namespace testing
}  // namespace mooncake
