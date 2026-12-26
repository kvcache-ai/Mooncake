// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "config.h"

#include "bool_parser.h"
#include "integer_parser.h"

#include "glog_compat.h"

#include <charconv>
#include <cstring>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <sstream>
#include <strings.h>
#include <unistd.h>

namespace mooncake {
namespace {

std::string trimConfigToken(const std::string& value) {
    const auto begin = value.find_first_not_of(" \t\n\r");
    if (begin == std::string::npos) return "";
    const auto end = value.find_last_not_of(" \t\n\r");
    return value.substr(begin, end - begin + 1);
}

std::vector<std::string> splitConfigString(const std::string& value,
                                           char delim) {
    std::vector<std::string> result;
    std::stringstream stream(value);
    std::string item;
    while (std::getline(stream, item, delim)) {
        result.push_back(trimConfigToken(item));
    }
    return result;
}

bool parseBoolConfigEnv(const char* value, const char* env_name, bool& output) {
    const auto parsed =
        TryParseBool(value, {.token_set = BoolTokenSet::kTrueFalse,
                             .trim_ascii_whitespace = false});
    if (!parsed.has_value()) {
        LOG(WARNING) << "Ignore value from environment variable " << env_name
                     << ", it should be 0|1|true|false";
        return false;
    }
    output = *parsed;
    return true;
}

// A value that is not an integer in [min_value, max_value] keeps `output`.
template <typename T>
void parseRangedConfigEnv(const char* env_name, T min_value, T max_value,
                          T& output) {
    const char* value = std::getenv(env_name);
    if (!value) return;
    const auto parsed = TryParseInteger<T>(
        value, {.trim_ascii_whitespace = true, .allow_leading_plus = true});
    if (parsed && *parsed >= min_value && *parsed <= max_value) {
        output = *parsed;
        return;
    }
    LOG(WARNING) << "Invalid " << env_name << ": " << value
                 << "; expected an integer in [" << min_value << ", "
                 << max_value << "], keeping " << output;
}

// Parses an all|local NIC selection variable; an unset or invalid value
// keeps the current setting.
void parseNicSelectionEnv(const char* env_name, NicSelection& output) {
    const char* value = std::getenv(env_name);
    if (!value) return;
    if (strcasecmp(value, "all") == 0) {
        output = NicSelection::ALL;
    } else if (strcasecmp(value, "local") == 0) {
        output = NicSelection::LOCAL;
    } else {
        LOG(WARNING) << "Invalid " << env_name
                     << " environment value: " << value
                     << ", expected all|local, keeping default";
    }
}

void parseNicPeerAffinity(
    const char* env,
    std::unordered_map<std::string, std::vector<std::string>>& affinity) {
    affinity.clear();
    if (!env || env[0] == '\0') return;

    for (const auto& raw_rule : splitConfigString(env, ';')) {
        const auto rule = trimConfigToken(raw_rule);
        if (rule.empty()) continue;

        auto delim = rule.find('=');
        if (delim == std::string::npos) {
            LOG(WARNING) << "Invalid MC_NIC_PEER_AFFINITY rule '" << rule
                         << "'. Expected local_hca=peer_hca[,peer_hca].";
            continue;
        }

        auto local_hca = trimConfigToken(rule.substr(0, delim));
        if (local_hca.empty()) {
            LOG(WARNING) << "Invalid MC_NIC_PEER_AFFINITY rule '" << rule
                         << "': local HCA is empty.";
            continue;
        }

        std::vector<std::string> peer_hcas;
        for (const auto& peer_hca :
             splitConfigString(rule.substr(delim + 1), ',')) {
            if (!peer_hca.empty()) peer_hcas.push_back(peer_hca);
        }

        if (peer_hcas.empty()) {
            LOG(WARNING) << "Invalid MC_NIC_PEER_AFFINITY rule '" << rule
                         << "': peer HCA list is empty.";
            continue;
        }

        affinity[local_hca] = std::move(peer_hcas);
    }
}

// Returns true only when the option is set to a valid true value. Unset,
// false and invalid values all count as not requested; invalid values are
// reported by parseBoolConfigEnv.
bool readBoolConfigEnv(const char* env_name) {
    const char* raw = std::getenv(env_name);
    if (!raw) return false;
    bool parsed = false;
    return parseBoolConfigEnv(raw, env_name, parsed) && parsed;
}

// Resolves the three RDMA affinity options once with a single priority order:
// HCA peer affinity > write-prefer-destination-NIC > destination-device
// affinity > default. HCA peer affinity only counts when
// MC_NIC_PEER_AFFINITY yielded at least one valid mapping. Every requested
// option that does not take effect is logged with the reason, followed by a
// one-line summary of the final state.
void resolveRdmaAffinityOptions(GlobalConfig& config, bool requested_dest,
                                bool requested_hca, bool requested_write,
                                bool nic_peer_affinity_specified) {
    const bool hca_usable = requested_hca && !config.nic_peer_affinity.empty();

    enum class AffinityMode {
        kDefault,
        kDestDeviceAffinity,
        kWritePreferDestNic,
        kHcaPeerAffinity,
    };
    AffinityMode mode = AffinityMode::kDefault;
    if (hca_usable) {
        mode = AffinityMode::kHcaPeerAffinity;
    } else if (requested_write) {
        mode = AffinityMode::kWritePreferDestNic;
    } else if (requested_dest) {
        mode = AffinityMode::kDestDeviceAffinity;
    }

    config.enable_hca_peer_affinity = mode == AffinityMode::kHcaPeerAffinity;
    config.rdma_write_prefer_dest_nic =
        mode == AffinityMode::kWritePreferDestNic;
    config.enable_dest_device_affinity =
        mode == AffinityMode::kDestDeviceAffinity ||
        mode == AffinityMode::kWritePreferDestNic;

    const char* effective_name = "default";
    const char* mode_name = "default";
    switch (mode) {
        case AffinityMode::kHcaPeerAffinity:
            effective_name = "MC_ENABLE_HCA_PEER_AFFINITY";
            mode_name = "hca_peer_affinity";
            break;
        case AffinityMode::kWritePreferDestNic:
            effective_name = "MC_RDMA_WRITE_PREFER_DEST_NIC";
            mode_name = "write_prefer_dest_nic";
            break;
        case AffinityMode::kDestDeviceAffinity:
            effective_name = "MC_ENABLE_DEST_DEVICE_AFFINITY";
            mode_name = "dest_device_affinity";
            break;
        case AffinityMode::kDefault:
            break;
    }

    if (requested_dest && !config.enable_dest_device_affinity) {
        LOG(WARNING) << "MC_ENABLE_DEST_DEVICE_AFFINITY is ignored: "
                        "MC_ENABLE_HCA_PEER_AFFINITY has higher priority; "
                        "effective: "
                     << effective_name;
    }
    if (requested_write && !config.rdma_write_prefer_dest_nic) {
        LOG(WARNING) << "MC_RDMA_WRITE_PREFER_DEST_NIC is ignored: "
                        "MC_ENABLE_HCA_PEER_AFFINITY has higher priority; "
                        "effective: "
                     << effective_name;
    }
    if (requested_hca && !hca_usable) {
        LOG(WARNING) << "MC_ENABLE_HCA_PEER_AFFINITY is ignored: "
                        "MC_NIC_PEER_AFFINITY has no valid mapping; "
                        "effective: "
                     << effective_name;
    }
    if (nic_peer_affinity_specified && !requested_hca) {
        LOG(WARNING) << "MC_NIC_PEER_AFFINITY is ignored: "
                        "MC_ENABLE_HCA_PEER_AFFINITY is not enabled; "
                        "effective: "
                     << effective_name;
    }

    std::vector<std::string> requested;
    if (requested_dest) requested.push_back("MC_ENABLE_DEST_DEVICE_AFFINITY");
    if (requested_hca) requested.push_back("MC_ENABLE_HCA_PEER_AFFINITY");
    if (requested_write) requested.push_back("MC_RDMA_WRITE_PREFER_DEST_NIC");

    std::vector<std::string> enabled;
    std::vector<std::string> disabled;
    switch (mode) {
        case AffinityMode::kHcaPeerAffinity:
            enabled = {"MC_ENABLE_HCA_PEER_AFFINITY", "MC_NIC_PEER_AFFINITY"};
            break;
        case AffinityMode::kWritePreferDestNic:
            enabled.push_back("MC_RDMA_WRITE_PREFER_DEST_NIC");
            enabled.push_back(requested_dest
                                  ? "MC_ENABLE_DEST_DEVICE_AFFINITY"
                                  : "MC_ENABLE_DEST_DEVICE_AFFINITY(implied)");
            break;
        case AffinityMode::kDestDeviceAffinity:
            enabled = {"MC_ENABLE_DEST_DEVICE_AFFINITY"};
            break;
        case AffinityMode::kDefault:
            break;
    }
    if (requested_dest && !config.enable_dest_device_affinity) {
        disabled.push_back("MC_ENABLE_DEST_DEVICE_AFFINITY(conflict)");
    }
    if (requested_hca && !hca_usable) {
        disabled.push_back(
            "MC_ENABLE_HCA_PEER_AFFINITY(no valid MC_NIC_PEER_AFFINITY)");
    }
    if (requested_write && !config.rdma_write_prefer_dest_nic) {
        disabled.push_back("MC_RDMA_WRITE_PREFER_DEST_NIC(conflict)");
    }

    auto format_list = [](const std::vector<std::string>& items) {
        std::ostringstream oss;
        for (size_t i = 0; i < items.size(); ++i) {
            if (i) oss << ", ";
            oss << items[i];
        }
        return oss.str();
    };
    LOG(INFO) << "rdma_affinity: requested={" << format_list(requested)
              << "} effective_mode=" << mode_name << " enabled=["
              << format_list(enabled) << "] disabled=[" << format_list(disabled)
              << "]";
}

}  // namespace

// Whether a GPU peer-memory kernel module is loaded: nvidia-peermem, or
// nv_peer_mem from MLNX_OFED. ibv_reg_mr() on device memory needs one.
static bool peerMemoryModuleLoaded() {
    return std::filesystem::exists("/sys/module/nvidia_peermem") ||
           std::filesystem::exists("/sys/module/nv_peer_mem");
}

void loadGlobalConfig(GlobalConfig& config) {
    if (const char* value = std::getenv("MC_ASCEND_STANDALONE_PAIRWISE");
        value != nullptr && value[0] != '\0') {
        parseBoolConfigEnv(value, "MC_ASCEND_STANDALONE_PAIRWISE",
                           config.ascend_standalone_pairwise);
    } else if (const char* legacy = std::getenv("ASCEND_STANDALONE_PAIRWISE")) {
        parseBoolConfigEnv(legacy, "ASCEND_STANDALONE_PAIRWISE",
                           config.ascend_standalone_pairwise);
    }
    // Without a peer-memory module, ibv_reg_mr() fails with EFAULT at the
    // first GPU buffer, so the dma_buf export is the default there;
    // WITH_NVIDIA_PEERMEM below still decides when set.
    config.with_nvidia_peermem = peerMemoryModuleLoaded();

    const char* num_cq_per_ctx_env = std::getenv("MC_NUM_CQ_PER_CTX");
    if (num_cq_per_ctx_env) {
        int val = atoi(num_cq_per_ctx_env);
        if (val > 0 && val < 256) {
            config.num_cq_per_ctx = val;
            // In URMA, JFC and JFCE are bound one-to-one.
            config.num_jfc_per_ctx = val;
            config.num_jfce_per_ctx = val;
        } else
            LOG(WARNING)
                << "Ignore value from environment variable MC_NUM_CQ_PER_CTX";
    }

    const char* num_comp_channels_per_ctx_env =
        std::getenv("MC_NUM_COMP_CHANNELS_PER_CTX");
    if (num_comp_channels_per_ctx_env) {
        int val = atoi(num_comp_channels_per_ctx_env);
        if (val > 0 && val < 256)
            config.num_comp_channels_per_ctx = val;
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_NUM_COMP_CHANNELS_PER_CTX";
    }

    const char* port_env = std::getenv("MC_IB_PORT");
    if (port_env) {
        int val = atoi(port_env);
        // IB port numbers are 1-based. Accepting 0 made ibv_query_port fail on
        // every device, disabling the whole topology.
        if (val > 0 && val < 256)
            config.port = uint8_t(val);
        else
            LOG(WARNING) << "Ignore value from environment variable MC_IB_PORT";
    }

    const char* gid_index_env = std::getenv("MC_GID_INDEX");
    if (!gid_index_env) gid_index_env = std::getenv("NCCL_IB_GID_INDEX");

    if (gid_index_env) {
        int val = atoi(gid_index_env);
        if (val >= 0 && val < 256)
            config.gid_index = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_GID_INDEX";
    }

    const char* pkey_index_env = std::getenv("MC_PKEY_INDEX");
    if (pkey_index_env) {
        try {
            int val = std::stoi(pkey_index_env);
            if (val >= 0 && val <= UINT16_MAX) {
                config.pkey_index = static_cast<uint16_t>(val);
            } else {
                LOG(WARNING)
                    << "Ignore value from environment variable MC_PKEY_INDEX, "
                    << "value " << pkey_index_env
                    << " out of range (should be 0-65535)";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_PKEY_INDEX environment value: "
                         << pkey_index_env << ". Error: " << e.what();
        }
    }

    const char* max_cqe_per_ctx_env = std::getenv("MC_MAX_CQE_PER_CTX");
    if (max_cqe_per_ctx_env) {
        size_t val = atoi(max_cqe_per_ctx_env);
        if (val > 0 && val <= UINT16_MAX)
            config.max_cqe = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_CQE_PER_CTX";
    }

    const char* max_ep_per_ctx_env = std::getenv("MC_MAX_EP_PER_CTX");
    if (max_ep_per_ctx_env) {
        // Ceiling is INT32_MAX, not UINT16_MAX: the field is an int whose
        // default is already 65536, so a UINT16_MAX bound made the default
        // value impossible to set explicitly.  The real RDMA constraint is
        // enforced later against device_attr.max_qp; on EFA (SRD) this only
        // sizes the AV table and the peer_map_ eviction cap, neither of which
        // is 16-bit.
        long long val = atoll(max_ep_per_ctx_env);
        if (val > 0 && val <= INT32_MAX)
            config.max_ep_per_ctx = static_cast<int>(val);
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_EP_PER_CTX";
    }

    const char* num_qp_per_ep_env = std::getenv("MC_NUM_QP_PER_EP");
    if (num_qp_per_ep_env) {
        int val = atoi(num_qp_per_ep_env);
        if (val > 0 && val < 256)
            config.num_qp_per_ep = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_NUM_QP_PER_EP";
    }

    const char* max_sge_env = std::getenv("MC_MAX_SGE");
    if (max_sge_env) {
        size_t val = atoi(max_sge_env);
        if (val > 0 && val <= UINT16_MAX)
            config.max_sge = val;
        else
            LOG(WARNING) << "Ignore value from environment variable MC_MAX_SGE";
    }

    const char* max_wr_env = std::getenv("MC_MAX_WR");
    if (max_wr_env) {
        size_t val = atoi(max_wr_env);
        if (val > 0 && val <= UINT16_MAX) {
            config.max_wr = val;
            config.max_wr_from_env = true;
        } else {
            LOG(WARNING) << "Ignore value from environment variable MC_MAX_WR";
        }
    }

    const char* max_recv_wr_env = std::getenv("MC_MAX_RECV_WR");
    if (max_recv_wr_env) {
        int val = atoi(max_recv_wr_env);
        if (val > 0 && val <= UINT16_MAX)
            config.max_recv_wr = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_RECV_WR";
    }

    const char* max_rd_atomic_env = std::getenv("MC_MAX_RD_ATOMIC");
    if (max_rd_atomic_env) {
        int val = atoi(max_rd_atomic_env);
        if (val > 0 && val <= UINT8_MAX)
            config.max_rd_atomic = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_RD_ATOMIC";
    }

    const char* max_dest_rd_atomic_env = std::getenv("MC_MAX_DEST_RD_ATOMIC");
    if (max_dest_rd_atomic_env) {
        int val = atoi(max_dest_rd_atomic_env);
        if (val > 0 && val <= UINT8_MAX)
            config.max_dest_rd_atomic = val;
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_MAX_DEST_RD_ATOMIC";
    }

    const char* signal_interval_env = std::getenv("MC_RDMA_SIGNAL_INTERVAL");
    if (signal_interval_env) {
        int val = atoi(signal_interval_env);
        if (val > 0 && val <= UINT16_MAX)
            config.rdma_signal_interval = val;
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_SIGNAL_INTERVAL";
    }

    const char* max_inline_env = std::getenv("MC_MAX_INLINE");
    if (max_inline_env) {
        size_t val = atoi(max_inline_env);
        if (val <= UINT16_MAX)
            config.max_inline = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_INLINE";
    }

    const char* mtu_length_env = std::getenv("MC_MTU");
    if (mtu_length_env) {
        size_t val = atoi(mtu_length_env);
        if (val == 512)
            config.mtu_length = IBV_MTU_512;
        else if (val == 1024)
            config.mtu_length = IBV_MTU_1024;
        else if (val == 2048)
            config.mtu_length = IBV_MTU_2048;
        else if (val == 4096)
            config.mtu_length = IBV_MTU_4096;
        else {
            LOG(ERROR) << "Ignore value from environment variable MC_MTU, it "
                          "should be 512|1024|2048|4096";
        }
    }

    const char* handshake_port_env = std::getenv("MC_HANDSHAKE_PORT");
    if (handshake_port_env) {
        int val = atoi(handshake_port_env);
        if (val > 0 && val < 65536)
            config.handshake_port = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_HANDSHAKE_PORT";
    }

    const char* workers_per_ctx_env = std::getenv("MC_WORKERS_PER_CTX");
    if (workers_per_ctx_env) {
        size_t val = atoi(workers_per_ctx_env);
        if (val > 0 && val <= 8)
            config.workers_per_ctx = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_WORKERS_PER_CTX";
    }

    const char* slice_size_env = std::getenv("MC_SLICE_SIZE");
    if (slice_size_env) {
        size_t val = atoi(slice_size_env);
        if (val > 0)
            config.slice_size = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_SLICE_SIZE";
    }

    const char* min_reg_size_env = std::getenv("MC_MIN_REG_SIZE");
    if (min_reg_size_env) {
        size_t val = atoll(min_reg_size_env);
        if (val > 0) {
            config.eic_max_block_size = val;
            LOG(INFO) << "Barex set MC_MIN_REG_SIZE=" << val;
        } else
            LOG(WARNING)
                << "Ignore value from environment variable MC_MIN_REG_SIZE";
    }

    const char* max_mr_size_env = std::getenv("MC_MAX_MR_SIZE");
    if (max_mr_size_env) {
        uint64_t val = atoll(max_mr_size_env);
        if (val > 0) {
            config.max_mr_size = val;
        } else {
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_MR_SIZE";
        }
    }

    if (const char* max_seg_size_env = std::getenv("MC_MAX_SEG_SIZE")) {
        const auto parsed = TryParseInteger<uint64_t>(
            max_seg_size_env, {.trim_ascii_whitespace = true});
        if (parsed.has_value() && *parsed > 0) {
            config.max_seg_size = *parsed;
        } else {
            LOG(WARNING)
                << "Ignore value from environment variable MC_MAX_SEG_SIZE";
        }
    }

    const char* retry_cnt_env = std::getenv("MC_RETRY_CNT");
    if (retry_cnt_env) {
        size_t val = atoi(retry_cnt_env);
        if (val > 0 && val < 128)
            config.retry_cnt = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_RETRY_CNT";
    }

    const char* auto_gid_max_retries_env =
        std::getenv("MC_AUTO_GID_MAX_RETRIES");
    if (auto_gid_max_retries_env) {
        int val = atoi(auto_gid_max_retries_env);
        if (val >= 0 && val <= 16) {
            config.auto_gid_max_retries = val;
        } else {
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_AUTO_GID_MAX_RETRIES";
        }
    }

    const char* disable_metacache = std::getenv("MC_DISABLE_METACACHE");
    if (disable_metacache) {
        config.metacache = false;
    }

    const char* te_metadata_refresh_interval_seconds =
        std::getenv("MC_TE_METADATA_REFRESH_INTERVAL_SECONDS");
    if (te_metadata_refresh_interval_seconds) {
        try {
            int val = std::stoi(te_metadata_refresh_interval_seconds);
            if (val >= 0) {
                config.te_metadata_refresh_interval_seconds =
                    static_cast<uint64_t>(val);
            } else {
                LOG(WARNING) << "Ignore value from environment variable "
                                "MC_TE_METADATA_REFRESH_INTERVAL_SECONDS";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_TE_METADATA_REFRESH_INTERVAL_SECONDS "
                            "environment "
                            "value: "
                         << te_metadata_refresh_interval_seconds
                         << ". Error: " << e.what();
        }
    }

    const char* handshake_listen_backlog =
        std::getenv("MC_HANDSHAKE_LISTEN_BACKLOG");
    if (handshake_listen_backlog) {
        try {
            int val = std::stoi(handshake_listen_backlog);
            if (val > 0) {
                config.handshake_listen_backlog = val;
            } else {
                LOG(WARNING) << "Ignore value from environment variable "
                                "MC_HANDSHAKE_LISTEN_BACKLOG";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_HANDSHAKE_LISTEN_BACKLOG environment "
                            "value: "
                         << handshake_listen_backlog << ". Error: " << e.what();
        }
    }

    const char* handshake_connect_timeout =
        std::getenv("MC_HANDSHAKE_CONNECT_TIMEOUT");
    if (handshake_connect_timeout) {
        int val = atoi(handshake_connect_timeout);
        if (val > 0 && val < 3600)
            config.handshake_connect_timeout = val;
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_HANDSHAKE_CONNECT_TIMEOUT";
    }

    const char* handshake_recv_timeout =
        std::getenv("MC_HANDSHAKE_RECV_TIMEOUT");
    if (handshake_recv_timeout) {
        uint16_t seconds = 0;
        const char* end =
            handshake_recv_timeout + strlen(handshake_recv_timeout);
        auto [ptr, ec] = std::from_chars(handshake_recv_timeout, end, seconds);
        if (ec == std::errc() && ptr == end && seconds > 0 && seconds < 3600) {
            config.handshake_recv_timeout = seconds;
        } else {
            LOG(WARNING) << "Ignoring MC_HANDSHAKE_RECV_TIMEOUT="
                         << handshake_recv_timeout
                         << ". Expected an integer from 1 to 3599 seconds";
        }
    }

    const char* rdma_rail_pause_seconds =
        std::getenv("MC_RDMA_RAIL_PAUSE_SECONDS");
    if (rdma_rail_pause_seconds) {
        try {
            int val = std::stoi(rdma_rail_pause_seconds);
            if (val > 0 && val < 3600) {
                config.rdma_rail_pause_seconds = static_cast<uint64_t>(val);
            } else {
                LOG(WARNING) << "Ignore value from environment variable "
                                "MC_RDMA_RAIL_PAUSE_SECONDS";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_RDMA_RAIL_PAUSE_SECONDS environment "
                            "value: "
                         << rdma_rail_pause_seconds << ". Error: " << e.what();
        }
    }

    const char* rdma_worker_idle_spin_us =
        std::getenv("MC_RDMA_WORKER_IDLE_SPIN_US");
    if (rdma_worker_idle_spin_us) {
        // Strict parse (not atoi): a typo keeps the default instead of
        // silently parking or spinning every worker. 0 is a valid value.
        uint64_t val = 0;
        const char* end =
            rdma_worker_idle_spin_us + strlen(rdma_worker_idle_spin_us);
        auto [ptr, ec] = std::from_chars(rdma_worker_idle_spin_us, end, val);
        if (ec == std::errc() && ptr == end && val <= 10000000) {
            config.rdma_worker_idle_spin_us = val;
            LOG(INFO) << "Set MC_RDMA_WORKER_IDLE_SPIN_US=" << val;
        } else {
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_WORKER_IDLE_SPIN_US: "
                         << rdma_worker_idle_spin_us
                         << ". Expected an integer in range 0-10000000";
        }
    }

    const char* log_level = std::getenv("MC_LOG_LEVEL");
    config.trace = false;
    if (log_level) {
        if (strcmp(log_level, "TRACE") == 0) {
            config.log_level = google::INFO;
            config.trace = true;
        }
        if (strcmp(log_level, "INFO") == 0)
            config.log_level = google::INFO;
        else if (strcmp(log_level, "WARNING") == 0)
            config.log_level = google::WARNING;
        else if (strcmp(log_level, "ERROR") == 0)
            config.log_level = google::ERROR;
    }
    FLAGS_minloglevel = config.log_level;

    const char* slice_timeout_env = std::getenv("MC_SLICE_TIMEOUT");
    if (slice_timeout_env) {
        int val = atoi(slice_timeout_env);
        if (val > 0 && val < 65536)
            config.slice_timeout = val;
        else
            LOG(WARNING)
                << "Ignore value from environment variable MC_SLICE_TIMEOUT";
    }

    const char* conn_pause_ttl_env = std::getenv("MC_CONN_PAUSE_TTL_MS");
    if (conn_pause_ttl_env) {
        // Robust parse (not atoi): a non-numeric typo must keep the default
        // rather than silently resolve to 0. 0 is a valid explicit "disable";
        // negative / out-of-range / garbage are rejected, preserving the
        // default.
        int val = 0;
        const char* end = conn_pause_ttl_env + strlen(conn_pause_ttl_env);
        auto [ptr, ec] = std::from_chars(conn_pause_ttl_env, end, val);
        if (ec == std::errc() && ptr == end) {
            if (val >= 0 && val <= 600000) {
                config.conn_pause_ttl_ms = val;
            } else {
                LOG(WARNING) << "Ignore value from environment variable "
                                "MC_CONN_PAUSE_TTL_MS, value "
                             << conn_pause_ttl_env
                             << " out of range (should be 0-600000)";
            }
        } else {
            LOG(WARNING) << "Invalid MC_CONN_PAUSE_TTL_MS environment value: "
                         << conn_pause_ttl_env
                         << ". Expected an integer in range 0-600000";
        }
    }

    const char* context_pause_ttl_env = std::getenv("MC_CONTEXT_PAUSE_TTL_MS");
    if (context_pause_ttl_env) {
        // Robust parse (not atoi): a non-numeric typo must keep the default
        // rather than silently resolve to 0 and re-enable the legacy latch.
        // Non-positive, out-of-range and garbage values are rejected.
        int val = 0;
        const char* end = context_pause_ttl_env + strlen(context_pause_ttl_env);
        auto [ptr, ec] = std::from_chars(context_pause_ttl_env, end, val);
        if (ec == std::errc() && ptr == end) {
            if (val >= 1 && val <= 600000) {
                config.context_pause_ttl_ms = val;
            } else {
                LOG(WARNING) << "Ignore value from environment variable "
                                "MC_CONTEXT_PAUSE_TTL_MS, value "
                             << context_pause_ttl_env
                             << " out of range (should be 1-600000)";
            }
        } else {
            LOG(WARNING)
                << "Invalid MC_CONTEXT_PAUSE_TTL_MS environment value: "
                << context_pause_ttl_env
                << ". Expected an integer in range 1-600000";
        }
    }

    const char* log_dir_path = std::getenv("MC_LOG_DIR");
    if (log_dir_path) {
        // Skip initialization when the caller (host program) has already
        // initialized glog — see glog_compat.h.
        mooncake::InitGoogleLoggingOnce("mooncake-transfer-engine");
        std::error_code ec;
        if (!std::filesystem::is_directory(log_dir_path, ec)) {
            LOG(WARNING)
                << "Path [" << log_dir_path
                << "] is not a valid directory path. Still logging to stderr.";
        } else if (access(log_dir_path, W_OK) != 0) {
            LOG(WARNING)
                << "Path [" << log_dir_path
                << "] is not a permitted directory path for the current user. \
                Still logging to stderr.";
        } else {
            FLAGS_log_dir = log_dir_path;
            FLAGS_logtostderr = 0;
            FLAGS_stop_logging_if_full_disk = true;
        }
    }

    const char* min_port_env = std::getenv("MC_MIN_RPC_PORT");
    if (!min_port_env) min_port_env = std::getenv("MC_MIN_PRC_PORT");
    const char* max_port_env = std::getenv("MC_MAX_RPC_PORT");
    if (!max_port_env) max_port_env = std::getenv("MC_MAX_PRC_PORT");
    {
        int raw_min = min_port_env ? atoi(min_port_env) : config.rpc_min_port;
        int raw_max = max_port_env ? atoi(max_port_env) : config.rpc_max_port;
        auto [validated_min, validated_max] =
            ValidatePortRange(raw_min, raw_max, 15000, 17000);
        config.rpc_min_port = validated_min;
        config.rpc_max_port = validated_max;
    }

    if (std::getenv("MC_USE_IPV6")) {
        config.use_ipv6 = true;
    }

    const char* fragment_ratio = std::getenv("MC_FRAGMENT_RATIO");
    if (fragment_ratio) {
        size_t val = atoi(fragment_ratio);
        if (val > 0 && val < config.slice_size)
            config.fragment_limit = config.slice_size / val;
        else {
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_FRAGMENT_RATIO and set it to 4 as default";
            config.fragment_limit = config.slice_size / 4;
        }
    }

    const bool requested_dest_affinity =
        readBoolConfigEnv("MC_ENABLE_DEST_DEVICE_AFFINITY");
    const bool requested_hca_peer_affinity =
        readBoolConfigEnv("MC_ENABLE_HCA_PEER_AFFINITY");
    const char* nic_peer_affinity_env = std::getenv("MC_NIC_PEER_AFFINITY");
    parseNicPeerAffinity(nic_peer_affinity_env, config.nic_peer_affinity);
    const bool requested_write_prefer_dest_nic =
        readBoolConfigEnv("MC_RDMA_WRITE_PREFER_DEST_NIC");
    resolveRdmaAffinityOptions(
        config, requested_dest_affinity, requested_hca_peer_affinity,
        requested_write_prefer_dest_nic,
        nic_peer_affinity_env && nic_peer_affinity_env[0] != '\0');

    const char* log_rdma_slice_affinity_env =
        std::getenv("MC_LOG_RDMA_SLICE_AFFINITY");
    if (log_rdma_slice_affinity_env) {
        parseBoolConfigEnv(log_rdma_slice_affinity_env,
                           "MC_LOG_RDMA_SLICE_AFFINITY",
                           config.log_rdma_slice_affinity);
    }

    const char* track_rdma_posted_slices_env =
        std::getenv("MC_TRACK_RDMA_POSTED_SLICES");
    if (track_rdma_posted_slices_env) {
        parseBoolConfigEnv(track_rdma_posted_slices_env,
                           "MC_TRACK_RDMA_POSTED_SLICES",
                           config.track_rdma_posted_slices);
    }

    const char* efa_homogeneous_peers_env =
        std::getenv("MC_EFA_HOMOGENEOUS_PEERS");
    if (efa_homogeneous_peers_env) {
        parseBoolConfigEnv(efa_homogeneous_peers_env,
                           "MC_EFA_HOMOGENEOUS_PEERS",
                           config.efa_homogeneous_peers);
    }

    const char* efa_cq_drain_timeout_env =
        std::getenv("MC_EFA_CQ_DRAIN_TIMEOUT_MS");
    if (efa_cq_drain_timeout_env) {
        config.efa_cq_drain_timeout_ms = atoll(efa_cq_drain_timeout_env);
    }

    const char* efa_stall_min_env = std::getenv("MC_EFA_STALL_MIN_MS");
    if (efa_stall_min_env) {
        config.efa_stall_min_ms = atoll(efa_stall_min_env);
    }

    const char* use_rdma_twosided_env = std::getenv("MC_USE_RDMA_TWOSIDED");
    if (use_rdma_twosided_env) {
        parseBoolConfigEnv(use_rdma_twosided_env, "MC_USE_RDMA_TWOSIDED",
                           config.use_rdma_twosided);
    }

    const char* rdma_notify_enabled_env = std::getenv("MC_RDMA_NOTIFY_ENABLED");
    if (rdma_notify_enabled_env) {
        parseBoolConfigEnv(rdma_notify_enabled_env, "MC_RDMA_NOTIFY_ENABLED",
                           config.rdma_notify_enabled);
    }
    const char* rdma_notify_recv_count_env =
        std::getenv("MC_RDMA_NOTIFY_RECV_COUNT");
    if (rdma_notify_recv_count_env) {
        int val = atoi(rdma_notify_recv_count_env);
        if (val > 0 && val <= 4096)
            config.rdma_notify_recv_count = static_cast<size_t>(val);
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_NOTIFY_RECV_COUNT";
    }
    const char* rdma_notify_buffer_size_env =
        std::getenv("MC_RDMA_NOTIFY_BUFFER_SIZE");
    if (rdma_notify_buffer_size_env) {
        int val = atoi(rdma_notify_buffer_size_env);
        if (val >= 256 && val <= 65536)
            config.rdma_notify_buffer_size = static_cast<size_t>(val);
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_NOTIFY_BUFFER_SIZE";
    }
    const char* rdma_notify_max_pending_sends_env =
        std::getenv("MC_RDMA_NOTIFY_MAX_PENDING_SENDS");
    if (rdma_notify_max_pending_sends_env) {
        int val = atoi(rdma_notify_max_pending_sends_env);
        if (val > 0 && val <= 4096)
            config.rdma_notify_max_pending_sends = static_cast<size_t>(val);
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_NOTIFY_MAX_PENDING_SENDS";
    }
    const char* rdma_notify_oob_fallback_env =
        std::getenv("MC_RDMA_NOTIFY_OOB_FALLBACK");
    if (rdma_notify_oob_fallback_env) {
        parseBoolConfigEnv(rdma_notify_oob_fallback_env,
                           "MC_RDMA_NOTIFY_OOB_FALLBACK",
                           config.rdma_notify_oob_fallback);
    }
    const char* rdma_notify_connect_timeout_env =
        std::getenv("MC_RDMA_NOTIFY_CONNECT_TIMEOUT_MS");
    if (rdma_notify_connect_timeout_env) {
        int val = atoi(rdma_notify_connect_timeout_env);
        if (val >= 100 && val <= 600000)
            config.rdma_notify_connect_timeout_ms = static_cast<uint32_t>(val);
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_RDMA_NOTIFY_CONNECT_TIMEOUT_MS";
    }

    const char* maca_host_transport_env = std::getenv("MC_MACA_HOST_TRANSPORT");
    if (maca_host_transport_env) {
        parseBoolConfigEnv(maca_host_transport_env, "MC_MACA_HOST_TRANSPORT",
                           config.maca_host_transport);
    }

    const char* enable_parallel_reg_mr =
        std::getenv("MC_ENABLE_PARALLEL_REG_MR");
    if (enable_parallel_reg_mr) {
        int val = atoi(enable_parallel_reg_mr);
        if (val >= -1 && val <= 1) {
            config.parallel_reg_mr = val;
        } else {
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_ENABLE_PARALLEL_REG_MR";
        }
    }

    const char* max_concurrent_reg_mr = std::getenv("MC_MAX_CONCURRENT_REG_MR");
    if (max_concurrent_reg_mr) {
        // Robust parse (not atol): a non-numeric typo must keep the default
        // rather than silently resolve to 0, which here means "no cap" and so
        // would read as a deliberate request for the old unbounded behavior.
        // 0 is a valid explicit way to ask for no cap; negative and garbage are
        // rejected.
        size_t val = 0;
        const char* end = max_concurrent_reg_mr + strlen(max_concurrent_reg_mr);
        auto [ptr, ec] = std::from_chars(max_concurrent_reg_mr, end, val);
        if (ec == std::errc() && ptr == end) {
            config.max_concurrent_reg_mr = val;
        } else {
            LOG(WARNING) << "Invalid MC_MAX_CONCURRENT_REG_MR environment "
                            "value: "
                         << max_concurrent_reg_mr << ", keeping default";
        }
    }

    parseNicSelectionEnv("MC_EFA_NIC_SELECTION", config.efa_nic_selection);
    parseNicSelectionEnv("MC_RDMA_NIC_SELECTION", config.rdma_nic_selection);

    if (const char* value = std::getenv("MC_HIP_KFD_PIN_FIX")) {
        const auto parsed = TryParseBool(value);
        if (strcasecmp(value, "force") == 0) {
            config.hip_kfd_pin_fix = HipKfdPinFix::FORCE;
        } else if (parsed.has_value()) {
            config.hip_kfd_pin_fix =
                *parsed ? HipKfdPinFix::PROBE : HipKfdPinFix::OFF;
        } else {
            LOG(WARNING) << "Invalid MC_HIP_KFD_PIN_FIX environment value: "
                         << value << ", expected 0|1|force, keeping default";
        }
    }

    if (const char* value = std::getenv("MC_EFA_CQ_THREADS")) {
        const auto parsed = TryParseInteger<int>(
            value, {.trim_ascii_whitespace = true, .allow_leading_plus = true});
        if (parsed.has_value()) {
            config.efa_cq_threads = *parsed;
        } else {
            LOG(WARNING) << "Invalid MC_EFA_CQ_THREADS environment value: "
                         << value << ", keeping default "
                         << config.efa_cq_threads;
        }
    }

    for (const auto& [env_name, field] :
         {std::pair{"WITH_NVIDIA_PEERMEM", &config.with_nvidia_peermem},
          std::pair{"MC_RDMA_DATA_DIRECT", &config.rdma_data_direct},
          std::pair{"MC_RDMA_DATA_DIRECT_PAIRING",
                    &config.rdma_data_direct_pairing}}) {
        const char* value = std::getenv(env_name);
        if (value == nullptr) {
            continue;
        }
        const auto parsed = TryParseBool(value);
        if (parsed.has_value()) {
            *field = *parsed;
        } else {
            LOG(WARNING) << "Invalid " << env_name
                         << " environment value: " << value
                         << ", keeping default " << *field;
        }
    }

    const char* endpoint_store_type_env = std::getenv("MC_ENDPOINT_STORE_TYPE");
    if (endpoint_store_type_env) {
        if (strcmp(endpoint_store_type_env, "FIFO") == 0) {
            config.endpoint_store_type = EndpointStoreType::FIFO;
        } else if (strcmp(endpoint_store_type_env, "SIEVE") == 0) {
            config.endpoint_store_type = EndpointStoreType::SIEVE;
        } else {
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_ENDPOINT_STORE_TYPE, it should be FIFO|SIEVE";
        }
    }

    const char* traffic_class_env = std::getenv("MC_IB_TC");
    if (traffic_class_env) {
        try {
            int val = std::stoi(traffic_class_env);
            if (val >= 0 && val <= 255) {
                config.ib_traffic_class = val;
            } else {
                LOG(WARNING)
                    << "Ignore value from environment variable MC_IB_TC, "
                    << "value " << traffic_class_env
                    << " out of range (should be 0-255)";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_IB_TC environment value: "
                         << traffic_class_env << ". Error: " << e.what();
        }
    }

    const char* service_level_env = std::getenv("MC_IB_SL");
    if (service_level_env) {
        try {
            int val = std::stoi(service_level_env);
            if (val >= 0 && val <= 15) {
                config.ib_service_level = val;
            } else {
                LOG(WARNING)
                    << "Ignore value from environment variable MC_IB_SL, "
                    << "value " << service_level_env
                    << " out of range (should be 0-15)";
            }
        } catch (const std::exception& e) {
            LOG(WARNING) << "Invalid MC_IB_SL environment value: "
                         << service_level_env << ". Error: " << e.what();
        }
    }

    if (const char* value = std::getenv("MC_IB_TIMEOUT")) {
        const auto parsed = TryParseInteger<int>(
            value, {.trim_ascii_whitespace = true, .allow_leading_plus = true});
        if (parsed && *parsed >= 1 && *parsed <= 31) {
            config.ib_timeout = *parsed;
        } else {
            LOG(WARNING) << "Invalid MC_IB_TIMEOUT: " << value
                         << "; expected an integer in [1, 31], keeping "
                         << config.ib_timeout;
        }
    }

    const char* ib_relaxed_ordering_env =
        std::getenv("MC_IB_PCI_RELAXED_ORDERING");
    if (ib_relaxed_ordering_env) {
        int val = atoi(ib_relaxed_ordering_env);
        if (val >= 0 && val <= 2)
            config.ib_pci_relaxed_ordering_mode = val;
        else
            LOG(WARNING) << "Ignore value from environment variable "
                            "MC_IB_PCI_RELAXED_ORDERING, it should be 0|1|2";
    }

    const char* mlx5_qp_udp_sports_env = std::getenv("MC_MLX5_QP_UDP_SPORTS");
    if (mlx5_qp_udp_sports_env && *mlx5_qp_udp_sports_env) {
        std::vector<uint16_t> ports;
        std::stringstream ss(mlx5_qp_udp_sports_env);
        std::string item;
        bool ok = true;
        while (std::getline(ss, item, ',')) {
            // Trim leading/trailing whitespace.
            auto l = item.find_first_not_of(" \t");
            auto r = item.find_last_not_of(" \t");
            if (l == std::string::npos) continue;
            item = item.substr(l, r - l + 1);
            try {
                int val = std::stoi(item);
                if (val < 0 || val > 65535) {
                    LOG(WARNING)
                        << "MC_MLX5_QP_UDP_SPORTS entry out of range: " << item;
                    ok = false;
                    break;
                }
                ports.push_back(static_cast<uint16_t>(val));
            } catch (const std::exception& e) {
                LOG(WARNING) << "Invalid MC_MLX5_QP_UDP_SPORTS entry: " << item
                             << ". Error: " << e.what();
                ok = false;
                break;
            }
        }
        if (ok && !ports.empty()) {
            config.mlx5_qp_udp_sports = std::move(ports);
        } else if (!ok) {
            LOG(WARNING) << "Ignore MC_MLX5_QP_UDP_SPORTS entirely due to "
                            "parse errors";
        }
    }

    const char* mlx5_qp_lag_port_balance_env =
        std::getenv("MC_MLX5_QP_LAG_PORT_BALANCE");
    if (mlx5_qp_lag_port_balance_env && *mlx5_qp_lag_port_balance_env) {
        std::string val(mlx5_qp_lag_port_balance_env);
        // Trim leading/trailing whitespace.
        auto l = val.find_first_not_of(" \t");
        auto r = val.find_last_not_of(" \t");
        if (l != std::string::npos) {
            val = val.substr(l, r - l + 1);
            if (val == "1" || val == "true")
                config.mlx5_qp_lag_port_balance = true;
            else if (val == "0" || val == "false")
                config.mlx5_qp_lag_port_balance = false;
            else
                LOG(WARNING) << "Ignore MC_MLX5_QP_LAG_PORT_BALANCE: expected "
                                "0/1/true/false, got: "
                             << val;
        }
    }
    auto trim_dc_token = [](const char* raw) -> std::string {
        if (!raw) return "";
        std::string s(raw);
        size_t first = 0;
        while (first < s.size() &&
               (s[first] == ' ' || s[first] == '\t' || s[first] == '\n' ||
                s[first] == '\r' || s[first] == '\v' || s[first] == '\f')) {
            ++first;
        }
        size_t last = s.size();
        while (last > first && (s[last - 1] == ' ' || s[last - 1] == '\t' ||
                                s[last - 1] == '\n' || s[last - 1] == '\r' ||
                                s[last - 1] == '\v' || s[last - 1] == '\f')) {
            --last;
        }
        return s.substr(first, last - first);
    };
    auto to_lower_ascii = [](std::string s) -> std::string {
        for (char& ch : s) {
            if (ch >= 'A' && ch <= 'Z') {
                ch = static_cast<char>(ch - 'A' + 'a');
            }
        }
        return s;
    };
    if (const char* val = std::getenv("MC_USE_RDMA_DC")) {
        std::string lower = to_lower_ascii(trim_dc_token(val));
        if (lower == "1" || lower == "true" || lower == "yes" ||
            lower == "on") {
            config.use_rdma_dc = true;
        } else if (lower == "0" || lower == "false" || lower == "no" ||
                   lower == "off") {
            config.use_rdma_dc = false;
        } else {
            LOG(WARNING) << "Ignore MC_USE_RDMA_DC: expected 0/1/true/false, "
                            "got: "
                         << val;
        }
    }
    if (const char* val = std::getenv("MC_RDMA_DC_NUM_DCI")) {
        std::string token = trim_dc_token(val);
        bool valid = !token.empty() && token[0] != '-';
        size_t idx = (valid && token[0] == '+') ? 1 : 0;
        if (idx >= token.size()) valid = false;
        uint64_t parsed = 0;
        for (; valid && idx < token.size(); ++idx) {
            if (token[idx] < '0' || token[idx] > '9') {
                valid = false;
                break;
            }
            parsed = parsed * 10 + static_cast<uint64_t>(token[idx] - '0');
            if (parsed > 64) {
                valid = false;
                break;
            }
        }
        if (valid && parsed >= 1 && parsed <= 64) {
            config.rdma_dc_num_dci = static_cast<size_t>(parsed);
        } else {
            LOG(WARNING) << "Ignore MC_RDMA_DC_NUM_DCI: expected integer in "
                            "[1, 64], got: "
                         << val;
        }
    }
    if (const char* val = std::getenv("MC_RDMA_DC_DCI_SELECTION")) {
        std::string lower = to_lower_ascii(trim_dc_token(val));
        if (lower == "peer_hash") {
            config.rdma_dc_dci_selection = RdmaDcDciSelection::PEER_HASH;
        } else if (lower == "round_robin") {
            config.rdma_dc_dci_selection = RdmaDcDciSelection::ROUND_ROBIN;
        } else {
            LOG(WARNING) << "Ignore MC_RDMA_DC_DCI_SELECTION: expected "
                            "peer_hash or round_robin, got: "
                         << val;
        }
    }

    if (const char* val = std::getenv("MC_TE_PATH_STATS")) {
        parseBoolConfigEnv(val, "MC_TE_PATH_STATS", config.enable_path_stats);
    }
    parseRangedConfigEnv<uint64_t>("MC_TE_PATH_STATS_WINDOW_MS", 1, 3600000,
                                   config.path_stats_window_ms);
    parseRangedConfigEnv<uint32_t>("MC_TE_PATH_STATS_SLICES", 1, 600,
                                   config.path_stats_slices);
    parseRangedConfigEnv<size_t>("MC_TE_PATH_STATS_MAX", 0, size_t{1} << 20,
                                 config.path_stats_max_paths);
}

std::string mtuLengthToString(ibv_mtu mtu) {
    if (mtu == IBV_MTU_512)
        return "IBV_MTU_512";
    else if (mtu == IBV_MTU_1024)
        return "IBV_MTU_1024";
    else if (mtu == IBV_MTU_2048)
        return "IBV_MTU_2048";
    else if (mtu == IBV_MTU_4096)
        return "IBV_MTU_4096";
    else
        return "UNKNOWN";
}

void updateGlobalConfig(ibv_device_attr& device_attr) {
    auto& config = globalConfig();
    if (config.max_ep_per_ctx * config.num_qp_per_ep >
        (size_t)device_attr.max_qp)
        config.max_ep_per_ctx = device_attr.max_qp / config.num_qp_per_ep;
    if (config.num_cq_per_ctx > (size_t)device_attr.max_cq)
        config.num_cq_per_ctx = device_attr.max_cq;
    if (config.max_wr > (size_t)device_attr.max_qp_wr)
        config.max_wr = device_attr.max_qp_wr;
    if (config.max_recv_wr > (size_t)device_attr.max_qp_wr)
        config.max_recv_wr = device_attr.max_qp_wr;
    if (config.max_sge > (size_t)device_attr.max_sge)
        config.max_sge = device_attr.max_sge;
    if (config.max_cqe > (size_t)device_attr.max_cqe)
        config.max_cqe = device_attr.max_cqe;
    if (config.max_mr_size > device_attr.max_mr_size)
        config.max_mr_size = device_attr.max_mr_size;
}

void dumpGlobalConfig() {
    auto& config = globalConfig();
    LOG(INFO) << "=== GlobalConfig ===";
    LOG(INFO) << "num_cq_per_ctx = " << config.num_cq_per_ctx;
    LOG(INFO) << "num_comp_channels_per_ctx = "
              << config.num_comp_channels_per_ctx;
    LOG(INFO) << "port = " << config.port;
    LOG(INFO) << "gid_index = " << config.gid_index;
    LOG(INFO) << "pkey_index = " << config.pkey_index;
    LOG(INFO) << "max_mr_size = " << config.max_mr_size;
    LOG(INFO) << "max_seg_size = " << config.max_seg_size;
    LOG(INFO) << "max_cqe = " << config.max_cqe;
    LOG(INFO) << "max_ep_per_ctx = " << config.max_ep_per_ctx;
    LOG(INFO) << "num_qp_per_ep = " << config.num_qp_per_ep;
    LOG(INFO) << "max_sge = " << config.max_sge;
    LOG(INFO) << "max_wr = " << config.max_wr;
    LOG(INFO) << "max_recv_wr = "
              << (config.max_recv_wr ? std::to_string(config.max_recv_wr)
                                     : std::string("<unset, = max_wr>"));
    LOG(INFO) << "max_rd_atomic = "
              << (config.max_rd_atomic
                      ? std::to_string(config.max_rd_atomic)
                      : std::string("<unset, device default>"));
    LOG(INFO) << "max_dest_rd_atomic = "
              << (config.max_dest_rd_atomic
                      ? std::to_string(config.max_dest_rd_atomic)
                      : std::string("<unset, device default>"));
    LOG(INFO) << "rdma_signal_interval = " << config.rdma_signal_interval;
    LOG(INFO) << "max_inline = " << config.max_inline;
    LOG(INFO) << "mtu_length = " << mtuLengthToString(config.mtu_length);
    LOG(INFO) << "parallel_reg_mr = " << config.parallel_reg_mr;
    LOG(INFO) << "efa_homogeneous_peers = " << config.efa_homogeneous_peers;
    LOG(INFO) << "efa_cq_drain_timeout_ms = " << config.efa_cq_drain_timeout_ms;
    LOG(INFO) << "efa_stall_min_ms = " << config.efa_stall_min_ms;
    LOG(INFO) << "efa_nic_selection = "
              << (config.efa_nic_selection == EfaNicSelection::LOCAL ? "local"
                                                                     : "all");
    LOG(INFO) << "rdma_nic_selection = "
              << (config.rdma_nic_selection == NicSelection::LOCAL ? "local"
                                                                   : "all");
    LOG(INFO) << "ib_traffic_class = " << config.ib_traffic_class;
    LOG(INFO) << "ib_service_level = " << config.ib_service_level;
    LOG(INFO) << "ib_timeout = " << config.ib_timeout;
    LOG(INFO) << "te_metadata_refresh_interval_seconds = "
              << config.te_metadata_refresh_interval_seconds;
    LOG(INFO) << "rdma_rail_pause_seconds = " << config.rdma_rail_pause_seconds;
    LOG(INFO) << "rdma_worker_idle_spin_us = "
              << config.rdma_worker_idle_spin_us;
    {
        std::ostringstream oss;
        for (size_t i = 0; i < config.mlx5_qp_udp_sports.size(); ++i) {
            if (i) oss << ",";
            oss << config.mlx5_qp_udp_sports[i];
        }
        LOG(INFO) << "mlx5_qp_udp_sports = ["
                  << (config.mlx5_qp_udp_sports.empty() ? "<unset>" : oss.str())
                  << "]";
    }
    LOG(INFO) << "mlx5_qp_lag_port_balance = "
              << (config.mlx5_qp_lag_port_balance ? "true" : "false");
    LOG(INFO) << "rdma_write_prefer_dest_nic = "
              << (config.rdma_write_prefer_dest_nic ? "true" : "false");
    LOG(INFO) << "log_rdma_slice_affinity = "
              << (config.log_rdma_slice_affinity ? "true" : "false");
    LOG(INFO) << "track_rdma_posted_slices = "
              << (config.track_rdma_posted_slices ? "true" : "false");
    LOG(INFO) << "use_rdma_twosided = "
              << (config.use_rdma_twosided ? "true" : "false");
    LOG(INFO) << "rdma_notify_enabled = "
              << (config.rdma_notify_enabled ? "true" : "false");
    LOG(INFO) << "rdma_notify_recv_count = " << config.rdma_notify_recv_count;
    LOG(INFO) << "rdma_notify_buffer_size = " << config.rdma_notify_buffer_size;
    LOG(INFO) << "rdma_notify_max_pending_sends = "
              << config.rdma_notify_max_pending_sends;
    LOG(INFO) << "rdma_notify_oob_fallback = "
              << (config.rdma_notify_oob_fallback ? "true" : "false");
    LOG(INFO) << "use_rdma_dc = " << (config.use_rdma_dc ? "true" : "false");
    LOG(INFO) << "rdma_dc_num_dci = " << config.rdma_dc_num_dci;
    LOG(INFO) << "rdma_dc_dci_selection = "
              << (config.rdma_dc_dci_selection ==
                          RdmaDcDciSelection::ROUND_ROBIN
                      ? "round_robin"
                      : "peer_hash");
    LOG(INFO) << "enable_path_stats = " << config.enable_path_stats;
    LOG(INFO) << "path_stats_window_ms = " << config.path_stats_window_ms;
    LOG(INFO) << "path_stats_slices = " << config.path_stats_slices;
    LOG(INFO) << "path_stats_max_paths = " << config.path_stats_max_paths;
}

GlobalConfig& globalConfig() {
    static GlobalConfig config;
    static std::once_flag g_once_flag;
    std::call_once(g_once_flag, []() { loadGlobalConfig(config); });
    return config;
}

uint16_t getDefaultHandshakePort() { return globalConfig().handshake_port; }

std::pair<int, int> ValidatePortRange(int min_port, int max_port,
                                      int default_min, int default_max) {
    constexpr int kMinAllowed = 1024;
    constexpr int kEphemeralStart = 32768;
    constexpr int kEphemeralEnd = 60999;
    constexpr int kMaxAllowed = 65535;

    auto is_valid_port = [&](int p) {
        return p >= kMinAllowed && p <= kMaxAllowed &&
               !(p >= kEphemeralStart && p <= kEphemeralEnd);
    };

    if (!is_valid_port(min_port) || !is_valid_port(max_port) ||
        min_port > max_port) {
        LOG(WARNING) << "Invalid port range [" << min_port << ", " << max_port
                     << "], falling back to default [" << default_min << ", "
                     << default_max << "]";
        return {default_min, default_max};
    }
    return {min_port, max_port};
}
}  // namespace mooncake
