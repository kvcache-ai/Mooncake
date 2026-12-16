#pragma once

#include "client_liveness_state.h"
#include "metrics/primitives.h"

namespace mooncake {

// Client session & liveness metrics (defined in client_session_registry.cpp).
MC_DECLARE_GAUGE(master_active_clients);
MC_DECLARE_GAUGE(master_client_liveness_active_clients);
MC_DECLARE_GAUGE(master_client_liveness_suspected_clients);
MC_DECLARE_GAUGE(master_client_liveness_offline_clients);
MC_DECLARE_COUNTER(master_client_liveness_suspected_transitions_total);
MC_DECLARE_COUNTER(master_client_liveness_recoveries_total);
MC_DECLARE_COUNTER(master_client_liveness_offline_transitions_total);

// Client offboarding metrics (defined in client_offboarding.cpp).
MC_DECLARE_GAUGE(master_client_offboarding_queue_depth);
MC_DECLARE_HISTOGRAM(master_client_offboarding_duration_ms);
MC_DECLARE_COUNTER(master_client_offboarding_retries_total);
MC_DECLARE_COUNTER(master_client_offboarding_alerts_total);

inline void RecordClientLivenessRemoved(ClientLivenessState state) noexcept {
    switch (state) {
        case ClientLivenessState::ACTIVE:
            master_client_liveness_active_clients.Decrement(1);
            break;
        case ClientLivenessState::SUSPECTED:
            master_client_liveness_suspected_clients.Decrement(1);
            break;
        case ClientLivenessState::OFFLINE:
            master_client_liveness_offline_clients.Decrement(1);
            break;
    }
}

}  // namespace mooncake
