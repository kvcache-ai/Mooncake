//! Node lifecycle state, route write fencing, and membership snapshots.

mod handoff;
mod heartbeat;
mod lease;
mod membership;
mod reachability;
mod registry;
mod state;
mod sync;

pub use handoff::{
    hot_upgrade_successor, prepare_evacuation, renew_draining_lease, require_active_successor,
    StartupActivation,
};
pub use heartbeat::{
    DirectHeartbeatRecovery, HeartbeatObservation, HeartbeatRecovery, HeartbeatSchedule,
};
pub use lease::{LeaseChannel, LeasePublication, LeasePublisher, LeaseUpdate};
pub use membership::{
    filter_live_client_leases, shared_suspect_runtime_cache, LiveMembership,
    SharedSuspectRuntimeCache,
};
pub use reachability::{NodeReachability, PeerConnector};
pub use registry::NodeRegistry;
pub use state::{NodeLifecycle, RouteWriteGate, RouteWritePermit};
pub use sync::{stable_phase_spread_ms, MembershipSyncHandle};
