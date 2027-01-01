//! Peer reachability decisions for segment takeover and remote reads.
use std::sync::Arc;
use std::time::Duration;

use mooncake_store_core::{ClientLease, Result, StoreError};

use crate::NodeRegistry;

/// An unsuccessful connection is distinct from an invalid or missing endpoint.
pub trait PeerConnector: Send + Sync {
    fn try_connect(&self, lease: &ClientLease, timeout: Duration) -> Result<bool>;
}

#[derive(Clone)]
pub struct NodeReachability {
    connector: Arc<dyn PeerConnector>,
}

impl NodeReachability {
    pub fn new(connector: Arc<dyn PeerConnector>) -> Self {
        Self { connector }
    }

    pub fn probe_reachability(&self, lease: &ClientLease) -> Result<bool> {
        self.connector.try_connect(lease, Duration::from_secs(2))
    }

    pub fn validate_startup(&self, nodes: &NodeRegistry, local: &ClientLease) -> Result<()> {
        let Some(segment) = &local.endpoints.segment_name else {
            return Ok(());
        };
        nodes.validate_segment_owner(local, segment, |remote| {
            match self.probe_reachability(remote) {
                Ok(false) => {
                    tracing::debug!(local_runtime = %local.runtime, remote_runtime = %remote.runtime,
                        "startup guard ignored unreachable live lease during takeover validation");
                    Ok(false)
                }
                Ok(true) => Ok(true),
                Err(error) => Err(StoreError::Conflict(format!(
                    "startup guard cannot validate existing runtime {}: {error}", remote.runtime
                ))),
            }
        })
    }

    /// Only a confirmed connection failure should quarantine a peer.
    pub fn require_peer(
        &self,
        lease: &ClientLease,
        on_unreachable: impl FnOnce() -> String,
    ) -> Result<()> {
        if self.probe_reachability(lease)? {
            Ok(())
        } else {
            Err(StoreError::Transport(on_unreachable()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mooncake_store_core::{
        ClientEndpointSet, ClientEpoch, ClientLifecycleState, ClientRuntimeId,
        CompatibilityDescriptor,
    };

    struct Connector(Result<bool>);
    impl PeerConnector for Connector {
        fn try_connect(&self, _: &ClientLease, timeout: Duration) -> Result<bool> {
            assert_eq!(timeout, Duration::from_secs(2));
            self.0.clone()
        }
    }

    #[test]
    fn only_a_confirmed_failure_marks_the_peer_unreachable() {
        let lease = ClientLease {
            runtime: ClientRuntimeId::new("peer", ClientEpoch(1)),
            compatibility: CompatibilityDescriptor::default(),
            state: ClientLifecycleState::Active,
            endpoints: ClientEndpointSet::default(),
            expires_at_ms: u64::MAX,
        };
        let probe = |result| NodeReachability::new(Arc::new(Connector(result)));
        probe(Ok(true))
            .require_peer(&lease, || panic!("reachable"))
            .unwrap();
        let result = probe(Err(StoreError::NotFound("endpoint".into())))
            .require_peer(&lease, || panic!("unknown"));
        assert!(matches!(result, Err(StoreError::NotFound(_))));
        assert!(matches!(
            probe(Ok(false)).require_peer(&lease, || "unreachable".into()),
            Err(StoreError::Transport(message)) if message == "unreachable"
        ));
    }
}
