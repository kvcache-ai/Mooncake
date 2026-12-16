use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use mooncake_store_core::{AllocationRouteIdentity, ObjectKey, ReplicaTier, Result, StoreError};
use parking_lot::Mutex;

use super::{ObjectRef, PinnedLocalAllocation, StoreClient};

/// A lease on one immutable DRAM allocation owned by this process.
///
/// Expiry is checked at admission and renewal. A local caller can drive idle
/// expiry with `expire_if_due`. Ending or dropping the session drops its own
/// pin reference. Admitted reads retain theirs until their borrows are dropped.
pub struct LocalReadSession<'client> {
    client: &'client StoreClient,
    key: ObjectKey,
    identity: AllocationRouteIdentity,
    state: Mutex<SessionState>,
}

/// A synchronous CPU read already admitted by a local session. Its pin remains
/// valid independently of the originating session until this borrow is dropped.
pub struct LocalReadBorrow<'client> {
    pin: Arc<PinnedLocalAllocation>,
    _client: &'client StoreClient,
}

struct Lease {
    deadline: Instant,
    pin: Arc<PinnedLocalAllocation>,
}

enum SessionState {
    Open(Lease),
    Expired(Weak<PinnedLocalAllocation>),
    Closed,
}

impl SessionState {
    fn expire_if_due(&mut self, now: Instant) -> bool {
        let Self::Open(lease) = self else {
            return false;
        };
        if lease.deadline > now {
            return false;
        }
        // Return the lease's own reference while the session is still locked.
        // A renewal can then recover the pin only if a read still holds it.
        *self = Self::Expired(Arc::downgrade(&lease.pin));
        true
    }

    fn renew_pinned(&mut self, ttl: Duration) -> Result<bool> {
        self.expire_if_due(Instant::now());
        match self {
            Self::Open(lease) => {
                lease.deadline = lease_deadline(ttl)?;
                Ok(true)
            }
            Self::Expired(pin) => {
                let Some(pin) = pin.upgrade() else {
                    return Ok(false);
                };
                *self = Self::Open(Lease {
                    deadline: lease_deadline(ttl)?,
                    pin,
                });
                Ok(true)
            }
            Self::Closed => Err(closed_session()),
        }
    }
}

impl StoreClient {
    /// Open a host read session on an exact, currently routed local allocation.
    /// Remote, non-DRAM and legacy replicas without a generation are excluded.
    pub fn start_local_read_session(
        &self,
        object: &ObjectRef<'_>,
        ttl: Duration,
    ) -> Result<LocalReadSession<'_>> {
        let (_, key) = self.scoped_object_key_for_ref(object)?;
        let route = self
            .route_ops()
            .load_active_route(&key)?
            .ok_or_else(|| StoreError::NotFound(format!("no active route for {}", key.0)))?;
        let replica = route
            .replicas
            .iter()
            .find(|replica| {
                replica.owner == self.lease.runtime
                    && replica.tier == ReplicaTier::Dram
                    && replica.allocation_id.is_some_and(|id| id != 0)
            })
            .ok_or_else(|| {
                StoreError::Unsupported("read session requires a local DRAM allocation".into())
            })?;
        let pin = PinnedLocalAllocation::pin(&self.allocator, &self.state, replica)?;
        let deadline = lease_deadline(ttl)?;
        let identity = AllocationRouteIdentity {
            owner: replica.owner.clone(),
            segment_name: pin.identity.segment_name.clone(),
            offset_bytes: pin.identity.offset_bytes,
            length_bytes: pin.identity.length_bytes,
            allocation_id: pin.identity.allocation_id,
        };
        Ok(LocalReadSession {
            client: self,
            key,
            identity,
            state: Mutex::new(SessionState::Open(Lease {
                deadline,
                pin: Arc::new(pin),
            })),
        })
    }
}

impl<'client> LocalReadSession<'client> {
    /// Acquire a pin reference before reading one or more ranges.
    pub fn borrow(&self) -> Result<LocalReadBorrow<'client>> {
        let mut state = self.state.lock();
        state.expire_if_due(Instant::now());
        match &*state {
            SessionState::Open(lease) => Ok(LocalReadBorrow {
                pin: Arc::clone(&lease.pin),
                _client: self.client,
            }),
            SessionState::Expired(_) => {
                Err(StoreError::InvalidState("read session expired".into()))
            }
            SessionState::Closed => Err(closed_session()),
        }
    }

    /// Extend the original pin or reopen the lease on the exact same generation.
    ///
    /// After expiry an admitted read can still hold the pin. Otherwise the
    /// current route must still publish the original allocation for re-pinning.
    pub fn renew(&self, ttl: Duration) -> Result<()> {
        if self.state.lock().renew_pinned(ttl)? {
            return Ok(());
        }
        let route = self.client.route_ops().load_active_route(&self.key);
        let mut state = self.state.lock();
        // Renewal and end can both run while the metadata lookup is in flight.
        if state.renew_pinned(ttl)? {
            return Ok(());
        }
        let route = route?;
        let replica = route
            .as_ref()
            .and_then(|route| {
                route.replicas.iter().find(|replica| {
                    replica.tier == ReplicaTier::Dram && self.identity.matches_replica(replica)
                })
            })
            .ok_or_else(|| {
                StoreError::Conflict("original read allocation is unavailable".into())
            })?;
        let pin = PinnedLocalAllocation::pin(&self.client.allocator, &self.client.state, replica)?;
        let deadline = lease_deadline(ttl)?;
        *state = SessionState::Open(Lease {
            deadline,
            pin: Arc::new(pin),
        });
        Ok(())
    }

    /// Drop the session's pin if its deadline has passed at the supplied time.
    /// This does not cancel any read that already holds a borrow.
    pub fn expire_if_due(&self, now: Instant) -> bool {
        self.state.lock().expire_if_due(now)
    }

    /// Reject future reads and renewals. This operation is idempotent.
    pub fn end(&self) {
        let previous = std::mem::replace(&mut *self.state.lock(), SessionState::Closed);
        drop(previous);
    }
}

impl LocalReadBorrow<'_> {
    /// Copy exactly `dst.len()` bytes from the source into a CPU buffer.
    pub fn copy_range_into(&self, src_offset: usize, dst: &mut [u8]) -> Result<usize> {
        let range = src_offset
            .checked_add(dst.len())
            .and_then(|end| self.pin.as_slice().get(src_offset..end))
            .ok_or_else(|| StoreError::InvalidState("range exceeds read allocation".into()))?;
        dst.copy_from_slice(range);
        Ok(range.len())
    }
}

fn lease_deadline(ttl: Duration) -> Result<Instant> {
    if ttl.is_zero() {
        return Err(StoreError::InvalidState("read session TTL is zero".into()));
    }
    Instant::now()
        .checked_add(ttl)
        .ok_or_else(|| StoreError::InvalidState("read session deadline overflow".into()))
}

fn closed_session() -> StoreError {
    StoreError::InvalidState("read session is closed".into())
}

#[cfg(test)]
mod tests;
