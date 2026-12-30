//! Batch remote cold reads by owner, preserving the original indices on retries.
use std::collections::BTreeMap;

use super::RemoteAccess;
use crate::client::ResolvedObject;
use crate::control_plane::pb;
use mooncake_store_core::{
    ClientLease, ClientRuntimeId, NamespaceScope, Result, SegmentTargetChunk, StoreError,
};

#[derive(Default)]
pub(in crate::client) struct ColdReadBatch(BTreeMap<ClientRuntimeId, OwnerReads>);

struct OwnerReads {
    lease: ClientLease,
    indices: Vec<usize>,
    targets: Vec<pb::ColdReadTarget>,
}

impl ColdReadBatch {
    pub(in crate::client) fn push(
        &mut self,
        lease: ClientLease,
        index: usize,
        entry: &ResolvedObject,
    ) {
        let group = self
            .0
            .entry(lease.runtime.clone())
            .or_insert_with(|| OwnerReads {
                lease,
                indices: Vec::new(),
                targets: Vec::new(),
            });
        let scope = entry
            .route
            .namespace
            .clone()
            .unwrap_or_else(|| NamespaceScope::with_defaults(Some(&entry.tenant), None, None));
        group.indices.push(index);
        group.targets.push(pb::ColdReadTarget {
            tenant: scope.tenant,
            key: entry
                .route
                .logical_key
                .clone()
                .unwrap_or_else(|| entry.key.clone()),
            domain: scope.domain,
            object_set: scope.object_set,
        });
    }
}

pub(in crate::client) struct ColdReadResults {
    pub(in crate::client) indices: Vec<usize>,
    pub(in crate::client) owner_lease: ClientLease,
    pub(in crate::client) replies: Vec<ColdReadReply>,
}

#[derive(Debug)]
pub(in crate::client) struct ColdReadReply {
    pub(in crate::client) segment_name: String,
    pub(in crate::client) segment_offset: u64,
    pub(in crate::client) length: u64,
    pub(in crate::client) checksum: Option<u64>,
    pub(in crate::client) target_chunks: Vec<SegmentTargetChunk>,
    pub(in crate::client) transport_endpoint: Option<String>,
    pub(in crate::client) transport_segment_descriptor: Option<String>,
    pub(in crate::client) error: Option<String>,
    pub(in crate::client) backpressure: bool,
}

impl RemoteAccess {
    pub(in crate::client) fn ack_cold_read_complete(
        &self,
        lease: &ClientLease,
        segment_names: Vec<String>,
        segment_offsets: Vec<u64>,
    ) {
        self.rpc
            .ack_cold_read_complete(lease, segment_names, segment_offsets);
    }

    pub(in crate::client) fn finish_hot_read(
        &self,
        lease: &ClientLease,
        names: Vec<String>,
        offsets: Vec<u64>,
    ) {
        self.ack_cold_read_complete(lease, names, offsets);
        self.rpc.release_cached_channel(lease);
    }

    pub(in crate::client) fn batch_read_from_cold(
        &self,
        namespace: &str,
        groups: ColdReadBatch,
    ) -> Vec<Result<ColdReadResults>> {
        std::thread::scope(|scope| {
            let handles = groups
                .0
                .into_values()
                .map(|group| scope.spawn(move || self.read_owner(namespace, group)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(StoreError::Transport(
                            "remote cold read worker panicked".into(),
                        ))
                    })
                })
                .collect()
        })
    }

    fn read_owner(&self, namespace: &str, group: OwnerReads) -> Result<ColdReadResults> {
        let request = pb::BatchReadFromColdRequest {
            namespace: namespace.to_owned(),
            authority: group.lease.runtime.stable_id.0.clone(),
            targets: group.targets,
        };
        let reply = self.rpc.batch_read_from_cold(&group.lease, request)?;
        let replies = reply
            .results
            .into_iter()
            .map(|reply| ColdReadReply {
                segment_name: reply.segment_name,
                segment_offset: reply.segment_offset,
                length: reply.length,
                checksum: reply.checksum,
                target_chunks: reply
                    .target_chunks
                    .into_iter()
                    .map(|chunk| SegmentTargetChunk {
                        logical_offset: chunk.logical_offset,
                        target_offset: chunk.target_offset,
                        length_bytes: chunk.length_bytes,
                    })
                    .collect(),
                transport_endpoint: reply.transport_endpoint,
                transport_segment_descriptor: reply.transport_segment_descriptor,
                error: reply.error.map(|error| error.message),
                backpressure: reply.backpressure,
            })
            .collect();
        Ok(ColdReadResults {
            indices: group.indices,
            owner_lease: group.lease,
            replies,
        })
    }
}
