use super::codec::*;
use super::*;
use mooncake_store_route::{
    RouteAuthorityPresence, RouteAuthorityRecord, RouteControlRequest, RouteControlResponse,
    RouteControlTransport, RouteOwnerPageQuery,
};

const LOG_TARGET: &str = "mooncake_store_client::control_plane::client";

impl RouteControlTransport for ControlPlaneClient {
    fn send_route_cold_backing_page(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        cold_tier_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<mooncake_store_route::RouteOwnerPage> {
        self.list_routes_by_cold_backing_page(
            lease,
            namespace,
            authority,
            cold_tier_id,
            cursor,
            limit,
        )
    }

    fn send_route_control_batch(
        &self,
        requests: Vec<(ClientLease, RouteControlRequest)>,
    ) -> Vec<Result<RouteControlResponse>> {
        use futures_util::StreamExt;

        if requests.len() <= 1 {
            return requests
                .into_iter()
                .map(|(lease, request)| self.send_route_control(&lease, request))
                .collect();
        }
        if requests.iter().any(|(_, request)| {
            !matches!(
                request,
                RouteControlRequest::BatchGet { .. } | RouteControlRequest::BatchContains { .. }
            )
        }) {
            return requests
                .into_iter()
                .map(|(lease, request)| self.send_route_control(&lease, request))
                .collect();
        }
        let start_operation = OperationTracker::capture_batch();
        self.block_on_control(async {
            let requests = requests.into_iter().map(|(lease, request)| {
                let start_operation = &start_operation;
                async move {
                    let tracker = start_operation(request.operation());
                    let result = match request.empty_response() {
                        Some(response) => Ok(response),
                        None => match request {
                            RouteControlRequest::BatchGet {
                                namespace,
                                authority,
                                keys,
                            } => {
                                self.send_route_batch_get_async(&lease, namespace, authority, keys)
                                    .await
                            }
                            RouteControlRequest::BatchContains {
                                namespace,
                                authority,
                                keys,
                                include_presence,
                            } => {
                                self.send_route_batch_contains_async(
                                    &lease,
                                    namespace,
                                    authority,
                                    keys,
                                    include_presence,
                                )
                                .await
                            }
                            _ => unreachable!("only read requests are batched asynchronously"),
                        },
                    };
                    tracker.finish(&result, 0);
                    result
                }
            });
            futures_util::StreamExt::collect(
                futures_util::stream::iter(requests).buffered(MAX_ROUTE_CONTROL_BATCH_INFLIGHT),
            )
            .await
        })
    }

    fn send_route_control(
        &self,
        lease: &ClientLease,
        request: RouteControlRequest,
    ) -> Result<RouteControlResponse> {
        let operation = request.operation();
        let tracker = OperationTracker::new(operation);
        let result = request
            .empty_response()
            .map(Ok)
            .unwrap_or_else(|| self.send_route_control_request(lease, request));
        tracker.finish(&result, 0);
        result
    }
}

fn decode_route_batch_get_reply(
    reply: pb::BatchGetRoutesReply,
) -> Vec<Result<RouteAuthorityRecord>> {
    reply
        .replies
        .into_iter()
        .map(|entry| {
            decode_error(entry.error)?;
            Ok(RouteAuthorityRecord {
                route: entry.route.map(try_object_route).transpose()?,
                delete_version: entry.delete_version.map(RouteVersion),
            })
        })
        .collect()
}

fn decode_route_batch_contains_reply(
    reply: pb::BatchContainsRoutesReply,
    include_presence: bool,
) -> Result<RouteControlResponse> {
    if include_presence {
        return Ok(RouteControlResponse::BatchGetPresence(
            reply
                .replies
                .into_iter()
                .map(|entry| {
                    decode_error(entry.error)?;
                    let presence = entry.presence.ok_or_else(|| {
                        StoreError::Unsupported(
                            "route authority returned a legacy contains reply without presence"
                                .to_string(),
                        )
                    })?;
                    Ok(RouteAuthorityPresence {
                        live_version: presence.live_version.map(RouteVersion),
                        delete_version: presence.delete_version.map(RouteVersion),
                    })
                })
                .collect(),
        ));
    }
    Ok(RouteControlResponse::BatchContains(
        reply
            .replies
            .into_iter()
            .map(|entry| {
                decode_error(entry.error)?;
                Ok(entry.exists)
            })
            .collect(),
    ))
}

fn decode_route_batch_cas_reply(
    reply: pb::BatchCompareAndSwapRoutesReply,
) -> Vec<Result<CasResult>> {
    reply
        .replies
        .into_iter()
        .map(|entry| {
            decode_error(entry.error)?;
            let result = entry.result.ok_or_else(|| {
                StoreError::InvalidState("route batch cas reply is missing result".into())
                    .into_route_cas_unknown()
            })?;
            try_cas_result(result).map_err(StoreError::into_route_cas_unknown)
        })
        .collect()
}

fn decode_route_batch_replace_reply(
    reply: pb::BatchReplaceRoutesReply,
) -> Result<RouteControlResponse> {
    Ok(RouteControlResponse::BatchReplace(
        reply
            .replies
            .into_iter()
            .map(|entry| decode_error(entry.error))
            .collect(),
    ))
}

fn decode_route_list_by_replica_owner_reply(
    reply: pb::ListRoutesByReplicaOwnerReply,
) -> Result<RouteControlResponse> {
    decode_error(reply.error)?;
    if reply.routes.len() > mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE {
        return Err(StoreError::Transport(format!(
            "control plane owner-route page exceeds the {}-route limit",
            mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE
        )));
    }
    let routes = reply
        .routes
        .into_iter()
        .map(try_object_route)
        .collect::<Result<Vec<_>>>()?;
    Ok(RouteControlResponse::ListByReplicaOwner(
        mooncake_store_route::RouteOwnerPage {
            routes,
            next_cursor: reply.next_cursor,
            snapshot_epoch: reply.snapshot_epoch,
        },
    ))
}

fn decode_allocation_route_references_reply(
    reply: pb::GetAllocationRouteReferencesReply,
    include_route_key: bool,
) -> Result<RouteControlResponse> {
    decode_error(reply.error)?;
    if include_route_key {
        return Ok(RouteControlResponse::AllocationReferenceKeys(
            reply
                .references
                .into_iter()
                .map(try_allocation_reference)
                .collect::<Result<Vec<_>>>()?,
        ));
    }
    Ok(RouteControlResponse::AllocationReferences(
        reply
            .references
            .into_iter()
            .map(try_allocation_reference_state)
            .collect::<Result<Vec<_>>>()?,
    ))
}

impl ControlPlaneClient {
    pub fn new() -> Result<Self> {
        Self::with_request_timeout(control_request_timeout_from_env())
    }

    pub fn with_request_timeout(request_timeout: Duration) -> Result<Self> {
        let worker_threads = control_plane_runtime_threads_from_env();
        let runtime = RuntimeBuilder::new_multi_thread()
            .worker_threads(worker_threads)
            .thread_name("mooncake-control-client")
            .enable_all()
            .build()
            .map_err(|error| {
                StoreError::Transport(format!("control plane runtime init failed: {error}"))
            })?;
        Ok(Self {
            runtime: Some(runtime),
            channels: Mutex::new(BTreeMap::new()),
            streams: Mutex::new(BTreeMap::new()),
            request_timeout: request_timeout.max(Duration::from_millis(1)),
        })
    }

    pub(super) fn with_runtime<T>(&self, f: impl FnOnce(&Runtime) -> T) -> T {
        let runtime = self
            .runtime
            .as_ref()
            .expect("control plane runtime should remain available while client is alive");
        f(runtime)
    }

    fn runtime_handle(&self) -> tokio::runtime::Handle {
        self.runtime
            .as_ref()
            .expect("control plane runtime should remain available while client is alive")
            .handle()
            .clone()
    }

    fn block_on_control<Fut, T>(&self, future: Fut) -> T
    where
        Fut: std::future::Future<Output = T> + Send,
        T: Send,
    {
        let handle = self.runtime_handle();
        if tokio::runtime::Handle::try_current().is_ok() {
            return std::thread::scope(|scope| {
                let thread = std::thread::Builder::new()
                    .name("mooncake-control-client-block-on".to_string())
                    .spawn_scoped(scope, move || handle.block_on(future))
                    .expect("control plane blocking bridge thread should spawn");
                match thread.join() {
                    Ok(output) => output,
                    Err(payload) => std::panic::resume_unwind(payload),
                }
            });
        }
        handle.block_on(future)
    }

    fn send_route_control_request(
        &self,
        lease: &ClientLease,
        request: RouteControlRequest,
    ) -> Result<RouteControlResponse> {
        match request {
            RouteControlRequest::BatchGet {
                namespace,
                authority,
                keys,
            } => self.send_route_batch_get(lease, namespace, authority, keys),
            RouteControlRequest::BatchContains {
                namespace,
                authority,
                keys,
                include_presence,
            } => {
                self.send_route_batch_contains(lease, namespace, authority, keys, include_presence)
            }
            RouteControlRequest::BatchCompareAndSwap {
                namespace,
                authority,
                requests,
            } => self.send_route_batch_cas(lease, namespace, authority, requests),
            RouteControlRequest::BatchReplace {
                namespace,
                authority,
                requests,
            } => self.send_route_batch_replace(lease, namespace, authority, requests),
            RouteControlRequest::ListByReplicaOwner {
                namespace,
                authority,
                owner,
                cursor,
                snapshot_epoch,
                limit,
            } => self.send_route_list_by_replica_owner(
                lease,
                namespace,
                authority,
                RouteOwnerPageQuery {
                    owner,
                    cursor,
                    snapshot_epoch,
                    limit,
                },
            ),
            RouteControlRequest::GetAllocationReferences {
                namespace,
                authority,
                identities,
                include_route_key,
            } => self.send_route_allocation_references(
                lease,
                namespace,
                authority,
                identities,
                include_route_key,
            ),
        }
    }

    fn send_route_batch_contains(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        keys: Vec<ObjectKey>,
        include_presence: bool,
    ) -> Result<RouteControlResponse> {
        self.block_on_control(self.send_route_batch_contains_async(
            lease,
            namespace,
            authority,
            keys,
            include_presence,
        ))
    }

    async fn send_route_batch_contains_async(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        keys: Vec<ObjectKey>,
        include_presence: bool,
    ) -> Result<RouteControlResponse> {
        let request = pb::BatchContainsRoutesRequest {
            namespace,
            authority: authority.0.clone(),
            keys: keys.iter().map(|key| key.0.clone()).collect(),
            include_presence,
        };
        match self
            .stream_request_async(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::RouteContains(
                    request.clone(),
                )),
            })
            .await
        {
            Ok(reply) => {
                decode_error(reply.error)?;
                let pb::control_stream_reply::Body::RouteContains(reply) =
                    reply.body.ok_or_else(|| {
                        StoreError::Transport(
                            "control stream batch_contains_routes reply is missing body"
                                .to_string(),
                        )
                    })?
                else {
                    return Err(StoreError::Transport(
                        "control stream batch_contains_routes reply type mismatch".to_string(),
                    ));
                };
                return decode_route_batch_contains_reply(reply, include_presence);
            }
            Err(error) => {
                warn!(
                    target: LOG_TARGET,
                    authority = %authority,
                    items = keys.len(),
                    error = %error,
                    "control stream batch_contains_routes failed; falling back to unary batch rpc"
                );
            }
        }
        let reply = self
            .rpc_for_lease_async(lease, move |mut client| async move {
                client.batch_contains_routes(Request::new(request)).await
            })
            .await?;
        decode_route_batch_contains_reply(reply, include_presence)
    }

    fn send_route_batch_get(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        keys: Vec<ObjectKey>,
    ) -> Result<RouteControlResponse> {
        self.block_on_control(self.send_route_batch_get_async(lease, namespace, authority, keys))
    }

    async fn send_route_batch_get_async(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        keys: Vec<ObjectKey>,
    ) -> Result<RouteControlResponse> {
        let request = pb::BatchGetRoutesRequest {
            namespace,
            authority: authority.0.clone(),
            keys: keys.iter().map(|key| key.0.clone()).collect(),
        };
        match self
            .stream_request_async(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::RouteGet(request.clone())),
            })
            .await
        {
            Ok(reply) => {
                decode_error(reply.error)?;
                let pb::control_stream_reply::Body::RouteGet(reply) =
                    reply.body.ok_or_else(|| {
                        StoreError::Transport(
                            "control stream batch_get_routes reply is missing body".to_string(),
                        )
                    })?
                else {
                    return Err(StoreError::Transport(
                        "control stream batch_get_routes reply type mismatch".to_string(),
                    ));
                };
                return Ok(RouteControlResponse::BatchGet(
                    decode_route_batch_get_reply(reply),
                ));
            }
            Err(error) => {
                warn!(
                    target: LOG_TARGET,
                    authority = %authority,
                    items = keys.len(),
                    error = %error,
                    "control stream batch_get_routes failed; falling back to unary batch rpc"
                );
            }
        }
        let reply = self
            .rpc_for_lease_async(lease, move |mut client| async move {
                client.batch_get_routes(Request::new(request)).await
            })
            .await?;
        Ok(RouteControlResponse::BatchGet(
            decode_route_batch_get_reply(reply),
        ))
    }

    fn send_route_batch_cas(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        requests: Vec<RouteCasRequest>,
    ) -> Result<RouteControlResponse> {
        let request = pb::BatchCompareAndSwapRoutesRequest {
            namespace,
            authority: authority.0.clone(),
            entries: requests
                .iter()
                .map(|request| pb::RouteCasEntry {
                    key: request.key.0.clone(),
                    expected_version: request.expected.map(|version| version.0),
                    next: request.next.as_ref().map(pb_object_route),
                })
                .collect(),
        };
        let (reply, namespace) =
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::RouteCas(request.clone())),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let reply = match reply.body {
                        Some(pb::control_stream_reply::Body::RouteCas(reply)) => Some(reply),
                        _ => None,
                    };
                    (reply, request.namespace)
                }
                Err(StoreError::RouteCasUnknown(_)) => (None, request.namespace),
                Err(_) => {
                    let channel = self.channel_for(lease)?;
                    let namespace = request.namespace.clone();
                    let result = self.rpc(
                        move |mut client| async move {
                            client
                                .batch_compare_and_swap_routes(Request::new(request))
                                .await
                        },
                        channel,
                    );
                    self.invalidate_on_transport_error(lease, &result);
                    (result.ok(), namespace)
                }
            };
        RouteControlResponse::resolve_batch_cas(
            &requests,
            reply.map(decode_route_batch_cas_reply),
            || self.read_routes_once(lease, namespace, authority, &requests),
        )
    }

    // Bound connection setup and the unary read together, without stream retries.
    fn read_routes_once(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Result<Vec<Result<RouteAuthorityRecord>>> {
        let query = pb::BatchGetRoutesRequest {
            namespace,
            authority: authority.0,
            keys: requests
                .iter()
                .map(|request| request.key.0.clone())
                .collect(),
        };
        let reply = self.block_on_control(async {
            let read = async {
                let channel = self.channel_for_async(lease).await?;
                self.rpc_async(
                    |mut client| async move { client.batch_get_routes(Request::new(query)).await },
                    channel,
                )
                .await
            };
            tokio::time::timeout(self.request_timeout, read)
                .await
                .map_err(|_| {
                    control_timeout_error("route CAS confirmation", self.request_timeout)
                })?
        });
        self.invalidate_on_transport_error(lease, &reply);
        reply.map(decode_route_batch_get_reply)
    }

    fn send_route_list_by_replica_owner(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        query: RouteOwnerPageQuery,
    ) -> Result<RouteControlResponse> {
        let request = pb::ListRoutesByReplicaOwnerRequest {
            namespace,
            authority: authority.0.clone(),
            owner: Some(pb_runtime_id(&query.owner)),
            cursor: query.cursor,
            snapshot_epoch: query.snapshot_epoch,
            limit: query.limit.try_into().unwrap_or(u32::MAX),
        };
        match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
            request_id,
            body: Some(pb::control_stream_request::Body::RouteListByReplicaOwner(
                request.clone(),
            )),
        }) {
            Ok(reply) => {
                decode_error(reply.error)?;
                let pb::control_stream_reply::Body::RouteListByReplicaOwner(reply) =
                    reply.body.ok_or_else(|| {
                        StoreError::Transport(
                            "control stream list_routes_by_replica_owner reply is missing body"
                                .to_string(),
                        )
                    })?
                else {
                    return Err(StoreError::Transport(
                        "control stream list_routes_by_replica_owner reply type mismatch"
                            .to_string(),
                    ));
                };
                return decode_route_list_by_replica_owner_reply(reply);
            }
            Err(error) => {
                warn!(
                    target: LOG_TARGET,
                    authority = %authority,
                    owner = %query.owner,
                    error = %error,
                    "control stream list_routes_by_replica_owner failed; falling back to unary rpc"
                );
            }
        }
        let reply = self.rpc_for_lease(lease, move |mut client| async move {
            client
                .list_routes_by_replica_owner(Request::new(request))
                .await
        })?;
        decode_route_list_by_replica_owner_reply(reply)
    }

    fn send_route_allocation_references(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        identities: Vec<AllocationRouteIdentity>,
        include_route_key: bool,
    ) -> Result<RouteControlResponse> {
        let request = pb::GetAllocationRouteReferencesRequest {
            namespace,
            authority: authority.0.clone(),
            identities: identities
                .iter()
                .map(pb_allocation_route_identity)
                .collect(),
            include_route_key,
        };
        let reply = self.rpc_for_lease(lease, move |mut client| async move {
            client
                .get_allocation_route_references(Request::new(request))
                .await
        })?;
        decode_allocation_route_references_reply(reply, include_route_key)
    }

    fn send_route_batch_replace(
        &self,
        lease: &ClientLease,
        namespace: String,
        authority: ClientStableId,
        requests: Vec<RouteCasRequest>,
    ) -> Result<RouteControlResponse> {
        let request = pb::BatchReplaceRoutesRequest {
            namespace,
            authority: authority.0.clone(),
            entries: requests
                .iter()
                .map(|request| pb::RouteReplaceEntry {
                    key: request.key.0.clone(),
                    next: request.next.as_ref().map(pb_object_route),
                    delete_version: request
                        .next
                        .is_none()
                        .then_some(request.expected)
                        .flatten()
                        .map(|version| version.0),
                })
                .collect(),
        };
        match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
            request_id,
            body: Some(pb::control_stream_request::Body::RouteReplace(
                request.clone(),
            )),
        }) {
            Ok(reply) => {
                decode_error(reply.error)?;
                let pb::control_stream_reply::Body::RouteReplace(reply) =
                    reply.body.ok_or_else(|| {
                        StoreError::Transport(
                            "control stream batch_replace_routes reply is missing body".to_string(),
                        )
                    })?
                else {
                    return Err(StoreError::Transport(
                        "control stream batch_replace_routes reply type mismatch".to_string(),
                    ));
                };
                return decode_route_batch_replace_reply(reply);
            }
            Err(error) => {
                warn!(
                    target: LOG_TARGET,
                    authority = %authority,
                    items = requests.len(),
                    error = %error,
                    "control stream batch_replace_routes failed; falling back to unary batch rpc"
                );
            }
        }
        let reply = self.rpc_for_lease(lease, move |mut client| async move {
            client.batch_replace_routes(Request::new(request)).await
        })?;
        decode_route_batch_replace_reply(reply)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn batch_get_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        keys: &[ObjectKey],
    ) -> Result<Vec<Result<Option<ObjectRoute>>>> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::BatchGet {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                keys: keys.to_vec(),
            },
        )?;
        match response {
            RouteControlResponse::BatchGet(replies) => Ok(replies
                .into_iter()
                .map(|reply| reply.map(|record| record.route))
                .collect()),
            _ => Err(StoreError::Transport(
                "test batch_get_routes returned non-get route response".to_string(),
            )),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn batch_compare_and_swap_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Result<Vec<Result<CasResult>>> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::BatchCompareAndSwap {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                requests: requests.to_vec(),
            },
        )?;
        match response {
            RouteControlResponse::BatchCompareAndSwap(replies) => Ok(replies),
            _ => Err(StoreError::Transport(
                "test batch_compare_and_swap_routes returned non-cas route response".to_string(),
            )),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn batch_replace_routes(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        requests: &[RouteCasRequest],
    ) -> Result<Vec<Result<()>>> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::BatchReplace {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                requests: requests.to_vec(),
            },
        )?;
        match response {
            RouteControlResponse::BatchReplace(replies) => Ok(replies),
            _ => Err(StoreError::Transport(
                "test batch_replace_routes returned non-replace route response".to_string(),
            )),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn list_routes_by_replica_owner(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        owner: &ClientRuntimeId,
    ) -> Result<Vec<ObjectRoute>> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::ListByReplicaOwner {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                owner: owner.clone(),
                cursor: None,
                snapshot_epoch: None,
                limit: mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE,
            },
        )?;
        let RouteControlResponse::ListByReplicaOwner(page) = response else {
            return Err(StoreError::Transport(
                "test list_routes_by_replica_owner returned non-list route response".to_string(),
            ));
        };
        if page.next_cursor.is_some() {
            return Err(StoreError::Unsupported(
                "test complete owner-route listing exceeds the bounded compatibility page"
                    .to_string(),
            ));
        }
        Ok(page.routes)
    }

    pub fn batch_report_route_hits(
        &self,
        lease: &ClientLease,
        keys: &[ObjectKey],
    ) -> Result<usize> {
        let tracker = OperationTracker::new("control_eviction_batch_report_route_hits");
        let result = (|| {
            if keys.is_empty() {
                return Ok(0);
            }
            let request = pb::BatchReportRouteHitsRequest {
                keys: keys.iter().map(|key| key.0.clone()).collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::EvictionReportRouteHits(
                    request.clone(),
                )),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::EvictionReportRouteHits(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_report_route_hits reply is missing body"
                                    .to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_report_route_hits reply type mismatch"
                                .to_string(),
                        ));
                    };
                    decode_error(reply.error)?;
                    return Ok(reply.accepted as usize);
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        items = keys.len(),
                        error = %error,
                        "control stream batch_report_route_hits failed; falling back to unary rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.batch_report_route_hits(Request::new(request)).await
            })?;
            decode_error(reply.error)?;
            Ok(reply.accepted as usize)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn batch_track_replica_routes(
        &self,
        lease: &ClientLease,
        routes: &[ObjectRoute],
    ) -> Result<usize> {
        let tracker = OperationTracker::new("control_eviction_batch_track_replica_routes");
        let result = (|| {
            if routes.is_empty() {
                return Ok(0);
            }
            let request = pb::BatchTrackReplicaRoutesRequest {
                routes: routes.iter().map(pb_object_route).collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(
                    pb::control_stream_request::Body::EvictionTrackReplicaRoutes(request.clone()),
                ),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::EvictionTrackReplicaRoutes(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_track_replica_routes reply is missing body"
                                    .to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_track_replica_routes reply type mismatch"
                                .to_string(),
                        ));
                    };
                    decode_error(reply.error)?;
                    return Ok(reply.accepted as usize);
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        items = routes.len(),
                        error = %error,
                        "control stream batch_track_replica_routes failed; falling back to unary rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .batch_track_replica_routes(Request::new(request))
                    .await
            })?;
            decode_error(reply.error)?;
            Ok(reply.accepted as usize)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn batch_notify_delete_pending(
        &self,
        lease: &ClientLease,
        entries: &[DeletePendingEntry],
    ) -> Result<usize> {
        let tracker = OperationTracker::new("control_eviction_batch_notify_delete_pending");
        let result = (|| {
            if entries.is_empty() {
                return Ok(0);
            }
            let request = pb::BatchNotifyDeletePendingRequest {
                entries: entries.iter().map(pb_delete_pending_entry).collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(
                    pb::control_stream_request::Body::EvictionNotifyDeletePending(request.clone()),
                ),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::EvictionNotifyDeletePending(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_notify_delete_pending reply is missing body"
                                    .to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_notify_delete_pending reply type mismatch"
                                .to_string(),
                        ));
                    };
                    decode_error(reply.error)?;
                    return Ok(reply.accepted as usize);
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        items = entries.len(),
                        error = %error,
                        "control stream batch_notify_delete_pending failed; falling back to unary rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .batch_notify_delete_pending(Request::new(request))
                    .await
            })?;
            decode_error(reply.error)?;
            Ok(reply.accepted as usize)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn submit_migration_task(
        &self,
        lease: &ClientLease,
        request: pb::SubmitMigrationTaskRequest,
    ) -> Result<String> {
        let tracker = OperationTracker::new("control_migration_submit");
        let result = (|| {
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.submit_migration_task(Request::new(request)).await
            })?;
            decode_error(reply.error)?;
            if reply.execution_id.trim().is_empty() {
                return Err(StoreError::Transport(
                    "control plane submit_migration_task reply is missing execution_id".to_string(),
                ));
            }
            Ok(reply.execution_id)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn get_migration_execution_status_detail(
        &self,
        lease: &ClientLease,
        request: pb::GetMigrationExecutionStatusRequest,
    ) -> Result<pb::GetMigrationExecutionStatusReply> {
        let tracker = OperationTracker::new("control_migration_status_detail");
        let result = (|| {
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .get_migration_execution_status(Request::new(request))
                    .await
            })?;
            decode_error(reply.error.clone())?;
            Ok(reply)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn submit_route_migration(
        &self,
        lease: &ClientLease,
        request: pb::SubmitMigrationTaskRequest,
    ) -> Result<pb::RouteMigrationTask> {
        let tracker = OperationTracker::new("control_route_migration_submit");
        let result = (|| {
            let mut reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.submit_route_migration(Request::new(request)).await
            })?;
            decode_error(reply.error.take())?;
            if reply.request.is_none() {
                return Err(StoreError::Transport(
                    "control plane submit_route_migration reply is missing request".to_string(),
                ));
            }
            if reply.task_id.trim().is_empty() {
                return Err(StoreError::Transport(
                    "control plane submit_route_migration reply is missing task_id".to_string(),
                ));
            }
            Ok(reply)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn get_route_migration(
        &self,
        lease: &ClientLease,
        task_id: &str,
    ) -> Result<pb::RouteMigrationTask> {
        let tracker = OperationTracker::new("control_route_migration_get");
        let task_id = task_id.to_string();
        let expected_task_id = task_id.clone();
        let result = (|| {
            let mut reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .get_route_migration(Request::new(pb::GetRouteMigrationRequest {
                        task_id: task_id.clone(),
                    }))
                    .await
            })?;
            decode_error(reply.error.take())?;
            if reply.task_id != expected_task_id {
                return Err(StoreError::Transport(format!(
                    "control plane get_route_migration reply task_id mismatch: expected={} actual={}",
                    expected_task_id,
                    reply.task_id
                )));
            }
            if reply.task_id.trim().is_empty() {
                return Err(StoreError::Transport(
                    "control plane get_route_migration reply is missing task_id".to_string(),
                ));
            }
            Ok(reply)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn cancel_route_migration(
        &self,
        lease: &ClientLease,
        task_id: &str,
    ) -> Result<pb::RouteMigrationTask> {
        if task_id.trim().is_empty() {
            return Err(StoreError::InvalidState(
                "cancel_route_migration task_id must not be empty".into(),
            ));
        }
        let expected_task_id = task_id.to_string();
        let request_task_id = expected_task_id.clone();
        let result = (|| {
            let mut reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .cancel_route_migration(Request::new(pb::GetRouteMigrationRequest {
                        task_id: request_task_id,
                    }))
                    .await
            })?;
            decode_error(reply.error.take())?;
            if reply.task_id != expected_task_id {
                return Err(StoreError::Transport(format!(
                    "control plane cancel_route_migration task_id mismatch: expected={} actual={}",
                    expected_task_id, reply.task_id
                )));
            }
            Ok(reply)
        })();
        result
    }

    pub fn list_route_migrations(
        &self,
        lease: &ClientLease,
    ) -> Result<Vec<pb::RouteMigrationTask>> {
        let tracker = OperationTracker::new("control_route_migration_list");
        let result = (|| {
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .list_route_migrations(Request::new(pb::ListRouteMigrationsRequest::default()))
                    .await
            })?;
            decode_error(reply.error)?;
            Ok(reply.tasks)
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn list_route_migrations_page(
        &self,
        lease: &ClientLease,
        after_id: &str,
        limit: u32,
    ) -> Result<(Vec<pb::RouteMigrationTask>, Option<String>)> {
        if !(1..=256).contains(&limit) {
            return Err(StoreError::InvalidState(
                "route migration page limit must be between 1 and 256".into(),
            ));
        }
        let after_id = after_id.to_string();
        let request_after_id = after_id.clone();
        let tracker = OperationTracker::new("control_route_migration_list_page");
        let result = (|| {
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client
                    .list_route_migrations(Request::new(pb::ListRouteMigrationsRequest {
                        after_id: request_after_id,
                        limit,
                    }))
                    .await
            })?;
            decode_error(reply.error)?;
            if reply.tasks.len() > limit as usize {
                return Err(StoreError::Transport(
                    "route migration page exceeds requested limit".into(),
                ));
            }
            if reply
                .tasks
                .windows(2)
                .any(|pair| pair[0].task_id >= pair[1].task_id)
            {
                return Err(StoreError::Transport(
                    "route migration page is not sorted by task_id".into(),
                ));
            }
            if reply
                .tasks
                .first()
                .is_some_and(|task| task.task_id <= after_id)
            {
                return Err(StoreError::Transport(
                    "route migration page violates exclusive cursor".into(),
                ));
            }
            let cursor = (!reply.next_cursor.is_empty()).then_some(reply.next_cursor);
            if cursor
                .as_ref()
                .is_some_and(|id| reply.tasks.last().is_none_or(|last| &last.task_id != id))
            {
                return Err(StoreError::Transport("invalid task continuation".into()));
            }
            Ok((reply.tasks, cursor))
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn get_migration_execution_status(
        &self,
        lease: &ClientLease,
        request: pb::GetMigrationExecutionStatusRequest,
    ) -> Result<pb::MigrationExecutionState> {
        let tracker = OperationTracker::new("control_migration_status");
        let result = self
            .get_migration_execution_status_detail(lease, request)
            .and_then(|reply| {
                pb::MigrationExecutionState::try_from(reply.state).map_err(|_| {
                    StoreError::Transport(format!(
                        "control plane get_migration_execution_status reply has invalid state: {}",
                        reply.state
                    ))
                })
            });
        tracker.finish(&result, 0);
        result
    }

    pub fn get_route(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        key: &ObjectKey,
    ) -> Result<Option<ObjectRoute>> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::BatchGet {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                keys: vec![key.clone()],
            },
        )?;
        let RouteControlResponse::BatchGet(mut replies) = response else {
            return Err(StoreError::Transport(
                "control plane get_route transport returned non-route reply".to_string(),
            ));
        };
        let record = replies.pop().ok_or_else(|| {
            StoreError::Transport("control plane get_route reply is missing batch item".to_string())
        })??;
        Ok(record.route)
    }

    #[allow(dead_code)]
    pub fn release_cached_channel(&self, lease: &ClientLease) {
        if let Ok(address) = control_address(lease) {
            self.streams.lock().remove(&address);
            self.channels.lock().remove(&address);
        }
    }

    pub fn pin_for_read(
        &self,
        lease: &ClientLease,
        segment_names: Vec<String>,
        segment_offsets: Vec<u64>,
    ) -> Result<u64> {
        let channel = self.channel_for(lease)?;
        let request = pb::PinForReadRequest {
            segment_names,
            segment_offsets,
        };
        let reply = self.rpc(
            move |mut client| async move { client.pin_for_read(Request::new(request)).await },
            channel,
        )?;
        Ok(reply.pinned)
    }

    pub fn reserve_any(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> Result<SegmentReservation> {
        let mut replies = self.batch_reserve_any(lease, owner, &[length_bytes])?;
        replies.pop().ok_or_else(|| {
            StoreError::Transport(
                "control plane reserve_any reply is missing batch item".to_string(),
            )
        })?
    }

    pub fn reserve_any_with_pending_publication(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        length_bytes: u64,
    ) -> Result<SegmentReservation> {
        let mut replies =
            self.batch_reserve_any_with_pending_publication(lease, owner, &[length_bytes])?;
        replies.pop().ok_or_else(|| {
            StoreError::Transport(
                "control plane reserve_any publication reply is missing batch item".to_string(),
            )
        })?
    }

    pub fn batch_reserve_any(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        self.batch_reserve_any_for_create(lease, owner, length_bytes, false, &[])
    }

    pub fn batch_reserve_any_with_pending_publication(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        self.batch_reserve_any_for_create(lease, owner, length_bytes, true, &[])
    }

    pub fn batch_reserve_any_for_create(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        length_bytes: &[u64],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        let tracker = OperationTracker::new("control_allocator_batch_reserve_any");
        let result = (|| {
            if length_bytes.is_empty() {
                return Ok(Vec::new());
            }
            let request = pb::BatchReserveAnyRequest {
                owner: Some(pb_runtime_id(owner)),
                length_bytes: length_bytes.to_vec(),
                pending_publication,
                protected_keys: protected_keys.iter().map(|key| key.0.clone()).collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::AllocatorReserveAny(
                    request.clone(),
                )),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::AllocatorReserveAny(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_reserve_any reply is missing body"
                                    .to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_reserve_any reply type mismatch".to_string(),
                        ));
                    };
                    ensure_batch_len("batch_reserve_any", length_bytes.len(), reply.replies.len())?;
                    return Ok(reply
                        .replies
                        .into_iter()
                        .map(|entry| {
                            decode_error(entry.error)?;
                            let reservation = entry.reservation.ok_or_else(|| {
                                StoreError::Transport(
                                    "control stream batch reserve_any reply is missing reservation"
                                        .to_string(),
                                )
                            })?;
                            try_segment_reservation(reservation)
                        })
                        .collect());
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        owner = %owner,
                        items = length_bytes.len(),
                        error = %error,
                        "control stream batch_reserve_any failed; falling back to unary batch rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.batch_reserve_any(Request::new(request)).await
            })?;
            ensure_batch_len("batch_reserve_any", length_bytes.len(), reply.replies.len())?;
            Ok(reply
                .replies
                .into_iter()
                .map(|entry| {
                    decode_error(entry.error)?;
                    let reservation = entry.reservation.ok_or_else(|| {
                        StoreError::Transport(
                            "control plane batch reserve_any reply is missing reservation"
                                .to_string(),
                        )
                    })?;
                    try_segment_reservation(reservation)
                })
                .collect())
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn reserve_specific(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<SegmentReservation> {
        let mut results = self.batch_reserve_specific(
            lease,
            owner,
            &[ReserveSpecificOp {
                segment_name: segment_name.clone(),
                length_bytes,
            }],
        )?;
        results.pop().ok_or_else(|| {
            StoreError::Transport(
                "control plane reserve_specific reply is missing batch item".to_string(),
            )
        })?
    }

    pub fn reserve_specific_with_pending_publication(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        segment_name: &SegmentName,
        length_bytes: u64,
    ) -> Result<SegmentReservation> {
        let mut results = self.batch_reserve_specific_with_pending_publication(
            lease,
            owner,
            &[ReserveSpecificOp {
                segment_name: segment_name.clone(),
                length_bytes,
            }],
        )?;
        results.pop().ok_or_else(|| {
            StoreError::Transport(
                "control plane reserve_specific publication reply is missing batch item"
                    .to_string(),
            )
        })?
    }

    pub fn batch_reserve_specific(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        self.batch_reserve_specific_for_create(lease, owner, requests, false, &[])
    }

    pub fn batch_reserve_specific_with_pending_publication(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        self.batch_reserve_specific_for_create(lease, owner, requests, true, &[])
    }

    pub fn batch_reserve_specific_for_create(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        requests: &[ReserveSpecificOp],
        pending_publication: bool,
        protected_keys: &[ObjectKey],
    ) -> Result<Vec<Result<SegmentReservation>>> {
        let tracker = OperationTracker::new("control_allocator_batch_reserve_specific");
        let result = (|| {
            if requests.is_empty() {
                return Ok(Vec::new());
            }
            let request = pb::BatchReserveSpecificRequest {
                owner: Some(pb_runtime_id(owner)),
                entries: requests
                    .iter()
                    .map(|request| pb::ReserveSpecificEntry {
                        segment_name: request.segment_name.0.clone(),
                        length_bytes: request.length_bytes,
                    })
                    .collect(),
                pending_publication,
                protected_keys: protected_keys.iter().map(|key| key.0.clone()).collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::AllocatorReserveSpecific(
                    request.clone(),
                )),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::AllocatorReserveSpecific(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_reserve_specific reply is missing body"
                                    .to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_reserve_specific reply type mismatch".to_string(),
                        ));
                    };
                    ensure_batch_len(
                        "batch_reserve_specific",
                        requests.len(),
                        reply.replies.len(),
                    )?;
                    return Ok(reply
                        .replies
                        .into_iter()
                        .map(|entry| {
                            decode_error(entry.error)?;
                            let reservation = entry.reservation.ok_or_else(|| {
                                StoreError::Transport(
                                    "control stream batch reserve_specific reply is missing reservation"
                                        .to_string(),
                                )
                            })?;
                            try_segment_reservation(reservation)
                        })
                        .collect());
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        owner = %owner,
                        items = requests.len(),
                        error = %error,
                        "control stream batch_reserve_specific failed; falling back to unary batch rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.batch_reserve_specific(Request::new(request)).await
            })?;
            ensure_batch_len(
                "batch_reserve_specific",
                requests.len(),
                reply.replies.len(),
            )?;
            Ok(reply
                .replies
                .into_iter()
                .map(|entry| {
                    decode_error(entry.error)?;
                    let reservation = entry.reservation.ok_or_else(|| {
                        StoreError::Transport(
                            "control plane batch reserve_specific reply is missing reservation"
                                .to_string(),
                        )
                    })?;
                    try_segment_reservation(reservation)
                })
                .collect())
        })();
        tracker.finish(&result, 0);
        result
    }

    pub fn batch_release(
        &self,
        lease: &ClientLease,
        owner: &ClientRuntimeId,
        requests: &[ReleaseOp],
    ) -> Result<Vec<Result<()>>> {
        let tracker = OperationTracker::new("control_allocator_batch_release");
        let result = (|| {
            if requests.is_empty() {
                return Ok(Vec::new());
            }
            let request = pb::BatchReleaseRequest {
                owner: Some(pb_runtime_id(owner)),
                entries: requests
                    .iter()
                    .map(|request| pb::ReleaseEntry {
                        segment_name: request.segment_name.0.clone(),
                        offset_bytes: request.offset_bytes,
                        length_bytes: request.length_bytes,
                        allocation_id: request.allocation_id,
                    })
                    .collect(),
            };
            match self.stream_request(lease, |request_id| pb::ControlStreamRequest {
                request_id,
                body: Some(pb::control_stream_request::Body::AllocatorRelease(
                    request.clone(),
                )),
            }) {
                Ok(reply) => {
                    decode_error(reply.error)?;
                    let pb::control_stream_reply::Body::AllocatorRelease(reply) =
                        reply.body.ok_or_else(|| {
                            StoreError::Transport(
                                "control stream batch_release reply is missing body".to_string(),
                            )
                        })?
                    else {
                        return Err(StoreError::Transport(
                            "control stream batch_release reply type mismatch".to_string(),
                        ));
                    };
                    ensure_batch_len("batch_release", requests.len(), reply.replies.len())?;
                    return Ok(reply
                        .replies
                        .into_iter()
                        .map(|entry| decode_error(entry.error))
                        .collect());
                }
                Err(error) => {
                    warn!(
                        target: LOG_TARGET,
                        owner = %owner,
                        items = requests.len(),
                        error = %error,
                        "control stream batch_release failed; falling back to unary batch rpc"
                    );
                }
            }
            let reply = self.rpc_for_lease(lease, move |mut client| async move {
                client.batch_release(Request::new(request)).await
            })?;
            ensure_batch_len("batch_release", requests.len(), reply.replies.len())?;
            Ok(reply
                .replies
                .into_iter()
                .map(|entry| decode_error(entry.error))
                .collect())
        })();
        tracker.finish(&result, 0);
        result
    }

    async fn stream_session_for_async(
        &self,
        lease: &ClientLease,
        address: &str,
    ) -> Result<Arc<ControlStreamSession>> {
        let cached_session = {
            let streams = self.streams.lock();
            streams.get(address).cloned()
        };
        if let Some(session) = cached_session {
            if !session.closed.load(Ordering::Relaxed) {
                return Ok(session);
            }
            self.streams.lock().remove(address);
        }

        let channel = self.channel_for_async(lease).await?;
        let request_timeout = self.request_timeout;
        let session = async move {
            tokio::time::timeout(request_timeout, async move {
                let (sender, receiver) = mpsc::channel(128);
                let outbound = ReceiverStream::new(receiver);
                let mut client =
                    pb::control_plane_service_client::ControlPlaneServiceClient::new(channel);
                let inbound = client
                    .control_stream(Request::new(outbound))
                    .await
                    .map(Response::into_inner)
                    .map_err(status_to_store_error)?;
                let session = Arc::new(ControlStreamSession {
                    sender,
                    pending: Arc::new(Mutex::new(BTreeMap::new())),
                    next_request_id: AtomicU64::new(1),
                    closed: AtomicBool::new(false),
                });
                spawn_stream_reader(session.clone(), inbound);
                Ok::<_, StoreError>(session)
            })
            .await
            .map_err(|_| control_timeout_error("control stream open", request_timeout))?
        }
        .await?;
        self.streams
            .lock()
            .insert(address.to_string(), session.clone());
        Ok(session)
    }

    fn invalidate_stream_session(&self, address: &str) {
        self.streams.lock().remove(address);
    }

    fn invalidate_channel(&self, address: &str) {
        if self.channels.lock().remove(address).is_some() {
            debug!(target: LOG_TARGET, address, "invalidated stale control plane channel");
        }
    }

    fn invalidate_on_transport_error<T>(&self, lease: &ClientLease, result: &Result<T>) {
        if matches!(result, Err(StoreError::Transport(_))) {
            if let Ok(address) = control_address(lease) {
                self.invalidate_channel(&address);
                self.invalidate_stream_session(&address);
            }
        }
    }

    fn stream_request(
        &self,
        lease: &ClientLease,
        build: impl Fn(u64) -> pb::ControlStreamRequest + Send + Sync,
    ) -> Result<pb::ControlStreamReply> {
        self.block_on_control(self.stream_request_async(lease, build))
    }

    async fn stream_request_async(
        &self,
        lease: &ClientLease,
        build: impl Fn(u64) -> pb::ControlStreamRequest + Send + Sync,
    ) -> Result<pb::ControlStreamReply> {
        let address = control_address(lease)?;
        let mut last_error = None;
        for attempt in 0..2 {
            let session = self.stream_session_for_async(lease, &address).await?;
            let request_id = session.next_request_id.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            session.pending.lock().insert(request_id, tx);
            let request = build(request_id);
            let route_cas = matches!(
                request.body,
                Some(pb::control_stream_request::Body::RouteCas(_))
            );
            let sender = session.sender.clone();
            let send_result = sender.send(request).await.map_err(|error| {
                StoreError::Transport(format!("control stream send failed: {error}"))
            });
            if let Err(error) = send_result {
                session.pending.lock().remove(&request_id);
                session.closed.store(true, Ordering::Relaxed);
                self.invalidate_stream_session(&address);
                debug!(
                    target: LOG_TARGET,
                    address,
                    request_id,
                    attempt,
                    error = %error,
                    "control stream send failed; invalidating session"
                );
                last_error = Some(error);
                continue;
            }
            let request_timeout = self.request_timeout;
            let reply = tokio::time::timeout(request_timeout, rx).await;
            let error = match reply {
                Ok(Ok(Ok(reply))) => return Ok(reply),
                Ok(Ok(Err(error))) => error,
                Ok(Err(_)) => {
                    let error =
                        StoreError::Transport("control stream response channel closed".into());
                    if !route_cas {
                        return Err(error);
                    }
                    error
                }
                Err(_) => {
                    session.pending.lock().remove(&request_id);
                    control_timeout_error("control stream request", request_timeout)
                }
            };
            session.closed.store(true, Ordering::Relaxed);
            self.invalidate_stream_session(&address);
            if route_cas {
                return Err(error.into_route_cas_unknown());
            }
            debug!(
                target: LOG_TARGET,
                address,
                request_id,
                attempt,
                error = %error,
                "control stream reply failed; invalidating session"
            );
            last_error = Some(error);
        }
        Err(last_error
            .unwrap_or_else(|| StoreError::Transport("control stream request failed".to_string())))
    }

    pub(super) fn channel_for(&self, lease: &ClientLease) -> Result<Channel> {
        self.block_on_control(self.channel_for_async(lease))
    }

    async fn channel_for_async(&self, lease: &ClientLease) -> Result<Channel> {
        let address = control_address(lease)?;
        if let Some(channel) = self.channels.lock().get(&address).cloned() {
            return Ok(channel);
        }

        let uri = normalize_control_uri(&address);
        let endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|error| {
                StoreError::Transport(format!("invalid control plane uri {uri}: {error}"))
            })?
            .connect_timeout(CONNECT_TIMEOUT)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT);
        let channel = endpoint.connect().await.map_err(|error| {
            StoreError::Transport(format!(
                "control plane connect to {address} failed: {error}"
            ))
        })?;
        trace!(target: LOG_TARGET, address, "opened new control plane channel");
        self.channels.lock().insert(address, channel.clone());
        Ok(channel)
    }

    pub(super) fn rpc_for_lease<F, Fut, T>(&self, lease: &ClientLease, f: F) -> Result<T>
    where
        F: FnOnce(pb::control_plane_service_client::ControlPlaneServiceClient<Channel>) -> Fut
            + Send
            + 'static,
        Fut:
            std::future::Future<Output = std::result::Result<Response<T>, Status>> + Send + 'static,
        T: Send + 'static,
    {
        self.block_on_control(self.rpc_for_lease_async(lease, f))
    }

    async fn rpc_for_lease_async<F, Fut, T>(&self, lease: &ClientLease, f: F) -> Result<T>
    where
        F: FnOnce(pb::control_plane_service_client::ControlPlaneServiceClient<Channel>) -> Fut
            + Send,
        Fut: std::future::Future<Output = std::result::Result<Response<T>, Status>> + Send,
        T: Send,
    {
        let channel = self.channel_for_async(lease).await?;
        let result = self.rpc_async(f, channel).await;
        self.invalidate_on_transport_error(lease, &result);
        result
    }

    pub(super) fn rpc<F, Fut, T>(&self, f: F, channel: Channel) -> Result<T>
    where
        F: FnOnce(pb::control_plane_service_client::ControlPlaneServiceClient<Channel>) -> Fut
            + Send
            + 'static,
        Fut:
            std::future::Future<Output = std::result::Result<Response<T>, Status>> + Send + 'static,
        T: Send + 'static,
    {
        self.block_on_control(self.rpc_async(f, channel))
    }

    async fn rpc_async<F, Fut, T>(&self, f: F, channel: Channel) -> Result<T>
    where
        F: FnOnce(pb::control_plane_service_client::ControlPlaneServiceClient<Channel>) -> Fut
            + Send,
        Fut: std::future::Future<Output = std::result::Result<Response<T>, Status>> + Send,
        T: Send,
    {
        let client = pb::control_plane_service_client::ControlPlaneServiceClient::new(channel);
        let request_timeout = self.request_timeout;
        tokio::time::timeout(request_timeout, f(client))
            .await
            .map_err(|_| control_timeout_error("control unary rpc", request_timeout))?
            .map(Response::into_inner)
            .map_err(status_to_store_error)
    }

    pub fn clear_channels(&self) {
        self.streams.lock().clear();
        self.channels.lock().clear();
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn active_stream_sessions(&self) -> usize {
        self.streams.lock().len()
    }
}

// Overlap authority reads while bounding per-batch control-plane fan-out.
const MAX_ROUTE_CONTROL_BATCH_INFLIGHT: usize = 8;

fn control_plane_runtime_threads_from_env() -> usize {
    const DEFAULT_CONTROL_PLANE_THREADS: usize = 2;

    let Some(raw) = std::env::var(CONTROL_PLANE_THREADS_ENV).ok() else {
        return DEFAULT_CONTROL_PLANE_THREADS;
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return DEFAULT_CONTROL_PLANE_THREADS;
    }
    match trimmed.parse::<usize>() {
        Ok(threads) if threads > 0 => threads,
        _ => {
            warn!(
                target: LOG_TARGET,
                env = CONTROL_PLANE_THREADS_ENV,
                value = trimmed,
                default = DEFAULT_CONTROL_PLANE_THREADS,
                "invalid control-plane runtime thread count; falling back to default"
            );
            DEFAULT_CONTROL_PLANE_THREADS
        }
    }
}

fn control_request_timeout_from_env() -> Duration {
    std::env::var(CONTROL_REQUEST_TIMEOUT_ENV)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|millis| *millis > 0)
        .map(Duration::from_millis)
        .unwrap_or(DEFAULT_CONTROL_REQUEST_TIMEOUT)
}

fn control_timeout_error(context: &'static str, timeout: Duration) -> StoreError {
    StoreError::Transport(format!(
        "{context} timed out after {}ms",
        timeout.as_millis()
    ))
}

impl Drop for ControlPlaneClient {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

fn spawn_stream_reader(
    session: Arc<ControlStreamSession>,
    mut inbound: tonic::Streaming<pb::ControlStreamReply>,
) {
    tokio::spawn(async move {
        loop {
            match inbound.next().await {
                Some(Ok(reply)) => {
                    if let Some(tx) = session.pending.lock().remove(&reply.request_id) {
                        let _ = tx.send(Ok(reply));
                    }
                }
                Some(Err(status)) => {
                    fail_stream_session(
                        &session,
                        format!("control stream receive failed: {status}"),
                    );
                    break;
                }
                None => {
                    fail_stream_session(
                        &session,
                        "control stream closed by remote peer".to_string(),
                    );
                    break;
                }
            }
        }
    });
}

pub(super) fn fail_stream_session(session: &ControlStreamSession, message: String) {
    session.closed.store(true, Ordering::Relaxed);
    let pending = std::mem::take(&mut *session.pending.lock());
    for (_, tx) in pending {
        let _ = tx.send(Err(StoreError::Transport(message.clone())));
    }
}

impl ControlPlaneClient {
    #[cfg(test)]
    pub(super) fn list_routes_by_replica_owner_page(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        query: RouteOwnerPageQuery,
    ) -> Result<mooncake_store_route::RouteOwnerPage> {
        let response = self.send_route_control(
            lease,
            RouteControlRequest::ListByReplicaOwner {
                namespace: namespace.to_string(),
                authority: authority.clone(),
                owner: query.owner,
                cursor: query.cursor,
                snapshot_epoch: query.snapshot_epoch,
                limit: query.limit,
            },
        )?;
        match response {
            RouteControlResponse::ListByReplicaOwner(page) => Ok(page),
            _ => Err(StoreError::Transport(
                "test list_routes_by_replica_owner_page returned non-page route response"
                    .to_string(),
            )),
        }
    }
}

#[cfg(test)]
mod owner_page_decode_tests {
    use super::*;

    #[test]
    fn owner_route_reply_rejects_oversized_pages_before_decoding() {
        let routes = (0..=mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE)
            .map(|_| pb::ObjectRoute::default())
            .collect();
        let error = decode_route_list_by_replica_owner_reply(pb::ListRoutesByReplicaOwnerReply {
            routes,
            error: None,
            next_cursor: None,
            snapshot_epoch: None,
        })
        .expect_err("an oversized transport page must fail closed");
        assert!(matches!(error, StoreError::Transport(_)));
    }
}

#[cfg(test)]
mod contains_decode_tests {
    use super::*;

    #[test]
    fn presence_decode_distinguishes_empty_snapshot_from_legacy_reply() {
        let empty = decode_route_batch_contains_reply(
            pb::BatchContainsRoutesReply {
                replies: vec![pb::ContainsRouteReply {
                    exists: false,
                    error: None,
                    presence: Some(pb::RoutePresenceSummary::default()),
                }],
            },
            true,
        )
        .expect("empty presence should decode");
        let RouteControlResponse::BatchGetPresence(mut records) = empty else {
            panic!("expected presence response");
        };
        assert_eq!(
            records.pop().expect("presence item").unwrap(),
            RouteAuthorityPresence::default()
        );

        let legacy = decode_route_batch_contains_reply(
            pb::BatchContainsRoutesReply {
                replies: vec![pb::ContainsRouteReply {
                    exists: true,
                    error: None,
                    presence: None,
                }],
            },
            true,
        )
        .expect("legacy response should decode as an unsupported item");
        let RouteControlResponse::BatchGetPresence(mut records) = legacy else {
            panic!("expected presence response");
        };
        assert!(matches!(
            records.pop().expect("legacy item"),
            Err(StoreError::Unsupported(_))
        ));
    }
}

impl mooncake_store_lifecycle::PeerConnector for ControlPlaneClient {
    fn try_connect(&self, lease: &ClientLease, timeout: Duration) -> Result<bool> {
        let uri = normalize_control_uri(&control_address(lease)?);
        let endpoint = Endpoint::from_shared(uri.clone())
            .map_err(|error| {
                StoreError::Transport(format!("invalid control plane uri {uri}: {error}"))
            })?
            .connect_timeout(timeout)
            .tcp_nodelay(true)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT);
        Ok(self.block_on_control(async move {
            matches!(
                tokio::time::timeout(timeout, endpoint.connect()).await,
                Ok(Ok(_))
            )
        }))
    }
}

impl ControlPlaneClient {
    pub(crate) fn list_routes_by_cold_backing_page(
        &self,
        lease: &ClientLease,
        namespace: &str,
        authority: &ClientStableId,
        cold_tier_id: &str,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<mooncake_store_route::RouteOwnerPage> {
        if !(1..=mooncake_store_route::DEFAULT_ROUTE_OWNER_PAGE_SIZE).contains(&limit) {
            return Err(StoreError::InvalidState(
                "cold-backing page limit is outside the supported range".into(),
            ));
        }
        let request = pb::ListRoutesByColdBackingRequest {
            namespace: namespace.to_owned(),
            authority: authority.0.clone(),
            cold_tier_id: cold_tier_id.to_owned(),
            cursor: cursor.map(ToOwned::to_owned),
            limit: limit as u32,
        };
        let reply = self.rpc_for_lease(lease, move |mut client| async move {
            client
                .list_routes_by_cold_backing(Request::new(request))
                .await
        })?;
        let RouteControlResponse::ListByReplicaOwner(page) =
            decode_route_list_by_replica_owner_reply(reply)?
        else {
            return Err(StoreError::Transport("invalid cold route page".into()));
        };
        Ok(page)
    }
}
