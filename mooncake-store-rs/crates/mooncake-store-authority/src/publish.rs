use crate::{CasResult, RouteAuthorityRecord, RouteCasRequest};
use mooncake_store_core::{ObjectKey, Result, RouteVersion, StoreError};

impl dyn crate::RouteCas {
    /// A missing CAS reply is not a conflict. Only a matching, unfenced
    /// publication proves success. Never replay the write to find out.
    pub fn confirm_publications(
        requests: &[RouteCasRequest],
        readback: Result<Vec<Result<RouteAuthorityRecord>>>,
    ) -> Result<Vec<Result<CasResult>>> {
        let records = readback.map_err(StoreError::into_route_cas_unknown)?;
        if requests.len() != records.len() {
            return Err(
                StoreError::InvalidState("incomplete CAS confirmation".into())
                    .into_route_cas_unknown(),
            );
        }
        let results = requests
            .iter()
            .zip(records)
            .map(|(request, record)| {
                let record = record.map_err(StoreError::into_route_cas_unknown)?;
                let unknown = || {
                    StoreError::InvalidState(format!(
                        "cannot confirm publication of {}",
                        request.key.0
                    ))
                    .into_route_cas_unknown()
                };
                let next = request.next.as_ref().ok_or_else(unknown)?;
                if next.state == mooncake_store_core::RouteState::Tombstone
                    || request
                        .expected
                        .is_some_and(|version| version >= next.version)
                    || record
                        .delete_version
                        .is_some_and(|version| version >= next.version)
                    || record.route.as_ref() != Some(next)
                {
                    return Err(unknown());
                }
                Ok(CasResult {
                    applied: true,
                    current: record.route,
                    delete_version: None,
                    version_floor: None,
                })
            })
            .collect();
        Ok(results)
    }

    /// Retry creates only when the authority requires a higher version.
    pub fn retry_publications(
        requests: &mut [RouteCasRequest],
        results: &mut [Result<CasResult>],
        lookup_next: impl Fn(&ObjectKey) -> RouteVersion,
        submit: impl FnOnce(&[RouteCasRequest]) -> Result<Vec<Result<CasResult>>>,
    ) {
        let mut retries = Vec::new();
        let mut indices = Vec::new();
        for (index, (request, result)) in requests.iter_mut().zip(results.iter()).enumerate() {
            let (Ok(cas), Some(route)) = (result, request.next.as_mut()) else {
                continue;
            };
            if let Some(version) =
                Self::retry_create_version(cas, request.expected, route.version, || {
                    lookup_next(&request.key)
                })
            {
                route.version = version;
                retries.push(request.clone());
                indices.push(index);
            }
        }
        if indices.is_empty() {
            return;
        }
        let finish = <dyn crate::RouteMetricsSink>::current().start_batch_publication_retry();
        let replies = submit(&retries);
        if let Some(finish) = finish {
            finish(replies.as_ref().map(|_| ()).map_err(Clone::clone));
        }
        let replies = replies.and_then(|replies| {
            if replies.len() == indices.len() {
                Ok(replies)
            } else {
                Err(StoreError::Transport(format!(
                    "route publication retry returned {} results for {} requests",
                    replies.len(),
                    indices.len()
                )))
            }
        });
        match replies {
            Ok(replies) => {
                for (&index, reply) in indices.iter().zip(replies) {
                    results[index] = reply;
                }
            }
            Err(error) => {
                for &index in &indices {
                    results[index] = Err(error.clone());
                }
            }
        }
    }
}
