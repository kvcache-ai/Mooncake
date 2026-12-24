use crate::{CasResult, RouteCasRequest};
use mooncake_store_core::{ObjectKey, Result, RouteVersion, StoreError};

impl dyn crate::RouteCas {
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
        let replies = submit(&retries).and_then(|replies| {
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
