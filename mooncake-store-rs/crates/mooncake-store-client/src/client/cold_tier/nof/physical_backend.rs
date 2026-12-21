//! Cold Tier adapter for provider-addressed NoF physical objects.

use mooncake_store_core::{ColdBackingRoute, ColdBackingState, Result, StoreError};

use crate::client::cold_tier::layout::{derive_physical_key, OpaquePhysicalKey, PhysicalKeyInput};
use crate::client::{
    ColdObjectRead, ColdObjectWrite, PersistentStorageBackend, PersistentStorageBackendHealth,
};

use super::backend::NofBackend;
use super::backing::validate_payload;
use super::ensure_batch_len;
use super::object::repeated_error;
use super::physical::{NofPhysicalDeleteRequest, NofPhysicalReadRequest, NofPhysicalWriteRequest};

const PHYSICAL_KEY_DOMAIN: &[u8] = b"mooncake:nof:physical";
const ROOT_KEY_DOMAIN: &[u8] = b"root";

struct PreparedWrite<'a> {
    index: usize,
    key: OpaquePhysicalKey,
    cold_backing: &'a ColdBackingRoute,
    payload: &'a [u8],
}

pub(in crate::client) struct NofPhysicalStorageBackend {
    target: NofBackend,
}

impl NofPhysicalStorageBackend {
    pub(in crate::client) fn new(target: NofBackend) -> Self {
        Self { target }
    }

    fn root_key(&self, cold_backing: &ColdBackingRoute) -> Result<OpaquePhysicalKey> {
        let fields: [&[u8]; 2] = [ROOT_KEY_DOMAIN, cold_backing.object_locator.as_bytes()];
        let key = derive_physical_key(PhysicalKeyInput {
            domain: PHYSICAL_KEY_DOMAIN,
            fields: &fields,
            chunk_index: None,
        })?;
        Ok(key)
    }

    fn request(&self, cold_backing: &ColdBackingRoute) -> Result<NofPhysicalReadRequest> {
        Ok(NofPhysicalReadRequest {
            key: self.root_key(cold_backing)?,
        })
    }

    fn put_objects(&self, writes: &[ColdObjectWrite<'_>]) -> Vec<Result<ColdBackingRoute>> {
        let mut results = (0..writes.len()).map(|_| None).collect::<Vec<_>>();
        let mut prepared = Vec::with_capacity(writes.len());
        for (index, write) in writes.iter().enumerate() {
            let key = validate_payload(write.cold_backing, write.payload)
                .and_then(|_| self.root_key(write.cold_backing));
            match key {
                Ok(key) => prepared.push(PreparedWrite {
                    index,
                    key,
                    cold_backing: write.cold_backing,
                    payload: write.payload,
                }),
                Err(error) => results[index] = Some(Err(error)),
            }
        }

        let mut accepted = Vec::with_capacity(prepared.len());
        {
            let writer = self
                .target
                .backing
                .physical_write()
                .expect("physical write capability was checked during construction");
            for write in prepared {
                match writer.validate_request(&NofPhysicalWriteRequest {
                    key: write.key.clone(),
                    value: write.payload,
                }) {
                    Ok(()) => accepted.push(write),
                    Err(error) => results[write.index] = Some(Err(error)),
                }
            }
        }
        // A physical provider write is insert-only, so replacing an existing value under the
        // stable logical key needs a delete first. Validation failures are removed above so
        // that delete does not run for a value the provider will reject. The C++ low-level
        // adapter documents the same non-atomic replacement; if the put fails after the
        // delete, the previous value is not restored.
        let ready_to_put = if accepted.is_empty() {
            Vec::new()
        } else if let Some(delete) = self.target.backing.physical_delete() {
            let deletes = accepted
                .iter()
                .map(|write| NofPhysicalDeleteRequest {
                    key: write.key.clone(),
                })
                .collect::<Vec<_>>();
            let delete_results = delete.delete_batch(&deletes);
            if let Err(error) =
                ensure_batch_len("physical delete", deletes.len(), delete_results.len())
            {
                for write in accepted {
                    results[write.index] = Some(Err(error.clone()));
                }
                Vec::new()
            } else {
                let mut ready = Vec::with_capacity(accepted.len());
                for (write, status) in accepted.into_iter().zip(delete_results) {
                    match status {
                        // A key that is not there yet is the normal first write.
                        Ok(()) | Err(StoreError::NotFound(_)) => ready.push(write),
                        Err(error) => results[write.index] = Some(Err(error)),
                    }
                }
                ready
            }
        } else {
            accepted
        };

        if !ready_to_put.is_empty() {
            let requests = ready_to_put
                .iter()
                .map(|write| NofPhysicalWriteRequest {
                    key: write.key.clone(),
                    value: write.payload,
                })
                .collect::<Vec<_>>();
            let put_results = self
                .target
                .backing
                .physical_write()
                .expect("physical write capability was checked during construction")
                .put_batch(&requests);
            let put_results =
                ensure_batch_len("physical put", ready_to_put.len(), put_results.len())
                    .map(|_| put_results)
                    .unwrap_or_else(|error| repeated_error(ready_to_put.len(), error));
            for (write, status) in ready_to_put.iter().zip(put_results) {
                match status {
                    Ok(()) => {
                        results[write.index] = Some(Ok(ColdBackingRoute {
                            state: ColdBackingState::Materialized,
                            ..write.cold_backing.clone()
                        }));
                    }
                    Err(error) => results[write.index] = Some(Err(error)),
                }
            }
        }

        results
            .into_iter()
            .map(|result| {
                result.unwrap_or_else(|| {
                    Err(StoreError::Transport(
                        "NoF physical write omitted a positional result".to_string(),
                    ))
                })
            })
            .collect()
    }
}

impl PersistentStorageBackend for NofPhysicalStorageBackend {
    fn health(&self) -> Result<PersistentStorageBackendHealth> {
        self.target.health_snapshot()
    }

    fn put_object(
        &self,
        cold_backing: &ColdBackingRoute,
        payload: &[u8],
    ) -> Result<ColdBackingRoute> {
        one_batch_result(
            "single put",
            self.put_objects(&[ColdObjectWrite {
                route: None,
                cold_backing,
                payload,
            }]),
        )
    }

    fn put_objects_batch_profiled(
        &self,
        writes: &[ColdObjectWrite<'_>],
        _record_stage: &mut dyn FnMut(&'static str, std::time::Duration),
    ) -> Vec<Result<ColdBackingRoute>> {
        self.put_objects(writes)
    }

    fn get_object(&self, cold_backing: &ColdBackingRoute) -> Result<Option<Vec<u8>>> {
        let request = self.request(cold_backing)?;
        let value = one_batch_result(
            "physical get",
            self.target
                .backing
                .physical_read()
                .expect("physical read capability was checked during construction")
                .get_batch(&[request]),
        )?;
        if cold_backing.length != 0 {
            if let Some(value) = value.as_deref() {
                validate_payload(cold_backing, value)?;
            }
        }
        Ok(value)
    }

    fn get_objects_into_batch(
        &self,
        reads: &mut [ColdObjectRead<'_, '_>],
    ) -> Vec<Result<Option<usize>>> {
        let requests = match reads
            .iter()
            .map(|read| self.request(read.cold_backing))
            .collect::<Result<Vec<_>>>()
        {
            Ok(requests) => requests,
            Err(error) => return super::object::repeated_error(reads.len(), error),
        };
        let values = self
            .target
            .backing
            .physical_read()
            .expect("physical read capability was checked during construction")
            .get_batch(&requests);
        if let Err(error) = ensure_batch_len("physical get", reads.len(), values.len()) {
            return super::object::repeated_error(reads.len(), error);
        }
        reads
            .iter_mut()
            .zip(values)
            .map(|(read, value)| {
                let Some(value) = value? else {
                    return Ok(None);
                };
                validate_payload(read.cold_backing, &value)?;
                if value.len() > read.dst.len() {
                    return Err(StoreError::InvalidState(format!(
                        "NoF value length {} exceeds destination length {}",
                        value.len(),
                        read.dst.len()
                    )));
                }
                read.dst[..value.len()].copy_from_slice(&value);
                Ok(Some(value.len()))
            })
            .collect()
    }

    fn delete_object(&self, cold_backing: &ColdBackingRoute) -> Result<bool> {
        let request = self.request(cold_backing)?;
        match one_batch_result(
            "physical delete",
            self.target
                .backing
                .physical_delete()
                .expect("physical delete capability was checked during construction")
                .delete_batch(&[NofPhysicalDeleteRequest { key: request.key }]),
        ) {
            Ok(()) => Ok(true),
            Err(StoreError::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn put_pending_source(&self, _cold_backing: &ColdBackingRoute, _payload: &[u8]) -> Result<()> {
        Ok(())
    }

    fn get_pending_source(&self, _cold_backing: &ColdBackingRoute) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    fn delete_pending_source(&self, _cold_backing: &ColdBackingRoute) -> Result<bool> {
        Ok(false)
    }

    fn disable_pending_source(&self) -> bool {
        true
    }
}

fn one_batch_result<T>(operation: &str, results: Vec<Result<T>>) -> Result<T> {
    ensure_batch_len(operation, 1, results.len())?;
    results.into_iter().next().expect("length checked above")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        NofBacking, NofHealth, NofPhysicalDelete, NofPhysicalRead, NofPhysicalWrite,
        NofStorageHealth,
    };
    use mooncake_store_core::{ClientEpoch, ClientRuntimeId, ClientStableId};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    #[derive(Default)]
    struct MemoryExecutor {
        values: Mutex<HashMap<OpaquePhysicalKey, Vec<u8>>>,
        max_value_size: Option<usize>,
        delete_calls: AtomicUsize,
        put_batches: AtomicUsize,
        put_keys: Mutex<Vec<OpaquePhysicalKey>>,
        delete_errors: Mutex<HashMap<OpaquePhysicalKey, StoreError>>,
        truncate_delete_results: Option<usize>,
        truncate_put_results: Option<usize>,
    }
    impl MemoryExecutor {
        fn reject_oversized(&self, value: &[u8]) -> Result<()> {
            let Some(limit) = self.max_value_size else {
                return Ok(());
            };
            if value.len() > limit {
                return Err(StoreError::InvalidState(format!(
                    "value is {} bytes, exceeding configured limit {limit}",
                    value.len()
                )));
            }
            Ok(())
        }
    }

    impl NofBacking for MemoryExecutor {
        fn physical_write(&self) -> Option<&dyn NofPhysicalWrite> {
            Some(self)
        }

        fn physical_read(&self) -> Option<&dyn NofPhysicalRead> {
            Some(self)
        }

        fn physical_delete(&self) -> Option<&dyn NofPhysicalDelete> {
            Some(self)
        }

        fn health_capability(&self) -> Option<&dyn NofHealth> {
            Some(self)
        }
    }

    impl NofHealth for MemoryExecutor {
        fn health(&self) -> Result<NofStorageHealth> {
            Ok(NofStorageHealth::default())
        }
    }

    impl NofPhysicalWrite for MemoryExecutor {
        fn validate_request(&self, request: &NofPhysicalWriteRequest<'_>) -> Result<()> {
            self.reject_oversized(request.value)
        }
        fn put_batch(&self, requests: &[NofPhysicalWriteRequest<'_>]) -> Vec<Result<()>> {
            self.put_batches.fetch_add(1, Ordering::Relaxed);
            self.put_keys
                .lock()
                .unwrap()
                .extend(requests.iter().map(|request| request.key.clone()));
            let mut values = self.values.lock().unwrap();
            let mut results = requests
                .iter()
                .map(|request| {
                    self.reject_oversized(request.value)?;
                    values.insert(request.key.clone(), request.value.to_vec());
                    Ok(())
                })
                .collect::<Vec<_>>();
            if let Some(len) = self.truncate_put_results {
                results.truncate(len);
            }
            results
        }
    }

    impl NofPhysicalRead for MemoryExecutor {
        fn get_batch(&self, requests: &[NofPhysicalReadRequest]) -> Vec<Result<Option<Vec<u8>>>> {
            let values = self.values.lock().unwrap();
            requests
                .iter()
                .map(|request| Ok(values.get(&request.key).cloned()))
                .collect()
        }
    }

    impl NofPhysicalDelete for MemoryExecutor {
        fn delete_batch(&self, requests: &[NofPhysicalDeleteRequest]) -> Vec<Result<()>> {
            self.delete_calls
                .fetch_add(requests.len(), Ordering::Relaxed);
            let delete_errors = self.delete_errors.lock().unwrap();
            let mut values = self.values.lock().unwrap();
            let mut results = requests
                .iter()
                .map(|request| {
                    if let Some(error) = delete_errors.get(&request.key) {
                        return Err(error.clone());
                    }
                    values
                        .remove(&request.key)
                        .map(|_| ())
                        .ok_or_else(|| StoreError::NotFound("test key".to_string()))
                })
                .collect::<Vec<_>>();
            if let Some(len) = self.truncate_delete_results {
                results.truncate(len);
            }
            results
        }
    }

    fn route(locator: &str, payload: &[u8]) -> ColdBackingRoute {
        ColdBackingRoute {
            owner: ClientRuntimeId {
                stable_id: ClientStableId::new("owner"),
                epoch: ClientEpoch(1),
            },
            cold_tier_id: "nof-test".to_string(),
            object_locator: locator.to_string(),
            length: payload.len() as u64,
            checksum: Some(crate::client::payload_checksum(payload)),
            state: ColdBackingState::PendingOffload,
            replicas: Vec::new(),
        }
    }

    fn memory_backend(executor: Arc<MemoryExecutor>) -> NofPhysicalStorageBackend {
        NofPhysicalStorageBackend::new(NofBackend::new(executor).unwrap())
    }

    #[test]
    fn executor_receives_the_complete_value_and_owns_its_layout() {
        let executor = Arc::new(MemoryExecutor::default());
        let backend = memory_backend(executor.clone());
        let payload = vec![7; 150];
        let materialized = backend
            .put_object(&route("logical", &payload), &payload)
            .unwrap();

        assert_eq!(materialized.object_locator, "logical");
        assert_eq!(executor.values.lock().unwrap().len(), 1);
        assert_eq!(backend.get_object(&materialized).unwrap(), Some(payload));
        assert!(backend.delete_object(&materialized).unwrap());
        assert!(executor.values.lock().unwrap().is_empty());
    }

    #[test]
    fn oversized_replacement_is_rejected_before_delete() {
        let executor = Arc::new(MemoryExecutor {
            max_value_size: Some(4),
            ..MemoryExecutor::default()
        });
        let backend = memory_backend(executor.clone());
        let original = b"ok".to_vec();
        let materialized = backend
            .put_object(&route("logical", &original), &original)
            .unwrap();
        let deletes_after_insert = executor.delete_calls.load(Ordering::Relaxed);
        let replacement = vec![9; 5];
        let error = backend
            .put_object(&route("logical", &replacement), &replacement)
            .unwrap_err();
        assert!(matches!(error, StoreError::InvalidState(_)), "{error}");
        assert_eq!(
            executor.delete_calls.load(Ordering::Relaxed),
            deletes_after_insert
        );
        assert_eq!(backend.get_object(&materialized).unwrap(), Some(original));
    }
    #[test]
    fn backing_health_reports_no_capacity_when_executor_omits_it() {
        let executor = Arc::new(MemoryExecutor::default());
        let backend = memory_backend(executor);

        let health = backend.health().unwrap();
        assert_eq!(health.capacity_bytes, None);
        assert_eq!(health.available_bytes, None);
    }

    #[test]
    fn pre_delete_error_after_not_found_fails_only_that_item_without_putting_it() {
        let executor = Arc::new(MemoryExecutor::default());
        let backend = memory_backend(executor.clone());
        let existing_payload = b"old".to_vec();
        let existing_route = route("failing-delete", &existing_payload);
        backend
            .put_object(&existing_route, &existing_payload)
            .unwrap();
        executor.put_keys.lock().unwrap().clear();

        let failing_key = backend.root_key(&existing_route).unwrap();
        executor.delete_errors.lock().unwrap().insert(
            failing_key.clone(),
            StoreError::Transport("delete io error".to_string()),
        );

        let new_payload = b"fresh".to_vec();
        let new_route = route("new-key", &new_payload);
        let replacement_payload = b"new".to_vec();
        let replacement_route = route("failing-delete", &replacement_payload);
        let writes = [
            ColdObjectWrite {
                route: None,
                cold_backing: &new_route,
                payload: &new_payload,
            },
            ColdObjectWrite {
                route: None,
                cold_backing: &replacement_route,
                payload: &replacement_payload,
            },
        ];

        let results = backend.put_objects_batch(&writes);
        assert_eq!(results.len(), 2);
        let materialized = results[0]
            .as_ref()
            .expect("first write should succeed after NotFound pre-delete");
        assert_eq!(materialized.state, ColdBackingState::Materialized);
        assert_eq!(backend.get_object(materialized).unwrap(), Some(new_payload));
        assert!(
            matches!(
                &results[1],
                Err(StoreError::Transport(message)) if message.contains("delete io error")
            ),
            "expected pre-delete Transport error, got {:?}",
            results[1]
        );
        let expected_new_key = backend.root_key(&new_route).unwrap();
        assert_eq!(*executor.put_keys.lock().unwrap(), vec![expected_new_key]);
        assert_eq!(
            backend.get_object(&existing_route).unwrap(),
            Some(existing_payload)
        );
    }

    #[test]
    fn pre_delete_error_preserves_prior_validation_error() {
        let executor = Arc::new(MemoryExecutor {
            max_value_size: Some(4),
            ..MemoryExecutor::default()
        });
        let backend = memory_backend(executor.clone());
        let oversized_payload = vec![9; 5];
        let oversized_route = route("oversized", &oversized_payload);
        let failing_payload = b"ok".to_vec();
        let failing_route = route("failing-delete", &failing_payload);
        let failing_key = backend.root_key(&failing_route).unwrap();
        executor.delete_errors.lock().unwrap().insert(
            failing_key,
            StoreError::Transport("delete boom".to_string()),
        );

        let writes = [
            ColdObjectWrite {
                route: None,
                cold_backing: &oversized_route,
                payload: &oversized_payload,
            },
            ColdObjectWrite {
                route: None,
                cold_backing: &failing_route,
                payload: &failing_payload,
            },
        ];

        let results = backend.put_objects_batch(&writes);
        assert_eq!(results.len(), 2);
        assert!(
            matches!(&results[0], Err(StoreError::InvalidState(_))),
            "expected preserved InvalidState validation error, got {:?}",
            results[0]
        );
        assert!(
            matches!(
                &results[1],
                Err(StoreError::Transport(message)) if message.contains("delete boom")
            ),
            "expected Transport pre-delete error, got {:?}",
            results[1]
        );
        assert_eq!(executor.put_batches.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn all_pre_delete_failures_skip_put_batch() {
        let executor = Arc::new(MemoryExecutor::default());
        let backend = memory_backend(executor.clone());
        let payload = b"ok".to_vec();
        let failing_route = route("failing-delete-only", &payload);
        let failing_key = backend.root_key(&failing_route).unwrap();
        executor.delete_errors.lock().unwrap().insert(
            failing_key,
            StoreError::Backpressure("delete queue full".to_string()),
        );

        let writes = [ColdObjectWrite {
            route: None,
            cold_backing: &failing_route,
            payload: &payload,
        }];

        let results = backend.put_objects_batch(&writes);
        assert_eq!(results.len(), 1);
        assert!(
            matches!(
                &results[0],
                Err(StoreError::Backpressure(message)) if message.contains("delete queue full")
            ),
            "expected Backpressure pre-delete error, got {:?}",
            results[0]
        );
        assert_eq!(executor.put_batches.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pre_delete_length_mismatch_preserves_prior_validation_error() {
        let executor = Arc::new(MemoryExecutor {
            max_value_size: Some(4),
            truncate_delete_results: Some(0),
            ..MemoryExecutor::default()
        });
        let backend = memory_backend(executor.clone());
        let oversized_payload = vec![9; 5];
        let oversized_route = route("oversized", &oversized_payload);
        let valid_payload = b"ok".to_vec();
        let valid_route = route("valid", &valid_payload);

        let writes = [
            ColdObjectWrite {
                route: None,
                cold_backing: &oversized_route,
                payload: &oversized_payload,
            },
            ColdObjectWrite {
                route: None,
                cold_backing: &valid_route,
                payload: &valid_payload,
            },
        ];

        let results = backend.put_objects_batch(&writes);
        assert_eq!(results.len(), 2);
        assert!(
            matches!(&results[0], Err(StoreError::InvalidState(_))),
            "expected preserved InvalidState validation error, got {:?}",
            results[0]
        );
        assert!(
            matches!(
                &results[1],
                Err(StoreError::Transport(message)) if message.contains("physical delete")
            ),
            "expected Transport length-mismatch error, got {:?}",
            results[1]
        );
        assert_eq!(executor.put_batches.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn put_batch_length_mismatch_preserves_validation_and_pre_delete_errors() {
        let executor = Arc::new(MemoryExecutor {
            max_value_size: Some(4),
            truncate_put_results: Some(0),
            ..MemoryExecutor::default()
        });
        let backend = memory_backend(executor.clone());
        let oversized_payload = vec![9; 5];
        let oversized_route = route("oversized", &oversized_payload);
        let failing_payload = b"fail".to_vec();
        let failing_route = route("failing-delete", &failing_payload);
        let failing_key = backend.root_key(&failing_route).unwrap();
        executor.delete_errors.lock().unwrap().insert(
            failing_key,
            StoreError::Backpressure("delete busy".to_string()),
        );
        let valid_payload = b"ok".to_vec();
        let valid_route = route("valid", &valid_payload);
        let valid_key = backend.root_key(&valid_route).unwrap();

        let writes = [
            ColdObjectWrite {
                route: None,
                cold_backing: &oversized_route,
                payload: &oversized_payload,
            },
            ColdObjectWrite {
                route: None,
                cold_backing: &failing_route,
                payload: &failing_payload,
            },
            ColdObjectWrite {
                route: None,
                cold_backing: &valid_route,
                payload: &valid_payload,
            },
        ];

        let results = backend.put_objects_batch(&writes);
        assert_eq!(results.len(), 3);
        assert!(
            matches!(&results[0], Err(StoreError::InvalidState(_))),
            "expected preserved InvalidState validation error, got {:?}",
            results[0]
        );
        assert!(
            matches!(
                &results[1],
                Err(StoreError::Backpressure(message)) if message.contains("delete busy")
            ),
            "expected preserved Backpressure pre-delete error, got {:?}",
            results[1]
        );
        assert!(
            matches!(
                &results[2],
                Err(StoreError::Transport(message)) if message.contains("physical put")
            ),
            "expected Transport put length-mismatch error, got {:?}",
            results[2]
        );
        assert_eq!(executor.put_batches.load(Ordering::Relaxed), 1);
        assert_eq!(*executor.put_keys.lock().unwrap(), vec![valid_key]);
    }
}
