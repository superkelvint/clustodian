//! Etcd adapter for the provider-neutral versioned descriptor contract.

use super::{
    decode_segment, encode_segment, is_authoritative_metadata_key, revision_from_header,
    CoordinationError, EtcdCoordination, Revision,
};
use crate::coordination::descriptor::{
    validate_descriptor_request, DescriptorError, DescriptorFuture, DescriptorMutation,
    DescriptorOutcome, DescriptorPayload, DescriptorRecord, DescriptorScope, DescriptorStore,
    DescriptorVersion, MAX_DESCRIPTOR_REQUESTS_PER_SCOPE,
};
use crate::model::ResourceId;
use etcd_client::{Compare, CompareOp, Txn, TxnOp};

fn descriptor_key(scope: &DescriptorScope) -> String {
    format!(
        "descriptor-v1/{}/{}/{}",
        encode_segment(scope.cluster_incarnation()),
        encode_segment(scope.resource().as_str()),
        encode_segment(scope.resource_incarnation()),
    )
}

fn request_key(scope: &DescriptorScope, request_id: &str) -> String {
    format!(
        "descriptor-requests-v1/{}/{}/{}/{}",
        encode_segment(scope.cluster_incarnation()),
        encode_segment(scope.resource().as_str()),
        encode_segment(scope.resource_incarnation()),
        encode_segment(request_id),
    )
}

fn request_count_key(scope: &DescriptorScope) -> String {
    format!(
        "descriptor-request-count-v1/{}/{}/{}",
        encode_segment(scope.cluster_incarnation()),
        encode_segment(scope.resource().as_str()),
        encode_segment(scope.resource_incarnation()),
    )
}

fn read_error(_error: CoordinationError) -> DescriptorError {
    DescriptorError::Unavailable
}

fn write_error(_error: CoordinationError) -> DescriptorError {
    DescriptorError::UnknownCompletion
}

fn value_to_string(payload: DescriptorPayload) -> Result<String, DescriptorError> {
    String::from_utf8(payload.encode()?).map_err(|_| DescriptorError::Unavailable)
}

fn outcome_to_string(outcome: DescriptorOutcome) -> Result<String, DescriptorError> {
    String::from_utf8(outcome.encode()?).map_err(|_| DescriptorError::Unavailable)
}

fn record(
    scope: DescriptorScope,
    value: Option<Vec<u8>>,
    revision: Revision,
) -> Result<DescriptorRecord, DescriptorError> {
    let version = u64::try_from(revision.value()).map_err(|_| DescriptorError::Unavailable)?;
    Ok(DescriptorRecord::new(
        scope,
        value,
        DescriptorVersion::etcd(version),
    ))
}

async fn resolve_request(
    backend: &EtcdCoordination,
    scope: &DescriptorScope,
    request_id: &str,
    mutation: &DescriptorMutation,
) -> Result<Option<DescriptorRecord>, DescriptorError> {
    let Some(entry) = backend
        .get_metadata(&request_key(scope, request_id))
        .await
        .map_err(read_error)?
    else {
        return Ok(None);
    };
    let Some(value) = entry.value() else {
        return Ok(None);
    };
    let outcome = DescriptorOutcome::decode(value.as_bytes())?;
    if !outcome.matches(mutation) {
        return Err(DescriptorError::Conflict);
    }
    Ok(Some(record(
        scope.clone(),
        outcome.result_value(),
        entry.revision(),
    )?))
}

async fn persist_request(
    backend: &EtcdCoordination,
    scope: &DescriptorScope,
    request_id: &str,
    mutation: DescriptorMutation,
    expected_revision: Option<Revision>,
    payload: DescriptorPayload,
    result_value: Option<Vec<u8>>,
) -> Result<DescriptorRecord, DescriptorError> {
    validate_descriptor_request(request_id, match &mutation {
        DescriptorMutation::Create(value) | DescriptorMutation::Replace { value, .. } => Some(value),
        DescriptorMutation::Delete { .. } => None,
    })?;
    if let Some(record) = resolve_request(backend, scope, request_id, &mutation).await? {
        return Ok(record);
    }

    let count_entry = backend
        .get_metadata(&request_count_key(scope))
        .await
        .map_err(read_error)?;
    let count = match count_entry.as_ref().and_then(|entry| entry.value.as_deref()) {
        Some(value) => value.parse::<u64>().map_err(|_| DescriptorError::CorruptState)?,
        None => 0,
    };
    if count >= MAX_DESCRIPTOR_REQUESTS_PER_SCOPE {
        return Err(DescriptorError::CapacityExceeded);
    }
    let next_count = count.checked_add(1).ok_or(DescriptorError::CapacityExceeded)?;

    let logical_descriptor_key = descriptor_key(scope);
    let logical_request_key = request_key(scope, request_id);
    let descriptor_key = backend.metadata_key(&logical_descriptor_key);
    let request_key = backend.metadata_key(&logical_request_key);
    let count_key = backend.metadata_key(&request_count_key(scope));
    let mut comparisons = vec![Compare::version(
        request_key.clone(),
        CompareOp::Equal,
        0,
    )];
    match count_entry.as_ref() {
        Some(entry) => comparisons.push(Compare::mod_revision(
            count_key.clone(), CompareOp::Equal, entry.revision.value(),
        )),
        None => comparisons.push(Compare::version(count_key.clone(), CompareOp::Equal, 0)),
    }
    match expected_revision {
        Some(revision) => comparisons.push(Compare::mod_revision(
            descriptor_key.clone(),
            CompareOp::Equal,
            revision.value(),
        )),
        None => comparisons.push(Compare::version(
            descriptor_key.clone(),
            CompareOp::Equal,
            0,
        )),
    }

    let descriptor_value = value_to_string(payload)?;
    let request_value = outcome_to_string(DescriptorOutcome::new(
        mutation.clone(),
        result_value,
        None,
    ))?;
    let mut operations = vec![
        TxnOp::put(descriptor_key, descriptor_value, None),
        TxnOp::put(request_key, request_value, None),
        TxnOp::put(count_key, next_count.to_string(), None),
    ];
    if is_authoritative_metadata_key(&logical_descriptor_key) {
        operations.push(backend.authoritative_input_marker_operation());
    }

    let result = backend
        .client()
        .kv_client()
        .txn(Txn::new().when(comparisons).and_then(operations))
        .await;
    match result {
        Ok(response) if response.succeeded() => resolve_request(
            backend,
            scope,
            request_id,
            &mutation,
        )
        .await?
        .ok_or(DescriptorError::UnknownCompletion),
        Ok(_) => match resolve_request(backend, scope, request_id, &mutation).await? {
            Some(record) => Ok(record),
            None => Err(DescriptorError::Conflict),
        },
        Err(error) => match resolve_request(backend, scope, request_id, &mutation).await {
            Ok(Some(record)) => Ok(record),
            Ok(None) => Err(write_error(error)),
            Err(DescriptorError::Conflict) => Err(DescriptorError::Conflict),
            Err(_) => Err(DescriptorError::UnknownCompletion),
        },
    }
}

impl DescriptorStore for EtcdCoordination {
    fn descriptor_read<'a>(
        &'a self,
        scope: &'a DescriptorScope,
    ) -> DescriptorFuture<'a, Option<DescriptorRecord>> {
        Box::pin(async move {
            let entry = self
                .get_metadata(&descriptor_key(scope))
                .await
                .map_err(read_error)?;
            let Some(entry) = entry else {
                return Ok(None);
            };
            let Some(value) = entry.value() else {
                return Ok(None);
            };
            let payload = DescriptorPayload::decode(value.as_bytes())?;
            Ok(Some(record(
                scope.clone(),
                payload.value(),
                entry.revision(),
            )?))
        })
    }

    fn descriptor_create<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, Some(&value))?;
            let mutation = DescriptorMutation::Create(value.clone());
            persist_request(
                self,
                scope,
                &request_id,
                mutation,
                None,
                DescriptorPayload::live(value.clone()),
                Some(value),
            )
            .await
        })
    }

    fn descriptor_replace<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, Some(&value))?;
            let mutation = DescriptorMutation::Replace {
                expected: expected.clone(),
                value: value.clone(),
            };
            if let Some(record) = resolve_request(self, scope, &request_id, &mutation).await? {
                return Ok(record);
            }
            let expected_revision = expected
                .etcd_value()
                .and_then(|value| i64::try_from(value).ok())
                .and_then(|value| Revision::new(value).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &expected || current.value().is_none() {
                return Err(DescriptorError::Conflict);
            }
            persist_request(
                self,
                scope,
                &request_id,
                mutation,
                Some(expected_revision),
                DescriptorPayload::live(value.clone()),
                Some(value),
            )
            .await
        })
    }

    fn descriptor_delete<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, None)?;
            let mutation = DescriptorMutation::Delete {
                expected: expected.clone(),
            };
            if let Some(record) = resolve_request(self, scope, &request_id, &mutation).await? {
                return Ok(record);
            }
            let expected_revision = expected
                .etcd_value()
                .and_then(|value| i64::try_from(value).ok())
                .and_then(|value| Revision::new(value).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &expected || current.value().is_none() {
                return Err(DescriptorError::Conflict);
            }
            persist_request(
                self,
                scope,
                &request_id,
                mutation,
                Some(expected_revision),
                DescriptorPayload::tombstone(),
                None,
            )
            .await
        })
    }

    fn descriptors<'a>(
        &'a self,
        cluster_incarnation: &'a str,
    ) -> DescriptorFuture<'a, Vec<DescriptorRecord>> {
        Box::pin(async move {
            let snapshot = self.controller_snapshot().await.map_err(read_error)?;
            let prefix = format!("descriptor-v1/{}/", encode_segment(cluster_incarnation));
            let mut records = Vec::new();
            for (key, entry) in snapshot.metadata() {
                let Some(relative) = key.strip_prefix(&prefix) else {
                    continue;
                };
                let mut segments = relative.split('/');
                let Some(resource_segment) = segments.next() else {
                    continue;
                };
                let Some(incarnation_segment) = segments.next() else {
                    continue;
                };
                if segments.next().is_some() {
                    continue;
                }
                let resource_name = decode_segment(resource_segment).map_err(read_error)?;
                let incarnation = decode_segment(incarnation_segment).map_err(read_error)?;
                let resource = ResourceId::try_from(resource_name.as_str())
                    .map_err(|_| DescriptorError::Unavailable)?;
                let scope = DescriptorScope::new(
                    cluster_incarnation.to_owned(),
                    resource,
                    incarnation,
                )?;
                let Some(value) = entry.value() else {
                    continue;
                };
                let payload = DescriptorPayload::decode(value.as_bytes())?;
                records.push(record(
                    scope,
                    payload.value(),
                    entry.revision(),
                )?);
            }
            records.sort_by(|left, right| left.scope().cmp(right.scope()));
            Ok(records)
        })
    }
}
