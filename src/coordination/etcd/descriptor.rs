//! Etcd adapter for the provider-neutral versioned descriptor contract.

use super::{decode_segment, encode_segment, CoordinationError, EtcdCoordination, Revision};
use crate::coordination::descriptor::{
    DescriptorError, DescriptorFuture, DescriptorPayload, DescriptorRecord, DescriptorScope,
    DescriptorStore, DescriptorVersion,
};
use crate::model::ResourceId;

fn descriptor_key(scope: &DescriptorScope) -> String {
    format!(
        "descriptor-v1/{}/{}/{}",
        encode_segment(scope.cluster_incarnation()),
        encode_segment(scope.resource().as_str()),
        encode_segment(scope.resource_incarnation()),
    )
}

fn read_error(_error: CoordinationError) -> DescriptorError {
    DescriptorError::Unavailable
}

fn write_error(error: CoordinationError) -> DescriptorError {
    match error {
        CoordinationError::StaleRevision => DescriptorError::Conflict,
        _ => DescriptorError::UnknownCompletion,
    }
}

fn value_to_string(payload: DescriptorPayload) -> Result<String, DescriptorError> {
    String::from_utf8(payload.encode()?).map_err(|_| DescriptorError::Unavailable)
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
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            let key = descriptor_key(scope);
            let value_string = value_to_string(DescriptorPayload::live(value.clone()))?;
            let result = self
                .put_metadata_if_absent_with_revision(&key, &value_string)
                .await
                .map_err(write_error)?;
            if !result.applied() {
                return Err(DescriptorError::Conflict);
            }
            Ok(record(
                scope.clone(),
                Some(value),
                result.revision(),
            )?)
        })
    }

    fn descriptor_replace<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            let expected = expected
                .etcd_value()
                .and_then(|value| i64::try_from(value).ok())
                .and_then(|value| Revision::new(value).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &DescriptorVersion::etcd(expected.value() as u64)
                || current.value().is_none()
            {
                return Err(DescriptorError::Conflict);
            }
            let value_string = value_to_string(DescriptorPayload::live(value.clone()))?;
            let result = self
                .compare_and_put_metadata(&descriptor_key(scope), expected, &value_string)
                .await
                .map_err(write_error)?;
            if !result.applied() {
                return Err(DescriptorError::Conflict);
            }
            Ok(record(
                scope.clone(),
                Some(value),
                result.revision(),
            )?)
        })
    }

    fn descriptor_delete<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            let expected = expected
                .etcd_value()
                .and_then(|value| i64::try_from(value).ok())
                .and_then(|value| Revision::new(value).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &DescriptorVersion::etcd(expected.value() as u64)
                || current.value().is_none()
            {
                return Err(DescriptorError::Conflict);
            }
            let value_string = value_to_string(DescriptorPayload::tombstone())?;
            let result = self
                .compare_and_put_metadata(&descriptor_key(scope), expected, &value_string)
                .await
                .map_err(write_error)?;
            if !result.applied() {
                return Err(DescriptorError::Conflict);
            }
            Ok(record(scope.clone(), None, result.revision())?)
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
            Ok(records)
        })
    }
}
