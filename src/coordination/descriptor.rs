//! Provider-neutral versioned descriptor storage.

use crate::model::ResourceId;
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::pin::Pin;

/// A sendable future returned by a descriptor provider.
pub type DescriptorFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, DescriptorError>> + Send + 'a>>;

/// Maximum number of distinct mutation receipts retained for one resource incarnation.
pub const MAX_DESCRIPTOR_REQUESTS_PER_SCOPE: u64 = 1024;
/// Maximum UTF-8 request identifier length accepted by descriptor mutations.
pub const MAX_DESCRIPTOR_REQUEST_ID_BYTES: usize = 256;
/// Maximum descriptor payload accepted by create and replace operations.
pub const MAX_DESCRIPTOR_VALUE_BYTES: usize = 64 * 1024;

pub(crate) fn validate_descriptor_request(
    request_id: &str,
    value: Option<&[u8]>,
) -> Result<(), DescriptorError> {
    if request_id.is_empty() || request_id.len() > MAX_DESCRIPTOR_REQUEST_ID_BYTES {
        return Err(DescriptorError::InvalidIdentity);
    }
    if value.is_some_and(|value| value.len() > MAX_DESCRIPTOR_VALUE_BYTES) {
        return Err(DescriptorError::CapacityExceeded);
    }
    Ok(())
}

/// Errors callers must distinguish for descriptor operations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DescriptorError {
    InvalidIdentity,
    CapacityExceeded,
    Conflict,
    Disconnected,
    Expired,
    UnknownCompletion,
    CorruptState,
    Unavailable,
}

impl std::fmt::Display for DescriptorError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidIdentity => formatter.write_str("descriptor identity is invalid"),
            Self::CapacityExceeded => formatter.write_str("descriptor request or value capacity is exceeded"),
            Self::Conflict => formatter.write_str("descriptor version conflicts with current state"),
            Self::Disconnected => formatter.write_str("descriptor provider is disconnected"),
            Self::Expired => formatter.write_str("descriptor provider session has expired"),
            Self::UnknownCompletion => formatter.write_str("descriptor completion is unknown"),
            Self::CorruptState => formatter.write_str("descriptor state is corrupt or unsupported"),
            Self::Unavailable => formatter.write_str("descriptor provider is unavailable"),
        }
    }
}

impl std::error::Error for DescriptorError {}

/// Collection identity for metadata coordination, independent of a partition.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DescriptorScope {
    cluster_incarnation: String,
    resource: ResourceId,
    resource_incarnation: String,
}

impl DescriptorScope {
    pub fn new(
        cluster_incarnation: impl Into<String>,
        resource: ResourceId,
        resource_incarnation: impl Into<String>,
    ) -> Result<Self, crate::coordination::partition::Error> {
        let value = Self {
            cluster_incarnation: cluster_incarnation.into(),
            resource,
            resource_incarnation: resource_incarnation.into(),
        };
        if value.cluster_incarnation.is_empty() || value.resource_incarnation.is_empty() {
            return Err(crate::coordination::partition::Error::InvalidIdentity);
        }
        Ok(value)
    }

    pub fn cluster_incarnation(&self) -> &str {
        &self.cluster_incarnation
    }

    pub fn resource(&self) -> &ResourceId {
        &self.resource
    }

    pub fn resource_incarnation(&self) -> &str {
        &self.resource_incarnation
    }
}

/// Provider-tagged optimistic concurrency token for a descriptor.
///
/// Tokens are opaque to consumers and cannot be reused against another
/// coordination provider.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct DescriptorVersion {
    backend: DescriptorBackend,
    value: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
enum DescriptorBackend {
    Etcd,
    Zookeeper,
}

impl DescriptorVersion {
    pub(crate) const fn etcd(value: u64) -> Self {
        Self {
            backend: DescriptorBackend::Etcd,
            value,
        }
    }

    pub(crate) const fn zookeeper(value: u64) -> Self {
        Self {
            backend: DescriptorBackend::Zookeeper,
            value,
        }
    }

    pub(crate) const fn etcd_value(&self) -> Option<u64> {
        match self.backend {
            DescriptorBackend::Etcd => Some(self.value),
            DescriptorBackend::Zookeeper => None,
        }
    }

    pub(crate) const fn zookeeper_value(&self) -> Option<u64> {
        match self.backend {
            DescriptorBackend::Etcd => None,
            DescriptorBackend::Zookeeper => Some(self.value),
        }
    }
}

/// Versioned descriptor state. A tombstone has value=None and retains its version.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DescriptorRecord {
    scope: DescriptorScope,
    value: Option<Vec<u8>>,
    version: DescriptorVersion,
}

impl DescriptorRecord {
    pub(crate) fn new(
        scope: DescriptorScope,
        value: Option<Vec<u8>>,
        version: DescriptorVersion,
    ) -> Self {
        Self { scope, value, version }
    }

    pub fn scope(&self) -> &DescriptorScope {
        &self.scope
    }

    pub fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }

    pub fn version(&self) -> &DescriptorVersion {
        &self.version
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) enum DescriptorMutation {
    Create(Vec<u8>),
    Replace {
        expected: DescriptorVersion,
        value: Vec<u8>,
    },
    Delete {
        expected: DescriptorVersion,
    },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct DescriptorOutcome {
    schema: u32,
    mutation: DescriptorMutation,
    result_value: Option<Vec<u8>>,
    zookeeper_version: Option<u64>,
}

impl DescriptorOutcome {
    pub(crate) fn new(
        mutation: DescriptorMutation,
        result_value: Option<Vec<u8>>,
        zookeeper_version: Option<u64>,
    ) -> Self {
        Self {
            schema: 1,
            mutation,
            result_value,
            zookeeper_version,
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, DescriptorError> {
        let value: Self = serde_json::from_slice(bytes).map_err(|_| DescriptorError::CorruptState)?;
        if value.schema != 1 {
            return Err(DescriptorError::CorruptState);
        }
        Ok(value)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, DescriptorError> {
        serde_json::to_vec(self).map_err(|_| DescriptorError::Unavailable)
    }

    pub(crate) fn matches(&self, mutation: &DescriptorMutation) -> bool {
        &self.mutation == mutation
    }

    pub(crate) fn result_value(&self) -> Option<Vec<u8>> {
        self.result_value.clone()
    }

    pub(crate) fn zookeeper_version(&self) -> Option<u64> {
        self.zookeeper_version
    }
}

/// Provider-neutral versioned descriptor operations.
///
/// Delete writes a tombstone. Recreating a deleted descriptor requires a new
/// resource incarnation, so stale versions cannot revive retired data. A
/// repeated request ID with identical content returns its original result;
/// reusing an ID for different content conflicts. Listing returns individually
/// versioned entries and does not promise a cluster-wide atomic snapshot.
/// Providers retain at most [`MAX_DESCRIPTOR_REQUESTS_PER_SCOPE`] distinct request
/// receipts per resource incarnation. A receipt replay remains available at capacity.
pub trait DescriptorStore: Send + Sync {
    fn descriptor_read<'a>(
        &'a self,
        scope: &'a DescriptorScope,
    ) -> DescriptorFuture<'a, Option<DescriptorRecord>>;
    fn descriptor_create<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord>;
    fn descriptor_replace<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord>;
    fn descriptor_delete<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
    ) -> DescriptorFuture<'a, DescriptorRecord>;
    fn descriptors<'a>(
        &'a self,
        cluster_incarnation: &'a str,
    ) -> DescriptorFuture<'a, Vec<DescriptorRecord>>;
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct DescriptorPayload {
    schema: u32,
    value: Option<Vec<u8>>,
}

impl DescriptorPayload {
    pub(crate) fn live(value: Vec<u8>) -> Self {
        Self {
            schema: 1,
            value: Some(value),
        }
    }

    pub(crate) fn tombstone() -> Self {
        Self {
            schema: 1,
            value: None,
        }
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, DescriptorError> {
        let value: Self = serde_json::from_slice(bytes).map_err(|_| DescriptorError::CorruptState)?;
        if value.schema != 1 {
            return Err(DescriptorError::CorruptState);
        }
        Ok(value)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, DescriptorError> {
        serde_json::to_vec(self).map_err(|_| DescriptorError::Unavailable)
    }

    pub(crate) fn value(self) -> Option<Vec<u8>> {
        self.value
    }
}

impl From<crate::coordination::partition::Error> for DescriptorError {
    fn from(error: crate::coordination::partition::Error) -> Self {
        use crate::coordination::partition::Error as PartitionError;
        match error {
            PartitionError::InvalidIdentity => Self::InvalidIdentity,
            PartitionError::Conflict | PartitionError::StaleObservation => Self::Conflict,
            PartitionError::Disconnected => Self::Disconnected,
            PartitionError::Expired => Self::Expired,
            PartitionError::UnknownCompletion => Self::UnknownCompletion,
            PartitionError::Unavailable | PartitionError::UnsupportedConfiguration => {
                Self::Unavailable
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn descriptor_payload_roundtrips_live_values_and_tombstones() {
        let live = DescriptorPayload::live(vec![0, 1, 255]);
        let decoded = DescriptorPayload::decode(&live.encode().unwrap()).unwrap();
        assert_eq!(decoded.value(), Some(vec![0, 1, 255]));

        let tombstone = DescriptorPayload::tombstone();
        let decoded = DescriptorPayload::decode(&tombstone.encode().unwrap()).unwrap();
        assert_eq!(decoded.value(), None);
    }

    #[test]
    fn descriptor_mutation_inputs_have_bounded_sizes() {
        assert!(validate_descriptor_request("request-1", Some(b"value")).is_ok());
        assert_eq!(validate_descriptor_request("", None), Err(DescriptorError::InvalidIdentity));
        assert_eq!(validate_descriptor_request(&"x".repeat(MAX_DESCRIPTOR_REQUEST_ID_BYTES + 1), None), Err(DescriptorError::InvalidIdentity));
        assert_eq!(validate_descriptor_request("request-1", Some(&vec![0; MAX_DESCRIPTOR_VALUE_BYTES + 1])), Err(DescriptorError::CapacityExceeded));
    }

    #[test]
    fn descriptor_payload_rejects_unknown_schema() {
        assert!(matches!(
            DescriptorPayload::decode(br#"{"schema":2,"value":null}"#),
            Err(DescriptorError::CorruptState)
        ));
    }

    #[test]
    fn descriptor_receipt_binds_request_and_retains_original_result() {
        let expected = DescriptorVersion::zookeeper(7);
        let mutation = DescriptorMutation::Replace {
            expected: expected.clone(),
            value: b"new descriptor".to_vec(),
        };
        let receipt = DescriptorOutcome::new(
            mutation.clone(),
            Some(b"new descriptor".to_vec()),
            Some(8),
        );
        let decoded = DescriptorOutcome::decode(&receipt.encode().unwrap()).unwrap();

        assert!(decoded.matches(&mutation));
        assert!(!decoded.matches(&DescriptorMutation::Delete { expected }));
        assert_eq!(
            decoded.result_value().as_deref(),
            Some(&b"new descriptor"[..])
        );
        assert_eq!(decoded.zookeeper_version(), Some(8));
    }

    #[cfg(all(feature = "etcd-runtime", feature = "zookeeper"))]
    #[test]
    fn both_providers_implement_the_shared_descriptor_store() {
        fn assert_store<T: DescriptorStore>() {}

        assert_store::<crate::coordination::etcd::EtcdCoordination>();
        assert_store::<crate::coordination::zookeeper::ZookeeperCoordination>();
    }

    #[test]
    fn descriptor_versions_are_provider_tagged() {
        let etcd = DescriptorVersion::etcd(11);
        let zookeeper = DescriptorVersion::zookeeper(11);

        assert_eq!(etcd.etcd_value(), Some(11));
        assert_eq!(etcd.zookeeper_value(), None);
        assert_eq!(zookeeper.etcd_value(), None);
        assert_eq!(zookeeper.zookeeper_value(), Some(11));
    }
}
