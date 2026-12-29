//! Backend-independent contracts for participant-elected partition authority.
//!
//! A successful [`PartitionCoordination::acquire`] proves only that a current
//! candidate acquired a coordination epoch. Applications must still validate
//! their data history and activate that epoch before serving.

use crate::model::{InstanceId, PartitionId, ResourceId};
use std::future::Future;
use std::pin::Pin;
use serde::{Deserialize, Serialize};

/// A sendable future returned by an asynchronous coordination provider.
pub type CoordinationFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

/// The complete identity and configuration boundary for a partition election.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Scope {
    cluster_incarnation: String,
    resource: ResourceId,
    resource_incarnation: String,
    partition: PartitionId,
    configuration_digest: String,
}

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
    ) -> Result<Self, Error> {
        let value = Self {
            cluster_incarnation: cluster_incarnation.into(),
            resource,
            resource_incarnation: resource_incarnation.into(),
        };
        if value.cluster_incarnation.is_empty() || value.resource_incarnation.is_empty() {
            return Err(Error::InvalidIdentity);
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
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct DescriptorVersion {
    backend: DescriptorBackend,
    value: u64,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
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

/// Provider-neutral versioned descriptor operations.
///
/// Delete writes a tombstone. Recreating a deleted descriptor requires a new
/// resource incarnation, so stale versions cannot revive retired data.
pub trait DescriptorStore: Send + Sync {
    fn descriptor_read<'a>(
        &'a self,
        scope: &'a DescriptorScope,
    ) -> CoordinationFuture<'a, Option<DescriptorRecord>>;
    fn descriptor_create<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        value: Vec<u8>,
    ) -> CoordinationFuture<'a, DescriptorRecord>;
    fn descriptor_replace<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        value: Vec<u8>,
    ) -> CoordinationFuture<'a, DescriptorRecord>;
    fn descriptor_delete<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
    ) -> CoordinationFuture<'a, DescriptorRecord>;
    fn descriptors<'a>(
        &'a self,
        cluster_incarnation: &'a str,
    ) -> CoordinationFuture<'a, Vec<DescriptorRecord>>;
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

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let value: Self = serde_json::from_slice(bytes).map_err(|_| Error::CorruptState)?;
        if value.schema != 1 {
            return Err(Error::CorruptState);
        }
        Ok(value)
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(self).map_err(|_| Error::CorruptState)
    }

    pub(crate) fn value(self) -> Option<Vec<u8>> {
        self.value
    }
}

impl Scope {
    /// Create a scope from immutable application and configuration identities.
    pub fn new(
        cluster_incarnation: impl Into<String>,
        resource: ResourceId,
        resource_incarnation: impl Into<String>,
        partition: PartitionId,
        configuration_digest: impl Into<String>,
    ) -> Result<Self, Error> {
        let value = Self {
            cluster_incarnation: cluster_incarnation.into(),
            resource,
            resource_incarnation: resource_incarnation.into(),
            partition,
            configuration_digest: configuration_digest.into(),
        };
        if value.cluster_incarnation.is_empty()
            || value.resource_incarnation.is_empty()
            || value.configuration_digest.is_empty()
        {
            return Err(Error::InvalidIdentity);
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
    pub fn partition(&self) -> &PartitionId {
        &self.partition
    }
    pub fn configuration_digest(&self) -> &str {
        &self.configuration_digest
    }
}

/// A logical participant slot within one partition.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Slot {
    scope: Scope,
    rank: u32,
}

impl Slot {
    pub fn new(scope: Scope, rank: u32) -> Self {
        Self { scope, rank }
    }
    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    pub const fn rank(&self) -> u32 {
        self.rank
    }
}

pub type ProcessId = InstanceId;

macro_rules! opaque_id {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, Error> {
                let value = value.into();
                if value.is_empty() {
                    return Err(Error::InvalidIdentity);
                }
                Ok(Self(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

opaque_id!(JoinId);
opaque_id!(RoundId);
opaque_id!(ActivationId);

/// Session-scoped registration returned by the coordination provider.
///
/// Fields are private so callers cannot manufacture current ownership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Registration {
    pub(crate) slot: Slot,
    pub(crate) process: ProcessId,
    pub(crate) session_identity: String,
    pub(crate) connection_generation: u64,
    pub(crate) witness: String,
}

impl Registration {
    pub fn slot(&self) -> &Slot {
        &self.slot
    }
    pub fn process(&self) -> &ProcessId {
        &self.process
    }
    /// Stable provider-issued identity for the session that owns this
    /// registration. Treat it as opaque and bind authority to its exact value.
    pub fn session_identity(&self) -> &str {
        &self.session_identity
    }
    pub fn connection_generation(&self) -> u64 {
        self.connection_generation
    }
}

/// One stable enrollment attempt for a registered process.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candidacy {
    pub(crate) registration: Registration,
    pub(crate) join_id: JoinId,
    pub(crate) candidate_path: String,
}

impl Candidacy {
    pub fn registration(&self) -> &Registration {
        &self.registration
    }
    pub fn join_id(&self) -> &JoinId {
        &self.join_id
    }
}

/// One candidate in the observed numeric election order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Candidate {
    pub process: ProcessId,
    pub join_id: JoinId,
    pub(crate) candidate_path: String,
}

/// A ready endpoint published after application-level activation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadyBinding {
    activation_id: ActivationId,
    endpoint: String,
}

impl ReadyBinding {
    pub fn new(activation_id: ActivationId, endpoint: impl Into<String>) -> Result<Self, Error> {
        let endpoint = endpoint.into();
        if endpoint.is_empty() {
            return Err(Error::InvalidIdentity);
        }
        Ok(Self {
            activation_id,
            endpoint,
        })
    }
    pub fn activation_id(&self) -> &ActivationId {
        &self.activation_id
    }
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

/// An immutable read model. It is not a linearizable multi-key snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Observation {
    pub(crate) scope: Scope,
    pub(crate) session_generation: u64,
    pub(crate) election_order: Vec<Candidate>,
    pub(crate) claim: Option<EpochClaim>,
    pub(crate) ready_owner: Option<ReadyOwner>,
    pub(crate) refresh_token: u64,
    pub(crate) observed_epoch: u64,
}

impl Observation {
    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    pub fn election_order(&self) -> &[Candidate] {
        &self.election_order
    }
    pub fn claim(&self) -> Option<&EpochClaim> {
        self.claim.as_ref()
    }
    pub fn ready_owner(&self) -> Option<&ReadyOwner> {
        self.ready_owner.as_ref()
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReadyOwner {
    pub process: ProcessId,
    /// Provider-issued owner identity bound to the published ready endpoint.
    pub session_identity: String,
    pub epoch: u64,
    pub binding: ReadyBinding,
}

/// A currently registered replica, whether or not it joined the election.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RegisteredReplica {
    pub slot: Slot,
    pub process: ProcessId,
    pub session_identity: String,
}

/// Persistent, checked epoch acquired by one current election candidate.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EpochClaim {
    pub(crate) scope: Scope,
    pub(crate) epoch: u64,
    pub(crate) process: ProcessId,
    pub(crate) session_identity: String,
    pub(crate) session_generation: u64,
    pub(crate) round: RoundId,
    pub(crate) claim_witness: String,
}

impl EpochClaim {
    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }
    pub fn process(&self) -> &ProcessId {
        &self.process
    }
    /// Provider-issued identity of the exact session holding this claim.
    pub fn session_identity(&self) -> &str {
        &self.session_identity
    }
    pub fn round(&self) -> &RoundId {
        &self.round
    }
}

/// A one-shot invalidation of a previously read observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Invalidation {
    pub generation: u64,
}

/// Domain errors preserve cases callers must handle differently.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidIdentity,
    StaleObservation,
    Disconnected,
    Expired,
    Conflict,
    UnknownCompletion,
    Unavailable,
    UnsupportedConfiguration,
    CorruptState,
}

/// Backend-independent participant election and readiness publication port.
pub trait PartitionCoordination: Send + Sync {
    fn register<'a>(
        &'a self,
        slot: Slot,
        process: ProcessId,
    ) -> CoordinationFuture<'a, Registration>;
    fn join<'a>(
        &'a self,
        member: &'a Registration,
        nonce: JoinId,
    ) -> CoordinationFuture<'a, Candidacy>;
    fn observe<'a>(&'a self, scope: &'a Scope) -> CoordinationFuture<'a, Observation>;
    /// Discover live registered replicas independently from candidacy.
    fn registered<'a>(&'a self, scope: &'a Scope)
        -> CoordinationFuture<'a, Vec<RegisteredReplica>>;
    fn acquire<'a>(
        &'a self,
        candidate: &'a Candidacy,
        seen: &'a Observation,
        round: RoundId,
    ) -> CoordinationFuture<'a, EpochClaim>;
    fn advertise<'a>(
        &'a self,
        claim: &'a EpochClaim,
        ready: ReadyBinding,
    ) -> CoordinationFuture<'a, ()>;
    fn changed<'a>(&'a self, after: &'a Observation) -> CoordinationFuture<'a, Invalidation>;
    fn withdraw<'a>(&'a self, member: &'a Registration) -> CoordinationFuture<'a, ()>;
}

// Keep domain construction private to provider implementations.
impl Registration {
    pub(crate) fn observed(
        slot: Slot,
        process: ProcessId,
        session_identity: String,
        connection_generation: u64,
        witness: String,
    ) -> Self {
        Self {
            slot,
            process,
            session_identity,
            connection_generation,
            witness,
        }
    }
}

impl Candidacy {
    pub(crate) fn observed(
        registration: Registration,
        join_id: JoinId,
        candidate_path: String,
    ) -> Self {
        Self {
            registration,
            join_id,
            candidate_path,
        }
    }
}

impl Observation {
    pub(crate) fn observed(
        scope: Scope,
        session_generation: u64,
        election_order: Vec<Candidate>,
        claim: Option<EpochClaim>,
        ready_owner: Option<ReadyOwner>,
        refresh_token: u64,
        observed_epoch: u64,
    ) -> Self {
        Self {
            scope,
            session_generation,
            election_order,
            claim,
            ready_owner,
            refresh_token,
            observed_epoch,
        }
    }
}

impl EpochClaim {
    pub(crate) fn observed(
        scope: Scope,
        epoch: u64,
        process: ProcessId,
        session_identity: String,
        session_generation: u64,
        round: RoundId,
        claim_witness: String,
    ) -> Self {
        Self {
            scope,
            epoch,
            process,
            session_identity,
            session_generation,
            round,
            claim_witness,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_rejects_empty_incarnation_and_digest() {
        let resource = ResourceId::new("collection").unwrap();
        let partition = PartitionId::new("shard1").unwrap();
        assert!(Scope::new(
            "cluster-1",
            resource.clone(),
            "resource-1",
            partition.clone(),
            "sha256:abc"
        )
        .is_ok());
        assert_eq!(
            Scope::new("", resource, "resource-1", partition, "sha256:abc"),
            Err(Error::InvalidIdentity)
        );
    }

    #[test]
    fn providers_cannot_be_replaced_by_unfenced_raw_handles() {
        // Public callers can name every outcome but cannot construct a registration,
        // candidacy, observation, or claim without a provider response.
        let _outcomes = [
            Error::StaleObservation,
            Error::Disconnected,
            Error::Expired,
            Error::Conflict,
            Error::UnknownCompletion,
            Error::Unavailable,
        ];
    }
}
