//! Provider-neutral controller input snapshot boundary.

use crate::model::ParticipantSessionSnapshot;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

pub type ControllerSnapshotFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ControllerInputSnapshot, ControllerSnapshotError>> + Send + 'a>>;

/// Provider-scoped monotone revision for one controller snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControllerVersion {
    provider: String,
    token: u64,
}

impl ControllerVersion {
    pub(crate) fn new(provider: impl Into<String>, token: u64) -> Self {
        Self { provider: provider.into(), token }
    }

    pub fn provider(&self) -> &str { &self.provider }
    pub const fn token(&self) -> u64 { self.token }

    pub fn is_after(&self, other: &Self) -> Option<bool> {
        (self.provider == other.provider).then_some(self.token > other.token)
    }
}

/// One persistent controller input value and the version observed with it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControllerInputValue {
    value: Option<String>,
    version: ControllerVersion,
}

impl ControllerInputValue {
    pub(crate) fn new(value: Option<String>, version: ControllerVersion) -> Self {
        Self { value, version }
    }
    pub fn value(&self) -> Option<&str> { self.value.as_deref() }
    pub fn version(&self) -> &ControllerVersion { &self.version }
}

/// Coherent controller inputs from one provider linearization point.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ControllerInputSnapshot {
    version: ControllerVersion,
    authoritative_version: ControllerVersion,
    metadata: BTreeMap<String, ControllerInputValue>,
    participants: ParticipantSessionSnapshot,
}

/// Read-only input view consumed by provider-independent controller policy.
pub trait ControllerSnapshotView: Send + Sync {
    fn revision_token(&self) -> u64;
    fn authoritative_revision_token(&self) -> u64;
    fn metadata_entries(&self) -> Vec<(&str, Option<&str>)>;
    fn participants(&self) -> &ParticipantSessionSnapshot;

    fn metadata_value(&self, key: &str) -> Option<&str> {
        self.metadata_entries()
            .into_iter()
            .find_map(|(candidate, value)| (candidate == key).then_some(value).flatten())
    }
}

impl ControllerInputSnapshot {
    pub(crate) fn new(
        version: ControllerVersion,
        authoritative_version: ControllerVersion,
        metadata: BTreeMap<String, ControllerInputValue>,
        participants: ParticipantSessionSnapshot,
    ) -> Self {
        Self { version, authoritative_version, metadata, participants }
    }
    pub fn version(&self) -> &ControllerVersion { &self.version }
    pub fn authoritative_version(&self) -> &ControllerVersion { &self.authoritative_version }
    pub fn metadata(&self) -> &BTreeMap<String, ControllerInputValue> { &self.metadata }
    pub fn participants(&self) -> &ParticipantSessionSnapshot { &self.participants }
}

impl ControllerSnapshotView for ControllerInputSnapshot {
    fn revision_token(&self) -> u64 { self.version.token() }
    fn authoritative_revision_token(&self) -> u64 { self.authoritative_version.token() }
    fn metadata_entries(&self) -> Vec<(&str, Option<&str>)> {
        self.metadata.iter().map(|(key, value)| (key.as_str(), value.value())).collect()
    }
    fn participants(&self) -> &ParticipantSessionSnapshot { &self.participants }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControllerSnapshotError { Unavailable, Invalid }

impl std::fmt::Display for ControllerSnapshotError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unavailable => "controller snapshot provider is unavailable",
            Self::Invalid => "controller snapshot data is invalid",
        })
    }
}
impl std::error::Error for ControllerSnapshotError {}

/// Provides one coherent image of controller inputs at a provider revision.
pub trait ControllerSnapshotStore: Send + Sync {
    fn snapshot<'a>(&'a self) -> ControllerSnapshotFuture<'a>;
    /// Wait until the authoritative input version advances beyond `seen`.
    /// Derived controller outputs may advance a provider's general snapshot
    /// revision without changing controller inputs and must not satisfy this
    /// wait.
    fn changed<'a>(&'a self, seen: &'a ControllerVersion) -> ControllerSnapshotFuture<'a>;
}
