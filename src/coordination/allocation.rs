//! Domain types and pure transition checks for controller-assigned allocation
//! authority. This module contains no etcd transport or evidence verifier.

use crate::model::{InstanceId, PartitionId, ResourceId, SessionId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::pin::Pin;

pub type AllocationFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, AuthorityError>> + Send + 'a>>;
pub type EvidenceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<VerifiedEvidenceClaims, AuthorityError>> + Send + 'a>>;

/// Immutable incarnation and placement boundary for one allocation record.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Scope {
    cluster_incarnation: String,
    resource: ResourceId,
    resource_incarnation: String,
    partition: PartitionId,
    placement_digest: String,
}

impl Scope {
    pub fn new(
        cluster_incarnation: impl Into<String>,
        resource: ResourceId,
        resource_incarnation: impl Into<String>,
        partition: PartitionId,
        placement_digest: impl Into<String>,
    ) -> Result<Self, Error> {
        let scope = Self {
            cluster_incarnation: cluster_incarnation.into(),
            resource,
            resource_incarnation: resource_incarnation.into(),
            partition,
            placement_digest: placement_digest.into(),
        };
        if scope.cluster_incarnation.is_empty()
            || scope.resource_incarnation.is_empty()
            || scope.placement_digest.is_empty()
        {
            return Err(Error::InvalidScope);
        }
        Ok(scope)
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
    pub fn placement_digest(&self) -> &str {
        &self.placement_digest
    }
}

/// Permanent identity for one stored copy. Retired IDs are never reused.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct AllocationId(String);

impl AllocationId {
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

/// Stable store and current process binding for an allocation.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct StoreBinding {
    pub allocation: AllocationId,
    pub store_uuid: String,
    pub node: InstanceId,
    pub session: SessionId,
}

impl StoreBinding {
    pub fn new(
        allocation: AllocationId,
        store_uuid: impl Into<String>,
        node: InstanceId,
        session: SessionId,
    ) -> Result<Self, Error> {
        let store_uuid = store_uuid.into();
        if store_uuid.is_empty() {
            return Err(Error::InvalidIdentity);
        }
        Ok(Self {
            allocation,
            store_uuid,
            node,
            session,
        })
    }
}

#[derive(
    Clone, Copy, Debug, Default, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize,
)]
pub struct RecordRevision(u64);

impl RecordRevision {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
    pub const fn value(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct AssignmentTerm(u64);

impl AssignmentTerm {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
    pub const fn value(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct MembershipGeneration(u64);

impl MembershipGeneration {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }
    pub const fn value(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ChangeId(String);

impl ChangeId {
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

    /// Construct a bounded-retention request identity. Counters are scoped to
    /// the issuing framework/controller and monotonically increase per scope.
    pub fn sequenced(
        issuer: impl AsRef<str>,
        counter: u64,
        nonce: impl AsRef<str>,
    ) -> Result<Self, Error> {
        let issuer = issuer.as_ref();
        let nonce = nonce.as_ref();
        if issuer.is_empty()
            || nonce.is_empty()
            || counter == 0
            || issuer.contains(':')
            || nonce.contains(':')
        {
            return Err(Error::InvalidIdentity);
        }
        Ok(Self(format!("{issuer}:{counter}:{nonce}")))
    }

    pub(crate) fn sequence(&self) -> Option<(&str, u64)> {
        let mut fields = self.0.split(':');
        let issuer = fields.next()?;
        let counter = fields.next()?;
        let nonce = fields.next()?;
        if fields.next().is_some()
            || issuer.is_empty()
            || counter.is_empty()
            || nonce.is_empty()
            || !counter.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let counter = counter.parse().ok()?;
        (counter > 0).then_some((issuer, counter))
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Phase {
    Unassigned,
    Preparing,
    Active,
    Unavailable,
}

/// Authoritative allocation and protected membership state.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AllocationState {
    pub scope: Scope,
    #[serde(skip)]
    pub revision: RecordRevision,
    pub term: AssignmentTerm,
    pub generation: MembershipGeneration,
    pub primary: Option<AllocationId>,
    /// Previous owner retained across loss until a new assignment fences it.
    #[serde(default)]
    pub revoked_primary: Option<AllocationId>,
    pub copies: BTreeMap<AllocationId, StoreBinding>,
    pub protected: BTreeSet<AllocationId>,
    pub recovering: BTreeSet<AllocationId>,
    #[serde(default)]
    pub retired: BTreeSet<AllocationId>,
    #[serde(default)]
    pub allocation_serial: u64,
    pub phase: Phase,
}

impl AllocationState {
    pub fn unassigned(scope: Scope) -> Self {
        Self {
            scope,
            revision: RecordRevision::new(0),
            term: AssignmentTerm::new(0),
            generation: MembershipGeneration::new(0),
            primary: None,
            revoked_primary: None,
            copies: BTreeMap::new(),
            protected: BTreeSet::new(),
            recovering: BTreeSet::new(),
            retired: BTreeSet::new(),
            allocation_serial: 0,
            phase: Phase::Unassigned,
        }
    }
}

/// Evidence coordinates are constructed by the verified framework binding.
///
/// Evidence references cannot be reconstructed from serialized caller input:
///
/// ```compile_fail
/// use clustodian::coordination::allocation::EvidenceRef;
/// let _: EvidenceRef = serde_json::from_str("{}").unwrap();
/// ```
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EvidenceRef {
    scope: Scope,
    revision: RecordRevision,
    term: AssignmentTerm,
    generation: MembershipGeneration,
    allocation: AllocationId,
    store_uuid: String,
    session: SessionId,
    round: String,
    decision: EvidenceDecision,
    previous_protected: BTreeSet<AllocationId>,
    resulting_protected: BTreeSet<AllocationId>,
    approver: Option<AllocationId>,
    approver_session: Option<SessionId>,
    record: String,
    record_revision: RecordRevision,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum EvidenceDecision {
    FreshEmptyStore,
    CatchUpComplete,
    AssignmentSafe,
    TermInstalled,
    ExclusionApproved,
}

/// Immutable evidence envelope supplied by an authenticated framework binding.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct EvidenceEnvelope {
    issuer: String,
    record: String,
    expires_at_unix_ms: u64,
    payload: Vec<u8>,
}

impl EvidenceEnvelope {
    pub fn new(
        issuer: impl Into<String>,
        record: impl Into<String>,
        expires_at_unix_ms: u64,
        payload: impl Into<Vec<u8>>,
    ) -> Result<Self, AuthorityError> {
        let envelope = Self {
            issuer: issuer.into(),
            record: record.into(),
            expires_at_unix_ms,
            payload: payload.into(),
        };
        if envelope.issuer.is_empty()
            || envelope.record.is_empty()
            || envelope.expires_at_unix_ms == 0
            || envelope.payload.is_empty()
        {
            return Err(AuthorityError::InvalidEvidence);
        }
        Ok(envelope)
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }
    pub fn record(&self) -> &str {
        &self.record
    }
    pub const fn expires_at_unix_ms(&self) -> u64 {
        self.expires_at_unix_ms
    }
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

/// Claims returned only after a configured verifier validates the envelope.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct VerifiedEvidenceClaims {
    pub scope: Scope,
    pub revision: RecordRevision,
    pub term: AssignmentTerm,
    pub generation: MembershipGeneration,
    pub allocation: AllocationId,
    pub store_uuid: String,
    pub session: SessionId,
    pub round: String,
    pub decision: EvidenceDecision,
    pub previous_protected: BTreeSet<AllocationId>,
    pub resulting_protected: BTreeSet<AllocationId>,
    pub approver: Option<AllocationId>,
    pub approver_session: Option<SessionId>,
}

/// Framework-owned verifier for signed or otherwise authenticated evidence.
///
/// Applications must configure the verifier from their trusted framework
/// binding; an envelope alone never proves a successful decision.
pub trait TrustedEvidenceVerifier: Send + Sync {
    /// Fixed placements supervised on every leadership acquisition.
    /// The ordered node list is desired rank, never evidence of eligibility.
    fn placements(&self) -> BTreeMap<Scope, Vec<InstanceId>> {
        BTreeMap::new()
    }

    /// Supply data-plane evidence for the indicated candidate only. None
    /// means no safe proof is available. Errors never authorize a transition.
    fn attest<'a>(
        &'a self,
        _state: &'a AllocationState,
        _change: &'a EvidenceChange,
    ) -> AllocationFuture<'a, Option<EvidenceEnvelope>> {
        Box::pin(async { Ok(None) })
    }

    fn issuer(&self) -> &str;

    fn verify<'a>(&'a self, envelope: &'a EvidenceEnvelope) -> EvidenceFuture<'a>;
}

/// Evidence-bearing operations accepted through the configured verifier.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum EvidenceChange {
    Bootstrap(StoreBinding),
    Admit(AllocationId),
    Exclude {
        remove: BTreeSet<AllocationId>,
    },
    Assign {
        allocation: AllocationId,
        retained: BTreeSet<AllocationId>,
    },
    /// Remove copies proven lost while the selected primary is still preparing.
    RevisePreparing {
        retained: BTreeSet<AllocationId>,
    },
    Activate(AllocationId),
}

impl EvidenceRef {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn verified(
        scope: Scope,
        revision: RecordRevision,
        term: AssignmentTerm,
        generation: MembershipGeneration,
        allocation: AllocationId,
        store_uuid: String,
        session: SessionId,
        round: String,
        decision: EvidenceDecision,
        previous_protected: BTreeSet<AllocationId>,
        resulting_protected: BTreeSet<AllocationId>,
        approver: Option<AllocationId>,
        approver_session: Option<SessionId>,
        record: String,
        record_revision: RecordRevision,
    ) -> Result<Self, Error> {
        if record.is_empty()
            || store_uuid.is_empty()
            || round.is_empty()
            || record_revision.value() == 0
        {
            return Err(Error::InvalidIdentity);
        }
        Ok(Self {
            scope,
            revision,
            term,
            generation,
            allocation,
            store_uuid,
            session,
            round,
            decision,
            previous_protected,
            resulting_protected,
            approver,
            approver_session,
            record,
            record_revision,
        })
    }

    pub(crate) fn record(&self) -> &str {
        &self.record
    }

    pub(crate) const fn record_revision(&self) -> RecordRevision {
        self.record_revision
    }
}

/// Typed subset proof for assignment; omissions are explicit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AssignmentProof {
    retained: BTreeSet<AllocationId>,
    evidence: EvidenceRef,
}

impl AssignmentProof {
    pub(crate) fn verified(retained: BTreeSet<AllocationId>, evidence: EvidenceRef) -> Self {
        Self { retained, evidence }
    }

    pub(crate) fn evidence(&self) -> &EvidenceRef {
        &self.evidence
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Expected {
    pub scope: Scope,
    pub revision: RecordRevision,
    pub term: AssignmentTerm,
    pub generation: MembershipGeneration,
    pub change: ChangeId,
}

/// Durable result of one controller-authorized transition.
///
/// An election claim from the partition port is not a controller allocation
/// receipt:
///
/// ```compile_fail
/// use clustodian::coordination::allocation::CommittedChange;
/// use clustodian::coordination::partition::EpochClaim;
/// fn mistaken_receipt(claim: EpochClaim) -> CommittedChange { claim }
/// ```
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CommittedChange {
    pub scope: Scope,
    pub change: ChangeId,
    pub request_digest: String,
    pub old_generation: MembershipGeneration,
    pub generation: MembershipGeneration,
    pub term: AssignmentTerm,
    #[serde(skip)]
    pub revision: RecordRevision,
    pub primary: Option<AllocationId>,
    pub protected: BTreeSet<AllocationId>,
    #[serde(default)]
    pub allocated: Option<AllocationId>,
    pub outcome_counter: u64,
    #[serde(default)]
    pub evidence_record: Option<String>,
}

/// Provider-neutral result of validating a controller allocation mutation.
/// Providers persist `next` and `receipt` atomically under their own fence.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AllocationCommitPlan {
    pub next: AllocationState,
    pub receipt: CommittedChange,
}

impl AllocationCommitPlan {
    /// Build the state and receipt payload shared by all allocation providers.
    pub fn prepare(
        state: &AllocationState,
        expected: &Expected,
        change: &Change,
        request_digest: impl Into<String>,
    ) -> Result<Self, AuthorityError> {
        let (_, outcome_counter) = expected
            .change
            .sequence()
            .ok_or(AuthorityError::InvalidChangeId)?;
        let mut next = validate_transition(state, expected, change).map_err(|error| match error {
            Error::StaleExpected => AuthorityError::StaleExpected,
            error => AuthorityError::InvalidTransition(error.to_string()),
        })?.next;
        let allocated = if matches!(change, Change::AllocateRecovering { .. }) {
            next.copies
                .keys()
                .find(|allocation| !state.copies.contains_key(*allocation))
                .cloned()
        } else {
            None
        };
        // The provider replaces this placeholder with its committed storage
        // revision after the atomic transaction succeeds.
        next.revision = state.revision;
        let evidence_record = match change {
            Change::Bootstrap { evidence, .. }
            | Change::Exclude { evidence, .. }
            | Change::Admit { evidence, .. }
            | Change::Activate { evidence, .. }
            | Change::RevisePreparing { evidence, .. } => Some(evidence.record().to_owned()),
            Change::Assign { proof, .. } => {
                Some(proof.evidence().record().to_owned())
            }
            Change::AddRecovering(_)
            | Change::AllocateRecovering { .. }
            | Change::BeginRecovery(_)
            | Change::Rebind(_)
            | Change::MarkUnavailable { .. }
            | Change::Retire(_) => None,
        };
        let receipt = CommittedChange {
            scope: expected.scope.clone(),
            change: expected.change.clone(),
            request_digest: request_digest.into(),
            old_generation: state.generation,
            generation: next.generation,
            term: next.term,
            revision: state.revision,
            primary: next.primary.clone(),
            protected: next.protected.clone(),
            allocated,
            outcome_counter,
            evidence_record,
        };
        Ok(Self { next, receipt })
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[allow(clippy::large_enum_variant)] // Keep the public Applied(receipt) contract direct.
pub enum Resolution {
    Applied(CommittedChange),
    Rejected(String),
    Expired,
    Unknown,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Invalidation {
    pub generation: MembershipGeneration,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum AuthorityError {
    Unavailable,
    StaleExpected,
    Conflict,
    UnknownCompletion,
    InvalidEvidence,
    InvalidChangeId,
    ExpiredReplay,
    ChangeWindowExceeded,
    InvalidTransition(String),
}

impl fmt::Display for AuthorityError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => formatter.write_str("allocation authority is unavailable"),
            Self::StaleExpected => formatter.write_str("allocation expectation is stale"),
            Self::Conflict => {
                formatter.write_str("allocation request conflicts with a prior request")
            }
            Self::UnknownCompletion => formatter.write_str("allocation completion is unknown"),
            Self::InvalidEvidence => formatter.write_str("allocation evidence is invalid"),
            Self::InvalidChangeId => {
                formatter.write_str("allocation change ID needs a monotone issuer counter")
            }
            Self::ExpiredReplay => {
                formatter.write_str("allocation change replay is below its watermark")
            }
            Self::ChangeWindowExceeded => {
                formatter.write_str("allocation change counter exceeds the outstanding window")
            }
            Self::InvalidTransition(reason) => formatter.write_str(reason),
        }
    }
}

impl std::error::Error for AuthorityError {}

/// Read-only provider-neutral allocation view.
///
/// Separating reads from mutations lets observers use a backend without
/// granting controller authority.
pub trait AllocationReader: Send + Sync {
    fn read<'a>(&'a self, scope: &'a Scope) -> AllocationFuture<'a, AllocationState>;
    fn resolve<'a>(
        &'a self,
        scope: &'a Scope,
        change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution>;
    fn changed<'a>(&'a self, seen: &'a AllocationState) -> AllocationFuture<'a, Invalidation>;
}

/// Authority port for proposing allocation changes under a controller fence.
pub trait AllocationAuthority: AllocationReader {
    fn submit<'a>(
        &'a self,
        expected: Expected,
        change: Change,
    ) -> AllocationFuture<'a, CommittedChange>;
}

/// Additional capabilities required by the shared controller allocation supervisor.
///
/// Keeping these out of AllocationAuthority preserves the storage port for
/// providers that support direct allocation operations but do not run the
/// controller supervisor.
pub trait AllocationRuntimeAuthority: AllocationAuthority {
    /// Submit a transition whose evidence was produced by the trusted verifier.
    fn submit_verified<'a>(
        &'a self,
        expected: Expected,
        change: EvidenceChange,
        envelope: EvidenceEnvelope,
    ) -> AllocationFuture<'a, CommittedChange>;
    /// Check whether the exact process session named by a stored binding is live.
    fn is_live<'a>(&'a self, binding: &'a StoreBinding) -> AllocationFuture<'a, bool>;
    /// Allocate the next unique reconciliation request for this observed state.
    fn next_reconciliation<'a>(
        &'a self,
        state: &'a AllocationState,
    ) -> AllocationFuture<'a, Expected>;
    /// Configured policy and evidence source used by the shared supervisor.
    fn verifier(&self) -> Option<&dyn TrustedEvidenceVerifier> {
        None
    }
}

/// Requested authoritative membership transition.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Change {
    /// Bootstrap a new scope, or consume the exact matching recovering store
    /// binding already recorded for an unassigned scope.
    Bootstrap {
        binding: StoreBinding,
        evidence: EvidenceRef,
    },
    AddRecovering(StoreBinding),
    AllocateRecovering {
        store_uuid: String,
        node: InstanceId,
        session: SessionId,
    },
    BeginRecovery(AllocationId),
    Rebind(StoreBinding),
    Exclude {
        requester: AllocationId,
        session: SessionId,
        remove: BTreeSet<AllocationId>,
        evidence: EvidenceRef,
    },
    MarkUnavailable {
        owner: AllocationId,
        session: SessionId,
    },
    Admit {
        allocation: AllocationId,
        evidence: EvidenceRef,
    },
    Assign {
        allocation: AllocationId,
        proof: AssignmentProof,
    },
    RevisePreparing {
        retained: BTreeSet<AllocationId>,
        evidence: EvidenceRef,
    },
    Activate {
        allocation: AllocationId,
        evidence: EvidenceRef,
    },
    Retire(AllocationId),
}

/// Purely validated next state. The etcd adapter must commit this with CAS.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ValidatedChange {
    pub next: AllocationState,
    pub membership_changed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Error {
    InvalidIdentity,
    InvalidScope,
    StaleExpected,
    InvalidTransition(&'static str),
    CounterOverflow,
    InvalidEvidence,
}

impl fmt::Display for Error {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdentity => formatter.write_str("allocation identity must not be empty"),
            Self::InvalidScope => formatter.write_str("allocation scope fields must not be empty"),
            Self::StaleExpected => formatter.write_str("allocation expectation is stale"),
            Self::InvalidTransition(reason) => formatter.write_str(reason),
            Self::CounterOverflow => formatter.write_str("allocation counter overflow"),
            Self::InvalidEvidence => {
                formatter.write_str("evidence does not match current allocation state")
            }
        }
    }
}

impl std::error::Error for Error {}

/// Validate one proposed operation against the exact state the caller read.
pub fn validate_transition(
    state: &AllocationState,
    expected: &Expected,
    change: &Change,
) -> Result<ValidatedChange, Error> {
    validate_state(state)?;
    if state.scope != expected.scope
        || state.revision != expected.revision
        || state.term != expected.term
        || state.generation != expected.generation
    {
        return Err(Error::StaleExpected);
    }
    let mut next = state.clone();
    next.revision = RecordRevision(
        state
            .revision
            .0
            .checked_add(1)
            .ok_or(Error::CounterOverflow)?,
    );
    let membership_changed = match change {
        Change::Bootstrap { binding, evidence } => {
            let selected_store = state.copies.get(&binding.allocation);
            let only_recovering_copies = state
                .copies
                .keys()
                .all(|allocation| state.recovering.contains(allocation));
            let selected_store_matches = match selected_store {
                Some(existing) => {
                    existing == binding && state.recovering.contains(&binding.allocation)
                }
                None => state.copies.is_empty(),
            };
            if state.phase != Phase::Unassigned
                || state.primary.is_some()
                || !state.protected.is_empty()
                || !state.retired.is_empty()
                || !only_recovering_copies
                || !selected_store_matches
                || state.copies.iter().any(|(allocation, existing)| {
                    allocation != &binding.allocation && existing.store_uuid == binding.store_uuid
                })
            {
                return Err(Error::InvalidTransition(
                    "bootstrap requires an unassigned scope and a fresh, matching store binding",
                ));
            }
            validate_bootstrap_evidence(state, evidence, binding)?;
            next.copies
                .insert(binding.allocation.clone(), binding.clone());
            next.recovering.remove(&binding.allocation);
            next.protected.insert(binding.allocation.clone());
            next.primary = Some(binding.allocation.clone());
            next.term = AssignmentTerm(state.term.0.checked_add(1).ok_or(Error::CounterOverflow)?);
            next.phase = Phase::Preparing;
            true
        }
        Change::AddRecovering(binding) => {
            let id = &binding.allocation;
            if state.copies.contains_key(id)
                || state.recovering.contains(id)
                || state.retired.contains(id)
                || state
                    .copies
                    .values()
                    .any(|existing| existing.store_uuid == binding.store_uuid)
            {
                return Err(Error::InvalidTransition("allocation already exists"));
            }
            next.copies.insert(id.clone(), binding.clone());
            next.recovering.insert(id.clone());
            true
        }
        Change::AllocateRecovering {
            store_uuid,
            node,
            session,
        } => {
            if store_uuid.is_empty()
                || state
                    .copies
                    .values()
                    .any(|existing| existing.store_uuid == *store_uuid)
            {
                return Err(Error::InvalidTransition(
                    "physical store is already allocated or has an invalid identity",
                ));
            }
            let observed_serial = state
                .copies
                .keys()
                .chain(state.retired.iter())
                .filter_map(|allocation| {
                    allocation
                        .as_str()
                        .strip_prefix("allocation-")
                        .and_then(|value| value.parse::<u64>().ok())
                })
                .max()
                .unwrap_or(0);
            next.allocation_serial = state
                .allocation_serial
                .max(observed_serial)
                .checked_add(1)
                .ok_or(Error::CounterOverflow)?;
            let allocation = AllocationId::new(format!("allocation-{}", next.allocation_serial))?;
            if state.copies.contains_key(&allocation) || state.retired.contains(&allocation) {
                return Err(Error::InvalidTransition(
                    "authoritative allocation serial collides with a live or retired identity",
                ));
            }
            let binding = StoreBinding::new(
                allocation.clone(),
                store_uuid.clone(),
                node.clone(),
                *session,
            )?;
            next.copies.insert(allocation.clone(), binding);
            next.recovering.insert(allocation);
            true
        }
        Change::BeginRecovery(id) => {
            if state.phase != Phase::Active
                || !state.copies.contains_key(id)
                || state.protected.contains(id)
                || !next.recovering.insert(id.clone())
            {
                return Err(Error::InvalidTransition(
                    "recovery requires an excluded live copy",
                ));
            }
            true
        }
        Change::Rebind(binding) => {
            let id = &binding.allocation;
            let old = state
                .copies
                .get(id)
                .ok_or(Error::InvalidTransition("unknown allocation"))?;
            if state.retired.contains(id)
                || old.store_uuid != binding.store_uuid
                || old.node != binding.node
                || old.session == binding.session
            {
                return Err(Error::InvalidTransition(
                    "session rebind must preserve the live allocation's store and node identity",
                ));
            }
            next.copies.insert(id.clone(), binding.clone());
            // Storage identity survives restart. Serving permission does not.
            if state.primary.as_ref() == Some(id) {
                next.revoked_primary = next.primary.take();
                next.phase = Phase::Unavailable;
                true
            } else {
                false
            }
        }
        Change::Exclude {
            requester,
            session,
            remove,
            evidence,
        } => {
            validate_evidence(
                state,
                evidence,
                requester,
                EvidenceDecision::ExclusionApproved,
            )?;
            if state.phase != Phase::Active || state.primary.as_ref() != Some(requester) {
                return Err(Error::InvalidTransition(
                    "only the active primary may exclude copies",
                ));
            }
            let owner = state.copies.get(requester).ok_or(Error::InvalidEvidence)?;
            if owner.session != *session || remove.is_empty() || remove.contains(requester) {
                return Err(Error::InvalidTransition(
                    "exclusion requester or removal set is invalid",
                ));
            }
            if !remove.is_subset(&state.protected) || remove.len() >= state.protected.len() {
                return Err(Error::InvalidTransition(
                    "exclusion must retain a nonempty protected set",
                ));
            }
            let resulting_protected: BTreeSet<_> =
                state.protected.difference(remove).cloned().collect();
            if evidence.resulting_protected != resulting_protected {
                return Err(Error::InvalidEvidence);
            }
            for id in remove {
                next.protected.remove(id);
            }
            true
        }
        Change::MarkUnavailable { owner, session } => {
            if !matches!(state.phase, Phase::Active | Phase::Preparing)
                || state.primary.as_ref() != Some(owner)
                || state
                    .copies
                    .get(owner)
                    .map_or(true, |binding| binding.session != *session)
            {
                return Err(Error::InvalidTransition(
                    "only the current owner session can mark an allocation unavailable",
                ));
            }
            next.revoked_primary = next.primary.take();
            next.phase = Phase::Unavailable;
            true
        }
        Change::Admit {
            allocation,
            evidence,
        } => {
            validate_evidence(
                state,
                evidence,
                allocation,
                EvidenceDecision::CatchUpComplete,
            )?;
            let mut resulting_protected = state.protected.clone();
            resulting_protected.insert(allocation.clone());
            if evidence.resulting_protected != resulting_protected {
                return Err(Error::InvalidEvidence);
            }
            if !state.recovering.contains(allocation) {
                return Err(Error::InvalidTransition(
                    "only a recovering allocation can be admitted",
                ));
            }
            let primary = state.primary.as_ref().ok_or(Error::InvalidEvidence)?;
            let primary_session = state
                .copies
                .get(primary)
                .ok_or(Error::InvalidEvidence)?
                .session;
            if state.phase != Phase::Active
                || evidence.approver.as_ref() != Some(primary)
                || evidence.approver_session != Some(primary_session)
            {
                return Err(Error::InvalidEvidence);
            }
            next.recovering.remove(allocation);
            next.protected.insert(allocation.clone());
            true
        }
        Change::Assign { allocation, proof } => {
            validate_evidence(
                state,
                &proof.evidence,
                allocation,
                EvidenceDecision::AssignmentSafe,
            )?;
            if proof.evidence.resulting_protected != proof.retained {
                return Err(Error::InvalidEvidence);
            }
            // Legacy Unavailable records lack predecessor identity. Fail closed.
            let predecessor = state
                .primary
                .as_ref()
                .or(state.revoked_primary.as_ref())
                .ok_or(Error::InvalidTransition("missing predecessor identity"))?;
            if predecessor != allocation && proof.retained.contains(predecessor) {
                return Err(Error::InvalidTransition(
                    "replacement cannot retain the former primary",
                ));
            }
            if !state.protected.contains(allocation)
                || !proof.retained.contains(allocation)
                || !proof.retained.is_subset(&state.protected)
            {
                return Err(Error::InvalidTransition(
                    "assignment must retain a protected candidate subset",
                ));
            }
            if proof.evidence.session
                != state
                    .copies
                    .get(allocation)
                    .ok_or(Error::InvalidEvidence)?
                    .session
            {
                return Err(Error::InvalidEvidence);
            }
            next.term = AssignmentTerm(state.term.0.checked_add(1).ok_or(Error::CounterOverflow)?);
            next.primary = Some(allocation.clone());
            next.revoked_primary = None;
            next.protected = proof.retained.clone();
            next.phase = Phase::Preparing;
            true
        }
        Change::Activate {
            allocation,
            evidence,
        } => {
            validate_evidence(state, evidence, allocation, EvidenceDecision::TermInstalled)?;
            if evidence.resulting_protected != state.protected {
                return Err(Error::InvalidEvidence);
            }
            if state.phase != Phase::Preparing || state.primary.as_ref() != Some(allocation) {
                return Err(Error::InvalidTransition(
                    "only the preparing owner can activate",
                ));
            }
            next.phase = Phase::Active;
            false
        }
        Change::RevisePreparing { retained, evidence } => {
            let owner = state.primary.as_ref().ok_or(Error::InvalidEvidence)?;
            validate_evidence(state, evidence, owner, EvidenceDecision::AssignmentSafe)?;
            if state.phase != Phase::Preparing
                || retained.is_empty()
                || !retained.contains(owner)
                || !retained.is_subset(&state.protected)
                || evidence.resulting_protected != *retained
                || evidence.session
                    != state
                        .copies
                        .get(owner)
                        .ok_or(Error::InvalidEvidence)?
                        .session
            {
                return Err(Error::InvalidEvidence);
            }
            next.protected = retained.clone();
            true
        }
        Change::Retire(allocation) => {
            if state.primary.as_ref() == Some(allocation)
                || state.protected.contains(allocation)
                || state.recovering.contains(allocation)
            {
                return Err(Error::InvalidTransition(
                    "only unprotected nonprimary allocations can retire",
                ));
            }
            if next.copies.remove(allocation).is_none() {
                return Err(Error::InvalidTransition("unknown allocation"));
            }
            next.retired.insert(allocation.clone());
            if let Some(serial) = allocation
                .as_str()
                .strip_prefix("allocation-")
                .and_then(|value| value.parse::<u64>().ok())
            {
                next.allocation_serial = next.allocation_serial.max(serial);
            }
            true
        }
    };
    if membership_changed {
        next.generation = MembershipGeneration(
            state
                .generation
                .0
                .checked_add(1)
                .ok_or(Error::CounterOverflow)?,
        );
    }
    validate_state(&next)?;
    Ok(ValidatedChange {
        next,
        membership_changed,
    })
}

fn validate_evidence(
    state: &AllocationState,
    evidence: &EvidenceRef,
    allocation: &AllocationId,
    decision: EvidenceDecision,
) -> Result<(), Error> {
    let binding = state.copies.get(allocation).ok_or(Error::InvalidEvidence)?;
    if evidence.scope != state.scope
        || evidence.revision != state.revision
        || evidence.term != state.term
        || evidence.generation != state.generation
        || &evidence.allocation != allocation
        || evidence.decision != decision
        || evidence.record.is_empty()
        || evidence.previous_protected != state.protected
        || evidence.store_uuid != binding.store_uuid
        || evidence.session != binding.session
    {
        return Err(Error::InvalidEvidence);
    }
    Ok(())
}

fn validate_bootstrap_evidence(
    state: &AllocationState,
    evidence: &EvidenceRef,
    binding: &StoreBinding,
) -> Result<(), Error> {
    if evidence.scope != state.scope
        || evidence.revision != state.revision
        || evidence.term != state.term
        || evidence.generation != state.generation
        || evidence.allocation != binding.allocation
        || evidence.store_uuid != binding.store_uuid
        || evidence.session != binding.session
        || evidence.decision != EvidenceDecision::FreshEmptyStore
        || !evidence.previous_protected.is_empty()
        || evidence.resulting_protected != BTreeSet::from([binding.allocation.clone()])
        || evidence.record.is_empty()
    {
        return Err(Error::InvalidEvidence);
    }
    Ok(())
}

fn validate_state(state: &AllocationState) -> Result<(), Error> {
    let copy_ids: BTreeSet<_> = state.copies.keys().cloned().collect();
    if state
        .copies
        .iter()
        .any(|(allocation, binding)| allocation != &binding.allocation)
        || !state.protected.is_subset(&copy_ids)
        || !state.recovering.is_subset(&copy_ids)
        || !state.protected.is_disjoint(&state.recovering)
        || !state.retired.is_disjoint(&copy_ids)
        || !state.retired.is_disjoint(&state.protected)
        || !state.retired.is_disjoint(&state.recovering)
    {
        return Err(Error::InvalidTransition(
            "allocation state has inconsistent membership",
        ));
    }
    match state.phase {
        Phase::Unassigned if state.primary.is_some() || !state.protected.is_empty() => Err(
            Error::InvalidTransition("unassigned state has an owner or protected copies"),
        ),
        Phase::Preparing | Phase::Active
            if state
                .primary
                .as_ref()
                .map_or(true, |primary| !state.protected.contains(primary)) =>
        {
            Err(Error::InvalidTransition(
                "assigned state has no protected primary",
            ))
        }
        Phase::Unavailable if state.primary.is_some() || state.protected.is_empty() => {
            Err(Error::InvalidTransition(
                "unavailable state must retain protected identity without a serving owner",
            ))
        }
        Phase::Unavailable => Ok(()),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope() -> Scope {
        Scope::new(
            "cluster-i1",
            ResourceId::new("resource").unwrap(),
            "resource-i1",
            PartitionId::new("shard1").unwrap(),
            "placement-sha256",
        )
        .unwrap()
    }

    fn id(value: &str) -> AllocationId {
        AllocationId::new(value).unwrap()
    }

    #[test]
    fn sequenced_change_id_rejects_ambiguous_wire_forms() {
        for malformed in ["issuer:1:", "issuer:1:nonce:extra", ":1:nonce"] {
            let change = ChangeId::new(malformed).expect("nonempty identity is constructible");
            assert!(change.sequence().is_none(), "{malformed}");
        }
        let valid = ChangeId::sequenced("issuer", 1, "nonce").unwrap();
        assert_eq!(valid.sequence(), Some(("issuer", 1)));
    }

    fn binding(value: &str, session: u64) -> StoreBinding {
        StoreBinding::new(
            id(value),
            format!("store-{value}"),
            InstanceId::new(format!("node-{value}")).unwrap(),
            SessionId::from_wire_value(session),
        )
        .unwrap()
    }

    fn expected(state: &AllocationState, value: &str) -> Expected {
        Expected {
            scope: state.scope.clone(),
            revision: state.revision,
            term: state.term,
            generation: state.generation,
            change: ChangeId::new(value).unwrap(),
        }
    }

    fn evidence(
        state: &AllocationState,
        allocation: &AllocationId,
        decision: EvidenceDecision,
    ) -> EvidenceRef {
        EvidenceRef::verified(
            state.scope.clone(),
            state.revision,
            state.term,
            state.generation,
            allocation.clone(),
            state.copies[allocation].store_uuid.clone(),
            state.copies[allocation].session,
            format!("round-{}", allocation.as_str()),
            decision,
            state.protected.clone(),
            if decision == EvidenceDecision::CatchUpComplete {
                let mut resulting = state.protected.clone();
                resulting.insert(allocation.clone());
                resulting
            } else {
                state.protected.clone()
            },
            if decision == EvidenceDecision::CatchUpComplete {
                state.primary.clone()
            } else {
                None
            },
            if decision == EvidenceDecision::CatchUpComplete {
                state
                    .primary
                    .as_ref()
                    .and_then(|primary| state.copies.get(primary))
                    .map(|binding| binding.session)
            } else {
                None
            },
            format!("evidence-{}", allocation.as_str()),
            RecordRevision::new(1),
        )
        .unwrap()
    }

    #[test]
    fn exclusion_is_atomic_and_cannot_remove_primary_or_last_protected_copy() {
        let mut state = AllocationState::unassigned(scope());
        for (id_str, session) in [("a", 1), ("b", 2), ("c", 3)] {
            let binding = binding(id_str, session);
            state.copies.insert(binding.allocation.clone(), binding);
            state.protected.insert(id(id_str));
        }
        state.primary = Some(id("a"));
        state.phase = Phase::Active;
        state.revision = RecordRevision::new(4);
        state.generation = MembershipGeneration::new(2);

        let accepted = validate_transition(
            &state,
            &expected(&state, "exclude-c"),
            &Change::Exclude {
                requester: id("a"),
                session: SessionId::from_wire_value(1),
                remove: BTreeSet::from([id("c")]),
                evidence: {
                    let mut evidence =
                        evidence(&state, &id("a"), EvidenceDecision::ExclusionApproved);
                    evidence.resulting_protected = BTreeSet::from([id("a"), id("b")]);
                    evidence
                },
            },
        )
        .unwrap();
        assert_eq!(accepted.next.protected, BTreeSet::from([id("a"), id("b")]));
        assert_eq!(accepted.next.generation.value(), 3);
        let excluded = accepted.next;
        let begin = Change::BeginRecovery(id("c"));
        assert!(validate_transition(&state, &expected(&state, "protected"), &begin).is_err());
        let recovering = validate_transition(&excluded, &expected(&excluded, "begin"), &begin)
            .unwrap()
            .next;
        assert!(!recovering.protected.contains(&id("c")));
        assert!(
            validate_transition(&recovering, &expected(&recovering, "duplicate"), &begin).is_err()
        );
        let restored = validate_transition(
            &recovering,
            &expected(&recovering, "admit"),
            &Change::Admit {
                allocation: id("c"),
                evidence: evidence(&recovering, &id("c"), EvidenceDecision::CatchUpComplete),
            },
        )
        .unwrap()
        .next;
        assert_eq!(restored.protected, state.protected);
        assert_eq!(restored.copies, state.copies);

        let rejected = validate_transition(
            &state,
            &expected(&state, "exclude-a"),
            &Change::Exclude {
                requester: id("a"),
                session: SessionId::from_wire_value(1),
                remove: BTreeSet::from([id("a"), id("b"), id("c")]),
                evidence: evidence(&state, &id("a"), EvidenceDecision::ExclusionApproved),
            },
        );
        assert!(matches!(rejected, Err(Error::InvalidTransition(_))));
    }

    #[test]
    fn stale_expectation_cannot_apply_to_newer_membership() {
        let state = AllocationState::unassigned(scope());
        let mut stale = expected(&state, "add-a");
        stale.revision = RecordRevision::new(1);
        assert_eq!(
            validate_transition(&state, &stale, &Change::AddRecovering(binding("a", 1))),
            Err(Error::StaleExpected)
        );
    }

    #[test]
    fn owner_loss_retains_protection_and_rejects_pre_loss_assignment_evidence() {
        let mut state = AllocationState::unassigned(scope());
        for (name, session) in [("a", 1), ("b", 2), ("c", 3)] {
            let copy = binding(name, session);
            state.protected.insert(copy.allocation.clone());
            state.copies.insert(copy.allocation.clone(), copy);
        }
        state.primary = Some(id("a"));
        state.phase = Phase::Active;
        state.revision = RecordRevision::new(10);
        state.term = AssignmentTerm::new(4);
        state.generation = MembershipGeneration::new(9);
        let stale_b_evidence = evidence(&state, &id("b"), EvidenceDecision::AssignmentSafe);

        let unavailable = validate_transition(
            &state,
            &expected(&state, "owner-lost"),
            &Change::MarkUnavailable {
                owner: id("a"),
                session: SessionId::from_wire_value(1),
            },
        )
        .unwrap()
        .next;
        assert_eq!(unavailable.phase, Phase::Unavailable);
        assert_eq!(unavailable.primary, None);
        assert_eq!(unavailable.protected, state.protected);
        assert_eq!(unavailable.generation.value(), 10);
        let bytes = serde_json::to_vec(&unavailable).unwrap();
        let reopened: AllocationState = serde_json::from_slice(&bytes).unwrap();
        for current in [&state, &unavailable, &reopened] {
            let mut proof = evidence(current, &id("b"), EvidenceDecision::AssignmentSafe);
            let assign = |proof| Change::Assign {
                allocation: id("b"),
                proof: AssignmentProof::verified(current.protected.clone(), proof),
            };
            assert_eq!(
                validate_transition(
                    current,
                    &expected(current, "retain-old"),
                    &assign(proof.clone())
                ),
                Err(Error::InvalidTransition(
                    "replacement cannot retain the former primary"
                ))
            );
            let retained = BTreeSet::from([id("b"), id("c")]);
            proof.resulting_protected = retained.clone();
            let promoted = validate_transition(
                current,
                &expected(current, "replace"),
                &Change::Assign {
                    allocation: id("b"),
                    proof: AssignmentProof::verified(retained.clone(), proof),
                },
            )
            .unwrap()
            .next;
            assert_eq!(promoted.protected, retained);
            assert_eq!(promoted.revoked_primary, None);
        }

        assert_eq!(
            validate_transition(
                &unavailable,
                &expected(&unavailable, "stale-promotion"),
                &Change::Assign {
                    allocation: id("b"),
                    proof: AssignmentProof::verified(BTreeSet::from([id("b")]), stale_b_evidence,),
                },
            ),
            Err(Error::InvalidEvidence)
        );
    }

    #[test]
    fn preparing_primary_can_revise_membership_after_another_copy_is_lost() {
        let mut state = AllocationState::unassigned(scope());
        for (name, session) in [("a", 1), ("b", 2)] {
            let copy = binding(name, session);
            state.protected.insert(copy.allocation.clone());
            state.copies.insert(copy.allocation.clone(), copy);
        }
        state.primary = Some(id("a"));
        state.phase = Phase::Preparing;
        state.revision = RecordRevision::new(10);
        state.term = AssignmentTerm::new(4);
        state.generation = MembershipGeneration::new(9);
        let retained = BTreeSet::from([id("a")]);
        let mut proof = evidence(&state, &id("a"), EvidenceDecision::AssignmentSafe);
        proof.resulting_protected = retained.clone();
        let revised = validate_transition(
            &state,
            &expected(&state, "revise-preparing"),
            &Change::RevisePreparing {
                retained: retained.clone(),
                evidence: proof.clone(),
            },
        )
        .unwrap()
        .next;
        assert_eq!(revised.phase, Phase::Preparing);
        assert_eq!(revised.primary, Some(id("a")));
        assert_eq!(revised.protected, retained);
        assert_eq!(revised.generation.value(), 10);

        proof.resulting_protected.clear();
        assert_eq!(
            validate_transition(
                &state,
                &expected(&state, "drop-owner"),
                &Change::RevisePreparing {
                    retained: BTreeSet::new(),
                    evidence: proof,
                },
            ),
            Err(Error::InvalidEvidence)
        );
    }

    #[test]
    fn retired_allocation_identity_cannot_be_reused() {
        let mut state = AllocationState::unassigned(scope());
        let primary = binding("primary", 1);
        let retired = binding("retired", 2);
        state.primary = Some(primary.allocation.clone());
        state.protected.insert(primary.allocation.clone());
        state.copies.insert(primary.allocation.clone(), primary);
        state.copies.insert(retired.allocation.clone(), retired);
        state.phase = Phase::Active;
        let retired_state = validate_transition(
            &state,
            &expected(&state, "retire-copy"),
            &Change::Retire(id("retired")),
        )
        .unwrap()
        .next;
        assert!(retired_state.retired.contains(&id("retired")));
        assert!(matches!(
            validate_transition(
                &retired_state,
                &expected(&retired_state, "reuse-copy"),
                &Change::AddRecovering(binding("retired", 3)),
            ),
            Err(Error::InvalidTransition(_))
        ));
    }

    #[test]
    fn recovery_requires_matching_evidence_then_assignment_stays_preparing_until_activation() {
        let mut state = AllocationState::unassigned(scope());
        let primary = binding("primary", 1);
        let recovering = binding("copy", 2);
        state.primary = Some(primary.allocation.clone());
        state.phase = Phase::Active;
        state.protected.insert(primary.allocation.clone());
        state.copies.insert(primary.allocation.clone(), primary);
        state.recovering.insert(recovering.allocation.clone());
        state
            .copies
            .insert(recovering.allocation.clone(), recovering);
        state.revision = RecordRevision::new(8);
        state.term = AssignmentTerm::new(3);
        state.generation = MembershipGeneration::new(5);

        let mut self_approved = evidence(&state, &id("copy"), EvidenceDecision::CatchUpComplete);
        self_approved.approver = None;
        self_approved.approver_session = None;
        assert_eq!(
            validate_transition(
                &state,
                &expected(&state, "self-approved-admission"),
                &Change::Admit {
                    allocation: id("copy"),
                    evidence: self_approved,
                },
            ),
            Err(Error::InvalidEvidence),
            "a recovering allocation cannot approve its own admission",
        );

        let admitted = validate_transition(
            &state,
            &expected(&state, "admit-copy"),
            &Change::Admit {
                allocation: id("copy"),
                evidence: evidence(&state, &id("copy"), EvidenceDecision::CatchUpComplete),
            },
        )
        .unwrap()
        .next;
        assert_eq!(admitted.phase, Phase::Active);
        assert_eq!(admitted.generation.value(), 6);

        let mut assignment_evidence =
            evidence(&admitted, &id("copy"), EvidenceDecision::AssignmentSafe);
        assignment_evidence.resulting_protected = BTreeSet::from([id("copy")]);
        let assigned = validate_transition(
            &admitted,
            &expected(&admitted, "assign-copy"),
            &Change::Assign {
                allocation: id("copy"),
                proof: AssignmentProof::verified(BTreeSet::from([id("copy")]), assignment_evidence),
            },
        )
        .unwrap()
        .next;
        assert_eq!(assigned.phase, Phase::Preparing);
        assert_eq!(assigned.term.value(), 4);

        let active = validate_transition(
            &assigned,
            &expected(&assigned, "activate-copy"),
            &Change::Activate {
                allocation: id("copy"),
                evidence: evidence(&assigned, &id("copy"), EvidenceDecision::TermInstalled),
            },
        )
        .unwrap()
        .next;
        assert_eq!(active.phase, Phase::Active);
        assert_eq!(active.generation.value(), 7);
    }

    #[test]
    fn assignment_evidence_must_bind_the_exact_resulting_protected_set() {
        let mut state = AllocationState::unassigned(scope());
        let primary = binding("primary", 1);
        let candidate = binding("candidate", 2);
        state.primary = Some(primary.allocation.clone());
        state.phase = Phase::Active;
        state.protected =
            BTreeSet::from([primary.allocation.clone(), candidate.allocation.clone()]);
        state.copies.insert(primary.allocation.clone(), primary);
        state.copies.insert(candidate.allocation.clone(), candidate);
        state.revision = RecordRevision::new(8);
        state.term = AssignmentTerm::new(3);
        state.generation = MembershipGeneration::new(5);

        // This evidence names the current protected set, while the proposed
        // assignment silently removes the old primary from that set.
        let old_set_only = evidence(&state, &id("candidate"), EvidenceDecision::AssignmentSafe);
        assert_eq!(
            validate_transition(
                &state,
                &expected(&state, "subset-without-result-proof"),
                &Change::Assign {
                    allocation: id("candidate"),
                    proof: AssignmentProof::verified(
                        BTreeSet::from([id("candidate")]),
                        old_set_only
                    ),
                },
            ),
            Err(Error::InvalidEvidence),
            "assignment must reject evidence that does not bind the exact resulting protected set",
        );
    }

    #[test]
    fn one_physical_store_cannot_be_bound_to_two_allocation_ids() {
        let mut state = AllocationState::unassigned(scope());
        let primary = binding("primary", 1);
        state.primary = Some(primary.allocation.clone());
        state.phase = Phase::Active;
        state.protected.insert(primary.allocation.clone());
        state
            .copies
            .insert(primary.allocation.clone(), primary.clone());
        let replacement_identity = StoreBinding::new(
            id("replacement-allocation"),
            primary.store_uuid,
            InstanceId::new("node-replacement").unwrap(),
            SessionId::from_wire_value(2),
        )
        .unwrap();

        assert!(
            validate_transition(
                &state,
                &expected(&state, "duplicate-physical-store"),
                &Change::AddRecovering(replacement_identity),
            )
            .is_err(),
            "a store UUID cannot be rebound under a second allocation identity",
        );
    }

    #[test]
    fn primary_rebind_requires_new_assignment_and_activation() {
        for phase in [Phase::Active, Phase::Preparing] {
            let mut state = AllocationState::unassigned(scope());
            state.phase = phase;
            state.primary = Some(id("a"));
            state.protected.insert(id("a"));
            state.copies.insert(id("a"), binding("a", 1));
            state.term = AssignmentTerm::new(9);
            let lost = validate_transition(
                &state,
                &expected(&state, "restart"),
                &Change::Rebind(binding("a", 2)),
            )
            .unwrap()
            .next;
            assert_eq!(lost.phase, Phase::Unavailable);
            assert_eq!(lost.primary, None);
            assert_eq!(lost.revoked_primary, Some(id("a")));
            assert_eq!(lost.generation.value(), 1);
            let activate = |s: &AllocationState| Change::Activate {
                allocation: id("a"),
                evidence: evidence(s, &id("a"), EvidenceDecision::TermInstalled),
            };
            assert!(
                validate_transition(&lost, &expected(&lost, "early"), &activate(&lost)).is_err()
            );
            let preparing = validate_transition(
                &lost,
                &expected(&lost, "assign"),
                &Change::Assign {
                    allocation: id("a"),
                    proof: AssignmentProof::verified(
                        lost.protected.clone(),
                        evidence(&lost, &id("a"), EvidenceDecision::AssignmentSafe),
                    ),
                },
            )
            .unwrap()
            .next;
            assert_eq!(preparing.term.value(), 10);
            assert_eq!(preparing.phase, Phase::Preparing);
            let active = validate_transition(
                &preparing,
                &expected(&preparing, "activate"),
                &activate(&preparing),
            )
            .unwrap()
            .next;
            assert_eq!(active.phase, Phase::Active);
        }
    }

    #[test]
    fn intact_store_rebind_changes_session_without_changing_allocation_or_membership() {
        let mut state = AllocationState::unassigned(scope());
        let primary = binding("primary", 1);
        let copy = binding("copy", 2);
        state.primary = Some(primary.allocation.clone());
        state.phase = Phase::Active;
        state.protected = BTreeSet::from([primary.allocation.clone(), copy.allocation.clone()]);
        state.copies.insert(primary.allocation.clone(), primary);
        state.copies.insert(copy.allocation.clone(), copy.clone());
        state.term = AssignmentTerm::new(9);
        state.generation = MembershipGeneration::new(12);

        let rebound = StoreBinding::new(
            copy.allocation.clone(),
            copy.store_uuid.clone(),
            copy.node.clone(),
            SessionId::from_wire_value(77),
        )
        .unwrap();
        let next = validate_transition(
            &state,
            &expected(&state, "rebind-copy-session"),
            &Change::Rebind(rebound),
        )
        .expect("the same intact store may bind to a new live session");

        assert_eq!(
            next.next.copies[&id("copy")].session,
            SessionId::from_wire_value(77)
        );
        assert_eq!(next.next.copies[&id("copy")].store_uuid, copy.store_uuid);
        assert_eq!(next.next.protected, state.protected);
        assert_eq!(next.next.generation, state.generation);
        assert!(!next.membership_changed);

        let replacement_store = StoreBinding::new(
            copy.allocation.clone(),
            "different-disk",
            copy.node,
            SessionId::from_wire_value(78),
        )
        .unwrap();
        assert!(validate_transition(
            &state,
            &expected(&state, "replace-disk-by-rebind"),
            &Change::Rebind(replacement_store),
        )
        .is_err());
    }

    #[test]
    fn bootstrap_requires_one_use_fresh_store_evidence_and_starts_preparing() {
        let state = AllocationState::unassigned(scope());
        let first = binding("first", 8);
        let evidence = EvidenceRef::verified(
            state.scope.clone(),
            state.revision,
            state.term,
            state.generation,
            first.allocation.clone(),
            first.store_uuid.clone(),
            first.session,
            "genesis-round".into(),
            EvidenceDecision::FreshEmptyStore,
            BTreeSet::new(),
            BTreeSet::from([first.allocation.clone()]),
            None,
            None,
            "fresh-proof".into(),
            RecordRevision::new(1),
        )
        .unwrap();
        let next = validate_transition(
            &state,
            &expected(&state, "bootstrap-first"),
            &Change::Bootstrap {
                binding: first,
                evidence,
            },
        )
        .unwrap()
        .next;
        assert_eq!(next.phase, Phase::Preparing);
        assert_eq!(next.term.value(), 1);
        assert_eq!(next.generation.value(), 1);
        assert_eq!(next.protected, BTreeSet::from([id("first")]));
    }

    #[test]
    fn bootstrap_promotes_an_exact_recovering_store_without_protecting_other_copies() {
        let initial = AllocationState::unassigned(scope());
        let first = binding("first", 8);
        let other = binding("other", 9);
        let mut state = validate_transition(
            &initial,
            &expected(&initial, "register-first-recovery"),
            &Change::AddRecovering(first.clone()),
        )
        .unwrap()
        .next;
        state = validate_transition(
            &state,
            &expected(&state, "register-other-recovery"),
            &Change::AddRecovering(other.clone()),
        )
        .unwrap()
        .next;
        let evidence = EvidenceRef::verified(
            state.scope.clone(),
            state.revision,
            state.term,
            state.generation,
            first.allocation.clone(),
            first.store_uuid.clone(),
            first.session,
            "genesis-round".into(),
            EvidenceDecision::FreshEmptyStore,
            BTreeSet::new(),
            BTreeSet::from([first.allocation.clone()]),
            None,
            None,
            "fresh-first-store-proof".into(),
            RecordRevision::new(10),
        )
        .unwrap();

        let next = validate_transition(
            &state,
            &expected(&state, "bootstrap-first-recovery"),
            &Change::Bootstrap {
                binding: first.clone(),
                evidence,
            },
        )
        .unwrap()
        .next;
        assert_eq!(next.phase, Phase::Preparing);
        assert_eq!(next.primary, Some(first.allocation.clone()));
        assert_eq!(next.protected, BTreeSet::from([first.allocation.clone()]));
        assert_eq!(next.recovering, BTreeSet::from([other.allocation]));
    }

    #[test]
    fn counter_overflow_fails_closed() {
        let mut state = AllocationState::unassigned(scope());
        state.revision = RecordRevision::new(u64::MAX);
        assert_eq!(
            validate_transition(
                &state,
                &expected(&state, "overflow"),
                &Change::AddRecovering(binding("copy", 9)),
            ),
            Err(Error::CounterOverflow)
        );
    }

    #[test]
    fn authoritative_allocation_serial_skips_retired_ids_and_fails_on_overflow() {
        let mut state = AllocationState::unassigned(scope());
        state.retired.insert(id("allocation-8"));
        let allocated = validate_transition(
            &state,
            &expected(&state, "allocate-next"),
            &Change::AllocateRecovering {
                store_uuid: String::from("new-store"),
                node: InstanceId::new("new-node").unwrap(),
                session: SessionId::from_wire_value(22),
            },
        )
        .unwrap();
        assert!(allocated.next.copies.contains_key(&id("allocation-9")));
        assert_eq!(allocated.next.allocation_serial, 9);

        let mut exhausted = AllocationState::unassigned(scope());
        exhausted.allocation_serial = u64::MAX;
        assert_eq!(
            validate_transition(
                &exhausted,
                &expected(&exhausted, "allocation-serial-overflow"),
                &Change::AllocateRecovering {
                    store_uuid: String::from("another-store"),
                    node: InstanceId::new("another-node").unwrap(),
                    session: SessionId::from_wire_value(23),
                },
            ),
            Err(Error::CounterOverflow)
        );
    }

    #[test]
    fn coordination_v1_allocation_fixtures_execute_real_transition_validation() {
        use serde_json::Value;
        use std::fs;

        let root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/coordination-v1");
        let manifest: Value =
            serde_json::from_slice(&fs::read(root.join("manifest.json")).unwrap()).unwrap();
        for entry in manifest["cases"].as_array().unwrap() {
            let operation = entry["operation"].as_str().unwrap();
            if !matches!(operation, "assignment" | "exclusion" | "readmission") {
                continue;
            }
            let file = entry["file"].as_str().unwrap();
            let fixture: Value =
                serde_json::from_slice(&fs::read(root.join(file)).unwrap()).unwrap();
            let initial = &fixture["initial_state"];
            let event = &fixture["events"][0];
            let mut state = AllocationState::unassigned(scope());
            state.revision =
                RecordRevision::new(initial["revision"].as_str().unwrap().parse().unwrap());
            state.term =
                AssignmentTerm::new(initial["term"].as_str().unwrap_or("0").parse().unwrap());
            state.generation =
                MembershipGeneration::new(initial["generation"].as_str().unwrap().parse().unwrap());
            state.phase = Phase::Active;
            state.primary = initial["primary"].as_str().map(id);
            for field in ["protected", "recovering"] {
                if let Some(items) = initial[field].as_array() {
                    let destination = if field == "protected" {
                        &mut state.protected
                    } else {
                        &mut state.recovering
                    };
                    for item in items {
                        destination.insert(id(item.as_str().unwrap()));
                    }
                }
            }
            let mut binding_ids = state.protected.clone();
            binding_ids.extend(state.recovering.iter().cloned());
            if let Some(primary) = &state.primary {
                binding_ids.insert(primary.clone());
            }
            if operation == "assignment" {
                binding_ids.insert(id(event["candidate"].as_str().unwrap()));
            }
            for (index, allocation) in binding_ids.iter().enumerate() {
                let copy = StoreBinding::new(
                    allocation.clone(),
                    format!("store-{}", allocation.as_str()),
                    InstanceId::new(format!("node-{}", allocation.as_str())).unwrap(),
                    SessionId::from_wire_value(index as u64 + 1),
                )
                .unwrap();
                state.copies.insert(allocation.clone(), copy);
            }
            let expected = Expected {
                scope: state.scope.clone(),
                revision: RecordRevision::new(
                    event["expected_revision"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap(),
                ),
                term: state.term,
                generation: state.generation,
                change: ChangeId::new(event["change_id"].as_str().unwrap()).unwrap(),
            };
            let change = match operation {
                "assignment" => {
                    let allocation = id(event["candidate"].as_str().unwrap());
                    let retained: BTreeSet<_> = fixture["expected"]["protected"]
                        .as_array()
                        .map(|items| {
                            items
                                .iter()
                                .map(|item| id(item.as_str().unwrap()))
                                .collect()
                        })
                        .unwrap_or_else(|| state.protected.clone());
                    let mut proof = evidence(&state, &allocation, EvidenceDecision::AssignmentSafe);
                    proof.resulting_protected = retained.clone();
                    Change::Assign {
                        allocation,
                        proof: AssignmentProof::verified(retained, proof),
                    }
                }
                "exclusion" => {
                    let remove: BTreeSet<_> = event["remove"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|item| id(item.as_str().unwrap()))
                        .collect();
                    let requester = event["requester"]
                        .as_str()
                        .map(id)
                        .or_else(|| state.primary.clone())
                        .unwrap();
                    let mut proof =
                        evidence(&state, &requester, EvidenceDecision::ExclusionApproved);
                    proof.resulting_protected =
                        state.protected.difference(&remove).cloned().collect();
                    let session = state.copies[&requester].session;
                    Change::Exclude {
                        requester,
                        session,
                        remove,
                        evidence: proof,
                    }
                }
                "readmission" => Change::Admit {
                    allocation: id(event["allocation"].as_str().unwrap()),
                    evidence: evidence(
                        &state,
                        &id(event["allocation"].as_str().unwrap()),
                        EvidenceDecision::CatchUpComplete,
                    ),
                },
                _ => unreachable!(),
            };
            let result = validate_transition(&state, &expected, &change);
            if fixture["expected"]["outcome"] == "accepted" {
                let next = result.expect(file);
                assert_eq!(
                    next.next.revision.value(),
                    fixture["expected"]["revision"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                    "{file}"
                );
                assert_eq!(
                    next.next.generation.value(),
                    fixture["expected"]["generation"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                    "{file}"
                );
                let expected_protected: BTreeSet<_> = fixture["expected"]["protected"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|item| id(item.as_str().unwrap()))
                    .collect();
                assert_eq!(next.next.protected, expected_protected, "{file}");
                if let Some(term) = fixture["expected"]["term"].as_str() {
                    assert_eq!(
                        next.next.term.value(),
                        term.parse::<u64>().unwrap(),
                        "{file}"
                    );
                }
                if let Some(primary) = fixture["expected"]["primary"].as_str() {
                    assert_eq!(next.next.primary, Some(id(primary)), "{file}");
                }
                let final_state = &fixture["final_state"];
                assert_eq!(
                    next.next.revision.value(),
                    final_state["revision"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                    "{file}: final revision",
                );
                if let Some(items) = final_state["protected"].as_array() {
                    let final_protected: BTreeSet<_> = items
                        .iter()
                        .map(|item| id(item.as_str().unwrap()))
                        .collect();
                    assert_eq!(
                        next.next.protected, final_protected,
                        "{file}: final protected"
                    );
                }
                if let Some(items) = final_state["recovering"].as_array() {
                    let final_recovering: BTreeSet<_> = items
                        .iter()
                        .map(|item| id(item.as_str().unwrap()))
                        .collect();
                    assert_eq!(
                        next.next.recovering, final_recovering,
                        "{file}: final recovering",
                    );
                }
                if let Some(phase) = final_state["phase"].as_str() {
                    let expected_phase = match phase {
                        "preparing" => Phase::Preparing,
                        "active" => Phase::Active,
                        "unavailable" => Phase::Unavailable,
                        "unassigned" => Phase::Unassigned,
                        other => panic!("{file}: unknown fixture phase {other}"),
                    };
                    assert_eq!(next.next.phase, expected_phase, "{file}: final phase");
                }
            } else {
                let expected_error = match fixture["expected"]["reason"].as_str().unwrap() {
                    "revision_conflict"
                    | "stale_owner_or_revision"
                    | "stale_evidence_or_revision" => Error::StaleExpected,
                    reason => panic!("{file}: unsupported expected rejection {reason}"),
                };
                assert_eq!(
                    result.unwrap_err(),
                    expected_error,
                    "negative control {file}"
                );
                assert_eq!(
                    state.revision.value(),
                    initial["revision"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap(),
                    "{file}"
                );
                assert_eq!(
                    state.protected.len(),
                    initial["protected"].as_array().unwrap().len(),
                    "{file}"
                );
            }
        }
    }
}
