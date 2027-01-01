//! ZooKeeper adapters for provider-neutral allocation state and commits.

use super::{
    encode_segment, ClaimWitness, EpochRecord, GuardRecord, RegistrationRecord, WitnessRecord,
    ZookeeperCoordination,
};
use crate::coordination::allocation::{
    AllocationAuthority, AllocationCommitPlan, AllocationFuture, AllocationReader,
    AllocationRuntimeAuthority, AllocationState, AssignmentProof, AuthorityError, Change,
    ChangeId, CommittedChange, EvidenceChange, EvidenceDecision, EvidenceEnvelope, EvidenceRef,
    Expected, Invalidation, RecordRevision, Resolution, Scope, StoreBinding,
    TrustedEvidenceVerifier,
};
use crate::coordination::partition::EpochClaim;
use crate::model::{InstanceId, ResourceId, SessionId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use super::Stat;

const ALLOCATION_ROOT: &str = "allocation-v1";
const CHANGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

const OUTCOME_WINDOW: u64 = 32;
const CONTROLLER_ASSIGNED_VALUE: &[u8] = br#""controller_assigned""#;

fn evidence_expired(envelope: &EvidenceEnvelope) -> bool {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis().min(u64::MAX as u128) as u64);
    envelope.expires_at_unix_ms() <= now
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
struct OutcomeWatermark {
    highest: u64,
    retired_through: u64,
    #[serde(default)]
    window: u64,
}

#[derive(Deserialize, Serialize)]
struct ZooKeeperReceipt {
    receipt: CommittedChange,
    state_revision: u64,
}

fn parent_path(path: &str) -> &str {
    path.rsplit_once('/')
        .map(|(parent, _)| parent)
        .unwrap_or(path)
}

fn claim_matches_scope(claim: &EpochClaim, scope: &Scope) -> bool {
    let claim_scope = claim.scope();
    claim_scope.cluster_incarnation() == scope.cluster_incarnation()
        && claim_scope.resource() == scope.resource()
        && claim_scope.resource_incarnation() == scope.resource_incarnation()
        && claim_scope.partition() == scope.partition()
        && claim_scope.configuration_digest() == scope.placement_digest()
}

/// ZooKeeper allocation authority fenced by one participant-election claim.
pub struct ZookeeperAllocationAuthority {
    coordination: Arc<ZookeeperCoordination>,
    fence: ZookeeperAllocationFence,
    evidence_verifier: Option<Arc<dyn TrustedEvidenceVerifier>>,
}

/// A ZooKeeper controller claim that can be version-checked inside a write
/// transaction. The claim must have been acquired on the same client session.
pub struct ZookeeperAllocationFence {
    claim: EpochClaim,
}

impl ZookeeperAllocationFence {
    pub fn new(
        coordination: &ZookeeperCoordination,
        claim: EpochClaim,
    ) -> Result<Self, AuthorityError> {
        let generation = coordination
            .check_connected()
            .map_err(|_| AuthorityError::Unavailable)?;
        if claim.session_generation != generation
            || claim.session_identity != coordination.client.session_id().0.to_string()
        {
            return Err(AuthorityError::StaleExpected);
        }
        Ok(Self { claim })
    }

    pub fn claim(&self) -> &EpochClaim {
        &self.claim
    }

    /// Check whether the claim still names the current fenced controller.
    pub async fn is_current(
        &self,
        coordination: &ZookeeperCoordination,
    ) -> Result<bool, AuthorityError> {
        match self.check_versions(coordination).await {
            Ok(_) => Ok(true),
            Err(AuthorityError::StaleExpected | AuthorityError::Conflict) => Ok(false),
            Err(error) => Err(error),
        }
    }

    async fn check_versions(
        &self,
        coordination: &ZookeeperCoordination,
    ) -> Result<Vec<(String, i32)>, AuthorityError> {
        let generation = coordination
            .check_connected()
            .map_err(|_| AuthorityError::Unavailable)?;
        if generation != self.claim.session_generation
            || self.claim.session_identity != coordination.client.session_id().0.to_string()
        {
            return Err(AuthorityError::StaleExpected);
        }
        let paths = coordination.scope_paths(&self.claim.scope);
        let (descriptor_data, descriptor_stat) = coordination
            .client
            .get_data(&paths.descriptor)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let (guard_data, guard_stat) = coordination
            .client
            .get_data(&paths.guard)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let guard: GuardRecord = serde_json::from_slice(&guard_data)
            .map_err(|_| AuthorityError::Conflict)?;
        if descriptor_stat.ephemeral_owner != 0
            || descriptor_data != self.claim.scope.configuration_digest().as_bytes()
            || guard_stat.ephemeral_owner != 0
            || !guard.active
            || guard.generation == 0
            || guard.configuration_digest != self.claim.scope.configuration_digest()
        {
            return Err(AuthorityError::StaleExpected);
        }

        let (epoch_data, epoch_stat) = coordination
            .client
            .get_data(&paths.epoch)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let epoch: EpochRecord = serde_json::from_slice(&epoch_data)
            .map_err(|_| AuthorityError::Conflict)?;
        let session = self.claim.session_identity.as_str();
        let candidate_path = epoch
            .candidate_path
            .as_deref()
            .ok_or(AuthorityError::StaleExpected)?;
        if epoch_stat.ephemeral_owner != 0
            || epoch.epoch != self.claim.epoch
            || epoch.owner.as_deref() != Some(self.claim.process.as_str())
            || epoch.session_identity.as_deref() != Some(session)
            || epoch.connection_generation != self.claim.session_generation
            || epoch.round.as_deref() != Some(self.claim.round.as_str())
            || epoch.claim_witness.as_deref() != Some(self.claim.claim_witness.as_str())
        {
            return Err(AuthorityError::StaleExpected);
        }

        let (claim_data, claim_stat) = coordination
            .client
            .get_data(&self.claim.claim_witness)
            .await
            .map_err(|_| AuthorityError::StaleExpected)?;
        let witness: ClaimWitness = serde_json::from_slice(&claim_data)
            .map_err(|_| AuthorityError::Conflict)?;
        if claim_stat.ephemeral_owner.to_string() != session
            || witness.epoch != self.claim.epoch
            || witness.process != self.claim.process.as_str()
            || witness.session_identity != session
            || witness.connection_generation != self.claim.session_generation
            || witness.round != self.claim.round.as_str()
            || witness.candidate_path != candidate_path
        {
            return Err(AuthorityError::StaleExpected);
        }

        let (candidate_data, candidate_stat) = coordination
            .client
            .get_data(candidate_path)
            .await
            .map_err(|_| AuthorityError::StaleExpected)?;
        let candidate: super::CandidateRecord = serde_json::from_slice(&candidate_data)
            .map_err(|_| AuthorityError::Conflict)?;
        if candidate_stat.ephemeral_owner.to_string() != session
            || candidate.process != self.claim.process.as_str()
            || candidate.session_identity != session
            || candidate.connection_generation != self.claim.session_generation
        {
            return Err(AuthorityError::StaleExpected);
        }
        let (registration_data, registration_stat) = coordination
            .client
            .get_data(&candidate.witness)
            .await
            .map_err(|_| AuthorityError::StaleExpected)?;
        let registration_witness: WitnessRecord = serde_json::from_slice(&registration_data)
            .map_err(|_| AuthorityError::Conflict)?;
        let slot_path = ZookeeperCoordination::slot_path(&paths, candidate.slot_rank);
        let (slot_data, slot_stat) = coordination
            .client
            .get_data(&slot_path)
            .await
            .map_err(|_| AuthorityError::StaleExpected)?;
        let slot: RegistrationRecord =
            serde_json::from_slice(&slot_data).map_err(|_| AuthorityError::Conflict)?;
        if registration_stat.ephemeral_owner.to_string() != session
            || registration_witness.process != candidate.process
            || registration_witness.session_identity != session
            || registration_witness.connection_generation != self.claim.session_generation
            || slot_stat.ephemeral_owner.to_string() != session
            || slot.process != candidate.process
            || slot.session_identity != session
            || slot.connection_generation != self.claim.session_generation
            || slot.witness != candidate.witness
        {
            return Err(AuthorityError::StaleExpected);
        }
        Ok(vec![
            (paths.descriptor, descriptor_stat.version),
            (paths.guard, guard_stat.version),
            (paths.epoch, epoch_stat.version),
            (self.claim.claim_witness.clone(), claim_stat.version),
            (candidate_path.to_owned(), candidate_stat.version),
            (candidate.witness, registration_stat.version),
            (slot_path, slot_stat.version),
        ])
    }
}

impl ZookeeperAllocationAuthority {
    /// Construct an allocation writer from a current controller claim owned by
    /// the ZooKeeper client session in `coordination`.
    pub fn new(
        coordination: Arc<ZookeeperCoordination>,
        claim: EpochClaim,
    ) -> Result<Self, AuthorityError> {
        let fence = ZookeeperAllocationFence::new(&coordination, claim)?;
        Ok(Self {
            coordination,
            fence,
            evidence_verifier: None,
        })
    }

    /// Configure the framework verifier for evidence-bearing allocation changes.
    pub fn with_evidence_verifier(
        mut self,
        verifier: Arc<dyn TrustedEvidenceVerifier>,
    ) -> Result<Self, AuthorityError> {
        if verifier.issuer().is_empty() {
            return Err(AuthorityError::InvalidEvidence);
        }
        self.evidence_verifier = Some(verifier);
        Ok(self)
    }

    fn evidence_path(&self, scope: &Scope, record: &str) -> String {
        format!(
            "{}/{}/evidence/{}/{}/{}/{}/{}/{}",
            self.coordination.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(record),
        )
    }

    async fn persist_evidence(
        &self,
        scope: &Scope,
        envelope: &EvidenceEnvelope,
    ) -> Result<RecordRevision, AuthorityError> {
        let path = self.evidence_path(scope, envelope.record());
        self.coordination
            .ensure_directory(parent_path(&path))
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let bytes = serde_json::to_vec(envelope).map_err(|_| AuthorityError::InvalidEvidence)?;
        if let Some((existing, stat)) = self
            .coordination
            .get_data_if_present(&path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
        {
            if stat.ephemeral_owner != 0 || existing != bytes {
                return Err(AuthorityError::Conflict);
            }
            return (stat.version as u64)
                .checked_add(1)
                .map(RecordRevision::new)
                .ok_or(AuthorityError::Unavailable);
        }
        let claim_checks = self.fence.check_versions(&self.coordination).await?;
        let mut multi = self.coordination.client.new_multi_writer();
        for (check_path, version) in claim_checks {
            multi
                .add_check_version(&check_path, version)
                .map_err(|_| AuthorityError::Unavailable)?;
        }
        multi
            .add_create(
                &path,
                &bytes,
                &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
            )
            .map_err(|_| AuthorityError::Unavailable)?;
        match multi.commit().await {
            Ok(_) => Ok(RecordRevision::new(1)),
            Err(error) => match error.into() {
                zookeeper_client::Error::NodeExists => {
                    match self
                        .coordination
                        .get_data_if_present(&path)
                        .await
                        .map_err(|_| AuthorityError::Unavailable)?
                    {
                        Some((existing, stat))
                            if stat.ephemeral_owner == 0 && existing == bytes =>
                        {
                            (stat.version as u64)
                                .checked_add(1)
                                .map(RecordRevision::new)
                                .ok_or(AuthorityError::Unavailable)
                        }
                        _ => Err(AuthorityError::Conflict),
                    }
                }
                _ => Err(AuthorityError::Unavailable),
            },
        }
    }

    /// Verify framework evidence and submit the corresponding fenced change.
    pub async fn submit_verified(
        &self,
        expected: Expected,
        requested: EvidenceChange,
        envelope: EvidenceEnvelope,
    ) -> Result<CommittedChange, AuthorityError> {
        let verifier = self
            .evidence_verifier
            .as_ref()
            .ok_or(AuthorityError::InvalidEvidence)?;
        if envelope.issuer() != verifier.issuer() {
            return Err(AuthorityError::InvalidEvidence);
        }
        let claims = verifier.verify(&envelope).await?;
        let (allocation, decision) = match &requested {
            EvidenceChange::Bootstrap(binding) => {
                (binding.allocation.clone(), EvidenceDecision::FreshEmptyStore)
            }
            EvidenceChange::Admit(allocation) => {
                (allocation.clone(), EvidenceDecision::CatchUpComplete)
            }
            EvidenceChange::Exclude { .. } => {
                (claims.allocation.clone(), EvidenceDecision::ExclusionApproved)
            }
            EvidenceChange::Assign { allocation, .. } => {
                (allocation.clone(), EvidenceDecision::AssignmentSafe)
            }
            EvidenceChange::RevisePreparing { .. } => {
                (claims.allocation.clone(), EvidenceDecision::AssignmentSafe)
            }
            EvidenceChange::Activate(allocation) => {
                (allocation.clone(), EvidenceDecision::TermInstalled)
            }
        };
        let previous_protected = claims.previous_protected.clone();
        let resulting_protected = match &requested {
            EvidenceChange::Bootstrap(binding) => {
                std::collections::BTreeSet::from([binding.allocation.clone()])
            }
            EvidenceChange::Admit(allocation) => {
                let mut protected = previous_protected.clone();
                protected.insert(allocation.clone());
                protected
            }
            EvidenceChange::Exclude { remove } => {
                if remove.is_empty()
                    || remove.contains(&claims.allocation)
                    || !remove.is_subset(&previous_protected)
                    || remove.len() >= previous_protected.len()
                {
                    return Err(AuthorityError::InvalidTransition(String::from(
                        "exclusion must retain a nonempty protected set and preserve its owner",
                    )));
                }
                previous_protected.difference(remove).cloned().collect()
            }
            EvidenceChange::Assign { retained, .. }
            | EvidenceChange::RevisePreparing { retained } => retained.clone(),
            EvidenceChange::Activate(_) => previous_protected.clone(),
        };
        if claims.scope != expected.scope
            || claims.revision != expected.revision
            || claims.term != expected.term
            || claims.generation != expected.generation
            || claims.allocation != allocation
            || claims.round.is_empty()
            || claims.decision != decision
            || claims.previous_protected != previous_protected
            || claims.resulting_protected != resulting_protected
        {
            return Err(AuthorityError::InvalidEvidence);
        }
        if (decision == EvidenceDecision::CatchUpComplete)
            != (claims.approver.is_some() && claims.approver_session.is_some())
            || claims.approver.is_some() != claims.approver_session.is_some()
        {
            return Err(AuthorityError::InvalidEvidence);
        }
        if let EvidenceChange::Bootstrap(binding) = &requested {
            if claims.store_uuid != binding.store_uuid || claims.session != binding.session {
                return Err(AuthorityError::InvalidEvidence);
            }
        }
        let expired = evidence_expired(&envelope);
        if expired {
            let path = self.evidence_path(&expected.scope, envelope.record());
            let existing = self
                .coordination
                .get_data_if_present(&path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let bytes = serde_json::to_vec(&envelope)
                .map_err(|_| AuthorityError::InvalidEvidence)?;
            if !existing.is_some_and(|(stored, stat)| {
                stat.ephemeral_owner == 0 && stored == bytes
            }) {
                return Err(AuthorityError::InvalidEvidence);
            }
        }
        let record_revision = self.persist_evidence(&expected.scope, &envelope).await?;
        let evidence = EvidenceRef::verified(
            claims.scope,
            claims.revision,
            claims.term,
            claims.generation,
            claims.allocation.clone(),
            claims.store_uuid,
            claims.session,
            claims.round,
            claims.decision,
            claims.previous_protected,
            claims.resulting_protected,
            claims.approver.clone(),
            claims.approver_session,
            envelope.record().to_owned(),
            record_revision,
        )
        .map_err(|_| AuthorityError::InvalidEvidence)?;
        let change = match requested {
            EvidenceChange::Bootstrap(binding) => Change::Bootstrap { binding, evidence },
            EvidenceChange::Exclude { remove } => Change::Exclude {
                requester: claims.allocation.clone(),
                session: claims.session,
                remove,
                evidence,
            },
            EvidenceChange::Admit(allocation) => Change::Admit { allocation, evidence },
            EvidenceChange::Assign {
                allocation,
                retained,
            } => Change::Assign {
                allocation,
                proof: AssignmentProof::verified(retained, evidence),
            },
            EvidenceChange::RevisePreparing { retained } => {
                Change::RevisePreparing { retained, evidence }
            }
            EvidenceChange::Activate(allocation) => Change::Activate { allocation, evidence },
        };
        if expired {
            if let Resolution::Applied(receipt) = self
                .coordination
                .resolve(&expected.scope, &expected.change)
                .await?
            {
                let digest = Self::request_digest(&expected, &change)?;
                return if receipt.request_digest == digest {
                    Ok(receipt)
                } else {
                    Err(AuthorityError::Conflict)
                };
            }
            return Err(AuthorityError::InvalidEvidence);
        }
        AllocationAuthority::submit(self, expected, change).await
    }

    /// Check the exact participant session named by a stored allocation.
    pub async fn is_live(&self, binding: &StoreBinding) -> Result<bool, AuthorityError> {
        let (gate, _) = super::ensure_participant_gate(
            &self.coordination,
            binding.node.as_str(),
        )
        .await
        .map_err(|_| AuthorityError::Unavailable)?;
        if gate.as_slice() != super::PARTICIPANT_GATE_ENABLED {
            return Ok(false);
        }
        let path = super::participant_session_path(&self.coordination, &binding.node);
        let expected = binding.session.wire_value().to_string();
        Ok(self
            .coordination
            .get_data_if_present(&path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
            .is_some_and(|(value, stat)| {
                stat.ephemeral_owner != 0
                    && value.as_slice() == expected.as_bytes()
            }))
    }

    /// Allocate the next durable reconciliation request for an observed state.
    pub async fn next_reconciliation(
        &self,
        state: &AllocationState,
    ) -> Result<Expected, AuthorityError> {
        if !claim_matches_scope(self.fence.claim(), &state.scope) {
            return Err(AuthorityError::StaleExpected);
        }
        let issuer = "clustodian-reconciler";
        let watermark_path = self
            .coordination
            .allocation_watermark_path(&state.scope, issuer);
        let watermark = self
            .coordination
            .get_data_if_present(&watermark_path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
            .map(|(bytes, stat)| {
                if stat.ephemeral_owner != 0 {
                    return Err(AuthorityError::Conflict);
                }
                serde_json::from_slice::<OutcomeWatermark>(&bytes)
                    .map_err(|_| AuthorityError::Conflict)
            })
            .transpose()?
            .unwrap_or_default();
        let counter = watermark
            .highest
            .checked_add(1)
            .ok_or(AuthorityError::Unavailable)?;
        Ok(Expected {
            scope: state.scope.clone(),
            revision: state.revision,
            term: state.term,
            generation: state.generation,
            change: ChangeId::sequenced(issuer, counter, state.revision.value().to_string())
                .map_err(|_| AuthorityError::InvalidChangeId)?,
        })
    }

    /// Permanently transfer one configured ZooKeeper resource to allocation
    /// authority. The configuration version is checked and advanced in the
    /// same transaction as the controller marker so stale planner writes fail.
    pub async fn assign_resource_to_controller(
        &self,
        resource: &str,
    ) -> Result<(), AuthorityError> {
        let resource = ResourceId::new(resource.to_owned())
            .map_err(|_| AuthorityError::InvalidTransition(String::from("invalid resource")))?;
        if resource.as_str().is_empty() {
            return Err(AuthorityError::InvalidTransition(String::from("invalid resource")));
        }
        if self.fence.claim().scope().resource() != &resource {
            return Err(AuthorityError::StaleExpected);
        }
        let config_path = super::admin_path(
            &self.coordination,
            &format!("resources/{}", resource.as_str()),
        );
        let authority_path = super::admin_path(
            &self.coordination,
            &format!("controller/resource-authority/{}", resource.as_str()),
        );
        let config = self
            .coordination
            .get_data_if_present(&config_path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
            .ok_or_else(|| AuthorityError::InvalidTransition(String::from("resource is not configured")))?;
        if config.1.ephemeral_owner != 0 {
            return Err(AuthorityError::Conflict);
        }
        if let Some((value, stat)) = self
            .coordination
            .get_data_if_present(&authority_path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
        {
            return if stat.ephemeral_owner == 0 && value == CONTROLLER_ASSIGNED_VALUE {
                Ok(())
            } else {
                Err(AuthorityError::Conflict)
            };
        }
        self.coordination
            .ensure_directory(parent_path(&authority_path))
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let (marker_path, marker_version, marker_stat) = self
            .coordination
            .controller_input_marker()
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let checks = self.fence.check_versions(&self.coordination).await?;
        let mut multi = self.coordination.client.new_multi_writer();
        for (path, version) in checks {
            multi
                .add_check_version(&path, version)
                .map_err(|_| AuthorityError::Unavailable)?;
        }
        multi
            .add_set_data(&config_path, &config.0, Some(config.1.version))
            .map_err(|_| AuthorityError::Unavailable)?;
        multi
            .add_create(
                &authority_path,
                CONTROLLER_ASSIGNED_VALUE,
                &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
            )
            .map_err(|_| AuthorityError::Unavailable)?;
        multi
            .add_set_data(
                &marker_path,
                &ZookeeperCoordination::next_controller_input_version(marker_version)
                    .map_err(|_| AuthorityError::Unavailable)?,
                Some(marker_stat.version),
            )
            .map_err(|_| AuthorityError::Unavailable)?;
        match multi.commit().await {
            Ok(_) => Ok(()),
            Err(error) => match error.into() {
                zookeeper_client::Error::BadVersion => Err(AuthorityError::StaleExpected),
                zookeeper_client::Error::NodeExists => match self
                    .coordination
                    .get_data_if_present(&authority_path)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?
                {
                    Some((value, stat))
                        if stat.ephemeral_owner == 0 && value == CONTROLLER_ASSIGNED_VALUE =>
                    {
                        Ok(())
                    }
                    _ => Err(AuthorityError::Conflict),
                },
                zookeeper_client::Error::NoNode => Err(AuthorityError::StaleExpected),
                _ => Err(AuthorityError::Unavailable),
            },
        }
    }

    fn request_digest(
        expected: &Expected,
        change: &Change,
    ) -> Result<String, AuthorityError> {
        let bytes = serde_json::to_vec(&(expected, change))
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        Ok(format!("sha256:{:x}", Sha256::digest(bytes)))
    }

    fn change_evidence(change: &Change) -> Option<&EvidenceRef> {
        match change {
            Change::Bootstrap { evidence, .. }
            | Change::Exclude { evidence, .. }
            | Change::Admit { evidence, .. }
            | Change::Activate { evidence, .. }
            | Change::RevisePreparing { evidence, .. } => Some(evidence),
            Change::Assign { proof, .. } => Some(proof.evidence()),
            Change::AddRecovering(_)
            | Change::AllocateRecovering { .. }
            | Change::BeginRecovery(_)
            | Change::Rebind(_)
            | Change::MarkUnavailable { .. }
            | Change::Retire(_) => None,
        }
    }

    async fn session_fences(
        &self,
        state: &AllocationState,
        change: &Change,
    ) -> Result<(Vec<(String, i32)>, Vec<(String, Stat)>), AuthorityError> {
        let mut bindings = Vec::<(InstanceId, SessionId, bool)>::new();
        match change {
            Change::AddRecovering(binding) | Change::Rebind(binding) => {
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::AllocateRecovering { node, session, .. } => {
                bindings.push((node.clone(), *session, false));
            }
            Change::BeginRecovery(allocation) => {
                let binding = state
                    .copies
                    .get(allocation)
                    .ok_or(AuthorityError::StaleExpected)?;
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::MarkUnavailable { owner, session } => {
                let binding = state
                    .copies
                    .get(owner)
                    .ok_or(AuthorityError::StaleExpected)?;
                bindings.push((binding.node.clone(), *session, true));
            }
            Change::Bootstrap { binding, evidence } => {
                if binding.session != evidence.session()
                    || &binding.allocation != evidence.allocation()
                {
                    return Err(AuthorityError::InvalidEvidence);
                }
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::Exclude {
                requester,
                session,
                evidence,
                ..
            } => {
                let binding = state
                    .copies
                    .get(requester)
                    .ok_or(AuthorityError::StaleExpected)?;
                if binding.session != *session
                    || evidence.session() != *session
                    || evidence.allocation() != requester
                {
                    return Err(AuthorityError::StaleExpected);
                }
                bindings.push((binding.node.clone(), *session, false));
            }
            Change::Admit {
                allocation,
                evidence,
            }
            | Change::Activate {
                allocation,
                evidence,
            } => {
                let binding = state
                    .copies
                    .get(allocation)
                    .ok_or(AuthorityError::StaleExpected)?;
                if binding.session != evidence.session()
                    || &binding.allocation != evidence.allocation()
                {
                    return Err(AuthorityError::StaleExpected);
                }
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::Assign { allocation, proof } => {
                let binding = state
                    .copies
                    .get(allocation)
                    .ok_or(AuthorityError::StaleExpected)?;
                if binding.session != proof.evidence().session()
                    || &binding.allocation != proof.evidence().allocation()
                {
                    return Err(AuthorityError::StaleExpected);
                }
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::RevisePreparing { evidence, .. } => {
                let binding = state
                    .copies
                    .get(evidence.allocation())
                    .ok_or(AuthorityError::StaleExpected)?;
                if binding.session != evidence.session() {
                    return Err(AuthorityError::StaleExpected);
                }
                bindings.push((binding.node.clone(), binding.session, false));
            }
            Change::Retire(_) => {}
        }
        bindings.sort_by(|left, right| left.0.cmp(&right.0));
        bindings.dedup_by(|left, right| left.0 == right.0 && left.1 == right.1);
        let mut checks = Vec::new();
        let mut gates = Vec::new();
        for (instance, expected_session, must_be_lost) in bindings {
            let gate_path = self
                .coordination
                .participant_gate_path(instance.as_str());
            let (gate_value, gate_stat) = super::ensure_participant_gate(
                &self.coordination,
                instance.as_str(),
            )
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
            if gate_value.as_slice() != super::PARTICIPANT_GATE_ENABLED {
                return Err(AuthorityError::Conflict);
            }
            gates.push((gate_path, gate_stat));
            let live_path = super::participant_session_path(&self.coordination, &instance);
            let current = self
                .coordination
                .get_data_if_present(&live_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let expected_value = expected_session.wire_value().to_string();
            match (must_be_lost, current) {
                (false, Some((bytes, stat)))
                    if stat.ephemeral_owner != 0
                        && bytes.as_slice() == expected_value.as_bytes() =>
                {
                    checks.push((live_path, stat.version));
                }
                (true, Some((bytes, stat))) if stat.ephemeral_owner != 0 => {
                    if bytes.as_slice() == expected_value.as_bytes() {
                        return Err(AuthorityError::StaleExpected);
                    }
                    checks.push((live_path, stat.version));
                }
                (true, None) => {}
                _ => return Err(AuthorityError::StaleExpected),
            }
        }
        Ok((checks, gates))
    }
}

impl ZookeeperCoordination {
    fn allocation_guard_path(&self, scope: &Scope) -> String {
        format!(
            "{}/{}/guards/{}/{}/{}/{}/{}",
            self.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        )
    }

    fn allocation_state_path(&self, scope: &Scope) -> String {
        format!(
            "{}/{}/{}/{}/{}/{}/{}",
            self.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        )
    }

    fn allocation_outcome_path(&self, scope: &Scope, change: &ChangeId) -> String {
        let prefix = format!(
            "{}/{}/outcomes/{}/{}/{}/{}/{}/",
            self.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        );
        match change.sequence() {
            Some((issuer, counter)) => format!("{prefix}{}/{}", encode_segment(issuer), counter),
            None => format!("{prefix}legacy/{}", encode_segment(change.as_str())),
        }
    }

    fn allocation_issuer_outcomes_path(&self, scope: &Scope, issuer: &str) -> String {
        format!(
            "{}/{}/outcomes/{}/{}/{}/{}/{}/{}",
            self.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(issuer),
        )
    }

    fn allocation_watermark_path(&self, scope: &Scope, issuer: &str) -> String {
        format!(
            "{}/{}/watermarks/{}/{}/{}/{}/{}/{}",
            self.root,
            ALLOCATION_ROOT,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(issuer),
        )
    }

    async fn read_allocation_state(
        &self,
        scope: &Scope,
    ) -> Result<AllocationState, AuthorityError> {
        self.check_connected()
            .map_err(|_| AuthorityError::Unavailable)?;
        let path = self.allocation_state_path(scope);
        let guard_path = self.allocation_guard_path(scope);
        let Some((bytes, stat)) = self
            .get_data_if_present(&path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
        else {
            if self
                .get_data_if_present(&guard_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?
                .is_some()
            {
                return Err(AuthorityError::Conflict);
            }
            return Ok(AllocationState::unassigned(scope.clone()));
        };
        if stat.ephemeral_owner != 0 || stat.version < 0 {
            return Err(AuthorityError::Conflict);
        }
        let mut state: AllocationState = serde_json::from_slice(&bytes)
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        if &state.scope != scope {
            return Err(AuthorityError::Conflict);
        }
        let Some((guard, guard_stat)) = self
            .get_data_if_present(&guard_path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
        else {
            return Err(AuthorityError::Conflict);
        };
        if guard_stat.ephemeral_owner != 0 || guard != serde_json::to_vec(scope).map_err(|_| AuthorityError::Conflict)? {
            return Err(AuthorityError::Conflict);
        }
        let revision = (stat.version as u64)
            .checked_add(1)
            .ok_or(AuthorityError::Unavailable)?;
        state.revision = RecordRevision::new(revision);
        Ok(state)
    }
}

impl AllocationReader for ZookeeperCoordination {
    fn read<'a>(&'a self, scope: &'a Scope) -> AllocationFuture<'a, AllocationState> {
        Box::pin(async move { self.read_allocation_state(scope).await })
    }

    fn resolve<'a>(
        &'a self,
        scope: &'a Scope,
        change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution> {
        Box::pin(async move {
            let _ = self.read_allocation_state(scope).await?;
            if let Some((bytes, stat)) = self
                .get_data_if_present(&self.allocation_outcome_path(scope, change))
                .await
                .map_err(|_| AuthorityError::Unavailable)?
            {
                if stat.ephemeral_owner != 0 {
                    return Err(AuthorityError::Conflict);
                }
                let mut stored: ZooKeeperReceipt = serde_json::from_slice(&bytes)
                    .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                if stored.receipt.scope != *scope || stored.receipt.change != *change {
                    return Err(AuthorityError::Conflict);
                }
                if stat.version < 0 {
                    return Err(AuthorityError::Conflict);
                }
                stored.receipt.revision = RecordRevision::new(stored.state_revision);
                return Ok(Resolution::Applied(stored.receipt));
            }
            if let Some((issuer, counter)) = change.sequence() {
                if let Some((bytes, stat)) = self
                    .get_data_if_present(&self.allocation_watermark_path(scope, issuer))
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?
                {
                    if stat.ephemeral_owner != 0 {
                        return Err(AuthorityError::Conflict);
                    }
                    let watermark: OutcomeWatermark = serde_json::from_slice(&bytes)
                        .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                    if counter <= watermark.retired_through {
                        return Ok(Resolution::Expired);
                    }
                }
            }
            Ok(Resolution::Unknown)
        })
    }

    fn changed<'a>(&'a self, seen: &'a AllocationState) -> AllocationFuture<'a, Invalidation> {
        Box::pin(async move {
            loop {
                let latest = self.read_allocation_state(&seen.scope).await?;
                if latest.revision != seen.revision {
                    return Ok(Invalidation {
                        generation: latest.generation,
                    });
                }
                tokio::time::sleep(CHANGE_POLL_INTERVAL).await;
            }
        })
    }
}

impl AllocationReader for ZookeeperAllocationAuthority {
    fn read<'a>(&'a self, scope: &'a Scope) -> AllocationFuture<'a, AllocationState> {
        self.coordination.as_ref().read(scope)
    }

    fn resolve<'a>(
        &'a self,
        scope: &'a Scope,
        change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution> {
        self.coordination.as_ref().resolve(scope, change)
    }

    fn changed<'a>(&'a self, seen: &'a AllocationState) -> AllocationFuture<'a, Invalidation> {
        self.coordination.as_ref().changed(seen)
    }
}

impl AllocationAuthority for ZookeeperAllocationAuthority {
    fn submit<'a>(
        &'a self,
        expected: Expected,
        change: Change,
    ) -> AllocationFuture<'a, CommittedChange> {
        Box::pin(async move {
            if !claim_matches_scope(self.fence.claim(), &expected.scope) {
                return Err(AuthorityError::StaleExpected);
            }
            let (issuer, counter) = expected
                .change
                .sequence()
                .ok_or(AuthorityError::InvalidChangeId)?;
            let digest_bytes = serde_json::to_vec(&(&expected, &change))
                .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let request_digest = format!("sha256:{:x}", Sha256::digest(digest_bytes));
            if let Resolution::Applied(receipt) = self
                .coordination
                .resolve(&expected.scope, &expected.change)
                .await?
            {
                return if receipt.request_digest == request_digest {
                    Ok(receipt)
                } else {
                    Err(AuthorityError::Conflict)
                };
            }

            let state_path = self.coordination.allocation_state_path(&expected.scope);
            let guard_path = self.coordination.allocation_guard_path(&expected.scope);
            let outcome_path = self
                .coordination
                .allocation_outcome_path(&expected.scope, &expected.change);
            let watermark_path = self
                .coordination
                .allocation_watermark_path(&expected.scope, issuer);
            let issuer_outcomes_path = self
                .coordination
                .allocation_issuer_outcomes_path(&expected.scope, issuer);
            for path in [
                parent_path(&state_path),
                parent_path(&guard_path),
                parent_path(&outcome_path),
                parent_path(&watermark_path),
                issuer_outcomes_path.as_str(),
            ] {
                self.coordination
                    .ensure_directory(path)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?;
            }

            let state = self.coordination.read_allocation_state(&expected.scope).await?;
            let state_entry = self
                .coordination
                .get_data_if_present(&state_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let guard_entry = self
                .coordination
                .get_data_if_present(&guard_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            if state_entry.is_some() != guard_entry.is_some() {
                return Err(AuthorityError::Conflict);
            }
            let guard_value = serde_json::to_vec(&expected.scope)
                .map_err(|_| AuthorityError::Conflict)?;
            if guard_entry.as_ref().is_some_and(|(value, stat)| {
                stat.ephemeral_owner != 0 || value != &guard_value
            }) {
                return Err(AuthorityError::Conflict);
            }

            let config_path = super::admin_path(
                &self.coordination,
                &format!("resources/{}", expected.scope.resource().as_str()),
            );
            let authority_path = super::admin_path(
                &self.coordination,
                &format!(
                    "controller/resource-authority/{}",
                    expected.scope.resource().as_str()
                ),
            );
            let config_entry = self
                .coordination
                .get_data_if_present(&config_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?
                .ok_or_else(|| {
                    AuthorityError::InvalidTransition(String::from(
                        "allocation resource must be configured",
                    ))
                })?;
            let authority_entry = self
                .coordination
                .get_data_if_present(&authority_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?
                .ok_or_else(|| {
                    AuthorityError::InvalidTransition(String::from(
                        "resource is not assigned to allocation authority",
                    ))
                })?;
            if config_entry.1.ephemeral_owner != 0
                || authority_entry.1.ephemeral_owner != 0
                || authority_entry.0 != CONTROLLER_ASSIGNED_VALUE
            {
                return Err(AuthorityError::Conflict);
            }

            let watermark_entry = self
                .coordination
                .get_data_if_present(&watermark_path)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let old_watermark = match &watermark_entry {
                Some((bytes, stat)) if stat.ephemeral_owner == 0 => {
                    serde_json::from_slice::<OutcomeWatermark>(bytes)
                        .map_err(|_| AuthorityError::Conflict)?
                }
                Some(_) => return Err(AuthorityError::Conflict),
                None => OutcomeWatermark::default(),
            };
            if old_watermark.window != 0 && old_watermark.window != OUTCOME_WINDOW {
                return Err(AuthorityError::Conflict);
            }
            if counter <= old_watermark.retired_through || counter <= old_watermark.highest {
                return Err(AuthorityError::ExpiredReplay);
            }
            if counter > old_watermark.highest.saturating_add(OUTCOME_WINDOW) {
                return Err(AuthorityError::ChangeWindowExceeded);
            }
            let next_watermark = OutcomeWatermark {
                highest: counter,
                retired_through: counter.saturating_sub(OUTCOME_WINDOW),
                window: OUTCOME_WINDOW,
            };
            let plan = AllocationCommitPlan::prepare(
                &state,
                &expected,
                &change,
                request_digest.clone(),
            )?;
            let state_revision = state
                .revision
                .value()
                .checked_add(1)
                .ok_or(AuthorityError::Unavailable)?;
            let state_bytes = serde_json::to_vec(&plan.next)
                .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let receipt_bytes = serde_json::to_vec(&ZooKeeperReceipt {
                receipt: plan.receipt.clone(),
                state_revision,
            })
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let watermark_bytes = serde_json::to_vec(&next_watermark)
                .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let (live_checks, gates) = self.session_fences(&state, &change).await?;
            let claim_checks = self.fence.check_versions(&self.coordination).await?;
            let evidence_check = if let Some(evidence) = Self::change_evidence(&change) {
                let path = self.evidence_path(&expected.scope, evidence.record());
                let (bytes, stat) = self
                    .coordination
                    .get_data_if_present(&path)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?
                    .ok_or(AuthorityError::InvalidEvidence)?;
                let stored: EvidenceEnvelope = serde_json::from_slice(&bytes)
                    .map_err(|_| AuthorityError::Conflict)?;
                let logical_revision = (stat.version as u64)
                    .checked_add(1)
                    .ok_or(AuthorityError::Conflict)?;
                if stat.ephemeral_owner != 0
                    || stored.record() != evidence.record()
                    || logical_revision != evidence.record_revision().value()
                {
                    return Err(AuthorityError::Conflict);
                }
                Some((path, stat.version))
            } else {
                None
            };

            let mut deletions = Vec::new();
            if next_watermark.retired_through > old_watermark.retired_through {
                for child in self
                    .coordination
                    .client
                    .list_children(&issuer_outcomes_path)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?
                {
                    let Ok(sequence) = child.parse::<u64>() else {
                        return Err(AuthorityError::Conflict);
                    };
                    if sequence <= next_watermark.retired_through {
                        let path = format!("{issuer_outcomes_path}/{child}");
                        if let Some((_, stat)) = self
                            .coordination
                            .get_data_if_present(&path)
                            .await
                            .map_err(|_| AuthorityError::Unavailable)?
                        {
                            deletions.push((path, stat.version));
                        }
                    }
                }
            }

            let mut multi = self.coordination.client.new_multi_writer();
            for (path, version) in claim_checks.iter().chain(live_checks.iter()) {
                multi
                    .add_check_version(path, *version)
                    .map_err(|_| AuthorityError::Unavailable)?;
            }
            if let Some((path, version)) = &evidence_check {
                multi
                    .add_check_version(path, *version)
                    .map_err(|_| AuthorityError::Unavailable)?;
            }
            multi
                .add_check_version(&config_path, config_entry.1.version)
                .map_err(|_| AuthorityError::Unavailable)?;
            multi
                .add_check_version(&authority_path, authority_entry.1.version)
                .map_err(|_| AuthorityError::Unavailable)?;
            match &state_entry {
                Some((_, stat)) => multi
                    .add_set_data(&state_path, &state_bytes, Some(stat.version))
                    .map_err(|_| AuthorityError::Unavailable)?,
                None => multi
                    .add_create(
                        &state_path,
                        &state_bytes,
                        &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
                    )
                    .map_err(|_| AuthorityError::Unavailable)?,
            }
            match &guard_entry {
                Some((_, stat)) => multi
                    .add_check_version(&guard_path, stat.version)
                    .map_err(|_| AuthorityError::Unavailable)?,
                None => multi
                    .add_create(
                        &guard_path,
                        &guard_value,
                        &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
                    )
                    .map_err(|_| AuthorityError::Unavailable)?,
            }
            multi
                .add_create(
                    &outcome_path,
                    &receipt_bytes,
                    &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
                )
                .map_err(|_| AuthorityError::Unavailable)?;
            match &watermark_entry {
                Some((_, stat)) => multi
                    .add_set_data(&watermark_path, &watermark_bytes, Some(stat.version))
                    .map_err(|_| AuthorityError::Unavailable)?,
                None => multi
                    .add_create(
                        &watermark_path,
                        &watermark_bytes,
                        &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()),
                    )
                    .map_err(|_| AuthorityError::Unavailable)?,
            }
            for (path, gate) in &gates {
                multi
                    .add_set_data(path, super::PARTICIPANT_GATE_ENABLED, Some(gate.version))
                    .map_err(|_| AuthorityError::Unavailable)?;
            }
            for (path, version) in deletions {
                multi
                    .add_delete(&path, Some(version))
                    .map_err(|_| AuthorityError::Unavailable)?;
            }
            match multi.commit().await {
                Ok(_) => {
                    let mut receipt = plan.receipt;
                    receipt.revision = RecordRevision::new(state_revision);
                    Ok(receipt)
                }
                Err(error) => {
                    if let Some(Resolution::Applied(receipt)) = self
                        .coordination
                        .resolve(&expected.scope, &expected.change)
                        .await
                        .ok()
                    {
                        return if receipt.request_digest == request_digest {
                            Ok(receipt)
                        } else {
                            Err(AuthorityError::Conflict)
                        };
                    }
                    match error.into() {
                        zookeeper_client::Error::BadVersion
                        | zookeeper_client::Error::NodeExists
                        | zookeeper_client::Error::NoNode => Err(AuthorityError::StaleExpected),
                        _ => Err(AuthorityError::UnknownCompletion),
                    }
                }
            }
        })
    }
}

impl AllocationRuntimeAuthority for ZookeeperAllocationAuthority {
    fn submit_verified<'a>(
        &'a self,
        expected: Expected,
        change: EvidenceChange,
        envelope: EvidenceEnvelope,
    ) -> AllocationFuture<'a, CommittedChange> {
        Box::pin(async move {
            ZookeeperAllocationAuthority::submit_verified(self, expected, change, envelope).await
        })
    }

    fn is_live<'a>(&'a self, binding: &'a StoreBinding) -> AllocationFuture<'a, bool> {
        Box::pin(async move { ZookeeperAllocationAuthority::is_live(self, binding).await })
    }

    fn next_reconciliation<'a>(
        &'a self,
        state: &'a AllocationState,
    ) -> AllocationFuture<'a, Expected> {
        Box::pin(async move {
            ZookeeperAllocationAuthority::next_reconciliation(self, state).await
        })
    }

    fn verifier(&self) -> Option<&dyn TrustedEvidenceVerifier> {
        self.evidence_verifier.as_deref()
    }
}
