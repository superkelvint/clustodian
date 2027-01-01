//! Read-only ZooKeeper adapter for provider-neutral allocation state.

use super::{
    encode_segment, ClaimWitness, EpochRecord, GuardRecord, RegistrationRecord, WitnessRecord,
    ZookeeperCoordination,
};
use crate::coordination::allocation::{
    AllocationFuture, AllocationReader, AllocationState, AuthorityError, ChangeId, CommittedChange,
    Invalidation, RecordRevision, Resolution, Scope,
};
use serde::Deserialize;
use crate::coordination::partition::EpochClaim;

const ALLOCATION_ROOT: &str = "allocation-v1";
const CHANGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

#[derive(Default, Deserialize)]
struct OutcomeWatermark {
    retired_through: u64,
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
        if epoch.epoch != self.claim.epoch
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

impl ZookeeperCoordination {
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
        let Some((bytes, stat)) = self
            .get_data_if_present(&path)
            .await
            .map_err(|_| AuthorityError::Unavailable)?
        else {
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
                let mut receipt: CommittedChange = serde_json::from_slice(&bytes)
                    .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                if receipt.scope != *scope || receipt.change != *change {
                    return Err(AuthorityError::Conflict);
                }
                receipt.revision = RecordRevision::new(
                    (stat.version as u64)
                        .checked_add(1)
                        .ok_or(AuthorityError::Unavailable)?,
                );
                return Ok(Resolution::Applied(receipt));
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
