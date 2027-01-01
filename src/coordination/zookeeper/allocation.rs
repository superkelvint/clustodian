//! Read-only ZooKeeper adapter for provider-neutral allocation state.

use super::{encode_segment, ZookeeperCoordination};
use crate::coordination::allocation::{
    AllocationFuture, AllocationReader, AllocationState, AuthorityError, ChangeId, CommittedChange,
    Invalidation, RecordRevision, Resolution, Scope,
};
use serde::Deserialize;

const ALLOCATION_ROOT: &str = "allocation-v1";
const CHANGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

#[derive(Default, Deserialize)]
struct OutcomeWatermark {
    retired_through: u64,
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
