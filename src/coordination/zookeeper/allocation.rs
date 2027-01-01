//! Read-only ZooKeeper adapter for provider-neutral allocation state.

use super::{encode_segment, ZookeeperCoordination};
use crate::coordination::allocation::{
    AllocationFuture, AllocationReader, AllocationState, AuthorityError, ChangeId, Invalidation,
    RecordRevision, Resolution, Scope,
};

const ALLOCATION_ROOT: &str = "allocation-v1";
const CHANGE_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(50);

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
        _change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution> {
        Box::pin(async move {
            let _ = self.read_allocation_state(scope).await?;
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
