//! Read-only etcd allocation view independent of controller leadership.

use super::{encode_segment, EtcdCoordination, Revision};
use crate::coordination::allocation::{
    AllocationFuture, AllocationReader, AllocationState, AuthorityError, ChangeId, CommittedChange,
    Invalidation, RecordRevision, Resolution, Scope,
};
use etcd_client::GetOptions;
use serde::Deserialize;

#[derive(Default, Deserialize)]
struct OutcomeWatermark {
    retired_through: u64,
}

impl EtcdCoordination {
    fn allocation_state_name(&self, scope: &Scope) -> String {
        format!(
            "allocation/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        )
    }

    fn allocation_state_key(&self, scope: &Scope) -> String {
        self.metadata_key(&self.allocation_state_name(scope))
    }

    fn allocation_genesis_guard_key(&self, scope: &Scope) -> String {
        self.namespaced_key(&format!(
            "controller/allocation-genesis/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        ))
    }

    fn allocation_outcome_key(&self, scope: &Scope, change: &ChangeId) -> String {
        let prefix = format!(
            "controller/allocation-outcomes/{}/{}/{}/{}/{}/",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        );
        match change.sequence() {
            Some((issuer, counter)) => self.namespaced_key(&format!(
                "{prefix}{}/{}",
                encode_segment(issuer),
                counter
            )),
            None => self
                .namespaced_key(&format!("{prefix}legacy/{}", encode_segment(change.as_str()))),
        }
    }

    fn allocation_watermark_key(&self, scope: &Scope, issuer: &str) -> String {
        self.namespaced_key(&format!(
            "controller/allocation-outcome-watermarks/{}/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(issuer),
        ))
    }

    async fn read_allocation_state(
        &self,
        scope: &Scope,
    ) -> Result<AllocationState, AuthorityError> {
        let client = self.kv_client();
        let key = self.allocation_state_key(scope);
        let response = client
            .get(key, None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let Some(kv) = response.kvs().first() else {
            let guard = client
                .get(self.allocation_genesis_guard_key(scope), None)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            if !guard.kvs().is_empty() {
                return Err(AuthorityError::Conflict);
            }
            return Ok(AllocationState::unassigned(scope.clone()));
        };
        let guard = client
            .get(self.allocation_genesis_guard_key(scope), None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let expected = serde_json::to_vec(scope).map_err(|_| AuthorityError::Conflict)?;
        if guard.kvs().first().map(|entry| entry.value()) != Some(expected.as_slice()) {
            return Err(AuthorityError::Conflict);
        }
        let mut state: AllocationState = serde_json::from_slice(kv.value())
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        if &state.scope != scope {
            return Err(AuthorityError::Conflict);
        }
        state.revision = RecordRevision::new(kv.mod_revision() as u64);
        Ok(state)
    }
}

impl AllocationReader for EtcdCoordination {
    fn read<'a>(&'a self, scope: &'a Scope) -> AllocationFuture<'a, AllocationState> {
        Box::pin(async move { self.read_allocation_state(scope).await })
    }

    fn resolve<'a>(
        &'a self,
        scope: &'a Scope,
        change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution> {
        Box::pin(async move {
            let response = self
                .kv_client()
                .get(self.allocation_outcome_key(scope, change), None)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            if let Some(kv) = response.kvs().first() {
                let mut receipt: CommittedChange = serde_json::from_slice(kv.value())
                    .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                if receipt.scope != *scope || receipt.change != *change {
                    return Err(AuthorityError::Conflict);
                }
                receipt.revision = RecordRevision::new(kv.mod_revision() as u64);
                return Ok(Resolution::Applied(receipt));
            }
            if let Some((issuer, counter)) = change.sequence() {
                let watermark = self
                    .kv_client()
                    .get(self.allocation_watermark_key(scope, issuer), None)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?;
                if let Some(kv) = watermark.kvs().first() {
                    let watermark: OutcomeWatermark = serde_json::from_slice(kv.value())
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
            let latest = self.read_allocation_state(&seen.scope).await?;
            if latest.revision != seen.revision {
                return Ok(Invalidation {
                    generation: latest.generation,
                });
            }
            let key = self.allocation_state_name(&seen.scope);
            let start = Revision::new(
                i64::try_from(seen.revision.value())
                    .map_err(|_| AuthorityError::Unavailable)?
                    .checked_add(1)
                    .ok_or(AuthorityError::Unavailable)?,
            )
            .map_err(|_| AuthorityError::Unavailable)?;
            let mut watch = self
                .watch_metadata_from(&key, start)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let _ = watch.next().await.map_err(|_| AuthorityError::Unavailable)?;
            let latest = self.read_allocation_state(&seen.scope).await?;
            Ok(Invalidation {
                generation: latest.generation,
            })
        })
    }
}
