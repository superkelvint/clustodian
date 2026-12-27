//! Controller-lease-fenced storage for allocation authority.

use super::{encode_segment, EtcdCoordination};
use crate::coordination::allocation::{
    validate_transition, AllocationAuthority, AllocationFuture, AllocationState, AssignmentProof,
    AuthorityError, Change, ChangeId, CommittedChange, EvidenceChange, EvidenceDecision,
    EvidenceEnvelope, EvidenceRef, Expected, Invalidation, RecordRevision, Resolution, Scope,
    TrustedEvidenceVerifier,
};
use crate::election::ControllerAuthority;
use etcd_client::{Compare, CompareOp, Txn, TxnOp};
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// etcd-backed allocation state whose writes require a current controller lease.
///
/// Construct this only from the authority returned by an active controller
/// leadership session. The object cannot outlive that lease's fencing checks.
pub struct EtcdAllocationAuthority {
    coordination: EtcdCoordination,
    authority: ControllerAuthority,
    evidence_verifier: Option<Arc<dyn TrustedEvidenceVerifier>>,
}

impl EtcdAllocationAuthority {
    pub fn new(
        coordination: EtcdCoordination,
        authority: ControllerAuthority,
    ) -> Result<Self, AuthorityError> {
        if authority.namespace != coordination.namespace() || authority.lost.load(Ordering::Acquire)
        {
            return Err(AuthorityError::StaleExpected);
        }
        Ok(Self {
            coordination,
            authority,
            evidence_verifier: None,
        })
    }

    /// Configure the trusted framework evidence verifier for evidence-bearing
    /// allocation transitions.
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

    fn state_key(&self, scope: &Scope) -> String {
        self.coordination.metadata_key(&format!(
            "allocation/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        ))
    }

    fn genesis_guard_key(&self, scope: &Scope) -> String {
        self.coordination.namespaced_key(&format!(
            "controller/allocation-genesis/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
        ))
    }

    fn outcome_key(&self, scope: &Scope, change: &ChangeId) -> String {
        self.coordination.namespaced_key(&format!(
            "controller/allocation-outcomes/{}/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(change.as_str()),
        ))
    }

    fn evidence_record_key(&self, scope: &Scope, record: &str) -> String {
        self.coordination.metadata_key(&format!(
            "allocation-evidence/{}/{}/{}/{}/{}/{}",
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
            encode_segment(scope.placement_digest()),
            encode_segment(record),
        ))
    }

    fn evidence_key(&self, scope: &Scope, evidence: &EvidenceRef) -> String {
        self.evidence_record_key(scope, evidence.record())
    }

    async fn persist_evidence(
        &self,
        scope: &Scope,
        envelope: &EvidenceEnvelope,
    ) -> Result<RecordRevision, AuthorityError> {
        let key = self.evidence_record_key(scope, envelope.record());
        let bytes = serde_json::to_vec(envelope)
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        let response = self
            .coordination
            .kv_client()
            .txn(
                Txn::new()
                    .when([Compare::create_revision(key.clone(), CompareOp::Equal, 0)])
                    .and_then([TxnOp::put(key.clone(), bytes.clone(), None)]),
            )
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        if response.succeeded() {
            let revision = response
                .header()
                .map(|header| header.revision())
                .filter(|revision| *revision > 0)
                .ok_or(AuthorityError::UnknownCompletion)?;
            return Ok(RecordRevision::new(revision as u64));
        }
        let existing = self
            .coordination
            .kv_client()
            .get(key, None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        match existing.kvs().first() {
            Some(kv) if kv.value() == bytes.as_slice() => {
                Ok(RecordRevision::new(kv.mod_revision() as u64))
            }
            _ => Err(AuthorityError::Conflict),
        }
    }

    fn evidence(change: &Change) -> Option<&EvidenceRef> {
        match change {
            Change::Bootstrap { evidence, .. }
            | Change::Exclude { evidence, .. }
            | Change::Admit { evidence, .. }
            | Change::Activate { evidence, .. } => Some(evidence),
            Change::Assign { proof, .. } => Some(proof.evidence()),
            Change::AddRecovering(_) | Change::MarkUnavailable { .. } | Change::Retire(_) => None,
        }
    }

    fn request_digest(expected: &Expected, change: &Change) -> Result<String, AuthorityError> {
        let bytes = serde_json::to_vec(&(expected, change))
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        Ok(format!("sha256:{:x}", Sha256::digest(bytes)))
    }

    async fn read_raw(&self, scope: &Scope) -> Result<(AllocationState, i64), AuthorityError> {
        let key = self.state_key(scope);
        let guard_key = self.genesis_guard_key(scope);
        let response = self
            .coordination
            .kv_client()
            .get(key, None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let Some(kv) = response.kvs().first() else {
            let guard = self
                .coordination
                .kv_client()
                .get(guard_key, None)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            if !guard.kvs().is_empty() {
                return Err(AuthorityError::Conflict);
            }
            return Ok((AllocationState::unassigned(scope.clone()), 0));
        };
        let guard = self
            .coordination
            .kv_client()
            .get(guard_key, None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let expected_guard = serde_json::to_vec(scope)
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        if guard.kvs().first().map(|guard| guard.value()) != Some(expected_guard.as_slice()) {
            return Err(AuthorityError::Conflict);
        }
        let mut state: AllocationState = serde_json::from_slice(kv.value())
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        if state.scope != *scope {
            return Err(AuthorityError::Conflict);
        }
        state.revision = RecordRevision::new(kv.mod_revision() as u64);
        Ok((state, kv.mod_revision()))
    }

    async fn read_outcome(
        &self,
        scope: &Scope,
        change: &ChangeId,
    ) -> Result<Option<CommittedChange>, AuthorityError> {
        let response = self
            .coordination
            .kv_client()
            .get(self.outcome_key(scope, change), None)
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        let Some(kv) = response.kvs().first() else {
            return Ok(None);
        };
        let mut receipt: CommittedChange = serde_json::from_slice(kv.value())
            .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
        receipt.revision = RecordRevision::new(kv.mod_revision() as u64);
        Ok(Some(receipt))
    }

    /// Verify, persist, and atomically consume framework evidence for one
    /// evidence-bearing allocation transition.
    pub async fn submit_verified(
        &self,
        expected: Expected,
        change: EvidenceChange,
        envelope: EvidenceEnvelope,
    ) -> Result<CommittedChange, AuthorityError> {
        let verifier = self
            .evidence_verifier
            .as_ref()
            .ok_or(AuthorityError::InvalidEvidence)?;
        if envelope.issuer() != verifier.issuer() || evidence_expired(&envelope) {
            return Err(AuthorityError::InvalidEvidence);
        }
        let claims = verifier.verify(&envelope).await?;
        let (allocation, decision) = match &change {
            EvidenceChange::Bootstrap(binding) => (
                binding.allocation.clone(),
                EvidenceDecision::FreshEmptyStore,
            ),
            EvidenceChange::Admit(allocation) => {
                (allocation.clone(), EvidenceDecision::CatchUpComplete)
            }
            EvidenceChange::Exclude { .. } => (
                claims.allocation.clone(),
                EvidenceDecision::ExclusionApproved,
            ),
            EvidenceChange::Assign { allocation, .. } => {
                (allocation.clone(), EvidenceDecision::AssignmentSafe)
            }
            EvidenceChange::Activate(allocation) => {
                (allocation.clone(), EvidenceDecision::TermInstalled)
            }
        };
        let previous_protected = claims.previous_protected.clone();
        let resulting_protected = match &change {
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
            EvidenceChange::Assign { retained, .. } => retained.clone(),
            EvidenceChange::Activate(_) => previous_protected.clone(),
        };
        if evidence_expired(&envelope)
            || claims.scope != expected.scope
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
        if decision == EvidenceDecision::CatchUpComplete {
            if claims.approver.is_none() || claims.approver_session.is_none() {
                return Err(AuthorityError::InvalidEvidence);
            }
        } else if claims.approver.is_some() || claims.approver_session.is_some() {
            return Err(AuthorityError::InvalidEvidence);
        }
        if let EvidenceChange::Bootstrap(binding) = &change {
            if claims.store_uuid != binding.store_uuid || claims.session != binding.session {
                return Err(AuthorityError::InvalidEvidence);
            }
        }
        let record_revision = self.persist_evidence(&expected.scope, &envelope).await?;
        if evidence_expired(&envelope) {
            return Err(AuthorityError::InvalidEvidence);
        }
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
        let change = match change {
            EvidenceChange::Bootstrap(binding) => Change::Bootstrap { binding, evidence },
            EvidenceChange::Exclude { remove } => Change::Exclude {
                requester: claims.allocation.clone(),
                session: claims.session,
                remove,
                evidence,
            },
            EvidenceChange::Admit(allocation) => Change::Admit {
                allocation,
                evidence,
            },
            EvidenceChange::Assign {
                allocation,
                retained,
            } => Change::Assign {
                allocation,
                proof: AssignmentProof::verified(retained, evidence),
            },
            EvidenceChange::Activate(allocation) => Change::Activate {
                allocation,
                evidence,
            },
        };
        AllocationAuthority::submit(self, expected, change).await
    }
}

fn evidence_expired(envelope: &EvidenceEnvelope) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            duration.as_millis().min(u64::MAX as u128) as u64
        });
    envelope.expires_at_unix_ms() <= now
}

impl AllocationAuthority for EtcdAllocationAuthority {
    fn read<'a>(&'a self, scope: &'a Scope) -> AllocationFuture<'a, AllocationState> {
        Box::pin(async move { self.read_raw(scope).await.map(|(state, _)| state) })
    }

    fn submit<'a>(
        &'a self,
        expected: Expected,
        change: Change,
    ) -> AllocationFuture<'a, CommittedChange> {
        Box::pin(async move {
            if self.authority.lost.load(Ordering::Acquire)
                || self.authority.namespace != self.coordination.namespace()
            {
                return Err(AuthorityError::StaleExpected);
            }
            let digest = Self::request_digest(&expected, &change)?;
            if let Some(receipt) = self.read_outcome(&expected.scope, &expected.change).await? {
                return if receipt.request_digest == digest {
                    Ok(receipt)
                } else {
                    Err(AuthorityError::Conflict)
                };
            }

            let (state, current_mod_revision) = self.read_raw(&expected.scope).await?;
            let validated =
                validate_transition(&state, &expected, &change).map_err(|error| match error {
                    crate::coordination::allocation::Error::StaleExpected => {
                        AuthorityError::StaleExpected
                    }
                    error => AuthorityError::InvalidTransition(error.to_string()),
                })?;
            let key = self.state_key(&expected.scope);
            let genesis_guard_key = self.genesis_guard_key(&expected.scope);
            let outcome_key = self.outcome_key(&expected.scope, &expected.change);
            let mut next = validated.next;
            // The committed etcd revision is returned by the transaction. Never
            // predict or persist it as though a process-local increment were it.
            next.revision = state.revision;
            let receipt = CommittedChange {
                scope: expected.scope.clone(),
                change: expected.change.clone(),
                request_digest: digest,
                old_generation: state.generation,
                generation: next.generation,
                term: next.term,
                revision: state.revision,
                primary: next.primary.clone(),
                protected: next.protected.clone(),
            };
            let state_bytes = serde_json::to_vec(&next)
                .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let receipt_bytes = serde_json::to_vec(&receipt)
                .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
            let mut comparisons = vec![
                Compare::value(
                    self.coordination.controller_active_key(),
                    CompareOp::Equal,
                    self.authority.controller_id.clone(),
                ),
                Compare::lease(
                    self.coordination.controller_active_key(),
                    CompareOp::Equal,
                    self.authority.lease_id,
                ),
                Compare::create_revision(outcome_key.clone(), CompareOp::Equal, 0),
            ];
            if current_mod_revision == 0 {
                comparisons.push(Compare::create_revision(key.clone(), CompareOp::Equal, 0));
                comparisons.push(Compare::create_revision(
                    genesis_guard_key.clone(),
                    CompareOp::Equal,
                    0,
                ));
            } else {
                comparisons.push(Compare::mod_revision(
                    key.clone(),
                    CompareOp::Equal,
                    current_mod_revision,
                ));
                let guard_value = serde_json::to_vec(&expected.scope)
                    .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                comparisons.push(Compare::value(
                    genesis_guard_key.clone(),
                    CompareOp::Equal,
                    guard_value,
                ));
            }
            let session_binding = match &change {
                Change::Bootstrap { binding, .. } | Change::AddRecovering(binding) => Some(binding),
                Change::Exclude { requester, .. } => state.copies.get(requester),
                Change::MarkUnavailable { .. } => None,
                Change::Admit { allocation, .. }
                | Change::Assign { allocation, .. }
                | Change::Activate { allocation, .. } => state.copies.get(allocation),
                Change::Retire(_) => None,
            };
            if let Some(binding) = session_binding {
                let live_key = self.coordination.live_key(&binding.node);
                comparisons.push(Compare::value(
                    live_key,
                    CompareOp::Equal,
                    binding.session.sequence().to_string(),
                ));
            }
            if let Change::Admit { .. } = &change {
                let primary = state
                    .primary
                    .as_ref()
                    .ok_or(AuthorityError::InvalidEvidence)?;
                let primary_binding = state
                    .copies
                    .get(primary)
                    .ok_or(AuthorityError::InvalidEvidence)?;
                comparisons.push(Compare::value(
                    self.coordination.live_key(&primary_binding.node),
                    CompareOp::Equal,
                    primary_binding.session.sequence().to_string(),
                ));
            }
            if let Change::MarkUnavailable { owner, session } = &change {
                let binding = state
                    .copies
                    .get(owner)
                    .ok_or(AuthorityError::InvalidTransition(String::from(
                        "unavailable owner binding is absent",
                    )))?;
                let live_key = self.coordination.live_key(&binding.node);
                let live = self
                    .coordination
                    .kv_client()
                    .get(live_key.clone(), None)
                    .await
                    .map_err(|_| AuthorityError::Unavailable)?;
                match live.kvs().first() {
                    Some(kv) if kv.value() == session.sequence().to_string().as_bytes() => {
                        return Err(AuthorityError::StaleExpected);
                    }
                    Some(kv) => comparisons.push(Compare::mod_revision(
                        live_key,
                        CompareOp::Equal,
                        kv.mod_revision(),
                    )),
                    None => {
                        comparisons.push(Compare::create_revision(live_key, CompareOp::Equal, 0))
                    }
                }
            }
            let mut operations = vec![
                TxnOp::put(key, state_bytes, None),
                TxnOp::put(outcome_key, receipt_bytes, None),
                self.coordination.authoritative_input_marker_operation(),
            ];
            if current_mod_revision == 0 {
                let guard_value = serde_json::to_vec(&expected.scope)
                    .map_err(|error| AuthorityError::InvalidTransition(error.to_string()))?;
                operations.push(TxnOp::put(genesis_guard_key, guard_value, None));
            }
            if let Some(evidence) = Self::evidence(&change) {
                let evidence_key = self.evidence_key(&expected.scope, evidence);
                let evidence_revision = i64::try_from(evidence.record_revision().value())
                    .map_err(|_| AuthorityError::InvalidEvidence)?;
                if evidence_revision <= 0 {
                    return Err(AuthorityError::InvalidEvidence);
                }
                let consumed_key = self.coordination.namespaced_key(&format!(
                    "controller/allocation-evidence-consumed/{}/{}/{}/{}/{}/{}",
                    encode_segment(expected.scope.cluster_incarnation()),
                    encode_segment(expected.scope.resource().as_str()),
                    encode_segment(expected.scope.resource_incarnation()),
                    encode_segment(expected.scope.partition().as_str()),
                    encode_segment(expected.scope.placement_digest()),
                    encode_segment(evidence.record()),
                ));
                comparisons.push(Compare::mod_revision(
                    evidence_key,
                    CompareOp::Equal,
                    evidence_revision,
                ));
                comparisons.push(Compare::create_revision(
                    consumed_key.clone(),
                    CompareOp::Equal,
                    0,
                ));
                operations.push(TxnOp::put(consumed_key, expected.change.as_str(), None));
            }
            if crate::failpoints::controlled_error_or_abort("controller_allocation_before_txn")
                .is_err()
            {
                return Err(AuthorityError::Unavailable);
            }
            let response = self
                .coordination
                .client()
                .kv_client()
                .txn(Txn::new().when(comparisons).and_then(operations))
                .await;
            let response = match response {
                Ok(response) => response,
                Err(_) => {
                    return match self.read_outcome(&expected.scope, &expected.change).await? {
                        Some(receipt)
                            if receipt.request_digest
                                == Self::request_digest(&expected, &change)? =>
                        {
                            Ok(receipt)
                        }
                        Some(_) => Err(AuthorityError::Conflict),
                        None => Err(AuthorityError::UnknownCompletion),
                    };
                }
            };
            if !response.succeeded() {
                if let Some(receipt) = self.read_outcome(&expected.scope, &expected.change).await? {
                    return if receipt.request_digest == Self::request_digest(&expected, &change)? {
                        Ok(receipt)
                    } else {
                        Err(AuthorityError::Conflict)
                    };
                }
                return Err(AuthorityError::StaleExpected);
            }
            if crate::failpoints::controlled_error_or_abort("controller_allocation_after_txn")
                .is_err()
            {
                return Err(AuthorityError::UnknownCompletion);
            }
            let revision = response
                .header()
                .map(|header| header.revision())
                .filter(|revision| *revision > 0)
                .ok_or(AuthorityError::UnknownCompletion)?;
            let mut committed = receipt;
            committed.revision = RecordRevision::new(revision as u64);
            Ok(committed)
        })
    }

    fn resolve<'a>(
        &'a self,
        scope: &'a Scope,
        change: &'a ChangeId,
    ) -> AllocationFuture<'a, Resolution> {
        Box::pin(async move {
            self.read_outcome(scope, change)
                .await
                .map(|receipt| receipt.map_or(Resolution::Unknown, Resolution::Applied))
        })
    }

    fn changed<'a>(&'a self, seen: &'a AllocationState) -> AllocationFuture<'a, Invalidation> {
        Box::pin(async move {
            let (latest, _) = self.read_raw(&seen.scope).await?;
            if latest.revision != seen.revision {
                return Ok(Invalidation {
                    generation: latest.generation,
                });
            }
            let metadata_key = format!(
                "allocation/{}/{}/{}/{}/{}",
                encode_segment(seen.scope.cluster_incarnation()),
                encode_segment(seen.scope.resource().as_str()),
                encode_segment(seen.scope.resource_incarnation()),
                encode_segment(seen.scope.partition().as_str()),
                encode_segment(seen.scope.placement_digest()),
            );
            let start = super::Revision::new(
                i64::try_from(seen.revision.value())
                    .map_err(|_| AuthorityError::Unavailable)?
                    .checked_add(1)
                    .ok_or(AuthorityError::Unavailable)?,
            )
            .map_err(|_| AuthorityError::Unavailable)?;
            let mut watch = self
                .coordination
                .watch_metadata_from(&metadata_key, start)
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            watch
                .next()
                .await
                .map_err(|_| AuthorityError::Unavailable)?;
            let state = self.read_raw(&seen.scope).await?.0;
            Ok(Invalidation {
                generation: state.generation,
            })
        })
    }
}
