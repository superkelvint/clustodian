//! Lease-scoped controller worker for controller-assigned allocation changes.
//!
//! The worker owns the controller lease capability. Callers receive only a
//! bounded request handle and a committed receipt or an authority error.

use crate::coordination::allocation::{
    AllocationId, AllocationRuntimeAuthority, AllocationState, AuthorityError, Change,
    CommittedChange, EvidenceChange, EvidenceEnvelope, Expected, StoreBinding,
};
use crate::coordination::allocation::{Phase, Scope};
use crate::model::{InstanceId, SessionId};
use std::collections::BTreeSet;
use std::future::Future;
use tokio::sync::{mpsc, oneshot};

/// A membership or evidence operation requested through the controller worker.
#[derive(Clone, Debug)]
pub enum AllocationOperation {
    AddRecovering {
        store_uuid: String,
        node: InstanceId,
        session: SessionId,
    },
    BeginRecovery(AllocationId),
    Rebind(StoreBinding),
    Exclude {
        remove: BTreeSet<AllocationId>,
        envelope: EvidenceEnvelope,
    },
    MarkUnavailable {
        owner: AllocationId,
        session: SessionId,
    },
    Retire(AllocationId),
    WithEvidence {
        change: EvidenceChange,
        envelope: EvidenceEnvelope,
    },
}

struct Request {
    expected: Expected,
    operation: AllocationOperation,
    response: oneshot::Sender<Result<CommittedChange, AuthorityError>>,
}

/// Restricted capability for data-plane callers. It cannot rebind, retire,
/// assign or activate an allocation.
#[derive(Clone)]
pub struct PrimaryRequests(AllocationWorkerHandle);

impl PrimaryRequests {
    /// Register a live store as recovering. The framework allocates its
    /// durable allocation identity; the caller cannot choose or reuse one.
    pub async fn add_recovering(
        &self,
        expected: Expected,
        store_uuid: String,
        node: InstanceId,
        session: SessionId,
    ) -> Result<CommittedChange, AuthorityError> {
        self.0
            .submit(
                expected,
                AllocationOperation::AddRecovering {
                    store_uuid,
                    node,
                    session,
                },
            )
            .await
    }

    pub async fn exclude(
        &self,
        expected: Expected,
        remove: BTreeSet<AllocationId>,
        envelope: EvidenceEnvelope,
    ) -> Result<CommittedChange, AuthorityError> {
        self.0
            .submit(expected, AllocationOperation::Exclude { remove, envelope })
            .await
    }

    pub async fn admit(
        &self,
        expected: Expected,
        allocation: AllocationId,
        envelope: EvidenceEnvelope,
    ) -> Result<CommittedChange, AuthorityError> {
        self.0
            .submit(
                expected,
                AllocationOperation::WithEvidence {
                    change: EvidenceChange::Admit(allocation),
                    envelope,
                },
            )
            .await
    }
}

/// Controller administration capability. Give participants only primary_requests().
#[derive(Clone)]
pub struct AllocationWorkerHandle {
    sender: mpsc::Sender<Request>,
}

impl AllocationWorkerHandle {
    pub fn primary_requests(&self) -> PrimaryRequests {
        PrimaryRequests(self.clone())
    }

    /// Submit one expected-revision operation and wait for its committed receipt.
    pub async fn submit(
        &self,
        expected: Expected,
        operation: AllocationOperation,
    ) -> Result<CommittedChange, AuthorityError> {
        let (response, receiver) = oneshot::channel();
        self.sender
            .send(Request {
                expected,
                operation,
                response,
            })
            .await
            .map_err(|_| AuthorityError::Unavailable)?;
        receiver
            .await
            .map_err(|_| AuthorityError::UnknownCompletion)?
    }
}

/// Single-owner worker that applies explicit allocation requests under the
/// active controller lease.
pub struct ControllerAllocationWorker {
    authority: Box<dyn AllocationRuntimeAuthority>,
    requests: mpsc::Receiver<Request>,
}

impl ControllerAllocationWorker {
    /// Build a worker and a bounded handle. Capacity is clamped to at least one.
    pub fn channel<A: AllocationRuntimeAuthority + 'static>(
        authority: A,
        capacity: usize,
    ) -> (AllocationWorkerHandle, Self) {
        Self::channel_dyn(Box::new(authority), capacity)
    }

    /// Build a worker from an authority selected by the application composition
    /// root. This keeps backend selection outside the shared worker policy.
    pub fn channel_dyn(
        authority: Box<dyn AllocationRuntimeAuthority>,
        capacity: usize,
    ) -> (AllocationWorkerHandle, Self) {
        let (sender, requests) = mpsc::channel(capacity.max(1));
        (
            AllocationWorkerHandle { sender },
            Self {
                authority,
                requests,
            },
        )
    }

    /// Process requests and supervise allocations for the lifetime of leadership.
    pub async fn run(self) {
        self.run_until(std::future::pending()).await;
    }

    /// Process requests and supervise allocations until cancellation or lease loss.
    pub async fn run_until<F>(mut self, shutdown: F)
    where
        F: Future<Output = ()> + Send,
    {
        // Dropping either future is safe. A request in flight loses its
        // response channel and must resolve its ChangeId before retrying.
        tokio::select! {
            _ = shutdown => {},
            _ = supervise(&self.authority) => {},
            _ = Self::process_requests(&self.authority, &mut self.requests) => {},
        }
    }

    async fn process_requests(
        authority: &dyn AllocationRuntimeAuthority,
        requests: &mut mpsc::Receiver<Request>,
    ) {
        loop {
            let request = requests.recv().await;
            let Some(request) = request else {
                // The request capability is independent from leadership
                // supervision. Keep the worker alive until its shutdown or
                // lease supervisor completes even after all handles are gone.
                return std::future::pending().await;
            };
            let result = match request.operation {
                AllocationOperation::AddRecovering {
                    store_uuid,
                    node,
                    session,
                } => {
                    authority
                        .submit(
                            request.expected,
                            Change::AllocateRecovering {
                                store_uuid,
                                node,
                                session,
                            },
                        )
                        .await
                }
                AllocationOperation::BeginRecovery(id) => {
                    authority
                        .submit(request.expected, Change::BeginRecovery(id))
                        .await
                }
                AllocationOperation::Rebind(binding) => {
                    authority
                        .submit(request.expected, Change::Rebind(binding))
                        .await
                }
                AllocationOperation::Exclude { remove, envelope } => {
                    authority
                        .submit_verified(
                            request.expected,
                            EvidenceChange::Exclude { remove },
                            envelope,
                        )
                        .await
                }
                AllocationOperation::MarkUnavailable { owner, session } => {
                    authority
                        .submit(request.expected, Change::MarkUnavailable { owner, session })
                        .await
                }
                AllocationOperation::Retire(allocation) => {
                    authority
                        .submit(request.expected, Change::Retire(allocation))
                        .await
                }
                AllocationOperation::WithEvidence { change, envelope } => {
                    authority
                        .submit_verified(request.expected, change, envelope)
                        .await
                }
            };
            let _ = request.response.send(result);
        }
    }
}

async fn supervise(authority: &dyn AllocationRuntimeAuthority) {
    let placements = authority
        .verifier()
        .map(|v| v.placements())
        .unwrap_or_default();
    if placements.is_empty() {
        return std::future::pending().await;
    }
    loop {
        for (scope, rank) in &placements {
            // A slow verifier cannot block other shards indefinitely. Every
            // retry starts from a linearizable read, including after timeout.
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                reconcile(authority, scope, rank),
            )
            .await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
}

async fn reconcile(
    authority: &dyn AllocationRuntimeAuthority,
    scope: &Scope,
    rank: &[InstanceId],
) -> Result<(), AuthorityError> {
    let state = authority.read(scope).await?;
    let verifier = authority
        .verifier()
        .ok_or(AuthorityError::InvalidEvidence)?;
    if let Some(owner) = &state.primary {
        let binding = state
            .copies
            .get(owner)
            .ok_or(AuthorityError::InvalidEvidence)?;
        if !authority.is_live(binding).await? {
            // Commit rechecks the old session is absent or replaced.
            authority
                .submit(
                    authority.next_reconciliation(&state).await?,
                    Change::MarkUnavailable {
                        owner: owner.clone(),
                        session: binding.session,
                    },
                )
                .await?;
            return Ok(());
        }
        if state.phase == Phase::Preparing {
            let mut retained = BTreeSet::new();
            for protected in &state.protected {
                let protected_binding = state
                    .copies
                    .get(protected)
                    .ok_or(AuthorityError::InvalidEvidence)?;
                if authority.is_live(protected_binding).await? {
                    retained.insert(protected.clone());
                }
            }
            if retained != state.protected {
                let change = EvidenceChange::RevisePreparing { retained };
                if let Some(envelope) = verifier.attest(&state, &change).await? {
                    authority
                        .submit_verified(
                            authority.next_reconciliation(&state).await?,
                            change,
                            envelope,
                        )
                        .await?;
                }
                return Ok(());
            }
            let change = EvidenceChange::Activate(owner.clone());
            if let Some(envelope) = verifier.attest(&state, &change).await? {
                authority
                    .submit_verified(
                        authority.next_reconciliation(&state).await?,
                        change,
                        envelope,
                    )
                    .await?;
            }
        }
        return Ok(());
    }
    if state.phase != Phase::Unavailable {
        return Ok(());
    }
    let mut eligible = Vec::new();
    for id in &state.protected {
        let binding = state
            .copies
            .get(id)
            .ok_or(AuthorityError::InvalidEvidence)?;
        if let Some(index) = rank.iter().position(|n| n == &binding.node) {
            if authority.is_live(binding).await? {
                eligible.push((index, id.clone()));
            }
        }
    }
    eligible.sort();
    for (_, allocation) in &eligible {
        // Liveness proposes a subset only. The attestation and transaction
        // must independently authorize the exact before and after sets.
        let retained = eligible
            .iter()
            .map(|(_, id)| id)
            .filter(|id| *id == allocation || Some(*id) != state.revoked_primary.as_ref())
            .cloned()
            .collect();
        let change = EvidenceChange::Assign {
            allocation: allocation.clone(),
            retained,
        };
        if let Some(envelope) = verifier.attest(&state, &change).await? {
            authority
                .submit_verified(
                    authority.next_reconciliation(&state).await?,
                    change,
                    envelope,
                )
                .await?;
            break;
        }
    }
    Ok(())
}
