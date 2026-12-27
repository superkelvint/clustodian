//! Request-driven controller worker for controller-assigned allocation changes.
//!
//! The worker owns the controller lease capability. Callers receive only a
//! bounded request handle and a committed receipt or an authority error.

use crate::coordination::allocation::{
    AllocationAuthority, AllocationId, AuthorityError, Change, CommittedChange, EvidenceChange,
    EvidenceEnvelope, Expected, StoreBinding,
};
use crate::coordination::etcd::EtcdAllocationAuthority;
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

/// Bounded handle for primary and framework allocation requests.
#[derive(Clone)]
pub struct AllocationWorkerHandle {
    sender: mpsc::Sender<Request>,
}

impl AllocationWorkerHandle {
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
    authority: EtcdAllocationAuthority,
    requests: mpsc::Receiver<Request>,
}

impl ControllerAllocationWorker {
    /// Build a worker and a bounded handle. Capacity is clamped to at least one.
    pub fn channel(
        authority: EtcdAllocationAuthority,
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

    /// Process requests until every request handle has been dropped.
    pub async fn run(self) {
        self.run_until(std::future::pending()).await;
    }

    /// Process requests until cancellation or until every request handle has
    /// been dropped.
    pub async fn run_until<F>(mut self, shutdown: F)
    where
        F: Future<Output = ()> + Send,
    {
        tokio::pin!(shutdown);
        loop {
            let request = tokio::select! {
                _ = &mut shutdown => break,
                request = self.requests.recv() => request,
            };
            let Some(request) = request else {
                break;
            };
            let result = match request.operation {
                AllocationOperation::AddRecovering {
                    store_uuid,
                    node,
                    session,
                } => {
                    self.authority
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
                AllocationOperation::Rebind(binding) => {
                    self.authority
                        .submit(request.expected, Change::Rebind(binding))
                        .await
                }
                AllocationOperation::Exclude { remove, envelope } => {
                    self.authority
                        .submit_verified(
                            request.expected,
                            EvidenceChange::Exclude { remove },
                            envelope,
                        )
                        .await
                }
                AllocationOperation::MarkUnavailable { owner, session } => {
                    self.authority
                        .submit(request.expected, Change::MarkUnavailable { owner, session })
                        .await
                }
                AllocationOperation::Retire(allocation) => {
                    self.authority
                        .submit(request.expected, Change::Retire(allocation))
                        .await
                }
                AllocationOperation::WithEvidence { change, envelope } => {
                    self.authority
                        .submit_verified(request.expected, change, envelope)
                        .await
                }
            };
            let _ = request.response.send(result);
        }
    }
}
