//! Provider-neutral participant transition queue operations.

use crate::model::{InstanceId, State};
use crate::transition::TransitionMessage;
use crate::coordination::session::ParticipantSessionGuard;
use std::future::Future;
use std::pin::Pin;

pub type ParticipantTransitionFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, ParticipantTransitionError>> + Send + 'a>>;

/// Opaque queue version. Values from different stores or queue incarnations
/// must never be compared by application policy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TransitionQueueVersion {
    provider: String,
    queue: String,
    token: String,
}

impl TransitionQueueVersion {
    pub(crate) fn new(
        provider: impl Into<String>,
        queue: impl Into<String>,
        token: impl Into<String>,
    ) -> Self {
        Self {
            provider: provider.into(),
            queue: queue.into(),
            token: token.into(),
        }
    }

    pub fn provider(&self) -> &str {
        &self.provider
    }

    pub(crate) fn parts(&self) -> (&str, &str, &str) {
        (&self.provider, &self.queue, &self.token)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParticipantTransitionSnapshot {
    pub messages: Vec<TransitionMessage>,
    pub version: TransitionQueueVersion,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParticipantTransitionClaim {
    Claimed(TransitionQueueVersion),
    Withdrawn,
    SessionLost,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParticipantTransitionCompletion {
    Applied(TransitionQueueVersion),
    AlreadyCompleted,
    SessionLost,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParticipantTransitionError {
    Unavailable,
    Stale,
    Invalid,
}

impl std::fmt::Display for ParticipantTransitionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Unavailable => "participant transition store is unavailable",
            Self::Stale => "participant transition queue or session changed",
            Self::Invalid => "participant transition data is invalid",
        })
    }
}

impl std::error::Error for ParticipantTransitionError {}

/// Provider boundary for participant transition delivery and completion.
///
/// Implementations fence claims and completion with the exact session guard.
/// Completion must remove the message and publish the optional current state
/// atomically with the queue-version check.
pub trait ParticipantTransitionStore: Send + Sync {
    fn enqueue<'a>(
        &'a self,
        message: &'a TransitionMessage,
    ) -> ParticipantTransitionFuture<'a, TransitionQueueVersion>;

    fn snapshot<'a>(&'a self) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot>;

    fn changed<'a>(
        &'a self,
        seen: &'a TransitionQueueVersion,
    ) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot>;

    fn claim<'a>(
        &'a self,
        session: &'a ParticipantSessionGuard,
        message: &'a TransitionMessage,
    ) -> ParticipantTransitionFuture<'a, ParticipantTransitionClaim>;

    fn current_state<'a>(
        &'a self,
        session: &'a ParticipantSessionGuard,
        resource: &'a str,
        partition: &'a str,
    ) -> ParticipantTransitionFuture<'a, Option<State>>;

    fn discard<'a>(
        &'a self,
        expected: &'a TransitionQueueVersion,
        message: &'a TransitionMessage,
    ) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion>;

    fn complete<'a>(
        &'a self,
        session: &'a ParticipantSessionGuard,
        expected: &'a TransitionQueueVersion,
        message: &'a TransitionMessage,
        resulting_state: Option<State>,
    ) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion>;

    fn instance_is_current<'a>(
        &'a self,
        instance: &'a InstanceId,
        session: &'a ParticipantSessionGuard,
    ) -> ParticipantTransitionFuture<'a, bool>;
}
