use super::{CompletionResult, CoordinationError, EtcdCoordination, PENDING_TRANSITIONS_KEY, Revision, TransitionClaim};
use crate::coordination::participant::{
    ParticipantTransitionClaim, ParticipantTransitionCompletion, ParticipantTransitionError,
    ParticipantTransitionFuture, ParticipantTransitionSnapshot, ParticipantTransitionStore,
    TransitionQueueVersion,
};
use crate::coordination::session::{session_is_current, ParticipantSessionGuard};
use crate::model::{InstanceId, PartitionId, ResourceId, State};
use crate::transition::TransitionMessage;

fn error(error: CoordinationError) -> ParticipantTransitionError {
    match error {
        CoordinationError::StaleRevision => ParticipantTransitionError::Stale,
        CoordinationError::InvalidKey | CoordinationError::InvalidValue => ParticipantTransitionError::Invalid,
        _ => ParticipantTransitionError::Unavailable,
    }
}

fn version(revision: Revision) -> TransitionQueueVersion {
    TransitionQueueVersion::new("etcd", PENDING_TRANSITIONS_KEY, revision.value().to_string())
}

impl ParticipantTransitionStore for EtcdCoordination {
    fn enqueue<'a>(&'a self, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, TransitionQueueVersion> {
        Box::pin(async move {
            self.inject_pending_transition(message).await.map(version).map_err(error)
        })
    }

    fn snapshot<'a>(&'a self) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot> {
        Box::pin(async move {
            let (messages, revision, _) = self.snapshot_and_watch_pending_transitions().await.map_err(error)?;
            Ok(ParticipantTransitionSnapshot { messages, version: version(revision) })
        })
    }

    fn changed<'a>(&'a self, seen: &'a TransitionQueueVersion) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot> {
        Box::pin(async move {
            loop {
                let (messages, revision, mut watch) = self.snapshot_and_watch_pending_transitions().await.map_err(error)?;
                let current = version(revision);
                if &current != seen {
                    return Ok(ParticipantTransitionSnapshot { messages, version: current });
                }
                watch.next().await.map_err(|_| ParticipantTransitionError::Unavailable)?;
            }
        })
    }

    fn claim<'a>(&'a self, session: &'a ParticipantSessionGuard, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, ParticipantTransitionClaim> {
        Box::pin(async move {
            match self.claim_pending_transition(session.instance_id(), session.session_id(), message).await.map_err(error)? {
                TransitionClaim::Claimed(revision) => Ok(ParticipantTransitionClaim::Claimed(version(revision))),
                TransitionClaim::Withdrawn => Ok(ParticipantTransitionClaim::Withdrawn),
                TransitionClaim::SessionLost => Ok(ParticipantTransitionClaim::SessionLost),
            }
        })
    }

    fn current_state<'a>(&'a self, session: &'a ParticipantSessionGuard, resource: &'a str, partition: &'a str) -> ParticipantTransitionFuture<'a, Option<State>> {
        Box::pin(async move {
            let resource = ResourceId::try_from(resource).map_err(|_| ParticipantTransitionError::Invalid)?;
            let partition = PartitionId::try_from(partition).map_err(|_| ParticipantTransitionError::Invalid)?;
            self.current_state(session.instance_id(), session.session_id(), &resource, &partition).await.map_err(error)
        })
    }

    fn discard<'a>(&'a self, expected: &'a TransitionQueueVersion, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion> {
        Box::pin(async move {
            let (provider, queue, token) = expected.parts();
            if provider != "etcd" || queue != PENDING_TRANSITIONS_KEY { return Err(ParticipantTransitionError::Invalid); }
            let revision = token.parse::<i64>().map_err(|_| ParticipantTransitionError::Invalid)?;
            let revision = Revision::new(revision).map_err(|_| ParticipantTransitionError::Invalid)?;
            match self.remove_pending_transition(revision, &message.message_id).await.map_err(error)? {
                true => {
                    let next = self.get_metadata(PENDING_TRANSITIONS_KEY).await.map_err(error)?
                        .ok_or(ParticipantTransitionError::Stale)?.revision();
                    Ok(ParticipantTransitionCompletion::Applied(version(next)))
                }
                false => Ok(ParticipantTransitionCompletion::AlreadyCompleted),
            }
        })
    }

    fn complete<'a>(&'a self, session: &'a ParticipantSessionGuard, expected: &'a TransitionQueueVersion, message: &'a TransitionMessage, resulting_state: Option<State>) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion> {
        Box::pin(async move {
            let (provider, queue, token) = expected.parts();
            if provider != "etcd" || queue != PENDING_TRANSITIONS_KEY {
                return Err(ParticipantTransitionError::Invalid);
            }
            let revision = token.parse::<i64>().map_err(|_| ParticipantTransitionError::Invalid)?;
            let revision = Revision::new(revision).map_err(|_| ParticipantTransitionError::Invalid)?;
            match self.complete_pending_transition(session.instance_id(), session.session_id(), revision, message, resulting_state.as_ref()).await.map_err(error)? {
                CompletionResult::Applied(revision) => Ok(ParticipantTransitionCompletion::Applied(version(revision))),
                CompletionResult::AlreadyCompleted => Ok(ParticipantTransitionCompletion::AlreadyCompleted),
                CompletionResult::SessionLost => Ok(ParticipantTransitionCompletion::SessionLost),
            }
        })
    }

    fn instance_is_current<'a>(&'a self, instance: &'a InstanceId, session: &'a ParticipantSessionGuard) -> ParticipantTransitionFuture<'a, bool> {
        Box::pin(async move {
            if instance != session.instance_id() { return Ok(false); }
            let active = self.live_session(instance).await.map_err(error)?;
            Ok(session_is_current(session.session_id(), active))
        })
    }
}
