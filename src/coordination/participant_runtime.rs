//! Portable participant session and transition lifecycle.

use super::participant::{
    ParticipantTransitionClaim, ParticipantTransitionCompletion, ParticipantTransitionError,
    ParticipantTransitionStore, TransitionQueueVersion,
};
use super::observer::ParticipantObserver;
use super::session::{ParticipantSessionGuard, ParticipantSessionStore};
use crate::model::{InstanceId, State, StateModelDefinition};
use crate::transition::TransitionMessage;
use std::future::Future;
use std::pin::Pin;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;

const MAX_PORTABLE_IN_FLIGHT: usize = 32;

pub type PortableHandlerFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), PortableHandlerError>> + Send + 'a>>;

/// Application callback for one portable participant transition.
pub trait PortableTransitionHandler: Send + Sync {
    fn transition<'a>(&'a self, message: &'a TransitionMessage) -> PortableHandlerFuture<'a>;
}

/// A callback failure that either becomes ERROR state or leaves work retryable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PortableHandlerError {
    Application,
    Fatal(String),
}

/// Errors returned by the portable participant lifecycle.
#[derive(Debug)]
pub enum PortableParticipantError {
    Session(super::partition::Error),
    Transition(ParticipantTransitionError),
    Handler(String),
    InvalidMessage,
    Contention,
}

impl std::fmt::Display for PortableParticipantError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Session(error) => error.fmt(formatter),
            Self::Transition(error) => error.fmt(formatter),
            Self::Handler(error) => write!(formatter, "participant handler failed: {error}"),
            Self::InvalidMessage => formatter.write_str("invalid participant transition message"),
            Self::Contention => formatter.write_str("participant queue contention exceeded retry bound"),
        }
    }
}

impl std::error::Error for PortableParticipantError {}

impl PortableParticipantError {
    fn recoverable(&self) -> bool {
        matches!(
            self,
            Self::Session(
                super::partition::Error::Disconnected
                    | super::partition::Error::Expired
                    | super::partition::Error::Unavailable
                    | super::partition::Error::UnknownCompletion
            ) | Self::Transition(ParticipantTransitionError::Unavailable)
        )
    }
}

/// Shared session and transition loop for either coordination provider.
#[derive(Clone)]
pub struct PortableParticipantRuntime {
    sessions: Arc<dyn ParticipantSessionStore>,
    observer: Arc<dyn ParticipantObserver>,
    transitions: Arc<dyn ParticipantTransitionStore>,
    instance: InstanceId,
    model: StateModelDefinition,
    handler: Arc<dyn PortableTransitionHandler>,
    lease_ttl: Duration,
}

impl PortableParticipantRuntime {
    pub fn new(
        sessions: Arc<dyn ParticipantSessionStore>,
        observer: Arc<dyn ParticipantObserver>,
        transitions: Arc<dyn ParticipantTransitionStore>,
        instance: InstanceId,
        model: StateModelDefinition,
        handler: Arc<dyn PortableTransitionHandler>,
        lease_ttl: Duration,
    ) -> Self {
        Self { sessions, observer, transitions, instance, model, handler, lease_ttl }
    }

    /// Drain currently queued transitions for an already registered session.
    pub async fn drain_pending_once(
        &self,
        session: &ParticipantSessionGuard,
    ) -> Result<usize, PortableParticipantError> {
        if !self.sessions.session_current(session).await.map_err(PortableParticipantError::Session)? {
            return Err(PortableParticipantError::Session(super::partition::Error::Expired));
        }
        let mut completed = 0;
        let mut snapshot = self.transitions.snapshot().await.map_err(transition_error)?;
        loop {
            let Some(message) = snapshot.messages.iter().find(|message| {
                message.instance == self.instance.as_str() && !message.message_id.is_empty()
            }).cloned() else { return Ok(completed); };
            match self.process(session, &snapshot.version, &message).await? {
                ParticipantTransitionCompletion::Applied(_) => completed += 1,
                ParticipantTransitionCompletion::AlreadyCompleted => {}
                ParticipantTransitionCompletion::SessionLost => {
                    return Err(PortableParticipantError::Session(super::partition::Error::Expired));
                }
            }
            snapshot = self.transitions.snapshot().await.map_err(transition_error)?;
        }
    }

    /// Register, process transitions, keep the session alive, and close it on shutdown.
    pub async fn run_until<F>(self, shutdown: F) -> Result<(), PortableParticipantError>
    where
        F: Future<Output = ()> + Send,
    {
        let runtime = Arc::new(self);
        tokio::pin!(shutdown);
        loop {
            let session = 'registration: loop {
                tokio::select! {
                    () = shutdown.as_mut() => return Ok(()),
                    result = runtime.sessions.register_instance(runtime.instance.clone(), runtime.lease_ttl) => {
                        match result {
                            Ok(session) => break session,
                            Err(super::partition::Error::Conflict) => {
                                let current = tokio::select! {
                                    () = shutdown.as_mut() => return Ok(()),
                                    result = runtime.observer.live_instances() => result,
                                };
                                let current = match current {
                                    Ok(current) => current,
                                    Err(super::partition::Error::Disconnected
                                        | super::partition::Error::Expired
                                        | super::partition::Error::Unavailable
                                        | super::partition::Error::UnknownCompletion) => {
                                            tokio::select! {
                                                () = shutdown.as_mut() => return Ok(()),
                                                () = tokio::time::sleep(Duration::from_millis(250)) => {}
                                            }
                                            continue 'registration;
                                        }
                                    Err(error) => return Err(PortableParticipantError::Session(error)),
                                };
                                if !current.iter().any(|entry| entry.instance_id() == &runtime.instance) {
                                    return Err(PortableParticipantError::Session(super::partition::Error::Conflict));
                                }
                            }
                            Err(super::partition::Error::Disconnected
                                | super::partition::Error::Unavailable
                                | super::partition::Error::UnknownCompletion) => {}
                            Err(error) => return Err(PortableParticipantError::Session(error)),
                        }
                        tokio::select! {
                            () = shutdown.as_mut() => return Ok(()),
                            () = tokio::time::sleep(Duration::from_millis(250)) => {}
                        }
                    }
                }
            };
            let result = runtime.run_registered(&session, &mut shutdown).await;
            let close = runtime.sessions.close(&session).await.map_err(PortableParticipantError::Session);
            if result.is_ok() {
                return close;
            }
            let retry = result.as_ref().err().is_some_and(PortableParticipantError::recoverable);
            if !retry { return result; }
            tokio::select! {
                () = shutdown.as_mut() => return Ok(()),
                () = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }

    async fn run_registered<F>(
        self: &Arc<Self>,
        session: &ParticipantSessionGuard,
        shutdown: &mut std::pin::Pin<&mut F>,
    ) -> Result<(), PortableParticipantError>
    where
        F: Future<Output = ()> + Send,
    {
        let mut snapshot = self.transitions.snapshot().await.map_err(transition_error)?;
        let mut keepalive = tokio::time::interval(Duration::from_millis(250));
        let mut workers: JoinSet<(String, Result<ParticipantTransitionCompletion, PortableParticipantError>)> = JoinSet::new();
        let mut in_flight = BTreeSet::new();
        loop {
            for message in &snapshot.messages {
                if in_flight.len() >= MAX_PORTABLE_IN_FLIGHT { break; }
                if message.instance != self.instance.as_str() || message.message_id.is_empty() {
                    continue;
                }
                let key = format!("{}/{}", message.resource, message.partition);
                if !in_flight.insert(key.clone()) { continue; }
                let runtime = Arc::clone(self);
                let session = session.clone();
                let message = message.clone();
                let version = snapshot.version.clone();
                workers.spawn(async move {
                    let result = runtime.process(&session, &version, &message).await;
                    (key, result)
                });
            }
            let seen = snapshot.version.clone();
            tokio::select! {
                () = shutdown.as_mut() => {
                    self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                    return Ok(());
                },
                changed = self.transitions.changed(&seen) => {
                    match changed {
                        Ok(next) => snapshot = next,
                        Err(error) => {
                            self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                            return Err(transition_error(error));
                        }
                    }
                }
                _ = keepalive.tick() => {
                    if let Err(error) = self.sessions.keep_alive(session).await {
                        self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                        return Err(PortableParticipantError::Session(error));
                    }
                }
                joined = workers.join_next(), if !workers.is_empty() => {
                    match joined {
                        Some(Ok((key, Ok(ParticipantTransitionCompletion::SessionLost)))) => {
                            in_flight.remove(&key);
                            self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                            return Err(PortableParticipantError::Session(super::partition::Error::Expired));
                        }
                        Some(Ok((key, Ok(_)))) => {
                            in_flight.remove(&key);
                            snapshot = self.transitions.snapshot().await.map_err(transition_error)?;
                        }
                        Some(Ok((key, Err(error)))) => {
                            in_flight.remove(&key);
                            self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                            return Err(error);
                        }
                        Some(Err(error)) => {
                            self.drain_workers(session, &mut workers, &mut in_flight, &mut keepalive).await?;
                            return Err(PortableParticipantError::Handler(error.to_string()));
                        }
                        None => {}
                    }
                }
            }
        }
    }

    async fn drain_workers(
        &self,
        session: &ParticipantSessionGuard,
        workers: &mut JoinSet<(String, Result<ParticipantTransitionCompletion, PortableParticipantError>)>,
        in_flight: &mut BTreeSet<String>,
        keepalive: &mut tokio::time::Interval,
    ) -> Result<(), PortableParticipantError> {
        let mut failure = None;
        while !workers.is_empty() {
            tokio::select! {
                joined = workers.join_next() => match joined {
                    Some(Ok((key, Ok(ParticipantTransitionCompletion::SessionLost)))) => {
                        in_flight.remove(&key);
                        failure.get_or_insert(PortableParticipantError::Session(super::partition::Error::Expired));
                    }
                    Some(Ok((key, Ok(_)))) => { in_flight.remove(&key); }
                    Some(Ok((key, Err(error)))) => { in_flight.remove(&key); failure.get_or_insert(error); }
                    Some(Err(error)) => { failure.get_or_insert(PortableParticipantError::Handler(error.to_string())); }
                    None => break,
                },
                _ = keepalive.tick() => {
                    if let Err(error) = self.sessions.keep_alive(session).await {
                        failure.get_or_insert(PortableParticipantError::Session(error));
                    }
                }
            }
        }
        match failure { Some(error) => Err(error), None => Ok(()) }
    }

    async fn process(
        &self,
        session: &ParticipantSessionGuard,
        queue_version: &TransitionQueueVersion,
        message: &TransitionMessage,
    ) -> Result<ParticipantTransitionCompletion, PortableParticipantError> {
        let current = self.transitions.current_state(session, &message.resource, &message.partition)
            .await.map_err(transition_error)?
            .unwrap_or_else(|| self.model.initial_state().clone());
        let target = match crate::participant_policy::decide_participant_transition(
            &self.model, &current, session.session_id(), message,
        ).map_err(|_| PortableParticipantError::InvalidMessage)? {
            crate::participant_policy::ParticipantTransitionDecision::Apply { target } => target,
            crate::participant_policy::ParticipantTransitionDecision::Discard => {
                return self.discard(queue_version.clone(), message).await;
            }
        };
        let mut queue_version = queue_version.clone();
        let mut claim = None;
        for _ in 0..256 {
            match self.transitions.claim(session, message).await {
                Ok(ParticipantTransitionClaim::Claimed(version)) => { claim = Some(version); break; }
                Ok(ParticipantTransitionClaim::Withdrawn) => return Ok(ParticipantTransitionCompletion::AlreadyCompleted),
                Ok(ParticipantTransitionClaim::SessionLost) => {
                    let _ = self.discard(queue_version.clone(), message).await;
                    return Ok(ParticipantTransitionCompletion::SessionLost);
                }
                Err(ParticipantTransitionError::Stale) => {
                    let latest = self.transitions.snapshot().await.map_err(transition_error)?;
                    if !latest.messages.iter().any(|queued| queued == message) {
                        return Ok(ParticipantTransitionCompletion::AlreadyCompleted);
                    }
                    queue_version = latest.version;
                }
                Err(error) => return Err(transition_error(error)),
            }
        }
        let mut expected = claim.ok_or(PortableParticipantError::Contention)?;
        let result = self.handler.transition(message).await;
        let resulting_state = match result {
            Ok(()) if target.is_dropped() => None,
            Ok(()) => Some(target),
            Err(PortableHandlerError::Application) => Some(State::try_from("ERROR").expect("ERROR is valid")),
            Err(PortableHandlerError::Fatal(error)) => return Err(PortableParticipantError::Handler(error)),
        };
        for _ in 0..256 {
            match self.transitions.complete(session, &expected, message, resulting_state.clone()).await {
                Ok(outcome) => return Ok(outcome),
                Err(ParticipantTransitionError::Stale) => {
                    let latest = self.transitions.snapshot().await.map_err(transition_error)?;
                    if !latest.messages.iter().any(|queued| queued == message) {
                        return Ok(ParticipantTransitionCompletion::AlreadyCompleted);
                    }
                    expected = latest.version;
                }
                Err(error) => return Err(transition_error(error)),
            }
        }
        Err(PortableParticipantError::Contention)
    }

    async fn discard(
        &self,
        mut expected: TransitionQueueVersion,
        message: &TransitionMessage,
    ) -> Result<ParticipantTransitionCompletion, PortableParticipantError> {
        for _ in 0..256 {
            match self.transitions.discard(&expected, message).await {
                Ok(outcome) => return Ok(outcome),
                Err(ParticipantTransitionError::Stale) => {
                    let latest = self.transitions.snapshot().await.map_err(transition_error)?;
                    if !latest.messages.iter().any(|queued| queued == message) {
                        return Ok(ParticipantTransitionCompletion::AlreadyCompleted);
                    }
                    expected = latest.version;
                }
                Err(error) => return Err(transition_error(error)),
            }
        }
        Err(PortableParticipantError::Contention)
    }
}

fn transition_error(error: ParticipantTransitionError) -> PortableParticipantError {
    match error {
        ParticipantTransitionError::Invalid => PortableParticipantError::InvalidMessage,
        other => PortableParticipantError::Transition(other),
    }
}
