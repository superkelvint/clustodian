//! Provider-neutral participant session liveness port and incarnation checks.

use crate::model::{InstanceId, SessionId};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// A sendable future returned by the participant session port.
pub type SessionFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, super::partition::Error>> + Send + 'a>>;

/// A provider-issued handle for one registered participant incarnation.
///
/// The fields are private so callers cannot manufacture session ownership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParticipantSessionGuard {
    pub(crate) instance_id: InstanceId,
    pub(crate) session_id: SessionId,
}

impl ParticipantSessionGuard {
    pub fn instance_id(&self) -> &InstanceId {
        &self.instance_id
    }

    pub const fn session_id(&self) -> SessionId {
        self.session_id
    }
}

/// Read-only description of one participant session visible to observers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParticipantSessionInfo {
    instance_id: InstanceId,
    session_id: SessionId,
}

impl ParticipantSessionInfo {
    pub(crate) fn new(instance_id: InstanceId, session_id: SessionId) -> Self {
        Self { instance_id, session_id }
    }

    pub fn instance_id(&self) -> &InstanceId {
        &self.instance_id
    }

    pub const fn session_id(&self) -> SessionId {
        self.session_id
    }
}

/// Backend-independent participant liveness and membership operations.
///
/// `live_instances` is a point-in-time listing of provider-visible live
/// sessions. It is not a coherent cluster snapshot and must not authorize a
/// multi-record controller commit by itself.
pub trait ParticipantSessionStore: Send + Sync {
    fn live_instances<'a>(&'a self) -> SessionFuture<'a, Vec<ParticipantSessionInfo>>;

    fn register_instance<'a>(
        &'a self,
        instance_id: InstanceId,
        lease_ttl: Duration,
    ) -> SessionFuture<'a, ParticipantSessionGuard>;

    fn session_current<'a>(
        &'a self,
        guard: &'a ParticipantSessionGuard,
    ) -> SessionFuture<'a, bool>;

    fn keep_alive<'a>(
        &'a self,
        guard: &'a ParticipantSessionGuard,
    ) -> SessionFuture<'a, ()>;

    fn close<'a>(&'a self, guard: &'a ParticipantSessionGuard) -> SessionFuture<'a, ()>;
}

/// Whether an operation's session is still the active incarnation.
pub(crate) const fn session_is_current(expected: SessionId, active: Option<SessionId>) -> bool {
    matches!(active, Some(active) if active.wire_value() == expected.wire_value())
}

#[cfg(test)]
mod tests {
    use super::session_is_current;
    use crate::model::SessionId;

    #[test]
    fn session_check_rejects_expired_and_replaced_incarnations() {
        let old = SessionId::from_wire_value(4);
        assert!(session_is_current(old, Some(old)));
        assert!(!session_is_current(old, None));
        assert!(!session_is_current(
            old,
            Some(SessionId::from_wire_value(5))
        ));
    }
}
