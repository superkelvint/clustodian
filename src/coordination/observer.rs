//! Read-only participant membership views shared by coordination providers.

use crate::coordination::session::{ParticipantSessionInfo, SessionFuture};

/// Read-only view of live participant sessions.
pub trait ParticipantObserver: Send + Sync {
    /// Return a point-in-time list. This is not a coherent cluster snapshot.
    fn live_instances<'a>(&'a self) -> SessionFuture<'a, Vec<ParticipantSessionInfo>>;
}

