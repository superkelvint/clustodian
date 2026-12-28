//! Pure participant session-incarnation validation shared by runtimes.

use crate::model::SessionId;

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
