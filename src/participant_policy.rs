//! Provider-independent decisions for participant transition delivery.

use crate::model::{SessionId, State, StateModelDefinition};
use crate::transition::TransitionMessage;

/// The application-level outcome of validating one delivered transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParticipantTransitionDecision {
    /// The participant may invoke its application handler for this target.
    Apply { target: State },
    /// The message is stale, already satisfied, or not intended for this session.
    Discard,
}

/// Decide whether a delivered message is a legal next step for this participant.
///
/// This function is independent of the coordination provider. Queue removal,
/// session fencing, handler invocation, and state publication remain the
/// responsibility of the runtime using this policy.
pub fn decide_participant_transition(
    model: &StateModelDefinition,
    current: &State,
    session: SessionId,
    message: &TransitionMessage,
) -> Result<ParticipantTransitionDecision, ParticipantPolicyError> {
    if message.message_type != "STATE_TRANSITION"
        || message.target_session != session.wire_value()
    {
        return Ok(ParticipantTransitionDecision::Discard);
    }
    let from = State::try_from(message.from.as_str()).map_err(|_| ParticipantPolicyError)?;
    let target = State::try_from(message.to.as_str()).map_err(|_| ParticipantPolicyError)?;
    if current == &target
        || current != &from
        || model.next_state_toward(current, &target) != Some(&target)
    {
        return Ok(ParticipantTransitionDecision::Discard);
    }
    Ok(ParticipantTransitionDecision::Apply { target })
}

/// A participant message contained an invalid state name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParticipantPolicyError;

impl std::fmt::Display for ParticipantPolicyError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("participant transition contains an invalid state")
    }
}

impl std::error::Error for ParticipantPolicyError {}
