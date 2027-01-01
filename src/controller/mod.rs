//! Deterministic controller stages and provider-backed runtime workers.

#[cfg(feature = "allocation-core")]
mod allocation;
mod intermediate_state;
mod message_generation;
mod message_selection;
mod message_throttle;
#[cfg(feature = "etcd-runtime")]
mod runtime;

#[cfg(feature = "allocation-core")]
pub use allocation::{
    AllocationOperation, AllocationWorkerHandle, ControllerAllocationWorker, PrimaryRequests,
};
pub use intermediate_state::IntermediateState;
pub use message_generation::{generate_transitions, TransitionGenerationError};
pub use message_selection::{select_transitions, MessageSelectionError};
pub use message_throttle::{
    compute_intermediate_and_throttle, IntermediateThrottleError, IntermediateThrottleResult,
    OperationalPendingTransition, RebalanceType, ResourceTransitionInput,
    StateTransitionThrottleConfig, ThrottleScope,
};
#[cfg(feature = "etcd-runtime")]
pub(crate) use runtime::LeaderRunResult;
#[cfg(feature = "etcd-runtime")]
pub use runtime::{
    ControllerReconciler, ControllerRuntimeError, PortableControllerReconciler,
    PortableControllerRunExit, PublishedTransition,
};
