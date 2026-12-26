//! Coordination backends used by the runtime layers.

//! Coordination backends used by the control-plane runtimes.

#[cfg(feature = "etcd-runtime")]
pub mod etcd;
#[cfg(feature = "partition-election")]
pub mod partition;
