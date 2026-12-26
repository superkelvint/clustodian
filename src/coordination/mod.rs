//! Coordination backends used by the runtime layers.

//! Coordination backends used by the control-plane runtimes.

pub(crate) mod session;

#[cfg(feature = "controller-assigned")]
pub mod allocation;
#[cfg(feature = "etcd-runtime")]
pub mod etcd;
#[cfg(feature = "partition-election")]
pub mod partition;
#[cfg(feature = "zookeeper")]
pub mod zookeeper;
