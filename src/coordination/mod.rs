//! Coordination backends used by the control-plane runtimes.

#[cfg(any(feature = "etcd-runtime", feature = "partition-election"))]
pub mod session;
pub mod admin;
#[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
pub mod controller_snapshot;

#[cfg(feature = "allocation-core")]
pub mod allocation;
#[cfg(feature = "etcd-runtime")]
pub mod etcd;
#[cfg(any(feature = "partition-election", feature = "etcd-runtime"))]
pub mod descriptor;
#[cfg(any(feature = "partition-election", feature = "etcd-runtime"))]
pub mod partition;
#[cfg(any(feature = "etcd-runtime", feature = "partition-election"))]
pub mod observer;
#[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
pub mod participant;
#[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
pub mod participant_runtime;
#[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
pub mod portable;
#[cfg(feature = "zookeeper")]
pub mod zookeeper;
