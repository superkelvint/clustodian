//! Provider-neutral administrative command and configuration types.

use crate::model::{InstanceId, ResourceId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

/// A sendable future returned by an administrative provider.
pub type AdminFuture<'a> = Pin<Box<dyn Future<Output = Result<(), AdminError>> + Send + 'a>>;

/// Provider-neutral administrative failures.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AdminError {
    InvalidIdentity,
    InvalidValue,
    Conflict,
    InstanceStillLive,
    Unsupported,
    Unavailable,
}

impl std::fmt::Display for AdminError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidIdentity => formatter.write_str("administrative identity is invalid"),
            Self::InvalidValue => formatter.write_str("administrative value is invalid"),
            Self::Conflict => formatter.write_str("administrative update conflicts with current state"),
            Self::InstanceStillLive => formatter.write_str("instance still has a live session"),
            Self::Unsupported => formatter.write_str("administrative operation is unsupported"),
            Self::Unavailable => formatter.write_str("administrative provider is unavailable"),
        }
    }
}

impl std::error::Error for AdminError {}

/// Provider-neutral administrative operations used by the portable facade.
pub trait AdminStore: Send + Sync {
    fn ensure_cluster<'a>(&'a self, cluster: String) -> AdminFuture<'a>;
    fn put_instance<'a>(&'a self, spec: InstanceSpec) -> AdminFuture<'a>;
    fn remove_instance<'a>(&'a self, instance_id: String) -> AdminFuture<'a>;
    fn put_resource<'a>(&'a self, spec: ResourceSpec) -> AdminFuture<'a>;
    fn put_throttles<'a>(&'a self, throttles: Vec<ThrottleSpec>) -> AdminFuture<'a>;
}

#[cfg(all(test, feature = "etcd-runtime"))]
#[test]
fn etcd_admin_implements_the_provider_neutral_port() {
    fn assert_store<T: AdminStore>() {}
    assert_store::<crate::admin::ClusterAdmin>();
}

/// An instance configuration supplied to the controller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstanceSpec {
    pub instance_id: String,
    pub zone: String,
}

/// A controller transition throttle configuration.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ThrottleSpec {
    pub scope: String,
    pub rebalance_type: String,
    pub max_in_flight: usize,
}

/// A typed transition limit supplied by the application facade.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct TransitionLimitSpec {
    pub(crate) target: TransitionLimitTarget,
    pub(crate) rebalance_type: TransitionRebalanceType,
    pub(crate) max_in_flight: usize,
}

/// The target of a typed transition limit.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum TransitionLimitTarget {
    Cluster,
    Resource(ResourceId),
    Instance(InstanceId),
}

/// The class of transitions counted by a typed transition limit.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum TransitionRebalanceType {
    Any,
    RecoveryBalance,
    LoadBalance,
}

/// The placement strategy for a resource.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PlacementSpec {
    Crush,
    /// CRUSH placement using an explicit topology and fault-domain policy.
    CrushWithTopology { topology: CrushTopologySpec },
    SemiAuto {
        preference_lists: BTreeMap<String, Vec<String>>,
    },
}

/// The topology used by a topology-aware CRUSH resource.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CrushTopologySpec {
    pub path: String,
    pub fault_zone_type: String,
    pub end_node_type: String,
}

impl CrushTopologySpec {
    /// Construct a topology specification. Structural validation happens when
    /// the controller builds the rebalance topology.
    pub fn new(
        path: impl Into<String>,
        fault_zone_type: impl Into<String>,
        end_node_type: impl Into<String>,
    ) -> Self {
        Self {
            path: path.into(),
            fault_zone_type: fault_zone_type.into(),
            end_node_type: end_node_type.into(),
        }
    }
}

/// A resource configuration supplied to the controller.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ResourceSpec {
    pub name: String,
    pub partitions: usize,
    pub replicas: usize,
    pub state_model: String,
    pub placement: PlacementSpec,
}

/// The control plane that owns placement and transition publication for a resource.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceAuthority {
    /// The existing M10 planner owns placement and transition publication.
    Planner,
    /// The allocation coordinator owns placement and transition publication.
    ControllerAssigned,
}
