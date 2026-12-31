//! Administrative writes for controller-consumed cluster metadata.

use crate::coordination::admin::{
    instance_record, resource_record, AdminError, AdminFuture, AdminStore, InstanceRecord,
    TransitionLimitRecord, TransitionLimitSpec, TransitionLimitTarget, TransitionRebalanceType,
};
pub use crate::coordination::admin::{
    CrushTopologySpec, InstanceSpec, PlacementSpec, ResourceAuthority, ResourceSpec, ThrottleSpec,
};
use crate::coordination::etcd::{CoordinationError, EtcdCoordination};
use crate::election::ControllerAuthority;
use crate::model::{InstanceId, ResourceId};
use serde::{Deserialize, Serialize};

const ADMIN_CAS_RETRIES: usize = 32;

const INSTANCE_CONFIGS_KEY: &str = "controller/instance-configs";
const THROTTLES_KEY: &str = "controller/throttles";
const RESOURCE_AUTHORITY_PREFIX: &str = "controller/resource-authority/";

/// Writes normal controller metadata into a coordination namespace.
#[derive(Clone)]
pub struct ClusterAdmin {
    coordination: EtcdCoordination,
}

impl ClusterAdmin {
    /// Create an administrator for one coordination namespace.
    pub fn new(coordination: EtcdCoordination) -> Self {
        Self { coordination }
    }

    /// Establish the cluster identity consumed by administrative operations.
    pub async fn ensure_cluster(&self, cluster: &str) -> Result<(), CoordinationError> {
        if cluster != self.coordination.cluster()
            || cluster.trim().is_empty()
            || cluster.as_bytes().contains(&0)
        {
            return Err(CoordinationError::InvalidCluster);
        }
        if self
            .coordination
            .put_metadata_if_absent("controller/cluster", cluster)
            .await?
        {
            return Ok(());
        }

        let existing = self.coordination.get_metadata("controller/cluster").await?;
        if existing.and_then(|entry| entry.value().map(str::to_owned)) == Some(cluster.to_owned()) {
            Ok(())
        } else {
            Err(CoordinationError::InvalidCluster)
        }
    }

    /// Add or replace one controller-visible instance configuration.
    pub async fn put_instance(&self, spec: InstanceSpec) -> Result<(), CoordinationError> {
        let record = instance_record(spec).map_err(validation_error)?;
        let instance = InstanceId::new(record.name.clone())
            .map_err(|_| CoordinationError::InvalidKey)?;
        for _ in 0..ADMIN_CAS_RETRIES {
            let current = self.coordination.get_metadata(INSTANCE_CONFIGS_KEY).await?;
            let mut instances = decode_instances(current.as_ref())?;
            instances.retain(|record| record.name != instance.as_str());
            instances.push(record.clone());
            instances.sort_by(|left, right| left.name.cmp(&right.name));
            let mut existing = decode_instances(current.as_ref())?;
            existing.sort_by(|left, right| left.name.cmp(&right.name));
            if instances == existing {
                return Ok(());
            }
            let value =
                serde_json::to_string(&instances).map_err(|_| CoordinationError::InvalidValue)?;
            let applied = match current {
                Some(entry) => self
                    .coordination
                    .compare_and_put_metadata(INSTANCE_CONFIGS_KEY, entry.revision(), &value)
                    .await?
                    .applied(),
                None => {
                    self.coordination
                        .put_metadata_if_absent(INSTANCE_CONFIGS_KEY, &value)
                        .await?
                }
            };
            if applied {
                return Ok(());
            }
        }
        Err(CoordinationError::Contention)
    }

    /// Remove one instance from controller-visible configuration.
    pub async fn remove_instance(&self, instance_id: &str) -> Result<(), CoordinationError> {
        let instance =
            InstanceId::new(instance_id.to_owned()).map_err(|_| CoordinationError::InvalidKey)?;
        for _ in 0..ADMIN_CAS_RETRIES {
            let Some(current) = self.coordination.get_metadata(INSTANCE_CONFIGS_KEY).await? else {
                return Ok(());
            };
            let mut instances = decode_instances(Some(&current))?;
            if !instances
                .iter()
                .any(|record| record.name == instance.as_str())
            {
                return Ok(());
            }
            instances.retain(|record| record.name != instance.as_str());
            let value =
                serde_json::to_string(&instances).map_err(|_| CoordinationError::InvalidValue)?;
            if self
                .coordination
                .compare_and_put_metadata_if_live_absent(
                    INSTANCE_CONFIGS_KEY,
                    current.revision(),
                    &instance,
                    &value,
                )
                .await?
                .applied()
            {
                return Ok(());
            }
            if self.coordination.live_session(&instance).await?.is_some() {
                return Err(CoordinationError::InstanceStillLive(instance));
            }
        }
        Err(CoordinationError::Contention)
    }

    /// Add or replace one resource configuration in the controller metadata.
    pub async fn put_resource(&self, spec: ResourceSpec) -> Result<(), CoordinationError> {
        let record = resource_record(spec).map_err(validation_error)?;
        let resource = ResourceId::new(record.name.clone())
            .map_err(|_| CoordinationError::InvalidKey)?;
        let value = serde_json::to_string(&record).map_err(|_| CoordinationError::InvalidValue)?;
        let key = format!("controller/resources/{}", resource.as_str());
        if self
            .coordination
            .get_metadata(&key)
            .await?
            .and_then(|entry| entry.value().map(str::to_owned))
            .as_deref()
            == Some(value.as_str())
        {
            return Ok(());
        }
        self.coordination
            .put_planner_resource_metadata(&resource, &value)
            .await?;
        Ok(())
    }

    /// Permanently transfer one configured resource to the allocation coordinator.
    ///
    /// An absent authority record means `Planner` for backwards compatibility. The
    /// transfer is one-way so stale planner processes cannot regain publication
    /// authority after a restart or metadata replay.
    pub async fn assign_resource_to_controller(
        &self,
        authority: &ControllerAuthority,
        resource: &str,
    ) -> Result<(), CoordinationError> {
        let resource =
            ResourceId::new(resource.to_owned()).map_err(|_| CoordinationError::InvalidKey)?;
        let config_key = format!("controller/resources/{}", resource.as_str());
        if self.coordination.get_metadata(&config_key).await?.is_none() {
            return Err(CoordinationError::InvalidValue);
        }
        let key = format!("{RESOURCE_AUTHORITY_PREFIX}{}", resource.as_str());
        let value = serde_json::to_string(&ResourceAuthority::ControllerAssigned)
            .map_err(|_| CoordinationError::InvalidValue)?;
        let current = self.coordination.get_metadata(&key).await?;
        match current {
            Some(entry)
                if entry
                    .value()
                    .and_then(|value| serde_json::from_str::<ResourceAuthority>(value).ok())
                    == Some(ResourceAuthority::ControllerAssigned) =>
            {
                Ok(())
            }
            Some(_) => Err(CoordinationError::InvalidValue),
            None => {
                self.coordination
                    .put_controller_owned(authority, &key, value.into_bytes())
                    .await?;
                Ok(())
            }
        }
    }

    /// Resource deletion is intentionally disabled until tombstone lifecycle
    /// support can make the operation restart-safe.
    pub async fn remove_resource(&self, resource_id: &str) -> Result<(), CoordinationError> {
        ResourceId::new(resource_id.to_owned()).map_err(|_| CoordinationError::InvalidKey)?;
        Err(CoordinationError::ResourceDeletionDisabled)
    }

    /// Replace the controller transition throttle configuration.
    pub async fn put_throttles(
        &self,
        throttles: Vec<ThrottleSpec>,
    ) -> Result<(), CoordinationError> {
        if throttles
            .iter()
            .any(|throttle| throttle.max_in_flight == 0 || throttle.scope.trim().is_empty())
        {
            return Err(CoordinationError::InvalidValue);
        }
        let value =
            serde_json::to_string(&throttles).map_err(|_| CoordinationError::InvalidValue)?;
        self.coordination
            .put_metadata(THROTTLES_KEY, &value)
            .await?;
        Ok(())
    }

    /// Replace the typed controller transition throttle configuration.
    pub(crate) async fn put_transition_limits(
        &self,
        limits: Vec<TransitionLimitSpec>,
    ) -> Result<(), CoordinationError> {
        if limits.iter().any(|limit| limit.max_in_flight == 0) {
            return Err(CoordinationError::InvalidValue);
        }
        let records: Vec<_> = limits
            .into_iter()
            .map(TransitionLimitRecord::from)
            .collect();
        let value = serde_json::to_string(&records).map_err(|_| CoordinationError::InvalidValue)?;
        self.coordination
            .put_metadata(THROTTLES_KEY, &value)
            .await?;
        Ok(())
    }
}

impl AdminStore for ClusterAdmin {
    fn ensure_cluster<'a>(&'a self, cluster: String) -> AdminFuture<'a> {
        Box::pin(async move {
            ClusterAdmin::ensure_cluster(self, &cluster)
                .await
                .map_err(admin_error)
        })
    }

    fn put_instance<'a>(&'a self, spec: InstanceSpec) -> AdminFuture<'a> {
        Box::pin(async move {
            ClusterAdmin::put_instance(self, spec)
                .await
                .map_err(admin_error)
        })
    }

    fn remove_instance<'a>(&'a self, instance_id: String) -> AdminFuture<'a> {
        Box::pin(async move {
            ClusterAdmin::remove_instance(self, &instance_id)
                .await
                .map_err(admin_error)
        })
    }

    fn put_resource<'a>(&'a self, spec: ResourceSpec) -> AdminFuture<'a> {
        Box::pin(async move {
            ClusterAdmin::put_resource(self, spec)
                .await
                .map_err(admin_error)
        })
    }

    fn put_throttles<'a>(&'a self, throttles: Vec<ThrottleSpec>) -> AdminFuture<'a> {
        Box::pin(async move {
            ClusterAdmin::put_throttles(self, throttles)
                .await
                .map_err(admin_error)
        })
    }
}

fn admin_error(error: CoordinationError) -> AdminError {
    match error {
        CoordinationError::InvalidKey | CoordinationError::InvalidCluster => {
            AdminError::InvalidIdentity
        }
        CoordinationError::InvalidValue | CoordinationError::InvalidLeaseTtl => {
            AdminError::InvalidValue
        }
        CoordinationError::Contention | CoordinationError::RegistrationLost => {
            AdminError::Conflict
        }
        CoordinationError::InstanceStillLive(_) => AdminError::InstanceStillLive,
        CoordinationError::ResourceDeletionDisabled => AdminError::Unsupported,
        _ => AdminError::Unavailable,
    }
}

fn validation_error(error: AdminError) -> CoordinationError {
    match error {
        AdminError::InvalidIdentity => CoordinationError::InvalidKey,
        AdminError::InvalidValue => CoordinationError::InvalidValue,
        _ => CoordinationError::InvalidValue,
    }
}

fn decode_instances(
    entry: Option<&crate::coordination::etcd::MetadataEntry>,
) -> Result<Vec<InstanceRecord>, CoordinationError> {
    entry
        .and_then(|entry| entry.value())
        .map(serde_json::from_str)
        .transpose()
        .map_err(|_| CoordinationError::InvalidValue)
        .map(|instances| instances.unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::{
        decode_instances, CrushTopologySpec, TransitionLimitRecord, TransitionLimitSpec,
        TransitionLimitTarget, TransitionRebalanceType,
    };
    use crate::coordination::etcd::{MetadataEntry, Revision};
    use crate::model::{InstanceId, ResourceId};

    fn entry(value: &str) -> MetadataEntry {
        MetadataEntry {
            value: Some(value.to_owned()),
            revision: Revision::new(1).unwrap(),
        }
    }

    #[test]
    fn decodes_optional_instance_metadata_and_rejects_bad_json() {
        assert!(decode_instances(None).unwrap().is_empty());
        assert!(decode_instances(Some(&entry("[]"))).unwrap().is_empty());
        let instances =
            decode_instances(Some(&entry(r#"[{"name":"node-a","zone":"zone-a"}]"#))).unwrap();
        assert_eq!(instances[0].name, "node-a");
        assert_eq!(instances[0].zone, "zone-a");
        assert!(decode_instances(Some(&entry("not-json"))).is_err());
        let topology = CrushTopologySpec::new("/zone/instance", "zone", "instance");
        assert_eq!(topology.path, "/zone/instance");
        assert_eq!(topology.fault_zone_type, "zone");
        assert_eq!(topology.end_node_type, "instance");
    }

    #[test]
    fn transition_limits_encode_all_targets_and_rebalance_types() {
        let cases = [
            (
                TransitionLimitTarget::Cluster,
                TransitionRebalanceType::Any,
                ("CLUSTER", None, None, "ANY"),
            ),
            (
                TransitionLimitTarget::Resource(ResourceId::new("documents").unwrap()),
                TransitionRebalanceType::RecoveryBalance,
                ("RESOURCE", Some("documents"), None, "RECOVERY_BALANCE"),
            ),
            (
                TransitionLimitTarget::Instance(InstanceId::new("node-a").unwrap()),
                TransitionRebalanceType::LoadBalance,
                ("INSTANCE", None, Some("node-a"), "LOAD_BALANCE"),
            ),
        ];

        for (target, rebalance_type, expected) in cases {
            let record = TransitionLimitRecord::from(TransitionLimitSpec {
                target,
                rebalance_type,
                max_in_flight: 3,
            });
            assert_eq!(record.scope, expected.0);
            assert_eq!(record.resource.as_deref(), expected.1);
            assert_eq!(record.instance.as_deref(), expected.2);
            assert_eq!(record.rebalance_type, expected.3);
            assert_eq!(record.max_in_flight, 3);
        }
    }
}

