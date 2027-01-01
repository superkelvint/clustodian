//! Run one partition election workflow against either supported provider.

use clustodian::coordination::descriptor::DescriptorScope;
use clustodian::coordination::partition::{
    ActivationId, JoinId, ProcessId, ReadyBinding, RoundId, Scope, Slot,
};
use clustodian::model::{PartitionId, ResourceId};
use clustodian::{
    ClusterPorts, InstanceSpec, PlacementSpec, PortableBackendConfig, PortableCluster,
    ResourceSpec, ThrottleSpec,
};
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend_name = std::env::var("CLUSTODIAN_BACKEND").unwrap_or_else(|_| "etcd".to_owned());
    let config = match backend_name.as_str() {
        "etcd" => PortableBackendConfig::Etcd {
            endpoints: vec![std::env::var("CLUSTODIAN_ETCD_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
            prefix: "/clustodian-portable-example".to_owned(),
            cluster: "portable-example".to_owned(),
            options: clustodian::coordination::etcd::EtcdConnectionOptions::new(),
        },
        "zookeeper" => {
            let config = clustodian::coordination::zookeeper::ZookeeperCoordinationConfig::new(
                std::env::var("CLUSTODIAN_ZOOKEEPER_ENDPOINT")
                    .unwrap_or_else(|_| "127.0.0.1:2181".to_owned()),
                "/clustodian-portable-example",
                "digest",
                std::env::var("CLUSTODIAN_ZOOKEEPER_AUTH")
                    .unwrap_or_else(|_| "clustodian:clustodian".to_owned())
                    .into_bytes(),
                std::time::Duration::from_secs(15),
                std::time::Duration::from_secs(5),
            )?;
            PortableBackendConfig::Zookeeper(config)
        }
        other => return Err(format!("unsupported CLUSTODIAN_BACKEND {other}").into()),
    };

    let cluster = PortableCluster::connect(config).await?;
    run_portable_workflow(&cluster).await
}

async fn run_portable_workflow(
    cluster: &dyn ClusterPorts,
) -> Result<(), Box<dyn std::error::Error>> {
    cluster.admin().ensure_cluster("portable-example".to_owned()).await?;
    cluster
        .admin()
        .put_instance(InstanceSpec {
            instance_id: "portable-replica".to_owned(),
            zone: "portable-zone".to_owned(),
        })
        .await?;
    cluster
        .admin()
        .put_resource(ResourceSpec {
            name: "portable-resource".to_owned(),
            partitions: 1,
            replicas: 1,
            state_model: "LeaderStandby".to_owned(),
            placement: PlacementSpec::Crush,
        })
        .await?;
    cluster
        .admin()
        .put_throttles(vec![ThrottleSpec {
            scope: "CLUSTER".to_owned(),
            rebalance_type: "ANY".to_owned(),
            max_in_flight: 1,
        }])
        .await?;
    let incarnation = format!(
        "portable-example-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let session = cluster
        .sessions()
        .register_instance(
            clustodian::model::InstanceId::new("portable-session")?,
            std::time::Duration::from_secs(15),
        )
        .await?;
    cluster.sessions().keep_alive(&session).await?;
    if !cluster.sessions().session_current(&session).await? {
        return Err("participant session was not current after registration".into());
    }
    let live_instances = cluster.observer().live_instances().await?;
    if !live_instances.iter().any(|instance| {
        instance.instance_id() == session.instance_id()
            && instance.session_id() == session.session_id()
    }) {
        return Err("observer did not see the registered participant session".into());
    }
    cluster.sessions().close(&session).await?;
    if cluster
        .observer()
        .live_instances()
        .await?
        .iter()
        .any(|instance| instance.instance_id() == session.instance_id())
    {
        return Err("observer still saw the participant session after close".into());
    }
    let descriptor_scope = DescriptorScope::new(
        incarnation.clone(),
        ResourceId::new("portable-resource")?,
        "portable-resource-v1",
    )?;
    let descriptor = cluster
        .descriptors()
        .descriptor_create(
            &descriptor_scope,
            "portable-descriptor-create".to_owned(),
            b"portable-descriptor".to_vec(),
        )
        .await?;
    let observed_descriptor = cluster
        .descriptors()
        .descriptor_read(&descriptor_scope)
        .await?;
    if observed_descriptor.as_ref().and_then(|record| record.value())
        != Some(&b"portable-descriptor"[..])
    {
        return Err("descriptor read did not return the created value".into());
    }
    let replaced_descriptor = cluster
        .descriptors()
        .descriptor_replace(
            &descriptor_scope,
            descriptor.version().clone(),
            "portable-descriptor-replace".to_owned(),
            b"portable-descriptor-v2".to_vec(),
        )
        .await?;
    let observed_replacement = cluster
        .descriptors()
        .descriptor_read(&descriptor_scope)
        .await?;
    if observed_replacement
        .as_ref()
        .and_then(|record| record.value())
        != Some(&b"portable-descriptor-v2"[..])
    {
        return Err("descriptor read did not return the replaced value".into());
    }
    let tombstone = cluster
        .descriptors()
        .descriptor_delete(
            &descriptor_scope,
            replaced_descriptor.version().clone(),
            "portable-descriptor-delete".to_owned(),
        )
        .await?;
    let observed_tombstone = cluster
        .descriptors()
        .descriptor_read(&descriptor_scope)
        .await?;
    if !matches!(observed_tombstone, Some(record) if record.value().is_none()) {
        return Err("descriptor delete did not leave a readable tombstone".into());
    }
    let scope = Scope::new(
        incarnation.clone(),
        ResourceId::new("portable-resource")?,
        incarnation,
        PartitionId::new("partition-0")?,
        "sha256:portable-example-v1",
    )?;
    #[cfg(feature = "allocation-core")]
    {
        let allocation = cluster.allocation_reader().read(&scope).await?;
        if allocation.scope != scope {
            return Err("allocation reader returned a different scope".into());
        }
    }
    let elections = cluster.partition_coordination();
    let member = elections
        .register(
            Slot::new(scope.clone(), 0),
            ProcessId::new("portable-replica")?,
        )
        .await?;
    let candidate = elections
        .join(&member, JoinId::new("portable-join")?)
        .await?;
    let observation = elections.observe(&scope).await?;
    let claim = elections
        .acquire(&candidate, &observation, RoundId::new("portable-round")?)
        .await?;
    elections
        .advertise(
            &claim,
            ReadyBinding::new(
                ActivationId::new("portable-activation")?,
                "http://127.0.0.1:9000",
            )?,
        )
        .await?;
    let readiness = elections.observe(&scope).await?;
    if readiness
        .ready_owner()
        .map(|owner| owner.process.as_str())
        != Some(claim.process().as_str())
    {
        return Err("elected participant was not visible as ready".into());
    }
    elections.withdraw(&member).await?;
    if elections.observe(&scope).await?.ready_owner().is_some() {
        return Err("withdrawn participant remained visible as ready".into());
    }
    println!(
        "{} completed epoch {} and withdrew with descriptor version {:?}",
        claim.process(),
        claim.epoch(),
        tombstone.version()
    );
    Ok(())
}
