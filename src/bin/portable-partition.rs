//! Run one partition election workflow against either supported provider.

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
    cluster.sessions().close(&session).await?;
    let incarnation = format!(
        "portable-example-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    );
    let scope = Scope::new(
        incarnation.clone(),
        ResourceId::new("portable-resource")?,
        incarnation,
        PartitionId::new("partition-0")?,
        "sha256:portable-example-v1",
    )?;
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
    println!("{} elected for epoch {}", claim.process(), claim.epoch());
    Ok(())
}
