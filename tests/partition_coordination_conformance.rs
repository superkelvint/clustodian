#![cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]

use clustodian::coordination::partition::{
    ActivationId, Error, JoinId, ProcessId, ReadyBinding, RoundId, Scope, Slot,
};
use clustodian::{
    ClusterPorts, InstanceSpec, PlacementSpec, PortableBackendConfig, PortableCluster,
    ResourceSpec, ThrottleSpec,
};
use clustodian::model::{PartitionId, ResourceId};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn scope() -> Scope {
    let id = format!(
        "partition-conformance-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time is after the Unix epoch")
            .as_nanos()
    );
    Scope::new(
        id.clone(),
        ResourceId::new("portable-resource").unwrap(),
        "resource-incarnation-a",
        PartitionId::new("partition-0").unwrap(),
        "sha256:portable-fixture",
    )
    .unwrap()
}

async fn exercise_partition_contract(cluster: &dyn ClusterPorts, scope: &Scope) {
    let store = cluster.partition_coordination();
    let first = store
        .register(Slot::new(scope.clone(), 0), ProcessId::new("replica-a").unwrap())
        .await
        .unwrap();
    let second = store
        .register(Slot::new(scope.clone(), 1), ProcessId::new("replica-b").unwrap())
        .await
        .unwrap();
    assert_eq!(store.registered(scope).await.unwrap().len(), 2);

    let first_candidate = store
        .join(&first, JoinId::new("join-a").unwrap())
        .await
        .unwrap();
    let before_second_join = store.observe(scope).await.unwrap();
    store
        .join(&second, JoinId::new("join-b").unwrap())
        .await
        .unwrap();
    store.changed(&before_second_join).await.unwrap();

    let election = store.observe(scope).await.unwrap();
    assert_eq!(election.election_order().len(), 2);
    assert_eq!(election.election_order()[0].process.as_str(), "replica-a");
    let claim = store
        .acquire(&first_candidate, &election, RoundId::new("round-a").unwrap())
        .await
        .unwrap();
    assert_eq!(claim.epoch(), 1);
    let replay = store
        .acquire(&first_candidate, &election, RoundId::new("round-a").unwrap())
        .await
        .unwrap();
    assert_eq!(replay, claim);
    store
        .advertise(
            &claim,
            ReadyBinding::new(ActivationId::new("activation-a").unwrap(), "http://replica-a")
                .unwrap(),
        )
        .await
        .unwrap();
    let ready = store.observe(scope).await.unwrap();
    assert_eq!(ready.ready_owner().unwrap().process.as_str(), "replica-a");

    let independent_scope = Scope::new(
        scope.cluster_incarnation().to_owned(),
        scope.resource().clone(),
        scope.resource_incarnation().to_owned(),
        PartitionId::new("partition-1").unwrap(),
        scope.placement_digest().to_owned(),
    )
    .unwrap();
    let independent_member = store
        .register(
            Slot::new(independent_scope.clone(), 0),
            ProcessId::new("replica-c").unwrap(),
        )
        .await
        .unwrap();
    let independent_candidate = store
        .join(&independent_member, JoinId::new("join-c").unwrap())
        .await
        .unwrap();
    let independent_observation = store.observe(&independent_scope).await.unwrap();
    let independent_claim = store
        .acquire(
            &independent_candidate,
            &independent_observation,
            RoundId::new("round-c").unwrap(),
        )
        .await
        .unwrap();
    store
        .advertise(
            &independent_claim,
            ReadyBinding::new(
                ActivationId::new("activation-c").unwrap(),
                "http://replica-c",
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .observe(&independent_scope)
            .await
            .unwrap()
            .ready_owner()
            .unwrap()
            .process
            .as_str(),
        "replica-c"
    );
    assert_eq!(
        store
            .observe(scope)
            .await
            .unwrap()
            .ready_owner()
            .unwrap()
            .process
            .as_str(),
        "replica-a"
    );

    assert!(matches!(
        store.acquire(&first_candidate, &election, RoundId::new("stale-round").unwrap()).await,
        Err(Error::StaleObservation) | Err(Error::Conflict)
    ));
    store.withdraw(&first).await.unwrap();
    assert_eq!(store.registered(scope).await.unwrap().len(), 1);
    assert_eq!(
        store
            .observe(&independent_scope)
            .await
            .unwrap()
            .ready_owner()
            .unwrap()
            .process
            .as_str(),
        "replica-c"
    );
}

async fn exercise_admin_contract(cluster: &dyn ClusterPorts) {
    let admin = cluster.admin();
    admin.ensure_cluster("partition-conformance".to_owned()).await.unwrap();
    admin.ensure_cluster("partition-conformance".to_owned()).await.unwrap();
    let instance = InstanceSpec {
        instance_id: "replica-admin".to_owned(),
        zone: "zone-a".to_owned(),
    };
    admin.put_instance(instance.clone()).await.unwrap();
    admin.put_instance(instance).await.unwrap();
    let admin_instance = clustodian::model::InstanceId::new("replica-admin").unwrap();
    let live_admin_instance = cluster
        .sessions()
        .register_instance(admin_instance, Duration::from_secs(15))
        .await
        .unwrap();
    assert!(matches!(
        admin.remove_instance("replica-admin".to_owned()).await,
        Err(clustodian::coordination::admin::AdminError::InstanceStillLive)
    ));
    cluster.sessions().close(&live_admin_instance).await.unwrap();
    admin.remove_instance("replica-admin".to_owned()).await.unwrap();
    admin.remove_instance("replica-admin".to_owned()).await.unwrap();
    admin
        .put_instance(InstanceSpec {
            instance_id: "replica-admin".to_owned(),
            zone: "zone-a".to_owned(),
        })
        .await
        .unwrap();
    let resource = ResourceSpec {
        name: "admin-resource".to_owned(),
        partitions: 2,
        replicas: 1,
        state_model: "LeaderStandby".to_owned(),
        placement: PlacementSpec::Crush,
    };
    admin.put_resource(resource.clone()).await.unwrap();
    admin.put_resource(resource).await.unwrap();
    let throttles = vec![ThrottleSpec {
        scope: "CLUSTER".to_owned(),
        rebalance_type: "ANY".to_owned(),
        max_in_flight: 2,
    }];
    admin.put_throttles(throttles.clone()).await.unwrap();
    admin.put_throttles(throttles).await.unwrap();
}

async fn exercise_session_contract(cluster: &dyn ClusterPorts) {
    let instance = clustodian::model::InstanceId::new("presence-node").unwrap();
    assert!(cluster.observer().live_instances().await.unwrap().is_empty());
    let guard = cluster
        .sessions()
        .register_instance(instance.clone(), Duration::from_secs(15))
        .await
        .unwrap();
    assert!(cluster.sessions().session_current(&guard).await.unwrap());
    let observed = cluster.observer().live_instances().await.unwrap();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].instance_id(), &instance);
    assert_eq!(observed[0].session_id(), guard.session_id());
    cluster.sessions().keep_alive(&guard).await.unwrap();
    cluster.sessions().close(&guard).await.unwrap();
    assert!(!cluster.sessions().session_current(&guard).await.unwrap());
    assert!(cluster.observer().live_instances().await.unwrap().is_empty());
    let replacement = cluster
        .sessions()
        .register_instance(instance, Duration::from_secs(15))
        .await
        .unwrap();
    assert_ne!(guard.session_id(), replacement.session_id());
    assert!(matches!(
        cluster.sessions().close(&guard).await,
        Err(clustodian::coordination::partition::Error::Conflict)
    ));
    assert!(cluster.sessions().session_current(&replacement).await.unwrap());
    cluster.sessions().close(&replacement).await.unwrap();
}

#[cfg(feature = "etcd-runtime")]
#[tokio::test]
async fn partition_contract_runs_against_etcd() {
    use clustodian::coordination::etcd::EtcdConnectionOptions;

    let scope = scope();
    let cluster = PortableCluster::connect(PortableBackendConfig::Etcd {
        endpoints: vec![std::env::var("CLUSTODIAN_ETCD_TEST_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
        prefix: format!("/{}", scope.cluster_incarnation()),
        cluster: "partition-conformance".to_owned(),
        options: EtcdConnectionOptions::new(),
    })
    .await
    .unwrap();
    exercise_admin_contract(&cluster).await;
    exercise_session_contract(&cluster).await;
    exercise_partition_contract(&cluster, &scope).await;
}

#[cfg(feature = "zookeeper")]
#[tokio::test]
async fn partition_contract_runs_against_zookeeper() {
    use clustodian::coordination::zookeeper::ZookeeperCoordinationConfig;

    let scope = scope();
    let cluster = PortableCluster::connect(PortableBackendConfig::Zookeeper(
        ZookeeperCoordinationConfig::new(
            std::env::var("CLUSTODIAN_ZOOKEEPER_TEST_ENDPOINT")
                .unwrap_or_else(|_| "127.0.0.1:2181".to_owned()),
            format!("/{}", scope.cluster_incarnation()),
            "digest",
            b"clustodian:clustodian".to_vec(),
            Duration::from_secs(15),
            Duration::from_secs(5),
        )
        .unwrap(),
    ))
    .await
    .unwrap();
    exercise_admin_contract(&cluster).await;
    exercise_session_contract(&cluster).await;
    exercise_partition_contract(&cluster, &scope).await;
}
