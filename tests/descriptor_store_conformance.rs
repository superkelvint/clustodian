#![cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]

use clustodian::coordination::descriptor::{DescriptorError, DescriptorScope};
use clustodian::{ClusterPorts, PortableBackendConfig, PortableCluster};
use clustodian::model::ResourceId;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn test_scope() -> DescriptorScope {
    let incarnation = format!(
        "descriptor-conformance-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system time is after the Unix epoch")
            .as_nanos()
    );
    DescriptorScope::new(
        incarnation.clone(),
        ResourceId::new("descriptor-resource").unwrap(),
        incarnation,
    )
    .unwrap()
}

async fn exercise_descriptor_contract(cluster: &dyn ClusterPorts, scope: &DescriptorScope) {
    let store = cluster.descriptors();
    assert!(matches!(
        store.descriptor_create(scope, String::new(), b"invalid".to_vec()).await,
        Err(DescriptorError::InvalidIdentity)
    ));
    assert!(matches!(
        store
            .descriptor_create(
                scope,
                "oversized".to_owned(),
                vec![0; clustodian::MAX_DESCRIPTOR_VALUE_BYTES + 1],
            )
            .await,
        Err(DescriptorError::CapacityExceeded)
    ));
    let created = store
        .descriptor_create(scope, "create".to_owned(), b"first".to_vec())
        .await
        .unwrap();
    assert_eq!(created.value(), Some(&b"first"[..]));

    let create_replay = store
        .descriptor_create(scope, "create".to_owned(), b"first".to_vec())
        .await
        .unwrap();
    assert_eq!(create_replay.version(), created.version());
    assert!(matches!(
        store
            .descriptor_create(scope, "create".to_owned(), b"changed".to_vec())
            .await,
        Err(DescriptorError::Conflict)
    ));

    let replaced = store
        .descriptor_replace(
            scope,
            created.version().clone(),
            "replace".to_owned(),
            b"second".to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(replaced.value(), Some(&b"second"[..]));

    let replace_replay = store
        .descriptor_replace(
            scope,
            created.version().clone(),
            "replace".to_owned(),
            b"second".to_vec(),
        )
        .await
        .unwrap();
    assert_eq!(replace_replay.version(), replaced.version());
    assert!(matches!(
        store
            .descriptor_replace(
                scope,
                created.version().clone(),
                "replace".to_owned(),
                b"changed".to_vec(),
            )
            .await,
        Err(DescriptorError::Conflict)
    ));
    assert!(matches!(
        store
            .descriptor_replace(
                scope,
                created.version().clone(),
                "stale-replace".to_owned(),
                b"third".to_vec(),
            )
            .await,
        Err(DescriptorError::Conflict)
    ));

    let deleted = store
        .descriptor_delete(scope, replaced.version().clone(), "delete".to_owned())
        .await
        .unwrap();
    assert_eq!(deleted.value(), None);

    let tombstone = store.descriptor_read(scope).await.unwrap().unwrap();
    assert_eq!(tombstone.value(), None);
    assert_eq!(tombstone.version(), deleted.version());

    let delete_replay = store
        .descriptor_delete(scope, replaced.version().clone(), "delete".to_owned())
        .await
        .unwrap();
    assert_eq!(delete_replay.version(), deleted.version());
    assert!(matches!(
        store
            .descriptor_delete(scope, created.version().clone(), "delete".to_owned())
            .await,
        Err(DescriptorError::Conflict)
    ));

    let listed = store
        .descriptors(scope.cluster_incarnation())
        .await
        .unwrap();
    assert!(listed
        .iter()
        .any(|record| record.scope() == scope && record.value().is_none()));
}

async fn exercise_receipt_capacity(store: &dyn DescriptorStore, scope: &DescriptorScope) {
    let mut current = store
        .descriptor_create(scope, "capacity-create".to_owned(), vec![0])
        .await
        .unwrap();
    for index in 1..clustodian::MAX_DESCRIPTOR_REQUESTS_PER_SCOPE {
        current = store
            .descriptor_replace(
                scope,
                current.version().clone(),
                format!("capacity-replace-{index}"),
                index.to_be_bytes().to_vec(),
            )
            .await
            .unwrap();
    }

    let replay = store
        .descriptor_create(scope, "capacity-create".to_owned(), vec![0])
        .await
        .unwrap();
    assert_eq!(replay.value(), Some(&[0][..]));
    assert!(matches!(
        store
            .descriptor_replace(
                scope,
                current.version().clone(),
                "capacity-overflow".to_owned(),
                b"overflow".to_vec(),
            )
            .await,
        Err(DescriptorError::CapacityExceeded)
    ));
}

#[cfg(feature = "etcd-runtime")]
#[tokio::test]
async fn descriptor_contract_runs_against_etcd() {
    use clustodian::coordination::etcd::EtcdConnectionOptions;

    let scope = test_scope();
    let prefix = format!(
        "/clustodian-descriptor-conformance-{}",
        scope.cluster_incarnation()
    );
    let cluster = PortableCluster::connect(PortableBackendConfig::Etcd {
        endpoints: vec![std::env::var("CLUSTODIAN_ETCD_TEST_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
        prefix,
        cluster: "descriptor-conformance".to_owned(),
        options: EtcdConnectionOptions::new(),
    })
    .await
    .unwrap();
    exercise_descriptor_contract(&cluster, &scope).await;
    exercise_receipt_capacity(cluster.descriptors(), &test_scope()).await;
}

#[cfg(feature = "zookeeper")]
#[tokio::test]
async fn descriptor_contract_runs_against_zookeeper() {
    use clustodian::coordination::zookeeper::ZookeeperCoordinationConfig;

    let scope = test_scope();
    let root = format!("/clustodian-{}", scope.cluster_incarnation());
    let config = ZookeeperCoordinationConfig::new(
        std::env::var("CLUSTODIAN_ZOOKEEPER_TEST_ENDPOINT")
            .unwrap_or_else(|_| "127.0.0.1:2181".to_owned()),
        root,
        "digest",
        b"clustodian:clustodian".to_vec(),
        Duration::from_secs(15),
        Duration::from_secs(5),
    )
    .unwrap();
    let cluster = PortableCluster::connect(PortableBackendConfig::Zookeeper(config))
        .await
        .unwrap();
    exercise_descriptor_contract(&cluster, &scope).await;
    exercise_receipt_capacity(cluster.descriptors(), &test_scope()).await;
}
