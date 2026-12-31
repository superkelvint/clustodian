#![cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]

use clustodian::coordination::descriptor::{DescriptorError, DescriptorScope, DescriptorStore};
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

async fn exercise_descriptor_contract(store: &dyn DescriptorStore, scope: &DescriptorScope) {
    assert!(store.descriptor_read(scope).await.unwrap().is_none());
    assert!(matches!(
        store
            .descriptor_create(scope, String::new(), b"invalid".to_vec())
            .await,
        Err(DescriptorError::InvalidIdentity)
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

#[cfg(feature = "etcd-runtime")]
#[tokio::test]
async fn descriptor_contract_runs_against_etcd() {
    use clustodian::coordination::etcd::{EtcdConnectionOptions, EtcdCoordination};

    let scope = test_scope();
    let prefix = format!(
        "/clustodian-descriptor-conformance-{}",
        scope.cluster_incarnation()
    );
    let store = EtcdCoordination::connect_endpoints_with_options(
        [std::env::var("CLUSTODIAN_ETCD_TEST_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:2379".to_owned())],
        prefix,
        "descriptor-conformance".to_owned(),
        EtcdConnectionOptions::new(),
    )
    .await
    .unwrap();

    exercise_descriptor_contract(&store, &scope).await;
}

#[cfg(feature = "zookeeper")]
#[tokio::test]
async fn descriptor_contract_runs_against_zookeeper() {
    use clustodian::coordination::zookeeper::{
        ZookeeperCoordination, ZookeeperCoordinationConfig,
    };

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
    let store = ZookeeperCoordination::connect(config).await.unwrap();

    exercise_descriptor_contract(&store, &scope).await;
}
