#![cfg(feature = "zookeeper")]

use clustodian::coordination::partition::{
    ActivationId, JoinId, PartitionCoordination, ProcessId, ReadyBinding, RoundId, Scope, Slot,
};
use clustodian::coordination::zookeeper::{ZookeeperCoordination, ZookeeperCoordinationConfig};
use clustodian::model::{PartitionId, ResourceId};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// End-to-end C02 conformance against a disposable authenticated ZooKeeper ensemble.
#[tokio::test]
#[ignore = "requires a disposable live ZooKeeper ensemble"]
async fn election_claim_readiness_withdrawal_and_readmission_are_fenced() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let config = || {
        ZookeeperCoordinationConfig::new(
            endpoints.clone(),
            "/clustodian-live-contract-v1",
            "digest",
            b"clustodian:secret".to_vec(),
            Duration::from_secs(10),
            Duration::from_secs(3),
        )
        .expect("valid configuration")
    };
    let first = ZookeeperCoordination::connect(config())
        .await
        .expect("first client");
    let second = ZookeeperCoordination::connect(config())
        .await
        .expect("second client");
    let race_scope = Scope::new(
        format!("cluster-{suffix}"),
        ResourceId::new("resource").expect("resource"),
        "resource-incarnation",
        PartitionId::new("initialization-race").expect("partition"),
        "sha256:fixture-configuration",
    )
    .expect("race scope");
    let (race_first, race_second) = tokio::join!(
        first.register(
            Slot::new(race_scope.clone(), 0),
            ProcessId::new("race-a").unwrap(),
        ),
        second.register(
            Slot::new(race_scope.clone(), 1),
            ProcessId::new("race-b").unwrap(),
        ),
    );
    race_first.expect("first concurrent scope registration");
    race_second.expect("second concurrent scope registration");
    let scope = Scope::new(
        format!("cluster-{suffix}"),
        ResourceId::new("resource").expect("resource"),
        "resource-incarnation",
        PartitionId::new("partition").expect("partition"),
        "sha256:fixture-configuration",
    )
    .expect("scope");
    let first_registration = first
        .register(
            Slot::new(scope.clone(), 0),
            ProcessId::new("participant-a").unwrap(),
        )
        .await
        .expect("register first participant");
    let first_member = first
        .register(
            Slot::new(scope.clone(), 0),
            ProcessId::new("participant-a").unwrap(),
        )
        .await
        .expect("create a fresh registration attempt witness");
    assert_ne!(first_registration, first_member);
    let second_member = second
        .register(
            Slot::new(scope.clone(), 1),
            ProcessId::new("participant-b").unwrap(),
        )
        .await
        .expect("register second participant");
    let first_candidate = first
        .join(&first_member, JoinId::new("join-a").unwrap())
        .await
        .expect("first candidacy");
    let before_second_join = first.observe(&scope).await.expect("initial observation");
    let second_candidate = second
        .join(&second_member, JoinId::new("join-b").unwrap())
        .await
        .expect("second candidacy");
    first
        .changed(&before_second_join)
        .await
        .expect("candidate watch invalidates observation");

    let election = first.observe(&scope).await.expect("ordered election");
    assert_eq!(election.election_order().len(), 2);
    assert_eq!(
        election.election_order()[0].process.as_str(),
        "participant-a"
    );
    let first_claim = first
        .acquire(
            &first_candidate,
            &election,
            RoundId::new("round-a").unwrap(),
        )
        .await
        .expect("first candidate claims epoch");

    let second_scope = Scope::new(
        format!("cluster-{suffix}"),
        ResourceId::new("resource").expect("resource"),
        "resource-incarnation",
        PartitionId::new("partition-2").expect("second partition"),
        "sha256:fixture-configuration",
    )
    .expect("second scope");
    let other_first = second
        .register(
            Slot::new(second_scope.clone(), 0),
            ProcessId::new("participant-b").unwrap(),
        )
        .await
        .expect("register independent shard participant");
    let other_candidate = second
        .join(&other_first, JoinId::new("join-b-shard2").unwrap())
        .await
        .expect("join independent shard");
    let other_view = second
        .observe(&second_scope)
        .await
        .expect("independent shard observation");
    let other_claim = second
        .acquire(
            &other_candidate,
            &other_view,
            RoundId::new("round-b-shard2").unwrap(),
        )
        .await
        .expect("independent shard claim");
    assert_eq!(other_claim.epoch(), 1);
    assert_eq!(first_claim.epoch(), 1);

    let second_view = second.observe(&scope).await.expect("second view");
    assert_eq!(
        second
            .acquire(
                &second_candidate,
                &second_view,
                RoundId::new("round-b").unwrap()
            )
            .await
            .expect_err("non-head candidate cannot claim"),
        clustodian::coordination::partition::Error::Conflict
    );
    let no_ready_yet = second.observe(&scope).await.expect("pre-ready observation");
    let (changed, advertised) = tokio::join!(
        second.changed(&no_ready_yet),
        first.advertise(
            &first_claim,
            ReadyBinding::new(ActivationId::new("activation-a").unwrap(), "http://a").unwrap(),
        ),
    );
    changed.expect("ready publication invalidates observation");
    advertised.expect("publish ready state");
    let ready = second.observe(&scope).await.expect("ready observation");
    assert_eq!(
        ready.ready_owner().expect("ready owner").process.as_str(),
        "participant-a"
    );

    first
        .withdraw(&first_member)
        .await
        .expect("atomic withdrawal");
    let after_withdrawal = second
        .observe(&scope)
        .await
        .expect("post-withdrawal observation");
    assert_eq!(after_withdrawal.election_order().len(), 1);
    assert_eq!(
        after_withdrawal.election_order()[0].process.as_str(),
        "participant-b"
    );
    let second_claim = second
        .acquire(
            &second_candidate,
            &after_withdrawal,
            RoundId::new("round-b2").unwrap(),
        )
        .await
        .expect("remaining candidate claims next epoch");
    assert_eq!(second_claim.epoch(), first_claim.epoch() + 1);
    second
        .advertise(
            &second_claim,
            ReadyBinding::new(ActivationId::new("activation-b").unwrap(), "http://b").unwrap(),
        )
        .await
        .expect("publish replacement ready state");
    second
        .tombstone_scope(&scope)
        .await
        .expect("scope guard tombstoned");
    second
        .tombstone_scope(&scope)
        .await
        .expect("scope tombstone is idempotent");
    assert_eq!(
        second.observe(&scope).await.unwrap_err(),
        clustodian::coordination::partition::Error::UnsupportedConfiguration
    );
    assert!(first.observe(&second_scope).await.is_ok());

    let raw_client = zookeeper_client::Client::connector()
        .with_session_timeout(Duration::from_secs(10))
        .with_connection_timeout(Duration::from_secs(3))
        .with_auth("digest", b"clustodian:secret")
        .connect(&endpoints)
        .await
        .expect("authenticated raw client");
    let encode = |value: &str| {
        value
            .as_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let descriptor = format!(
        "/clustodian-live-contract-v1/clusters/{}/resources/{}/{}/partitions/{}/descriptor",
        encode(scope.cluster_incarnation()),
        encode(scope.resource().as_str()),
        encode(scope.resource_incarnation()),
        encode(scope.partition().as_str()),
    );
    raw_client
        .delete(&descriptor, None)
        .await
        .expect("delete election descriptor while retaining external guard");
    assert_eq!(
        second
            .register(
                Slot::new(scope.clone(), 2),
                ProcessId::new("must-not-resurrect").unwrap(),
            )
            .await
            .unwrap_err(),
        clustodian::coordination::partition::Error::Conflict
    );
}
