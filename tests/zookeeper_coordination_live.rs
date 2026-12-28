#![cfg(feature = "zookeeper")]

use clustodian::coordination::partition::{
    ActivationId, DescriptorScope, Error as CoordinationError, JoinId, PartitionCoordination,
    ProcessId, ReadyBinding, RoundId, Scope, Slot,
};
use clustodian::coordination::zookeeper::{ZookeeperCoordination, ZookeeperCoordinationConfig};
use clustodian::model::{PartitionId, ResourceId};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[tokio::test]
#[ignore = "requires a disposable live ZooKeeper ensemble"]
async fn round_replay_is_fenced_and_public_replica_descriptor_apis_work() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let client = ZookeeperCoordination::connect(
        ZookeeperCoordinationConfig::new(
            endpoints,
            "/clustodian-live-contract-v1",
            "digest",
            b"clustodian:secret".to_vec(),
            Duration::from_secs(10),
            Duration::from_secs(3),
        )
        .unwrap(),
    )
    .await
    .unwrap();
    let scope = Scope::new(
        format!("round-replay-{suffix}"),
        ResourceId::new("collection").unwrap(),
        "incarnation-a",
        PartitionId::new("shard-1").unwrap(),
        "configuration-a",
    )
    .unwrap();
    let registration = client
        .register(
            Slot::new(scope.clone(), 3),
            ProcessId::new("replica-a").unwrap(),
        )
        .await
        .unwrap();
    assert!(!registration.session_identity().is_empty());
    assert_eq!(client.registered(&scope).await.unwrap().len(), 1);
    let candidate = client
        .join(&registration, JoinId::new("join-a").unwrap())
        .await
        .unwrap();
    let first = client.observe(&scope).await.unwrap();
    let claim_a = client
        .acquire(&candidate, &first, RoundId::new("round-a").unwrap())
        .await
        .unwrap();
    assert_eq!(claim_a.epoch(), 1);
    assert_eq!(claim_a.session_identity(), registration.session_identity());
    client
        .advertise(
            &claim_a,
            ReadyBinding::new(
                ActivationId::new("activation-a").unwrap(),
                "http://replica-a",
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        client
            .observe(&scope)
            .await
            .unwrap()
            .ready_owner()
            .unwrap()
            .session_identity,
        registration.session_identity()
    );
    client
        .acquire(
            &candidate,
            &client.observe(&scope).await.unwrap(),
            RoundId::new("round-b").unwrap(),
        )
        .await
        .unwrap();
    let replay = client
        .acquire(
            &candidate,
            &client.observe(&scope).await.unwrap(),
            RoundId::new("round-a").unwrap(),
        )
        .await;
    assert_eq!(replay, Err(CoordinationError::StaleObservation));
    assert_eq!(
        client
            .observe(&scope)
            .await
            .unwrap()
            .claim()
            .unwrap()
            .epoch(),
        2
    );

    let descriptor_scope = DescriptorScope::new(
        scope.cluster_incarnation(),
        scope.resource().clone(),
        scope.resource_incarnation(),
    )
    .unwrap();
    assert_eq!(
        client.get_descriptor(&descriptor_scope).await.unwrap(),
        None
    );
    let descriptor = client
        .create_descriptor(&descriptor_scope, b"v1")
        .await
        .unwrap();
    assert_eq!(descriptor.version, 0);
    let descriptor = client
        .set_descriptor(&descriptor_scope, descriptor.version, b"v2")
        .await
        .unwrap();
    assert_eq!(descriptor.version, 1);
    assert_eq!(
        client
            .get_descriptor(&descriptor_scope)
            .await
            .unwrap()
            .unwrap(),
        descriptor
    );
    assert_eq!(
        client.set_descriptor(&descriptor_scope, 0, b"stale").await,
        Err(CoordinationError::Conflict)
    );
    client
        .delete_descriptor(&descriptor_scope, 1)
        .await
        .unwrap();
    assert_eq!(
        client.get_descriptor(&descriptor_scope).await.unwrap(),
        None
    );
}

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
    let old_candidate = first
        .join(&first_member, JoinId::new("join-a-old").unwrap())
        .await
        .expect("first candidacy");
    let old_view = first
        .observe(&scope)
        .await
        .expect("old candidate observation");
    let old_claim = first
        .acquire(
            &old_candidate,
            &old_view,
            RoundId::new("round-a-old").unwrap(),
        )
        .await
        .expect("old registration claims an epoch");
    first
        .advertise(
            &old_claim,
            ReadyBinding::new(ActivationId::new("activation-a-old").unwrap(), "http://old")
                .unwrap(),
        )
        .await
        .expect("old registration publishes readiness");

    let replacement_member = first
        .register(
            Slot::new(scope.clone(), 0),
            ProcessId::new("participant-a").unwrap(),
        )
        .await
        .expect("replace the live slot witness");
    assert_ne!(replacement_member, first_member);
    assert_eq!(
        first
            .advertise(
                &old_claim,
                ReadyBinding::new(
                    ActivationId::new("activation-a-stale").unwrap(),
                    "http://stale",
                )
                .unwrap(),
            )
            .await
            .unwrap_err(),
        clustodian::coordination::partition::Error::Expired,
        "replacement must revoke the old readiness grant",
    );
    let after_replacement = first
        .observe(&scope)
        .await
        .expect("replacement observation");
    assert!(after_replacement.election_order().is_empty());
    assert!(after_replacement.claim().is_none());
    assert!(after_replacement.ready_owner().is_none());
    assert_eq!(
        first
            .acquire(
                &old_candidate,
                &after_replacement,
                RoundId::new("round-a-replay").unwrap(),
            )
            .await
            .unwrap_err(),
        clustodian::coordination::partition::Error::Unavailable,
        "an old candidate cannot reacquire after slot replacement",
    );

    let first_candidate = first
        .join(&replacement_member, JoinId::new("join-a-new").unwrap())
        .await
        .expect("replacement registration enrolls a new candidate");
    let second_member = second
        .register(
            Slot::new(scope.clone(), 1),
            ProcessId::new("participant-b").unwrap(),
        )
        .await
        .expect("register second participant");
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
            RoundId::new("round-a-new").unwrap(),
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
    assert_eq!(old_claim.epoch(), 1);
    assert_eq!(first_claim.epoch(), 2);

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

    let waiting_on_predecessor = second
        .observe(&scope)
        .await
        .expect("second candidate waits");
    let (predecessor_change, withdrawal) = tokio::join!(
        second.changed(&waiting_on_predecessor),
        first.withdraw(&replacement_member),
    );
    predecessor_change.expect("predecessor deletion invalidates the waiting observation");
    withdrawal.expect("atomic withdrawal");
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

/// Execute the participant-elected coordination-v1 cases against a real
/// three-member ZooKeeper provider, including stale-session and stale-claim
/// controls.
#[tokio::test]
#[ignore = "requires a disposable live ZooKeeper ensemble"]
async fn coordination_v1_registration_and_claim_fixtures_execute_live() {
    use serde_json::Value;
    use std::fs;

    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/coordination-v1");
    let manifest: Value =
        serde_json::from_slice(&fs::read(root.join("manifest.json")).unwrap()).unwrap();
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let connect = || {
        ZookeeperCoordination::connect(
            ZookeeperCoordinationConfig::new(
                endpoints.clone(),
                "/clustodian-live-fixtures-v1",
                "digest",
                b"clustodian:secret".to_vec(),
                Duration::from_secs(10),
                Duration::from_secs(3),
            )
            .unwrap(),
        )
    };
    let first = connect().await.unwrap();
    let second = connect().await.unwrap();
    for entry in manifest["cases"].as_array().unwrap() {
        if !matches!(entry["operation"].as_str(), Some("registration" | "claim")) {
            continue;
        }
        let file = entry["file"].as_str().unwrap();
        let fixture: Value = serde_json::from_slice(&fs::read(root.join(file)).unwrap()).unwrap();
        let case_id = fixture["case_id"].as_str().unwrap();
        let scope = Scope::new(
            format!("fixture-{case_id}-{suffix}"),
            ResourceId::new("fixture-resource").unwrap(),
            "fixture-resource-i1",
            PartitionId::new(format!("partition-{case_id}")).unwrap(),
            "fixture-configuration",
        )
        .unwrap();
        let event = &fixture["events"][0];
        match fixture["operation"].as_str().unwrap() {
            "registration" if fixture["expected"]["outcome"] == "accepted" => {
                let registration = first
                    .register(
                        Slot::new(scope.clone(), 0),
                        ProcessId::new(event["process"].as_str().unwrap()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    registration.process().as_str(),
                    event["process"].as_str().unwrap()
                );
                assert_eq!(registration.slot().rank(), 0);
                assert!(first
                    .observe(&scope)
                    .await
                    .unwrap()
                    .election_order()
                    .is_empty());
            }
            "registration" => {
                let old = first
                    .register(
                        Slot::new(scope.clone(), 0),
                        ProcessId::new("node-a").unwrap(),
                    )
                    .await
                    .unwrap();
                let replacement = first
                    .register(
                        Slot::new(scope.clone(), 0),
                        ProcessId::new("node-a").unwrap(),
                    )
                    .await
                    .unwrap();
                assert_ne!(old, replacement, "{file}");
                assert_eq!(
                    first.join(&old, JoinId::new("attempt-old").unwrap()).await,
                    Err(clustodian::coordination::partition::Error::StaleObservation),
                    "negative control {file}",
                );
                assert!(first
                    .observe(&scope)
                    .await
                    .unwrap()
                    .election_order()
                    .is_empty());
            }
            "claim" if fixture["expected"]["outcome"] == "accepted" => {
                let registration = first
                    .register(
                        Slot::new(scope.clone(), 0),
                        ProcessId::new(event["process"].as_str().unwrap()).unwrap(),
                    )
                    .await
                    .unwrap();
                let candidate = first
                    .join(
                        &registration,
                        JoinId::new("fixture-claim-accepted").unwrap(),
                    )
                    .await
                    .unwrap();
                let initial_epoch = fixture["initial_state"]["epoch"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                for index in 0..initial_epoch {
                    let view = first.observe(&scope).await.unwrap();
                    first
                        .acquire(
                            &candidate,
                            &view,
                            RoundId::new(format!("fixture-seed-{index}")).unwrap(),
                        )
                        .await
                        .unwrap();
                }
                let view = first.observe(&scope).await.unwrap();
                let claim = first
                    .acquire(
                        &candidate,
                        &view,
                        RoundId::new(event["round"].as_str().unwrap()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    claim.epoch(),
                    fixture["expected"]["epoch"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                );
                assert_eq!(
                    claim.process().as_str(),
                    fixture["expected"]["owner"].as_str().unwrap()
                );
            }
            "claim" => {
                let first_registration = second
                    .register(
                        Slot::new(scope.clone(), 0),
                        ProcessId::new("node-b").unwrap(),
                    )
                    .await
                    .unwrap();
                let first_candidate = second
                    .join(
                        &first_registration,
                        JoinId::new("fixture-claim-stale-head").unwrap(),
                    )
                    .await
                    .unwrap();
                let initial_epoch = fixture["initial_state"]["epoch"]
                    .as_str()
                    .unwrap()
                    .parse::<u64>()
                    .unwrap();
                for index in 0..initial_epoch {
                    let view = second.observe(&scope).await.unwrap();
                    second
                        .acquire(
                            &first_candidate,
                            &view,
                            RoundId::new(format!("fixture-stale-seed-{index}")).unwrap(),
                        )
                        .await
                        .unwrap();
                }
                let second_registration = first
                    .register(
                        Slot::new(scope.clone(), 1),
                        ProcessId::new("node-a").unwrap(),
                    )
                    .await
                    .unwrap();
                let second_candidate = first
                    .join(
                        &second_registration,
                        JoinId::new("fixture-claim-stale-tail").unwrap(),
                    )
                    .await
                    .unwrap();
                let view = first.observe(&scope).await.unwrap();
                assert_eq!(
                    first
                        .acquire(
                            &second_candidate,
                            &view,
                            RoundId::new(event["round"].as_str().unwrap()).unwrap(),
                        )
                        .await
                        .unwrap_err(),
                    clustodian::coordination::partition::Error::Conflict,
                    "negative control {file}",
                );
                let final_view = second.observe(&scope).await.unwrap();
                let claim = final_view.claim().unwrap();
                assert_eq!(
                    claim.epoch(),
                    fixture["final_state"]["epoch"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                );
                assert_eq!(
                    claim.process().as_str(),
                    fixture["final_state"]["owner"].as_str().unwrap()
                );
            }
            _ => unreachable!(),
        }
    }
}

/// An event may arrive after the observation but before the one-shot watch is
/// installed. `changed` must resnapshot and observe the candidate change.
#[tokio::test]
#[ignore = "requires a disposable live ZooKeeper ensemble"]
async fn zookeeper_changed_recovers_candidate_event_before_watch_registration() {
    let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
        .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos();
    let connect = || {
        ZookeeperCoordination::connect(
            ZookeeperCoordinationConfig::new(
                endpoints.clone(),
                "/clustodian-live-lost-watch-v1",
                "digest",
                b"clustodian:secret".to_vec(),
                Duration::from_secs(10),
                Duration::from_secs(3),
            )
            .unwrap(),
        )
    };
    let observer = connect().await.unwrap();
    let participant = connect().await.unwrap();
    let scope = Scope::new(
        format!("lost-watch-{suffix}"),
        ResourceId::new("resource").unwrap(),
        "resource-incarnation",
        PartitionId::new("partition").unwrap(),
        "fixture-configuration",
    )
    .unwrap();
    let before = observer.observe(&scope).await.unwrap();
    let registration = participant
        .register(
            Slot::new(scope.clone(), 0),
            ProcessId::new("node-a").unwrap(),
        )
        .await
        .unwrap();
    participant
        .join(&registration, JoinId::new("join-a").unwrap())
        .await
        .unwrap();

    let invalidation = observer.changed(&before).await.unwrap();
    assert!(invalidation.generation > 0);
    let after = observer.observe(&scope).await.unwrap();
    assert_eq!(after.election_order().len(), 1);
    assert_eq!(after.election_order()[0].process.as_str(), "node-a");
}
