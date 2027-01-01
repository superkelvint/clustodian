//! Run one partition election workflow against either supported provider.

use clustodian::coordination::descriptor::DescriptorScope;
#[cfg(feature = "allocation-core")]
use clustodian::coordination::allocation::{
    AuthorityError, EvidenceEnvelope, Expected, Scope as AllocationScope,
    TrustedEvidenceVerifier,
};
#[cfg(feature = "allocation-core")]
use clustodian::controller::allocation::{AllocationOperation, ControllerAllocationWorker};
use clustodian::coordination::partition::{
    ActivationId, JoinId, ProcessId, ReadyBinding, RoundId, Scope, Slot,
};
use clustodian::model::{PartitionId, ResourceId};
use clustodian::transition::TransitionMessage;
use clustodian::{
    ClusterPorts, InstanceSpec, PlacementSpec, PortableBackendConfig, PortableCluster,
    PortableHandlerFuture, PortableTransitionHandler, ResourceSpec,
    ThrottleSpec,
};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

struct ExampleTransitionHandler;

impl PortableTransitionHandler for ExampleTransitionHandler {
    fn transition<'a>(&'a self, _message: &'a TransitionMessage) -> PortableHandlerFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(feature = "allocation-core")]
struct ExampleEvidenceVerifier;

#[cfg(feature = "allocation-core")]
impl TrustedEvidenceVerifier for ExampleEvidenceVerifier {
    fn issuer(&self) -> &str {
        "portable-example"
    }

    fn verify<'a>(
        &'a self,
        _envelope: &'a EvidenceEnvelope,
    ) -> clustodian::coordination::allocation::EvidenceFuture<'a> {
        Box::pin(async { Err(AuthorityError::InvalidEvidence) })
    }
}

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

    let cluster = Arc::new(PortableCluster::connect(config).await?);
    #[cfg(feature = "allocation-core")]
    let leadership = {
        use clustodian::coordination::portable::PortableControllerElectionConfig;
        let controller_run = format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        );
        match cluster.backend_kind() {
            clustodian::BackendKind::Etcd => PortableControllerElectionConfig::Etcd(
                clustodian::election::ControllerElectionConfig {
                    cluster: "portable-example".to_owned(),
                    controller_id: format!("portable-controller-{controller_run}"),
                    lease_ttl_ms: 5_000,
                },
            ),
            clustodian::BackendKind::Zookeeper => PortableControllerElectionConfig::Zookeeper {
                slot: Slot::new(
                    Scope::new(
                        format!("portable-example-{controller_run}"),
                        ResourceId::new("portable-controller")?,
                        "portable-controller-v1",
                        PartitionId::new("controller")?,
                        "sha256:portable-controller-v1",
                    )?,
                    0,
                ),
                process: ProcessId::new(format!("portable-controller-{controller_run}"))?,
                join_id: JoinId::new(format!("portable-controller-join-{controller_run}"))?,
                round: RoundId::new(format!("portable-controller-round-{controller_run}"))?,
            },
        }
    };
    #[cfg(feature = "allocation-core")]
    let leadership = Arc::new(ClusterPorts::acquire_controller_leadership(&*cluster, leadership).await?);
    #[cfg(feature = "allocation-core")]
    let allocation_leadership = leadership.allocation_token();

    #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
    let controller_task = {
        let task_cluster = Arc::clone(&cluster);
        let task_leadership = Arc::clone(&leadership);
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (ready, is_ready) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let ports: &dyn ClusterPorts = task_cluster.as_ref();
            let mut reconciler = ports
                .controller_reconciler()
                .on_ready(move || ready.send(()));
            let mut shutdown = Box::pin(async move { let _ = stopped.await; });
            reconciler.run_until(task_leadership.as_ref(), shutdown.as_mut()).await
        });
        is_ready.await?;
        (stop, task)
    };
    #[cfg(feature = "allocation-core")]
    {
        let result = run_portable_workflow(&*cluster, &allocation_leadership).await;
        #[cfg(feature = "etcd-runtime")]
        {
            let _ = controller_task.0.send(());
            let controller_result = controller_task.1.await;
            let mut leadership = Arc::try_unwrap(leadership)
                .map_err(|_| "portable controller leadership is still in use")?;
            let relinquish_result = leadership.relinquish().await;
            controller_result??;
            relinquish_result?;
        }
        #[cfg(not(feature = "etcd-runtime"))]
        {
            let mut leadership = Arc::try_unwrap(leadership)
                .map_err(|_| "portable controller leadership is still in use")?;
            leadership.relinquish().await?;
        }
        result
    }
    #[cfg(not(feature = "allocation-core"))]
    {
        run_portable_workflow(&*cluster).await
    }
}

async fn run_portable_workflow(
    cluster: &dyn ClusterPorts,
    #[cfg(feature = "allocation-core")]
    leadership: &clustodian::AllocationLeadership,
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
        .put_instance(InstanceSpec {
            instance_id: "portable-allocation".to_owned(),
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
    let transition = TransitionMessage {
        message_id: format!("portable-transition-{}", session.session_id().wire_value()),
        resource: "portable-resource".to_owned(),
        partition: "portable-resource_0".to_owned(),
        instance: session.instance_id().as_str().to_owned(),
        target_session: session.session_id().wire_value(),
        from: "OFFLINE".to_owned(),
        to: "STANDBY".to_owned(),
        message_type: "STATE_TRANSITION".to_owned(),
    };
    cluster.participant_transitions().enqueue(&transition).await?;
    let queue = cluster.participant_transitions().snapshot().await?;
    let queued = queue.messages.iter().any(|candidate| candidate == &transition);
    if !queued {
        return Err("participant transition queue did not return the enqueued message".into());
    }
    let runtime = cluster.participant_runtime(
        session.instance_id().clone(),
        clustodian::model::leader_standby(),
        Arc::new(ExampleTransitionHandler),
        std::time::Duration::from_secs(15),
    );
    if runtime.drain_pending_once(&session).await? != 1 {
        return Err("portable participant runtime did not complete one transition".into());
    }
    if cluster
        .participant_transitions()
        .current_state(&session, "portable-resource", "portable-resource_0")
        .await?
        .as_ref()
        .map(clustodian::model::State::as_str)
        != Some("STANDBY")
    {
        return Err("participant transition did not publish the resulting state".into());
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

    #[cfg(feature = "allocation-core")]
    {
        let allocation_scope = AllocationScope::new(
            scope.cluster_incarnation().to_owned(),
            scope.resource().clone(),
            scope.resource_incarnation().to_owned(),
            scope.partition().clone(),
            scope.configuration_digest().to_owned(),
        )?;
        cluster
            .assign_resource_authority(leadership, "portable-resource")
            .await?;
        let allocation_authority = cluster.allocation_runtime_authority(
            leadership.clone(),
            std::sync::Arc::new(ExampleEvidenceVerifier),
        )?;
        let allocation_session = cluster
            .sessions()
            .register_instance(
                clustodian::model::InstanceId::new("portable-allocation")?,
                std::time::Duration::from_secs(15),
            )
            .await?;
        let allocation_state = allocation_authority.read(&allocation_scope).await?;
        let expected = Expected {
            scope: allocation_scope,
            revision: allocation_state.revision,
            term: allocation_state.term,
            generation: allocation_state.generation,
            change: ChangeId::sequenced("portable-workflow", 1, "bootstrap")?,
        };
        let (request_handle, worker) = ControllerAllocationWorker::channel_dyn(
            allocation_authority,
            8,
        );
        let (stop_worker, stopped) = tokio::sync::oneshot::channel();
        let worker_task = tokio::spawn(worker.run_until(async move {
            let _ = stopped.await;
        }));
        let allocation_receipt = request_handle
            .submit(
                expected,
                AllocationOperation::AddRecovering {
                    store_uuid: "portable-store".to_owned(),
                    node: allocation_session.instance_id().clone(),
                    session: allocation_session.session_id(),
                },
            )
            .await?;
        let _ = stop_worker.send(());
        worker_task.await?;
        cluster.sessions().close(&allocation_session).await?;
        println!(
            "allocation generation {} committed",
            allocation_receipt.generation.value()
        );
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
