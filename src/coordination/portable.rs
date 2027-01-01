//! Provider-neutral application handle for portable administration, controller
//! reconciliation, participant workflows, allocation, descriptors, and elections.

use crate::coordination::admin::{AdminFuture, AdminStore};
use crate::coordination::descriptor::DescriptorStore;
use crate::coordination::observer::ParticipantObserver;
use crate::coordination::partition::PartitionCoordination;
use crate::coordination::session::ParticipantSessionStore;
use std::fmt;
use std::sync::Arc;

/// Provider-specific inputs required to campaign for controller leadership.
#[derive(Clone)]
pub enum PortableControllerElectionConfig {
    #[cfg(feature = "etcd-runtime")]
    Etcd(crate::election::ControllerElectionConfig),
    #[cfg(feature = "zookeeper")]
    Zookeeper {
        slot: crate::coordination::partition::Slot,
        process: crate::coordination::partition::ProcessId,
        join_id: crate::coordination::partition::JoinId,
        round: crate::coordination::partition::RoundId,
    },
}

/// Leadership acquired through the provider-neutral cluster handle.
///
/// Call [`relinquish`](Self::relinquish) during graceful shutdown. Dropping a
/// ZooKeeper capability schedules best-effort registration withdrawal when a
/// Tokio runtime is available.
pub enum PortableControllerLeadership {
    #[cfg(feature = "etcd-runtime")]
    Etcd(crate::election::Leadership),
    #[cfg(feature = "zookeeper")]
    Zookeeper {
        cluster: PortableCluster,
        scope: crate::coordination::partition::Scope,
        registration: PortableControllerRegistration,
        claim: crate::coordination::partition::EpochClaim,
    },
}

#[cfg(feature = "zookeeper")]
/// Opaque ZooKeeper registration retained by portable controller leadership.
/// Acquired values are released by the leadership capability.
pub struct PortableControllerRegistration {
    cluster: PortableCluster,
    registration: Option<crate::coordination::partition::Registration>,
}

#[cfg(feature = "zookeeper")]
impl PortableControllerRegistration {
    fn new(
        cluster: PortableCluster,
        registration: crate::coordination::partition::Registration,
    ) -> Self {
        Self { cluster, registration: Some(registration) }
    }

    async fn release(&mut self) -> Result<(), crate::coordination::partition::Error> {
        if let Some(current) = self.registration.as_ref() {
            self.cluster.partition_coordination().withdraw(current).await?;
            self.registration = None;
        }
        Ok(())
    }
}

#[cfg(feature = "zookeeper")]
impl Drop for PortableControllerRegistration {
    fn drop(&mut self) {
        let Some(registration) = self.registration.as_ref() else {
            return;
        };
        let registration = registration.clone();
        let cluster = self.cluster.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = cluster.partition_coordination().withdraw(&registration).await;
            });
        }
    }
}

#[cfg(feature = "allocation-core")]
impl PortableControllerLeadership {
    /// Return the opaque native token consumed by shared allocation ports.
    pub fn allocation_token(&self) -> AllocationLeadership {
        match self {
            #[cfg(feature = "etcd-runtime")]
            Self::Etcd(leadership) => AllocationLeadership::Etcd(leadership.authority()),
            #[cfg(feature = "zookeeper")]
            Self::Zookeeper { claim, .. } => AllocationLeadership::Zookeeper(claim.clone()),
        }
    }
}

impl crate::coordination::controller_snapshot::ControllerLeadership for PortableControllerLeadership {
    fn publication_fence(&self) -> crate::coordination::controller_snapshot::ControllerPublicationFence {
        match self {
            #[cfg(feature = "etcd-runtime")]
            Self::Etcd(leadership) => crate::coordination::controller_snapshot::ControllerPublicationFence::new("etcd", leadership.authority()),
            #[cfg(feature = "zookeeper")]
            Self::Zookeeper { claim, .. } => crate::coordination::controller_snapshot::ControllerPublicationFence::new("zookeeper", claim.clone()),
        }
    }

    fn lost<'a>(&'a self) -> crate::coordination::controller_snapshot::ControllerLeadershipLostFuture<'a> {
        Box::pin(async move {
            match self {
                #[cfg(feature = "etcd-runtime")]
                Self::Etcd(leadership) => leadership.lost().await,
                #[cfg(feature = "zookeeper")]
                Self::Zookeeper { cluster, scope, claim, .. } => loop {
                    let partitions = cluster.partition_coordination();
                    match partitions.observe(scope).await {
                        Ok(observation) if observation.claim() == Some(claim) => {
                            match partitions.changed(&observation).await {
                                Ok(_) => continue,
                                Err(crate::coordination::partition::Error::Unavailable)
                                | Err(crate::coordination::partition::Error::Disconnected) => {
                                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                                }
                                Err(_) => return,
                            }
                        }
                        Ok(_) => return,
                        Err(crate::coordination::partition::Error::Unavailable)
                        | Err(crate::coordination::partition::Error::Disconnected) => {
                            tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        }
                        Err(_) => return,
                    }
                },
            }
        })
    }

    fn relinquish<'a>(&'a mut self) -> crate::coordination::controller_snapshot::ControllerLeadershipReleaseFuture<'a> {
        Box::pin(async move {
            PortableControllerLeadership::relinquish(self)
                .await
                .map_err(|_| crate::coordination::controller_snapshot::ControllerLeadershipReleaseError::Unavailable)
        })
    }
}

impl PortableControllerLeadership {
    /// Release provider-native controller leadership and its registration.
    pub async fn relinquish(&mut self) -> Result<(), PortableControllerLeadershipError> {
        match self {
            #[cfg(feature = "etcd-runtime")]
            Self::Etcd(leadership) => leadership
                .relinquish()
                .await
                .map_err(PortableControllerLeadershipError::Etcd),
            #[cfg(feature = "zookeeper")]
            Self::Zookeeper { registration, .. } => registration
                .release()
                .await
                .map_err(PortableControllerLeadershipError::Zookeeper),
        }
    }
}

#[derive(Debug)]
pub enum PortableControllerLeadershipError {
    BackendMismatch,
    #[cfg(feature = "etcd-runtime")]
    Etcd(crate::election::ElectionError),
    #[cfg(feature = "zookeeper")]
    Zookeeper(crate::coordination::partition::Error),
}

impl fmt::Display for PortableControllerLeadershipError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BackendMismatch => formatter.write_str("controller election config does not match the connected backend"),
            #[cfg(feature = "etcd-runtime")]
            Self::Etcd(error) => fmt::Display::fmt(error, formatter),
            #[cfg(feature = "zookeeper")]
            Self::Zookeeper(error) => fmt::Display::fmt(error, formatter),
        }
    }
}
impl std::error::Error for PortableControllerLeadershipError {}

pub type ControllerLeadershipAcquireFuture<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<PortableControllerLeadership, PortableControllerLeadershipError>> + Send + 'a>>;

#[cfg(feature = "zookeeper")]
struct PendingControllerRegistration {
    cluster: PortableCluster,
    registration: Option<crate::coordination::partition::Registration>,
}

#[cfg(feature = "zookeeper")]
impl PendingControllerRegistration {
    fn new(
        cluster: PortableCluster,
        registration: crate::coordination::partition::Registration,
    ) -> Self {
        Self { cluster, registration: Some(registration) }
    }

    fn registration(&self) -> &crate::coordination::partition::Registration {
        self.registration.as_ref().expect("pending registration is present")
    }

    fn finish(mut self) -> PortableControllerRegistration {
        PortableControllerRegistration::new(
            self.cluster.clone(),
            self.registration.take().expect("pending registration is present"),
        )
    }
}

#[cfg(feature = "zookeeper")]
impl Drop for PendingControllerRegistration {
    fn drop(&mut self) {
        let Some(registration) = self.registration.take() else { return };
        let cluster = self.cluster.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = cluster.partition_coordination().withdraw(&registration).await;
            });
        }
    }
}

/// Provider selected when a portable cluster connection was created.
///
/// Applications can include this value in diagnostics without depending on a
/// provider implementation handle or branching their coordination policy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BackendKind {
    Etcd,
    Zookeeper,
}

impl BackendKind {
    /// Stable lowercase name for logs and configuration diagnostics.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Etcd => "etcd",
            Self::Zookeeper => "zookeeper",
        }
    }
}

impl fmt::Display for BackendKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Provider-issued leadership capability supplied by the application
/// composition root before building a shared allocation worker.
#[cfg(feature = "allocation-core")]
#[derive(Clone)]
pub enum AllocationLeadership {
    #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
    Etcd(crate::election::ControllerAuthority),
    #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
    Zookeeper(crate::coordination::partition::EpochClaim),
}

/// Connection choice for all currently portable coordination APIs.
#[derive(Clone, Debug)]
pub enum PortableBackendConfig {
    #[cfg(feature = "etcd-runtime")]
    Etcd {
        endpoints: Vec<String>,
        prefix: String,
        cluster: String,
        options: crate::coordination::etcd::EtcdConnectionOptions,
    },
    #[cfg(feature = "zookeeper")]
    Zookeeper(crate::coordination::zookeeper::ZookeeperCoordinationConfig),
}

/// Errors returned while connecting a portable coordination handle.
#[derive(Debug)]
pub enum PortableBackendError {
    #[cfg(feature = "etcd-runtime")]
    Etcd(crate::coordination::etcd::CoordinationError),
    #[cfg(feature = "zookeeper")]
    Zookeeper(crate::coordination::partition::Error),
}

impl fmt::Display for PortableBackendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(feature = "etcd-runtime")]
            Self::Etcd(error) => fmt::Display::fmt(error, formatter),
            #[cfg(feature = "zookeeper")]
            Self::Zookeeper(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for PortableBackendError {}

enum PortableStore {
    #[cfg(feature = "etcd-runtime")]
    Etcd(Arc<crate::coordination::etcd::EtcdCoordination>),
    #[cfg(feature = "zookeeper")]
    Zookeeper(Arc<crate::coordination::zookeeper::ZookeeperCoordination>),
}

/// Provider-neutral handle for portable cluster coordination workflows.
///
/// This handle deliberately exposes only ports implemented by both supported
/// providers. The existing [`crate::Cluster`] remains the compatibility facade
/// for the full etcd controller and participant runtime.
#[derive(Clone)]
pub struct PortableCluster {
    backend: Arc<PortableStore>,
    admin: Arc<dyn AdminStore>,
}

impl fmt::Debug for PortableCluster {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("PortableCluster { provider_ports: ready }")
    }
}

impl PortableCluster {
    /// Connect using the selected provider and expose its shared ports.
    pub async fn connect(config: PortableBackendConfig) -> Result<Self, PortableBackendError> {
        match config {
            #[cfg(feature = "etcd-runtime")]
            PortableBackendConfig::Etcd {
                endpoints,
                prefix,
                cluster,
                options,
            } => {
                let backend =
                    crate::coordination::etcd::EtcdCoordination::connect_endpoints_with_options(
                        endpoints, prefix, cluster, options,
                    )
                    .await
                    .map_err(PortableBackendError::Etcd)?;
                Ok(Self::from_etcd(backend))
            }
            #[cfg(feature = "zookeeper")]
            PortableBackendConfig::Zookeeper(config) => {
                let backend = crate::coordination::zookeeper::ZookeeperCoordination::connect(config)
                    .await
                    .map_err(PortableBackendError::Zookeeper)?;
                Ok(Self::from_zookeeper(backend))
            }
        }
    }

    /// Acquire provider-native controller leadership behind the portable handle.
    pub async fn acquire_controller_leadership(
        &self,
        config: PortableControllerElectionConfig,
    ) -> Result<PortableControllerLeadership, PortableControllerLeadershipError> {
        match (self.backend.as_ref(), config) {
            #[cfg(feature = "etcd-runtime")]
            (PortableStore::Etcd(backend), PortableControllerElectionConfig::Etcd(config)) => {
                let election = crate::election::ControllerElection::new(backend.as_ref().clone(), config)
                    .await
                    .map_err(PortableControllerLeadershipError::Etcd)?;
                let leadership = election.acquire().await.map_err(PortableControllerLeadershipError::Etcd)?;
                Ok(PortableControllerLeadership::Etcd(leadership))
            }
            #[cfg(feature = "zookeeper")]
            (PortableStore::Zookeeper(_), PortableControllerElectionConfig::Zookeeper { slot, process, join_id, round }) => {
                let scope = slot.scope().clone();
                let partitions = self.partition_coordination();
                let registration = partitions.register(slot, process).await.map_err(PortableControllerLeadershipError::Zookeeper)?;
                let cleanup = PendingControllerRegistration::new(self.clone(), registration);
                let registration = cleanup.registration();
                let candidate = match partitions.join(registration, join_id).await {
                    Ok(candidate) => candidate,
                    Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                };
                let mut observation = match partitions.observe(&scope).await {
                    Ok(observation) => observation,
                    Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                };
                let claim = loop {
                    let is_head = observation
                        .election_order()
                        .first()
                        .is_some_and(|head| {
                            &head.join_id == candidate.join_id()
                                && &head.process == candidate.registration().process()
                        });
                    let same_round_is_current = observation.claim().is_some_and(|current| {
                        current.process() == candidate.registration().process()
                            && current.session_identity() == candidate.registration().session_identity()
                            && current.round() == &round
                    });
                    if !is_head || (observation.claim().is_some() && !same_round_is_current) {
                        observation = match partitions.changed(&observation).await {
                            Ok(_) => match partitions.observe(&scope).await {
                                Ok(observation) => observation,
                                Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                            },
                            Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                        };
                        continue;
                    }
                    match partitions.acquire(&candidate, &observation, round.clone()).await {
                        Ok(claim) => break claim,
                        Err(error @ (crate::coordination::partition::Error::Conflict
                        | crate::coordination::partition::Error::StaleObservation)) => {
                            let current = match partitions.observe(&scope).await {
                                Ok(observation) => observation,
                                Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                            };
                            if current == observation {
                                return Err(PortableControllerLeadershipError::Zookeeper(error));
                            }
                            observation = current;
                        }
                        Err(error) => return Err(PortableControllerLeadershipError::Zookeeper(error)),
                    }
                };
                let registration = cleanup.finish();
                Ok(PortableControllerLeadership::Zookeeper {
                    cluster: self.clone(),
                    scope,
                    registration,
                    claim,
                })
            }
            _ => Err(PortableControllerLeadershipError::BackendMismatch),
        }
    }

    /// Campaign for etcd controller leadership for portable controller work.
    /// ZooKeeper controller authority comes from `PartitionCoordination` and
    /// therefore returns `None` here.
    #[cfg(feature = "etcd-runtime")]
    pub async fn acquire_etcd_leadership(
        &self,
        config: crate::election::ControllerElectionConfig,
    ) -> Result<Option<crate::election::Leadership>, crate::election::ElectionError> {
        match self.backend.as_ref() {
            PortableStore::Etcd(backend) => {
                let election = crate::election::ControllerElection::new(
                    backend.as_ref().clone(),
                    config,
                )
                .await?;
                Ok(Some(election.acquire().await?))
            }
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(_) => Ok(None),
        }
    }

    /// Return the provider selected for this connection.
    pub fn backend_kind(&self) -> BackendKind {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(_) => BackendKind::Etcd,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(_) => BackendKind::Zookeeper,
        }
    }

    /// Return the shared input snapshot port for the selected provider.
    pub fn controller_snapshots(&self) -> &dyn crate::coordination::controller_snapshot::ControllerSnapshotStore {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend.as_ref(),
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend.as_ref(),
        }
    }

    /// Return the provider's atomic controller output port.
    pub fn controller_outputs(&self) -> &dyn crate::coordination::controller_snapshot::ControllerOutputStore {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend.as_ref(),
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend.as_ref(),
        }
    }

    /// Build a controller loop over the shared provider-neutral ports.
    #[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
    pub fn controller_reconciler(&self) -> crate::controller::PortableControllerReconciler<'_> {
        crate::controller::PortableControllerReconciler::new(
            self.controller_snapshots(),
            self.controller_outputs(),
        )
    }

    #[cfg(feature = "etcd-runtime")]
    pub fn from_etcd(backend: crate::coordination::etcd::EtcdCoordination) -> Self {
        let backend = Arc::new(backend);
        let admin = Arc::new(crate::admin::ClusterAdmin::new((*backend).clone()));
        Self { backend: Arc::new(PortableStore::Etcd(backend)), admin }
    }

    #[cfg(feature = "zookeeper")]
    pub fn from_zookeeper(backend: crate::coordination::zookeeper::ZookeeperCoordination) -> Self {
        let backend = Arc::new(backend);
        let admin: Arc<dyn AdminStore> = backend.clone();
        Self { backend: Arc::new(PortableStore::Zookeeper(backend)), admin }
    }

    /// Access provider-neutral versioned descriptor operations.
    pub fn descriptors(&self) -> &dyn DescriptorStore {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Access provider-neutral participant election and readiness operations.
    pub fn partition_coordination(&self) -> &dyn PartitionCoordination {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Access provider-neutral cluster configuration operations.
    pub fn admin(&self) -> &dyn AdminStore {
        self.admin.as_ref()
    }

    /// Access provider-neutral participant session and membership operations.
    pub fn sessions(&self) -> &dyn ParticipantSessionStore {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Access provider-neutral transition queue operations for a participant.
    pub fn participant_transitions(&self) -> &dyn crate::coordination::participant::ParticipantTransitionStore {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Construct the provider-selected participant runtime from shared ports.
    pub fn participant_runtime(
        &self,
        instance: crate::model::InstanceId,
        model: crate::model::StateModelDefinition,
        handler: Arc<dyn crate::coordination::participant_runtime::PortableTransitionHandler>,
        lease_ttl: std::time::Duration,
    ) -> crate::coordination::participant_runtime::PortableParticipantRuntime {
        let (sessions, observer, transitions): (
            Arc<dyn ParticipantSessionStore>,
            Arc<dyn ParticipantObserver>,
            Arc<dyn crate::coordination::participant::ParticipantTransitionStore>,
        ) = match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => {
                let sessions: Arc<dyn ParticipantSessionStore> = Arc::clone(backend);
                let observer: Arc<dyn ParticipantObserver> = Arc::clone(backend);
                let transitions: Arc<dyn crate::coordination::participant::ParticipantTransitionStore> = Arc::clone(backend);
                (sessions, observer, transitions)
            }
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => {
                let sessions: Arc<dyn ParticipantSessionStore> = Arc::clone(backend);
                let observer: Arc<dyn ParticipantObserver> = Arc::clone(backend);
                let transitions: Arc<dyn crate::coordination::participant::ParticipantTransitionStore> = Arc::clone(backend);
                (sessions, observer, transitions)
            }
        };
        crate::coordination::participant_runtime::PortableParticipantRuntime::new(
            sessions, observer, transitions, instance, model, handler, lease_ttl,
        )
    }

    /// Access provider-neutral allocation state reads when allocation support
    /// is enabled for both the selected backend and the crate build.
    #[cfg(feature = "allocation-core")]
    pub fn allocation_reader(&self) -> &dyn crate::coordination::allocation::AllocationReader {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Build a ZooKeeper allocation writer from a controller claim acquired on
    /// this portable handle's ZooKeeper connection.
    #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
    pub fn zookeeper_allocation_authority(
        &self,
        claim: crate::coordination::partition::EpochClaim,
    ) -> Result<crate::coordination::zookeeper::ZookeeperAllocationAuthority, crate::coordination::allocation::AuthorityError> {
        match self.backend.as_ref() {
            PortableStore::Zookeeper(backend) => {
                crate::coordination::zookeeper::ZookeeperAllocationAuthority::new(
                    Arc::clone(backend),
                    claim,
                )
            }
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(_) => Err(crate::coordination::allocation::AuthorityError::Unavailable),
        }
    }

    /// Build an etcd allocation authority from an active etcd leadership token.
    #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
    pub fn etcd_allocation_authority(
        &self,
        authority: crate::election::ControllerAuthority,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        match self.backend.as_ref() {
            PortableStore::Etcd(backend) => {
                let authority = crate::coordination::etcd::EtcdAllocationAuthority::new(
                    backend.as_ref().clone(),
                    authority,
                )?;
                Ok(Box::new(authority))
            }
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(_) => {
                Err(crate::coordination::allocation::AuthorityError::Unavailable)
            }
        }
    }

    /// Build an etcd runtime authority for the shared controller worker.
    #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
    pub fn etcd_allocation_runtime_authority(
        &self,
        authority: crate::election::ControllerAuthority,
        verifier: Arc<dyn crate::coordination::allocation::TrustedEvidenceVerifier>,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationRuntimeAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        let authority = match self.backend.as_ref() {
            PortableStore::Etcd(backend) => {
                crate::coordination::etcd::EtcdAllocationAuthority::new(
                    backend.as_ref().clone(),
                    authority,
                )?
                .with_evidence_verifier(verifier)?
            }
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(_) => {
                return Err(crate::coordination::allocation::AuthorityError::Unavailable)
            }
        };
        Ok(Box::new(authority))
    }

    /// Build a verifier-backed ZooKeeper authority for the shared allocation
    /// controller worker. The caller supplies the trusted framework verifier
    /// at the application composition root.
    #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
    pub fn zookeeper_allocation_runtime_authority(
        &self,
        claim: crate::coordination::partition::EpochClaim,
        verifier: Arc<dyn crate::coordination::allocation::TrustedEvidenceVerifier>,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationRuntimeAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        match self.backend.as_ref() {
            PortableStore::Zookeeper(backend) => {
                let authority = crate::coordination::zookeeper::ZookeeperAllocationAuthority::new(
                    Arc::clone(backend),
                    claim,
                )?
                .with_evidence_verifier(verifier)?;
                Ok(Box::new(authority))
            }
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(_) => Err(crate::coordination::allocation::AuthorityError::Unavailable),
        }
    }

    /// Access read-only participant membership without session write methods.
    pub fn observer(&self) -> &dyn ParticipantObserver {
        match self.backend.as_ref() {
            #[cfg(feature = "etcd-runtime")]
            PortableStore::Etcd(backend) => backend,
            #[cfg(feature = "zookeeper")]
            PortableStore::Zookeeper(backend) => backend,
        }
    }

    /// Construct the runtime authority selected by this portable cluster for
    /// the shared controller allocation worker.
    #[cfg(all(
        feature = "allocation-core",
        any(feature = "etcd-runtime", feature = "zookeeper")
    ))]
    pub fn allocation_runtime_authority(
        &self,
        leadership: AllocationLeadership,
        verifier: Arc<dyn crate::coordination::allocation::TrustedEvidenceVerifier>,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationRuntimeAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        match (self.backend.as_ref(), leadership) {
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
            (PortableStore::Etcd(backend), AllocationLeadership::Etcd(authority)) => {
                let authority = crate::coordination::etcd::EtcdAllocationAuthority::new(
                    backend.as_ref().clone(),
                    authority,
                )?
                .with_evidence_verifier(verifier)?;
                Ok(Box::new(authority))
            }
            #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
            (PortableStore::Zookeeper(backend), AllocationLeadership::Zookeeper(claim)) => {
                let authority = crate::coordination::zookeeper::ZookeeperAllocationAuthority::new(
                    Arc::clone(backend),
                    claim,
                )?
                .with_evidence_verifier(verifier)?;
                Ok(Box::new(authority))
            }
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime", feature = "zookeeper"))]
            _ => Err(crate::coordination::allocation::AuthorityError::Unavailable),
        }
    }

    /// Build a provider-neutral allocation writer from native leadership.
    #[cfg(all(
        feature = "allocation-core",
        any(feature = "etcd-runtime", feature = "zookeeper")
    ))]
    pub fn allocation_authority(
        &self,
        leadership: AllocationLeadership,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        match (self.backend.as_ref(), leadership) {
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
            (PortableStore::Etcd(backend), AllocationLeadership::Etcd(authority)) => {
                let authority = crate::coordination::etcd::EtcdAllocationAuthority::new(
                    backend.as_ref().clone(),
                    authority,
                )?;
                Ok(Box::new(authority))
            }
            #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
            (PortableStore::Zookeeper(backend), AllocationLeadership::Zookeeper(claim)) => {
                Ok(Box::new(
                    crate::coordination::zookeeper::ZookeeperAllocationAuthority::new(
                        Arc::clone(backend),
                        claim,
                    )?,
                ))
            }
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime", feature = "zookeeper"))]
            _ => Err(crate::coordination::allocation::AuthorityError::Unavailable),
        }
    }

    /// Transfer one configured resource to allocation ownership under the
    /// provider-native controller leadership token.
    #[cfg(all(
        feature = "allocation-core",
        any(feature = "etcd-runtime", feature = "zookeeper")
    ))]
    pub async fn assign_resource_authority(
        &self,
        leadership: &AllocationLeadership,
        resource: &str,
    ) -> Result<(), crate::coordination::admin::AdminError> {
        match (self.backend.as_ref(), leadership) {
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime"))]
            (PortableStore::Etcd(backend), AllocationLeadership::Etcd(authority)) => {
                crate::admin::ClusterAdmin::new(backend.as_ref().clone())
                    .assign_resource_to_controller(authority, resource)
                    .await
                    .map_err(|_| crate::coordination::admin::AdminError::Unavailable)
            }
            #[cfg(all(feature = "allocation-core", feature = "zookeeper"))]
            (PortableStore::Zookeeper(backend), AllocationLeadership::Zookeeper(claim)) => {
                let authority = crate::coordination::zookeeper::ZookeeperAllocationAuthority::new(
                    Arc::clone(backend),
                    claim.clone(),
                )
                .map_err(|_| crate::coordination::admin::AdminError::Conflict)?;
                authority
                    .assign_resource_to_controller(resource)
                    .await
                    .map_err(|_| crate::coordination::admin::AdminError::Conflict)
            }
            #[cfg(all(feature = "allocation-core", feature = "etcd-runtime", feature = "zookeeper"))]
            _ => Err(crate::coordination::admin::AdminError::Unsupported),
        }
    }
}

/// Application-facing bundle of provider-neutral cluster ports.
///
/// Application policy can accept this interface instead of depending on the
/// concrete startup-selected handle. The legacy [`crate::Cluster`] remains an
/// etcd compatibility facade until its controller and participant workflows
/// have also moved behind shared ports.
pub trait ClusterPorts: Send + Sync {
    fn backend_kind(&self) -> BackendKind;
    fn admin(&self) -> &dyn AdminStore;
    fn sessions(&self) -> &dyn ParticipantSessionStore;
    fn participant_transitions(&self) -> &dyn crate::coordination::participant::ParticipantTransitionStore;
    fn controller_snapshots(&self) -> &dyn crate::coordination::controller_snapshot::ControllerSnapshotStore;
    fn controller_outputs(&self) -> &dyn crate::coordination::controller_snapshot::ControllerOutputStore;
    fn acquire_controller_leadership<'a>(&'a self, config: PortableControllerElectionConfig) -> ControllerLeadershipAcquireFuture<'a>;
    #[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
    fn controller_reconciler(&self) -> crate::controller::PortableControllerReconciler<'_>;
    fn participant_runtime(
        &self,
        instance: crate::model::InstanceId,
        model: crate::model::StateModelDefinition,
        handler: Arc<dyn crate::coordination::participant_runtime::PortableTransitionHandler>,
        lease_ttl: std::time::Duration,
    ) -> crate::coordination::participant_runtime::PortableParticipantRuntime;
    fn observer(&self) -> &dyn ParticipantObserver;
    fn descriptors(&self) -> &dyn DescriptorStore;
    fn partition_coordination(&self) -> &dyn PartitionCoordination;
    #[cfg(feature = "allocation-core")]
    fn allocation_reader(&self) -> &dyn crate::coordination::allocation::AllocationReader;
    #[cfg(feature = "allocation-core")]
    fn assign_resource_authority<'a>(
        &'a self,
        leadership: &'a AllocationLeadership,
        resource: &'a str,
    ) -> AdminFuture<'a>;
    #[cfg(feature = "allocation-core")]
    fn allocation_authority(
        &self,
        leadership: AllocationLeadership,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationAuthority>,
        crate::coordination::allocation::AuthorityError,
    >;
    #[cfg(feature = "allocation-core")]
    fn allocation_runtime_authority(
        &self,
        leadership: AllocationLeadership,
        verifier: Arc<dyn crate::coordination::allocation::TrustedEvidenceVerifier>,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationRuntimeAuthority>,
        crate::coordination::allocation::AuthorityError,
    >;
}

impl ClusterPorts for PortableCluster {
    fn backend_kind(&self) -> BackendKind {
        PortableCluster::backend_kind(self)
    }

    fn admin(&self) -> &dyn AdminStore {
        PortableCluster::admin(self)
    }

    fn sessions(&self) -> &dyn ParticipantSessionStore {
        PortableCluster::sessions(self)
    }

    fn participant_transitions(&self) -> &dyn crate::coordination::participant::ParticipantTransitionStore {
        PortableCluster::participant_transitions(self)
    }

    fn controller_snapshots(&self) -> &dyn crate::coordination::controller_snapshot::ControllerSnapshotStore {
        PortableCluster::controller_snapshots(self)
    }

    fn controller_outputs(&self) -> &dyn crate::coordination::controller_snapshot::ControllerOutputStore {
        PortableCluster::controller_outputs(self)
    }
    fn acquire_controller_leadership<'a>(&'a self, config: PortableControllerElectionConfig) -> ControllerLeadershipAcquireFuture<'a> {
        Box::pin(PortableCluster::acquire_controller_leadership(self, config))
    }
    #[cfg(any(feature = "etcd-runtime", feature = "zookeeper"))]
    fn controller_reconciler(&self) -> crate::controller::PortableControllerReconciler<'_> {
        PortableCluster::controller_reconciler(self)
    }

    fn participant_runtime(
        &self,
        instance: crate::model::InstanceId,
        model: crate::model::StateModelDefinition,
        handler: Arc<dyn crate::coordination::participant_runtime::PortableTransitionHandler>,
        lease_ttl: std::time::Duration,
    ) -> crate::coordination::participant_runtime::PortableParticipantRuntime {
        PortableCluster::participant_runtime(self, instance, model, handler, lease_ttl)
    }

    fn observer(&self) -> &dyn ParticipantObserver {
        PortableCluster::observer(self)
    }

    fn descriptors(&self) -> &dyn DescriptorStore {
        PortableCluster::descriptors(self)
    }

    fn partition_coordination(&self) -> &dyn PartitionCoordination {
        PortableCluster::partition_coordination(self)
    }

    #[cfg(feature = "allocation-core")]
    fn allocation_reader(&self) -> &dyn crate::coordination::allocation::AllocationReader {
        PortableCluster::allocation_reader(self)
    }

    #[cfg(feature = "allocation-core")]
    fn assign_resource_authority<'a>(
        &'a self,
        leadership: &'a AllocationLeadership,
        resource: &'a str,
    ) -> AdminFuture<'a> {
        Box::pin(async move {
            PortableCluster::assign_resource_authority(self, leadership, resource).await
        })
    }

    #[cfg(feature = "allocation-core")]
    fn allocation_authority(
        &self,
        leadership: AllocationLeadership,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        PortableCluster::allocation_authority(self, leadership)
    }

    #[cfg(feature = "allocation-core")]
    fn allocation_runtime_authority(
        &self,
        leadership: AllocationLeadership,
        verifier: Arc<dyn crate::coordination::allocation::TrustedEvidenceVerifier>,
    ) -> Result<
        Box<dyn crate::coordination::allocation::AllocationRuntimeAuthority>,
        crate::coordination::allocation::AuthorityError,
    > {
        PortableCluster::allocation_runtime_authority(self, leadership, verifier)
    }
}
