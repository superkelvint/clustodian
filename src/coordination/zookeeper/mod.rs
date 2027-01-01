//! ZooKeeper-backed participant election for partition authority.
//!
//! The ZooKeeper queue grants an epoch candidate only. It does not decide
//! whether the candidate's application data is safe to serve.

use super::partition::{
    ActivationId, Candidacy, Candidate, CoordinationFuture, EpochClaim, Error, Invalidation,
    JoinId, Observation, PartitionCoordination, ProcessId, ReadyBinding, ReadyOwner,
    RegisteredReplica, Registration, RoundId, Scope, Slot,
};
use super::descriptor::{
    validate_descriptor_request, DescriptorError, DescriptorFuture, DescriptorMutation,
    DescriptorOutcome, DescriptorPayload, DescriptorRecord, DescriptorScope, DescriptorStore,
    DescriptorVersion, MAX_DESCRIPTOR_REQUESTS_PER_SCOPE,
};
use super::admin::{
    instance_record, resource_record, validate_throttles, AdminError, AdminFuture, AdminStore,
    InstanceRecord, ThrottleSpec,
};
use super::session::{ParticipantSessionGuard, ParticipantSessionStore, SessionFuture};
use super::observer::ParticipantObserver;
use crate::model::{ResourceId, SessionId};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use zookeeper_client::{Acls, Client, CreateMode, SessionState, Stat};

#[cfg(feature = "allocation-core")]
mod allocation;
mod participant;
#[cfg(feature = "allocation-core")]
pub use allocation::{ZookeeperAllocationAuthority, ZookeeperAllocationFence};

const ROOT_MARKER: &[u8] = b"clustodian-coordination-v1";
const ADMIN_CAS_RETRIES: usize = 32;
const PARTICIPANT_SESSION_CAS_RETRIES: usize = 32;
const PARTICIPANT_GATE_ENABLED: &[u8] = b"enabled";

/// ZooKeeper connection and private namespace settings.
#[derive(Clone)]
pub struct ZookeeperCoordinationConfig {
    endpoints: String,
    root: String,
    auth_scheme: String,
    auth: Vec<u8>,
    session_timeout: Duration,
    connection_timeout: Duration,
}

impl fmt::Debug for ZookeeperCoordinationConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZookeeperCoordinationConfig")
            .field("endpoints", &self.endpoints)
            .field("root", &self.root)
            .field("auth_scheme", &self.auth_scheme)
            .field("auth", &"<redacted>")
            .field("session_timeout", &self.session_timeout)
            .field("connection_timeout", &self.connection_timeout)
            .finish()
    }
}

impl ZookeeperCoordinationConfig {
    /// Create a configuration that requires authenticated creator-only ACLs.
    pub fn new(
        endpoints: impl Into<String>,
        root: impl Into<String>,
        auth_scheme: impl Into<String>,
        auth: impl Into<Vec<u8>>,
        session_timeout: Duration,
        connection_timeout: Duration,
    ) -> Result<Self, Error> {
        let value = Self {
            endpoints: endpoints.into(),
            root: root.into(),
            auth_scheme: auth_scheme.into(),
            auth: auth.into(),
            session_timeout,
            connection_timeout,
        };
        if value.endpoints.is_empty()
            || value.auth_scheme.is_empty()
            || value.auth.is_empty()
            || !valid_root(&value.root)
            || value.session_timeout.is_zero()
            || value.connection_timeout.is_zero()
        {
            return Err(Error::InvalidIdentity);
        }
        Ok(value)
    }
}

/// One ZooKeeper session owner. Clones of the client share this single session.
pub struct ZookeeperCoordination {
    client: Client,
    root: String,
    session_timeout: Duration,
    #[cfg(test)]
    lose_replies: AtomicU64,
    registration_attempt: AtomicU64,
    connection_generation: Arc<AtomicU64>,
    invalidation_generation: Arc<AtomicU64>,
}

/// Descriptor bytes and their ZooKeeper version for compare-and-swap updates.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VersionedDescriptor {
    pub value: Vec<u8>,
    pub version: i32,
}

impl DescriptorStore for ZookeeperCoordination {
    fn descriptor_read<'a>(
        &'a self,
        scope: &'a DescriptorScope,
    ) -> DescriptorFuture<'a, Option<DescriptorRecord>> {
        Box::pin(async move {
            self.ensure_descriptor_scope(scope).await?;
            let path = self.versioned_descriptor_path(scope);
            match self.client.get_data(&path).await {
                Ok((bytes, stat)) => {
                    let payload = DescriptorPayload::decode(&bytes)?;
                    Ok(Some(DescriptorRecord::new(
                        scope.clone(),
                        payload.value(),
                        DescriptorVersion::zookeeper(stat.version as u64),
                    )))
                }
                Err(zookeeper_client::Error::NoNode) => Ok(None),
                Err(error) => Err(map_read_error(error).into()),
            }
        })
    }

    fn descriptor_create<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, Some(&value))?;
            let mutation = DescriptorMutation::Create(value.clone());
            self.persist_descriptor_request(
                scope,
                &request_id,
                mutation,
                None,
                DescriptorPayload::live(value.clone()),
                Some(value),
                0,
            )
            .await
        })
    }

    fn descriptor_replace<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
        value: Vec<u8>,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, Some(&value))?;
            let mutation = DescriptorMutation::Replace {
                expected: expected.clone(),
                value: value.clone(),
            };
            if let Some(record) = self
                .resolve_descriptor_request(scope, &request_id, &mutation)
                .await?
            {
                return Ok(record);
            }
            let version = expected
                .zookeeper_value()
                .and_then(|version| i32::try_from(version).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &expected || current.value().is_none() {
                return Err(DescriptorError::Conflict);
            }
            let next = version.checked_add(1).ok_or(DescriptorError::Unavailable)?;
            self.persist_descriptor_request(
                scope,
                &request_id,
                mutation,
                Some(version),
                DescriptorPayload::live(value.clone()),
                Some(value),
                next as u64,
            )
            .await
        })
    }

    fn descriptor_delete<'a>(
        &'a self,
        scope: &'a DescriptorScope,
        expected: DescriptorVersion,
        request_id: String,
    ) -> DescriptorFuture<'a, DescriptorRecord> {
        Box::pin(async move {
            validate_descriptor_request(&request_id, None)?;
            let mutation = DescriptorMutation::Delete {
                expected: expected.clone(),
            };
            if let Some(record) = self
                .resolve_descriptor_request(scope, &request_id, &mutation)
                .await?
            {
                return Ok(record);
            }
            let version = expected
                .zookeeper_value()
                .and_then(|version| i32::try_from(version).ok())
                .ok_or(DescriptorError::Conflict)?;
            let current = self.descriptor_read(scope).await?.ok_or(DescriptorError::Conflict)?;
            if current.version() != &expected || current.value().is_none() {
                return Err(DescriptorError::Conflict);
            }
            let next = version.checked_add(1).ok_or(DescriptorError::Unavailable)?;
            self.persist_descriptor_request(
                scope,
                &request_id,
                mutation,
                Some(version),
                DescriptorPayload::tombstone(),
                None,
                next as u64,
            )
            .await
        })
    }

    fn descriptors<'a>(
        &'a self,
        cluster_incarnation: &'a str,
    ) -> DescriptorFuture<'a, Vec<DescriptorRecord>> {
        Box::pin(async move {
            self.check_connected()?;
            let cluster = encode_segment(cluster_incarnation);
            let resources_path = format!("{}/clusters/{cluster}/resources", self.root);
            let resources = match self.client.list_children(&resources_path).await {
                Ok(children) => children,
                Err(zookeeper_client::Error::NoNode) => return Ok(Vec::new()),
                Err(error) => return Err(map_read_error(error).into()),
            };
            let mut records = Vec::new();
            for resource_segment in resources {
                let resource_name = decode_segment(&resource_segment)?;
                let resource = ResourceId::try_from(resource_name.as_str())
                    .map_err(|_| DescriptorError::InvalidIdentity)?;
                let resource_path = format!("{resources_path}/{resource_segment}");
                let incarnations = match self.client.list_children(&resource_path).await {
                    Ok(children) => children,
                    Err(zookeeper_client::Error::NoNode) => continue,
                    Err(error) => return Err(map_read_error(error).into()),
                };
                for incarnation_segment in incarnations {
                    let incarnation = decode_segment(&incarnation_segment)?;
                    let scope = DescriptorScope::new(
                        cluster_incarnation.to_owned(),
                        resource.clone(),
                        incarnation,
                    )?;
                    if let Some(record) = self.descriptor_read(&scope).await? {
                        records.push(record);
                    }
                }
            }
            records.sort_by(|left, right| left.scope().cmp(right.scope()));
            Ok(records)
        })
    }
}

impl fmt::Debug for ZookeeperCoordination {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ZookeeperCoordination")
            .field("root", &self.root)
            .field("session_id", &self.client.session_id())
            .field(
                "connection_generation",
                &self.connection_generation.load(Ordering::Acquire),
            )
            .finish()
    }
}

impl ZookeeperCoordination {
    /// Connect and start session-generation tracking.
    pub async fn connect(config: ZookeeperCoordinationConfig) -> Result<Self, Error> {
        let client = Client::connector()
            .with_session_timeout(config.session_timeout)
            .with_connection_timeout(config.connection_timeout)
            .with_readonly(false)
            .with_auth(&config.auth_scheme, &config.auth)
            .connect(&config.endpoints)
            .await
            .map_err(map_read_error)?;
        if client.state() != SessionState::SyncConnected {
            return Err(session_error(client.state()));
        }
        let connection_generation = Arc::new(AtomicU64::new(1));
        let invalidation_generation = Arc::new(AtomicU64::new(1));
        let mut watcher = client.state_watcher();

        let generations = Arc::clone(&connection_generation);
        let invalidations = Arc::clone(&invalidation_generation);
        tokio::spawn(async move {
            loop {
                let state = watcher.changed().await;
                {
                    let _ = increment_atomic(&generations);
                    let _ = increment_atomic(&invalidations);
                }
                if state.is_terminated() {
                    break;
                }
            }
        });
        Ok(Self {
            client,
            root: config.root,
            session_timeout: config.session_timeout,
            #[cfg(test)]
            lose_replies: AtomicU64::new(0),
            registration_attempt: AtomicU64::new(0),
            connection_generation,
            invalidation_generation,
        })
    }

    /// Read collection metadata stored under this resource incarnation.
    pub async fn get_descriptor(
        &self,
        scope: &DescriptorScope,
    ) -> Result<Option<VersionedDescriptor>, Error> {
        self.ensure_descriptor_scope(scope).await?;
        match self
            .client
            .get_data(&self.resource_descriptor_path(scope))
            .await
        {
            Ok((value, stat)) => Ok(Some(VersionedDescriptor {
                value,
                version: stat.version,
            })),
            Err(zookeeper_client::Error::NoNode) => Ok(None),
            Err(error) => Err(map_read_error(error)),
        }
    }

    /// Create collection metadata if absent. The returned version is the CAS token.
    pub async fn create_descriptor(
        &self,
        scope: &DescriptorScope,
        value: &[u8],
    ) -> Result<VersionedDescriptor, Error> {
        self.ensure_descriptor_scope(scope).await?;
        let path = self.resource_descriptor_path(scope);
        self.client
            .create(
                &path,
                value,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .await
            .map_err(map_write_error)?;
        Ok(VersionedDescriptor {
            value: value.to_vec(),
            version: 0,
        })
    }

    /// Replace metadata only when `expected_version` still matches.
    pub async fn set_descriptor(
        &self,
        scope: &DescriptorScope,
        expected_version: i32,
        value: &[u8],
    ) -> Result<VersionedDescriptor, Error> {
        self.ensure_descriptor_scope(scope).await?;
        let path = self.resource_descriptor_path(scope);
        let mut multi = self.client.new_multi_writer();
        multi
            .add_set_data(&path, value, Some(expected_version))
            .map_err(map_write_error)?;
        multi
            .commit()
            .await
            .map_err(|error| map_write_error(error.into()))?;
        Ok(VersionedDescriptor {
            value: value.to_vec(),
            version: expected_version.checked_add(1).ok_or(Error::Unavailable)?,
        })
    }

    /// Delete metadata only when `expected_version` still matches.
    pub async fn delete_descriptor(
        &self,
        scope: &DescriptorScope,
        expected_version: i32,
    ) -> Result<(), Error> {
        self.ensure_descriptor_scope(scope).await?;
        let path = self.resource_descriptor_path(scope);
        let mut multi = self.client.new_multi_writer();
        multi
            .add_delete(&path, Some(expected_version))
            .map_err(map_write_error)?;
        multi
            .commit()
            .await
            .map_err(|error| map_write_error(error.into()))?;
        Ok(())
    }

    // Drop one actual committed reply per operation, on this client only.
    #[cfg(test)]
    fn test_reply<T, E: From<zookeeper_client::Error>>(&self, bit: u64, reply: T) -> Result<T, E> {
        if self.lose_replies.fetch_and(!bit, Ordering::AcqRel) & bit != 0 {
            return Err(zookeeper_client::Error::ConnectionLoss.into());
        }
        Ok(reply)
    }

    fn check_connected(&self) -> Result<u64, Error> {
        match self.client.state() {
            SessionState::SyncConnected => Ok(self.connection_generation.load(Ordering::Acquire)),
            SessionState::Expired | SessionState::AuthFailed | SessionState::Closed => {
                Err(Error::Expired)
            }
            SessionState::Disconnected | SessionState::ConnectedReadOnly => {
                Err(Error::Disconnected)
            }
        }
    }

    async fn ensure_descriptor_scope(&self, scope: &DescriptorScope) -> Result<(), Error> {
        self.check_connected()?;
        let resource_path = format!(
            "{}/clusters/{}/resources/{}/{}",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
        );
        self.ensure_directory(&resource_path).await
    }

    async fn persist_descriptor_request(
        &self,
        scope: &DescriptorScope,
        request_id: &str,
        mutation: DescriptorMutation,
        expected_version: Option<i32>,
        payload: DescriptorPayload,
        result_value: Option<Vec<u8>>,
        result_version: u64,
    ) -> Result<DescriptorRecord, DescriptorError> {
        validate_descriptor_request(request_id, match &mutation {
            DescriptorMutation::Create(value) | DescriptorMutation::Replace { value, .. } => Some(value),
            DescriptorMutation::Delete { .. } => None,
        })?;
        self.ensure_descriptor_scope(scope).await?;
        self.ensure_directory(&self.descriptor_requests_path(scope))
            .await?;
        if let Some(record) = self
            .resolve_descriptor_request(scope, request_id, &mutation)
            .await?
        {
            return Ok(record);
        }

        let count_path = self.descriptor_request_count_path(scope);
        let count_entry = self.get_data_if_present(&count_path).await?;
        let count = match count_entry.as_ref() {
            Some((bytes, _)) => std::str::from_utf8(bytes)
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(DescriptorError::CorruptState)?,
            None => 0,
        };
        if count >= MAX_DESCRIPTOR_REQUESTS_PER_SCOPE {
            return Err(DescriptorError::CapacityExceeded);
        }
        let next_count = count.checked_add(1).ok_or(DescriptorError::CapacityExceeded)?;

        let outcome = DescriptorOutcome::new(
            mutation.clone(),
            result_value,
            Some(result_version),
        )
        .encode()?;
        let payload = payload.encode()?;
        let request_path = self.descriptor_request_path(scope, request_id);
        let mut multi = self.client.new_multi_writer();
        match expected_version {
            Some(version) => {
                multi
                    .add_set_data(&self.versioned_descriptor_path(scope), &payload, Some(version))
                    .map_err(map_write_error)?;
            }
            None => {
                multi
                    .add_create(
                        &self.versioned_descriptor_path(scope),
                        &payload,
                        &CreateMode::Persistent.with_acls(Acls::creator_all()),
                    )
                    .map_err(map_write_error)?;
            }
        }
        match count_entry {
            Some((_, stat)) => {
                multi.add_set_data(&count_path, next_count.to_string().as_bytes(), Some(stat.version))
                    .map_err(map_write_error)?;
            }
            None => {
                multi.add_create(
                    &count_path,
                    next_count.to_string().as_bytes(),
                    &CreateMode::Persistent.with_acls(Acls::creator_all()),
                ).map_err(map_write_error)?;
            }
        }
        multi
            .add_create(
                &request_path,
                &outcome,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(map_write_error)?;
        let result = multi.commit().await;
        if let Some(record) = self
            .resolve_descriptor_request(scope, request_id, &mutation)
            .await?
        {
            return Ok(record);
        }
        match result {
            Ok(_) => Err(DescriptorError::UnknownCompletion),
            Err(error) => Err(map_write_error(error.into()).into()),
        }
    }

    async fn resolve_descriptor_request(
        &self,
        scope: &DescriptorScope,
        request_id: &str,
        mutation: &DescriptorMutation,
    ) -> Result<Option<DescriptorRecord>, DescriptorError> {
        let path = self.descriptor_request_path(scope, request_id);
        match self.client.get_data(&path).await {
            Ok((bytes, _)) => {
                let outcome = DescriptorOutcome::decode(&bytes)?;
                if !outcome.matches(mutation) {
                    return Err(DescriptorError::Conflict);
                }
                let version = outcome
                    .zookeeper_version()
                    .ok_or(DescriptorError::CorruptState)?;
                Ok(Some(DescriptorRecord::new(
                    scope.clone(),
                    outcome.result_value(),
                    DescriptorVersion::zookeeper(version),
                )))
            }
            Err(zookeeper_client::Error::NoNode) => Ok(None),
            Err(error) => Err(map_read_error(error).into()),
        }
    }

    fn descriptor_requests_path(&self, scope: &DescriptorScope) -> String {
        format!(
            "{}/clusters/{}/resources/{}/{}/descriptor-v1-requests",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
        )
    }

    fn descriptor_request_count_path(&self, scope: &DescriptorScope) -> String {
        format!(
            "{}/clusters/{}/resources/{}/{}/descriptor-v1-request-count",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
        )
    }

    fn descriptor_request_path(&self, scope: &DescriptorScope, request_id: &str) -> String {
        format!(
            "{}/{}",
            self.descriptor_requests_path(scope),
            encode_segment(request_id),
        )
    }

    fn versioned_descriptor_path(&self, scope: &DescriptorScope) -> String {
        format!(
            "{}/clusters/{}/resources/{}/{}/descriptor-v1",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
        )
    }

    fn resource_descriptor_path(&self, scope: &DescriptorScope) -> String {
        format!(
            "{}/clusters/{}/resources/{}/{}/descriptor",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
        )
    }

    fn session_is_current(&self, expected: &str) -> bool {
        let Ok(expected) = expected.parse::<i64>() else {
            return false;
        };
        crate::coordination::session::session_is_current(
            SessionId::from_wire_value(expected as u64),
            Some(SessionId::from_wire_value(
                self.client.session_id().0 as u64,
            )),
        )
    }

    fn scope_paths(&self, scope: &Scope) -> ScopePaths {
        let base = format!(
            "{}/clusters/{}/resources/{}/{}/partitions/{}",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation()),
            encode_segment(scope.partition().as_str()),
        );
        ScopePaths {
            base: base.clone(),
            descriptor: format!("{base}/descriptor"),
            guard: format!(
                "{}/incarnation-guards/{}/{}/{}/{}",
                self.root,
                encode_segment(scope.cluster_incarnation()),
                encode_segment(scope.resource().as_str()),
                encode_segment(scope.resource_incarnation()),
                encode_segment(scope.partition().as_str()),
            ),
            epoch: format!("{base}/epoch"),
            slots: format!("{base}/slots"),
            witnesses: format!("{base}/witnesses"),
            joins: format!("{base}/joins"),
            candidates: format!("{base}/candidates"),
            claims: format!("{base}/claims"),
            rounds: format!("{base}/rounds"),
            ready: format!("{base}/ready"),
        }
    }

    async fn ensure_scope(&self, scope: &Scope) -> Result<ScopePaths, Error> {
        let paths = self.scope_paths(scope);
        self.ensure_directory(&self.root).await?;
        self.ensure_directory(&format!("{}/clusters", self.root))
            .await?;
        self.ensure_directory(&format!(
            "{}/clusters/{}",
            self.root,
            encode_segment(scope.cluster_incarnation())
        ))
        .await?;
        self.ensure_directory(&format!(
            "{}/clusters/{}/resources",
            self.root,
            encode_segment(scope.cluster_incarnation())
        ))
        .await?;
        self.ensure_directory(&format!(
            "{}/clusters/{}/resources/{}",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str())
        ))
        .await?;
        self.ensure_directory(&format!(
            "{}/clusters/{}/resources/{}/{}",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation())
        ))
        .await?;
        self.ensure_directory(&format!(
            "{}/clusters/{}/resources/{}/{}/partitions",
            self.root,
            encode_segment(scope.cluster_incarnation()),
            encode_segment(scope.resource().as_str()),
            encode_segment(scope.resource_incarnation())
        ))
        .await?;
        self.ensure_directory(&paths.base).await?;
        self.ensure_directory(
            paths
                .guard
                .rsplit_once('/')
                .expect("guard path has parent")
                .0,
        )
        .await?;
        for path in [
            &paths.slots,
            &paths.witnesses,
            &paths.joins,
            &paths.candidates,
            &paths.claims,
            &paths.rounds,
            &paths.ready,
        ] {
            self.ensure_directory(path).await?;
        }
        let descriptor_exists = self
            .client
            .check_stat(&paths.descriptor)
            .await
            .map_err(map_read_error)?
            .is_some();
        let guard_exists = self
            .client
            .check_stat(&paths.guard)
            .await
            .map_err(map_read_error)?
            .is_some();
        if !descriptor_exists && guard_exists {
            return Err(Error::Conflict);
        }
        if !descriptor_exists {
            self.create_scope_records(&paths, scope).await?;
        } else if !guard_exists {
            return Err(Error::Conflict);
        }
        self.validate_scope_records(&paths, scope).await?;
        Ok(paths)
    }

    async fn create_scope_records(&self, paths: &ScopePaths, scope: &Scope) -> Result<(), Error> {
        let guard = GuardRecord {
            active: true,
            generation: 1,
            configuration_digest: scope.configuration_digest().to_owned(),
        };
        let mut multi = self.client.new_multi_writer();
        multi
            .add_create(
                &paths.descriptor,
                scope.configuration_digest().as_bytes(),
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(map_write_error)?;
        multi
            .add_create(
                &paths.guard,
                &encode(&guard)?,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(map_write_error)?;
        multi
            .add_create(
                &paths.epoch,
                &encode(&EpochRecord::empty())?,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(map_write_error)?;
        match multi.commit().await {
            Ok(_) => Ok(()),
            Err(error) => {
                // Another initializer may have won the atomic create while
                // this client was racing on the same scope. Accept only the
                // complete, matching record set; never repair partial state.
                let descriptor_exists = self
                    .client
                    .check_stat(&paths.descriptor)
                    .await
                    .map_err(map_read_error)?
                    .is_some();
                let guard_exists = self
                    .client
                    .check_stat(&paths.guard)
                    .await
                    .map_err(map_read_error)?
                    .is_some();
                if descriptor_exists && guard_exists {
                    self.validate_scope_records(paths, scope).await
                } else {
                    Err(map_write_error(error.into()))
                }
            }
        }
    }

    async fn validate_scope_records(&self, paths: &ScopePaths, scope: &Scope) -> Result<(), Error> {
        let (descriptor, descriptor_stat) = self
            .client
            .get_data(&paths.descriptor)
            .await
            .map_err(map_read_error)?;
        if descriptor != scope.configuration_digest().as_bytes()
            || descriptor_stat.ephemeral_owner != 0
        {
            return Err(Error::UnsupportedConfiguration);
        }
        let (guard_bytes, guard_stat) = self
            .client
            .get_data(&paths.guard)
            .await
            .map_err(map_read_error)?;
        let guard: GuardRecord = decode(&guard_bytes)?;
        if guard_stat.ephemeral_owner != 0
            || !guard.active
            || guard.generation == 0
            || guard.configuration_digest != scope.configuration_digest()
        {
            return Err(Error::UnsupportedConfiguration);
        }
        let (epoch_data, epoch_stat) = self
            .client
            .get_data(&paths.epoch)
            .await
            .map_err(map_read_error)?;
        let _: EpochRecord = decode(&epoch_data)?;
        if epoch_stat.ephemeral_owner != 0 {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    async fn ensure_directory(&self, path: &str) -> Result<(), Error> {
        let mut current = String::new();
        for segment in path.split('/').filter(|segment| !segment.is_empty()) {
            current.push('/');
            current.push_str(segment);
            match self
                .client
                .create(
                    &current,
                    ROOT_MARKER,
                    &CreateMode::Persistent.with_acls(Acls::creator_all()),
                )
                .await
            {
                Ok(_) => {}
                Err(zookeeper_client::Error::NodeExists) => {
                    let (_, stat) = self
                        .client
                        .get_data(&current)
                        .await
                        .map_err(map_read_error)?;
                    if stat.ephemeral_owner != 0 {
                        return Err(Error::Conflict);
                    }
                }
                Err(error) => return Err(map_write_error(error)),
            }
        }
        Ok(())
    }

    async fn guard(&self, paths: &ScopePaths, scope: &Scope) -> Result<(GuardRecord, Stat), Error> {
        let (data, stat) = self
            .client
            .get_data(&paths.guard)
            .await
            .map_err(map_read_error)?;
        let guard: GuardRecord = decode(&data)?;
        if stat.ephemeral_owner != 0
            || !guard.active
            || guard.generation == 0
            || guard.configuration_digest != scope.configuration_digest()
        {
            return Err(Error::UnsupportedConfiguration);
        }
        Ok((guard, stat))
    }

    fn slot_path(paths: &ScopePaths, rank: u32) -> String {
        format!("{}/{}", paths.slots, rank)
    }

    fn witness_path(
        paths: &ScopePaths,
        process: &ProcessId,
        session: &str,
        generation: u64,
        attempt: u64,
    ) -> String {
        format!(
            "{}/{}/{}-{generation}-{attempt}",
            paths.witnesses,
            encode_segment(process.as_str()),
            encode_segment(session)
        )
    }

    async fn validate_registration(
        &self,
        member: &Registration,
    ) -> Result<(ScopePaths, String, Stat), Error> {
        let generation = self.check_connected()?;
        if member.connection_generation != generation {
            return Err(Error::StaleObservation);
        }
        self.validate_owned_registration(member).await
    }

    // Cleanup may retire an earlier connection generation of this same
    // surviving session. Never use this weaker check to join or acquire.
    async fn validate_owned_registration(
        &self,
        member: &Registration,
    ) -> Result<(ScopePaths, String, Stat), Error> {
        let generation = self.check_connected()?;
        if !self.session_is_current(&member.session_identity)
            || member.connection_generation > generation
        {
            return Err(Error::StaleObservation);
        }
        let paths = self.ensure_scope(member.slot.scope()).await?;
        let slot_path = Self::slot_path(&paths, member.slot.rank());
        let (slot_data, slot_stat) = match self.client.get_data(&slot_path).await {
            Ok(value) => value,
            Err(zookeeper_client::Error::NoNode) => return Err(Error::StaleObservation),
            Err(error) => return Err(map_read_error(error)),
        };
        let record: RegistrationRecord = decode(&slot_data)?;
        if slot_stat.ephemeral_owner != self.client.session_id().0
            || record.process != member.process.as_str()
            || record.session_identity != member.session_identity
            || record.connection_generation != member.connection_generation
            || record.witness != member.witness
        {
            return Err(Error::StaleObservation);
        }
        let (witness_data, witness_stat) = match self.client.get_data(&member.witness).await {
            Ok(value) => value,
            Err(zookeeper_client::Error::NoNode) => return Err(Error::Expired),
            Err(error) => return Err(map_read_error(error)),
        };
        let witness: WitnessRecord = decode(&witness_data)?;
        if witness_stat.ephemeral_owner != self.client.session_id().0
            || witness.process != record.process
            || witness.session_identity != record.session_identity
            || witness.connection_generation != record.connection_generation
        {
            return Err(Error::Expired);
        }
        Ok((paths, slot_path, witness_stat))
    }

    async fn get_data_if_present(&self, path: &str) -> Result<Option<(Vec<u8>, Stat)>, Error> {
        match self.client.get_data(path).await {
            Ok((data, stat)) => Ok(Some((data, stat))),
            Err(zookeeper_client::Error::NoNode) => Ok(None),
            Err(error) => Err(map_read_error(error)),
        }
    }

    async fn resolve_registration(
        &self,
        slot: &Slot,
        expected: &RegistrationRecord,
    ) -> Result<Registration, Error> {
        let paths = self.scope_paths(slot.scope());
        let slot_path = Self::slot_path(&paths, slot.rank());
        let (data, stat) = self
            .client
            .get_data(&slot_path)
            .await
            .map_err(map_read_error)?;
        let actual: RegistrationRecord = decode(&data)?;
        if actual != *expected || stat.ephemeral_owner != self.client.session_id().0 {
            return Err(Error::Conflict);
        }
        let (witness_data, witness_stat) = self
            .client
            .get_data(&expected.witness)
            .await
            .map_err(map_read_error)?;
        let witness: WitnessRecord = decode(&witness_data)?;
        if witness_stat.ephemeral_owner != self.client.session_id().0
            || witness.process != expected.process
            || witness.session_identity != expected.session_identity
            || witness.connection_generation != expected.connection_generation
        {
            return Err(Error::Conflict);
        }
        Ok(Registration::observed(
            slot.clone(),
            ProcessId::new(expected.process.clone()).map_err(|_| Error::InvalidIdentity)?,
            expected.session_identity.clone(),
            expected.connection_generation,
            expected.witness.clone(),
        ))
    }

    async fn resolve_candidacy(
        &self,
        member: &Registration,
        nonce: &JoinId,
    ) -> Result<Candidacy, Error> {
        let (paths, _, _) = self.validate_registration(member).await?;
        let marker = join_marker(&paths, nonce);
        let (marker_data, marker_stat) = self
            .client
            .get_data(&marker)
            .await
            .map_err(map_read_error)?;
        let marker_record: JoinRecord = decode(&marker_data)?;
        if marker_stat.ephemeral_owner != self.client.session_id().0
            || marker_record.process != member.process.as_str()
            || marker_record.session_identity != member.session_identity
            || marker_record.connection_generation != member.connection_generation
            || marker_record.slot_rank != member.slot.rank()
            || marker_record.witness != member.witness
            || marker_record.nonce != nonce.as_str()
        {
            return Err(Error::Conflict);
        }
        let children = self
            .client
            .list_children(&paths.candidates)
            .await
            .map_err(map_read_error)?;
        let prefix = candidate_prefix(nonce);
        let matches: Vec<_> = children
            .into_iter()
            .filter(|name| name.starts_with(&prefix))
            .collect();
        if matches.len() != 1 {
            return Err(Error::Conflict);
        }
        let path = format!("{}/{}", paths.candidates, matches[0]);
        let (data, stat) = self.client.get_data(&path).await.map_err(map_read_error)?;
        let candidate: CandidateRecord = decode(&data)?;
        if stat.ephemeral_owner != self.client.session_id().0
            || candidate.process != member.process.as_str()
            || candidate.session_identity != member.session_identity
            || candidate.connection_generation != member.connection_generation
            || candidate.slot_rank != member.slot.rank()
            || candidate.witness != member.witness
            || candidate.join_id != nonce.as_str()
        {
            return Err(Error::Conflict);
        }
        Ok(Candidacy::observed(member.clone(), nonce.clone(), path))
    }

    async fn resolve_claim(
        &self,
        seen: &Observation,
        candidacy: &Candidacy,
        round: &RoundId,
    ) -> Result<EpochClaim, Error> {
        let paths = self.scope_paths(&seen.scope);
        let (data, _) = self
            .client
            .get_data(&paths.epoch)
            .await
            .map_err(map_read_error)?;
        let record: EpochRecord = decode(&data)?;
        if record.owner.as_deref() != Some(candidacy.registration.process.as_str())
            || record.session_identity.as_deref() != Some(&candidacy.registration.session_identity)
            || record.connection_generation != candidacy.registration.connection_generation
            || record.round.as_deref() != Some(round.as_str())
            || record.candidate_path.as_deref() != Some(candidacy.candidate_path.as_str())
        {
            return Err(Error::Conflict);
        }
        let witness_path = record.claim_witness.ok_or(Error::Conflict)?;
        let (witness_data, witness_stat) = self
            .client
            .get_data(&witness_path)
            .await
            .map_err(map_read_error)?;
        let witness: ClaimWitness = decode(&witness_data)?;
        if witness_stat.ephemeral_owner != self.client.session_id().0
            || witness.epoch != record.epoch
            || witness.process != candidacy.registration.process.as_str()
            || witness.candidate_path != candidacy.candidate_path
            || witness.session_identity != candidacy.registration.session_identity
            || witness.connection_generation != self.check_connected()?
            || witness.round != round.as_str()
        {
            return Err(Error::Conflict);
        }
        Ok(EpochClaim::observed(
            seen.scope.clone(),
            record.epoch,
            candidacy.registration.process.clone(),
            candidacy.registration.session_identity.clone(),
            candidacy.registration.connection_generation,
            round.clone(),
            witness_path,
        ))
    }

    fn bump_invalidation(&self) -> Result<u64, Error> {
        increment_atomic(&self.invalidation_generation)
    }

    /// Permanently deactivate one scoped authority incarnation.
    ///
    /// The guard lives outside the election parent and is never deleted or
    /// reactivated. Deleting the descriptor or election tree cannot mint a new
    /// guard for the same scope while this marker remains.
    pub async fn tombstone_scope(&self, scope: &Scope) -> Result<(), Error> {
        let paths = self.scope_paths(scope);
        let (data, stat) = self
            .client
            .get_data(&paths.guard)
            .await
            .map_err(map_read_error)?;
        let mut guard: GuardRecord = decode(&data)?;
        if stat.ephemeral_owner != 0 || guard.configuration_digest != scope.configuration_digest() {
            return Err(Error::UnsupportedConfiguration);
        }
        if !guard.active {
            return Ok(());
        }
        guard.active = false;
        guard.generation = guard.generation.checked_add(1).ok_or(Error::Unavailable)?;
        let next = encode(&guard)?;
        let mut multi = self.client.new_multi_writer();
        multi
            .add_check_version(&paths.guard, stat.version)
            .map_err(map_write_error)?;
        multi
            .add_set_data(&paths.guard, &next, Some(stat.version))
            .map_err(map_write_error)?;
        match multi.commit().await {
            Ok(_) => Ok(()),
            Err(error) => {
                let (observed, observed_stat) = self
                    .client
                    .get_data(&paths.guard)
                    .await
                    .map_err(map_read_error)?;
                let observed: GuardRecord = decode(&observed)?;
                if observed_stat.ephemeral_owner == 0
                    && !observed.active
                    && observed.generation == guard.generation
                {
                    Ok(())
                } else {
                    Err(map_write_error(error.into()))
                }
            }
        }
    }
}

impl AdminStore for ZookeeperCoordination {
    fn ensure_cluster<'a>(&'a self, cluster: String) -> AdminFuture<'a> {
        Box::pin(async move {
            if cluster.trim().is_empty() || cluster.as_bytes().contains(&0) {
                return Err(AdminError::InvalidIdentity);
            }
            let base = format!("{}/admin-v1", self.root);
            self.ensure_directory(&base)
                .await
                .map_err(admin_store_error)?;
            let path = format!("{base}/cluster");
            match self.get_data_if_present(&path).await.map_err(admin_store_error)? {
                Some((value, _)) if value == cluster.as_bytes() => Ok(()),
                Some(_) => Err(AdminError::Conflict),
                None => {
                    if cas_admin_value(self, "cluster", None, cluster.as_bytes()).await? {
                        Ok(())
                    } else if get_admin_value(self, "cluster").await?.as_deref()
                        == Some(cluster.as_bytes())
                    {
                        Ok(())
                    } else {
                        Err(AdminError::Conflict)
                    }
                }
            }
        })
    }

    fn put_instance<'a>(&'a self, spec: super::admin::InstanceSpec) -> AdminFuture<'a> {
        Box::pin(async move {
            let record = instance_record(spec)?;
            let key = "instance-configs";
            for _ in 0..ADMIN_CAS_RETRIES {
                let gate = ensure_participant_gate(self, &record.name)
                    .await
                    .map_err(admin_store_error)?;
                let current = get_admin_entry(self, key).await?;
                let mut records: Vec<InstanceRecord> = decode_admin_records(current.as_ref().map(|(bytes, _)| bytes.as_slice()))?;
                records.retain(|existing| existing.name != record.name);
                records.push(record.clone());
                records.sort_by(|left, right| left.name.cmp(&right.name));
                let mut previous: Vec<InstanceRecord> = decode_admin_records(current.as_ref().map(|(bytes, _)| bytes.as_slice()))?;
                previous.sort_by(|left, right| left.name.cmp(&right.name));
                if records == previous && gate.0.as_slice() == PARTICIPANT_GATE_ENABLED {
                    return Ok(());
                }
                if cas_instance_configuration(
                    self,
                    &record.name,
                    current,
                    gate,
                    &records,
                )
                .await?
                {
                    return Ok(());
                }
            }
            Err(AdminError::Conflict)
        })
    }

    fn remove_instance<'a>(&'a self, instance_id: String) -> AdminFuture<'a> {
        Box::pin(async move {
            let instance_id = crate::model::InstanceId::new(instance_id)
                .map_err(|_| AdminError::InvalidIdentity)?;
            let key = "instance-configs";
            for _ in 0..ADMIN_CAS_RETRIES {
                let gate = ensure_participant_gate(self, instance_id.as_str())
                    .await
                    .map_err(admin_store_error)?;
                let current = get_admin_entry(self, key).await?;
                let mut records: Vec<InstanceRecord> = decode_admin_records(
                    current.as_ref().map(|(bytes, _)| bytes.as_slice()),
                )?;
                if !records.iter().any(|record| record.name == instance_id.as_str()) {
                    return Ok(());
                }
                let live_path = participant_session_path(self, &instance_id);
                if self
                    .get_data_if_present(&live_path)
                    .await
                    .map_err(admin_store_error)?
                    .is_some_and(|(_, stat)| stat.ephemeral_owner != 0)
                {
                    return Err(AdminError::InstanceStillLive);
                }
                records.retain(|record| record.name != instance_id.as_str());
                if cas_instance_configuration(
                    self,
                    instance_id.as_str(),
                    current,
                    gate,
                    &records,
                )
                .await?
                {
                    return Ok(());
                }
            }
            Err(AdminError::Conflict)
        })
    }

    fn put_resource<'a>(&'a self, spec: super::admin::ResourceSpec) -> AdminFuture<'a> {
        Box::pin(async move {
            let record = resource_record(spec)?;
            let value = serde_json::to_vec(&record).map_err(|_| AdminError::InvalidValue)?;
            let key = format!("resources/{}", encode_segment(&record.name));
            let path = admin_path(self, &key);
            let authority_path = admin_path(
                self,
                &format!("controller/resource-authority/{}", record.name),
            );
            self.ensure_directory(path.rsplit_once('/').expect("resource path has parent").0)
                .await
                .map_err(admin_store_error)?;
            for _ in 0..ADMIN_CAS_RETRIES {
                if self
                    .get_data_if_present(&authority_path)
                    .await
                    .map_err(admin_store_error)?
                    .is_some()
                {
                    return Err(AdminError::Conflict);
                }
                let current = self.get_data_if_present(&path).await.map_err(admin_store_error)?;
                if current.as_ref().is_some_and(|(existing, _)| existing == &value) {
                    return Ok(());
                }
                let mut multi = self.client.new_multi_writer();
                match current {
                    Some((_, stat)) => multi
                        .add_set_data(&path, &value, Some(stat.version))
                        .map_err(|_| AdminError::Unavailable)?,
                    None => multi
                        .add_create(
                            &path,
                            &value,
                            &CreateMode::Persistent.with_acls(Acls::creator_all()),
                        )
                        .map_err(|_| AdminError::Unavailable)?,
                }
                match multi.commit().await {
                    Ok(_) => return Ok(()),
                    Err(error) => match error.into() {
                        zookeeper_client::Error::BadVersion
                        | zookeeper_client::Error::NodeExists
                        | zookeeper_client::Error::NoNode => continue,
                        other => {
                            if self
                                .get_data_if_present(&path)
                                .await
                                .map_err(admin_store_error)?
                                .is_some_and(|(actual, _)| actual == value)
                            {
                                return Ok(());
                            }
                            return Err(admin_store_error(map_write_error(other)));
                        }
                    },
                }
            }
            Err(AdminError::Conflict)
        })
    }

    fn put_throttles<'a>(&'a self, throttles: Vec<ThrottleSpec>) -> AdminFuture<'a> {
        Box::pin(async move {
            validate_throttles(&throttles)?;
            let value = serde_json::to_vec(&throttles).map_err(|_| AdminError::InvalidValue)?;
            store_admin_value(self, "throttles", &value).await
        })
    }
}

impl ParticipantSessionStore for ZookeeperCoordination {
    fn register_instance<'a>(
        &'a self,
        instance_id: crate::model::InstanceId,
        lease_ttl: Duration,
    ) -> SessionFuture<'a, ParticipantSessionGuard> {
        Box::pin(async move {
            if lease_ttl != self.session_timeout {
                return Err(Error::UnsupportedConfiguration);
            }
            self.check_connected()?;
            let path = participant_session_path(self, &instance_id);
            let parent = path.rsplit_once('/').expect("participant session path has parent").0;
            self.ensure_directory(parent).await?;
            let sequence_path = format!("{}/participants-v1/session-sequence", self.root);
            match self
                .client
                .create(
                    &sequence_path,
                    b"0",
                    &CreateMode::Persistent.with_acls(Acls::creator_all()),
                )
                .await
            {
                Ok(_) | Err(zookeeper_client::Error::NodeExists) => {}
                Err(error) => return Err(map_write_error(error)),
            }
            for _ in 0..PARTICIPANT_SESSION_CAS_RETRIES {
                let gate_path = participant_gate_path(self, &instance_id);
                let (gate_value, gate_stat) = ensure_participant_gate(self, instance_id.as_str()).await?;
                if gate_value.as_slice() != PARTICIPANT_GATE_ENABLED {
                    return Err(Error::Conflict);
                }
                let (bytes, stat) = self.client.get_data(&sequence_path).await.map_err(map_read_error)?;
                if stat.ephemeral_owner != 0 {
                    return Err(Error::Conflict);
                }
                let current = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .ok_or(Error::Conflict)?;
                let next = current.checked_add(1).ok_or(Error::Unavailable)?;
                let session_id = SessionId::from_wire_value(next);
                let value = next.to_string();
                let mut multi = self.client.new_multi_writer();
                multi
                    .add_set_data(
                        &gate_path,
                        PARTICIPANT_GATE_ENABLED,
                        Some(gate_stat.version),
                    )
                    .map_err(map_write_error)?;
                multi
                    .add_set_data(&sequence_path, value.as_bytes(), Some(stat.version))
                    .map_err(map_write_error)?;
                multi
                    .add_create(
                        &path,
                        value.as_bytes(),
                        &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                    )
                    .map_err(map_write_error)?;
                match multi.commit().await {
                    Ok(_) => return Ok(ParticipantSessionGuard { instance_id, session_id }),
                    Err(error) => match error.into() {
                        zookeeper_client::Error::NodeExists => return Err(Error::Conflict),
                        zookeeper_client::Error::BadVersion => continue,
                        other => {
                            if let Some((actual, observed_stat)) =
                                self.get_data_if_present(&path).await?
                            {
                                if actual == value.as_bytes()
                                    && observed_stat.ephemeral_owner == self.client.session_id().0
                                {
                                    return Ok(ParticipantSessionGuard { instance_id, session_id });
                                }
                            }
                            return Err(map_write_error(other));
                        }
                    },
                }
            }
            Err(Error::Conflict)
        })
    }

    fn session_current<'a>(
        &'a self,
        guard: &'a ParticipantSessionGuard,
    ) -> SessionFuture<'a, bool> {
        Box::pin(async move {
            self.check_connected()?;
            Ok(self.validate_participant_guard(guard).await?.is_some())
        })
    }

    fn keep_alive<'a>(
        &'a self,
        guard: &'a ParticipantSessionGuard,
    ) -> SessionFuture<'a, ()> {
        Box::pin(async move {
            self.check_connected()?;
            self.validate_participant_guard(guard)
                .await?
                .map(|_| ())
                .ok_or(Error::Expired)
        })
    }

    fn close<'a>(&'a self, guard: &'a ParticipantSessionGuard) -> SessionFuture<'a, ()> {
        Box::pin(async move {
            self.check_connected()?;
            let path = participant_session_path(self, &guard.instance_id);
            let sequence_path = format!("{}/participants-v1/session-sequence", self.root);
            for _ in 0..PARTICIPANT_SESSION_CAS_RETRIES {
                let Some((bytes, stat)) = self.get_data_if_present(&path).await? else {
                    return Ok(());
                };
                let session = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .map(SessionId::from_wire_value)
                    .ok_or(Error::Conflict)?;
                if session != guard.session_id || stat.ephemeral_owner != self.client.session_id().0 {
                    return Err(Error::Conflict);
                }
                let (_, sequence_stat) = self.client.get_data(&sequence_path).await.map_err(map_read_error)?;
                if sequence_stat.ephemeral_owner != 0 {
                    return Err(Error::Conflict);
                }
                let mut multi = self.client.new_multi_writer();
                multi
                    .add_check_version(&sequence_path, sequence_stat.version)
                    .map_err(map_write_error)?;
                multi
                    .add_delete(&path, Some(stat.version))
                    .map_err(map_write_error)?;
                match multi.commit().await {
                    Ok(_) => return Ok(()),
                    Err(error) => match error.into() {
                        zookeeper_client::Error::BadVersion | zookeeper_client::Error::NoNode => continue,
                        other => {
                            match self.get_data_if_present(&path).await? {
                                None => return Ok(()),
                                Some((actual, _)) if actual != bytes => {
                                    return Err(Error::Conflict)
                                }
                                Some(_) => {}
                            }
                            return Err(map_write_error(other));
                        }
                    },
                }
            }
            Err(Error::Conflict)
        })
    }
}

impl ParticipantObserver for ZookeeperCoordination {
    fn live_instances<'a>(&'a self) -> SessionFuture<'a, Vec<super::session::ParticipantSessionInfo>> {
        Box::pin(async move {
            self.check_connected()?;
            let parent = format!("{}/participants-v1/live", self.root);
            let children = match self.client.list_children(&parent).await {
                Ok(children) => children,
                Err(zookeeper_client::Error::NoNode) => return Ok(Vec::new()),
                Err(error) => return Err(map_read_error(error)),
            };
            let mut live = Vec::with_capacity(children.len());
            for child in children {
                let instance = crate::model::InstanceId::try_from(decode_segment(&child)?)
                    .map_err(|_| Error::InvalidIdentity)?;
                let path = format!("{parent}/{child}");
                let Some((bytes, stat)) = self.get_data_if_present(&path).await? else {
                    continue;
                };
                if stat.ephemeral_owner == 0 {
                    continue;
                }
                let session_id = std::str::from_utf8(&bytes)
                    .ok()
                    .and_then(|value| value.parse::<u64>().ok())
                    .map(SessionId::from_wire_value)
                    .ok_or(Error::Conflict)?;
                live.push(super::session::ParticipantSessionInfo::new(instance, session_id));
            }
            live.sort_by(|left, right| left.instance_id().cmp(right.instance_id()));
            Ok(live)
        })
    }
}

impl ZookeeperCoordination {
    async fn validate_participant_guard(
        &self,
        guard: &ParticipantSessionGuard,
    ) -> Result<Option<Stat>, Error> {
        let path = participant_session_path(self, &guard.instance_id);
        let Some((bytes, stat)) = self.get_data_if_present(&path).await? else {
            return Ok(None);
        };
        let session = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(SessionId::from_wire_value)
            .ok_or(Error::Conflict)?;
        if session != guard.session_id || stat.ephemeral_owner != self.client.session_id().0 {
            return Ok(None);
        }
        Ok(Some(stat))
    }
}

fn participant_session_path(
    coordination: &ZookeeperCoordination,
    instance_id: &crate::model::InstanceId,
) -> String {
    format!(
        "{}/participants-v1/live/{}",
        coordination.root,
        encode_segment(instance_id.as_str())
    )
}

fn participant_gate_path(
    coordination: &ZookeeperCoordination,
    instance_id: &str,
) -> String {
    format!(
        "{}/participants-v1/registration-gates/{}",
        coordination.root,
        encode_segment(instance_id)
    )
}

async fn ensure_participant_gate(
    coordination: &ZookeeperCoordination,
    instance_id: &str,
) -> Result<(Vec<u8>, Stat), Error> {
    let path = participant_gate_path(coordination, instance_id);
    let parent = path
        .rsplit_once('/')
        .expect("participant gate path has parent")
        .0;
    coordination.ensure_directory(parent).await?;
    for _ in 0..PARTICIPANT_SESSION_CAS_RETRIES {
        if let Some((value, stat)) = coordination.get_data_if_present(&path).await? {
            if stat.ephemeral_owner != 0 || value.as_slice() != PARTICIPANT_GATE_ENABLED {
                return Err(Error::Conflict);
            }
            return Ok((value, stat));
        }
        match coordination
            .client
            .create(
                &path,
                PARTICIPANT_GATE_ENABLED,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .await
        {
            Ok(_) => {}
            Err(zookeeper_client::Error::NodeExists) => continue,
            Err(error) => return Err(map_write_error(error)),
        }
    }
    Err(Error::Conflict)
}

async fn cas_instance_configuration(
    coordination: &ZookeeperCoordination,
    instance_id: &str,
    current: Option<(Vec<u8>, Stat)>,
    gate: (Vec<u8>, Stat),
    records: &[InstanceRecord],
) -> Result<bool, AdminError> {
    let configuration_path = admin_path(coordination, "instance-configs");
    let gate_path = participant_gate_path(coordination, instance_id);
    let value = serde_json::to_vec(records).map_err(|_| AdminError::InvalidValue)?;
    let mut multi = coordination.client.new_multi_writer();
    match current {
        Some((_, stat)) => multi
            .add_set_data(&configuration_path, &value, Some(stat.version))
            .map_err(|_| AdminError::Unavailable)?,
        None => multi
            .add_create(
                &configuration_path,
                &value,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(|_| AdminError::Unavailable)?,
    }
    multi
        .add_set_data(&gate_path, PARTICIPANT_GATE_ENABLED, Some(gate.1.version))
        .map_err(|_| AdminError::Unavailable)?;
    match multi.commit().await {
        Ok(_) => Ok(true),
        Err(error) => match error.into() {
            zookeeper_client::Error::BadVersion
            | zookeeper_client::Error::NodeExists
            | zookeeper_client::Error::NoNode => Ok(false),
            other => Err(admin_store_error(map_write_error(other))),
        },
    }
}

async fn get_admin_value(
    coordination: &ZookeeperCoordination,
    key: &str,
) -> Result<Option<Vec<u8>>, AdminError> {
    let path = admin_path(coordination, key);
    coordination
        .get_data_if_present(&path)
        .await
        .map(|value| value.map(|(bytes, _)| bytes))
        .map_err(admin_store_error)
}

async fn get_admin_entry(
    coordination: &ZookeeperCoordination,
    key: &str,
) -> Result<Option<(Vec<u8>, Stat)>, AdminError> {
    let path = admin_path(coordination, key);
    let parent = path.rsplit_once('/').expect("admin key has parent").0;
    coordination.ensure_directory(parent).await.map_err(admin_store_error)?;
    coordination
        .get_data_if_present(&path)
        .await
        .map_err(admin_store_error)
}

async fn cas_admin_value(
    coordination: &ZookeeperCoordination,
    key: &str,
    current: Option<(Vec<u8>, Stat)>,
    value: &[u8],
) -> Result<bool, AdminError> {
    let path = admin_path(coordination, key);
    let mut multi = coordination.client.new_multi_writer();
    match current {
        Some((_, stat)) => {
            multi
                .add_set_data(&path, value, Some(stat.version))
                .map_err(|_| AdminError::Unavailable)?;
        }
        None => multi
            .add_create(
                &path,
                value,
                &CreateMode::Persistent.with_acls(Acls::creator_all()),
            )
            .map_err(|_| AdminError::Unavailable)?,
    }
    match multi.commit().await {
        Ok(_) => Ok(true),
        Err(error) => {
            let actual = get_admin_value(coordination, key).await?;
            if actual.as_deref() == Some(value) {
                return Ok(true);
            }
            match error.into() {
                zookeeper_client::Error::BadVersion | zookeeper_client::Error::NodeExists => {
                    Ok(false)
                }
                other => Err(admin_store_error(map_write_error(other))),
            }
        }
    }
}

async fn store_admin_value(
    coordination: &ZookeeperCoordination,
    key: &str,
    value: &[u8],
) -> Result<(), AdminError> {
    let path = admin_path(coordination, key);
    let parent = path.rsplit_once('/').expect("admin key has parent").0;
    coordination.ensure_directory(parent).await.map_err(admin_store_error)?;
    for _ in 0..ADMIN_CAS_RETRIES {
        let current = coordination.get_data_if_present(&path).await.map_err(admin_store_error)?;
        if current.as_ref().is_some_and(|(existing, _)| existing == value) {
            return Ok(());
        }
        let applied = if let Some((_, stat)) = current {
            let mut multi = coordination.client.new_multi_writer();
            multi.add_set_data(&path, value, Some(stat.version)).map_err(|_| AdminError::Unavailable)?;
            match multi.commit().await {
                Ok(_) => true,
                Err(error) => {
                    if get_admin_value(coordination, key).await?.as_deref() == Some(value) { true }
                    else if matches!(error.into(), zookeeper_client::Error::BadVersion) { false }
                    else { return Err(AdminError::Unavailable); }
                }
            }
        } else {
            cas_admin_value(coordination, key, None, value).await?
        };
        if applied { return Ok(()); }
    }
    Err(AdminError::Conflict)
}

fn admin_path(coordination: &ZookeeperCoordination, key: &str) -> String {
    format!("{}/admin-v1/{}", coordination.root, key.split('/').map(encode_segment).collect::<Vec<_>>().join("/"))
}

fn decode_admin_records<T: serde::de::DeserializeOwned>(
    bytes: Option<&[u8]>,
) -> Result<Vec<T>, AdminError> {
    bytes.map(serde_json::from_slice).transpose().map(|value| value.unwrap_or_default()).map_err(|_| AdminError::InvalidValue)
}

fn admin_store_error(error: Error) -> AdminError {
    match error {
        Error::InvalidIdentity => AdminError::InvalidIdentity,
        Error::Conflict | Error::StaleObservation => AdminError::Conflict,
        _ => AdminError::Unavailable,
    }
}

impl PartitionCoordination for ZookeeperCoordination {
    fn register<'a>(
        &'a self,
        slot: Slot,
        process: ProcessId,
    ) -> CoordinationFuture<'a, Registration> {
        Box::pin(async move {
            let generation = self.check_connected()?;
            let paths = self.ensure_scope(slot.scope()).await?;
            let session_identity = self.client.session_id().0.to_string();
            let slot_path = Self::slot_path(&paths, slot.rank());
            let attempt = increment_atomic(&self.registration_attempt)?;
            let witness =
                Self::witness_path(&paths, &process, &session_identity, generation, attempt);
            self.ensure_directory(witness.rsplit_once('/').expect("witness has parent").0)
                .await?;
            let record = RegistrationRecord {
                process: process.as_str().to_owned(),
                session_identity: session_identity.clone(),
                connection_generation: generation,
                witness: witness.clone(),
            };
            let record_data = encode(&record)?;
            let witness_data = encode(&WitnessRecord {
                process: process.as_str().to_owned(),
                session_identity: session_identity.clone(),
                connection_generation: generation,
            })?;
            let (_, guard_stat) = self.guard(&paths, slot.scope()).await?;
            let existing = self.client.get_data(&slot_path).await;
            let mut multi = self.client.new_multi_writer();
            multi
                .add_check_version(&paths.guard, guard_stat.version)
                .map_err(map_write_error)?;
            match existing {
                Ok((data, stat)) => {
                    let old: RegistrationRecord = decode(&data)?;
                    if stat.ephemeral_owner != self.client.session_id().0
                        || old.process != record.process
                        || old.session_identity != record.session_identity
                    {
                        return Err(Error::Conflict);
                    }
                    if old == record {
                        return self.resolve_registration(&slot, &record).await;
                    }
                    let witness_exists = self
                        .client
                        .check_stat(&witness)
                        .await
                        .map_err(map_read_error)?
                        .is_some();
                    if witness_exists {
                        return self.resolve_registration(&slot, &record).await;
                    }
                    let previous = Registration {
                        slot: slot.clone(),
                        process: ProcessId::new(old.process).map_err(|_| Error::Conflict)?,
                        session_identity: old.session_identity,
                        connection_generation: old.connection_generation,
                        witness: old.witness,
                    };
                    // Revoke every artifact tied to the previous witness in
                    // one guarded withdrawal transaction before publishing a
                    // replacement slot. The gap has no eligible owner.
                    self.withdraw(&previous).await?;
                    multi
                        .add_create(
                            &slot_path,
                            &record_data,
                            &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                        )
                        .map_err(map_write_error)?;
                    multi
                        .add_create(
                            &witness,
                            &witness_data,
                            &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                        )
                        .map_err(map_write_error)?;
                }
                Err(zookeeper_client::Error::NoNode) => {
                    multi
                        .add_create(
                            &slot_path,
                            &record_data,
                            &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                        )
                        .map_err(map_write_error)?;
                    multi
                        .add_create(
                            &witness,
                            &witness_data,
                            &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                        )
                        .map_err(map_write_error)?;
                }
                Err(error) => return Err(map_read_error(error)),
            }
            let result = multi.commit().await;
            #[cfg(test)]
            let result = result.and_then(|reply| self.test_reply(1, reply));
            match result {
                Ok(_) => self.resolve_registration(&slot, &record).await,
                Err(error) => match self.resolve_registration(&slot, &record).await {
                    Ok(registration) => Ok(registration),
                    Err(_) => Err(map_write_error(error.into())),
                },
            }
        })
    }

    fn join<'a>(
        &'a self,
        member: &'a Registration,
        nonce: JoinId,
    ) -> CoordinationFuture<'a, Candidacy> {
        Box::pin(async move {
            let (paths, _, witness_stat) = self.validate_registration(member).await?;
            let marker = join_marker(&paths, &nonce);
            if self
                .client
                .check_stat(&marker)
                .await
                .map_err(map_read_error)?
                .is_some()
            {
                return self.resolve_candidacy(member, &nonce).await;
            }
            for child in self
                .client
                .list_children(&paths.joins)
                .await
                .map_err(map_read_error)?
            {
                let path = format!("{}/{}", paths.joins, child);
                let Some((bytes, _)) = self.get_data_if_present(&path).await? else {
                    continue;
                };
                let existing: JoinRecord = decode(&bytes)?;
                if existing.witness == member.witness {
                    return Err(Error::Conflict);
                }
            }
            let (_, guard_stat) = self.guard(&paths, member.slot.scope()).await?;
            let marker_data = encode(&JoinRecord {
                process: member.process.as_str().to_owned(),
                session_identity: member.session_identity.clone(),
                connection_generation: member.connection_generation,
                slot_rank: member.slot.rank(),
                witness: member.witness.clone(),
                nonce: nonce.as_str().to_owned(),
            })?;
            let candidate_data = encode(&CandidateRecord {
                process: member.process.as_str().to_owned(),
                session_identity: member.session_identity.clone(),
                connection_generation: member.connection_generation,
                slot_rank: member.slot.rank(),
                witness: member.witness.clone(),
                join_id: nonce.as_str().to_owned(),
            })?;
            let mut multi = self.client.new_multi_writer();
            multi
                .add_check_version(&paths.guard, guard_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&member.witness, witness_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_set_data(
                    &member.witness,
                    &encode(&WitnessRecord {
                        process: member.process.as_str().to_owned(),
                        session_identity: member.session_identity.clone(),
                        connection_generation: member.connection_generation,
                    })?,
                    Some(witness_stat.version),
                )
                .map_err(map_write_error)?;
            multi
                .add_create(
                    &marker,
                    &marker_data,
                    &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                )
                .map_err(map_write_error)?;
            multi
                .add_create(
                    &format!("{}/{}", paths.candidates, candidate_prefix(&nonce)),
                    &candidate_data,
                    &CreateMode::EphemeralSequential.with_acls(Acls::creator_all()),
                )
                .map_err(map_write_error)?;
            let result = multi.commit().await;
            #[cfg(test)]
            let result = result.and_then(|reply| self.test_reply(2, reply));
            match result {
                Ok(_) => self.resolve_candidacy(member, &nonce).await,
                Err(error) => match self.resolve_candidacy(member, &nonce).await {
                    Ok(candidacy) => Ok(candidacy),
                    Err(_) => Err(map_write_error(error.into())),
                },
            }
        })
    }

    fn observe<'a>(&'a self, scope: &'a Scope) -> CoordinationFuture<'a, Observation> {
        Box::pin(async move {
            let session_generation = self.check_connected()?;
            let paths = self.ensure_scope(scope).await?;
            let token = self.invalidation_generation.load(Ordering::Acquire);
            let children = self
                .client
                .list_children(&paths.candidates)
                .await
                .map_err(map_read_error)?;
            let mut ordered = Vec::with_capacity(children.len());
            for name in children {
                let sequence = candidate_sequence(&name)?;
                let path = format!("{}/{}", paths.candidates, name);
                let (data, stat) = self.client.get_data(&path).await.map_err(map_read_error)?;
                let record: CandidateRecord = decode(&data)?;
                let (witness_data, witness_stat) = self
                    .client
                    .get_data(&record.witness)
                    .await
                    .map_err(map_read_error)?;
                let witness: WitnessRecord = decode(&witness_data)?;
                if stat.ephemeral_owner.to_string() != record.session_identity
                    || record.join_id.is_empty()
                    || witness_stat.ephemeral_owner != stat.ephemeral_owner
                    || witness.process != record.process
                    || witness.session_identity != record.session_identity
                    || witness.connection_generation != record.connection_generation
                {
                    return Err(Error::Conflict);
                }
                let slot_path = Self::slot_path(&paths, record.slot_rank);
                let (slot_data, slot_stat) = self
                    .client
                    .get_data(&slot_path)
                    .await
                    .map_err(map_read_error)?;
                let slot_record: RegistrationRecord = decode(&slot_data)?;
                if slot_stat.ephemeral_owner != stat.ephemeral_owner
                    || slot_record.process != record.process
                    || slot_record.session_identity != record.session_identity
                    || slot_record.connection_generation != record.connection_generation
                    || slot_record.witness != record.witness
                {
                    // Replacing a slot revokes older queue entries even if
                    // their session-owned ephemeral witnesses still exist.
                    continue;
                }
                ordered.push((
                    sequence,
                    Candidate {
                        process: ProcessId::new(record.process).map_err(|_| Error::Conflict)?,
                        join_id: JoinId::new(record.join_id).map_err(|_| Error::Conflict)?,
                        candidate_path: path,
                    },
                ));
            }
            ordered.sort_by_key(|(sequence, _)| *sequence);
            if ordered.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(Error::Conflict);
            }
            let election_order: Vec<_> = ordered
                .into_iter()
                .map(|(_, candidate)| candidate)
                .collect();
            let (epoch_data, _) = self
                .client
                .get_data(&paths.epoch)
                .await
                .map_err(map_read_error)?;
            let epoch: EpochRecord = decode(&epoch_data)?;
            let mut claim = None;
            let mut ready_owner = None;
            if let (
                Some(process),
                Some(session),
                Some(round),
                Some(candidate_path),
                Some(witness),
            ) = (
                epoch.owner.as_ref(),
                epoch.session_identity.as_ref(),
                epoch.round.as_ref(),
                epoch.candidate_path.as_ref(),
                epoch.claim_witness.as_ref(),
            ) {
                let owner_chain_current = if let Some((candidate_data, candidate_stat)) =
                    self.get_data_if_present(candidate_path).await?
                {
                    let candidate: CandidateRecord = decode(&candidate_data)?;
                    if candidate_stat.ephemeral_owner.to_string() != *session
                        || candidate.process != *process
                        || candidate.session_identity != *session
                        || candidate.connection_generation != epoch.connection_generation
                        || candidate.witness.is_empty()
                    {
                        false
                    } else if let Some((witness_data, witness_stat)) =
                        self.get_data_if_present(&candidate.witness).await?
                    {
                        let registration_witness: WitnessRecord = decode(&witness_data)?;
                        if witness_stat.ephemeral_owner.to_string() != *session
                            || registration_witness.process != candidate.process
                            || registration_witness.session_identity != candidate.session_identity
                            || registration_witness.connection_generation
                                != candidate.connection_generation
                        {
                            false
                        } else if let Some((slot_data, slot_stat)) = self
                            .get_data_if_present(&Self::slot_path(&paths, candidate.slot_rank))
                            .await?
                        {
                            let slot: RegistrationRecord = decode(&slot_data)?;
                            slot_stat.ephemeral_owner.to_string() == *session
                                && slot.process == candidate.process
                                && slot.session_identity == candidate.session_identity
                                && slot.connection_generation == candidate.connection_generation
                                && slot.witness == candidate.witness
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                } else {
                    false
                };
                if owner_chain_current {
                    if let Some((claim_data, claim_stat)) =
                        self.get_data_if_present(witness).await?
                    {
                        let claim_record: ClaimWitness = decode(&claim_data)?;
                        if claim_stat.ephemeral_owner.to_string() == *session
                            && claim_record.epoch == epoch.epoch
                            && claim_record.process == *process
                            && claim_record.round == *round
                            && claim_record.candidate_path == *candidate_path
                        {
                            claim = Some(EpochClaim::observed(
                                scope.clone(),
                                epoch.epoch,
                                ProcessId::new(process.clone()).map_err(|_| Error::Conflict)?,
                                session.clone(),
                                epoch.connection_generation,
                                RoundId::new(round.clone()).map_err(|_| Error::Conflict)?,
                                witness.clone(),
                            ));
                            let ready_path = ready_path(&paths, round);
                            if let Some((ready_data, ready_stat)) =
                                self.get_data_if_present(&ready_path).await?
                            {
                                let ready: ReadyRecord = decode(&ready_data)?;
                                if ready_stat.ephemeral_owner.to_string() == *session
                                    && ready.epoch == epoch.epoch
                                    && ready.process == *process
                                    && ready.round == *round
                                {
                                    ready_owner = Some(ReadyOwner {
                                        process: ProcessId::new(process.clone())
                                            .map_err(|_| Error::Conflict)?,
                                        session_identity: session.clone(),
                                        epoch: epoch.epoch,
                                        binding: ReadyBinding::new(
                                            ActivationId::new(ready.activation_id)
                                                .map_err(|_| Error::Conflict)?,
                                            ready.endpoint,
                                        )?,
                                    });
                                }
                            }
                        }
                    }
                }
            }
            if self.invalidation_generation.load(Ordering::Acquire) != token
                || self.connection_generation.load(Ordering::Acquire) != session_generation
            {
                return Err(Error::StaleObservation);
            }
            Ok(Observation::observed(
                scope.clone(),
                session_generation,
                election_order,
                claim,
                ready_owner,
                token,
                epoch.epoch,
            ))
        })
    }

    fn registered<'a>(
        &'a self,
        scope: &'a Scope,
    ) -> CoordinationFuture<'a, Vec<RegisteredReplica>> {
        Box::pin(async move {
            self.check_connected()?;
            let paths = self.ensure_scope(scope).await?;
            let children = self
                .client
                .list_children(&paths.slots)
                .await
                .map_err(map_read_error)?;
            let mut registered = Vec::new();
            for child in children {
                let rank = child.parse::<u32>().map_err(|_| Error::Conflict)?;
                if let Some((data, stat)) = self
                    .get_data_if_present(&Self::slot_path(&paths, rank))
                    .await?
                {
                    let record: RegistrationRecord = decode(&data)?;
                    if stat.ephemeral_owner.to_string() == record.session_identity {
                        registered.push(RegisteredReplica {
                            slot: Slot::new(scope.clone(), rank),
                            process: ProcessId::new(record.process).map_err(|_| Error::Conflict)?,
                            session_identity: record.session_identity,
                        });
                    }
                }
            }
            registered.sort_by_key(|replica| replica.slot.rank());
            Ok(registered)
        })
    }

    fn acquire<'a>(
        &'a self,
        candidacy: &'a Candidacy,
        seen: &'a Observation,
        round: RoundId,
    ) -> CoordinationFuture<'a, EpochClaim> {
        Box::pin(async move {
            let generation = self.check_connected()?;
            if candidacy.registration.slot.scope() != &seen.scope
                || seen.session_generation != generation
                || seen.refresh_token != self.invalidation_generation.load(Ordering::Acquire)
            {
                return Err(Error::StaleObservation);
            }
            let first = seen.election_order.first().ok_or(Error::Unavailable)?;
            if first.join_id != candidacy.join_id
                || first.process != *candidacy.registration.process()
                || first.candidate_path != candidacy.candidate_path
            {
                return Err(Error::Conflict);
            }
            let (paths, _, witness_stat) =
                self.validate_registration(&candidacy.registration).await?;
            let current_candidates = self
                .client
                .list_children(&paths.candidates)
                .await
                .map_err(map_read_error)?;
            let mut ordered: Vec<_> = current_candidates
                .iter()
                .map(|name| candidate_sequence(name).map(|sequence| (sequence, name)))
                .collect::<Result<_, _>>()?;
            ordered.sort_by_key(|(sequence, _)| *sequence);
            if ordered
                .first()
                .map(|(_, name)| format!("{}/{}", paths.candidates, name))
                != Some(candidacy.candidate_path.clone())
            {
                return Err(Error::Conflict);
            }
            let (candidate_data, candidate_stat) = self
                .client
                .get_data(&candidacy.candidate_path)
                .await
                .map_err(map_read_error)?;
            let candidate_record: CandidateRecord = decode(&candidate_data)?;
            if candidate_stat.ephemeral_owner != self.client.session_id().0
                || candidate_record.process != candidacy.registration.process.as_str()
                || candidate_record.session_identity != candidacy.registration.session_identity
                || candidate_record.connection_generation != generation
                || candidate_record.slot_rank != candidacy.registration.slot.rank()
                || candidate_record.witness != candidacy.registration.witness
                || candidate_record.join_id != candidacy.join_id.as_str()
            {
                return Err(Error::Expired);
            }
            let (_, guard_stat) = self
                .guard(&paths, candidacy.registration.slot.scope())
                .await?;
            let (epoch_data, epoch_stat) = self
                .client
                .get_data(&paths.epoch)
                .await
                .map_err(map_read_error)?;
            let current: EpochRecord = decode(&epoch_data)?;
            let round_path = claim_path(&paths, &round);
            if current.owner.as_deref() == Some(candidacy.registration.process.as_str())
                && current.session_identity.as_deref()
                    == Some(&candidacy.registration.session_identity)
                && current.connection_generation == generation
                && current.round.as_deref() == Some(round.as_str())
            {
                return self.resolve_claim(seen, candidacy, &round).await;
            }
            // Round ids are idempotency keys for the lifetime of the scope.
            // Keep a persistent tombstone even after the ephemeral owner
            // witness is removed, so a delayed replay cannot mint a new epoch.
            let history_path = round_history_path(&paths, &round);
            if self.get_data_if_present(&history_path).await?.is_some() {
                return Err(Error::StaleObservation);
            }
            // A delayed retry from a superseded round must not mint another
            // epoch. The persistent counter survives loss of its ephemeral owner.
            if current.epoch != seen.observed_epoch {
                return Err(Error::StaleObservation);
            }
            if !(0..i32::MAX).contains(&epoch_stat.version)
                || !(0..i32::MAX).contains(&witness_stat.version)
            {
                return Err(Error::Unavailable);
            }
            let next_epoch = current.epoch.checked_add(1).ok_or(Error::Unavailable)?;
            let next = EpochRecord {
                epoch: next_epoch,
                owner: Some(candidacy.registration.process.as_str().to_owned()),
                session_identity: Some(candidacy.registration.session_identity.clone()),
                connection_generation: generation,
                round: Some(round.as_str().to_owned()),
                candidate_path: Some(candidacy.candidate_path.clone()),
                claim_witness: Some(round_path.clone()),
            };
            let witness = ClaimWitness {
                epoch: next_epoch,
                process: candidacy.registration.process.as_str().to_owned(),
                session_identity: candidacy.registration.session_identity.clone(),
                connection_generation: generation,
                round: round.as_str().to_owned(),
                candidate_path: candidacy.candidate_path.clone(),
            };
            let mut obsolete = Vec::new();
            if let (Some(old_claim_path), Some(old_round)) =
                (current.claim_witness.as_ref(), current.round.as_ref())
            {
                if old_claim_path != &round_path {
                    if let Some((bytes, stat)) = self.get_data_if_present(old_claim_path).await? {
                        let old: ClaimWitness = decode(&bytes)?;
                        if old.epoch != current.epoch
                            || old.process != current.owner.as_deref().unwrap_or_default()
                            || old.session_identity
                                != current.session_identity.as_deref().unwrap_or_default()
                            || old.round != *old_round
                            || old.candidate_path
                                != current.candidate_path.as_deref().unwrap_or_default()
                        {
                            return Err(Error::Conflict);
                        }
                        obsolete.push((old_claim_path.clone(), stat));
                    }
                    let old_ready_path = ready_path(&paths, old_round);
                    if let Some((bytes, stat)) = self.get_data_if_present(&old_ready_path).await? {
                        let old_ready: ReadyRecord = decode(&bytes)?;
                        if old_ready.epoch == current.epoch
                            && old_ready.process == current.owner.as_deref().unwrap_or_default()
                            && old_ready.session_identity
                                == current.session_identity.as_deref().unwrap_or_default()
                            && old_ready.round == *old_round
                        {
                            obsolete.push((old_ready_path, stat));
                        } else {
                            return Err(Error::Conflict);
                        }
                    }
                }
            }
            let mut multi = self.client.new_multi_writer();
            multi
                .add_check_version(&paths.guard, guard_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&candidacy.candidate_path, candidate_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&candidacy.registration.witness, witness_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&paths.epoch, epoch_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_set_data(
                    &candidacy.registration.witness,
                    &encode(&WitnessRecord {
                        process: candidacy.registration.process.as_str().to_owned(),
                        session_identity: candidacy.registration.session_identity.clone(),
                        connection_generation: candidacy.registration.connection_generation,
                    })?,
                    Some(witness_stat.version),
                )
                .map_err(map_write_error)?;
            for (path, stat) in &obsolete {
                multi
                    .add_check_version(path, stat.version)
                    .map_err(map_write_error)?;
                multi
                    .add_delete(path, Some(stat.version))
                    .map_err(map_write_error)?;
            }
            multi
                .add_set_data(&paths.epoch, &encode(&next)?, Some(epoch_stat.version))
                .map_err(map_write_error)?;
            multi
                .add_create(
                    &round_path,
                    &encode(&witness)?,
                    &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                )
                .map_err(map_write_error)?;
            multi
                .add_create(
                    &history_path,
                    &encode(&witness)?,
                    &CreateMode::Persistent.with_acls(Acls::creator_all()),
                )
                .map_err(map_write_error)?;
            let result = multi.commit().await;
            #[cfg(test)]
            let result = result.and_then(|reply| self.test_reply(4, reply));
            match result {
                Ok(_) => Ok(EpochClaim::observed(
                    seen.scope.clone(),
                    next_epoch,
                    candidacy.registration.process.clone(),
                    candidacy.registration.session_identity.clone(),
                    generation,
                    round,
                    round_path,
                )),
                Err(error) => match self.resolve_claim(seen, candidacy, &round).await {
                    Ok(claim) => Ok(claim),
                    Err(_) => Err(map_write_error(error.into())),
                },
            }
        })
    }

    fn advertise<'a>(
        &'a self,
        claim: &'a EpochClaim,
        ready: ReadyBinding,
    ) -> CoordinationFuture<'a, ()> {
        Box::pin(async move {
            let generation = self.check_connected()?;
            if claim.session_generation != generation {
                return Err(Error::StaleObservation);
            }
            let paths = self.ensure_scope(&claim.scope).await?;
            let (_, guard_stat) = self.guard(&paths, &claim.scope).await?;
            let (epoch_data, epoch_stat) = self
                .client
                .get_data(&paths.epoch)
                .await
                .map_err(map_read_error)?;
            let epoch: EpochRecord = decode(&epoch_data)?;
            if epoch.epoch != claim.epoch
                || epoch.owner.as_deref() != Some(claim.process.as_str())
                || epoch.connection_generation != claim.session_generation
                || epoch.claim_witness.as_deref() != Some(claim.claim_witness.as_str())
            {
                return Err(Error::StaleObservation);
            }
            let (witness_data, witness_stat) =
                match self.client.get_data(&claim.claim_witness).await {
                    Ok(value) => value,
                    Err(zookeeper_client::Error::NoNode) => return Err(Error::Expired),
                    Err(error) => return Err(map_read_error(error)),
                };
            let witness: ClaimWitness = decode(&witness_data)?;
            if witness.epoch != claim.epoch
                || witness.process != claim.process.as_str()
                || witness.round != claim.round.as_str()
                || witness.session_identity.as_str() != self.client.session_id().0.to_string()
                || witness_stat.ephemeral_owner != self.client.session_id().0
            {
                return Err(Error::Expired);
            }
            let candidate_path = epoch.candidate_path.clone().ok_or(Error::Conflict)?;
            let (candidate_data, candidate_stat) = match self.client.get_data(&candidate_path).await
            {
                Ok(value) => value,
                Err(zookeeper_client::Error::NoNode) => return Err(Error::StaleObservation),
                Err(error) => return Err(map_read_error(error)),
            };
            let candidate: CandidateRecord = decode(&candidate_data)?;
            if candidate_stat.ephemeral_owner != self.client.session_id().0
                || candidate.process != claim.process.as_str()
                || candidate.session_identity != self.client.session_id().0.to_string()
                || candidate.connection_generation != generation
            {
                return Err(Error::Expired);
            }
            if witness.candidate_path != candidate_path {
                return Err(Error::StaleObservation);
            }
            let (registration_witness_data, registration_witness_stat) =
                match self.client.get_data(&candidate.witness).await {
                    Ok(value) => value,
                    Err(zookeeper_client::Error::NoNode) => return Err(Error::Expired),
                    Err(error) => return Err(map_read_error(error)),
                };
            let registration_witness: WitnessRecord = decode(&registration_witness_data)?;
            if registration_witness_stat.ephemeral_owner != self.client.session_id().0
                || registration_witness.process != candidate.process
                || registration_witness.session_identity != candidate.session_identity
                || registration_witness.connection_generation != candidate.connection_generation
            {
                return Err(Error::Expired);
            }
            let slot_path = Self::slot_path(&paths, candidate.slot_rank);
            let (slot_data, slot_stat) = match self.client.get_data(&slot_path).await {
                Ok(value) => value,
                Err(zookeeper_client::Error::NoNode) => return Err(Error::StaleObservation),
                Err(error) => return Err(map_read_error(error)),
            };
            let slot: RegistrationRecord = decode(&slot_data)?;
            if slot_stat.ephemeral_owner != self.client.session_id().0
                || slot.process != candidate.process
                || slot.session_identity != candidate.session_identity
                || slot.connection_generation != candidate.connection_generation
                || slot.witness != candidate.witness
            {
                return Err(Error::StaleObservation);
            }
            let path = ready_path(&paths, claim.round.as_str());
            let record = ReadyRecord {
                epoch: claim.epoch,
                process: claim.process.as_str().to_owned(),
                session_identity: self.client.session_id().0.to_string(),
                connection_generation: generation,
                round: claim.round.as_str().to_owned(),
                activation_id: ready.activation_id().as_str().to_owned(),
                endpoint: ready.endpoint().to_owned(),
            };
            let bytes = encode(&record)?;
            if let Some((existing, stat)) = self.get_data_if_present(&path).await? {
                if existing == bytes && stat.ephemeral_owner == self.client.session_id().0 {
                    return Ok(());
                }
                return Err(Error::Conflict);
            }
            let mut multi = self.client.new_multi_writer();
            multi
                .add_check_version(&paths.guard, guard_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&paths.epoch, epoch_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&candidate_path, candidate_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&slot_path, slot_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_check_version(&candidate.witness, registration_witness_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_set_data(
                    &candidate.witness,
                    &registration_witness_data,
                    Some(registration_witness_stat.version),
                )
                .map_err(map_write_error)?;
            multi
                .add_check_version(&claim.claim_witness, witness_stat.version)
                .map_err(map_write_error)?;
            multi
                .add_create(
                    &path,
                    &bytes,
                    &CreateMode::Ephemeral.with_acls(Acls::creator_all()),
                )
                .map_err(map_write_error)?;
            let result = multi.commit().await;
            #[cfg(test)]
            let result = result.and_then(|reply| self.test_reply(8, reply));
            match result {
                Ok(_) => Ok(()),
                Err(error) => match self.client.get_data(&path).await {
                    Ok((existing, stat))
                        if existing == bytes
                            && stat.ephemeral_owner == self.client.session_id().0 =>
                    {
                        Ok(())
                    }
                    _ => Err(map_write_error(error.into())),
                },
            }
        })
    }

    fn changed<'a>(&'a self, after: &'a Observation) -> CoordinationFuture<'a, Invalidation> {
        Box::pin(async move {
            self.check_connected()?;
            let mut session_watch = self.client.state_watcher();
            let paths = self.ensure_scope(&after.scope).await?;
            loop {
                if self.check_connected()? != after.session_generation
                    || self.invalidation_generation.load(Ordering::Acquire) != after.refresh_token
                {
                    return Ok(Invalidation {
                        generation: self.invalidation_generation.load(Ordering::Acquire),
                    });
                }
                let invalidation_token = self.invalidation_generation.load(Ordering::Acquire);
                let (children, child_watch) = self
                    .client
                    .list_and_watch_children(&paths.candidates)
                    .await
                    .map_err(map_read_error)?;
                let (epoch_data, _, epoch_watch) = self
                    .client
                    .get_and_watch_data(&paths.epoch)
                    .await
                    .map_err(map_read_error)?;
                let (_, _, guard_watch) = self
                    .client
                    .get_and_watch_data(&paths.guard)
                    .await
                    .map_err(map_read_error)?;
                let (ready_children, ready_watch) = self
                    .client
                    .list_and_watch_children(&paths.ready)
                    .await
                    .map_err(map_read_error)?;
                let local_session = self.client.session_id().0.to_string();
                let mut predecessor_paths = std::collections::BTreeSet::new();
                for (index, candidate) in after.election_order.iter().enumerate() {
                    let record = match self.client.get_data(&candidate.candidate_path).await {
                        Ok((bytes, _)) => decode::<CandidateRecord>(&bytes)?,
                        Err(zookeeper_client::Error::NoNode) => {
                            return Ok(Invalidation {
                                generation: self.bump_invalidation()?,
                            });
                        }
                        Err(error) => return Err(map_read_error(error)),
                    };
                    if record.session_identity == local_session && index > 0 {
                        predecessor_paths
                            .insert(after.election_order[index - 1].candidate_path.clone());
                    }
                }
                let mut predecessor_watches = tokio::task::JoinSet::new();
                for path in predecessor_paths {
                    match self.client.get_and_watch_data(&path).await {
                        Ok((_, _, watch)) => {
                            predecessor_watches.spawn(async move { watch.changed().await });
                        }
                        Err(zookeeper_client::Error::NoNode) => {
                            return Ok(Invalidation {
                                generation: self.bump_invalidation()?,
                            });
                        }
                        Err(error) => return Err(map_read_error(error)),
                    }
                }
                let current = self.observe(&after.scope).await?;
                let names_changed = children.len() != after.election_order.len()
                    || after.election_order.iter().any(|candidate| {
                        !children.iter().any(|name| {
                            format!("{}/{}", paths.candidates, name) == candidate.candidate_path
                        })
                    });
                let epoch_changed =
                    decode::<EpochRecord>(&epoch_data)?.epoch != after.observed_epoch;
                let ready_changed = after.claim.as_ref().is_some_and(|claim| {
                    ready_children.contains(&encode_segment(claim.round.as_str()))
                        != after.ready_owner.is_some()
                });
                if names_changed
                    || epoch_changed
                    || ready_changed
                    || current.ready_owner != after.ready_owner
                    || current.claim != after.claim
                {
                    return Ok(Invalidation {
                        generation: self.bump_invalidation()?,
                    });
                }
                if self.invalidation_generation.load(Ordering::Acquire) != invalidation_token {
                    return Ok(Invalidation {
                        generation: self.bump_invalidation()?,
                    });
                }
                let notified = tokio::select! {
                    _ = session_watch.changed() => true,
                    _ = child_watch.changed() => true,
                    Some(_) = predecessor_watches.join_next(), if !predecessor_watches.is_empty() => true,
                    _ = epoch_watch.changed() => true,
                    _ = guard_watch.changed() => true,
                    _ = ready_watch.changed() => true,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => false,
                };
                self.check_connected()?;
                if notified {
                    return Ok(Invalidation {
                        generation: self.bump_invalidation()?,
                    });
                }
                // Standard ZooKeeper watches are one-shot. Polling reconstructs
                // them and resnapshots authoritative state after every interval.
            }
        })
    }

    fn withdraw<'a>(&'a self, member: &'a Registration) -> CoordinationFuture<'a, ()> {
        Box::pin(async move {
            let (paths, slot_path, witness_stat) = self.validate_owned_registration(member).await?;
            let (slot_data, slot_stat) = self
                .client
                .get_data(&slot_path)
                .await
                .map_err(map_read_error)?;
            let (_, guard_stat) = self.guard(&paths, member.slot.scope()).await?;
            let slots: RegistrationRecord = decode(&slot_data)?;
            if slots.witness != member.witness {
                return Err(Error::StaleObservation);
            }
            let mut targets = vec![
                (slot_path, slot_stat),
                (member.witness.clone(), witness_stat),
            ];
            let mut owned_candidate_paths = std::collections::BTreeSet::new();
            let markers = self
                .client
                .list_children(&paths.joins)
                .await
                .map_err(map_read_error)?;
            for child in markers {
                let path = format!("{}/{}", paths.joins, child);
                let Some((data, marker_stat)) = self.get_data_if_present(&path).await? else {
                    continue;
                };
                let marker: JoinRecord = decode(&data).map_err(|_| Error::Conflict)?;
                if marker.witness == member.witness {
                    let children = self
                        .client
                        .list_children(&paths.candidates)
                        .await
                        .map_err(map_read_error)?;
                    let prefix = candidate_prefix_from_raw(&marker.nonce);
                    for candidate_name in children.iter().filter(|name| name.starts_with(&prefix)) {
                        let candidate_path = format!("{}/{}", paths.candidates, candidate_name);
                        if let Some((data, stat)) =
                            self.get_data_if_present(&candidate_path).await?
                        {
                            let candidate: CandidateRecord = decode(&data)?;
                            if stat.ephemeral_owner == self.client.session_id().0
                                && candidate.witness == member.witness
                                && candidate.process == member.process.as_str()
                                && candidate.session_identity == member.session_identity
                                && candidate.connection_generation == member.connection_generation
                            {
                                owned_candidate_paths.insert(candidate_path.clone());
                                targets.push((candidate_path, stat));
                            }
                        }
                    }
                    targets.push((path, marker_stat));
                }
            }
            let claim_children = self
                .client
                .list_children(&paths.claims)
                .await
                .map_err(map_read_error)?;
            let mut owned_rounds = std::collections::BTreeSet::new();
            for child in claim_children {
                let path = format!("{}/{}", paths.claims, child);
                if let Some((data, stat)) = self.get_data_if_present(&path).await? {
                    let record: ClaimWitness = decode(&data).map_err(|_| Error::Conflict)?;
                    if owned_candidate_paths.contains(&record.candidate_path)
                        && record.process == member.process.as_str()
                        && record.session_identity == member.session_identity
                        && stat.ephemeral_owner == self.client.session_id().0
                        && !targets.iter().any(|(target, _)| target == &path)
                    {
                        owned_rounds.insert(record.round);
                        targets.push((path, stat));
                    }
                }
            }
            let ready_children = self
                .client
                .list_children(&paths.ready)
                .await
                .map_err(map_read_error)?;
            for child in ready_children {
                let path = format!("{}/{}", paths.ready, child);
                if let Some((data, stat)) = self.get_data_if_present(&path).await? {
                    let record: ReadyRecord = decode(&data).map_err(|_| Error::Conflict)?;
                    if owned_rounds.contains(&record.round)
                        && record.process == member.process.as_str()
                        && record.session_identity == member.session_identity
                        && stat.ephemeral_owner == self.client.session_id().0
                        && !targets.iter().any(|(target, _)| target == &path)
                    {
                        targets.push((path, stat));
                    }
                }
            }
            targets.sort_by(|left, right| left.0.cmp(&right.0));
            targets.dedup_by(|left, right| left.0 == right.0);
            // One registration owns at most one slot, witness, marker,
            // candidate, claim and ready endpoint. Never partially delete.
            if targets.len() > 6 {
                return Err(Error::Unavailable);
            }
            let mut multi = self.client.new_multi_writer();
            multi
                .add_check_version(&paths.guard, guard_stat.version)
                .map_err(map_write_error)?;
            for (path, stat) in &targets {
                multi
                    .add_check_version(path, stat.version)
                    .map_err(map_write_error)?;
            }
            for (path, stat) in &targets {
                multi
                    .add_delete(path, Some(stat.version))
                    .map_err(map_write_error)?;
            }
            let result = multi.commit().await;
            #[cfg(test)]
            let result = result.and_then(|reply| self.test_reply(16, reply));
            match result {
                Ok(_) => Ok(()),
                Err(error) => {
                    let mut all_missing = true;
                    for (path, _) in &targets {
                        if self
                            .client
                            .check_stat(path)
                            .await
                            .map_err(map_read_error)?
                            .is_some()
                        {
                            all_missing = false;
                            break;
                        }
                    }
                    if all_missing {
                        Ok(())
                    } else {
                        Err(map_write_error(error.into()))
                    }
                }
            }
        })
    }
}

#[derive(Clone)]
struct ScopePaths {
    base: String,
    descriptor: String,
    guard: String,
    epoch: String,
    slots: String,
    witnesses: String,
    joins: String,
    candidates: String,
    claims: String,
    rounds: String,
    ready: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct GuardRecord {
    active: bool,
    generation: u64,
    configuration_digest: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct RegistrationRecord {
    process: String,
    session_identity: String,
    connection_generation: u64,
    witness: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct WitnessRecord {
    process: String,
    session_identity: String,
    connection_generation: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct JoinRecord {
    process: String,
    session_identity: String,
    connection_generation: u64,
    slot_rank: u32,
    witness: String,
    nonce: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct CandidateRecord {
    process: String,
    session_identity: String,
    connection_generation: u64,
    slot_rank: u32,
    witness: String,
    join_id: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct EpochRecord {
    epoch: u64,
    owner: Option<String>,
    session_identity: Option<String>,
    connection_generation: u64,
    round: Option<String>,
    candidate_path: Option<String>,
    claim_witness: Option<String>,
}

impl EpochRecord {
    fn empty() -> Self {
        Self {
            epoch: 0,
            owner: None,
            session_identity: None,
            connection_generation: 0,
            round: None,
            candidate_path: None,
            claim_witness: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ClaimWitness {
    epoch: u64,
    process: String,
    session_identity: String,
    connection_generation: u64,
    round: String,
    candidate_path: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct ReadyRecord {
    epoch: u64,
    process: String,
    session_identity: String,
    connection_generation: u64,
    round: String,
    activation_id: String,
    endpoint: String,
}

fn valid_root(root: &str) -> bool {
    root.starts_with('/')
        && root.len() > 1
        && !root.ends_with('/')
        && !root.contains("//")
        && root
            .split('/')
            .skip(1)
            .all(|part| !part.is_empty() && part != "." && part != "..")
        && root
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'_' | b'-' | b'.'))
}

fn encode_segment(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len() * 2);
    for byte in value.as_bytes() {
        use std::fmt::Write;
        let _ = write!(&mut encoded, "{byte:02x}");
    }
    encoded
}

fn decode_segment(value: &str) -> Result<String, Error> {
    if value.len() % 2 != 0 {
        return Err(Error::InvalidIdentity);
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().chunks_exact(2) {
        let high = (pair[0] as char).to_digit(16).ok_or(Error::InvalidIdentity)?;
        let low = (pair[1] as char).to_digit(16).ok_or(Error::InvalidIdentity)?;
        bytes.push(((high << 4) | low) as u8);
    }
    String::from_utf8(bytes).map_err(|_| Error::InvalidIdentity)
}

fn join_marker(paths: &ScopePaths, nonce: &JoinId) -> String {
    format!("{}/{}", paths.joins, encode_segment(nonce.as_str()))
}

fn candidate_prefix(nonce: &JoinId) -> String {
    candidate_prefix_from_raw(nonce.as_str())
}

fn candidate_prefix_from_raw(nonce: &str) -> String {
    format!("candidate-{}-", encode_segment(nonce))
}

fn claim_path(paths: &ScopePaths, round: &RoundId) -> String {
    format!("{}/{}", paths.claims, encode_segment(round.as_str()))
}

fn round_history_path(paths: &ScopePaths, round: &RoundId) -> String {
    format!("{}/{}", paths.rounds, encode_segment(round.as_str()))
}

fn ready_path(paths: &ScopePaths, round: &str) -> String {
    format!("{}/{}", paths.ready, encode_segment(round))
}

fn candidate_sequence(name: &str) -> Result<u64, Error> {
    let (prefix, suffix) = name.rsplit_once('-').ok_or(Error::Conflict)?;
    if !prefix.starts_with("candidate-")
        || prefix.ends_with('-')
        || suffix.len() != 10
        || !suffix.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(Error::Conflict);
    }
    let sequence = suffix.parse::<u64>().map_err(|_| Error::Conflict)?;
    if sequence >= i32::MAX as u64 {
        return Err(Error::Unavailable);
    }
    Ok(sequence)
}

fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, Error> {
    serde_json::to_vec(value).map_err(|_| Error::Conflict)
}

fn increment_atomic(value: &AtomicU64) -> Result<u64, Error> {
    let mut current = value.load(Ordering::Acquire);
    loop {
        let next = current.checked_add(1).ok_or(Error::Unavailable)?;
        match value.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return Ok(next),
            Err(observed) => current = observed,
        }
    }
}

fn decode<T: for<'de> Deserialize<'de>>(data: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(data).map_err(|_| Error::Conflict)
}

fn session_error(state: SessionState) -> Error {
    match state {
        SessionState::Expired | SessionState::AuthFailed | SessionState::Closed => Error::Expired,
        SessionState::Disconnected | SessionState::ConnectedReadOnly => Error::Disconnected,
        SessionState::SyncConnected => Error::Unavailable,
    }
}

fn map_read_error(error: zookeeper_client::Error) -> Error {
    match error {
        zookeeper_client::Error::SessionExpired
        | zookeeper_client::Error::AuthFailed
        | zookeeper_client::Error::ClientClosed => Error::Expired,
        zookeeper_client::Error::ConnectionLoss
        | zookeeper_client::Error::Timeout
        | zookeeper_client::Error::NoHosts => Error::Unavailable,
        zookeeper_client::Error::NoNode => Error::Conflict,
        zookeeper_client::Error::NotReadOnly => Error::Disconnected,
        zookeeper_client::Error::BadVersion
        | zookeeper_client::Error::NodeExists
        | zookeeper_client::Error::NoAuth => Error::Conflict,
        _ => Error::Unavailable,
    }
}

fn map_write_error(error: zookeeper_client::Error) -> Error {
    match error {
        zookeeper_client::Error::ConnectionLoss | zookeeper_client::Error::Timeout => {
            Error::UnknownCompletion
        }
        other => map_read_error(other),
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
mod reconnect_tests {
    use super::*;
    use crate::model::{PartitionId, ResourceId};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    #[ignore = "requires a disposable live ZooKeeper ensemble"]
    async fn surviving_session_retires_old_generation_without_reusing_its_grant() {
        let endpoints = std::env::var("CLUSTODIAN_ZK_ENDPOINTS")
            .expect("set CLUSTODIAN_ZK_ENDPOINTS to the disposable ZooKeeper ensemble");
        let suffix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let config = {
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
        let first = ZookeeperCoordination::connect(config)
            .await
            .expect("first client");
        let scope = Scope::new(
            format!("cluster-{suffix}"),
            ResourceId::new("resource").expect("resource"),
            "resource-incarnation",
            PartitionId::new("initialization-race").expect("partition"),
            "sha256:fixture-configuration",
        )
        .expect("race scope");
        let slot = Slot::new(scope.clone(), 0);
        let process = ProcessId::new("a").unwrap();
        first.lose_replies.store(31, Ordering::Release);
        let old = first.register(slot.clone(), process.clone()).await.unwrap();
        let candidate = first.join(&old, JoinId::new("old").unwrap()).await.unwrap();
        let seen = first.observe(&scope).await.unwrap();
        let claim = first
            .acquire(&candidate, &seen, RoundId::new("first").unwrap())
            .await
            .unwrap();
        let ready = || ReadyBinding::new(ActivationId::new("one").unwrap(), "http://a").unwrap();
        first.advertise(&claim, ready()).await.unwrap();

        // Inject the watcher effect while retaining real ephemeral nodes.
        increment_atomic(&first.connection_generation).unwrap();
        increment_atomic(&first.invalidation_generation).unwrap();
        assert!(first.advertise(&claim, ready()).await.is_err());
        assert!(first
            .join(&old, JoinId::new("stale").unwrap())
            .await
            .is_err());
        let new = first.register(slot, process).await.unwrap();
        assert_eq!(first.lose_replies.load(Ordering::Acquire), 0);
        assert!(first.withdraw(&old).await.is_err());
        let empty = first.observe(&scope).await.unwrap();
        assert!(empty.ready_owner().is_none());
        assert!(empty.election_order().is_empty());
        let next = first.join(&new, JoinId::new("new").unwrap()).await.unwrap();
        let seen = first.observe(&scope).await.unwrap();
        let fresh = first
            .acquire(&next, &seen, RoundId::new("second").unwrap())
            .await
            .unwrap();
        assert!(fresh.epoch() > claim.epoch());
        assert!(first.observe(&scope).await.unwrap().ready_owner().is_none());
        // Exceed the withdrawal limit in lifetime rounds. Only the latest
        // round can remain live alongside this registration and candidate.
        for i in 0..50 {
            let current = first.observe(&scope).await.unwrap();
            let next_claim = first
                .acquire(
                    &next,
                    &current,
                    RoundId::new(format!("repeat-{i}")).unwrap(),
                )
                .await
                .unwrap();
            first.advertise(&next_claim, ready()).await.unwrap();
        }
        assert_eq!(
            first
                .acquire(&next, &seen, RoundId::new("second").unwrap())
                .await,
            Err(Error::StaleObservation)
        );
        let paths = first.scope_paths(&scope);
        for directory in [&paths.claims, &paths.ready, &paths.joins, &paths.candidates] {
            assert_eq!(
                first.client.list_children(directory).await.unwrap().len(),
                1
            );
        }
        first.withdraw(&new).await.unwrap();
    }
}
