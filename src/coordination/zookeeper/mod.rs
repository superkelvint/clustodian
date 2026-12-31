Warning: truncated output (original token count: 26123)
Total output lines: 2548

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
use crate::model::{ResourceId, SessionId};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use zookeeper_client::{Acls, Client, CreateMode, SessionState, Stat};

const ROOT_MARKER: &[u8] = b"clustodian-coordination-v1";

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
            rounds…14123 tokens truncated…          if existing == bytes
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
