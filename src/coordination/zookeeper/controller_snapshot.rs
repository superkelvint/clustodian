use super::{decode_segment, map_read_error, Error, ZookeeperCoordination};
use crate::coordination::controller_snapshot::{
    ControllerInputSnapshot, ControllerInputValue, ControllerSnapshotError,
    ControllerOutputStore, ControllerOutputUpdate, ControllerPublicationError,
    ControllerPublicationFence, ControllerPublicationReceipt, ControllerPublishFuture,
    ControllerSnapshotFuture, ControllerSnapshotStore, ControllerSnapshotView, ControllerVersion,
};
use crate::model::{
    ActiveCurrentState, CurrentState, InstanceId, LiveInstance, ParticipantSessionSnapshot,
    PartitionId, ResourceId, SessionId, State,
};
use std::collections::BTreeMap;

fn map_error(error: Error) -> ControllerSnapshotError {
    match error {
        Error::InvalidIdentity | Error::Conflict | Error::StaleObservation => {
            ControllerSnapshotError::Invalid
        }
        _ => ControllerSnapshotError::Unavailable,
    }
}

async fn children(
    store: &ZookeeperCoordination,
    path: &str,
) -> Result<Vec<String>, Error> {
    match store.client.list_children(path).await {
        Ok(children) => Ok(children),
        Err(zookeeper_client::Error::NoNode) => Ok(Vec::new()),
        Err(error) => Err(map_read_error(error)),
    }
}

fn string_value(bytes: Vec<u8>) -> Result<String, Error> {
    String::from_utf8(bytes).map_err(|_| Error::Conflict)
}

async fn add_admin_value(
    store: &ZookeeperCoordination,
    metadata: &mut BTreeMap<String, ControllerInputValue>,
    key: &str,
    output_key: &str,
) -> Result<(), Error> {
    let path = super::admin_path(store, key);
    if let Some((bytes, stat)) = store.get_data_if_present(&path).await? {
        metadata.insert(
            output_key.to_owned(),
            ControllerInputValue::new(
                Some(string_value(bytes)?),
                ControllerVersion::new("zookeeper", stat.mzxid as u64),
            ),
        );
    }
    Ok(())
}

async fn read_metadata(
    store: &ZookeeperCoordination,
) -> Result<BTreeMap<String, ControllerInputValue>, Error> {
    let mut metadata = BTreeMap::new();
    add_admin_value(store, &mut metadata, "cluster", "cluster").await?;
    add_admin_value(store, &mut metadata, "instance-configs", "controller/instance-configs").await?;
    add_admin_value(store, &mut metadata, "throttles", "controller/throttles").await?;
    add_admin_value(store, &mut metadata, "controller/output/external-view", "controller/output/external-view").await?;
    add_admin_value(store, &mut metadata, "controller/output/processed-revision", "controller/output/processed-revision").await?;

    let resources_path = format!("{}/admin-v1/resources", store.root);
    for child in children(store, &resources_path).await? {
        // put_resource pre-encodes the resource name before admin_path applies
        // its normal segment encoding, so the path component is encoded twice.
        let resource = decode_segment(&decode_segment(&child)?)?;
        let key = format!("resources/{}", super::encode_segment(&resource));
        add_admin_value(
            store,
            &mut metadata,
            &key,
            &format!("controller/resources/{resource}"),
        )
        .await?;
    }

    let authorities_path = format!("{}/admin-v1/controller/resource-authority", store.root);
    for child in children(store, &authorities_path).await? {
        let resource = decode_segment(&child)?;
        let key = format!("controller/resource-authority/{resource}");
        add_admin_value(
            store,
            &mut metadata,
            &key,
            &format!("controller/resource-authority/{resource}"),
        )
        .await?;
    }

    let pending_path = format!("{}/participants-v1/controller-output/pending-transitions", store.root);
    if let Some((bytes, stat)) = store.get_data_if_present(&pending_path).await? {
        metadata.insert(
            "controller/output/pending-transitions".to_owned(),
            ControllerInputValue::new(
                Some(string_value(bytes)?),
                ControllerVersion::new("zookeeper", stat.version as u64),
            ),
        );
    }
    Ok(metadata)
}

async fn read_participants(
    store: &ZookeeperCoordination,
) -> Result<(ParticipantSessionSnapshot, i64), Error> {
    let live_path = format!("{}/participants-v1/live", store.root);
    store.ensure_directory(&live_path).await?;
    let (_, live_parent_stat) = store.client.get_data(&live_path).await.map_err(map_read_error)?;
    let mut live_instances = BTreeMap::new();
    for child in children(store, &live_path).await? {
        let instance = InstanceId::try_from(decode_segment(&child)?)
            .map_err(|_| Error::InvalidIdentity)?;
        let path = format!("{live_path}/{child}");
        let Some((bytes, stat)) = store.get_data_if_present(&path).await? else {
            continue;
        };
        if stat.ephemeral_owner == 0 {
            continue;
        }
        let session = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .map(SessionId::from_wire_value)
            .ok_or(Error::Conflict)?;
        live_instances.insert(instance.clone(), LiveInstance::new(instance, session));
    }

    let current_root = format!("{}/participants-v1/current-state", store.root);
    let mut active_current_state = BTreeMap::new();
    for (instance, live) in &live_instances {
        let instance_path = format!("{current_root}/{}", super::encode_segment(instance.as_str()));
        let session_path = format!("{instance_path}/{}", live.session_id().wire_value());
        let mut resources = BTreeMap::new();
        for resource_child in children(store, &session_path).await? {
            let resource = ResourceId::try_from(decode_segment(&resource_child)?)
                .map_err(|_| Error::InvalidIdentity)?;
            let resource_path = format!("{session_path}/{resource_child}");
            let mut current = CurrentState::builder();
            for partition_child in children(store, &resource_path).await? {
                let partition = PartitionId::try_from(decode_segment(&partition_child)?)
                    .map_err(|_| Error::InvalidIdentity)?;
                let path = format!("{resource_path}/{partition_child}");
                let Some((bytes, _)) = store.get_data_if_present(&path).await? else {
                    continue;
                };
                let value = std::str::from_utf8(&bytes).map_err(|_| Error::Conflict)?;
                let state = State::try_from(value).map_err(|_| Error::Conflict)?;
                current
                    .set_state(partition, instance.clone(), state)
                    .map_err(|_| Error::Conflict)?;
            }
            resources.insert(resource, current.build());
        }
        active_current_state.insert(
            instance.clone(),
            ActiveCurrentState::new(live.session_id(), resources),
        );
    }
    Ok((
        ParticipantSessionSnapshot::from_parts(live_instances, active_current_state),
        live_parent_stat.pzxid,
    ))
}

async fn snapshot(
    store: &ZookeeperCoordination,
) -> Result<ControllerInputSnapshot, Error> {
    for _ in 0..32 {
        let (_, marker_before, marker_stat_before) = store.controller_input_marker().await?;
        let (_, output_before, output_stat_before) = store.controller_output_marker().await?;
        let metadata = read_metadata(store).await?;
        let (participants, live_pzxid_before) = read_participants(store).await?;
        let (_, live_pzxid_after) = read_participants(store).await?;
        let (_, marker_after, marker_stat_after) = store.controller_input_marker().await?;
        let (_, output_after, output_stat_after) = store.controller_output_marker().await?;
        if marker_before != marker_after
            || marker_stat_before.version != marker_stat_after.version
            || output_before != output_after
            || output_stat_before.version != output_stat_after.version
            || live_pzxid_before != live_pzxid_after
        {
            continue;
        }
        let authoritative = (marker_stat_after.mzxid as u64).max(live_pzxid_after as u64);
        let version = authoritative.max(output_stat_after.mzxid as u64);
        let provider_version = ControllerVersion::new("zookeeper", version);
        return Ok(ControllerInputSnapshot::new(
            provider_version,
            ControllerVersion::new("zookeeper", authoritative),
            metadata,
            participants,
        ));
    }
    Err(Error::Unavailable)
}

impl ZookeeperCoordination {
    pub fn controller_publication_fence(
        &self,
        claim: super::EpochClaim,
    ) -> ControllerPublicationFence {
        ControllerPublicationFence::new("zookeeper", claim)
    }
}

impl ControllerSnapshotStore for ZookeeperCoordination {
    fn snapshot<'a>(&'a self) -> ControllerSnapshotFuture<'a> {
        Box::pin(async move { snapshot(self).await.map_err(map_error) })
    }

    fn changed<'a>(&'a self, seen: &'a ControllerVersion) -> ControllerSnapshotFuture<'a> {
        Box::pin(async move {
            if seen.provider() != "zookeeper" {
                return Err(ControllerSnapshotError::Invalid);
            }
            loop {
                let current = snapshot(self).await.map_err(map_error)?;
                if current.authoritative_version().token() > seen.token() {
                    return Ok(current);
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
    }
}

impl ControllerOutputStore for ZookeeperCoordination {
    fn publish<'a>(&'a self, update: &'a ControllerOutputUpdate) -> ControllerPublishFuture<'a> {
        Box::pin(async move {
            if update.fence.provider() != "zookeeper"
                || update.expected_input.provider() != "zookeeper"
            {
                return Err(ControllerPublicationError::Invalid);
            }
            let claim = update.fence.authority::<super::EpochClaim>()
                .ok_or(ControllerPublicationError::Invalid)?;
            let (marker_path, _, marker_stat) = self.controller_input_marker()
                .await
                .map_err(map_publication_error)?;
            let live_root = format!("{}/participants-v1/live", self.root);
            self.ensure_directory(&live_root).await.map_err(map_publication_error)?;
            let (_, live_parent_stat) = self.client.get_data(&live_root)
                .await
                .map_err(|error| map_publication_error(map_read_error(error)))?;
            let current_input = (marker_stat.mzxid as u64).max(live_parent_stat.pzxid as u64);
            if current_input != update.expected_input.token() {
                return Err(ControllerPublicationError::StaleInput);
            }

            let claim_checks = self.controller_claim_versions(claim)
                .await
                .map_err(map_publication_error)?;
            let pending_path = format!("{}/participants-v1/controller-output/pending-transitions", self.root);
            self.ensure_directory(&format!("{}/participants-v1/controller-output", self.root))
                .await
                .map_err(map_publication_error)?;
            let pending = self.get_data_if_present(&pending_path)
                .await
                .map_err(map_publication_error)?;
            let pending_version = match (&update.expected_pending, &pending) {
                (Some(expected), Some((_, stat)))
                    if expected.provider() == "zookeeper"
                        && i32::try_from(expected.token()).ok() == Some(stat.version) => stat.version,
                (None, None) => -1,
                _ => return Err(ControllerPublicationError::StaleInput),
            };
            let external_path = super::admin_path(self, "controller/output/external-view");
            let processed_path = super::admin_path(self, "controller/output/processed-revision");
            self.ensure_directory(&format!("{}/admin-v1/controller/output", self.root))
                .await
                .map_err(map_publication_error)?;
            let external = self.get_data_if_present(&external_path).await.map_err(map_publication_error)?;
            let processed = self.get_data_if_present(&processed_path).await.map_err(map_publication_error)?;
            let (output_marker_path, output_version, output_marker_stat) = self.controller_output_marker()
                .await
                .map_err(map_publication_error)?;
            let mut multi = self.client.new_multi_writer();
            multi.add_check_version(&marker_path, marker_stat.version)
                .map_err(|_| ControllerPublicationError::Invalid)?;
            multi.add_set_data(
                &output_marker_path,
                &super::ZookeeperCoordination::next_controller_input_version(output_version)
                    .map_err(map_publication_error)?,
                Some(output_marker_stat.version),
            ).map_err(|_| ControllerPublicationError::Invalid)?;
            for (path, version) in claim_checks {
                multi.add_check_version(&path, version)
                    .map_err(|_| ControllerPublicationError::Invalid)?;
            }
            for (instance, expected_session) in &update.live_sessions {
                let path = super::participant_session_path(self, instance);
                let Some((bytes, stat)) = self.get_data_if_present(&path)
                    .await
                    .map_err(map_publication_error)? else {
                    return Err(ControllerPublicationError::StaleInput);
                };
                let expected_text = expected_session.wire_value().to_string();
                if stat.ephemeral_owner == 0
                    || std::str::from_utf8(&bytes).ok() != Some(expected_text.as_str())
                {
                    return Err(ControllerPublicationError::StaleInput);
                }
                multi.add_check_version(&path, stat.version)
                    .map_err(|_| ControllerPublicationError::Invalid)?;
            }
            match external {
                Some((_, stat)) => multi.add_set_data(&external_path, update.external_view.as_bytes(), Some(stat.version))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
                None => multi.add_create(&external_path, update.external_view.as_bytes(), &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
            }
            match pending_version {
                version if version >= 0 => multi.add_set_data(&pending_path, update.pending_transitions.as_bytes(), Some(version))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
                _ => multi.add_create(&pending_path, update.pending_transitions.as_bytes(), &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
            }
            match processed {
                Some((_, stat)) => multi.add_set_data(&processed_path, update.expected_input.token().to_string().as_bytes(), Some(stat.version))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
                None => multi.add_create(&processed_path, update.expected_input.token().to_string().as_bytes(), &super::CreateMode::Persistent.with_acls(super::Acls::creator_all()))
                    .map_err(|_| ControllerPublicationError::Invalid)?,
            }
            match multi.commit().await {
                Ok(_) => Ok(ControllerPublicationReceipt::new(update.expected_input.clone())),
                Err(error) => match error.into() {
                    zookeeper_client::Error::BadVersion | zookeeper_client::Error::NoNode => {
                        Err(ControllerPublicationError::StaleInput)
                    }
                    zookeeper_client::Error::NodeExists => Err(ControllerPublicationError::StaleInput),
                    _ => Err(ControllerPublicationError::Unavailable),
                },
            }
        })
    }
}

fn map_publication_error(error: Error) -> ControllerPublicationError {
    match error {
        Error::InvalidIdentity => ControllerPublicationError::Invalid,
        Error::Conflict | Error::StaleObservation | Error::Expired => ControllerPublicationError::StaleAuthority,
        _ => ControllerPublicationError::Unavailable,
    }
}
