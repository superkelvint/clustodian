use super::{decode_segment, map_read_error, Error, ZookeeperCoordination};
use crate::coordination::controller_snapshot::{
    ControllerInputSnapshot, ControllerInputValue, ControllerSnapshotError,
    ControllerSnapshotFuture, ControllerSnapshotStore, ControllerSnapshotView,
    ControllerVersion,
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
                ControllerVersion::new("zookeeper", stat.mzxid as u64),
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
        let metadata = read_metadata(store).await?;
        let (participants, live_pzxid_before) = read_participants(store).await?;
        let (_, live_pzxid_after) = read_participants(store).await?;
        let (_, marker_after, marker_stat_after) = store.controller_input_marker().await?;
        if marker_before != marker_after
            || marker_stat_before.version != marker_stat_after.version
            || live_pzxid_before != live_pzxid_after
        {
            continue;
        }
        let version = (marker_stat_after.mzxid as u64).max(live_pzxid_after as u64);
        let provider_version = ControllerVersion::new("zookeeper", version);
        return Ok(ControllerInputSnapshot::new(
            provider_version.clone(),
            provider_version,
            metadata,
            participants,
        ));
    }
    Err(Error::Unavailable)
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
