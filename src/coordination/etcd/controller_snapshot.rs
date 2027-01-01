use super::{CoordinationError, EtcdCoordination, WatchError};
use crate::coordination::controller_snapshot::{
    ControllerInputSnapshot, ControllerInputValue, ControllerSnapshotError, ControllerSnapshotFuture,
    ControllerSnapshotStore, ControllerVersion,
};
use std::collections::BTreeMap;

fn convert(snapshot: super::CoordinationSnapshot) -> ControllerInputSnapshot {
    let version = ControllerVersion::new("etcd", snapshot.revision().value() as u64);
    let authoritative = ControllerVersion::new(
        "etcd",
        snapshot.authoritative_revision().value() as u64,
    );
    let metadata = snapshot
        .metadata()
        .iter()
        .map(|(key, entry)| {
            (
                key.clone(),
                ControllerInputValue::new(
                    entry.value().map(str::to_owned),
                    ControllerVersion::new("etcd", entry.revision().value() as u64),
                ),
            )
        })
        .collect::<BTreeMap<_, _>>();
    ControllerInputSnapshot::new(version, authoritative, metadata, snapshot.participants().clone())
}

impl ControllerSnapshotStore for EtcdCoordination {
    fn snapshot<'a>(&'a self) -> ControllerSnapshotFuture<'a> {
        Box::pin(async move {
            let snapshot = self.controller_snapshot().await.map_err(map_error)?;
            Ok(convert(snapshot))
        })
    }

    fn changed<'a>(&'a self, seen: &'a ControllerVersion) -> ControllerSnapshotFuture<'a> {
        Box::pin(async move {
            if seen.provider() != "etcd" { return Err(ControllerSnapshotError::Invalid); }
            loop {
                let (snapshot, mut watch) = self
                    .snapshot_and_watch_namespace_from_authoritative()
                    .await
                    .map_err(map_error)?;
                let snapshot = convert(snapshot);
                if snapshot.authoritative_version().token() > seen.token() { return Ok(snapshot); }
                match watch.next().await {
                    Ok(_) | Err(WatchError::Compacted { .. }) => continue,
                    Err(_) => return Err(ControllerSnapshotError::Unavailable),
                }
            }
        })
    }
}

fn map_error(error: CoordinationError) -> ControllerSnapshotError {
    match error {
        CoordinationError::InvalidValue
        | CoordinationError::InvalidSession
        | CoordinationError::InvalidKey => ControllerSnapshotError::Invalid,
        _ => ControllerSnapshotError::Unavailable,
    }
}
