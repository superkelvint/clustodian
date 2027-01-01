use super::{CoordinationError, EtcdCoordination, WatchError};
use crate::coordination::controller_snapshot::{
    ControllerInputSnapshot, ControllerInputValue, ControllerSnapshotError, ControllerSnapshotFuture,
    ControllerSnapshotStore, ControllerSnapshotView, ControllerVersion,
};
use std::collections::BTreeMap;

pub(crate) fn convert(snapshot: super::CoordinationSnapshot) -> ControllerInputSnapshot {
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

impl ControllerSnapshotView for super::CoordinationSnapshot {
    fn revision_token(&self) -> u64 { self.revision().value() as u64 }
    fn authoritative_revision_token(&self) -> u64 { self.authoritative_revision().value() as u64 }
    fn metadata_entries(&self) -> Vec<(&str, Option<&str>)> {
        self.metadata().iter().map(|(key, entry)| (key.as_str(), entry.value())).collect()
    }
    fn participants(&self) -> &crate::model::ParticipantSessionSnapshot { super::CoordinationSnapshot::participants(self) }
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
                // Start after the full snapshot revision so derived output
                // writes are not replayed on every wait. They are ignored
                // below because they do not advance the authoritative input
                // version.
                let (snapshot, mut watch) = self.snapshot_and_watch_namespace().await.map_err(map_error)?;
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
