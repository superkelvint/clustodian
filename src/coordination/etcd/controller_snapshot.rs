use super::{CoordinationError, EtcdCoordination, WatchError};
use crate::coordination::controller_snapshot::{
    ControllerInputSnapshot, ControllerInputValue, ControllerSnapshotError, ControllerSnapshotFuture,
    ControllerOutputStore, ControllerOutputUpdate, ControllerPublicationError,
    ControllerPublicationFence, ControllerPublicationReceipt, ControllerSnapshotStore,
    ControllerSnapshotView, ControllerVersion,
};
use std::collections::BTreeMap;

impl EtcdCoordination {
    pub fn controller_publication_fence(
        &self,
        authority: crate::election::ControllerAuthority,
    ) -> ControllerPublicationFence {
        ControllerPublicationFence::new("etcd", authority)
    }
}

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
                // Start after the full snapshot revision. Output-only writes
                // may cause one harmless wake, while live-instance deletes
                // must wake even when no durable input marker was advanced.
                let (snapshot, mut watch) = self.snapshot_and_watch_namespace().await.map_err(map_error)?;
                let snapshot = convert(snapshot);
                if snapshot.version().token() > seen.token() { return Ok(snapshot); }
                match watch.next().await {
                    Ok(event) if is_controller_input_event(event.key()) => {
                        return self
                            .controller_snapshot()
                            .await
                            .map(convert)
                            .map_err(map_error);
                    }
                    Ok(_) => continue,
                    Err(WatchError::Compacted { .. }) => {
                        let current = self.controller_snapshot().await.map_err(map_error)?;
                        let current = convert(current);
                        if current.version().token() > seen.token() {
                            return Ok(current);
                        }
                    }
                    Err(_) => return Err(ControllerSnapshotError::Unavailable),
                }
            }
        })
    }
}

fn is_controller_input_event(key: &str) -> bool {
    if key.starts_with("live/") || key.starts_with("current-state/") {
        return true;
    }
    let Some(encoded) = key.strip_prefix("metadata/") else {
        return false;
    };
    let Ok(decoded) = super::decode_segment(encoded) else {
        return true;
    };
    !decoded.starts_with("controller/output/") && decoded != "internal/session-sequence"
}

impl ControllerOutputStore for EtcdCoordination {
    fn publish<'a>(&'a self, update: &'a ControllerOutputUpdate) -> crate::coordination::controller_snapshot::ControllerPublishFuture<'a> {
        Box::pin(async move {
            if update.fence.provider() != "etcd" || update.expected_input.provider() != "etcd" {
                return Err(ControllerPublicationError::Invalid);
            }
            let authority = update.fence.authority::<crate::election::ControllerAuthority>()
                .ok_or(ControllerPublicationError::Invalid)?;
            let observed = i64::try_from(update.expected_input.token())
                .map_err(|_| ControllerPublicationError::Invalid)?;
            let revision = super::Revision::new(observed)
                .map_err(|_| ControllerPublicationError::Invalid)?;
            let pending_revision = match &update.expected_pending {
                Some(value) if value.provider() == "etcd" => Some(
                    super::Revision::new(i64::try_from(value.token()).map_err(|_| ControllerPublicationError::Invalid)?)
                        .map_err(|_| ControllerPublicationError::Invalid)?,
                ),
                Some(_) => return Err(ControllerPublicationError::Invalid),
                None => None,
            };
            let fence = authority.commit_fence(revision, update.live_sessions.clone());
            let version = self
                .publish_controller_outputs_with_fence(
                    &fence,
                    &update.external_view,
                    &update.pending_transitions,
                    pending_revision,
                )
                .await
                .map_err(|error| match error {
                    CoordinationError::StaleRevision => ControllerPublicationError::StaleInput,
                    CoordinationError::StaleController => ControllerPublicationError::StaleAuthority,
                    CoordinationError::InvalidValue | CoordinationError::InvalidKey => ControllerPublicationError::Invalid,
                    _ => ControllerPublicationError::Unavailable,
                })?;
            Ok(ControllerPublicationReceipt::new(ControllerVersion::new("etcd", version.value() as u64)))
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
