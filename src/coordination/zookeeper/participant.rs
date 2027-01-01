use super::{encode_segment, map_read_error, map_write_error, participant_session_path, Acls, CreateMode, Error, ZookeeperCoordination};
use crate::coordination::participant::{ParticipantTransitionClaim, ParticipantTransitionCompletion, ParticipantTransitionError as PortError, ParticipantTransitionFuture, ParticipantTransitionSnapshot, ParticipantTransitionStore, TransitionQueueVersion};
use crate::coordination::session::ParticipantSessionGuard;
use crate::model::{InstanceId, State};
use crate::transition::TransitionMessage;

const QUEUE_KEY: &str = "participants-v1/controller-output/pending-transitions";

fn port_error(error: Error) -> PortError {
    match error {
        Error::InvalidIdentity => PortError::Invalid,
        Error::Conflict | Error::StaleObservation => PortError::Stale,
        _ => PortError::Unavailable,
    }
}

fn queue_path(store: &ZookeeperCoordination) -> String { format!("{}/{}", store.root, QUEUE_KEY) }

fn version(value: i32) -> TransitionQueueVersion {
    TransitionQueueVersion::new("zookeeper", QUEUE_KEY, value.to_string())
}

fn current_state_path(store: &ZookeeperCoordination, session: &ParticipantSessionGuard, resource: &str, partition: &str) -> String {
    format!("{}/participants-v1/current-state/{}/{}/{}/{}", store.root,
        encode_segment(session.instance_id().as_str()), session.session_id().wire_value(),
        encode_segment(resource), encode_segment(partition))
}

async fn ensure_queue(store: &ZookeeperCoordination) -> Result<String, Error> {
    let parent = format!("{}/participants-v1/controller-output", store.root);
    store.ensure_directory(&parent).await?;
    let path = queue_path(store);
    match store.client.create(&path, b"[]", &CreateMode::Persistent.with_acls(Acls::creator_all())).await {
        Ok(_) | Err(zookeeper_client::Error::NodeExists) => Ok(path),
        Err(error) => Err(map_write_error(error)),
    }
}

fn decode_queue(bytes: &[u8]) -> Result<Vec<TransitionMessage>, Error> {
    let messages: Vec<TransitionMessage> = serde_json::from_slice(bytes).map_err(|_| Error::Conflict)?;
    if messages.iter().any(|message| message.message_id.is_empty()) { return Err(Error::Conflict); }
    Ok(messages)
}

async fn read_queue(store: &ZookeeperCoordination) -> Result<(String, Vec<TransitionMessage>, i32), Error> {
    let path = ensure_queue(store).await?;
    let (bytes, stat) = store.client.get_data(&path).await.map_err(map_read_error)?;
    Ok((path, decode_queue(&bytes)?, stat.version))
}

impl ParticipantTransitionStore for ZookeeperCoordination {
    fn enqueue<'a>(&'a self, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, TransitionQueueVersion> {
        Box::pin(async move {
            if message.message_id.is_empty() { return Err(PortError::Invalid); }
            for _ in 0..32 {
                let (path, mut messages, revision) = read_queue(self).await.map_err(port_error)?;
                if messages.iter().any(|candidate| candidate.message_id == message.message_id) {
                    return Err(PortError::Invalid);
                }
                messages.push(message.clone());
                let encoded = serde_json::to_vec(&messages).map_err(|_| PortError::Invalid)?;
                let (marker_path, marker_version, marker_stat) = self.controller_output_marker().await.map_err(port_error)?;
                let mut multi = self.client.new_multi_writer();
                multi.add_set_data(&path, &encoded, Some(revision)).map_err(|_| PortError::Invalid)?;
                multi.add_set_data(
                    &marker_path,
                    &ZookeeperCoordination::next_controller_input_version(marker_version).map_err(port_error)?,
                    Some(marker_stat.version),
                ).map_err(|_| PortError::Invalid)?;
                match multi.commit().await {
                    Ok(_) => return Ok(version(revision.saturating_add(1))),
                    Err(zookeeper_client::Error::BadVersion) => continue,
                    Err(error) => return Err(port_error(map_write_error(error))),
                }
            }
            Err(PortError::Stale)
        })
    }

    fn snapshot<'a>(&'a self) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot> {
        Box::pin(async move {
            let (_, messages, revision) = read_queue(self).await.map_err(port_error)?;
            Ok(ParticipantTransitionSnapshot { messages, version: version(revision) })
        })
    }

    fn changed<'a>(&'a self, seen: &'a TransitionQueueVersion) -> ParticipantTransitionFuture<'a, ParticipantTransitionSnapshot> {
        Box::pin(async move {
            loop {
                let (_, messages, revision) = read_queue(self).await.map_err(port_error)?;
                let current = version(revision);
                if &current != seen {
                    return Ok(ParticipantTransitionSnapshot { messages, version: current });
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        })
    }

    fn claim<'a>(&'a self, session: &'a ParticipantSessionGuard, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, ParticipantTransitionClaim> {
        Box::pin(async move {
            self.check_connected().map_err(port_error)?;
            let (queue, messages, queue_version) = read_queue(self).await.map_err(port_error)?;
            if !messages.iter().any(|candidate| candidate == message) { return Ok(ParticipantTransitionClaim::Withdrawn); }
            let session_path = participant_session_path(self, session.instance_id());
            let Some(session_stat) = self.validate_participant_guard(session).await.map_err(port_error)? else {
                return Ok(ParticipantTransitionClaim::SessionLost);
            };
            let mut multi = self.client.new_multi_writer();
            multi.add_check_version(&session_path, session_stat.version).map_err(|_| PortError::Invalid)?;
            multi.add_check_version(&queue, queue_version).map_err(|_| PortError::Invalid)?;
            match multi.commit().await {
                Ok(_) => Ok(ParticipantTransitionClaim::Claimed(version(queue_version))),
                Err(error) => {
                    if self.validate_participant_guard(session).await.map_err(port_error)?.is_none() { Ok(ParticipantTransitionClaim::SessionLost) }
                    else if matches!(error.into(), zookeeper_client::Error::BadVersion | zookeeper_client::Error::NoNode) { Err(PortError::Stale) }
                    else { Err(PortError::Unavailable) }
                }
            }
        })
    }

    fn current_state<'a>(&'a self, session: &'a ParticipantSessionGuard, resource: &'a str, partition: &'a str) -> ParticipantTransitionFuture<'a, Option<State>> {
        Box::pin(async move {
            let path = current_state_path(self, session, resource, partition);
            match self.get_data_if_present(&path).await.map_err(port_error)? {
                Some((bytes, _)) => {
                    let value = std::str::from_utf8(&bytes).map_err(|_| PortError::Invalid)?;
                    State::try_from(value).map(Some).map_err(|_| PortError::Invalid)
                }
                None => Ok(None),
            }
        })
    }

    fn discard<'a>(&'a self, expected: &'a TransitionQueueVersion, message: &'a TransitionMessage) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion> {
        Box::pin(async move {
            let (provider, key, token) = expected.parts();
            if provider != "zookeeper" || key != QUEUE_KEY { return Err(PortError::Invalid); }
            let expected_version = token.parse::<i32>().map_err(|_| PortError::Invalid)?;
            let (queue, mut messages, queue_version) = read_queue(self).await.map_err(port_error)?;
            if expected_version != queue_version { return Err(PortError::Stale); }
            let before = messages.len();
            messages.retain(|candidate| candidate.message_id != message.message_id);
            if messages.len() == before { return Ok(ParticipantTransitionCompletion::AlreadyCompleted); }
            let encoded = serde_json::to_vec(&messages).map_err(|_| PortError::Invalid)?;
            let (marker_path, marker_version, marker_stat) = self.controller_output_marker().await.map_err(port_error)?;
            let mut multi = self.client.new_multi_writer();
            multi.add_check_version(&queue, queue_version).map_err(|_| PortError::Invalid)?;
            multi.add_set_data(&queue, &encoded, Some(queue_version)).map_err(|_| PortError::Invalid)?;
            multi.add_set_data(
                &marker_path,
                &ZookeeperCoordination::next_controller_input_version(marker_version).map_err(port_error)?,
                Some(marker_stat.version),
            ).map_err(|_| PortError::Invalid)?;
            multi.commit().await.map_err(|error| port_error(map_write_error(error)))?;
            Ok(ParticipantTransitionCompletion::Applied(version(queue_version.saturating_add(1))))
        })
    }

    fn complete<'a>(&'a self, session: &'a ParticipantSessionGuard, expected: &'a TransitionQueueVersion, message: &'a TransitionMessage, resulting_state: Option<State>) -> ParticipantTransitionFuture<'a, ParticipantTransitionCompletion> {
        Box::pin(async move {
            let (provider, queue_key, token) = expected.parts();
            if provider != "zookeeper" || queue_key != QUEUE_KEY { return Err(PortError::Invalid); }
            let expected_version = token.parse::<i32>().map_err(|_| PortError::Invalid)?;
            if expected_version < 0 { return Err(PortError::Invalid); }
            self.check_connected().map_err(port_error)?;
            let (queue, mut messages, queue_version) = read_queue(self).await.map_err(port_error)?;
            let Some(index) = messages.iter().position(|candidate| candidate.message_id == message.message_id) else { return Ok(ParticipantTransitionCompletion::AlreadyCompleted); };
            if messages[index] != *message { return Ok(ParticipantTransitionCompletion::AlreadyCompleted); }
            if queue_version != expected_version { return Err(PortError::Stale); }
            let session_path = participant_session_path(self, session.instance_id());
            let Some(session_stat) = self.validate_participant_guard(session).await.map_err(port_error)? else { return Ok(ParticipantTransitionCompletion::SessionLost); };
            messages.remove(index);
            let encoded = serde_json::to_vec(&messages).map_err(|_| PortError::Invalid)?;
            let state_path = current_state_path(self, session, &message.resource, &message.partition);
            let state_parent = state_path.rsplit_once('/').expect("current state path parent").0;
            self.ensure_directory(state_parent).await.map_err(port_error)?;
            let existing_state = self.get_data_if_present(&state_path).await.map_err(port_error)?;
            let (marker_path, marker_version, marker_stat) =
                self.controller_input_marker().await.map_err(port_error)?;
            let mut multi = self.client.new_multi_writer();
            multi.add_check_version(&session_path, session_stat.version).map_err(|_| PortError::Invalid)?;
            multi.add_check_version(&queue, queue_version).map_err(|_| PortError::Invalid)?;
            multi.add_set_data(&queue, &encoded, Some(queue_version)).map_err(|_| PortError::Invalid)?;
            match (resulting_state, existing_state) {
                (Some(state), Some((_, stat))) => multi.add_set_data(&state_path, state.as_str().as_bytes(), Some(stat.version)).map_err(|_| PortError::Invalid)?,
                (Some(state), None) => multi.add_create(&state_path, state.as_str().as_bytes(), &CreateMode::Persistent.with_acls(Acls::creator_all())).map_err(|_| PortError::Invalid)?,
                (None, Some((_, stat))) => multi.add_delete(&state_path, Some(stat.version)).map_err(|_| PortError::Invalid)?,
                (None, None) => {},
            }
            multi.add_set_data(
                &marker_path,
                &ZookeeperCoordination::next_controller_input_version(marker_version)
                    .map_err(port_error)?,
                Some(marker_stat.version),
            ).map_err(|_| PortError::Invalid)?;
            match multi.commit().await {
                Ok(_) => Ok(ParticipantTransitionCompletion::Applied(version(queue_version.saturating_add(1)))),
                Err(error) => {
                    if self.validate_participant_guard(session).await.map_err(port_error)?.is_none() { Ok(ParticipantTransitionCompletion::SessionLost) }
                    else if matches!(error.into(), zookeeper_client::Error::BadVersion | zookeeper_client::Error::NoNode | zookeeper_client::Error::NodeExists) { Err(PortError::Stale) }
                    else { Err(PortError::Unavailable) }
                }
            }
        })
    }

    fn instance_is_current<'a>(&'a self, instance: &'a InstanceId, session: &'a ParticipantSessionGuard) -> ParticipantTransitionFuture<'a, bool> {
        Box::pin(async move {
            if instance != session.instance_id() { return Ok(false); }
            self.validate_participant_guard(session).await.map(|value| value.is_some()).map_err(port_error)
        })
    }
}
