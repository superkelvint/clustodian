//! etcd adapter for the provider-neutral partition election contract.

use super::{encode_segment, CoordinationError, EtcdCoordination, Revision};
use crate::coordination::partition::{
    ActivationId, Candidate, Candidacy, CoordinationFuture, EpochClaim, Error, Invalidation,
    JoinId, Observation, PartitionCoordination, ProcessId, ReadyBinding, ReadyOwner,
    RegisteredReplica, Registration, RoundId, Scope, Slot,
};
use etcd_client::{Compare, CompareOp, GetOptions, PutOptions, Txn, TxnOp};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::time::Duration;

const PARTITION_LEASE_TTL_SECONDS: i64 = 30;

#[derive(Clone, Debug, Deserialize, Serialize)]
struct RegistrationRecord {
    process: String,
    lease_id: i64,
    generation: u64,
    witness: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct CandidateRecord {
    process: String,
    lease_id: i64,
    generation: u64,
    rank: u32,
    witness: String,
    join_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct EpochRecord {
    epoch: u64,
    process: Option<String>,
    lease_id: Option<i64>,
    generation: u64,
    candidate_path: Option<String>,
    round: Option<String>,
    witness: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct RoundReceipt {
    process: String,
    lease_id: i64,
    candidate_path: String,
    epoch: u64,
    generation: u64,
    witness: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct ReadyRecord {
    process: String,
    lease_id: i64,
    epoch: u64,
    activation_id: String,
    endpoint: String,
}

fn map_error(error: CoordinationError) -> Error {
    match error {
        CoordinationError::LeaseExpired | CoordinationError::StaleSession(_) => Error::Expired,
        CoordinationError::Contention | CoordinationError::RegistrationLost => Error::Conflict,
        CoordinationError::InvalidKey
        | CoordinationError::InvalidValue
        | CoordinationError::InvalidCluster
        | CoordinationError::InvalidSession => Error::InvalidIdentity,
        _ => Error::Unavailable,
    }
}

fn encode<T: Serialize>(value: &T) -> Result<String, Error> {
    serde_json::to_string(value).map_err(|_| Error::Unavailable)
}

fn decode<T: for<'de> Deserialize<'de>>(value: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(value).map_err(|_| Error::Conflict)
}

fn scope_root(backend: &EtcdCoordination, scope: &Scope) -> String {
    backend.namespaced_key(&format!(
        "partition-v1/{}/{}/{}/{}/{}",
        encode_segment(scope.cluster_incarnation()),
        encode_segment(scope.resource().as_str()),
        encode_segment(scope.resource_incarnation()),
        encode_segment(scope.partition().as_str()),
        encode_segment(scope.configuration_digest()),
    ))
}

fn registration_key(backend: &EtcdCoordination, slot: &Slot) -> String {
    format!("{}/slots/{}", scope_root(backend, slot.scope()), slot.rank())
}

async fn get_key(backend: &EtcdCoordination, key: &str) -> Result<Option<(Vec<u8>, i64)>, Error> {
    let response = backend
        .kv_client()
        .get(key, None)
        .await
        .map_err(|_| Error::Unavailable)?;
    Ok(response.kvs().first().map(|value| {
        (value.value().to_vec(), value.mod_revision())
    }))
}

async fn keep_partition_lease(backend: EtcdCoordination, lease_id: i64) {
    let client = backend.client();
    loop {
        tokio::time::sleep(Duration::from_secs((PARTITION_LEASE_TTL_SECONDS / 3) as u64)).await;
        let Ok((mut keeper, mut responses)) = client.lease_client().keep_alive(lease_id).await else {
            return;
        };
        if keeper.keep_alive().await.is_err() {
            return;
        }
        match responses.message().await {
            Ok(Some(response)) if response.ttl() > 0 => {}
            _ => return,
        }
    }
}

impl PartitionCoordination for EtcdCoordination {
    fn register<'a>(
        &'a self,
        slot: Slot,
        process: ProcessId,
    ) -> CoordinationFuture<'a, Registration> {
        Box::pin(async move {
            let lease = self
                .client()
                .lease_client()
                .grant(PARTITION_LEASE_TTL_SECONDS, None)
                .await
                .map_err(|_| Error::Unavailable)?;
            let lease_id = lease.id();
            let witness = registration_key(self, &slot);
            let record = RegistrationRecord {
                process: process.as_str().to_owned(),
                lease_id,
                generation: 1,
                witness: witness.clone(),
            };
            let result = self
                .kv_client()
                .txn(
                    Txn::new()
                        .when([Compare::version(witness.clone(), CompareOp::Equal, 0)])
                        .and_then([TxnOp::put(
                            witness,
                            encode(&record)?,
                            Some(PutOptions::new().with_lease(lease_id)),
                        )]),
                )
                .await
                .map_err(|_| Error::Unavailable)?;
            if !result.succeeded() {
                let _ = self.client().lease_client().revoke(lease_id).await;
                return Err(Error::Conflict);
            }
            tokio::spawn(keep_partition_lease(self.clone(), lease_id));
            Ok(Registration::observed(
                slot,
                process,
                lease_id.to_string(),
                1,
                witness,
            ))
        })
    }

    fn join<'a>(
        &'a self,
        member: &'a Registration,
        nonce: JoinId,
    ) -> CoordinationFuture<'a, Candidacy> {
        Box::pin(async move {
            let lease_id = member.session_identity.parse::<i64>().map_err(|_| Error::Expired)?;
            let Some((bytes, _)) = get_key(self, &member.witness).await? else {
                return Err(Error::Expired);
            };
            let registration: RegistrationRecord = decode(&bytes)?;
            if registration.lease_id != lease_id
                || registration.process != member.process.as_str()
                || registration.generation != member.connection_generation
            {
                return Err(Error::StaleObservation);
            }
            let root = scope_root(self, member.slot.scope());
            let marker = format!("{root}/joins/{lease_id}/{}", encode_segment(nonce.as_str()));
            let candidate_path = format!("{root}/candidates/{lease_id}-{}", encode_segment(nonce.as_str()));
            let candidate = CandidateRecord {
                process: member.process.as_str().to_owned(),
                lease_id,
                generation: member.connection_generation,
                rank: member.slot.rank(),
                witness: member.witness.clone(),
                join_id: nonce.as_str().to_owned(),
            };
            if let Some((marker_value, _)) = get_key(self, &marker).await? {
                if marker_value.as_slice() != candidate_path.as_bytes() {
                    return Err(Error::Conflict);
                }
                let Some((candidate_value, _)) = get_key(self, &candidate_path).await? else {
                    return Err(Error::Expired);
                };
                let actual: CandidateRecord = decode(&candidate_value)?;
                if actual.process != candidate.process || actual.lease_id != candidate.lease_id
                    || actual.join_id != candidate.join_id || actual.witness != candidate.witness {
                    return Err(Error::Conflict);
                }
                return Ok(Candidacy::observed(member.clone(), nonce, candidate_path));
            }
            let result = self
                .kv_client()
                .txn(
                    Txn::new()
                        .when([
                            Compare::value(member.witness.clone(), CompareOp::Equal, bytes),
                            Compare::version(marker.clone(), CompareOp::Equal, 0),
                        ])
                        .and_then([
                            TxnOp::put(
                                marker,
                                candidate_path.clone(),
                                Some(PutOptions::new().with_lease(lease_id)),
                            ),
                            TxnOp::put(
                                candidate_path.clone(),
                                encode(&candidate)?,
                                Some(PutOptions::new().with_lease(lease_id)),
                            ),
                        ]),
                )
                .await
                .map_err(|_| Error::Unavailable)?;
            if !result.succeeded() {
                return Err(Error::Conflict);
            }
            Ok(Candidacy::observed(
                member.clone(),
                nonce,
                candidate_path,
            ))
        })
    }

    fn observe<'a>(&'a self, scope: &'a Scope) -> CoordinationFuture<'a, Observation> {
        Box::pin(async move {
            let root = scope_root(self, scope);
            let response = self
                .kv_client()
                .get(format!("{root}/"), Some(GetOptions::new().with_prefix()))
                .await
                .map_err(|_| Error::Unavailable)?;
            let mut snapshot = BTreeMap::new();
            for kv in response.kvs() {
                let key = String::from_utf8(kv.key().to_vec()).map_err(|_| Error::Conflict)?;
                snapshot.insert(key, (kv.value().to_vec(), kv.create_revision()));
            }
            let mut ordered = Vec::new();
            for (key, (bytes, create_revision)) in &snapshot {
                if !key.starts_with(&format!("{root}/candidates/")) {
                    continue;
                }
                let record: CandidateRecord = decode(bytes)?;
                let Some((slot_bytes, _)) = snapshot.get(&registration_key(self, &Slot::new(scope.clone(), record.rank))) else {
                    continue;
                };
                let slot: RegistrationRecord = decode(slot_bytes)?;
                if slot.lease_id != record.lease_id || slot.process != record.process || slot.witness != record.witness {
                    continue;
                }
                if slot.generation != record.generation {
                    continue;
                }
                ordered.push((*create_revision, Candidate {
                    process: ProcessId::new(record.process).map_err(|_| Error::InvalidIdentity)?,
                    join_id: JoinId::new(record.join_id).map_err(|_| Error::InvalidIdentity)?,
                    candidate_path: key.clone(),
                }));
            }
            ordered.sort_by_key(|(revision, _)| *revision);
            let election_order: Vec<_> = ordered.into_iter().map(|(_, candidate)| candidate).collect();
            let epoch_key = format!("{root}/epoch");
            let epoch_entry = snapshot.get(&epoch_key);
            let epoch = match epoch_entry {
                Some((bytes, _)) => decode::<EpochRecord>(bytes)?,
                None => EpochRecord { epoch: 0, process: None, lease_id: None, generation: 1, candidate_path: None, round: None, witness: None },
            };
            let mut claim = None;
            let mut ready_owner = None;
            if let (Some(process), Some(lease_id), Some(candidate_path), Some(round), Some(witness)) =
                (epoch.process.clone(), epoch.lease_id, epoch.candidate_path.clone(), epoch.round.clone(), epoch.witness.clone()) {
                let active_owner = if let Some((candidate_bytes, _)) = snapshot.get(&candidate_path) {
                    let candidate: CandidateRecord = decode(candidate_bytes)?;
                    let slot = Slot::new(scope.clone(), candidate.rank);
                    if let Some((slot_bytes, _)) = snapshot.get(&registration_key(self, &slot)) {
                        let registration: RegistrationRecord = decode(slot_bytes)?;
                        candidate.process == process && candidate.lease_id == lease_id
                            && candidate.witness == registration.witness
                            && candidate.generation == registration.generation
                            && registration.process == process && registration.lease_id == lease_id
                    } else { false }
                } else { false };
                if active_owner {
                claim = Some(EpochClaim::observed(
                    scope.clone(), epoch.epoch,
                    ProcessId::new(process.clone()).map_err(|_| Error::Conflict)?,
                    lease_id.to_string(), epoch.generation,
                    RoundId::new(round).map_err(|_| Error::Conflict)?, witness,
                ));
                if let Some((ready_bytes, _)) = snapshot.get(&format!("{root}/ready")) {
                    let ready: ReadyRecord = decode(ready_bytes)?;
                    if ready.process == process && ready.lease_id == lease_id && ready.epoch == epoch.epoch {
                        ready_owner = Some(ReadyOwner {
                            process: ProcessId::new(process).map_err(|_| Error::Conflict)?,
                            session_identity: lease_id.to_string(),
                            epoch: epoch.epoch,
                            binding: ReadyBinding::new(
                                ActivationId::new(ready.activation_id).map_err(|_| Error::Conflict)?,
                                ready.endpoint,
                            ).map_err(|_| Error::Conflict)?,
                        });
                    }
                }
                }
            }
            Ok(Observation::observed(
                scope.clone(), 1, election_order, claim, ready_owner,
                u64::try_from(response.header().map(|h| h.revision()).unwrap_or_default()).map_err(|_| Error::Unavailable)?,
                epoch.epoch,
            ))
        })
    }

    fn registered<'a>(&'a self, scope: &'a Scope) -> CoordinationFuture<'a, Vec<RegisteredReplica>> {
        Box::pin(async move {
            let root = scope_root(self, scope);
            let response = self.kv_client().get(format!("{root}/slots/"), Some(GetOptions::new().with_prefix()))
                .await.map_err(|_| Error::Unavailable)?;
            let mut replicas = Vec::new();
            for kv in response.kvs() {
                let record: RegistrationRecord = decode(kv.value())?;
                let rank = String::from_utf8(kv.key().to_vec()).ok()
                    .and_then(|key| key.rsplit('/').next().map(str::to_owned))
                    .and_then(|value| value.parse::<u32>().ok()).ok_or(Error::Conflict)?;
                replicas.push(RegisteredReplica {
                    slot: Slot::new(scope.clone(), rank),
                    process: ProcessId::new(record.process).map_err(|_| Error::Conflict)?,
                    session_identity: record.lease_id.to_string(),
                });
            }
            replicas.sort_by(|a, b| a.slot.cmp(&b.slot));
            Ok(replicas)
        })
    }

    fn acquire<'a>(
        &'a self,
        candidate: &'a Candidacy,
        seen: &'a Observation,
        round: RoundId,
    ) -> CoordinationFuture<'a, EpochClaim> {
        Box::pin(async move {
            let member = candidate.registration();
            let lease_id = member.session_identity.parse::<i64>().map_err(|_| Error::Expired)?;
            let root = scope_root(self, member.slot.scope());
            let round_key = format!("{root}/rounds/{lease_id}/{}", encode_segment(round.as_str()));
            if let Some((receipt_bytes, _)) = get_key(self, &round_key).await? {
                let receipt: RoundReceipt = decode(&receipt_bytes)?;
                if receipt.process != member.process.as_str()
                    || receipt.lease_id != lease_id
                    || receipt.candidate_path != candidate.candidate_path {
                    return Err(Error::Conflict);
                }
                let Some((registration_bytes, _)) = get_key(self, &member.witness).await? else {
                    return Err(Error::Expired);
                };
                let registration: RegistrationRecord = decode(&registration_bytes)?;
                if registration.lease_id != lease_id
                    || registration.process != member.process.as_str()
                    || registration.generation != member.connection_generation
                    || receipt.generation != member.connection_generation
                    || get_key(self, &candidate.candidate_path).await?.is_none() {
                    return Err(Error::Expired);
                }
                return Ok(EpochClaim::observed(
                    member.slot.scope().clone(), receipt.epoch, member.process.clone(),
                    member.session_identity.clone(), receipt.generation, round,
                    receipt.witness,
                ));
            }
            let current = self.observe(candidate.registration().slot().scope()).await?;
            if seen.scope() != candidate.registration().slot().scope()
                || current.election_order().first().map(|c| &c.candidate_path) != Some(&candidate.candidate_path)
                || current.election_order() != seen.election_order()
                || current.claim() != seen.claim()
                || current.ready_owner() != seen.ready_owner()
                || current.session_generation != seen.session_generation
                || current.observed_epoch != seen.observed_epoch
            { return Err(Error::StaleObservation); }
            let epoch_key = format!("{root}/epoch");
            let existing = get_key(self, &epoch_key).await?;
            let mut epoch = match existing.as_ref() {
                Some((bytes, _)) => decode::<EpochRecord>(bytes)?,
                None => EpochRecord { epoch: 0, process: None, lease_id: None, generation: 1, candidate_path: None, round: None, witness: None },
            };
            if epoch.epoch != seen.observed_epoch {
                return Err(Error::StaleObservation);
            }
            if epoch.round.as_deref() == Some(round.as_str()) {
                return Err(Error::Conflict);
            }
            epoch.epoch = epoch.epoch.checked_add(1).ok_or(Error::Unavailable)?;
            epoch.process = Some(member.process.as_str().to_owned());
            epoch.lease_id = Some(lease_id);
            epoch.generation = member.connection_generation;
            epoch.candidate_path = Some(candidate.candidate_path.clone());
            epoch.round = Some(round.as_str().to_owned());
            epoch.witness = Some(format!("{}:{}", lease_id, round.as_str()));
            let value = encode(&epoch)?;
            let receipt = RoundReceipt {
                process: member.process.as_str().to_owned(),
                lease_id,
                candidate_path: candidate.candidate_path.clone(),
                epoch: epoch.epoch,
                generation: member.connection_generation,
                witness: epoch.witness.clone().ok_or(Error::Unavailable)?,
            };
            let receipt_value = encode(&receipt)?;
            let mut comparisons = vec![Compare::value(member.witness.clone(), CompareOp::Equal,
                get_key(self, &member.witness).await?.ok_or(Error::Expired)?.0)];
            let Some((candidate_bytes, _)) = get_key(self, &candidate.candidate_path).await? else {
                return Err(Error::Expired);
            };
            comparisons.push(Compare::value(candidate.candidate_path.clone(), CompareOp::Equal, candidate_bytes));
            comparisons.push(Compare::version(round_key.clone(), CompareOp::Equal, 0));
            match existing {
                Some((_, revision)) => comparisons.push(Compare::mod_revision(epoch_key.clone(), CompareOp::Equal, revision)),
                None => comparisons.push(Compare::version(epoch_key.clone(), CompareOp::Equal, 0)),
            }
            let result = self.kv_client().txn(Txn::new().when(comparisons).and_then([
                TxnOp::put(epoch_key, value, None),
                TxnOp::put(round_key, receipt_value, None),
            ]))
                .await.map_err(|_| Error::Unavailable)?;
            if !result.succeeded() { return Err(Error::Conflict); }
            Ok(EpochClaim::observed(member.slot.scope().clone(), epoch.epoch,
                member.process.clone(), member.session_identity.clone(), member.connection_generation,
                round, epoch.witness.unwrap_or_default()))
        })
    }

    fn advertise<'a>(&'a self, claim: &'a EpochClaim, ready: ReadyBinding) -> CoordinationFuture<'a, ()> {
        Box::pin(async move {
            let root = scope_root(self, claim.scope());
            let epoch_key = format!("{root}/epoch");
            let Some((bytes, revision)) = get_key(self, &epoch_key).await? else { return Err(Error::Expired); };
            let epoch: EpochRecord = decode(&bytes)?;
            if epoch.epoch != claim.epoch() || epoch.process.as_deref() != Some(claim.process().as_str())
                || epoch.lease_id.map(|id| id.to_string()).as_deref() != Some(claim.session_identity())
                || epoch.witness.as_deref() != Some(&claim.claim_witness) { return Err(Error::Expired); }
            let lease_id = claim.session_identity().parse::<i64>().map_err(|_| Error::Expired)?;
            let candidate_path = epoch.candidate_path.as_deref().ok_or(Error::Expired)?;
            let Some((candidate_bytes, _)) = get_key(self, candidate_path).await? else { return Err(Error::Expired); };
            let candidate: CandidateRecord = decode(&candidate_bytes)?;
            if candidate.process != claim.process().as_str() || candidate.lease_id != lease_id {
                return Err(Error::Expired);
            }
            let slot = Slot::new(claim.scope().clone(), candidate.rank);
            let slot_key = registration_key(self, &slot);
            let Some((slot_bytes, _)) = get_key(self, &slot_key).await? else { return Err(Error::Expired); };
            let registration: RegistrationRecord = decode(&slot_bytes)?;
            if registration.lease_id != lease_id || registration.witness != candidate.witness {
                return Err(Error::Expired);
            }
            let record = ReadyRecord { process: claim.process().as_str().to_owned(), lease_id,
                epoch: claim.epoch(), activation_id: ready.activation_id().as_str().to_owned(), endpoint: ready.endpoint().to_owned() };
            let response = self.kv_client().txn(Txn::new().when([
                Compare::mod_revision(epoch_key, CompareOp::Equal, revision),
                Compare::value(candidate_path.to_owned(), CompareOp::Equal, candidate_bytes),
                Compare::value(slot_key, CompareOp::Equal, slot_bytes),
            ]).and_then([TxnOp::put(format!("{root}/ready"), encode(&record)?, Some(PutOptions::new().with_lease(lease_id)))]))
                .await.map_err(|_| Error::Unavailable)?;
            if !response.succeeded() { return Err(Error::Conflict); }
            Ok(())
        })
    }

    fn changed<'a>(&'a self, after: &'a Observation) -> CoordinationFuture<'a, Invalidation> {
        Box::pin(async move {
            let revision = i64::try_from(after.refresh_token).map_err(|_| Error::Unavailable)?;
            let next_revision = revision.checked_add(1).ok_or(Error::Unavailable)?;
            let start = Revision::new(next_revision).map_err(map_error)?;
            let mut watch = self.watch_namespace_from(start).await.map_err(map_error)?;
            watch.next().await.map_err(|_| Error::Disconnected)?;
            Ok(Invalidation { generation: after.refresh_token.saturating_add(1) })
        })
    }

    fn withdraw<'a>(&'a self, member: &'a Registration) -> CoordinationFuture<'a, ()> {
        Box::pin(async move {
            let lease_id = member.session_identity.parse::<i64>().map_err(|_| Error::Expired)?;
            let Some((bytes, _)) = get_key(self, &member.witness).await? else { return Ok(()); };
            let record: RegistrationRecord = decode(&bytes)?;
            if record.lease_id != lease_id || record.process != member.process.as_str() { return Err(Error::StaleObservation); }
            self.client().lease_client().revoke(lease_id).await.map_err(|_| Error::Unavailable)?;
            Ok(())
        })
    }
}
