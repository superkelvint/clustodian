# Coordination v1 implementation evidence

Status: **incomplete qualification report**. The branch has substantive C01,
C02 and C05 implementation, but several normative acceptance criteria remain
open. This report distinguishes current local evidence from historical backend
evidence and does not count ignored tests or simulations as passes.

Audited upstream specification: `searchkernel3` branch
`codex/solrcloud-framework`,
`docs/architecture/distributed-search/clustodian-coordination-design.md`.
Audited Clustodian source includes the PR head `f3e9c77` and this branch's
coordination changes. The immutable source revision is recorded in the handoff
message. The fixture manifest SHA-256 is
`cb80a7ab2dcabe01cd06448ed574521357e004b1f64bf5a42dfafb576a6eb252`.

## C01–C06 compliance matrix

| Requirement | Implementation and tests | Reached events and evidence | Status |
|---|---|---|---|
| C01 shared core, session check, and feature isolation | `Cargo.toml`, `src/coordination/session.rs`, etcd participant adapter, `src/coordination/partition.rs`, `src/coordination/zookeeper/mod.rs` | ZooKeeper only and controller-assigned feature checks passed. Current workspace no-default and all-feature suites passed. | Partial: compile-fail authority checks and the complete isolated/combined feature matrix still need final-head evidence. |
| C02 descriptor, persistent incarnation guard, exact registration ownership | ZooKeeper descriptor and external tombstone guard; per-attempt witness; registration replacement updates the slot atomically. Observation and acquisition validate candidate, registration witness, slot, and session chain. | Current ZooKeeper-only unit suite passed 70 tests. Historical live ZooKeeper 3.9.3 tests covered ordinary registration and tombstoning, but were not run against this source. Replacement artifacts are logically rejected through the slot chain; complete atomic cleanup and bounded witness retirement are not established. | Incomplete. |
| C02 stable join and ambiguous candidate creation | JoinId marker and sequential candidate are created in one multi; resolution checks marker, candidate and session ownership. | Historical live happy path only. No current live lost-reply injection, cross-session adoption, or delete/recreate schedule. | Incomplete. |
| C02 predecessor watches, reconnect, polling, and uncertainty | One-shot candidate/epoch/guard/ready watches, invalidation counter, and one-second bounded resnapshot loop in `zookeeper/mod.rs`. | Current feature build and unit tests pass. No current live ensemble run. Watches are not yet proven predecessor-specific; stale callback, connectivity loss and reconstruction schedules remain open. | Incomplete. |
| C02 claim, readiness, and withdrawal | Epoch and ready records use guarded multis. Observation validates current registration ownership before returning a claim or ready owner. Withdrawal uses one conditional multi and propagates backend read failures other than `NoNode`. | Historical live test covered claim, ready, normal withdrawal and second shard. No current live test, ambiguous withdrawal, expiry, or metadata-bound schedule. Withdrawal can refuse when obsolete artifacts exceed its fixed transaction bound. | Incomplete. |
| C03 downstream SearchKernel binding | No SearchKernel files or dependency pins changed. | No SearchKernel verifier, application process, Solr, or Elasticsearch was used. | Separate downstream integration; incomplete. |
| C04 default etcd, model, Helix and randomized regressions | Existing tests and conformance tools. | Current workspace suites passed. The sequential etcd suite passed 80/80 after bounded lease-expiry polling. Actual pre/post transaction controller-process-death tests and storage replacement and reopen tests passed locally; four high-value tests also passed against a disposable three-member etcd 3.7.1 cluster. No current Helix differential run. | Incomplete: full fault schedules and Helix evidence remain. |
| C04 two-shard ZooKeeper and fault schedules | `tests/zookeeper_client_contract.rs`, `tests/zookeeper_coordination_live.rs`. | Historical ZooKeeper 3.9.3 three-member happy path covered two partitions. Current live tests are ignored because the host has no Docker daemon or running ensemble. Lost replies, expiration, watch loss, stale callbacks, storage replacement and interrupted activation have not been run end to end. | Incomplete. |
| C05 evidence and protected allocation transitions | `src/coordination/allocation.rs`, `src/coordination/etcd/allocation.rs`, `src/controller/allocation.rs`. Assignment and exclusion evidence bind exact previous/result protected sets. Admission evidence binds active primary approval and session; commit checks primary and recovering sessions. A persistent genesis guard rejects missing state after initialization. Duplicate physical store UUIDs are rejected. | Named assignment-subset, self-approval and store-binding negative controls pass. Live evidence retry and genesis-loss regression pass. Latest sequential suite reached evidence, owner-loss, exclusion/promotion and process-death tests. | Partial: trusted application verifier is a port validated with test claims, not SearchKernel evidence. |
| C05 store incarnation, rebind, retirement and allocation serial | Persistent store UUID, allocation ID and retired-ID checks exist. | Duplicate active store bindings and retired identity reuse are rejected in unit tests. There is no explicit intact-store session-rebind transition or authoritative monotone allocation serial allocator; replacement and reopen semantics are not fully qualified. | Incomplete. |
| C05 outcome retry and retention | Per-change immutable receipt, evidence revision check, one-time evidence consumption, and `resolve` are implemented. | Ambiguous before/after transaction failpoints and exact retry have live etcd tests. The current latest full run reached both controller-process-death schedules; previous checkpoint had local and three-member after-commit evidence. | Partial: outcome/evidence metadata has no bounded issuer counters, retirement watermark, or expired replay window and can grow without bound. |
| C05 controller reconciliation and exclusive modes | Controller-owned bounded request worker supports unavailable, assignment and activation operations. | Owner loss and exclusion/promotion CAS races have live etcd coverage. There is no complete deterministic candidate reconciliation loop, interrupted preparation recovery, unavailable convergence, or planner mode exclusion. | Incomplete. |
| C06 executable coordination-v1 fixtures | Ten JSON cases and SHA-256 manifest under `tests/fixtures/coordination-v1`. | `tests/coordination_fixtures.rs` checks schema, checksums, names and sorted sets only. It does not execute fixture events against state machines/providers or compare typed outcomes and final state. | Incomplete. |
| C06 negative controls, live fault timelines, and immutable handoff | Tests include targeted negative controls for evidence subset, self-approval, store duplication, replay and stale authority. | Required named negative controls and live fault timelines remain absent for many fixture cases. No integration-ready immutable handoff is declared while acceptance remains open. | Incomplete. |

## Current host and qualification

The host did not have `protoc`; protobuf compiler 29.3 was downloaded to
`/tmp/protoc` and used with `PROTOC=/tmp/protoc/bin/protoc`. No toolchain file
was changed. `etcd` 3.7.1 is installed. Docker is installed but its daemon
socket is unavailable, so the documented disposable ZooKeeper setup cannot
run here.

Current local evidence on the audited source:

- Passed `cargo fmt --all --check`.
- Passed `PROTOC=/tmp/protoc/bin/protoc cargo clippy --workspace --all-targets --all-features -- -D warnings`.
- Passed `PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --no-default-features`.
- Passed `PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --all-features`; both live ZooKeeper tests remained ignored.
- Passed `PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' -- --test-threads=1` with 80 tests.
- Passed the strengthened storage replacement case after committing an allocation. Fresh storage has no receipt, and the old controller authority cannot replay the expected write.
- Passed intact storage restart after allocation commit. The existing data directory reopens with the same durable receipt and allocation state.
- Passed compacted namespace watch recovery after publishing a participant CurrentState update. The controller ExternalView reached the post-compaction `STANDBY` state.
- Passed `PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian --lib --no-default-features --features zookeeper` with 70 tests; the ZooKeeper live target compiled with `--no-run`.

The sequential etcd suite covers the pre-commit and post-commit process-death
tests and local storage replacement. A separate disposable three-member etcd
3.7.1 cluster was started on client ports 23871–23873 and shut down after these
commands passed against its three endpoints:

```bash
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871,http://127.0.0.1:23872,http://127.0.0.1:23873 \
  PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' allocation_authority_process_death_before_commit_leaves_no_receipt -- --exact
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871,http://127.0.0.1:23872,http://127.0.0.1:23873 \
  PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' allocation_authority_process_death_after_commit_preserves_receipt -- --exact
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871,http://127.0.0.1:23872,http://127.0.0.1:23873 \
  PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' allocation_authority_resolves_ambiguous_commit_once -- --exact
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871,http://127.0.0.1:23872,http://127.0.0.1:23873 \
  PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' allocation_exclusion_and_promotion_race_on_one_expected_revision -- --exact
```

Each command passed one test. These targeted schedules validate retained
receipt behavior around commit and one concurrent expected-revision race; they
do not cover the complete upstream fault matrix.

## Fixture contract

- Schema: `coordination-v1`
- Cases: 10 accepted and stale/rejected cases for registration, claim, assignment, exclusion and readmission.
- SHA-256 of `tests/fixtures/coordination-v1/manifest.json`: `cb80a7ab2dcabe01cd06448ed574521357e004b1f64bf5a42dfafb576a6eb252`.
- The manifest/checksum test passes. This does not qualify state-machine execution.

## Historical backend evidence

These results were recorded before this final branch head and are not counted as
current-head qualification:

- ZooKeeper 3.9.3, three disposable members: ordinary two-partition registration, election, claim, readiness, withdrawal and reconnect tests passed. Ambiguous reply, deletion/recreation and expiry schedules were not included.
- etcd 3.7.5, three members: earlier C05 assignment/evidence, ambiguity and exclusion/promotion tests passed.

## Remaining acceptance blockers

- Run every current C04/C06 fault schedule against disposable multi-member ZooKeeper and etcd ensembles, including live ZooKeeper ambiguity/watch/session schedules and controller death immediately before and after commit.
- Execute coordination-v1 fixtures against deterministic and real provider state machines, asserting typed outcomes and final states with negative controls.
- Add intact-store session rebind, authoritative non-reused allocation serials, bounded outcome/evidence retirement, and complete controller-owned reconciliation with planner mode exclusion.
- Bound ZooKeeper obsolete metadata without blocking legitimate withdrawal; finish atomic replacement cleanup and predecessor-specific watches.
- Run final-head feature-isolation, workspace, Helix and independent adversarial qualification. SearchKernel integration remains a separate downstream verdict.

C01–C06 and PR #1 remain **incomplete**. No backend schedule, application
integration, or fixture execution is inferred from an ignored or simulated run.
