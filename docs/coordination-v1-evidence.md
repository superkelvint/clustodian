# Coordination v1 implementation evidence

Status: **incomplete qualification report**. This file records the current
branch audit and distinguishes implementation evidence from unmet upstream
acceptance. It is not a completion report.

Audited base revision: `3caf126667734156eb78f242dfafa1756729479c`
(branch `codex/partition-coordination-contracts`). The source changes in this
working tree are not yet represented by an immutable revision. The fixture
manifest digest remains `cb80a7ab2dcabe01cd06448ed574521357e004b1f64bf5a42dfafb576a6eb252`.

## C01–C06 compliance matrix

| Requirement | Implementation and tests | Evidence and result | Status |
|---|---|---|---|
| C01 shared core and feature boundary | `Cargo.toml`, `src/coordination/session.rs`, etcd adapter, `src/coordination/partition.rs`, `src/coordination/zookeeper/mod.rs` | `cargo check --no-default-features --features zookeeper` passed; `cargo check --features controller-assigned` passed; the no-default ZooKeeper build excludes etcd-client. Shared session validity is used by the etcd participant path. | Partial: full feature matrix and exact legacy behavior checks still required. |
| C02 descriptor, incarnation guard, registration and session witness | ZooKeeper scope descriptor and persistent external guard; registration witness and guarded multis in `zookeeper/mod.rs`; observation now rejects a candidate whose slot points at a replacement witness | Prior checkpoint records ZooKeeper 3.9.3 live client and election tests, but those commands were not rerun against this working tree. Docker daemon is unavailable in this environment. Atomic replacement cleanup of old candidacy, claims and readiness is not complete. | Incomplete. |
| C02 join ambiguity and unique candidate ownership | Stable JoinId marker plus sequential candidate, ownership metadata, exact resolve checks | Historical live ZooKeeper happy-path run is recorded above. Lost-reply injection, cross-session adoption, and delete/recreate schedules were not run here. | Incomplete. |
| C02 predecessor watch, reconnect and uncertainty | One-shot watches, local invalidation counter, candidate watches, and one-second bounded resnapshot loop in `zookeeper/mod.rs` | ZooKeeper-only compile passed. Current polling and watch behavior has not been qualified against a live ensemble on this revision; predecessor-specific watch selection and stale-callback schedules remain open. | Incomplete. |
| C02 claim, readiness, and exact withdrawal | Guarded epoch/readiness multis and typed claim; withdrawal attempts one atomic conditional delete | Existing historical live test covers ordinary claim, readiness and withdrawal. Failed reads in observation and withdrawal now propagate except expected `NoNode`. Lost replies, bounded obsolete witness accumulation, session expiry, and exact retry schedules remain unverified. | Incomplete. |
| C03 SearchKernel binding and release order | No SearchKernel files or dependency pins changed. | Downstream integration is intentionally separate and was not exercised. No application evidence verifier or live SearchKernel process was used. | Not an upstream completion criterion; downstream incomplete. |
| C04 default etcd and Helix regressions | Existing `tests/etcd_runtime.rs`, conformance tool and randomized tests | Sequential etcd runtime suite on this tree reported 73 passed and 2 failed. The evidence retry failure was fixed and its named test passed after the fix. `async_facade_harness_runs_typed_concurrent_and_failed_transitions` failed its concurrency assertion in that suite and has not yet been independently rerun. No current Helix differential run. | Incomplete. |
| C04 live ZooKeeper and two-shard election | `tests/zookeeper_client_contract.rs`, `tests/zookeeper_coordination_live.rs` | Historical evidence says ZooKeeper 3.9.3, three members, two independent partitions. Not rerun against this tree. Docker socket is absent, so live suite cannot start through its documented container setup. | Incomplete. |
| C04 ambiguous operations, watch loss, recreation, process reuse, storage replacement | Failpoint hooks and named etcd tests cover transaction-before/after return; ZooKeeper provider has reconcile paths | No complete live fault schedule was run for registration/join/claim/ready lost replies, session expiration, slot recreation, storage replacement, watch loss, or real controller process death before/after commit. | Incomplete. |
| C05 scope, allocation identity, evidence and protected membership | `src/coordination/allocation.rs`; `src/coordination/etcd/allocation.rs`; `src/controller/allocation.rs` | Added exact previous/result protected-set binding for assignment, primary-approved admission binding, atomic checks of both primary and recovering sessions, persistent genesis guard, and duplicate store UUID rejection. `cargo test --lib --features controller-assigned` passed 155 tests. New genesis-loss live regression passed. | Partial: active primary approval comes from the configured verifier; no SearchKernel verifier binding exists upstream. |
| C05 intact-store rebind and retired identity lifecycle | Store UUID and retired allocation checks exist; there is no explicit session-rebind transition or authoritative allocation serial allocator. | Duplicate physical store identity is rejected. Intact restart preservation, fresh identity allocation for replacement media, monotone serial overflow, and retired-ID rejection across persistent reopen are not all implemented or qualified. | Incomplete. |
| C05 exclusion authority and evidence replay | Exclusion now arrives as a verified envelope; owner/session come from verifier claims, with exact protected-set and current-session checks | `allocation_exclusion_and_promotion_race_on_one_expected_revision` passed on local live etcd before the final evidence retry change. It must be rerun against the final tree. | Partial. |
| C05 ambiguous completion and retry | Durable outcome receipt, evidence revision compare, one-time consumed marker, `resolve` path | `allocation_authority_resolves_ambiguous_commit_once` passed on the earlier branch state. The retry regression initially failed after admission checks were added; reordering to resolve the durable receipt first restored idempotent replay and the evidence test passed. | Partial: persistent outcome/evidence metadata is unbounded; monotone issuer counters, retirement watermark, and expired replay rejection are missing. |
| C05 owner loss and reconciliation | Explicit MarkUnavailable and evidence-gated Assign/Activate worker operations | Unit and local etcd paths exist. The controller does not yet implement the required deterministic eligible-candidate reconciliation, interrupted-preparation recovery, unavailable-state convergence, or exclusive mode enforcement against the existing planner. | Incomplete. |
| C05 outcome retention and bounded retries | Immutable per-change receipts and evidence-consumption records | Exact retry is covered, but per-issuer monotone counters, bounded outstanding windows, persistent retirement watermarks, and expiry behavior are absent; the current records can grow without bound. | Incomplete. |
| C06 executable fixture state machines | `tests/fixtures/coordination-v1`, `tests/coordination_fixtures.rs` | 10 JSON files and checksums are verified, but the test does not execute their transitions against deterministic or backend state machines. Fixture execution and typed outcome/final-state comparison are missing. | Incomplete. |
| C06 negative controls and named fault schedules | Unit and etcd tests cover several CAS, replay, evidence, and owner-loss cases | Missing named negative controls for many fixture cases and all required process-death, live ZooKeeper ambiguity, watch loss, storage replacement, and interrupted-activation schedules. | Incomplete. |
| C06 immutable handoff and SearchKernel boundary | No SearchKernel dependency or application changes | No final immutable source revision can be published until the missing acceptance criteria pass. | Incomplete. |

## Qualification run from this working tree

The host lacked `protoc`; protobuf compiler 29.3 was downloaded to `/tmp` and
used only for local builds via `PROTOC=/tmp/protoc/bin/protoc`. No repository
toolchain files were changed. `etcd` is installed. `docker` is installed but
its daemon socket is unavailable. This prevents the documented disposable
ZooKeeper container suite and Docker-based multi-member setup.

- Passed: `cargo check --no-default-features --features zookeeper`.
- Passed: `cargo check --features controller-assigned`.
- Passed: `cargo test --lib --features controller-assigned` — 155 passed.
- Passed: focused assignment exact-resulting-set regression and duplicate-store-binding regression.
- Passed: `cargo test --test etcd_runtime --features controller-assigned allocation_authority_verifies_persists_and_retries_framework_evidence -- --nocapture`, including deletion of allocation metadata while retaining the genesis guard.
- Passed on this tree before the last admission/evidence replay edits: `allocation_exclusion_and_promotion_race_on_one_expected_revision`.
- Passed: final `PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' -- --test-threads=1` — 75 passed, 0 failed against the local live etcd fixture. This includes evidence replay, ambiguity resolution, exclusion/promotion race and owner fencing.
- Passed: `PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian --lib --no-default-features --features zookeeper` — 70 passed; the live ZooKeeper integration target compiles with `--no-run`.
- Passed: final `PROTOC=/tmp/protoc/bin/protoc cargo clippy --workspace --all-targets --all-features -- -D warnings` and `cargo fmt --all --check`.
- Passed: final `PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --all-features` — executed workspace tests passed; both live ZooKeeper tests were ignored because no ensemble was available.
- Not run: live ZooKeeper current-tree suite, multi-member etcd fault schedules, Helix differential lab, and complete fixture execution. These remain explicit acceptance blockers.
- Passed: `PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --no-default-features` — workspace tests passed; feature-enabled example dependencies still compile etcd-client, so the temporary `PROTOC` path was needed.
- Passed: `PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --all-features` — all executed workspace tests passed; the two live ZooKeeper tests remained ignored because they require a disposable ensemble.
- Passed: `PROTOC=/tmp/protoc/bin/protoc cargo clippy --workspace --all-targets --all-features -- -D warnings`.
- Passed: `cargo fmt --all --check`.
- Not run yet: final full etcd runtime rerun, live ZooKeeper current-tree suite, multi-member etcd fault schedules, Helix differential lab, and complete fixture execution.

No skipped schedule, simulated backend, or historical checkpoint is counted as
current acceptance evidence. C01–C06 and the PR remain **incomplete**.

## Contract fixtures

- Schema: `coordination-v1`
- Cases: 10 (accepted and stale/rejected cases for registration, claim, assignment, exclusion, and readmission)
- SHA-256 of `tests/fixtures/coordination-v1/manifest.json`: `cb80a7ab2dcabe01cd06448ed574521357e004b1f64bf5a42dfafb576a6eb252`
- Fixture verification: `cargo test --test coordination_fixtures --no-default-features --features partition-election` — 2 passed.

## Feature builds

Passed on this checkpoint:

- `cargo check --no-default-features --features partition-election`
- `cargo check --no-default-features --features zookeeper`
- `cargo check`
- `cargo check --features 'controller-assigned zookeeper'`
- `cargo test --lib --features controller-assigned` — 153 passed, including permanent allocation ID retirement.
- `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo test --test etcd_runtime --features controller-assigned -- --test-threads=1` — 69 passed against etcd 3.7.5 after adding the framework evidence and runtime worker conformance tests.
- `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo test --test etcd_runtime --features controller-assigned allocation_authority_commits_resolves_retry_and_fences_replaced_controller -- --nocapture` — named C05 live test passed against a disposable single-member etcd 3.7.5 process. It checks active process sessions, exact state revision, durable receipt resolution, changed-content conflict, and a replacement controller fencing the old authority.
- The same named C05 test passed against a disposable three-member etcd 3.7.5 cluster using `CLUSTODIAN_ETCD_TEST_ENDPOINT='http://127.0.0.1:23801,http://127.0.0.1:23802,http://127.0.0.1:23803'`. The integration fixture accepts an endpoint list and the test passed its full controller replacement and state assertions through that cluster.
- `allocation_authority_verifies_persists_and_retries_framework_evidence` passed against a live etcd 3.7.5 fixture. It exercises the configured verifier port, immutable evidence persistence, exact claim binding, expiry rejection, conflicting record replay rejection, same-change retry, a live-owner negative control, and a revoked owner lease entering Unavailable while retaining the protected set. Its verifier is a test implementation; this is not SearchKernel evidence validation.
- The same evidence and owner-loss test passed against the disposable three-member etcd cluster at endpoints 23801–23803.
- The evidence test now routes requests through `ControllerAllocationWorker`, which owns the lease-fenced authority and returns committed receipts over a bounded channel. The named live test passed again after this worker wiring.
- The current owner-loss implementation and worker path passed the full 69-test sequential etcd runtime suite; the model test also verifies that pre-loss assignment evidence cannot promote a returning copy.
- `controller_runtime_scopes_allocation_worker_to_leadership` passed against live etcd. It checks that the runtime delivers a worker handle after leadership, accepts a request under that lease, and closes the worker when leadership shuts down.
- `allocation_authority_resolves_ambiguous_commit_once` passed with `m13-failpoints` against both the local live etcd fixture and the disposable three-member cluster. A pre-transaction injected return leaves state unchanged; a post-transaction return reports `UnknownCompletion`, resolves to one durable receipt, returns that receipt on retry, and conflicts on changed content.
- `allocation_exclusion_and_promotion_race_on_one_expected_revision` passed against both a local live etcd fixture and a disposable three-member etcd cluster. Concurrent exclusion and promotion using the same expected revision produce exactly one committed transition; the loser receives typed `StaleExpected`, and the final state matches the winning operation. The race also exposed and fixed a stale-revision error mapping on the verified-promotion path.
- `allocation_authority_process_death_before_commit_leaves_no_receipt` and `allocation_authority_process_death_after_commit_preserves_receipt` passed against a local live etcd fixture. The after-commit case also passed against a disposable three-member cluster. The subprocess aborts at the transaction boundary. A replacement controller sees no receipt and empty state after a pre-commit crash, and resolves the durable receipt after a post-commit crash.
- `allocation_authority_fences_empty_storage_replacement` passed against a local etcd process restarted with a fresh data directory. The previous controller lease cannot commit into the replacement store.
- `controller_runtime_recovers_a_compacted_namespace_watch` passed with a post-compaction metadata write, and the controller remained live through watch recovery.
- `cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' -- --test-threads=1` — 79 passed, 0 failed with the pre-commit and post-commit process-death tests and storage replacement coverage.

The workspace ran out of disk during an earlier debug-symbol-heavy test build. After cleaning generated artifacts and using debug-disabled profiles, the live ZooKeeper tests below passed.

One unconstrained parallel run of the existing etcd suite had a timeout in `public_facade_participant_runs_resource_handler_lifecycle`; that test passed by itself and the complete sequential suite passed with one test thread.

## Live ZooKeeper evidence

Backend: Apache ZooKeeper 3.9.3, three disposable ensemble members on ports 22181, 22281, and 22381.

Passed commands:

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
CLUSTODIAN_ZK_ENDPOINTS='127.0.0.1:22181,127.0.0.1:22281,127.0.0.1:22381' \
CLUSTODIAN_ZK_FAULT_CONTAINER=clustodian-zk-contract-1 \
CLUSTODIAN_ZK_FAULT_ENDPOINT=127.0.0.1:22181 \
  cargo test --test zookeeper_client_contract --test zookeeper_coordination_live \
  --no-default-features --features zookeeper -- --ignored --nocapture

CLUSTODIAN_ZK_ENDPOINTS='127.0.0.1:22181,127.0.0.1:22281,127.0.0.1:22381' \
  cargo test --test zookeeper_coordination_live --no-default-features \
  --features zookeeper -- --ignored --nocapture
```

Both named live tests passed on ZooKeeper 3.9.3. Scope descriptor, epoch and guard are created atomically; concurrent first registrations by separate clients both resolve to the valid winning initialization. The guard uses an authenticated-creator ACL and is stored outside the election parent; explicit tombstoning is idempotent and rejects later observations without affecting another partition. Deleting a tombstoned scope's descriptor while retaining its external guard makes a new registration fail closed with `Conflict`. Each registration call creates a unique persistent witness, including repeated registration of the same process and slot. The client contract verifies multi, ephemeral owner, one-shot data watches and session disconnect/reconnect after stopping and restarting one ensemble member. The provider contract verifies two participant registrations, stable join IDs, election ordering, invalidation on a new candidate and on ready publication, first-candidate claim, rejection of a non-head claim, independent owners on two partitions, readiness observation, withdrawal, and next-epoch reassignment. `changed` also installs one-shot data watches on each observed candidate node and immediately invalidates if a node disappears before its watch is attached. Remaining gaps include injected lost replies, deletion/recreation races, and session expiry.

## Outstanding acceptance work

- Wire the trusted verifier to the SearchKernel framework binding. Clustodian now accepts immutable envelopes through a configured verifier, checks issuer/expiry and exact allocation claims, persists each envelope before transition, and atomically compares/consumes its exact backend revision. The live test above validates the port with test claims only; application evidence has not been exercised.
- Run the pre-commit process-death case against a disposable multi-member etcd ensemble and extend storage-replacement evidence beyond a local single-member backend. The post-commit crash case already passed on three-member etcd. The evidence test covers expiry, conflicting replay, and stale owner evidence in the current live suite.
- Close C02 gaps for cluster-wide non-reused guard/incarnation lifecycle and race/ambiguous-completion fault tests. Candidate-node watches are now in place. Current per-scope tombstones are persistent and external to the election parent, but deletion of the entire configured namespace is outside the provider's control.
- Complete the remaining named C04/C06 fault cases, including replacement of a multi-member storage cluster and stronger assertions that recovered watches apply the latest controller inputs. Before/after-commit controller process death, single-member storage replacement, compaction recovery, and concurrent exclusion/promotion now have live evidence.
- Record the final immutable source revision and fixture digest in the upstream handoff. No SearchKernel dependency or application was changed here.
