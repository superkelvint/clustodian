# Coordination v1 implementation evidence

Status: implementation checkpoint; not the C01/C02/C05/C06 completion report.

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
