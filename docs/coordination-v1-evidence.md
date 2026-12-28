# Coordination v1 qualification evidence

Status: **incomplete**. This file records the current implementation and
qualification evidence without treating simulated or unrun schedules as passes.
The upstream specification remains the acceptance authority:
`searchkernel3@codex/solrcloud-framework/docs/architecture/distributed-search/clustodian-coordination-design.md`.

Fixture manifest SHA-256: `2deba6b85fd11ab1988f5514dd02059fa7ba08eed876b333a37bb11d02b3af9f`.
The fixtures are versioned under `tests/fixtures/coordination-v1/`.

## C01–C06 compliance matrix

| Requirement | Implementation and test evidence | Backend or fault events reached | Status |
|---|---|---|---|
| C01 shared session validation, authority separation, feature isolation | The etcd participant adapter and ZooKeeper registration validation both call the shared `session_is_current` predicate; compile-fail authority tests and workspace builds | Default, no-default, all-feature suites and isolated ZooKeeper/controller-assigned checks passed; live ZooKeeper stale-registration fixture passed after this shared-check change | Partial: complete C04/C06 schedules remain |
| C02 descriptor and persistent resource incarnation guard | ZooKeeper descriptor, persistent guard, registration witness and guarded records in `src/coordination/zookeeper/mod.rs`; live registration fixture test | Three-member ZooKeeper 3.9.3: accepted/stale registration fixture cases executed against provider | Partial: deletion/recreation and all descriptor lifecycle schedules remain unqualified |
| C02 registration replacement and ownership chain | Replacement invalidates old slot/witness/candidacy/claim/readiness. Observation and acquisition validate candidate, registration witness, slot and session chain. | Live replacement, claim, readiness, withdrawal and readmission test passed on three-member ZooKeeper 3.9.3 | Partial: every ambiguous completion and expiration race is not covered |
| C02 participant election, predecessor watches and uncertainty | `changed` watches candidate children, local-session predecessor nodes, epoch, guard and readiness, polls at one second, rebuilds watches and re-observes | Live two-partition election and predecessor invalidation passed on three-member ZooKeeper 3.9.3 | Partial: watch loss, stale callbacks and reconnect schedules are not all driven by tests |
| C02 exact withdrawal and bounded obsolete witnesses | `withdraw` enumerates exact owned witness/candidate/claim/ready chain and propagates read failures. One join marker per registration and acquisition removes obsolete prior claim/readiness. | Normal withdrawal followed by readmission passed live; client session disconnect/reconnect test passed against a restarted member | Partial: transaction-limit and ambiguous withdrawal schedules remain unqualified |
| C03 downstream SearchKernel boundary | No SearchKernel dependency or source change. Application evidence remains supplied through the trusted verifier port; data-plane correctness remains downstream. | No SearchKernel process or application integration was run | Separate downstream integration; incomplete |
| C04 etcd, model, Helix and randomized regressions | Existing etcd/runtime tests, allocation state machine tests and randomized regression. Workspace suites and intact-storage reopen checks are recorded below. | Full 84-test etcd runtime suite passed on `fa931ca`; expanded 12-case × 40-step randomized test passed after the harness fix below. M10 frozen Apache Helix 2.0.1 differential passed all 10 controller scenarios against etcd 3.7.1. M11 stopped because Maven is unavailable. | Partial: full multi-member fault matrix and M11–M13 differential evidence remain |
| C04 ZooKeeper fault schedules | Live provider tests in `tests/zookeeper_coordination_live.rs` and restart contract in `tests/zookeeper_client_contract.rs` | Three ZooKeeper 3.9.3 members on ports 21881–21883; fixture execution, replacement fencing, two-shard election, readiness, withdrawal, and one member restart/reconnect passed | Partial: lost replies, expiry, watch loss, stale callback and interrupted activation schedules remain |
| C05 exact protected-set evidence, replay and exclusion authority | Evidence binds previous/resulting protected sets, one-use evidence revision, approver identity/session, and controller-authorized operations in allocation authority. | Pure transition negative controls and etcd evidence/retry regression passed. Controller-assigned APIs expose no caller exclusion identity. | Partial: framework-specific authenticated evidence is an integration port, not SearchKernel qualification |
| C05 replica admission, incarnation and identity lifecycle | Admission checks active primary approval and both sessions in the etcd transaction. Persistent genesis guard blocks accidental bootstrap after metadata loss. Bootstrap can consume only the exact registered recovering store with fresh-empty evidence; all other recovering copies remain unprotected. Authoritative allocation serial, retire/reuse rejection, unique physical-store binding, and intact-store `Rebind` are implemented. | etcd evidence and rebind regressions passed; provider-backed genesis recovery and state-machine fixture cases execute real transitions | Partial: multi-member replacement and interrupted activation schedules remain |
| C05 bounded outcomes and retirement | Per-issuer monotone counters, bounded outcome window, persistent retirement watermark, expired replay errors, and evidence cleanup are implemented in `src/coordination/etcd/allocation.rs`. | Local and three-member etcd outcome-window, replay, evidence and retry checks passed in targeted runs | Partial: exhaustive controller-process death and storage replacement timelines are not covered |
| C05 controller reconciliation and exclusive resource modes | `ClusterAdmin::assign_resource_to_controller` stores an immutable one-way authority mode. Planner config writes compare both the authority record and the standalone reservation. The controller allocation worker supervises configured fixed placements: it checks session liveness, fences a lost owner to `Unavailable`, selects the first live protected allocation in configured rank order, requires fresh assignment evidence, and retries activation of a live `Preparing` owner with fresh evidence. `BeginRecovery` explicitly moves a live excluded copy into recovery. | `allocation_worker_recovers_owner_loss_without_routing_preparing` passed on the branch inherited by `fa931ca`, exercising deterministic promotion, exclusion of a dead owner, `Preparing` across worker restart, and activation after fresh evidence became available. | Full controller process-death and all-candidate-unavailable schedules remain unqualified. |
| C06 fixture semantics | `coordination_v1_allocation_fixtures_execute_real_transition_validation` applies allocation fixture cases to the pure validator. ZooKeeper registration/claim fixtures execute against the real provider. `allocation_authority_executes_coordination_fixtures` seeds each allocation fixture's declared state and sends accepted and rejected operations through `EtcdAllocationAuthority`. | The unified etcd fixture test passed on the branch inherited by `fa931ca`; it executes all six allocation cases and checks exact committed fields or unchanged initial state on rejection. Existing live ZooKeeper registration/claim evidence remains recorded below. | Other provider and fault schedules remain partial. |
| C06 adversarial acceptance and immutable handoff | Negative controls include stale generation, rejected protected-set change, self-approval, duplicate store binding, replay, stale registration and stale candidate. | Named tests listed below; this report records actual commands and backend versions | Incomplete: independent adversarial review and complete schedule matrix remain |

## Executed commands and results

The following commands completed successfully on this worktree:

```bash
cargo fmt --all --check
PROTOC=/tmp/protoc/bin/protoc cargo clippy --workspace --all-targets --all-features -- -D warnings
PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --no-default-features
PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets
PROTOC=/tmp/protoc/bin/protoc cargo test --workspace --all-targets --all-features
cargo check -p clustodian --no-default-features --features zookeeper
cargo check -p clustodian --no-default-features --features controller-assigned
```

The default and all-feature workspace suites also passed, including the
allocation state-machine fixture executor, compile-fail authority checks, and
workspace integration regressions. The no-default workspace suite passed,
including the default randomized smoke test. The targeted malformed change-ID
test passed:

```bash
cargo test --lib --features controller-assigned sequenced_change_id_rejects_ambiguous_wire_forms
```

The rebased branch's complete etcd/runtime target passed all 82 tests:

```bash
PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime \
  --features 'controller-assigned m13-failpoints' -- --test-threads=1
```

The updated branch `fa931ca` passed the same etcd/runtime target with 84
tests, including the unified fixture executor and supervised owner-loss test.

The randomized smoke test exposed a harness defect under the expanded workload:
seed 1 failed at step 15 because the generated SEMI_AUTO preference list kept
the configured replication factor while the invariant builder reduced the
expected factor to the current live-member count. The fix now preserves the
configured factor for SEMI_AUTO and retains live-member clamping for CRUSH.
The exact failing seed passed after the fix, followed by the expanded run:

```bash
CLUSTODIAN_RS_RANDOM_SEED=1 CLUSTODIAN_RS_RANDOM_STEPS=40 \
PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian \
  --test randomized_cluster_state_machine randomized_cluster_state_machine_smoke -- --exact
CLUSTODIAN_RS_RANDOM_CASES=12 CLUSTODIAN_RS_RANDOM_STEPS=40 \
PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian \
  --test randomized_cluster_state_machine randomized_cluster_state_machine_smoke -- --exact
```

Both passed after the change. This records fail-before/fix-after evidence for
the randomized invariant harness defect; it does not establish that every
coordination defect has an equivalent regression history.

One default workspace attempt hit a transient object-store recovery convergence
timeout under workspace parallelism. The object-store test passed alone, and a
subsequent full default workspace run passed. This transient is retained here
because it is relevant to repeatability evidence.

Live ZooKeeper evidence was collected with Apache ZooKeeper 3.9.3, Java 11, and
three quorum members (client endpoints `127.0.0.1:21881` through `:21883`):

```bash
CLUSTODIAN_ZK_ENDPOINTS=127.0.0.1:21881,127.0.0.1:21882,127.0.0.1:21883 \
  cargo test --no-default-features --features zookeeper --test zookeeper_coordination_live \
  -- --ignored --test-threads=1 --nocapture
```

Result: 2 passed. The run executed coordination-v1 registration and claim
fixtures against the real provider and exercised replacement fencing,
readiness, withdrawal, readmission, predecessor invalidation and independent
shard epochs. Its stale-registration case exercises the shared session
incarnation predicate in the ZooKeeper runtime.

The live ZooKeeper client contract test restarted member 1 and observed a
session disconnect and reconnect:

```bash
CLUSTODIAN_ZK_ENDPOINTS=127.0.0.1:21881,127.0.0.1:21882,127.0.0.1:21883 \
CLUSTODIAN_ZK_FAULT_ENDPOINT=127.0.0.1:21881 \
CLUSTODIAN_ZK_SERVER_SCRIPT=/tmp/clustodian-zk/apache-zookeeper-3.9.3-bin/bin/zkServer.sh \
CLUSTODIAN_ZK_FAULT_CONFIG=/tmp/clustodian-zk/member-1/zoo.cfg \
CLUSTODIAN_ZK_JAVA_HOME=/home/yolo/.cache/bazel/_bazel_yolo/c9660c1fca29e0aae4a51d4be207168a/external/remotejdk11_linux \
CLUSTODIAN_ZK_FAULT_PID_FILE=/tmp/clustodian-zk/member-1/pid \
  cargo test --no-default-features --features zookeeper --test zookeeper_client_contract \
  -- --ignored --exact zookeeper_client_supports_multi_session_owner_and_oneshot_watch_reregistration \
  --nocapture
```

Result: 1 passed. This schedule covers one member restart, client session
invalidation and reconnect. It does not stand in for the remaining C04/C06
fault schedules.

An etcd 3.7.1 three-member ensemble was available on client ports 23871–23873.
The following run used port 23871 as the client endpoint while the server still
had all three members:

```bash
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871 \
PROTOC=/tmp/protoc/bin/protoc \
  cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' \
  allocation_authority_ -- --test-threads=1 --nocapture
```

Result: 6 passed. This filtered run skipped the process-death child cases and
the storage reopen/replacement cases, which were exercised by the local etcd
runtime suite. It reached exact retry/fencing, ambiguous commit resolution,
bounded outcomes, and evidence persistence/retry on the three-member ensemble.
The separate exclusion/promotion race passed separately on the same ensemble:

```bash
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23871 \
PROTOC=/tmp/protoc/bin/protoc \
  cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' \
  allocation_exclusion_and_promotion_race_on_one_expected_revision -- --exact --nocapture
```

Result: 1 passed. Exhaustive external-ensemble race and fault schedules remain
open.

The accepted allocation fixture executor and supervised owner-loss test also
passed against this three-member ensemble. The complete runtime target was run
locally with its disposable etcd process and passed all 84 tests, including
process-death and storage replacement cases.

Additional local etcd 3.7.1 process tests passed after the remote branch
advanced:

```bash
PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime \
  --features 'controller-assigned m13-failpoints' \
  allocation_authority_reopens_intact_storage_with_receipt -- --exact --nocapture
PROTOC=/tmp/protoc/bin/protoc cargo test --test etcd_runtime \
  --features 'controller-assigned m13-failpoints' \
  allocation_authority_fences_empty_storage_replacement -- --exact --nocapture
```

Both passed. The first reopened the same data directory and resolved the same
receipt; the second replaced storage and proved the old authority could not
replay its acknowledged write. The post-compaction watch regression now
publishes participant CurrentState and asserts the controller ExternalView
reaches the resulting `STANDBY` value; it passed in the 82-test runtime suite
and no-default workspace suite on the rebased branch.

## Remaining acceptance blockers

- Re-run formatting, isolated feature checks, workspace tests, the complete etcd runtime suite, and live ZooKeeper schedules on the final qualified commit. These gates passed on `fa931ca`; remaining live multi-member schedules are listed below.
- Execute every upstream C04/C06 fault schedule against disposable multi-member
  ZooKeeper and etcd, including ambiguous replies, process death around commit,
  expiry, watch loss, stale callbacks, storage replacement, concurrency and
  interrupted activation.
- Complete deterministic/provider semantic assertions for all remaining fixture
  cases and backend-specific schedules.
- Preserve explicit fail-before/fix-after regression evidence for every listed
  defect; this worktree has added negative controls, but it does not establish
  that every regression was first observed failing before its corresponding fix.
- Finish the remaining live etcd matrix, Helix differential evidence and an
  independent adversarial review against the full specification.
- Record the final immutable revision and fixture digest after qualification.

The implementation and PR remain **incomplete** until these items pass. No
SearchKernel integration verdict is implied by upstream Clustodian evidence.

## Current remediation review

This worktree adds owner-loss supervision, candidate ordering and evidence-gated
activation, explicit recovery admission, accepted etcd fixture execution, and
standalone-mode reservation fencing. These changes close the previously listed
implementation gaps, but code presence is not qualification. The runtime
callback now receives only the restricted `PrimaryRequests` capability. Its
supported calls are store registration, exclusion and readmission;
administrative state mutation stays on the worker/controller side. Direct
controller authority and worker construction remain public for controller
integrations and qualification, so callers must treat those as controller-only
capabilities rather than pass them to data-plane code.
