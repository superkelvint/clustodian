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
| C04 etcd, model, Helix and randomized regressions | Existing etcd/runtime tests, allocation state machine tests and randomized regression. Workspace suites and intact-storage reopen checks are recorded below. | Three-member etcd 3.7.1 runtime and 11 authority cases passed; expanded 12-case × 40-step randomized test passed. M10 passed 10 controller scenarios, M11 passed 12 participant scenarios against clean Apache Helix 2.0.1 + ZooKeeper, and M12 passed 8 election/fencing plus 3 end-to-end scenarios. | Partial: the M13 local crash profile exposes callback-panic recovery that does not converge; the full fault matrix remains unqualified |
| C04 ZooKeeper fault schedules | Live provider tests in `tests/zookeeper_coordination_live.rs`, `tests/zookeeper_client_contract.rs`, and the ignored reconnect regression in `src/coordination/zookeeper/mod.rs` | Three ZooKeeper 3.9.3 members on ports 21881–21883; fixture execution, replacement fencing, two-shard election, readiness, withdrawal, response-loss recovery, 50-round witness cleanup, member restart/reconnect, whole-ensemble expiry, no-quorum write rejection, candidate-event recovery, and client-process death before/after multi commit passed | Partial: stale-callback and storage-replacement schedules remain incomplete on ZooKeeper |
| C05 exact protected-set evidence, replay and exclusion authority | Evidence binds previous/resulting protected sets, one-use evidence revision, approver identity/session, and controller-authorized operations in allocation authority. | Pure transition negative controls and etcd evidence/retry regression passed. Controller-assigned APIs expose no caller exclusion identity. | Partial: framework-specific authenticated evidence is an integration port, not SearchKernel qualification |
| C05 replica admission, incarnation and identity lifecycle | Admission checks active primary approval and both sessions in the etcd transaction. Persistent genesis guard blocks accidental bootstrap after metadata loss. Bootstrap can consume only the exact registered recovering store with fresh-empty evidence; all other recovering copies remain unprotected. Authoritative allocation serial, retire/reuse rejection, unique physical-store binding, and intact-store `Rebind` are implemented. | etcd evidence and rebind regressions passed; provider-backed genesis recovery and state-machine fixture cases execute real transitions | Partial: multi-member replacement and interrupted activation schedules remain |
| C05 bounded outcomes and retirement | Per-issuer monotone counters, bounded outcome window, persistent retirement watermark, expired replay errors, and evidence cleanup are implemented in `src/coordination/etcd/allocation.rs`. | Local and three-member etcd outcome-window, replay, evidence and retry checks passed in targeted runs | Partial: exhaustive controller-process death and storage replacement timelines are not covered |
| C05 controller reconciliation and exclusive resource modes | `ClusterAdmin::assign_resource_to_controller` stores an immutable one-way authority mode. Planner config writes compare both the authority record and the standalone reservation. The controller allocation worker checks session liveness, fences a lost owner to `Unavailable`, selects the first live protected allocation in configured rank order, requires fresh assignment evidence, and retries activation of a live `Preparing` owner with fresh evidence. `BeginRecovery` explicitly moves a live excluded copy into recovery. | `allocation_worker_recovers_owner_loss_without_routing_preparing` passed on three-member etcd. M11 passed the interrupted-handler session-loss fixture after the runtime was changed to reconnect before draining old callbacks. | Deterministic reconciliation and the Helix interrupted-handler differential are covered; exhaustive controller crash and interrupted-evidence schedules remain partial. |
| C06 fixture semantics | The pure validator, live ZooKeeper adapter, and etcd allocation authority run their corresponding coordination-v1 fixture cases. The etcd fixture executor seeds each allocation fixture's declared state and sends accepted and rejected operations through `EtcdAllocationAuthority`. | All four registration/claim cases passed against live ZooKeeper. All six assignment/exclusion/readmission cases passed against three-member etcd with exact protected sets, owner, term, generation, phase, recovering set, physical bindings, receipt revision, and unchanged rejected state. | Provider-backed semantics are asserted for all ten fixture cases. |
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

The latest branch passed the complete etcd/runtime target with 84 tests on a
three-member etcd 3.7.1 cluster. The test process used member 1 as its endpoint;
the cluster quorum remained three members throughout the run:

```bash
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23971 \
PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian --test etcd_runtime \
  --features 'controller-assigned m13-failpoints' -- --test-threads=1
```

Result: 84 passed. The separate authority filter used all three endpoints and
passed all 11 selected cases, including process death before and after commit,
ambiguous completion, allocation fixtures, and exclusion/promotion concurrency.
Storage replacement and intact-storage reopen use `EtcdFixture` process control,
so they were run separately against disposable local etcd processes and each
passed.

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

Multi-member qualification also exposed two fixture/integration test defects.
The etcd fixture assertion initially assumed a verified operation advanced the
MVCC revision by exactly one. It failed against three-member etcd because the
durable evidence record and allocation receipt are separate writes. The test
now checks the fixture's logical one-step revision and that the provider
revision advanced, while still checking every resulting semantic field. The
corrected fixture test passed live.

The observer integration test used a fixed processed revision of `999`, below
the live cluster revision, and compared the entire etcd cluster's global
revision during a namespace idle test. The former timed out and the latter
reported unrelated namespace writes. The test now uses a high explicit
processed revision and watches only its own namespace for semantic events. Both
observer tests passed individually and the full 84-test etcd runtime target
passed after these corrections.

The M11 differential exposed a participant recovery deadlock before the fix:
when a handler was blocked, the runtime drained that handler before registering
its replacement session, while the fixture waited for replacement registration
before releasing the handler. M11 scenario
`08-session-loss-fences-inflight-completion` timed out at 120 seconds before
the change. The runtime now reconnects while retaining the old worker in its
JoinSet; the worker's completion remains fenced by its original session ID.
The same scenario and the complete 12-scenario M11 suite then passed.

M12 exposed a scenario-driver defect before the fix: its failover step waited
for any active controller, so it could checkpoint the old active controller
before lease expiry and falsely report that the restarted process preempted a
successor. The scenario now requires a different active controller after the
kill, and startup waits for every configured controller to become visible
before fault injection. The isolated scenario passed, followed by the full
M12 suite (8 election/fencing scenarios and 3 end-to-end scenarios).

The M13 verifier has a supported local three-member etcd runtime. Its first
run exposed a nondeterministic M12 harness boundary: after restarting the old
leader, the driver checkpointed before confirming that it had rejoined. The
driver now waits for that controller's visibility. Before the fix, the M12
repeatability check observed standby counts 2 and 1 at the same checkpoint;
after the fix, the complete M12 verifier passed all 8 election/fencing and 3
end-to-end scenarios.

The first local M13 PR seed found that callback faults could be superseded by
back-to-back preference-list actions before the targeted participant entered a
transition. The chaos driver now waits for quiescence and convergence before
activating a callback fault. A later seed run exposed a false observer safety
failure: lease-backed deletes advanced the etcd revision without a surviving
key revision, while the M13 observer failed to advance its authoritative
watermark. The observer now carries the watch delete revision into its exact
snapshot. Seed 187231 then completed its callback-panic/restart schedule on a
three-member local etcd cluster. The independent raw etcd oracle initially
failed to parse the numeric CurrentState session path component as hex; it now
parses that component as a decimal session id. The oracle then passed with 68
records, 5 live participants, 0 pending transitions, and matching derived
ExternalView. The first four-seed PR run found another harness boundary in
seed 9001: participant failpoints could be armed before earlier preference-list
work settled, and the boundary was never hit. Failpoint activation now uses
the same quiescence and convergence gate as callback fault activation. Before
the fix, seed 9001 timed out with the failpoint unreachable; after the fix, it
passed with 64 raw records, 4 live participants, 0 pending transitions, and
matching ExternalView.

The first seed 12003 run spent its five-minute bound reproducing a transient
failure. Two subsequent focused reruns passed, and the final four-seed PR run
passed for seeds 187231, 4117, 9001, and 12003. Each seed's independent raw
etcd oracle passed with no pending transitions and matching ExternalView. A
crash-matrix attempt also observed `node-3` pending messages while the
authoritative watermark was ahead of the controller watermark; safety checking
deferred that state. A fresh-stack rerun passed all 16 controller and
participant crash windows, including the callback/current-state boundary.
Local quorum-loss and recovery passed as well. Docker network faults and
independent adversarial qualification remain open.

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
invalidation and reconnect. It also reads back a persistent multi-write and
the same session-owned ephemeral node after reconnect. A second ignored client
contract stops all three members beyond the session timeout, restarts them with
their existing data, and verifies the old session expires and its ephemeral
node is removed; both client contract tests passed together (2 passed).

The ignored ZooKeeper reconnect regression injects a lost reply after real
registration, join, claim, ready, and withdrawal transactions. It also runs 50
claim/readiness rounds to check obsolete witness cleanup, stale grant fencing,
and bounded retained nodes:

```bash
CLUSTODIAN_ZK_ENDPOINTS=127.0.0.1:21881,127.0.0.1:21882,127.0.0.1:21883 \
PROTOC=/tmp/protoc/bin/protoc cargo test -p clustodian --lib \
  --no-default-features --features zookeeper \
  coordination::zookeeper::reconnect_tests::surviving_session_retires_old_generation_without_reusing_its_grant \
  -- --ignored --exact --nocapture
```

Result: 1 passed against the three-member ensemble. The 50-round schedule took
225.39 seconds.

The final ZooKeeper additions passed against the restored three-member
ensemble: `changed` recovered a candidate event before waiting began, and the
expiry schedule attempted a write while all members were stopped, verified it
could not report success, then verified the marker was absent after quorum
restoration. The client contract target passed 2 tests in 18.10 seconds; the
lost-watch target passed in 8.51 seconds.

The expanded client contract target passed all 4 ignored tests in 15.82
seconds. Its process-death test kills a child client while a multi is staged
but not committed, then kills another child immediately after its multi commit
returns. The first marker is absent and the second marker is durable in the
parent session.

An etcd 3.7.1 three-member ensemble was available on client ports 23971–23973.
The full target above used port 23971; this targeted run passed all three
client endpoints to the authority tests:

```bash
CLUSTODIAN_ETCD_TEST_ENDPOINT=http://127.0.0.1:23971,http://127.0.0.1:23972,http://127.0.0.1:23973 \
PROTOC=/tmp/protoc/bin/protoc \
  cargo test --test etcd_runtime --features 'controller-assigned m13-failpoints' \
  allocation_authority_ -- --test-threads=1 --nocapture
```

Result: 11 passed. The storage reopen/replacement tests return early for an
externally managed endpoint; the two storage process-control cases were run
separately as noted above. The fixture executor asserts exact resulting fields
and exact unchanged initial state on rejected requests. The supervised
owner-loss test additionally reaches `Unavailable` after every protected copy
session expires.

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

- Re-run the required gates after recording the final evidence commit. Formatting,
  Clippy, no-default workspace tests, all-features workspace tests, the full
  three-member etcd runtime target, and recorded live ZooKeeper schedules
  passed on this worktree.
- Complete the remaining M13 provider fault schedules. The four-seed local PR
  set, deterministic crash windows, and quorum-loss recovery passed. Docker
  network faults remain unavailable because the Docker daemon/socket is absent.
  M10, M11, M12, and the three-member etcd runtime/authority schedules passed.
- Obtain an independent adversarial review against the full specification and
  record fail-before/fix-after evidence for every defect in the complete fault
  matrix. This run records observed pre-fix failures for the randomized
  invariant, etcd/observer harness, M11 participant recovery, and M12 scenario
  driver; passing schedules without an observed pre-fix failure are not
  represented as product defects.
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
