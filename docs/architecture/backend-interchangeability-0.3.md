# Clustodian 0.3.0 — interchangeable coordination backends

Proposed release contract. Audit baseline [main dc956738](https://github.com/superkelvint/clustodian/tree/dc956738d0141689a48207fde99921677fc02c03), merged 0.2.0 release PR. The requirements below are unimplemented targets unless explicitly described as observed.

## Implementation checkpoint

The first code slices are on this branch. `allocation-core` exposes provider-neutral allocation contracts and validation without enabling etcd. The shared controller allocation worker consumes `AllocationRuntimeAuthority`; the existing etcd authority implements that port, and `controller-assigned` remains the compatibility feature bundle. A shared `DescriptorStore` port now has etcd and ZooKeeper adapters with version-checked writes and persistent tombstones.

`Cluster::descriptors()` and `Cluster::partition_coordination()` expose the provider-neutral ports on the existing facade. `PortableCluster::connect(PortableBackendConfig)` selects etcd or ZooKeeper and exposes those same descriptor and election ports through one application handle. The legacy `Cluster` still connects to etcd only and retains its existing controller, admin, observer and participant APIs.

`src/bin/portable-partition.rs` is the first application-shaped usage of that handle. Build it with `cargo run --bin portable-partition --no-default-features --features "etcd-runtime,zookeeper"`, then set `CLUSTODIAN_BACKEND=etcd` or `CLUSTODIAN_BACKEND=zookeeper` to run the same cluster configuration, instance/resource/throttle administration, register, elect, claim and readiness flow against either service. CI is configured to run this exact binary once against each service and to exercise participant session register/keepalive/close in shared conformance tests; it now supports manual dispatch. GitHub currently reports the workflow as `disabled_inactivity`, so checks will need the workflow re-enabled before they can be dispatched.

The shared `ParticipantSessionStore` covers registration, exact-session liveness checks, keepalive and close. The read-only `ParticipantObserver` lists live instances. etcd uses its lease-backed participant session; ZooKeeper uses an ephemeral instance record owned by the authenticated client session. The ZooKeeper adapter only accepts a requested participant TTL that matches the connection's configured session timeout. `live_instances` is a point-in-time listing and is not a coherent cluster snapshot or authority to commit multiple records.

Administrative specification types and the `AdminStore` port now live in shared coordination code. The existing etcd `ClusterAdmin` implements the port without changing its persisted keys or public compatibility API. ZooKeeper implements cluster identity, instance/resource configuration and throttle writes using versioned atomic updates. ZooKeeper instance removal remains unsupported until its provider has a cluster-wide participant liveness index; resource authority transfer and the provider-neutral authority fence are also outstanding.

A portable-feature CI matrix was added for `allocation-core`, ZooKeeper and their combination with default features disabled; it also checks that `etcd-client` is absent from those dependency trees. GitHub has not reported a run for this lane yet, and it does not establish cross-provider workflow parity.

Provider-neutral descriptor tests now cover payload/tombstone round trips, provider-tagged versions and request receipt binding. The combined-feature test also asserts both provider types implement `DescriptorStore`. These are codec and compile-time conformance checks only; they do not replace the live two-provider fault-conformance suite.

The etcd adapter now implements the same `PartitionCoordination` port as ZooKeeper with lease-backed registrations, ordered candidacy, fenced epoch claims, readiness publication, invalidation watches and withdrawal. One generic election conformance workflow runs against both adapters, alongside descriptor capacity and CAS coverage. GitHub has not reported a run for either live-provider job yet, so runtime parity remains unverified. Descriptor request IDs have atomic replay receipts on both providers, capped at 1,024 distinct receipts per resource incarnation; new mutations fail at capacity while exact retries remain resolvable.

The application `Cluster`, observer, participant and controller runtime still use etcd types directly. ZooKeeper has no general cluster runtime or allocation authority. No provider-neutral cluster snapshot/commit port or live backend-conformance evidence has been established yet.

## Release decision

An application selects a backend at startup. The same compiled application, resource specifications, transition handlers, observer predicates, authority verifier and recovery policy must run against either three-member ensemble. Switching an empty deployment changes only connection configuration and credentials. Existing etcd deployments retain their data and default configuration. Existing clients may continue using backend-specific extensions.

| Workload | etcd today | ZooKeeper today | Required in 0.3 on both |
|---|---|---|---|
| Cluster, admin, controller, participant and routing | Existing runtime | Missing | Same public workflow and Helix semantics |
| Participant-elected shard | Missing native port | Present | Registration, discovery, candidacy, claim, readiness, withdrawal and descriptors |
| Controller-assigned shard | Existing optional runtime | Missing | Same proof checks, membership transitions, receipts and recovery |
| Observation | MVCC snapshot and replay | Election observations and invalidation | Coherent current cluster snapshots, catch-up and bounded resnapshot |
| Native historical reads, raw keys, compaction, lease IDs, zxids | Provider-specific | Different primitives | Explicit extensions only |

This is application-level interchangeability. Arbitrary historical etcd reads cannot be promised by ZooKeeper without storing history. Keep exact historical reads on the etcd extension. A consumer requiring them must fail startup on ZooKeeper. Do not advertise raw API equivalence. No automatic failover between stores, dual writes, live migration or cross-store comparison of epochs. Existing durable application data must reject a changed backend namespace/incarnation unless restored by a separately qualified migration. Never automatically bootstrap from an empty replacement store.

## Audit and code ownership

Paths below refer to the baseline.

| Files | Observed coupling | Required edit |
|---|---|---|
| Cargo.toml, src/lib.rs, src/coordination/mod.rs | etcd-runtime gates whole public runtime modules. controller-assigned implies etcd. | Gate common logic independently. Make both transports optional. |
| src/cluster.rs, src/admin.rs | Cluster connects EtcdCoordination and carries etcd transport options. Admin mutates metadata and switches resource authority. | Select provider once. Normalize and validate commands before backend I/O. Fence all mutation paths including deletion. |
| src/election.rs, src/runtime.rs | Controller authority and publication depend on the active etcd lease. | Separate campaigning and proof of leadership from controller policy. Supervise workers for one leadership lifetime. |
| src/controller/runtime.rs, src/participant.rs | Planning reads pinned snapshots. Completion depends on live session, claimed queue and revision checks. | Retain one planner and one callback executor. Move atomic publication and transition completion behind domain operations. |
| src/observe.rs, src/coordination/etcd/{mod,watch,metadata,session}.rs | Revisioned snapshots, watch resume, delete watermarks and lease operations are interleaved with public observation. | Keep MVCC logic inside etcd. Move readiness and routing predicates above the provider. |
| src/coordination/partition.rs, src/coordination/zookeeper/mod.rs | Participant port already includes registered replicas and session identity. Provider has descriptor CRUD, tombstones and round history. | Preserve this protocol, extract descriptor port and implement both ports for etcd. |
| src/coordination/allocation.rs, src/controller/allocation.rs, src/coordination/etcd/allocation.rs | Pure validator exists. Worker directly accepts EtcdAllocationAuthority. Evidence checking, retry handling and transactions share one implementation. Preparing revision already exists. | Extract common validation and reconciliation. Give both providers one immutable commit plan. |

No separate planner per backend. No application callbacks for choosing a winner, deriving a fence, resolving ambiguous writes or rebuilding watches. Engine code supplies authenticated history, recovery and barrier evidence. Clustodian never interprets journal positions or performs document replication.

## 1. API, features and compatibility

Add runtime-core, etcd-provider, zk-provider and allocation-core. Keep default etcd-runtime = runtime-core + etcd-provider. Preserve zookeeper = partition-election + zk-provider for existing election-only builds. Add zk-runtime = runtime-core + zookeeper. Keep controller-assigned as a compatibility alias enabling allocation-core + etcd-runtime. Use allocation-core + zk-runtime for ZooKeeper allocation. Enable partition-election + etcd-runtime for etcd shard election. Reject missing combinations before opening a socket. Do not compile etcd-client, tonic build steps or require protoc for ZooKeeper-only applications.

Add ClusterConfig::backend(BackendConfig). BackendConfig is a closed enum with Etcd and ZooKeeper variants containing endpoints, namespace, credentials, trust settings, connection and request deadlines, plus native session settings. Preserve existing etcd setters and environment configuration. Reject mixed explicit backend selectors, empty endpoints, conflicting namespaces, invalid timeouts and unavailable required capabilities. No fallback after authentication or connection failure. Redact credentials from errors and Debug. Export a resolved capability list and limits.

Cluster::connect returns the existing facade. Add cluster.partition_coordination() and cluster.descriptors() returning shared trait objects. Add cluster.allocation_reader() for read, resolve and changed. PrimaryRequests carries authenticated exclusion and recovery requests. Keep privileged commands behind the elected runtime. A session string alone grants nothing. Bind backend, namespace, incarnation, role and local connection generation to private tokens. Preserve old etcd constructors as adapters. Keep legacy observer methods with exact semantics, rejecting unsupported calls explicitly. Publish a migration table for every changed public signature.

Create src/coordination/runtime/ with these internal ports. Use object-safe boxed Send futures with borrowed lifetimes as in partition.rs. Each operation below returns Result<T, CoordinationError>. Types named here specify contract boundaries.

| Port | Methods and results |
|---|---|
| SessionStore | register(instance, attempt) → SessionGuard, status(guard) → SessionStatus, close(guard) → (), changed(guard) → Invalidation |
| ControllerStore | campaign(candidate, cancellation) → Leadership, publish(leadership, inputFence, outputBatch, requestId) → CommitReceipt, relinquish(leadership) → () |
| ParticipantStore | claim(session, transitionId, expectedQueue) → Claim, complete(claim, result, requestId) → CommitReceipt. Claim pins resource incarnation, input state, queue identity and session |
| AdminStore | apply(expectedConfig, command, requestId) → CommitReceipt. Commands cover ensure, instance/resource changes, throttles, limits, mode transfer and conditional controller-owned metadata |
| SnapshotStore | snapshot() → ClusterImage, subscribe(cursor) → stream of Invalidated, Uncertain or ResetRequired. ClusterImage contains current state, input fence, processed fence, output generation, cursor and session bindings |
| DescriptorStore | create(scope, bytes, requestId), replace(scope, version, bytes, requestId), delete(scope, version, requestId), read(scope), list(cluster). Return opaque versions and bytes, preserve tombstones |
| AllocationStore | load(scope) → StateAndFence, live(binding) → bool, commit(plan, leadership) → CommittedChange, resolve(scope, changeId) → Resolution, changed(cursor) → Invalidation |

Use separate opaque types for backend cursor, input fence, output generation, session incarnation, assignment term and protected membership generation. Only compare within the same domain and incarnation. Never derive assignment term from watch order. Distinguish stale expectation, conflict, expired session, disconnected, unknown completion, expired replay, unsupported, capacity exceeded, corrupt state and cancellation. After possible dispatch cancellation yields unknown completion. An identical request resolves the original receipt. Changed content conflicts. A missing observation cannot prove rejection.

## 2. Establish the ZooKeeper consistency protocol first

Build the following bounded implementation before porting the planner. Throughput is a measured tradeoff. Serialize cluster metadata changes through one permanent manifest per cluster incarnation. Keep shard election and allocation metadata independent of the cluster manifest except where a resource or session fence is required.

* Under a private versioned root store immutable cluster identity, permanent active/tombstone guard, manifest, per-resource guards, controller fence, unique session witnesses, immutable generation chunks and request outcomes. Use authenticated ACLs. Never reuse a witness path, recreate a guard, or reset an exhausted version. Reject unsupported schema versions and stop before signed version or sequential counter wrap. Alert before exhaustion.
* Manifest contains monotonically checked logical commit, input and processed counters plus immutable references to config, desired placement, session registry, CurrentState, pending queues, ExternalView and controller identity. Advance input for semantic input changes including session retirement. Output-only publication records the exact input processed without advancing input. Maintain a separate commit counter for every manifest update. Stage immutable checksummed chunks before publishing the root pointer. A failed writer leaves unreachable data only.
* Every registration creates a fresh ephemeral witness and advances the manifest in one multi. A replacement changes the registry binding and fences prior operations. Validate owner metadata and immutable identity. Use a fresh attempt nonce and reconcile after response loss. Elect controller via ordered ephemeral sequential candidates with stable attempt markers and predecessor watches. Winner checks its candidate and witness and increments the permanent controller fence in one multi. Every privileged commit checks that fence version and exact witness. A surviving reconnect must reacquire authority before new work.
* Expiry deletes ephemerals outside the manifest protocol. Therefore a manifest version check alone is UNSAFE. Read the manifest, referenced immutable data and all referenced session witnesses. Validate each live dependency by checking its unique witness version in the final publication multi. For a missing witness, retire its exact binding with a manifest CAS before treating it as absent. First execute a quorum-confirmed barrier write on the same session checking the manifest version, then read the exact witness on that connection. A NoNode result is permanent because witness creation was atomic with registration and paths are never reused. Discard this proof on reconnect or manifest change. Retired bindings cannot be restored. A new registration must CAS the same manifest. Recompute after any failed check. Never infer absence from timeout.
* For authoritative current snapshots, use a successful guarded multi with a write to a dedicated per-reader ephemeral barrier after reading the manifest and witnesses. Check manifest, guard and all referenced witnesses in that multi. This supplies a quorum-confirmed point even on a lagging connection. Exclude barrier traffic from semantic watches. A changed version, missing chunk or expired witness forces retry or explicit uncertainty. Bound retries by deadline. No barrier per document or query.
* Keep reads bounded. In v1 cap the number of witnesses, transaction bytes, chunk bytes and staged data via validated deployment limits. Preflight actual encoded operations including ACLs and path lengths. Refuse an oversized configuration before admitting it. Never split the conditional commit. Stage under a unique writer intent. GC marks abandoned intents by CAS before deletion, and publication checks that intent. Collect superseded generations only after they are unreachable from current roots and retained receipts. Readers encountering concurrent GC discard the entire read and resnapshot.

## 3. Implement shared workflows

### Controller, participant and observer

1. On leadership acquisition read a fresh image. Run existing resource planning, intermediate state, selection and throttling over that image. Publish queue and ExternalView in one conditional commit. Include controller fence, full input and output preconditions and resource mode. A rejected commit discards all computed output. Never retry stale output against a newer version.
2. Claim a pending transition against exact session, queue entry and current state. Invoke the handler outside the transaction. Complete by atomically recording the resulting CurrentState or ERROR and consuming exactly that claim. Recheck session and resource generation. Never let a stale callback consume a replacement queue entry. Preserve existing callback retry semantics. External side effects require idempotent handlers.
3. Resource deletion first fences new work and stale publication. Clear pending and serving references, then retire the incarnation. Recreate with a new incarnation and allocation namespace. Keep a permanent name-to-current-incarnation pointer. Mode transfer from planner to allocation requires a fenced drain of old serving authority and pending work before enabling assignment. Refuse transfer without proof of drain.
4. Observers install watches before validating the snapshot, compare the local invalidation generation before and after, then rescan on notification, disconnect, watch failure or bounded poll. Reinstall one-shot watches. On etcd compaction resnapshot and resume after the snapshot revision. Coalesce same-revision events including lease deletes. Preserve deletion watermarks. Never translate a ZooKeeper counter to an etcd revision.
5. Expose uncertainty immediately on detected connection loss, read-only mode or expiry. Revoke local permissions before subsequent admission. Do not claim instant partition detection. Reject stale callback generations. Routing requires current live bindings and valid output. Idle requires matching processed input, no unresolved transitions and a healthy observation. A timeout produces a typed failure. A subscriber cannot obtain a write grant from a routing snapshot.
6. Run allocation supervision until leadership ends, independent of request handle lifetime. On shutdown stop admissions, cancel watches and wait for tasks within the configured shutdown deadline. Report failures and ambiguous outstanding requests. A worker panic must end leadership or trigger supervised recovery with fresh fences.

### Participant elections on etcd

Use the existing PartitionCoordination signatures including registered(). Keep discovery separate from candidacy. Key every operation by cluster, resource incarnation, partition and digest. Use a permanent scope guard, leased slot and unique witness, one leased candidate per registration, and an immutable JoinId binding. Order candidates by etcd create revision. A candidate is created in its own transaction. Reject malformed entries and never bypass an ineligible head.

Read candidates at one revision. New entries append. Claim compares guard, slot, live witness, exact head creation revision, prior epoch revision and unused round ID. Update durable epoch, leased claim and immutable outcome atomically. A retry returns the same current claim or stale after supersession, even with a fresh observation. Apply the same rule on ZooKeeper. Do not prune replay protection for arbitrary opaque IDs within a live incarnation. Bound history with explicit per-incarnation quotas and a capacity error before exhaustion. Monitor remaining capacity.

Ready publication checks the exact current epoch, claim, witness and guard. Withdrawal deletes only the owned chain in one transaction. Re-registration cannot inherit readiness. Descriptors provide create-only, versioned replacement, guarded tombstone and list semantics on both providers. Old versions cannot mutate a recreated resource. Publish discovery endpoints separately from serving readiness.

### Controller assignment on ZooKeeper

Reuse the allocation validator, trusted verifier, evidence binding, deterministic ranking, RevisePreparing and receipt codec. Move these decisions above the backend. Provider-specific code performs conditional persistence only. Use one permanent versioned allocation root per scope plus immutable evidence and outcome records. Each multi checks cluster and resource guards, mode, live controller fence, allocation version, required session witnesses, evidence version and issuer watermark. Create the immutable receipt and consumption marker, update state and advance watermark atomically. Derive logical receipt revision from the checked next root generation on ZooKeeper. Preserve existing committed MVCC receipt revisions on etcd. Verify committed receipt and state agree after lost replies.

Bootstrap only fresh verified storage. Preserve identity on verified intact reopen, revoke the old session and require reactivation. Replacement storage starts recovering with a new serial. Never promote a recovering or excluded copy. On owner loss retain the protected set in Unavailable until a verified assignment accounts for each omission. Rank eligible copies by placement then allocation ID. Preparing is never routable. If a retained member dies, require fresh evidence for the revised set and recheck all remaining barriers before activation. No timed shrink. An old approval cannot authorize a newer generation. Validate expiry immediately before dispatch, define expiry as the admission deadline, and require versioned revocation for outstanding proofs. If commit-time wall-clock expiry is required, reject that capability until independently proven.

Use bounded per-issuer windows with durable retirement watermarks, bounded issuer admission and recovery of orphaned evidence. Resolve exact retries before checking fresh authorization. Never reexecute a retired ID. Preserve the distinction between a historical receipt and current authority.

## 4. Execution order and rejection gates

| Stage | Deliverable | Exit criterion |
|---|---|---|
| B0 | Freeze 0.2 public API consumers, fixture digests, Helix goldens and baseline measurements | Existing etcd workflows and ZooKeeper elections reproducible. Inventory every public backend-specific method and classify portable or extension |
| B1 | Shared ports and etcd extraction | Existing persisted etcd namespace reopens without rewriting. Default examples and conformance pass. No provider imports in planner, validators or handler logic |
| B2 | ZooKeeper manifest prototype | Demonstrate expiry during snapshot, expiry before publication, concurrent registration, stale leader, ambiguous commit and GC races. Measure maximum supported cluster size. Stop if safety or operational bounds fail |
| B3 | ZooKeeper runtime and observer | Unmodified portable cluster example runs both ways. All controller, participant, admin and routing schedules pass |
| B4 | etcd participant election and common descriptors | Same fixture runner passes both backends. Can proceed after B1 in parallel with B2 |
| B5 | ZooKeeper allocation | Shared validator and worker pass all membership schedules under real controller failover. Depends on B2 and B3 leadership fences |
| B6 | Release and handoff | Complete evidence below, publish feature and migration guides, provider limits and immutable revision. No backend parity claim for partial stages |

## 5. Required acceptance suite

Place one parameterized harness in tests/backend_conformance/ with an integration entry point and a single runner tools/verify-backend-parity.sh. Use the same workload code, oracle and expected domain outcomes. Provider drivers may differ only in setup, fault injection and independent raw inspection. Record every reached fault hook. A skipped, unreached, timed-out or unavailable required case fails the release job. Run real three-member clusters with isolated namespaces and separate controller and participant processes. Never use a mocked transaction outcome as live evidence.

| Schedule | Required assertions on both providers |
|---|---|
| API and packaging | Compile an external consumer from the packaged crate with default, deterministic-only, allocation-core-only, ZooKeeper-only, etcd-only and combined features. Combined binary changes backend by config alone. Allocation-core-only and ZooKeeper-only dependency trees exclude etcd-client. Unsupported combinations fail before I/O |
| Lifecycle and admin | Apply identical configuration twice, race updates, remove and recreate a resource, replay old writes and transfer modes. One owner per resource, no orphan serving state, no stale mutation |
| Snapshot coherence | Pause after reading each dependency. Expire a participant, replace its slot and change placement before publication. Old publish fails. Observer yields a complete earlier or later image or uncertainty, never a mixture |
| Controller failover | Kill active controller before and after output commit. Pause old process beyond expiry, elect successor, resume old writer. No stale publication, duplicate queue delivery from replay or term change on healthy shards merely due to controller replacement |
| Participant completion | Pause callback, revoke session, restart same instance, release old callback. Replacement queue and state survive. Exercise panic, ERROR reset and removal. Explicit custom transition graphs remain intact |
| Observation | Drop notifications, delete predecessor before watch installation, coalesce deletes with writes, force reconnect, compact etcd and expire ZooKeeper sessions. No false idle, stale ready owner or older callback restoring eligibility. Quiescent observers converge within two poll periods plus request deadline after healthy connectivity returns |
| Election | Two shards elect independent winners. Lose replies after register, join, acquire, advertise and withdraw. Replay A after B with fresh observation. Exactly one registration, candidate and epoch per attempt. Stale rounds cannot publish. Repeat with slot reuse and tombstoned collection |
| Allocation | Block exclusion of C from ABC. No AB receipt before commit. Race promotion and exclusion. Lose B and C, explicitly shrink to A, lose A. Returning excluded copies cannot serve. Kill retained follower during Preparing. Require revised proof. Drop request handles and verify supervision continues |
| Recovery and replay | Kill controller on either side of membership commit, resolve under successor, retry modified payload, expire proof, roll watermark, reopen intact disk and replace disk. Exact receipt or typed uncertainty, no duplicated application, fresh disk unprotected |
| Fault isolation | Isolate one client, then separately lose ensemble quorum. Exercise asymmetric network loss, read-only connection, delayed callbacks and authentication rejection. No new successful fenced commits without quorum. Restore connectivity and prove eventual progress |
| Limits and cleanup | Exercise last supported and first unsupported payload, witness count and counter. Kill staging writer, race GC and readers. No partial visibility, wraparound, unbounded queues or leaked tasks. Reach configured limits with typed refusal |
| Regression and cost | Run existing M10–M13 scenarios including network faults. Compare domain traces against frozen Helix oracles where applicable. Run 100,000 simulated application operations against a stable grant. Zero operation-triggered backend requests. Force a role change as positive control |

For each safety schedule include a negative control that demonstrates the oracle detects an invalid trace. Compare normalized histories allowing different legal election winners and ordering of independent operations. Preserve causality, session identity equality, exact protected sets and monotonicity. Do not require identical native counters. Retain raw provider evidence outside the system under test.

Measure p50/p95/p99 publication latency, failover detection and recovery separately, watch fan-out, bytes written, provider request rates, memory, staged garbage and shutdown time. Run the same 3, 10 and 30 participant workloads at 10 and 100 partitions on both providers. Record rejected configurations explicitly. Require successful operation at all six points for the release target. Compare default etcd against 0.2 on identical hardware across five paired runs. Investigate median p95 regressions over 10% before release. These are proposed engineering budgets, not measured capacities. Do not silently weaken atomicity to meet them.

## 6. Evidence and downstream boundary

Publish docs/backend-parity-evidence.md with code and fixture SHAs, backend and client versions, commands, feature trees, fault timelines, raw oracle output links, negative controls, counts, skips, limits and measured costs. CI must run fast deterministic checks on every PR and full live qualification on the release revision. Re-run affected suites after changes. Record separate verdicts for each provider and model.

SearchKernel must be able to discover registered replicas including non-candidates, read opaque session identity, manage versioned descriptors and run the same shard supervisor with either provider. Provide an external Rust example demonstrating registration through fenced readiness and revocation. Provide a second example with an authenticated test verifier for assignment, exclusion, recovery and admission. No SearchKernel dependency in Clustodian. SearchKernel separately qualifies WAL durability, RF, term promises, replication, recovery, publication and query behavior. No Solr process or benchmark is needed for upstream acceptance.
