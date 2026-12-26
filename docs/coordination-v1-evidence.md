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
- `cargo test --lib --features controller-assigned` — 151 passed.
- `CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 cargo test --test etcd_runtime --features controller-assigned` — 66 passed against etcd 3.7.5.

The workspace ran out of disk during an earlier debug-symbol-heavy test build. After cleaning generated artifacts and using debug-disabled profiles, the live ZooKeeper tests below passed.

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

Both named live tests passed on ZooKeeper 3.9.3. The client contract verifies multi, ephemeral owner, one-shot data watches and session disconnect/reconnect after stopping and restarting one ensemble member. The provider contract verifies two participant registrations, stable join IDs, election ordering, invalidation on a new candidate and on ready publication, first-candidate claim, rejection of a non-head claim, independent owners on two partitions, readiness observation, withdrawal, and next-epoch reassignment. These do not cover injected lost replies, deletion/recreation races, predecessor-specific watches, or session expiry.

## Outstanding acceptance work

- Implement the C05 etcd allocation-authority transaction adapter, controller ownership boundary, durable change outcomes, and actual controller failover conformance.
- Close C02 gaps for unique non-reused guard/incarnation lifecycle, per-attempt registration witnesses, predecessor watches and race/ambiguous-completion fault tests.
- Run the default live etcd regression suite again on the same final source revision and complete the named C04/C06 fault cases.
- Record the final immutable source revision and fixture digest in the upstream handoff. No SearchKernel dependency or application was changed here.
