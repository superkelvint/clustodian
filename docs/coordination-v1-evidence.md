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

The `zookeeper_client_contract` test binary rebuild did not complete because the workspace ran out of disk. The test itself had previously passed against the live ensemble before the provider was added; it is not counted as a pass for this checkpoint. The workspace was cleaned after that failure.

## Live ZooKeeper evidence

Backend: Apache ZooKeeper 3.9.3, three disposable ensemble members on ports 22181, 22281, and 22381.

Passed commands:

```sh
CLUSTODIAN_ZK_ENDPOINTS='127.0.0.1:22181,127.0.0.1:22281,127.0.0.1:22381' \
  cargo test --test zookeeper_coordination_live --no-default-features \
  --features zookeeper -- --ignored --nocapture
```

The named live test verifies two participant registrations, stable join IDs, election ordering, invalidation on a new candidate, first-candidate claim, rejection of a non-head claim, readiness publication and observation, withdrawal, and next-epoch reassignment. It passed once after fixing persistent epoch initialization. This does not cover injected lost replies, deletion/recreation races, watch predecessor races, expiry, or multi-shard independence.

## Outstanding acceptance work

- Implement the C05 etcd allocation-authority transaction adapter, controller ownership boundary, durable change outcomes, and actual controller failover conformance.
- Close C02 gaps for unique non-reused guard/incarnation lifecycle, per-attempt registration witnesses, predecessor watches and race/ambiguous-completion fault tests.
- Run the default live etcd regression suite again on the same final source revision and complete the named C04/C06 fault cases.
- Record the final immutable source revision and fixture digest in the upstream handoff. No SearchKernel dependency or application was changed here.
