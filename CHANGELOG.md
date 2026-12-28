# Changelog

## 0.2.0 (release candidate)

Clustodian 0.2.0 adds durable partition coordination and provider-backed
ownership to the deterministic control-plane library.

- Adds provider-neutral partition coordination, registration, ownership,
  exclusion, and readmission contracts.
- Adds opt-in ZooKeeper partition elections (`zookeeper`) and etcd allocation
  management (`controller-assigned`). Existing etcd consumers retain the
  default feature set. Disable default features for ZooKeeper-only builds.
- Adds durable controller allocation authority, recovery admission, and
  deterministic failover behavior.
- Adds accepted coordination-v1 fixtures and provider-backed etcd coverage,
  plus live ZooKeeper and multi-member etcd qualification tooling.
- Improves state-transition recovery, owner-loss reconciliation, and
  observation of lease-backed deletes.

### Upgrade considerations

The built-in LeaderStandby model now permits ERROR to OFFLINE and ERROR to
DROPPED. Check that transition handlers support reset and removal before
upgrading. Explicitly modeled ERROR states retain their declared transitions.

The deterministic core and runtime remain separate from application data
planes. Docker-based network-fault qualification and an independent adversarial
review are still outstanding; see
[`docs/coordination-v1-evidence.md`](docs/coordination-v1-evidence.md) for the
current evidence and limits.
