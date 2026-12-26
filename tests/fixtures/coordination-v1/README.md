# coordination-v1 fixtures

These hand-authored JSON cases are the first paired contract set for the
participant-election and controller-assigned ports. The manifest records a
SHA-256 digest for every JSON case. Counters are decimal strings, sets are
sorted arrays, and outcomes distinguish accepted transitions from stale
requests. Fixtures are examples for deterministic adapters; they are not
authority credentials or implementation-generated snapshots.

The set currently covers accepted and rejected registration, epoch claim,
assignment, exclusion, and readmission. Additions must use new stable case IDs,
preserve existing expected outcomes, and update the manifest digests.
