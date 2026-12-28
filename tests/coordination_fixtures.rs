#![cfg(feature = "partition-election")]

use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs;
use std::path::PathBuf;

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/coordination-v1")
}

#[test]
fn coordination_v1_manifest_covers_accepted_and_stale_contracts() {
    let root = fixtures_dir();
    let manifest: Value =
        serde_json::from_slice(&fs::read(root.join("manifest.json")).expect("manifest exists"))
            .expect("manifest is JSON");
    assert_eq!(manifest["version"], "coordination-v1");
    assert_eq!(manifest["domain_tag"], "clustodian-coordination-fixture");
    let cases = manifest["cases"].as_array().expect("case list");
    assert_eq!(cases.len(), 10);

    let mut names = BTreeSet::new();
    let mut coverage = BTreeSet::new();
    for entry in cases {
        let file = entry["file"].as_str().expect("filename");
        assert!(names.insert(file.to_owned()), "duplicate fixture {file}");
        let bytes = fs::read(root.join(file)).expect("fixture exists");
        let digest = format!("{:x}", Sha256::digest(&bytes));
        assert_eq!(
            digest,
            entry["sha256"].as_str().expect("fixture digest"),
            "{file}"
        );
        let fixture: Value = serde_json::from_slice(&bytes).expect("fixture is JSON");
        assert_eq!(fixture["version"], "coordination-v1", "{file}");
        assert_eq!(fixture["case_id"], file.trim_end_matches(".json"), "{file}");
        assert_eq!(fixture["operation"], entry["operation"], "{file}");
        assert_eq!(fixture["expected"]["outcome"], entry["outcome"], "{file}");
        assert!(fixture["initial_state"].is_object(), "{file}");
        assert!(
            fixture["events"]
                .as_array()
                .is_some_and(|events| !events.is_empty()),
            "{file}"
        );
        assert!(fixture["final_state"].is_object(), "{file}");

        let operation = entry["operation"].as_str().expect("operation");
        let outcome = entry["outcome"].as_str().expect("outcome");
        coverage.insert((operation.to_owned(), outcome.to_owned()));
    }

    for operation in [
        "registration",
        "claim",
        "assignment",
        "exclusion",
        "readmission",
    ] {
        assert!(
            coverage.contains(&(operation.into(), "accepted".into())),
            "missing accepted {operation}"
        );
        assert!(
            coverage.contains(&(operation.into(), "rejected".into())),
            "missing stale/rejected {operation}"
        );
    }
}

#[test]
fn coordination_v1_sets_are_sorted_and_counters_are_decimal_strings() {
    let root = fixtures_dir();
    for entry in serde_json::from_slice::<Value>(
        &fs::read(root.join("manifest.json")).expect("manifest exists"),
    )
    .expect("manifest JSON")["cases"]
        .as_array()
        .unwrap()
    {
        let file = entry["file"].as_str().unwrap();
        let fixture: Value = serde_json::from_slice(&fs::read(root.join(file)).unwrap()).unwrap();
        for state in [&fixture["initial_state"], &fixture["final_state"]] {
            for field in ["revision", "term", "generation", "epoch"] {
                if !state[field].is_null() {
                    assert!(
                        state[field].is_string(),
                        "{file}: {field} must be a decimal string"
                    );
                    assert!(
                        state[field]
                            .as_str()
                            .unwrap()
                            .bytes()
                            .all(|byte| byte.is_ascii_digit()),
                        "{file}: invalid {field}"
                    );
                }
            }
            for field in ["protected", "recovering"] {
                if let Some(items) = state[field].as_array() {
                    let values: Vec<_> = items
                        .iter()
                        .map(|item| item.as_str().expect("IDs are strings"))
                        .collect();
                    let sorted: Vec<_> = values
                        .iter()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect();
                    assert_eq!(values, sorted, "{file}: {field} must be sorted and unique");
                }
            }
        }
    }
}
