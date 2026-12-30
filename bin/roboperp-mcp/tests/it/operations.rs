use control_contract::OpaqueId;
use roboperp_mcp::operations::{Ledger, LedgerError, OperationState};
use std::{
    os::unix::fs::PermissionsExt,
    sync::{Arc, Barrier, Mutex},
};

fn id(value: &str) -> OpaqueId {
    OpaqueId::new(value).unwrap()
}
fn dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    dir
}

#[test]
fn reservations_are_durable_idempotent_scoped_and_do_not_store_raw_identifiers() {
    let dir = dir();
    let (subject, scope, generation, key) = (
        id("private-subject"),
        id("private-scope"),
        id("generation-1"),
        id("private-key"),
    );
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Locked)
    ));
    let first = ledger
        .reserve(&subject, &scope, &generation, &key, [1; 32])
        .unwrap();
    assert!(first.created);
    let repeated = ledger
        .reserve(&subject, &scope, &generation, &key, [1; 32])
        .unwrap();
    assert!(!repeated.created);
    assert_eq!(first.operation, repeated.operation);
    assert_eq!(
        ledger.reserve(&subject, &scope, &generation, &key, [2; 32]),
        Err(LedgerError::Conflict)
    );
    assert_eq!(
        ledger.reserve(&subject, &scope, &id("generation-2"), &key, [1; 32]),
        Err(LedgerError::Conflict)
    );
    assert_eq!(
        ledger.get(&id("other"), &scope, &generation, &first.operation.id),
        Err(LedgerError::NotFound)
    );
    ledger
        .cancel(&subject, &scope, &generation, &first.operation.id)
        .unwrap();
    drop(ledger);
    let text = std::fs::read_to_string(dir.path().join("operations.ndjson")).unwrap();
    for private in ["private-subject", "private-scope", "private-key"] {
        assert!(!text.contains(private));
    }
    let mut reopened = Ledger::open(dir.path(), 64 * 1024).unwrap();
    assert_eq!(
        reopened
            .reserve(&subject, &scope, &generation, &key, [1; 32])
            .unwrap()
            .operation
            .state,
        OperationState::Cancelled
    );
}

#[test]
fn unknown_outcome_blocks_other_keys_and_generations_after_restart() {
    let dir = dir();
    let (subject, scope, generation) = (id("subject"), id("scope"), id("g1"));
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    let first = ledger
        .reserve(&subject, &scope, &generation, &id("key-1"), [1; 32])
        .unwrap()
        .operation;
    let prepared = ledger
        .reserve(&subject, &scope, &generation, &id("key-2"), [2; 32])
        .unwrap()
        .operation;
    ledger
        .mark_submitted(&subject, &scope, &generation, &first.id)
        .unwrap();
    assert_eq!(
        ledger.cancel(&subject, &scope, &generation, &first.id),
        Err(LedgerError::InvalidTransition)
    );
    assert_eq!(
        ledger.mark_submitted(&subject, &scope, &generation, &prepared.id),
        Err(LedgerError::ScopeBlocked)
    );
    drop(ledger);
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    assert_eq!(
        ledger
            .get(&subject, &scope, &generation, &first.id)
            .unwrap()
            .state,
        OperationState::OutcomeUnknown
    );
    assert_eq!(
        ledger.reserve(&subject, &scope, &id("g2"), &id("key-3"), [3; 32]),
        Err(LedgerError::ScopeBlocked)
    );
    assert_eq!(
        ledger.reserve(&id("other"), &scope, &id("g2"), &id("key-4"), [4; 32]),
        Err(LedgerError::ScopeBlocked)
    );
    assert_eq!(
        ledger.mark_submitted(&subject, &scope, &generation, &prepared.id),
        Err(LedgerError::ScopeBlocked)
    );
    assert!(ledger
        .reserve(
            &subject,
            &id("other-scope"),
            &generation,
            &id("key-5"),
            [5; 32]
        )
        .is_ok());
}

#[test]
fn concurrent_retries_reserve_a_single_operation() {
    let dir = dir();
    let ledger = Arc::new(Mutex::new(Ledger::open(dir.path(), 64 * 1024).unwrap()));
    let barrier = Arc::new(Barrier::new(8));
    let mut threads = Vec::new();
    for _ in 0..8 {
        let ledger = ledger.clone();
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            ledger
                .lock()
                .unwrap()
                .reserve(&id("subject"), &id("scope"), &id("g1"), &id("key"), [7; 32])
                .unwrap()
        }));
    }
    let results: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    assert_eq!(results.iter().filter(|result| result.created).count(), 1);
    let first = results.first().unwrap().operation.id.clone();
    assert!(results.iter().all(|result| result.operation.id == first));
}

#[test]
fn truncated_or_corrupted_ledger_fails_closed_and_quota_does_not_destroy_history() {
    let dir = dir();
    let mut ledger = Ledger::open(dir.path(), 8192).unwrap();
    let first = ledger
        .reserve(
            &id("subject"),
            &id("scope"),
            &id("g1"),
            &id("first"),
            [1; 32],
        )
        .unwrap()
        .operation;
    let mut full = false;
    for n in 0..100 {
        match ledger.reserve(
            &id("subject"),
            &id("scope"),
            &id("g1"),
            &id(&format!("key-{n}")),
            [2; 32],
        ) {
            Ok(_) => {}
            Err(LedgerError::Full) => {
                full = true;
                break;
            }
            Err(error) => panic!("unexpected error: {error:?}"),
        }
    }
    assert!(full);
    drop(ledger);
    let ledger = Ledger::open(dir.path(), 8192).unwrap();
    assert_eq!(
        ledger
            .get(&id("subject"), &id("scope"), &id("g1"), &first.id)
            .unwrap()
            .state,
        OperationState::Prepared
    );
    drop(ledger);
    let path = dir.path().join("operations.ndjson");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.pop();
    std::fs::write(&path, bytes).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 8192),
        Err(LedgerError::Corrupt)
    ));
}

#[test]
fn confirmed_completion_is_terminal_and_uncertainty_never_becomes_failure() {
    let dir = dir();
    let (subject, scope, generation) = (id("subject"), id("scope"), id("g1"));
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    let first = ledger
        .reserve(&subject, &scope, &generation, &id("key-1"), [1; 32])
        .unwrap()
        .operation;
    assert_eq!(
        ledger.finish(&subject, &scope, &generation, &first.id, true),
        Err(LedgerError::InvalidTransition)
    );
    ledger
        .mark_submitted(&subject, &scope, &generation, &first.id)
        .unwrap();
    ledger
        .finish(&subject, &scope, &generation, &first.id, true)
        .unwrap();
    assert_eq!(
        ledger.mark_submitted(&subject, &scope, &generation, &first.id),
        Err(LedgerError::InvalidTransition)
    );
    let second = ledger
        .reserve(&subject, &scope, &generation, &id("key-2"), [2; 32])
        .unwrap()
        .operation;
    ledger
        .mark_submitted(&subject, &scope, &generation, &second.id)
        .unwrap();
    ledger
        .mark_outcome_unknown(&subject, &scope, &generation, &second.id)
        .unwrap();
    assert_eq!(
        ledger.finish(&subject, &scope, &generation, &second.id, false),
        Err(LedgerError::InvalidTransition)
    );
    drop(ledger);
    let ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    assert_eq!(
        ledger
            .get(&subject, &scope, &generation, &first.id)
            .unwrap()
            .state,
        OperationState::Succeeded
    );
    assert_eq!(
        ledger
            .get(&subject, &scope, &generation, &second.id)
            .unwrap()
            .state,
        OperationState::OutcomeUnknown
    );
}

#[test]
fn changed_checksum_is_detected_before_any_new_reservation() {
    let dir = dir();
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    ledger
        .reserve(&id("subject"), &id("scope"), &id("g1"), &id("key"), [1; 32])
        .unwrap();
    drop(ledger);
    let path = dir.path().join("operations.ndjson");
    let bytes = std::fs::read(&path).unwrap();
    let mut record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    record["checksum"] = serde_json::json!("0".repeat(64));
    let mut altered = serde_json::to_vec(&record).unwrap();
    altered.push(b'\n');
    std::fs::write(&path, altered).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Corrupt)
    ));
}

#[test]
fn ledger_rejects_symlink_and_hardlinked_storage_without_touching_target() {
    let dir = dir();
    let target = dir.path().join("target");
    std::fs::write(&target, b"synthetic-marker").unwrap();
    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::os::unix::fs::symlink(&target, dir.path().join("operations.ndjson")).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Unavailable)
    ));
    assert_eq!(std::fs::read(&target).unwrap(), b"synthetic-marker");
    std::fs::remove_file(dir.path().join("operations.ndjson")).unwrap();
    std::fs::hard_link(&target, dir.path().join("operations.ndjson")).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Unavailable)
    ));
    assert_eq!(std::fs::read(&target).unwrap(), b"synthetic-marker");
}

#[test]
fn compaction_preserves_terminal_uncertain_and_idempotent_states() {
    let dir = dir();
    let (subject, scope, generation) = (id("subject"), id("scope"), id("g1"));
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    let completed = ledger
        .reserve(&subject, &scope, &generation, &id("completed"), [1; 32])
        .unwrap()
        .operation;
    ledger
        .mark_submitted(&subject, &scope, &generation, &completed.id)
        .unwrap();
    ledger
        .finish(&subject, &scope, &generation, &completed.id, true)
        .unwrap();
    let cancelled = ledger
        .reserve(&subject, &scope, &generation, &id("cancelled"), [2; 32])
        .unwrap()
        .operation;
    ledger
        .cancel(&subject, &scope, &generation, &cancelled.id)
        .unwrap();
    let uncertain = ledger
        .reserve(&subject, &scope, &generation, &id("uncertain"), [3; 32])
        .unwrap()
        .operation;
    ledger
        .mark_submitted(&subject, &scope, &generation, &uncertain.id)
        .unwrap();
    ledger
        .mark_outcome_unknown(&subject, &scope, &generation, &uncertain.id)
        .unwrap();
    let path = dir.path().join("operations.ndjson");
    let before = std::fs::metadata(&path).unwrap().len();
    let head_before: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("operations.head")).unwrap())
            .unwrap();
    assert!(ledger.compact().unwrap());
    assert!(std::fs::metadata(&path).unwrap().len() < before);
    assert!(!ledger.compact().unwrap());
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Locked)
    ));
    drop(ledger);
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    for (operation, state) in [
        (completed.clone(), OperationState::Succeeded),
        (cancelled.clone(), OperationState::Cancelled),
        (uncertain.clone(), OperationState::OutcomeUnknown),
    ] {
        assert_eq!(
            ledger
                .get(&subject, &scope, &generation, &operation.id)
                .unwrap()
                .state,
            state
        );
    }
    let duplicate = ledger
        .reserve(&subject, &scope, &generation, &id("cancelled"), [2; 32])
        .unwrap();
    assert!(!duplicate.created);
    assert_eq!(duplicate.operation.id, cancelled.id);
    assert_eq!(
        ledger.reserve(&subject, &scope, &id("g2"), &id("new"), [4; 32]),
        Err(LedgerError::ScopeBlocked)
    );
    ledger
        .reserve(
            &subject,
            &id("different-scope"),
            &generation,
            &id("new"),
            [4; 32],
        )
        .unwrap();
    let head_after: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("operations.head")).unwrap())
            .unwrap();
    assert!(head_after["sequence"].as_u64().unwrap() > head_before["sequence"].as_u64().unwrap());
    drop(ledger);
    assert!(Ledger::open(dir.path(), 64 * 1024).is_ok());
}

#[test]
fn missing_snapshot_or_complete_tail_record_is_detected() {
    let dir = dir();
    let (subject, scope, generation) = (id("subject"), id("scope"), id("g1"));
    let mut ledger = Ledger::open(dir.path(), 64 * 1024).unwrap();
    let first = ledger
        .reserve(&subject, &scope, &generation, &id("one"), [1; 32])
        .unwrap()
        .operation;
    ledger
        .cancel(&subject, &scope, &generation, &first.id)
        .unwrap();
    let second = ledger
        .reserve(&subject, &scope, &generation, &id("two"), [2; 32])
        .unwrap()
        .operation;
    ledger
        .cancel(&subject, &scope, &generation, &second.id)
        .unwrap();
    assert!(ledger.compact().unwrap());
    drop(ledger);
    let path = dir.path().join("operations.ndjson");
    let text = std::fs::read_to_string(&path).unwrap();
    let mut lines: Vec<_> = text.lines().collect();
    lines.pop();
    std::fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();
    assert!(matches!(
        Ledger::open(dir.path(), 64 * 1024),
        Err(LedgerError::Corrupt)
    ));

    let other = self::dir();
    let mut ledger = Ledger::open(other.path(), 64 * 1024).unwrap();
    let operation = ledger
        .reserve(&subject, &scope, &generation, &id("one"), [1; 32])
        .unwrap()
        .operation;
    ledger
        .cancel(&subject, &scope, &generation, &operation.id)
        .unwrap();
    drop(ledger);
    let path = other.path().join("operations.ndjson");
    let text = std::fs::read_to_string(&path).unwrap();
    let mut lines: Vec<_> = text.lines().collect();
    lines.pop();
    std::fs::write(&path, format!("{}\n", lines.join("\n"))).unwrap();
    assert!(matches!(
        Ledger::open(other.path(), 64 * 1024),
        Err(LedgerError::Corrupt)
    ));
}
