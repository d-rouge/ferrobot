//! Experimental durable idempotency ledger. It is not connected to MCP tools.
//!
//! The ledger stores only digests and opaque identifiers. Its revision chain
//! detects accidental corruption, not malicious rewriting by the owning UID.
//! There is no approval, compaction, expiry, or worker integration yet; callers
//! must not use it to authorize trading or other external effects.
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

use control_contract::OpaqueId;
use control_socket::{current_uid, DirectoryPolicy, SocketPath};
use rustix::fs::{flock, FlockOperation, Mode, OFlags};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAX_RECORD: usize = 4096;
const MIN_QUOTA: u64 = 8192;
const MAX_QUOTA: u64 = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LedgerError {
    InvalidConfig,
    Unavailable,
    Locked,
    Corrupt,
    Full,
    Conflict,
    ScopeBlocked,
    NotFound,
    InvalidTransition,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationState {
    Prepared,
    Submitted,
    Succeeded,
    Failed,
    Cancelled,
    OutcomeUnknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Operation {
    pub id: OpaqueId,
    pub state: OperationState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub operation: Operation,
    pub created: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    sequence: u64,
    key_hash: String,
    subject_hash: String,
    scope_hash: String,
    generation_hash: String,
    request_hash: String,
    operation_id: OpaqueId,
    state: OperationState,
    at_ms: i64,
    previous: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    payload: Payload,
    checksum: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    previous_sequence: u64,
    previous_chain: String,
    count: u64,
    entries_digest: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRecord {
    checkpoint: Checkpoint,
    checksum: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotRecord {
    snapshot: Payload,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    sequence: u64,
    chain: String,
}

struct TempFile {
    path: PathBuf,
    file: File,
    remove: bool,
}

impl Drop for TempFile {
    fn drop(&mut self) {
        if self.remove {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

fn create_temp(parent: &Path) -> Result<TempFile, LedgerError> {
    for _ in 0..4 {
        let mut random = [0_u8; 16];
        getrandom::fill(&mut random).map_err(|_| LedgerError::Unavailable)?;
        let path = parent.join(format!("operations-{}.tmp", hex::encode(random)));
        let flags = OFlags::CREATE
            | OFlags::EXCL
            | OFlags::RDWR
            | OFlags::APPEND
            | OFlags::NOFOLLOW
            | OFlags::CLOEXEC;
        match rustix::fs::open(&path, flags, Mode::RUSR | Mode::WUSR) {
            Ok(fd) => {
                let temporary = TempFile {
                    path,
                    file: File::from(fd),
                    remove: true,
                };
                validate_file(&temporary.file)?;
                return Ok(temporary);
            }
            Err(rustix::io::Errno::EXIST) => continue,
            Err(_) => return Err(LedgerError::Unavailable),
        }
    }
    Err(LedgerError::Unavailable)
}

fn sync_directory(parent: &Path) -> Result<(), LedgerError> {
    File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|_| LedgerError::Unavailable)
}

fn write_head(parent: &Path, sequence: u64, chain: &str) -> Result<(), LedgerError> {
    let mut temporary = create_temp(parent)?;
    let bytes = serde_json::to_vec(&Head {
        sequence,
        chain: chain.to_owned(),
    })
    .map_err(|_| LedgerError::Unavailable)?;
    temporary
        .file
        .write_all(&bytes)
        .and_then(|()| temporary.file.sync_all())
        .map_err(|_| LedgerError::Unavailable)?;
    std::fs::rename(&temporary.path, parent.join("operations.head"))
        .map_err(|_| LedgerError::Unavailable)?;
    temporary.remove = false;
    sync_directory(parent)
}

fn read_head(parent: &Path, log_empty: bool) -> Result<Head, LedgerError> {
    let path = parent.join("operations.head");
    match std::fs::symlink_metadata(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && log_empty => {
            let head = Head {
                sequence: 0,
                chain: "0".repeat(64),
            };
            write_head(parent, head.sequence, &head.chain)?;
            Ok(head)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Err(LedgerError::Corrupt),
        Err(_) => Err(LedgerError::Unavailable),
        Ok(_) => {
            let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let fd = rustix::fs::open(&path, flags, Mode::empty())
                .map_err(|_| LedgerError::Unavailable)?;
            let file = File::from(fd);
            validate_file(&file)?;
            let mut bytes = Vec::new();
            file.take(1025)
                .read_to_end(&mut bytes)
                .map_err(|_| LedgerError::Unavailable)?;
            if bytes.len() > 1024 {
                return Err(LedgerError::Corrupt);
            }
            let head: Head = serde_json::from_slice(&bytes).map_err(|_| LedgerError::Corrupt)?;
            if !valid_hash(&head.chain) {
                return Err(LedgerError::Corrupt);
            }
            Ok(head)
        }
    }
}

fn hash_parts(parts: &[&[u8]]) -> String {
    let mut digest = Sha256::new();
    for part in parts {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    hex::encode(digest.finalize())
}

fn checksum<T: Serialize>(value: &T) -> Result<String, LedgerError> {
    let encoded = serde_json::to_vec(value).map_err(|_| LedgerError::Unavailable)?;
    Ok(hex::encode(Sha256::digest(encoded)))
}

fn valid_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn allowed(from: OperationState, to: OperationState) -> bool {
    matches!(
        (from, to),
        (
            OperationState::Prepared,
            OperationState::Submitted | OperationState::Cancelled
        ) | (
            OperationState::Submitted,
            OperationState::Succeeded | OperationState::Failed | OperationState::OutcomeUnknown
        )
    )
}

fn open_file(path: &Path) -> Result<File, LedgerError> {
    let flags = OFlags::CREATE | OFlags::RDWR | OFlags::APPEND | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = rustix::fs::open(path, flags, Mode::RUSR | Mode::WUSR)
        .map_err(|_| LedgerError::Unavailable)?;
    let file = File::from(fd);
    validate_file(&file)?;
    Ok(file)
}

fn validate_file(file: &File) -> Result<(), LedgerError> {
    let meta = file.metadata().map_err(|_| LedgerError::Unavailable)?;
    if !meta.is_file()
        || meta.uid() != current_uid()
        || meta.nlink() != 1
        || meta.mode() & 0o777 != 0o600
    {
        return Err(LedgerError::Unavailable);
    }
    Ok(())
}

/// Releases the lock explicitly. Closing the file is not enough: a process
/// being spawned holds a copy of the descriptor until it calls exec.
struct DirectoryLock(File);

impl DirectoryLock {
    fn acquire(file: File) -> Result<Self, LedgerError> {
        flock(&file, FlockOperation::NonBlockingLockExclusive).map_err(|_| LedgerError::Locked)?;
        Ok(Self(file))
    }
}

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = flock(&self.0, FlockOperation::Unlock);
    }
}

/// One writer owns an exclusive lock for the lifetime of the ledger.
pub struct Ledger {
    _directory: SocketPath,
    _lock: DirectoryLock,
    file: File,
    quota: u64,
    sequence: u64,
    chain: String,
    entries: BTreeMap<String, Payload>,
    poisoned: bool,
}

impl Ledger {
    pub fn open(directory: &Path, quota: u64) -> Result<Self, LedgerError> {
        if !(MIN_QUOTA..=MAX_QUOTA).contains(&quota) {
            return Err(LedgerError::InvalidConfig);
        }
        let anchor = SocketPath::prepare(
            &directory.join("operations.ndjson"),
            DirectoryPolicy {
                owner_uid: current_uid(),
                shared_gid: None,
            },
        )
        .map_err(|_| LedgerError::Unavailable)?;
        let parent = anchor.path().parent().ok_or(LedgerError::Unavailable)?;
        let lock = open_file(&parent.join("operations.lock"))?;
        let lock = DirectoryLock::acquire(lock)?;
        let mut file = open_file(anchor.path())?;
        // Make new directory entries durable before accepting a reservation.
        File::open(parent)
            .and_then(|dir| dir.sync_all())
            .map_err(|_| LedgerError::Unavailable)?;
        if file.metadata().map_err(|_| LedgerError::Unavailable)?.len() > quota {
            return Err(LedgerError::Full);
        }
        file.seek(SeekFrom::Start(0))
            .map_err(|_| LedgerError::Unavailable)?;
        let mut bytes = Vec::new();
        (&mut file)
            .take(quota + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| LedgerError::Unavailable)?;
        if bytes.len() as u64 > quota {
            return Err(LedgerError::Full);
        }
        let mut ledger = Self {
            _directory: anchor,
            _lock: lock,
            file,
            quota,
            sequence: 0,
            chain: "0".repeat(64),
            entries: BTreeMap::new(),
            poisoned: false,
        };
        ledger.replay(&bytes)?;
        let parent = ledger
            ._directory
            .path()
            .parent()
            .ok_or(LedgerError::Unavailable)?;
        let head = read_head(parent, bytes.is_empty())?;
        if head.sequence != ledger.sequence || head.chain != ledger.chain {
            return Err(LedgerError::Corrupt);
        }
        let pending: Vec<_> = ledger
            .entries
            .values()
            .filter(|entry| entry.state == OperationState::Submitted)
            .cloned()
            .collect();
        for entry in pending {
            ledger.append_transition(&entry, OperationState::OutcomeUnknown)?;
        }
        Ok(ledger)
    }

    fn replay(&mut self, bytes: &[u8]) -> Result<(), LedgerError> {
        if bytes.is_empty() {
            return Ok(());
        }
        let contents = bytes.strip_suffix(b"\n").ok_or(LedgerError::Corrupt)?;
        let mut lines = contents.split(|byte| *byte == b'\n');
        let first = lines.next().ok_or(LedgerError::Corrupt)?;
        if first.is_empty() || first.len() > MAX_RECORD {
            return Err(LedgerError::Corrupt);
        }
        let mut ids = BTreeSet::new();
        if let Ok(checkpoint) = serde_json::from_slice::<CheckpointRecord>(first) {
            self.replay_checkpoint(checkpoint, &mut lines, &mut ids, bytes.len())?;
        } else {
            self.replay_record(first, &mut ids)?;
        }
        for line in lines {
            self.replay_record(line, &mut ids)?;
        }
        Ok(())
    }

    fn valid_payload(payload: &Payload) -> bool {
        payload.sequence > 0
            && payload.at_ms >= 0
            && valid_hash(&payload.previous)
            && valid_hash(&payload.key_hash)
            && valid_hash(&payload.subject_hash)
            && valid_hash(&payload.scope_hash)
            && valid_hash(&payload.generation_hash)
            && valid_hash(&payload.request_hash)
    }

    fn replay_checkpoint<'a>(
        &mut self,
        record: CheckpointRecord,
        lines: &mut impl Iterator<Item = &'a [u8]>,
        ids: &mut BTreeSet<String>,
        total_bytes: usize,
    ) -> Result<(), LedgerError> {
        let checkpoint = record.checkpoint;
        if checkpoint.previous_sequence == 0
            || checkpoint.count == 0
            || !valid_hash(&checkpoint.previous_chain)
            || !valid_hash(&checkpoint.entries_digest)
            || !valid_hash(&record.checksum)
            || checksum(&checkpoint)? != record.checksum
            || checkpoint.count > total_bytes as u64
        {
            return Err(LedgerError::Corrupt);
        }
        let mut digest = Sha256::new();
        let mut sequences = BTreeSet::new();
        for _ in 0..checkpoint.count {
            let line = lines.next().ok_or(LedgerError::Corrupt)?;
            if line.is_empty() || line.len() > MAX_RECORD {
                return Err(LedgerError::Corrupt);
            }
            digest.update(line);
            digest.update(b"\n");
            let snapshot: SnapshotRecord =
                serde_json::from_slice(line).map_err(|_| LedgerError::Corrupt)?;
            let payload = snapshot.snapshot;
            if !Self::valid_payload(&payload)
                || payload.sequence > checkpoint.previous_sequence
                || !sequences.insert(payload.sequence)
                || !ids.insert(payload.operation_id.as_str().to_owned())
                || self.entries.contains_key(&payload.key_hash)
            {
                return Err(LedgerError::Corrupt);
            }
            self.entries.insert(payload.key_hash.clone(), payload);
        }
        if hex::encode(digest.finalize()) != checkpoint.entries_digest {
            return Err(LedgerError::Corrupt);
        }
        self.sequence = checkpoint.previous_sequence;
        self.chain = checkpoint.previous_chain;
        Ok(())
    }

    fn replay_record(
        &mut self,
        line: &[u8],
        ids: &mut BTreeSet<String>,
    ) -> Result<(), LedgerError> {
        if line.is_empty() || line.len() > MAX_RECORD {
            return Err(LedgerError::Corrupt);
        }
        let record: Record = serde_json::from_slice(line).map_err(|_| LedgerError::Corrupt)?;
        let payload = &record.payload;
        if !Self::valid_payload(payload)
            || payload.sequence != self.sequence.checked_add(1).ok_or(LedgerError::Corrupt)?
            || payload.previous != self.chain
            || !valid_hash(&record.checksum)
            || checksum(payload)? != record.checksum
        {
            return Err(LedgerError::Corrupt);
        }
        if let Some(previous) = self.entries.get(&payload.key_hash) {
            if previous.subject_hash != payload.subject_hash
                || previous.scope_hash != payload.scope_hash
                || previous.generation_hash != payload.generation_hash
                || previous.request_hash != payload.request_hash
                || previous.operation_id != payload.operation_id
                || !allowed(previous.state, payload.state)
            {
                return Err(LedgerError::Corrupt);
            }
        } else if payload.state != OperationState::Prepared
            || !ids.insert(payload.operation_id.as_str().to_owned())
        {
            return Err(LedgerError::Corrupt);
        }
        self.sequence = payload.sequence;
        self.chain = record.checksum;
        self.entries
            .insert(payload.key_hash.clone(), record.payload);
        Ok(())
    }

    /// Atomically replace history with a verified snapshot while preserving the
    /// sequence, all keys and all terminal or uncertain outcomes. No expiry is
    /// implemented: a compacted key cannot be reused.
    pub fn compact(&mut self) -> Result<bool, LedgerError> {
        if self.poisoned {
            return Err(LedgerError::Unavailable);
        }
        if self.entries.is_empty() {
            return Ok(false);
        }
        let mut snapshots = Vec::new();
        let mut digest = Sha256::new();
        for entry in self.entries.values() {
            let mut line = serde_json::to_vec(&SnapshotRecord {
                snapshot: entry.clone(),
            })
            .map_err(|_| LedgerError::Unavailable)?;
            if line.len() > MAX_RECORD {
                return Err(LedgerError::Full);
            }
            line.push(b'\n');
            let next = snapshots
                .len()
                .checked_add(line.len())
                .ok_or(LedgerError::Full)?;
            if next as u64 > self.quota {
                return Err(LedgerError::Full);
            }
            digest.update(&line);
            snapshots.extend_from_slice(&line);
        }
        let checkpoint = Checkpoint {
            previous_sequence: self.sequence,
            previous_chain: self.chain.clone(),
            count: self.entries.len() as u64,
            entries_digest: hex::encode(digest.finalize()),
        };
        let checksum = checksum(&checkpoint)?;
        let mut header = serde_json::to_vec(&CheckpointRecord {
            checkpoint,
            checksum,
        })
        .map_err(|_| LedgerError::Unavailable)?;
        if header.len() > MAX_RECORD {
            return Err(LedgerError::Full);
        }
        header.push(b'\n');
        let size = header
            .len()
            .checked_add(snapshots.len())
            .ok_or(LedgerError::Full)? as u64;
        if size > self.quota {
            return Err(LedgerError::Full);
        }
        if size
            >= self
                .file
                .metadata()
                .map_err(|_| LedgerError::Unavailable)?
                .len()
        {
            return Ok(false);
        }
        let parent = self
            ._directory
            .path()
            .parent()
            .ok_or(LedgerError::Unavailable)?;
        let mut temporary = create_temp(parent)?;
        temporary
            .file
            .write_all(&header)
            .and_then(|()| temporary.file.write_all(&snapshots))
            .and_then(|()| temporary.file.sync_all())
            .map_err(|_| LedgerError::Unavailable)?;
        let replacement = temporary
            .file
            .try_clone()
            .map_err(|_| LedgerError::Unavailable)?;
        std::fs::rename(&temporary.path, self._directory.path())
            .map_err(|_| LedgerError::Unavailable)?;
        temporary.remove = false;
        self.file = replacement;
        if sync_directory(parent).is_err() {
            self.poisoned = true;
            return Err(LedgerError::Unavailable);
        }
        Ok(true)
    }

    fn append(&mut self, mut payload: Payload) -> Result<(), LedgerError> {
        if self.poisoned {
            return Err(LedgerError::Unavailable);
        }
        payload.sequence = self.sequence.checked_add(1).ok_or(LedgerError::Full)?;
        payload.previous = self.chain.clone();
        payload.at_ms = chrono::Utc::now().timestamp_millis();
        if payload.at_ms < 0 {
            return Err(LedgerError::Unavailable);
        }
        let checksum = checksum(&payload)?;
        let record = Record { payload, checksum };
        let mut line = serde_json::to_vec(&record).map_err(|_| LedgerError::Unavailable)?;
        if line.len() > MAX_RECORD {
            return Err(LedgerError::Full);
        }
        line.push(b'\n');
        let current = self
            .file
            .metadata()
            .map_err(|_| LedgerError::Unavailable)?
            .len();
        if current
            .checked_add(line.len() as u64)
            .is_none_or(|length| length > self.quota)
        {
            return Err(LedgerError::Full);
        }
        if self
            .file
            .write_all(&line)
            .and_then(|()| self.file.sync_data())
            .is_err()
        {
            self.poisoned = true;
            return Err(LedgerError::Unavailable);
        }
        let parent = self
            ._directory
            .path()
            .parent()
            .ok_or(LedgerError::Unavailable)?;
        if write_head(parent, record.payload.sequence, &record.checksum).is_err() {
            self.poisoned = true;
            return Err(LedgerError::Unavailable);
        }
        self.sequence = record.payload.sequence;
        self.chain = record.checksum;
        self.entries
            .insert(record.payload.key_hash.clone(), record.payload);
        Ok(())
    }

    fn append_transition(
        &mut self,
        entry: &Payload,
        state: OperationState,
    ) -> Result<(), LedgerError> {
        if !allowed(entry.state, state) {
            return Err(LedgerError::InvalidTransition);
        }
        let mut next = entry.clone();
        next.state = state;
        self.append(next)
    }

    /// Reserve a key before dispatch. `request_digest` must be computed by the
    /// trusted caller over canonical, validated parameters and preconditions.
    pub fn reserve(
        &mut self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        key: &OpaqueId,
        request_digest: [u8; 32],
    ) -> Result<Reservation, LedgerError> {
        if self.poisoned {
            return Err(LedgerError::Unavailable);
        }
        let subject_hash = hash_parts(&[b"subject", subject.as_str().as_bytes()]);
        let scope_hash = hash_parts(&[b"scope", scope.as_str().as_bytes()]);
        let generation_hash = hash_parts(&[b"generation", generation.as_str().as_bytes()]);
        let key_hash = hash_parts(&[
            b"key",
            subject.as_str().as_bytes(),
            scope.as_str().as_bytes(),
            key.as_str().as_bytes(),
        ]);
        let request_hash = hex::encode(request_digest);
        if let Some(existing) = self.entries.get(&key_hash) {
            if existing.request_hash != request_hash || existing.generation_hash != generation_hash
            {
                return Err(LedgerError::Conflict);
            }
            return Ok(Reservation {
                operation: Operation {
                    id: existing.operation_id.clone(),
                    state: existing.state,
                },
                created: false,
            });
        }
        if self.entries.values().any(|entry| {
            entry.scope_hash == scope_hash
                && matches!(
                    entry.state,
                    OperationState::Submitted | OperationState::OutcomeUnknown
                )
        }) {
            return Err(LedgerError::ScopeBlocked);
        }
        let mut id = None;
        for _ in 0..4 {
            let mut random = [0_u8; 16];
            getrandom::fill(&mut random).map_err(|_| LedgerError::Unavailable)?;
            let candidate =
                OpaqueId::new(hex::encode(random)).map_err(|_| LedgerError::Unavailable)?;
            if !self
                .entries
                .values()
                .any(|entry| entry.operation_id == candidate)
            {
                id = Some(candidate);
                break;
            }
        }
        let id = id.ok_or(LedgerError::Unavailable)?;
        self.append(Payload {
            sequence: 0,
            key_hash,
            subject_hash,
            scope_hash,
            generation_hash,
            request_hash,
            operation_id: id.clone(),
            state: OperationState::Prepared,
            at_ms: 0,
            previous: String::new(),
        })?;
        Ok(Reservation {
            operation: Operation {
                id,
                state: OperationState::Prepared,
            },
            created: true,
        })
    }

    fn authorized(
        &self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
    ) -> Result<Payload, LedgerError> {
        if self.poisoned {
            return Err(LedgerError::Unavailable);
        }
        let subject_hash = hash_parts(&[b"subject", subject.as_str().as_bytes()]);
        let scope_hash = hash_parts(&[b"scope", scope.as_str().as_bytes()]);
        let generation_hash = hash_parts(&[b"generation", generation.as_str().as_bytes()]);
        self.entries
            .values()
            .find(|entry| {
                entry.operation_id == *id
                    && entry.subject_hash == subject_hash
                    && entry.scope_hash == scope_hash
                    && entry.generation_hash == generation_hash
            })
            .cloned()
            .ok_or(LedgerError::NotFound)
    }

    pub fn get(
        &self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
    ) -> Result<Operation, LedgerError> {
        let entry = self.authorized(subject, scope, generation, id)?;
        Ok(Operation {
            id: entry.operation_id,
            state: entry.state,
        })
    }

    /// Persist dispatch before the caller sends anything to a worker or owner.
    pub fn mark_submitted(
        &mut self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
    ) -> Result<(), LedgerError> {
        let entry = self.authorized(subject, scope, generation, id)?;
        if self.entries.values().any(|other| {
            other.scope_hash == entry.scope_hash
                && other.operation_id != entry.operation_id
                && matches!(
                    other.state,
                    OperationState::Submitted | OperationState::OutcomeUnknown
                )
        }) {
            return Err(LedgerError::ScopeBlocked);
        }
        self.append_transition(&entry, OperationState::Submitted)
    }

    /// Record an uncertain effect without retrying it.
    pub fn mark_outcome_unknown(
        &mut self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
    ) -> Result<(), LedgerError> {
        let entry = self.authorized(subject, scope, generation, id)?;
        self.append_transition(&entry, OperationState::OutcomeUnknown)
    }

    /// `succeeded` must represent a confirmed outcome, never a timeout.
    pub fn finish(
        &mut self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
        succeeded: bool,
    ) -> Result<(), LedgerError> {
        let entry = self.authorized(subject, scope, generation, id)?;
        self.append_transition(
            &entry,
            if succeeded {
                OperationState::Succeeded
            } else {
                OperationState::Failed
            },
        )
    }

    /// Cancellation is only supported before dispatch.
    pub fn cancel(
        &mut self,
        subject: &OpaqueId,
        scope: &OpaqueId,
        generation: &OpaqueId,
        id: &OpaqueId,
    ) -> Result<(), LedgerError> {
        let entry = self.authorized(subject, scope, generation, id)?;
        self.append_transition(&entry, OperationState::Cancelled)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_descriptor_copied_by_a_spawning_process_does_not_keep_the_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("operations.lock");
        let lock = DirectoryLock::acquire(open_file(&path).unwrap()).unwrap();
        let copy = lock.0.try_clone().unwrap();
        let next = || DirectoryLock::acquire(open_file(&path).unwrap());
        assert!(matches!(next(), Err(LedgerError::Locked)));
        drop(lock);
        assert!(next().is_ok());
        drop(copy);
    }
}
