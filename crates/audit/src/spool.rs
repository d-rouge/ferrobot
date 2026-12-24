//! Bounded durable NDJSON spool for audit records.
//!
//! The spool is append-only and bounded by both record count and bytes. It
//! persists saturation information in a sidecar state file so a restart after
//! overflow returns one `AuditGapRecord` on the first useful recovery.

use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::{AuditError, AuditGapRecord, AuditRecord, AuditSink, MAX_RECORD_BYTES};

const STATE_LIMIT: u64 = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpoolConfig {
    pub max_records: usize,
    pub max_bytes: u64,
}

impl SpoolConfig {
    pub fn new(max_records: usize, max_bytes: u64) -> Result<Self, AuditError> {
        if max_records == 0 || max_bytes == 0 {
            return Err(AuditError::new("spool limits must be positive"));
        }
        Ok(Self {
            max_records,
            max_bytes,
        })
    }

    pub fn validate(&self) -> Result<(), AuditError> {
        if self.max_records == 0 || self.max_bytes == 0 {
            return Err(AuditError::new("spool limits must be positive"));
        }
        Ok(())
    }
}

impl Default for SpoolConfig {
    fn default() -> Self {
        Self {
            max_records: 10_000,
            max_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SpoolState {
    #[serde(default)]
    saturated: bool,
    #[serde(default)]
    gap_from_ms: Option<i64>,
    #[serde(default)]
    gap_last_ms: Option<i64>,
    #[serde(default)]
    dropped_records: u64,
    #[serde(default)]
    last_confirmed_seq: Option<u64>,
    #[serde(default)]
    last_confirmed_record_id: Option<String>,
}

impl SpoolState {
    fn validate(&self) -> Result<(), AuditError> {
        if self.gap_from_ms.is_some_and(|value| value < 0)
            || self.gap_last_ms.is_some_and(|value| value < 0)
            || matches!((self.gap_from_ms, self.gap_last_ms), (Some(from), Some(last)) if last < from)
        {
            return Err(AuditError::new("invalid spool gap state"));
        }
        if self
            .last_confirmed_record_id
            .as_deref()
            .is_some_and(|id| id.is_empty() || id.len() > 256)
        {
            return Err(AuditError::new("invalid spool last confirmed record id"));
        }
        Ok(())
    }
}

/// A bounded, durable NDJSON spool at `path`, with state at `path.state`.
#[derive(Debug, Clone)]
pub struct AuditSpool {
    path: PathBuf,
    state_path: PathBuf,
    config: SpoolConfig,
    records_count: usize,
    bytes: u64,
    state: SpoolState,
    last_record: Option<(u64, String, i64)>,
}

fn state_path(path: &Path) -> Result<PathBuf, AuditError> {
    let name = path
        .file_name()
        .ok_or_else(|| AuditError::new("spool path has no file name"))?;
    let mut state_name = name.to_os_string();
    state_name.push(".state");
    Ok(path.with_file_name(state_name))
}

fn read_state(path: &Path) -> Result<SpoolState, AuditError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SpoolState::default())
        }
        Err(error) => return Err(AuditError::new(format!("open spool state: {error}"))),
    };
    let mut bytes = Vec::new();
    file.take(STATE_LIMIT + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| AuditError::new(format!("read spool state: {error}")))?;
    if bytes.len() as u64 > STATE_LIMIT {
        return Err(AuditError::new("spool state is too large"));
    }
    let state: SpoolState = serde_json::from_slice(&bytes)
        .map_err(|_| AuditError::new("malformed spool state JSON"))?;
    state.validate()?;
    Ok(state)
}

fn write_state(path: &Path, state: &SpoolState) -> Result<(), AuditError> {
    let bytes = serde_json::to_vec(state).map_err(|_| AuditError::new("encode spool state"))?;
    let mut temp_name = path
        .file_name()
        .ok_or_else(|| AuditError::new("spool state path has no file name"))?
        .to_os_string();
    temp_name.push(".tmp");
    let temp = path.with_file_name(temp_name);
    {
        let file = File::create(&temp)
            .map_err(|error| AuditError::new(format!("create spool state temp: {error}")))?;
        let mut writer = BufWriter::new(file);
        writer
            .write_all(&bytes)
            .map_err(|error| AuditError::new(format!("write spool state: {error}")))?;
        writer
            .flush()
            .map_err(|error| AuditError::new(format!("flush spool state: {error}")))?;
        writer
            .get_ref()
            .sync_data()
            .map_err(|error| AuditError::new(format!("sync spool state: {error}")))?;
    }
    fs::rename(&temp, path)
        .map_err(|error| AuditError::new(format!("replace spool state: {error}")))
}

fn read_records(path: &Path) -> Result<Vec<AuditRecord>, AuditError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(AuditError::new(format!("open spool: {error}"))),
    };
    let mut reader = BufReader::new(file);
    let mut records = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader
            .by_ref()
            .take((MAX_RECORD_BYTES + 2) as u64)
            .read_until(b'\n', &mut line)
            .map_err(|error| AuditError::new(format!("read spool: {error}")))?;
        if read == 0 {
            break;
        }
        if line.len() > MAX_RECORD_BYTES + 1 {
            return Err(AuditError::new("oversized spool record"));
        }
        let text = std::str::from_utf8(&line)
            .map_err(|_| AuditError::new("spool record is not valid UTF-8"))?;
        if text.trim_end_matches(['\r', '\n']).is_empty() {
            continue;
        }
        records.push(AuditRecord::from_json_line(text)?);
    }
    Ok(records)
}

impl AuditSpool {
    pub fn open(path: impl AsRef<Path>, config: SpoolConfig) -> Result<Self, AuditError> {
        config.validate()?;
        let path = path.as_ref().to_path_buf();
        if path.file_name().is_none() {
            return Err(AuditError::new("spool path has no file name"));
        }
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)
                    .map_err(|error| AuditError::new(format!("create spool directory: {error}")))?;
            }
        }
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(|error| AuditError::new(format!("open spool: {error}")))?;
        let state_path = state_path(&path)?;
        let state = read_state(&state_path)?;
        let records = read_records(&path)?;
        let bytes = fs::metadata(&path)
            .map_err(|error| AuditError::new(format!("stat spool: {error}")))?
            .len();
        if bytes > config.max_bytes {
            return Err(AuditError::new("spool exceeds configured byte limit"));
        }
        let last_record = records.last().map(|record| {
            (
                record.envelope.seq,
                record.envelope.record_id.clone(),
                record.envelope.recorded_at_ms,
            )
        });
        Ok(Self {
            path,
            state_path,
            config,
            records_count: records.len(),
            bytes,
            state,
            last_record,
        })
    }

    pub fn config(&self) -> SpoolConfig {
        self.config
    }

    pub fn len(&self) -> usize {
        self.records_count
    }

    pub fn is_empty(&self) -> bool {
        self.records_count == 0
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn is_saturated(&self) -> bool {
        self.state.saturated
    }

    /// Append one validated record. If the spool is full the record is not
    /// written and the saturated interval is persisted for recovery.
    pub fn push(&mut self, record: AuditRecord) -> Result<(), AuditError> {
        let line = record.to_json_line()?;
        let line_len = u64::try_from(line.len())
            .map_err(|_| AuditError::new("spool record length overflow"))?;
        let next_bytes = self
            .bytes
            .checked_add(line_len)
            .ok_or_else(|| AuditError::new("spool byte count overflow"))?;
        if self.records_count >= self.config.max_records || next_bytes > self.config.max_bytes {
            self.mark_saturated(&record)?;
            return Err(AuditError::new("audit spool is full"));
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|error| AuditError::new(format!("open spool for append: {error}")))?;
        file.write_all(line.as_bytes())
            .map_err(|error| AuditError::new(format!("append spool record: {error}")))?;
        file.sync_data()
            .map_err(|error| AuditError::new(format!("sync spool record: {error}")))?;
        self.records_count += 1;
        self.bytes = next_bytes;
        let maybe_last = (
            record.envelope.seq,
            record.envelope.record_id.clone(),
            record.envelope.recorded_at_ms,
        );
        self.last_record = Some(maybe_last);
        Ok(())
    }

    fn mark_saturated(&mut self, record: &AuditRecord) -> Result<(), AuditError> {
        let recorded_at = record.envelope.recorded_at_ms;
        self.state.saturated = true;
        self.state.gap_from_ms = Some(
            self.state
                .gap_from_ms
                .map_or(recorded_at, |existing| existing.min(recorded_at)),
        );
        self.state.gap_last_ms = Some(
            self.state
                .gap_last_ms
                .map_or(recorded_at, |existing| existing.max(recorded_at)),
        );
        self.state.dropped_records = self.state.dropped_records.saturating_add(1);
        if self.state.last_confirmed_seq.is_none() {
            if let Some((seq, id, _)) = &self.last_record {
                self.state.last_confirmed_seq = Some(*seq);
                self.state.last_confirmed_record_id = Some(id.clone());
            }
        }
        write_state(&self.state_path, &self.state)
    }

    /// Return the uncertain interval once after saturation, including after a
    /// restart, and clear the persistent marker.
    pub fn take_recovery_gap(
        &mut self,
        restored_at_ms: i64,
    ) -> Result<Option<AuditGapRecord>, AuditError> {
        if restored_at_ms < 0 {
            return Err(AuditError::new("negative recovery timestamp"));
        }
        if !self.state.saturated && self.state.gap_from_ms.is_none() {
            return Ok(None);
        }
        let from_ms = self
            .state
            .gap_from_ms
            .or(self.state.gap_last_ms)
            .unwrap_or(restored_at_ms);
        if restored_at_ms < from_ms {
            return Err(AuditError::new(
                "recovery timestamp precedes the saturated interval",
            ));
        }
        let gap = AuditGapRecord {
            from_ms,
            to_ms: restored_at_ms,
            reason: "spool_saturated".to_string(),
            dropped_records: self.state.dropped_records,
            last_confirmed_seq: self.state.last_confirmed_seq,
            last_confirmed_record_id: self.state.last_confirmed_record_id.clone(),
        };
        self.state.saturated = false;
        self.state.gap_from_ms = None;
        self.state.gap_last_ms = None;
        self.state.dropped_records = 0;
        write_state(&self.state_path, &self.state)?;
        Ok(Some(gap))
    }

    pub fn read_all(&self) -> Result<Vec<AuditRecord>, AuditError> {
        read_records(&self.path)
    }

    /// Remove the persisted spool records after a successful transfer.
    pub fn clear(&mut self) -> Result<(), AuditError> {
        let file = File::create(&self.path)
            .map_err(|error| AuditError::new(format!("truncate spool: {error}")))?;
        file.sync_data()
            .map_err(|error| AuditError::new(format!("sync spool truncate: {error}")))?;
        self.records_count = 0;
        self.bytes = 0;
        Ok(())
    }
}

impl AuditSink for AuditSpool {
    fn append(&mut self, record: AuditRecord) -> Result<(), AuditError> {
        self.push(record)
    }
}
