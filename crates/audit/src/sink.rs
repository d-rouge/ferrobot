//! Sink abstraction and an in-memory implementation for tests and adapters.

use std::collections::BTreeMap;

use crate::{AuditError, AuditRecord};

/// Destination for validated audit records.
pub trait AuditSink {
    fn append(&mut self, record: AuditRecord) -> Result<(), AuditError>;
}

/// Ordered in-memory sink. Retrying the same record id with identical content
/// is idempotent; conflicting content or a duplicate sequence is rejected.
#[derive(Debug, Clone, Default)]
pub struct MemorySink {
    records: Vec<AuditRecord>,
    by_id: BTreeMap<String, usize>,
    max_records: Option<usize>,
}

impl MemorySink {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_limit(max_records: usize) -> Result<Self, AuditError> {
        if max_records == 0 {
            return Err(AuditError::new("memory sink limit must be positive"));
        }
        Ok(Self {
            max_records: Some(max_records),
            ..Self::default()
        })
    }

    pub fn records(&self) -> &[AuditRecord] {
        &self.records
    }

    pub fn into_records(self) -> Vec<AuditRecord> {
        self.records
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn clear(&mut self) {
        self.records.clear();
        self.by_id.clear();
    }
}

impl AuditSink for MemorySink {
    fn append(&mut self, record: AuditRecord) -> Result<(), AuditError> {
        record.validate()?;
        if let Some(&index) = self.by_id.get(&record.envelope.record_id) {
            let existing = self
                .records
                .get(index)
                .ok_or_else(|| AuditError::new("memory sink index is corrupt"))?;
            if existing == &record {
                return Ok(());
            }
            return Err(AuditError::new(
                "conflicting audit record with the same record_id",
            ));
        }
        if self.records.iter().any(|existing| {
            existing.envelope.scope == record.envelope.scope
                && existing.envelope.seq == record.envelope.seq
        }) {
            return Err(AuditError::new(
                "duplicate audit sequence for the same scope",
            ));
        }
        if self
            .max_records
            .is_some_and(|limit| self.records.len() >= limit)
        {
            return Err(AuditError::new("memory sink is full"));
        }
        let index = self.records.len();
        self.by_id.insert(record.envelope.record_id.clone(), index);
        self.records.push(record);
        Ok(())
    }
}
