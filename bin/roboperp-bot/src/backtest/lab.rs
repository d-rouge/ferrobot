//! Project-local lab. Hold the manifest lock across admission, replay and
//! durable recording so concurrent commands cannot both consume a holdout.
mod plan;
mod views;
use super::{digest, line};
use market_data::dataset::Range;
use plan::Plan;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
};

const HISTORY: &str = ".roboperp-lab.ndjson";
const USAGE: &str = "--mode lab --dataset DIR --action list | lock --config PLAN | validate|freeze|holdout|status|show --id HASH | compare --id HASH --against HASH";

fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn manifest(root: &Path) -> Result<File, String> {
    let path = root.join("manifest.json");
    if !path.symlink_metadata().map_err(err)?.is_file() {
        return Err("expected regular manifest".into());
    }
    File::open(path).map_err(err)
}

pub(super) fn standalone_guard(root: &Path) -> Result<File, String> {
    let guard = manifest(root)?;
    guard.lock_shared().map_err(err)?;
    if root.join(HISTORY).try_exists().map_err(err)? && !History::open(root)?.candidates.is_empty()
    {
        return Err("managed dataset requires a locked lab experiment".into());
    }
    Ok(guard)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Locked,
    Validating,
    Validated,
    Failed,
    Frozen,
    Disclosed,
    Qualified,
    Rejected,
}

struct Candidate {
    spec: Value,
    validation: Option<Value>,
    holdout: Option<Value>,
    updated_at: chrono::DateTime<chrono::Utc>,
    plan: Plan,
    phase: Phase,
    attempts: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    sequence: u64,
    previous: String,
    at: chrono::DateTime<chrono::Utc>,
    action: String,
    id: String,
    phase: Option<Phase>,
    data: Value,
}

struct History {
    file: File,
    sequence: u64,
    previous: String,
    candidates: BTreeMap<String, Candidate>,
}

impl History {
    fn open(root: &Path) -> Result<Self, String> {
        let path = root.join(HISTORY);
        match path.symlink_metadata() {
            Ok(meta) if !meta.is_file() => return Err("expected regular history".into()),
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(err(e)),
            _ => {}
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)
            .map_err(err)?;
        let mut reader = BufReader::new(file.try_clone().map_err(err)?);
        let mut history = Self {
            file,
            sequence: 0,
            previous: String::new(),
            candidates: BTreeMap::new(),
        };
        let mut row = String::new();
        while reader.read_line(&mut row).map_err(err)? != 0 {
            if !row.ends_with('\n') {
                return Err("incomplete lab history".into());
            }
            let mut value: Value = serde_json::from_str(&row).map_err(err)?;
            let checksum = value
                .as_object_mut()
                .and_then(|v| v.remove("checksum"))
                .ok_or("missing history checksum")?;
            let hash = digest(&value)?;
            let record: Record = serde_json::from_value(value).map_err(err)?;
            if checksum != hash
                || record.previous != history.previous
                || record.sequence != history.next()?
            {
                return Err("invalid lab history chain".into());
            }
            history.previous = hash;
            history.sequence = record.sequence;
            history.apply(record)?;
            row.clear();
        }
        Ok(history)
    }

    fn next(&self) -> Result<u64, String> {
        self.sequence
            .checked_add(1)
            .ok_or_else(|| "history exhausted".into())
    }

    fn apply(&mut self, record: Record) -> Result<(), String> {
        if record.phase == Some(Phase::Locked) {
            let spec = record.data;
            if digest(&spec)? != record.id || self.candidates.contains_key(&record.id) {
                return Err("invalid lock record".into());
            }
            let plan =
                serde_json::from_value(spec.get("plan").ok_or("missing locked plan")?.clone())
                    .map_err(err)?;
            self.candidates.insert(
                record.id,
                Candidate {
                    spec,
                    validation: None,
                    holdout: None,
                    updated_at: record.at,
                    plan,
                    phase: Phase::Locked,
                    attempts: 0,
                },
            );
        } else if let Some(phase) = record.phase {
            let entry = self.candidates.get_mut(&record.id).ok_or("missing lock")?;
            if matches!(phase, Phase::Validating | Phase::Disclosed) {
                entry.attempts += 1;
            }
            entry.updated_at = record.at;
            match phase {
                Phase::Validated | Phase::Failed => entry.validation = Some(record.data),
                Phase::Qualified | Phase::Rejected => entry.holdout = Some(record.data),
                _ => {}
            }
            entry.phase = phase;
        }
        Ok(())
    }

    fn append(
        &mut self,
        action: &str,
        id: &str,
        phase: Option<Phase>,
        data: Value,
    ) -> Result<Value, String> {
        let record = Record {
            sequence: self.next()?,
            previous: self.previous.clone(),
            at: chrono::Utc::now(),
            action: action.into(),
            id: id.into(),
            phase,
            data,
        };
        let mut value = serde_json::to_value(&record).map_err(err)?;
        let hash = digest(&value)?;
        let obj = value.as_object_mut().ok_or("invalid record")?;
        obj.insert("checksum".into(), json!(hash));
        let mut bytes = serde_json::to_vec(&value).map_err(err)?;
        bytes.push(b'\n');
        self.file.write_all(&bytes).map_err(err)?;
        self.file.sync_all().map_err(err)?;
        self.previous = hash;
        self.sequence = record.sequence;
        self.apply(record)?;
        Ok(value)
    }

    fn admit(&self, plan: &Plan, id: &str) -> Result<(), String> {
        fn overlap(a: Range, b: Range) -> bool {
            a.start < b.end && b.start < a.end
        }
        for (key, other) in &self.candidates {
            if key == id {
                continue;
            }
            let reserved = other.plan.holdout_range();
            if plan.development().any(|r| overlap(r, reserved))
                || other
                    .plan
                    .development()
                    .any(|r| overlap(r, plan.holdout_range()))
            {
                return Err("development overlaps a protected holdout".into());
            }
            let competing = overlap(reserved, plan.holdout_range());
            // Even a disjoint finalist can leak a reserved period through
            // the indicators initialized during its own warmup.
            if !competing
                && (overlap(reserved, plan.holdout_warmup())
                    || overlap(other.plan.holdout_warmup(), plan.holdout_range()))
            {
                return Err("warmup overlaps a protected holdout".into());
            }
            if competing
                && matches!(
                    other.phase,
                    Phase::Frozen | Phase::Disclosed | Phase::Qualified | Phase::Rejected
                )
            {
                return Err("holdout already reserved or disclosed".into());
            }
        }
        Ok(())
    }

    fn lock(&mut self, root: &Path, bytes: &[u8]) -> Result<Value, String> {
        let mut plan: Plan = serde_json::from_slice(bytes).map_err(err)?;
        plan.check(root)?;
        let id = plan.id()?;
        if self.candidates.contains_key(&id) {
            return Err("experiment already locked".into());
        }
        self.admit(&plan, &id)?;
        self.append("lock", &id, Some(Phase::Locked), plan.specification())
    }

    async fn advance(&mut self, root: &Path, id: &str, action: &str) -> Result<Value, String> {
        let entry = self.candidates.get(id).ok_or("unknown experiment")?;
        let plan = entry.plan.clone();
        let phase = entry.phase;
        let attempt = entry.attempts;
        if action == "status" {
            return Ok(
                json!({"id":id,"phase":phase,"attempts":attempt,"history_records":self.sequence,
                "holdout_disclosed":matches!(phase,Phase::Disclosed|Phase::Qualified|Phase::Rejected),
                "lab_qualified":phase==Phase::Qualified,"paper_qualified":false}),
            );
        }
        if plan.id()? != id {
            return Err("locked experiment or engine changed".into());
        }
        self.admit(&plan, id)?;
        let holdout = match (action, phase) {
            ("validate", Phase::Locked) => false,
            ("freeze", Phase::Validated) => {
                return self.append(
                    action,
                    id,
                    Some(Phase::Frozen),
                    json!({"validation_attempt":attempt}),
                )
            }
            ("holdout", Phase::Frozen) => true,
            _ => return Err(format!("cannot {action} from {phase:?}")),
        };
        // A crash after this fsync still consumes the disclosure. Never stream
        // partial validation results or read a score supplied by the caller.
        self.append(
            action,
            id,
            Some(if holdout {
                Phase::Disclosed
            } else {
                Phase::Validating
            }),
            json!({"attempt":attempt+1}),
        )?;
        let result = plan.evaluate(root, holdout).await;
        let (phase, data) = match result {
            Ok(data) => {
                let passed = data.get("passed") == Some(&Value::Bool(true));
                let next = match (holdout, passed) {
                    (false, true) => Phase::Validated,
                    (false, false) => Phase::Failed,
                    (true, true) => Phase::Qualified,
                    (true, false) => Phase::Rejected,
                };
                (next, data)
            }
            Err(error) => {
                self.append(
                    action,
                    id,
                    Some(if holdout {
                        Phase::Rejected
                    } else {
                        Phase::Failed
                    }),
                    json!({"attempt":attempt+1,"error":"simulation_failed"}),
                )?;
                return Err(error);
            }
        };
        self.append(action, id, Some(phase), data)
    }
}

pub(crate) fn run(args: &[String]) -> Result<(), String> {
    let mut flags = BTreeMap::new();
    let mut it = args.iter().skip(1);
    while let Some(key) = it.next() {
        if !matches!(
            key.as_str(),
            "--mode" | "--dataset" | "--config" | "--action" | "--id" | "--against"
        ) || flags
            .insert(key.as_str(), it.next().ok_or(USAGE)?.as_str())
            .is_some()
        {
            return Err(USAGE.into());
        }
    }
    let get = |key| flags.get(key).copied().ok_or(USAGE);
    let root = Path::new(get("--dataset")?);
    let action = get("--action")?;
    if get("--mode")? != "lab" {
        return Err(USAGE.into());
    }
    if matches!(action, "list" | "show" | "compare") {
        let id = if action == "list" {
            None
        } else {
            Some(get("--id")?)
        };
        let against = if action == "compare" {
            Some(get("--against")?)
        } else {
            None
        };
        if flags.len() != 3 + usize::from(id.is_some()) + usize::from(against.is_some()) {
            return Err(USAGE.into());
        }
        let result = views::read(root, id, against)?;
        return line(&mut io::stdout().lock(), result);
    }
    if flags.len() != 4 {
        return Err(USAGE.into());
    }
    let config = if action == "lock" {
        let config = get("--config")?;
        Some(if config == "-" {
            let mut bytes = Vec::new();
            io::stdin().read_to_end(&mut bytes).map_err(err)?;
            bytes
        } else {
            fs::read(config).map_err(err)?
        })
    } else {
        let id = get("--id")?;
        if !matches!(action, "validate" | "freeze" | "holdout" | "status")
            || id.len() != 64
            || !id.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(USAGE.into());
        }
        None
    };
    let guard = manifest(root)?;
    guard.lock().map_err(err)?;
    if config.is_none() && !root.join(HISTORY).try_exists().map_err(err)? {
        return Err("unknown experiment".into());
    }
    let mut history = History::open(root)?;
    let before = history.sequence;
    let (result, key) = if let Some(bytes) = config {
        (
            history.lock(root, &bytes),
            format!("{:x}", Sha256::digest(&bytes)),
        )
    } else {
        let id = get("--id")?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .map_err(err)?;
        (
            runtime.block_on(history.advance(root, id, action)),
            id.to_owned(),
        )
    };
    match result {
        Ok(record) => line(&mut io::stdout().lock(), record),
        Err(error) => {
            // Invalid input may contain secrets. Keep its fingerprint only.
            if history.sequence == before && action != "status" {
                let reason = if action == "lock" {
                    "rejected_configuration"
                } else {
                    "invalid_transition"
                };
                history.append(action, &key, None, json!({"denied":true,"reason":reason}))?;
            }
            Err(error)
        }
    }
}
