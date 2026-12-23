//! Read only committed evidence. A comparison never invokes the simulator.
use super::{err, manifest, Candidate, History, Phase, HISTORY};
use serde_json::{json, Value};
use std::path::Path;

const SCHEMA: &str = "lab-view/v1";

pub(super) fn read(root: &Path, id: Option<&str>, against: Option<&str>) -> Result<Value, String> {
    let guard = manifest(root)?;
    guard.lock_shared().map_err(err)?;
    if !root.join(HISTORY).try_exists().map_err(err)? {
        return if id.is_none() {
            Ok(json!({"schema":SCHEMA,"experiments":[]}))
        } else {
            Err("unknown experiment".into())
        };
    }
    let history = History::open(root)?;
    let Some(id) = id else {
        let mut rows: Vec<_> = history.candidates.iter().collect();
        rows.sort_by_key(|(_, entry)| std::cmp::Reverse(entry.updated_at));
        let experiments = rows
            .into_iter()
            .map(|(key, entry)| history.summary(key, entry))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(json!({"schema":SCHEMA,"experiments":experiments}));
    };
    let get = |key: &str| history.candidates.get(key).ok_or("unknown experiment");
    let left = get(id)?;
    let Some(other) = against else {
        return Ok(
            json!({"schema":SCHEMA,"experiment":history.summary(id,left)?,
            "spec":left.spec,"validation":left.validation,"holdout":left.holdout}),
        );
    };
    if id == other {
        return Err("select two different experiments".into());
    }
    let right = get(other)?;
    let reasons = incompatible(left, right);
    // Only the predeclared validation windows are comparable. A finalist's
    // holdout can be viewed separately but never becomes a selection score.
    let side = |key: &str, c: &Candidate| -> Result<Value, String> {
        let windows: Vec<_> = c
            .validation
            .as_ref()
            .and_then(|v| v.get("windows"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter(|w| w.get("stage").and_then(Value::as_str) == Some("validation"))
            .collect();
        Ok(json!({"experiment":history.summary(key,c)?,"windows":windows}))
    };
    Ok(
        json!({"schema":SCHEMA,"compatible":reasons.is_empty(),"differences":reasons,
        "left":side(id,left)?,"right":side(other,right)?}),
    )
}

impl History {
    fn summary(&self, id: &str, candidate: &Candidate) -> Result<Value, String> {
        let phase = candidate.phase;
        let reason = if candidate.plan.id()? != id {
            Some("engine changed".to_owned())
        } else {
            self.admit(&candidate.plan, id).err()
        };
        let action = match phase {
            Phase::Locked => Some("validate"),
            Phase::Validated => Some("freeze"),
            Phase::Frozen => Some("holdout"),
            _ => None,
        }
        .filter(|_| reason.is_none());
        let spec = &candidate.spec;
        Ok(
            json!({"id":id,"phase":phase,"updated_at":candidate.updated_at,"attempts":candidate.attempts,
            "locked":true,"next_action":action,"blocked_reason":reason,
            "holdout_disclosed":matches!(phase,Phase::Disclosed|Phase::Qualified|Phase::Rejected),
            "lab_qualified":phase==Phase::Qualified,"paper_qualified":false,
            "engine":spec.get("engine"),"market":spec.pointer("/plan/training/risk/market"),
            "profile":spec.pointer("/plan/training/profile"),"strategy":spec.pointer("/plan/training/strategy_id"),
            "dataset_sha256":spec.pointer("/plan/training/dataset_sha256")}),
        )
    }
}

fn incompatible(left: &Candidate, right: &Candidate) -> Vec<String> {
    // Compare every frozen condition, including future schema additions.
    // Only strategy choices can differ under the same test protocol.
    fn walk(path: &str, a: &Value, b: &Value, changes: &mut Vec<String>) {
        if a == b
            || matches!(
                path,
                "/strategy_content"
                    | "/descriptor"
                    | "/plan/training/strategy_id"
                    | "/plan/training/strategy"
                    | "/plan/training/requires"
            )
        {
            return;
        }
        if let (Some(x), Some(y)) = (a.as_object(), b.as_object()) {
            for key in x.keys().chain(y.keys().filter(|k| !x.contains_key(*k))) {
                let field = format!("{path}/{key}");
                match (x.get(key), y.get(key)) {
                    (Some(l), Some(r)) => walk(&field, l, r, changes),
                    _ => changes.push(field),
                }
            }
        } else {
            changes.push(path.into())
        }
    }
    let mut changes = vec![];
    walk("", &left.spec, &right.spec, &mut changes);
    for (name, c) in [("left", left), ("right", right)] {
        if c.validation
            .as_ref()
            .and_then(|v| v.get("windows"))
            .is_none()
        {
            changes.push(format!("/{name}/missing_validation"));
        }
    }
    changes
}
