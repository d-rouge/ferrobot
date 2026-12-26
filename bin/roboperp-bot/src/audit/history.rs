//! Compare only full UTC days in the same scope. Never copy a previous
//! bundle's history into a new one.
use super::{dec_from_value, parse_day};
use domain::Decimal;
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::Path};

fn mean_slippage(bundle: &Value) -> Option<Decimal> {
    let from = bundle.pointer("/window/from")?.as_i64()?;
    let to = bundle.pointer("/window/to")?.as_i64()?;
    let mut total = Decimal::ZERO;
    let mut count = 0u64;
    for trade in bundle.get("trades")?.as_array()? {
        if (from..to).contains(&trade.get("opened_at")?.as_i64()?) {
            let bps = dec_from_value(trade.pointer("/entry/slippage_bps")?).ok()?;
            total = total.checked_add(bps)?;
            count += 1;
        }
    }
    if count != bundle.pointer("/overview/trades/opened")?.as_u64()? {
        return None;
    }
    total.checked_div(Decimal::from(count))
}

fn metrics(bundle: &Value) -> Value {
    let counts = |path| {
        bundle
            .pointer(path)
            .and_then(Value::as_object)
            .filter(|m| m.values().all(|v| v.is_u64()))
    };
    let recorded = bundle
        .pointer("/operations/status")
        .and_then(Value::as_str)
        .is_some_and(|s| matches!(s, "available" | "partial"));
    json!({
        "day_pnl":bundle.pointer("/overview/day_pnl").and_then(|v|dec_from_value(v).ok()),
        "mean_entry_slippage_bps":mean_slippage(bundle),
        "blocked_by_reason":counts("/overview/signals/blocked_by_reason"),
        "incidents_by_class":recorded.then(||counts("/operations/incidents_by_class")),
        "log_complete":bundle.pointer("/completeness/audit_log/complete").and_then(Value::as_bool),
    })
}

fn delta(current: &Value, prior: &Value, key: &str) -> Option<Decimal> {
    dec_from_value(current.get(key)?)
        .ok()?
        .checked_sub(dec_from_value(prior.get(key)?).ok()?)
}

pub(super) fn compare(bundle: &Value, root: &Path) -> Value {
    let current = metrics(bundle);
    let mut days = BTreeMap::new();
    let mut unreadable = 0usize;
    let Some(from) = bundle.pointer("/window/from").and_then(Value::as_i64) else {
        return json!({"available":false,"reason":"invalid_window"});
    };
    if bundle
        .get("market")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return json!({"available":false,"current":current,"days":[],"reason":"unknown_market"});
    }
    let full_day = bundle
        .get("calendar_day_utc")
        .and_then(Value::as_str)
        .and_then(|s| parse_day(s).ok())
        .is_some_and(|(a, b)| {
            a == from && Some(b) == bundle.pointer("/window/to").and_then(Value::as_i64)
        });
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) => {
            return json!({"available":false,"current":current,"days":[],"reason":if error.kind()==std::io::ErrorKind::NotFound {"no_prior_days"} else {"history_unreadable"}})
        }
    };
    for item in entries {
        let Ok(dir) = item else {
            unreadable += 1;
            continue;
        };
        let Ok(label) = dir.file_name().into_string() else {
            continue;
        };
        let Ok((start, end)) = parse_day(&label) else {
            continue;
        };
        if super::date_label(start).ok().as_ref() != Some(&label)
            || end > from
            || !dir.file_type().is_ok_and(|t| t.is_dir())
        {
            continue;
        }
        let file = dir.path().join("bundle.json");
        if !fs::symlink_metadata(&file).is_ok_and(|m| m.is_file()) {
            continue;
        }
        let Some(old) = fs::File::open(file)
            .ok()
            .and_then(|f| serde_json::from_reader::<_, Value>(std::io::BufReader::new(f)).ok())
        else {
            unreadable += 1;
            continue;
        };
        if ["schema", "bot", "network", "mode", "market"]
            .iter()
            .any(|k| old.get(*k) != bundle.get(*k))
            || old.get("calendar_day_utc").and_then(Value::as_str) != Some(label.as_str())
            || old.pointer("/window/from").and_then(Value::as_i64) != Some(start)
            || old.pointer("/window/to").and_then(Value::as_i64) != Some(end)
        {
            continue;
        }
        let prior = metrics(&old);
        let change = full_day.then(|| {
            json!({
                "day_pnl":delta(&current,&prior,"day_pnl"),
                "mean_entry_slippage_bps":delta(&current,&prior,"mean_entry_slippage_bps")
            })
        });
        days.insert(
            start,
            json!({"day":label,"metrics":prior,"current_minus_prior":change}),
        );
    }
    let available = !days.is_empty();
    json!({"available":available,"current":current,"days":days.into_values().rev().collect::<Vec<_>>(),
        "unreadable":unreadable,"reason":(!available).then_some("no_comparable_days")})
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    fn day(label: &str) -> Value {
        let (from, to) = parse_day(label).unwrap();
        json!({"schema":"daily-audit/v1","bot":"demo","mode":"paper","network":"testnet","market":"BTC","calendar_day_utc":label,
            "window":{"from":from,"to":to},"overview":{"day_pnl":"2.25","trades":{"opened":2},"signals":{"blocked_by_reason":{"risk":2}}},
            "operations":{"status":"available","incidents_by_class":{"disconnect":1}},
            "completeness":{"audit_log":{"complete":true}},
            "trades":[{"opened_at":from-1,"entry":{"slippage_bps":"100"}},{"opened_at":from,"entry":{"slippage_bps":"-1"}},{"opened_at":to-1,"entry":{"slippage_bps":"3"}}]})
    }

    #[test]
    fn history_uses_only_prior_full_days_in_scope_and_excludes_carried_positions() {
        let root = std::env::temp_dir().join(format!(
            "daily-history-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let mut current = day("2026-03-02");
        current["overview"]["day_pnl"] = json!("1.75");
        assert_eq!(compare(&current, &root)["available"], false);
        let save = |v: Value| {
            let dir = root.join(v["calendar_day_utc"].as_str().unwrap());
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join("bundle.json"), serde_json::to_vec(&v).unwrap()).unwrap();
        };
        save(day("2026-03-01"));
        save(day("2026-02-28"));
        save(day("2026-03-02"));
        save(day("2026-03-03"));
        for (i, key) in ["schema", "market", "bot", "network", "mode"]
            .iter()
            .enumerate()
        {
            let mut other = day(&format!("2026-02-{}", 20 + i));
            other[*key] = json!("other");
            save(other);
        }
        let mut partial = day("2026-02-26");
        partial["window"]["to"] = json!(partial["window"]["to"].as_i64().unwrap() - 1);
        save(partial);
        fs::create_dir(root.join("2026-02-27")).unwrap();
        fs::write(root.join("2026-02-27/bundle.json"), "{").unwrap();
        let h = compare(&current, &root);
        assert_eq!(h["days"].as_array().unwrap().len(), 2);
        assert_eq!(h["unreadable"], 1);
        let last = &h["days"][0];
        assert_eq!(last["day"], "2026-03-01");
        assert_eq!(last["current_minus_prior"]["day_pnl"], "-0.50");
        assert_eq!(last["metrics"]["mean_entry_slippage_bps"], "1");
        assert_eq!(last["metrics"]["blocked_by_reason"]["risk"], 2);
        assert_eq!(last["metrics"]["incidents_by_class"]["disconnect"], 1);
        current["window"]["to"] = json!(current["window"]["to"].as_i64().unwrap() - 1);
        current["trades"][1]["entry"]["slippage_bps"] = Value::Null;
        let h = compare(&current, &root);
        assert!(h["days"][0]["current_minus_prior"].is_null());
        assert!(h["current"]["mean_entry_slippage_bps"].is_null());
        fs::remove_dir_all(root).unwrap();
    }
}
