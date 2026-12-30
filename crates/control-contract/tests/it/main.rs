#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

use control_contract::{
    ApplicationSchema, ChannelVersion, OpaqueId, Outcome, ReadRequest, Request, Response,
};
use serde_json::json;

#[test]
fn request_roundtrips_and_rejects_unrecognized_fields_and_versions() {
    let request = Request {
        version: ChannelVersion::V1,
        request_id: OpaqueId::new("req-1").unwrap(),
        request: ReadRequest::BotLive {
            instance_id: OpaqueId::new("paper-demo").unwrap(),
        },
    };
    let value = serde_json::to_value(&request).unwrap();
    assert_eq!(
        serde_json::from_value::<Request>(value.clone()).unwrap(),
        request
    );
    let mut unknown = value.clone();
    unknown["request"]["path"] = json!("/tmp/secret");
    assert!(serde_json::from_value::<Request>(unknown).is_err());
    let mut version = value;
    version["version"] = json!("ferrobot.ipc/v2");
    assert!(serde_json::from_value::<Request>(version).is_err());
}

#[test]
fn identifiers_reject_paths_empty_non_ascii_and_oversized_values() {
    for id in ["", "../private", "a/b", "a.b", "é", &"x".repeat(129)] {
        assert!(OpaqueId::new(id).is_err(), "{id}");
        assert!(
            serde_json::from_value::<OpaqueId>(json!(id)).is_err(),
            "{id}"
        );
    }
    assert!(OpaqueId::new("paper_1-A").is_ok());
}

#[test]
fn responses_keep_unknown_distinct_and_reject_extra_fields() {
    let value = json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"succeeded","data":{"kind":"bot_live","provenance":{"instance_id":"i1","generation":"g1","revision":"r1","source":"runtime","observed_at_ms":41},"process_live":true,"online":"unknown"}});
    let response: Response = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(response.schema, ApplicationSchema::V1);
    assert!(matches!(response.outcome, Outcome::Succeeded { .. }));
    assert_eq!(serde_json::to_value(response).unwrap(), value);
    let mut extra = value;
    extra["data"]["raw_account"] = json!("private");
    assert!(serde_json::from_value::<Response>(extra).is_err());
    let both = json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"failed","error":"forbidden","retryable":false,"data":{}});
    assert!(serde_json::from_value::<Response>(both).is_err());
}

#[test]
fn response_rejects_unknown_top_level_fields_and_duplicate_tags() {
    let unknown = json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"failed","error":"forbidden","retryable":false,"private":"marker"});
    assert!(serde_json::from_value::<Response>(unknown).is_err());
    let duplicate = r#"{"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"failed","status":"succeeded","error":"forbidden","retryable":false}"#;
    assert!(serde_json::from_str::<Response>(duplicate).is_err());
}

#[test]
fn generated_schemas_match_wire_validation() {
    let schema = serde_json::to_value(schemars::schema_for!(Request)).unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for (value, valid) in [
        (
            json!({"version":"ferrobot.ipc/v1","request_id":"r1","request":{"method":"bot_live","instance_id":"paper-1"}}),
            true,
        ),
        (
            json!({"version":"ferrobot.ipc/v1","request_id":"../bad","request":{"method":"bot_live","instance_id":"paper-1"}}),
            false,
        ),
        (
            json!({"version":"ferrobot.ipc/v1","request_id":"r1","request":{"method":"bot_live","instance_id":"paper-1","extra":true}}),
            false,
        ),
        (
            json!({"version":"ferrobot.ipc/v2","request_id":"r1","request":{"method":"bot_live","instance_id":"paper-1"}}),
            false,
        ),
    ] {
        assert_eq!(validator.is_valid(&value), valid, "schema: {value}");
        assert_eq!(
            serde_json::from_value::<Request>(value.clone()).is_ok(),
            valid,
            "serde: {value}"
        );
    }
    let schema = serde_json::to_value(schemars::schema_for!(Response)).unwrap();
    let validator = jsonschema::validator_for(&schema).unwrap();
    for (value, valid) in [
        (
            json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"failed","error":"forbidden","retryable":false}),
            true,
        ),
        (
            json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"failed","error":"forbidden","retryable":false,"private":"marker"}),
            false,
        ),
        (
            json!({"schema":"ferrobot.control/v1","request_id":"r1","as_of_ms":42,"status":"succeeded","data":{"kind":"bot_live","provenance":{"instance_id":"i1","generation":"g1","revision":"r1","source":"runtime","observed_at_ms":41},"process_live":true,"online":"unknown"}}),
            true,
        ),
    ] {
        assert_eq!(validator.is_valid(&value), valid, "schema: {value}");
        assert_eq!(
            serde_json::from_value::<Response>(value.clone()).is_ok(),
            valid,
            "serde: {value}"
        );
    }
}
