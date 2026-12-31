//! Parse gate for the documented inbox-notification example configuration.
//!
//! The example lives outside the crate so operators can copy it, but it is
//! parsed here with the production TOML loader and validator. This test is
//! documentation freshness: it fails if the example drops the approved nested
//! predicates or replaces the structured JSON body with raw interpolation.

use std::path::Path;

use rite_core::{MatchValue, RiteAction};
use rite_server::{DiagnosticLevel, load_config, validate};

fn example_path() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("tests/integration/inbox_notifications/example-config.toml")
}

#[test]
fn inbox_notification_example_parses_with_production_loader() {
    let text = std::fs::read_to_string(example_path())
        .expect("inbox notification example configuration is readable");
    let config = load_config(&text).expect("inbox notification example configuration loads");

    let errors: Vec<_> = validate(&config)
        .into_iter()
        .filter(|diagnostic| diagnostic.level == DiagnosticLevel::Error)
        .collect();
    assert!(
        errors.is_empty(),
        "example configuration errors: {errors:?}"
    );

    assert_eq!(config.rites.len(), 2);
    assert_eq!(config.rites[0].name, "agent-turn-ended");
    assert_eq!(config.rites[1].name, "agent-attention");
    for rite in &config.rites {
        assert_eq!(rite.source, "iris");
        let all_of = rite
            .matcher
            .get("all_of")
            .expect("example keeps the approved all_of matcher");
        assert!(
            matches!(all_of, MatchValue::Array(_)),
            "example all_of must be an array: {all_of:?}"
        );
        let RiteAction::HttpPost {
            body_json: Some(body),
            body_template: None,
            ..
        } = &rite.action
        else {
            panic!("unexpected example action: {:?}", rite.action);
        };
        assert!(
            body.get("body")
                .and_then(serde_json::Value::as_str)
                .is_some_and(|value| value == "{{metadata.message.body}}"),
            "example uses the approved structured JSON body: {body}"
        );
    }

    let receipt = config
        .sources
        .iris
        .as_ref()
        .and_then(|iris| iris.receipt_state.as_ref())
        .expect("example enables durable receipt state");
    assert!(receipt.max_receipts >= 512);
    assert!(receipt.path.ends_with("iris-receipts.json"));
}
