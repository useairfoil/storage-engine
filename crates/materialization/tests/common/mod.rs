#![allow(dead_code)]

use std::{fs, path::PathBuf};

use se_materialization::testing::{GoldenFixture, build_golden_fixture, decode_golden_fixture};

/// Returns the path to a golden fixture file under `tests/fixtures/`.
pub fn golden_fixture_path(file_name: &str) -> PathBuf {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR")
        .unwrap_or_else(|_| env!("CARGO_MANIFEST_DIR").to_owned());
    PathBuf::from(manifest_dir)
        .join("tests")
        .join("fixtures")
        .join(file_name)
}

/// Loads a frozen golden fixture, verifies key compatibility, and decodes its values.
pub fn load_and_verify_golden_fixture(
    file_name: &str,
) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
    let raw = fs::read_to_string(golden_fixture_path(file_name))?;
    let fixture: GoldenFixture = serde_json::from_str(&raw)?;
    let current = build_golden_fixture()?;

    for (name, expected_hex) in &fixture.keys {
        let actual_hex = current
            .keys
            .get(name)
            .unwrap_or_else(|| panic!("missing current key encoder for fixture key {name:?}"));
        assert_eq!(actual_hex, expected_hex, "key encoding changed for {name}");
    }

    Ok(decode_golden_fixture(&fixture)?)
}
