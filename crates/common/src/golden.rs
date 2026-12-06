//! Shared golden compatibility fixture loading and generation helpers.

use std::{collections::BTreeMap, error::Error, fs, path::PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct GoldenFixture {
    pub keys: BTreeMap<String, String>,
    pub values: BTreeMap<String, String>,
}

/// Returns the path to a golden fixture file under `<manifest_dir>/tests/fixtures/`.
pub fn golden_fixture_path(manifest_dir: &str, file_name: &str) -> PathBuf {
    // Prefer runtime `CARGO_MANIFEST_DIR` so nextest `--workspace-remap` works with archived binaries.
    let manifest_dir = std::env::var_os("CARGO_MANIFEST_DIR")
        .filter(|dir| !dir.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(manifest_dir));

    manifest_dir.join("tests").join("fixtures").join(file_name)
}

/// Writes a new immutable golden fixture file for the version in `GOLDEN_VERSION`.
pub fn generate_golden_fixture<E>(
    manifest_dir: &str,
    build: impl FnOnce() -> Result<GoldenFixture, E>,
) -> Result<(), Box<dyn Error>>
where
    E: Error + 'static,
{
    let version = std::env::var("GOLDEN_VERSION")
        .map_err(|_| "set GOLDEN_VERSION (for example GOLDEN_VERSION=v0.4)")?;
    let path = golden_fixture_path(manifest_dir, &format!("{version}.json"));
    assert!(
        !path.exists(),
        "refusing to overwrite existing golden fixture {}",
        path.display()
    );

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let fixture = build()?;
    let json = serde_json::to_string_pretty(&fixture)?;
    fs::write(&path, format!("{json}\n"))?;

    Ok(())
}

/// Loads a frozen golden fixture, verifies key compatibility, and decodes its values.
pub fn load_and_verify_golden_fixture<E>(
    manifest_dir: &str,
    file_name: &str,
    build: impl FnOnce() -> Result<GoldenFixture, E>,
    decode: impl FnOnce(&GoldenFixture) -> Result<serde_json::Value, E>,
) -> Result<serde_json::Value, Box<dyn Error>>
where
    E: Error + 'static,
{
    let raw = fs::read_to_string(golden_fixture_path(manifest_dir, file_name))?;
    let fixture: GoldenFixture = serde_json::from_str(&raw)?;
    let current = build()?;

    for (name, expected_hex) in &fixture.keys {
        let actual_hex = current
            .keys
            .get(name)
            .unwrap_or_else(|| panic!("missing current key encoder for fixture key {name:?}"));
        assert_eq!(actual_hex, expected_hex, "key encoding changed for {name}");
    }

    Ok(decode(&fixture)?)
}
