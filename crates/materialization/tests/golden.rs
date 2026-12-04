mod common;

use std::fs;

use se_materialization::testing::build_golden_fixture;

/// Generates a new immutable golden fixture file when cutting a release:
/// `GOLDEN_VERSION=v0.4 cargo test -p se-materialization --test golden generate_golden_fixture -- --ignored`
#[test]
#[ignore]
fn generate_golden_fixture() -> Result<(), Box<dyn std::error::Error>> {
    let version = std::env::var("GOLDEN_VERSION")
        .expect("set GOLDEN_VERSION (for example GOLDEN_VERSION=v0.4)");
    let path = common::golden_fixture_path(&format!("{version}.json"));
    assert!(
        !path.exists(),
        "refusing to overwrite existing golden fixture {}",
        path.display()
    );

    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let fixture = build_golden_fixture()?;
    let json = serde_json::to_string_pretty(&fixture)?;
    fs::write(&path, format!("{json}\n"))?;

    Ok(())
}
