use se_common::golden;
use se_materialization::testing::build_golden_fixture;

/// Generates a new immutable golden fixture file when cutting a release:
/// `GOLDEN_VERSION=v0.4 cargo test -p se-materialization --test golden generate_golden_fixture -- --ignored`
#[test]
#[ignore]
fn generate_golden_fixture() -> Result<(), Box<dyn std::error::Error>> {
    golden::generate_golden_fixture(env!("CARGO_MANIFEST_DIR"), build_golden_fixture)
}
