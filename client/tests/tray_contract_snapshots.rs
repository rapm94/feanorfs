//! Tray JSON contract snapshots — fail when serialized tray API shapes change.

feanorfs_test_support::isolate_test_process!();

use feanorfs_common::tray_contract::fixtures;

fn normalize_package_version(json: String) -> String {
    let version = format!("\"version\":\"{}\"", env!("CARGO_PKG_VERSION"));
    assert!(
        json.contains(&version),
        "versioned contract fixture must contain the package version"
    );
    json.replacen(&version, "\"version\":\"<package-version>\"", 1)
}

fn json(value: &impl serde::Serialize) -> String {
    serde_json::to_string(value).unwrap()
}

macro_rules! contract_snapshot {
    ($name:ident, $json:expr) => {
        #[test]
        fn $name() {
            const EXPECTED: &str = include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/snapshots/",
                stringify!($name),
                ".json"
            ));
            assert_eq!($json, EXPECTED.trim());
        }
    };
}

contract_snapshot!(tray_status_json, json(&fixtures::tray_status_result()));
contract_snapshot!(tray_overview_json, json(&fixtures::tray_overview_result()));
contract_snapshot!(
    recent_workspaces_json,
    json(&fixtures::recent_workspaces_result())
);
contract_snapshot!(tray_pause_json, json(&fixtures::tray_pause_result()));
contract_snapshot!(conflict_keep_json, json(&fixtures::conflict_keep_result()));
contract_snapshot!(conflict_show_json, json(&fixtures::conflict_show_result()));
contract_snapshot!(
    worker_status_json,
    normalize_package_version(json(&fixtures::worker_status()))
);
