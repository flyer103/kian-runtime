//! The store's truth/peripheral boundary: the event log and the inbox are
//! the durable truth; snapshots, views, the export archive, the cron
//! cursor and the artifact blob tree are infrastructure that hangs off
//! that truth. The dependency direction is one-way — peripheral modules
//! may read/write through `event_store`, the truth modules may never
//! reach into a peripheral (ADR-097 documents why the physical crate
//! split waits for the P1 deletions: extracting what P1 removes is churn,
//! so the boundary is pinned here instead).

use std::path::PathBuf;

const TRUTH_MODULES: [&str; 4] = ["event_store.rs", "inbox.rs", "wake.rs", "migrations.rs"];
const PERIPHERAL_PATHS: [&str; 5] = [
    "crate::cron::",
    "crate::archive::",
    "crate::snapshots::",
    "crate::views::",
    "crate::artifact::",
];
/// Documentation may name a peripheral (a doc link is not a dependency);
/// only non-comment lines are checked.
fn code_lines(src: &str) -> impl Iterator<Item = &str> {
    src.lines().filter(|line| {
        let trimmed = line.trim_start();
        !trimmed.starts_with("//")
    })
}

fn read(module: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .join(module);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("cannot read {module}: {e}"))
}

#[test]
fn the_truth_modules_never_reach_into_a_peripheral_module() {
    for module in TRUTH_MODULES {
        let src = read(module);
        for token in PERIPHERAL_PATHS {
            assert!(
                !code_lines(&src).any(|line| line.contains(token)),
                "{module} references {token} in code; the truth may not depend on infrastructure"
            );
        }
    }
}

#[test]
fn the_peripheral_modules_hang_off_the_truth() {
    for module in [
        "cron.rs",
        "archive.rs",
        "snapshots.rs",
        "views.rs",
        "artifact.rs",
    ] {
        let src = read(module);
        assert!(
            src.contains("crate::event_store"),
            "{module} must reach the truth through event_store, not around it"
        );
    }
}
