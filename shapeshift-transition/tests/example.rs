//! `examples/transition`, the README's example: an exact copy, proven by sample through the
//! crate's API as a program embedding it would call it. Run on a copy of the example, so no
//! journal is left in the repository.

use std::path::{Path, PathBuf};

use shapeshift_transition::run::{run_check, CheckArgs};
use shapeshift_transition::{Require, State};

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_dir(&entry.path(), &target);
        } else if entry.path().extension().map_or(true, |e| e != "journal") {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[test]
fn the_example_copy_is_proven_by_sample() {
    let example = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../examples/transition");
    let work = std::env::temp_dir().join(format!("ss-transition-example-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&work);
    copy_dir(&example, &work);
    let checked = run_check(&CheckArgs {
        spec: work.join("transition.yaml"),
        journal: None,
        require: Some(Require::Proven),
        seed: Some(7),
        drill: None,
        insecure: false,
    })
    .unwrap();
    assert!(checked.reached(), "{}", checked.to_json());
    assert_eq!(checked.report.state, State::Proven);
    let doc = checked.to_json();
    assert_eq!(doc["equal_records"], 300);
    assert_eq!(doc["groups"]["checked"], 2);
    std::fs::remove_dir_all(&work).ok();
}
