//! Stage 3 of the test plan: every tape under `tests/tapes/` is a run that happened, recorded
//! at the seam (a real broker's, for one), and replayed here on every change. Each must rule
//! as it ruled when it was made: `<name>.ruling.json`, under `<name>.spec.yaml`. `<name>.head`
//! is the head its recorder gave, which vouches for the tape's last line.
//!
//! A tape holds digests, not records, so it can be committed. Make more with
//! `SS_TAPE_DIR=tests/tapes` and the broker suite (`--test kafka`).

use std::path::Path;

use shapeshift_transition::{check, Options, Report, Tape, TransitionSpec};

#[test]
fn every_tape_rules_as_it_ruled() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/tapes");
    let mut tapes: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "tape"))
        .collect();
    tapes.sort();
    assert!(!tapes.is_empty(), "no tapes under {}", dir.display());
    for path in tapes {
        let stem = path.file_stem().unwrap().to_string_lossy().into_owned();
        let spec = std::fs::read_to_string(dir.join(format!("{stem}.spec.yaml"))).unwrap();
        let spec = TransitionSpec::from_yaml(&spec).unwrap();
        let want: Report = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{stem}.ruling.json"))).unwrap(),
        )
        .unwrap();
        let head = std::fs::read_to_string(dir.join(format!("{stem}.head"))).unwrap();
        let tape = Tape::open_at(&path, &head).unwrap_or_else(|e| panic!("{stem}: {e}"));
        let journal = std::env::temp_dir().join(format!(
            "shapeshift-transition-tape-{}-{stem}.journal",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&journal);
        let mut opts = Options::new(&journal);
        opts.seed = Some(want.seed);
        opts.durable = false;
        opts.sleep = |_| {};
        let mut got = check(&tape.side("old"), &tape.side("new"), &spec, &opts)
            .unwrap_or_else(|e| panic!("{stem}: {e}"));
        got.journal = Default::default();
        assert_eq!(
            serde_json::to_value(&got).unwrap(),
            serde_json::to_value(&want).unwrap(),
            "{stem}"
        );
    }
}
