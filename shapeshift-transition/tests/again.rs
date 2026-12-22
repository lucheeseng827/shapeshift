//! One range asked again (`--only`), and kept as dumps (`--keep`): the second and third steps of
//! running a finding down. Asked again, a finding that stays is in the copy; one that is gone
//! was the copy not there yet. Kept, it is made again offline, from the dumps alone.

use std::path::PathBuf;

use shapeshift_transition::run::{parse_range, run_check, CheckArgs};
use shapeshift_transition::{
    check_range, keep_range, Kind, MemLog, Record, TopicPartition, TransitionSpec,
};

const N: i64 = 600;
const SHIFT: i64 = 4_000;

fn tp() -> TopicPartition {
    TopicPartition::new("orders", 0)
}

fn rec(n: i64) -> Record {
    Record {
        offset: n,
        timestamp_ms: 1_700_000_000_000 + n * 10,
        key: Some(format!("order-{n}").into_bytes()),
        value: Some(format!("{{\"id\":{n}}}").into_bytes()),
        headers: Vec::new(),
    }
}

/// An old side of N records and its copy (translated by SHIFT, or not), with a value changed
/// at old offset 333, and only the first `copied` records copied.
fn pair(translated: bool, copied: i64) -> (MemLog, MemLog) {
    let (old, new) = (MemLog::new("old"), MemLog::new("new"));
    let shift = if translated { SHIFT } else { 0 };
    for n in 0..N {
        old.push(&tp(), rec(n));
        if n < copied {
            let mut c = rec(n);
            c.offset += shift;
            if n == 333 {
                c.value = Some(b"{\"id\":-1}".to_vec());
            }
            new.push(&tp(), c);
        }
    }
    (old, new)
}

fn spec(translated: bool) -> TransitionSpec {
    let offsets = if translated {
        "translated"
    } else {
        "preserved"
    };
    TransitionSpec::from_yaml(&format!(
        "transition:\n  old: {{ dir: old }}\n  new: {{ dir: new }}\n  topics: [orders]\n  \
         offsets: {offsets}\n  sample: {{ records: all, range: 100 }}\n  fence_wait: 0s\n"
    ))
    .unwrap()
}

fn temp(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-transition-again-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&d);
    d
}

#[test]
fn a_range_asked_again_finds_what_is_in_the_copy_and_nothing_else() {
    for translated in [false, true] {
        let (old, new) = pair(translated, N);
        let s = spec(translated);
        let faulty = check_range(&old, &new, &s, &tp(), (300, 400)).unwrap();
        assert_eq!(
            faulty.findings_by_kind.get(&Kind::Differs),
            Some(&1),
            "translated {translated}: {}",
            faulty.text()
        );
        assert_eq!(faulty.findings[0].old_offset, Some(333));
        assert_eq!(faulty.equal_records, 99);
        let clean = check_range(&old, &new, &s, &tp(), (0, 100)).unwrap();
        assert!(clean.findings_by_kind.is_empty(), "{}", clean.text());
        assert_eq!(clean.equal_records, 100);
        // Nothing prints a record's contents.
        assert!(!faulty.text().contains("-1"), "{}", faulty.text());
    }
}

#[test]
fn records_the_copy_has_not_reached_are_not_copied_yet_not_lost() {
    for translated in [false, true] {
        let (old, new) = pair(translated, 550);
        let r = check_range(&old, &new, &spec(translated), &tp(), (500, 600)).unwrap();
        assert!(
            r.findings_by_kind.is_empty(),
            "translated {translated}: {}",
            r.text()
        );
        assert_eq!(r.equal_records, 50, "translated {translated}");
        if translated {
            // A translated range counts what lies past the new side's end as unverified.
            assert_eq!(r.not_copied_yet + r.unverified_records, 50, "{}", r.text());
        } else {
            assert_eq!(r.not_copied_yet, 50, "{}", r.text());
        }
    }
}

#[test]
fn a_kept_range_makes_the_finding_again_offline() {
    for translated in [false, true] {
        let (old, new) = pair(translated, N);
        let s = spec(translated);
        let dir = temp(&format!("kept-{translated}"));
        let kept = keep_range(&old, &new, &s, &tp(), (300, 400), &dir).unwrap();
        assert_eq!(kept.old_records, 100);
        assert!(kept.new_records >= 100, "{kept:?}");
        // The dumps hold the records in the clear: that is what they are for.
        let dump = std::fs::read_to_string(dir.join("new/topics/orders/0.jsonl")).unwrap();
        assert!(!dump.is_empty());

        // Offline, from the dumps and the spec kept beside them: the same finding, at the
        // same place.
        let journal = dir.join("again.journal");
        let checked = run_check(&CheckArgs {
            spec: dir.join("transition.yaml"),
            journal: Some(journal),
            require: None,
            seed: Some(7),
            drill: None,
            insecure: false,
        })
        .unwrap();
        let r = &checked.report;
        assert_eq!(
            r.findings_by_kind.get(&Kind::Differs),
            Some(&1),
            "translated {translated}: {}",
            r.text()
        );
        let at: Vec<Option<i64>> = r.findings.iter().map(|f| f.old_offset).collect();
        assert!(at.contains(&Some(333)), "{at:?}");

        // A directory already there is refused: a kept range is never written over.
        assert!(keep_range(&old, &new, &s, &tp(), (300, 400), &dir).is_err());
    }
}

#[test]
fn a_range_is_named_as_a_report_or_a_journal_names_it() {
    let want = (TopicPartition::new("orders.v2", 3), (1200, 1300));
    assert_eq!(parse_range("orders.v2[3]:1200..1300").unwrap(), want);
    assert_eq!(parse_range("orders.v2/3/1200-1300").unwrap(), want);
    for bad in [
        "orders",
        "orders[x]:1..2",
        "orders[0]:5",
        "/0/1-2",
        "orders/0/1..2",
    ] {
        assert!(parse_range(bad).is_err(), "{bad}");
    }
    let (old, new) = pair(false, N);
    assert!(check_range(&old, &new, &spec(false), &tp(), (10, 10)).is_err());
}
