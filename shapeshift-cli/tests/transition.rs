//! `shapeshift transition`: the referee through the binary. Two sides as topic dumps on disk
//! (no broker), checked, verified, tampered with, and asked of things that cannot be checked;
//! the text report, `--summary-json` and `--metrics-file` each time. Then two topics on a real
//! broker, skipped unless `SS_KAFKA_BROKERS` names one (a failure, not a skip, where
//! `SS_LIVE_REQUIRED` says it is there).
#![cfg(feature = "transition")]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;
use shapeshift_transition::filelog::format_record;
use shapeshift_transition::Record;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

/// The exit status, stdout and stderr of `shapeshift <args>`.
fn run(args: &[&str]) -> (i32, String, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(args)
        .output()
        .unwrap();
    (
        o.status.code().unwrap(),
        String::from_utf8_lossy(&o.stdout).into_owned(),
        String::from_utf8_lossy(&o.stderr).into_owned(),
    )
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!(
        "shapeshift-cli-transition-{}-{name}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn rec(n: i64) -> Record {
    Record {
        offset: n,
        timestamp_ms: 1_700_000_000_000 + n * 10,
        key: Some(format!("order-{n}").into_bytes()),
        value: Some(format!("{{\"id\":{n},\"amount\":{}}}", n * 3).into_bytes()),
        headers: Vec::new(),
    }
}

fn write_dump(side: &Path, records: &[Record]) {
    let topic = side.join("topics").join("orders");
    std::fs::create_dir_all(&topic).unwrap();
    let lines: Vec<String> = records.iter().map(format_record).collect();
    std::fs::write(topic.join("0.jsonl"), lines.join("\n") + "\n").unwrap();
}

fn metric(text: &str, line: &str) -> bool {
    text.lines().any(|l| l == line)
}

#[test]
fn one_range_is_asked_again_and_kept_through_the_command() {
    let base = dir("only");
    let old: Vec<Record> = (0..1_000).map(rec).collect();
    let mut new = old.clone();
    new[450].value = Some(b"{\"id\":-1}".to_vec());
    write_dump(&base.join("old"), &old);
    write_dump(&base.join("new"), &new);
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        "transition:\n  old: { dir: old }\n  new: { dir: new }\n  topics: [orders]\n  \
         sample: { records: all, range: 100 }\n  fence_wait: 0s\n",
    )
    .unwrap();
    let s = spec.to_str().unwrap();

    // A clean range: exit 0, and no journal is written.
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--only",
        "orders[0]:0..100",
    ]);
    assert_eq!(code, 0, "{out}{err}");
    assert!(
        out.contains("100 equal") && out.contains("nothing found wrong"),
        "{out}"
    );
    assert!(!base.join("transition.journal").exists());

    // The range with the change, named as a journal names it: exit 1, found at its place.
    let (code, out, _) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--only",
        "orders/0/400-500",
        "--summary-json",
    ]);
    assert_eq!(code, 1, "{out}");
    let doc: Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(doc["asked"]["clean"], false, "{doc}");
    assert_eq!(
        doc["asked"]["range"]["findings"][0]["old_offset"], 450,
        "{doc}"
    );
    assert!(
        !out.contains("-1"),
        "a record's contents were printed: {out}"
    );

    // Kept, and refereed again offline from the dumps alone: the same finding.
    let kept = base.join("kept");
    let k = kept.to_str().unwrap();
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--only",
        "orders[0]:400..500",
        "--keep",
        k,
    ]);
    assert_eq!(code, 1, "{out}{err}");
    assert!(
        out.contains("kept in") && out.contains("in the clear"),
        "{out}"
    );
    let kept_spec = kept.join("transition.yaml");
    let (code, out, _) = run(&["transition", "check", "--spec", kept_spec.to_str().unwrap()]);
    assert_eq!(code, 1, "{out}");
    assert!(out.contains("Differs at orders[0] old 450"), "{out}");

    // A range asked again has no check's numbers: --metrics-file is refused with --only.
    let m = base.join("only.prom");
    let (code, _, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--only",
        "orders[0]:0..10",
        "--metrics-file",
        m.to_str().unwrap(),
    ]);
    assert_ne!(code, 0);
    assert!(err.contains("--metrics-file"), "{err}");
    assert!(!m.exists());

    // --keep alone is refused: it keeps the range --only names.
    let (code, _, err) = run(&["transition", "check", "--spec", s, "--keep", k]);
    assert_ne!(code, 0);
    assert!(err.contains("--only"), "{err}");
}
#[test]
fn two_dumps_are_refereed_through_the_command_with_its_summary_and_metrics() {
    let base = dir("dumps");
    let records: Vec<Record> = (0..3_000).map(rec).collect();
    write_dump(&base.join("old"), &records);
    write_dump(&base.join("new"), &records);
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        "transition:\n  old: { dir: old }\n  new: { dir: new }\n  topics: [orders]\n  \
         sample: { records: 1200, range: 200 }\n  fence_wait: 0s\n",
    )
    .unwrap();
    let s = spec.to_str().unwrap();

    // An exact copy: proven, by sample.
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--require",
        "proven",
        "--seed",
        "3",
    ]);
    assert_eq!(code, 0, "{out}{err}");
    assert!(out.starts_with("transition: proven, by sample\n"), "{out}");

    // Asked again, its journal answers; as JSON, and with its numbers in a metrics file.
    let metrics = base.join("check.prom");
    let m = metrics.to_str().unwrap();
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--summary-json",
        "--metrics-file",
        m,
    ]);
    assert_eq!(code, 0, "{out}{err}");
    let doc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(doc["summary_version"], 1);
    assert_eq!(doc["command"], "transition check");
    assert_eq!(doc["ok"], true);
    let t = &doc["transition"];
    assert_eq!(
        (&t["state"], &t["reached"]),
        (&"proven".into(), &true.into())
    );
    assert_eq!(
        (&t["seed"], &t["equal_records"]),
        (&3.into(), &1_200.into())
    );
    assert!(t["required"].is_null());
    assert!(
        t["bound"]
            .as_str()
            .unwrap()
            .contains("1200 records compared, all equal"),
        "{t}"
    );
    let text = std::fs::read_to_string(&metrics).unwrap();
    let c = "command=\"transition check\"";
    for line in [
        format!("shapeshift_run_last_exit_status{{{c}}} 0"),
        format!("shapeshift_transition_state{{{c},state=\"proven\"}} 1"),
        format!("shapeshift_transition_state{{{c},state=\"diverged\"}} 0"),
        format!("shapeshift_transition_behind_records{{{c},topic=\"orders\"}} 0"),
        format!("shapeshift_transition_records_equal{{{c}}} 1200"),
        format!("shapeshift_transition_reached{{{c}}} 1"),
        format!("shapeshift_transition_fenced{{{c}}} 1"),
    ] {
        assert!(metric(&text, &line), "{line} in\n{text}");
    }

    // The journal it left, and the head it ends with.
    let journal = base.join("transition.journal");
    let j = journal.to_str().unwrap();
    let (code, out, _) = run(&["transition", "journal", "verify", j]);
    assert!(
        code == 0 && out.contains("each following the one before"),
        "{out}"
    );
    let (code, out, _) = run(&["transition", "journal", "verify", j, &"0".repeat(64)]);
    assert!(
        code == 1 && out.contains("not the journal that run left"),
        "{out}"
    );

    // A value changed in the copy: a new check (its own journal) says so, and exits 1, its
    // metrics saying the same.
    let mut copy = records.clone();
    copy[10].value = Some(b"tampered".to_vec());
    write_dump(&base.join("new"), &copy);
    let second = base.join("second.journal");
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--journal",
        second.to_str().unwrap(),
        "--require",
        "level",
        "--metrics-file",
        m,
    ]);
    assert_eq!(code, 1, "{out}{err}");
    assert!(out.starts_with("transition: diverged\n"), "{out}");
    assert!(err.is_empty(), "a ruling is no error: {err}");
    let text = std::fs::read_to_string(&metrics).unwrap();
    for line in [
        format!("shapeshift_run_last_exit_status{{{c}}} 1"),
        format!("shapeshift_transition_state{{{c},state=\"diverged\"}} 1"),
        format!("shapeshift_transition_findings{{{c},kind=\"differs\"}} 1"),
        format!("shapeshift_transition_reached{{{c}}} 0"),
    ] {
        assert!(metric(&text, &line), "{line} in\n{text}");
    }

    // What cannot be checked is an error, not a ruling: exit 1, and `ok: false`.
    let none = base.join("none.yaml");
    let n = none.to_str().unwrap();
    let (code, _, err) = run(&["transition", "check", "--spec", n]);
    assert!(code == 1 && err.contains("none.yaml"), "{err}");
    let (code, out, _) = run(&["transition", "check", "--spec", n, "--summary-json"]);
    let doc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        (code, &doc["ok"], &doc["command"]),
        (1, &false.into(), &"transition check".into())
    );
    let (code, _, err) = run(&["transition", "check", "--spec", s, "--require", "perfect"]);
    assert!(
        code == 2 && err.contains("level") && err.contains("proven"),
        "{err}"
    );

    // In a build with the feature, --help lists it (a build without says how to get it).
    let (_, help, _) = run(&["--help"]);
    // However wide clap pads the column of names.
    assert!(
        help.lines().any(|l| {
            let l = l.trim_start();
            l.starts_with("transition ") && l.contains("Referee a topic copied")
        }),
        "{help}"
    );
}

#[test]
fn two_topics_on_a_broker_are_refereed_from_a_spec() {
    use shapeshift_kafka::{Client, Compression, Config, Isolation, NewRecord};
    let b = match std::env::var("SS_KAFKA_BROKERS") {
        Ok(b) => b,
        Err(_) if std::env::var_os("SS_LIVE_REQUIRED").is_some() => {
            panic!("SS_KAFKA_BROKERS is not set, and SS_LIVE_REQUIRED says a broker is there")
        }
        Err(_) => return,
    };
    let c = Client::connect(Config::new(b.split(',').map(str::to_string))).unwrap();
    let t = format!("cli-transition-{}-{}", std::process::id(), now_ms());
    c.create_topic(&t, 1, &[]).unwrap();
    let t0 = now_ms() - 3_600_000;
    let rs: Vec<NewRecord> = (0..500)
        .map(|n| NewRecord {
            timestamp_ms: t0 + n,
            key: Some(format!("k{n}").into_bytes()),
            value: Some(format!("{{\"id\":{n}}}").into_bytes()),
            headers: Vec::new(),
        })
        .collect();
    c.produce(&t, 0, &rs, Compression::None).unwrap();
    // A copy, named as MirrorMaker 2 names it, each record produced again.
    let copy = format!("copy.{t}");
    c.create_topic(&copy, 1, &[]).unwrap();
    let read: Vec<NewRecord> = c
        .read(&t, 0, 0, usize::MAX, Isolation::Committed)
        .unwrap()
        .into_iter()
        .map(|r| NewRecord {
            timestamp_ms: r.timestamp_ms,
            key: r.key,
            value: r.value,
            headers: r.headers,
        })
        .collect();
    c.produce(&copy, 0, &read, Compression::Snappy).unwrap();

    let base = dir("broker");
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        format!(
            "transition:\n  old: {{ brokers: [{b}] }}\n  new: {{ brokers: [{b}], prefix: copy. }}\n  \
             topics: [{t}]\n  sample: {{ records: all, range: 100 }}\n  fence_wait: 0s\n"
        ),
    )
    .unwrap();
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        spec.to_str().unwrap(),
        "--require",
        "proven",
        "--summary-json",
    ]);
    assert_eq!(code, 0, "{out}{err}");
    let doc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(doc["transition"]["state"], "proven");
    assert_eq!(doc["transition"]["equal_records"], 500);
    assert_eq!(doc["transition"]["complete"], true);
}

#[test]
fn one_side_in_plaintext_and_one_over_tls_and_sasl_are_refereed_in_one_check() {
    use shapeshift_kafka::{Client, Compression, Config, Isolation, NewRecord};
    let (Ok(plain), Ok(ca)) = (
        std::env::var("SS_KAFKA_BROKERS"),
        std::env::var("SS_KAFKA_CA"),
    ) else {
        return;
    };
    let var = |n: &str| std::env::var(n).unwrap_or_else(|_| panic!("{n} is not set"));
    let (secure, user, password) = (
        var("SS_KAFKA_SASL_TLS_BROKERS"),
        var("SS_KAFKA_SASL_USER"),
        var("SS_KAFKA_SASL_PASSWORD"),
    );
    let c = Client::connect(Config::new(plain.split(',').map(str::to_string))).unwrap();
    let t = format!("cli-transition-secure-{}-{}", std::process::id(), now_ms());
    c.create_topic(&t, 1, &[]).unwrap();
    let t0 = now_ms() - 3_600_000;
    let rs: Vec<NewRecord> = (0..200)
        .map(|n| NewRecord {
            timestamp_ms: t0 + n,
            key: Some(format!("k{n}").into_bytes()),
            value: Some(format!("{{\"id\":{n}}}").into_bytes()),
            headers: Vec::new(),
        })
        .collect();
    c.produce(&t, 0, &rs, Compression::None).unwrap();
    let copy = format!("copy.{t}");
    c.create_topic(&copy, 1, &[]).unwrap();
    let read: Vec<NewRecord> = c
        .read(&t, 0, 0, usize::MAX, Isolation::Committed)
        .unwrap()
        .into_iter()
        .map(|r| NewRecord {
            timestamp_ms: r.timestamp_ms,
            key: r.key,
            value: r.value,
            headers: r.headers,
        })
        .collect();
    c.produce(&copy, 0, &read, Compression::None).unwrap();

    // The old side in plaintext, the new side over TLS with SCRAM: two clients, each its own.
    let base = dir("secure");
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        format!(
            "transition:\n  old: {{ brokers: [{plain}] }}\n  new: {{ brokers: [{secure}], prefix: copy., \
             tls: {{ ca_file: \"{ca}\" }}, sasl: {{ mechanism: scram-sha-256, username: {user}, \
             password_env: SS_TEST_NEW_PASSWORD }} }}\n  topics: [{t}]\n  \
             sample: {{ records: all, range: 100 }}\n  fence_wait: 0s\n"
        ),
    )
    .unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args([
            "transition",
            "check",
            "--spec",
            spec.to_str().unwrap(),
            "--require",
            "proven",
            "--summary-json",
        ])
        .env("SS_TEST_NEW_PASSWORD", &password)
        .output()
        .unwrap();
    let out = String::from_utf8_lossy(&o.stdout);
    assert!(
        o.status.success(),
        "{out}{}",
        String::from_utf8_lossy(&o.stderr)
    );
    let doc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(doc["transition"]["state"], "proven");
    assert_eq!(doc["transition"]["equal_records"], 200);
}

/// What a check concluded, from its `--summary-json`, without its journal's head.
fn ruling(out: &str) -> Value {
    let doc: Value = serde_json::from_str(out.trim()).unwrap();
    let t = &doc["transition"];
    serde_json::json!({
        "state": t["state"],
        "equal_records": t["equal_records"],
        "unverified_records": t["unverified_records"],
        "findings_by_kind": t["findings_by_kind"],
        "findings": t["findings"],
        "complete": t["complete"],
    })
}

#[test]
fn a_check_killed_at_any_moment_carries_on_to_the_same_verdict() {
    let base = dir("killed");
    let old: Vec<Record> = (0..20_000).map(rec).collect();
    let mut new = old.clone();
    new[13_337].value = Some(b"{\"id\":-1}".to_vec());
    new.remove(17_000);
    write_dump(&base.join("old"), &old);
    write_dump(&base.join("new"), &new);
    std::fs::write(
        base.join("transition.yaml"),
        "transition:\n  old: { dir: old }\n  new: { dir: new }\n  topics: [orders]\n  \
         offsets: translated\n  sample: { records: all, range: 200 }\n  fence_wait: 0s\n",
    )
    .unwrap();
    let spec = base.join("transition.yaml");
    let s = spec.to_str().unwrap();

    // The run nobody stopped, and how long it takes.
    let clean_journal = base.join("clean.journal");
    let t0 = std::time::Instant::now();
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--seed",
        "7",
        "--summary-json",
        "--journal",
        clean_journal.to_str().unwrap(),
    ]);
    let took = t0.elapsed();
    assert_eq!(code, 1, "{out}{err}");
    let want = ruling(&out);
    assert_eq!(want["state"], "diverged", "{want}");

    let mut stopped = 0;
    for k in 1..=7u32 {
        // Each kill must land while the check runs, at its own moment. The clean run's time is
        // only a guide: under load (other suites running beside this one) a check runs faster
        // or slower than the clean one did. An attempt is judged by what it left: a check that
        // finished was killed too late, and is tried again sooner; past the first kill, one
        // whose journal holds no entry yet was killed in its start, before it read anything,
        // and is tried again later. Each try has a journal of its own.
        let mut delay = took * k / 8;
        let mut landed = None;
        for attempt in 0..6 {
            let journal = base.join(format!("killed-{k}-{attempt}.journal"));
            let mut child = Command::new(env!("CARGO_BIN_EXE_shapeshift"))
                .args([
                    "transition",
                    "check",
                    "--spec",
                    s,
                    "--seed",
                    "7",
                    "--summary-json",
                    "--journal",
                    journal.to_str().unwrap(),
                ])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .spawn()
                .unwrap();
            std::thread::sleep(delay);
            // SIGKILL: no handler runs, nothing is flushed; whatever was written is what is
            // left.
            let _ = child.kill();
            let status = child.wait().unwrap();
            // SIGKILL landed while the check ran: no exit code, killed by the signal, and the
            // journal holds no verdict. Past the first kill, it holds an entry too: the check
            // had begun.
            let left = std::fs::read_to_string(&journal).unwrap_or_default();
            let entries = left.lines().count();
            let ruled = left.contains("\"kind\":\"verdict\"");
            if status.code().is_none() && !ruled && (k == 1 || entries > 0) {
                landed = Some(journal);
                break;
            }
            delay = if status.code().is_none() && entries == 0 {
                delay * 3 / 2
            } else {
                delay / 2
            };
        }
        let journal = landed.unwrap_or_else(|| {
            panic!("killed at {k}/8 of {took:?}: the check finished before every kill tried")
        });
        let j = journal.to_str().unwrap();
        stopped += 1;

        let (code, out, err) = run(&[
            "transition",
            "check",
            "--spec",
            s,
            "--summary-json",
            "--journal",
            j,
        ]);
        assert_eq!(code, 1, "killed at {k}/8: {out}{err}");
        assert_eq!(ruling(&out), want, "killed at {k}/8");
        let (code, out, _) = run(&["transition", "journal", "verify", j]);
        assert_eq!(code, 0, "killed at {k}/8: {out}");
    }
    println!(
        "a check of {took:?}: {stopped} of 7 killed mid-run, each carried on to the same verdict"
    );
}

#[test]
fn a_drill_through_the_command_says_it_is_one_is_never_proven_and_exits_1() {
    use shapeshift_transition::drill::altered;
    use shapeshift_transition::TopicPartition;
    let base = dir("drill");
    let records: Vec<Record> = (0..3_000).map(rec).collect();
    write_dump(&base.join("old"), &records);
    write_dump(&base.join("new"), &records);
    let spec = base.join("transition.yaml");
    std::fs::write(
        &spec,
        "transition:\n  old: { dir: old }\n  new: { dir: new }\n  topics: [orders]\n  \
         sample: { records: all, range: 200 }\n  max_findings: 1000\n  fence_wait: 0s\n",
    )
    .unwrap();
    let s = spec.to_str().unwrap();
    let altered_here = |seed: u64, share: f64, n: i64| {
        let tp = TopicPartition::new("orders", 0);
        (0..n).filter(|&o| altered(seed, &tp, o, share)).count() as u64
    };

    // A drill of an exact copy: what it altered is found, it says it is a drill, and exit 1.
    let metrics = base.join("drill.prom");
    let m = metrics.to_str().unwrap();
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--drill",
        "0.01",
        "--seed",
        "3",
        "--summary-json",
        "--metrics-file",
        m,
    ]);
    assert_eq!(code, 1, "{out}{err}");
    assert!(err.is_empty(), "a drill's ruling is no error: {err}");
    let doc: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(doc["ok"], true);
    let t = &doc["transition"];
    assert_eq!(
        (&t["drill"]["share"], &t["drill"]["seed"]),
        (&0.01.into(), &3.into())
    );
    assert_eq!(
        (&t["state"], &t["reached"]),
        (&"diverged".into(), &false.into())
    );
    assert_eq!(
        t["findings_by_kind"]["differs"],
        altered_here(3, 0.01, 3_000),
        "{t}"
    );
    let text = std::fs::read_to_string(&metrics).unwrap();
    let c = "command=\"transition check\"";
    for line in [
        format!("shapeshift_run_last_exit_status{{{c}}} 1"),
        format!("shapeshift_transition_drill{{{c}}} 1"),
        format!("shapeshift_transition_reached{{{c}}} 0"),
    ] {
        assert!(metric(&text, &line), "{line} in\n{text}");
    }

    // Asked again, as the drill: its journal answers, in words. Asked as a check: refused.
    let (code, out, _) = run(&["transition", "check", "--spec", s, "--drill", "0.01"]);
    assert_eq!(code, 1, "{out}");
    assert!(
        out.starts_with("transition: diverged, a drill (never proven)\n"),
        "{out}"
    );
    assert!(out.contains("chosen by seed 3"), "{out}");
    let (code, _, err) = run(&["transition", "check", "--spec", s]);
    assert!(code == 1 && err.contains("a drill's journal"), "{err}");
    let journal = base.join("transition.journal");
    let (code, out, _) = run(&["transition", "journal", "verify", journal.to_str().unwrap()]);
    assert!(
        code == 0 && out.contains("a drill's journal (share 0.01, seed 3)"),
        "{out}"
    );

    // A drill that alters nothing it reads would be proven as a check: it is fenced, and
    // still exits 1.
    let seed = (0u64..)
        .find(|&s| altered_here(s, 0.0001, 3_000) == 0)
        .unwrap()
        .to_string();
    let quiet = base.join("quiet.journal");
    let (code, out, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--journal",
        quiet.to_str().unwrap(),
        "--drill",
        "0.0001",
        "--seed",
        &seed,
    ]);
    assert_eq!(code, 1, "{out}{err}");
    assert!(
        out.starts_with("transition: fenced, a drill (never proven)\n"),
        "{out}"
    );

    // --require cannot be met by a drill, so it is refused with one; and a share is a fraction
    // in (0, 1].
    let (code, _, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--drill",
        "0.01",
        "--require",
        "level",
    ]);
    assert!(code == 2 && err.contains("--require"), "{err}");
    for bad in ["0", "1.5", "-0.1", "most"] {
        let arg = format!("--drill={bad}");
        let (code, _, err) = run(&["transition", "check", "--spec", s, &arg]);
        assert!(code == 2 && err.contains("--drill"), "{bad}: {err}");
    }

    // A check says it is no drill, in its metrics too.
    let plain = base.join("plain.journal");
    let (code, _, err) = run(&[
        "transition",
        "check",
        "--spec",
        s,
        "--journal",
        plain.to_str().unwrap(),
        "--metrics-file",
        m,
    ]);
    assert_eq!(code, 0, "{err}");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        metric(&text, &format!("shapeshift_transition_drill{{{c}}} 0")),
        "{text}"
    );
}
