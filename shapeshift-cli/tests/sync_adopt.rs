//! `shapeshift sync adopt` and `sync --into` through the binary (a resync, SPEC
//! §5c), with no server: the table and its rebuild are made here as a sync's
//! steps make them (a merge of changes, recording the feed's position and the sync's keys), and
//! the binary adopts the rebuild or refuses to.

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{json, Value};

use shapeshift_core::{
    ApplyMode, ChangesSpec, ColumnSpec, ColumnType, Compression, PushOutcome, Shaper, Sink,
};
use shapeshift_iceberg::IcebergSink;

fn tmp_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("ss-sync-adopt-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn col(name: &str, ty: ColumnType) -> ColumnSpec {
    ColumnSpec {
        name: name.into(),
        from: None,
        ty,
        transform: None,
        required: false,
        default: None,
    }
}

/// A step's write: `changes` merged on `id` in `ver` order, the feed's position and the sync's
/// keys recorded with them.
/// The feed a step records its position in (`of`), as the Kafka source names it.
const FEED: &str = "kafka:127.0.0.1:9/pg.public.orders";

fn step(dir: &Path, changes: &[Value], at: i64, state: &str, seed_of: &str, done: bool) {
    step_of(dir, changes, at, state, seed_of, done, FEED)
}

fn step_of(
    dir: &Path,
    changes: &[Value],
    at: i64,
    state: &str,
    seed_of: &str,
    done: bool,
    feed_of: &str,
) {
    let feed = ChangesSpec {
        preset: None,
        op: "op".into(),
        insert: vec![json!("c")],
        update: vec![json!("u")],
        delete: vec![json!("d")],
        skip: vec![],
        row: None,
        key_from: None,
        order_by: vec!["ver".into()],
        tombstone_retention: None,
    };
    let cols = vec![
        col("id", ColumnType::Int64),
        col("v", ColumnType::String),
        col("ver", ColumnType::Int64),
    ];
    let mut sh = Shaper::new(cols, false)
        .unwrap()
        .with_changes(&feed, ApplyMode::Upsert, &["id".to_string()])
        .unwrap();
    for c in changes {
        assert_eq!(sh.push(c).unwrap(), PushOutcome::Appended, "{c}");
    }
    let mut sink = IcebergSink::create_merge(
        dir,
        sh.table_schema(),
        Compression::Snappy,
        &[],
        &["id".to_string()],
    )
    .unwrap();
    sink.order_changes_by(&["ver".to_string()], 7 * 86_400_000)
        .unwrap();
    sink.set_source_position("kafka", &json!({ "at": { "0": at }, "of": feed_of }))
        .unwrap();
    let seed = json!({
        "of": { "system": "7", "database": "shop", "table": seed_of },
        "after": null, "done": done, "rows": 3,
    });
    // No seed recorded when `seed_of` is empty.
    let mut keys = vec![("shapeshift.sync.state".to_string(), state.to_string())];
    if !seed_of.is_empty() {
        keys.push(("shapeshift.sync.seed".to_string(), seed.to_string()));
    }
    sink.set_summary(&keys).unwrap();
    if let Some(b) = sh.flush().unwrap() {
        sink.write_batch(&b).unwrap();
    }
    sink.finish().unwrap();
}

/// Take the feed's name (`of`) out of the position each snapshot of a table's latest metadata
/// records, as a position an older build wrote.
fn strip_feed_of(dir: &Path) {
    let p = dir.join("metadata");
    let latest = std::fs::read_dir(&p)
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().to_string_lossy().into_owned();
            n.strip_prefix('v')?
                .strip_suffix(".metadata.json")?
                .parse::<u64>()
                .ok()
        })
        .max()
        .unwrap();
    let file = p.join(format!("v{latest}.metadata.json"));
    let mut m: Value = serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    let key = "shapeshift.source.kafka";
    let mut stripped = 0;
    for s in m["snapshots"].as_array_mut().unwrap() {
        let Some(raw) = s["summary"][key].as_str() else {
            continue;
        };
        let mut pos: Value = serde_json::from_str(raw).unwrap();
        if pos.as_object_mut().unwrap().remove("of").is_some() {
            stripped += 1;
        }
        s["summary"][key] = Value::String(pos.to_string());
    }
    assert!(stripped > 0, "the position's `of` is taken out");
    std::fs::write(&file, serde_json::to_vec_pretty(&m).unwrap()).unwrap();
}

fn c(op: &str, id: i64, v: &str, ver: i64) -> Value {
    json!({ "op": op, "id": id, "v": v, "ver": ver })
}

/// A spec of a synced table at `table` (its servers are never reached here).
fn spec(dir: &Path, table: &Path) -> PathBuf {
    let path = dir.join("spec.yaml");
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(
        &path,
        format!(
            "dataset: orders
source: {{ kafka: {{ brokers: ['127.0.0.1:9'], topic: pg.public.orders }} }}
changes: {{ preset: debezium-postgres }}
sync:
  seed:
    postgres: {{ url: 'postgres://u@127.0.0.1:9/shop', table: orders }}
schema: strict
columns:
  - {{ name: id, type: int64 }}
  - {{ name: v, type: string }}
  - {{ name: ver, type: int64 }}
output: {{ format: iceberg, path: '{}', merge_on: [id] }}
",
            table.display()
        ),
    )
    .unwrap();
    path
}

fn shapeshift(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_shapeshift"))
        .args(args)
        .output()
        .unwrap()
}

fn text(o: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[test]
fn a_level_rebuild_of_the_tables_seed_is_adopted_and_the_table_goes_on_from_it() {
    let dir = tmp_dir("adopted");
    let table = dir.join("orders");
    step(
        &table,
        &[c("c", 1, "a", 1), c("c", 2, "b", 1)],
        5,
        "level",
        "orders",
        true,
    );
    let rebuild = table.join("resync").join("r1");
    step(
        &rebuild,
        &[c("c", 1, "A", 3), c("c", 3, "C", 3), c("d", 9, "", 4)],
        40,
        "level",
        "orders",
        true,
    );
    let s = spec(&dir, &table);
    let s = s.to_str().unwrap();

    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        rebuild.to_str().unwrap(),
        "--summary-json",
    ]);
    assert!(out.status.success(), "{}", text(&out));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["command"], "sync adopt", "{v}");
    assert_eq!(v["tombstones"], 1, "{v}");
    assert_eq!(v["files_dropped"], 0, "{v}");
    assert_eq!(v["finished_earlier"], false, "{v}");
    assert!(v["data_files_added"].as_u64().unwrap() >= 1, "{v}");

    // The table says what the rebuild said: level, its seed done, the feed at 40.
    let out = shapeshift(&["sync", "status", "--spec", s, "--summary-json"]);
    assert!(out.status.success(), "{}", text(&out));
    let st: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(st["state"], "level", "{st}");
    assert_eq!(st["seed"]["remaining"], false, "{st}");
    assert_eq!(
        st["follow"]["position"],
        json!({ "at": { "0": 40 }, "of": FEED }),
        "{st}"
    );
    assert!(!rebuild.join("metadata").exists());
    assert_eq!(v["clean_up_stopped"], Value::Null, "{v}");

    // As if the removal of its metadata had stopped short, the marker left (it goes last): a
    // run again finishes it, though the rebuild is no table to check.
    std::fs::create_dir_all(rebuild.join("metadata")).unwrap();
    std::fs::write(rebuild.join("metadata").join("m-left.avro"), b"x").unwrap();
    std::fs::write(
        rebuild.join("metadata").join("adoption.json"),
        json!({ "snapshot_id": v["snapshot_id"], "base_version": 1, "files_dropped": true })
            .to_string(),
    )
    .unwrap();
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        rebuild.to_str().unwrap(),
        "--summary-json",
    ]);
    assert!(out.status.success(), "{}", text(&out));
    let again: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(again["finished_earlier"], true, "{again}");
    assert!(!rebuild.join("metadata").exists());

    // The rebuild is gone as a table, its record kept: adopting it again (a run whose first
    // answer was lost) says it was adopted, and a step into it is refused.
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        rebuild.to_str().unwrap(),
        "--summary-json",
    ]);
    assert!(out.status.success(), "{}", text(&out));
    let replay: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(replay["finished_earlier"], true, "{replay}");
    assert_eq!(replay["snapshot_id"], v["snapshot_id"], "{replay}");
    let out = shapeshift(&["sync", "--spec", s, "--into", rebuild.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("was adopted into the table"),
        "{}",
        text(&out)
    );
    // With no record, nothing is there to adopt.
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        table.join("resync").join("never").to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("no rebuild at"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_rebuild_not_level_or_not_of_the_tables_seed_is_refused() {
    let dir = tmp_dir("refused");
    let table = dir.join("orders");
    step(&table, &[c("c", 1, "a", 1)], 5, "level", "orders", true);
    let s = spec(&dir, &table);
    let s = s.to_str().unwrap();

    let behind = table.join("resync").join("behind");
    step(
        &behind,
        &[c("c", 1, "A", 3)],
        9,
        "catching-up",
        "orders",
        true,
    );
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        behind.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("step it until `level`"),
        "{}",
        text(&out)
    );

    let seeding = table.join("resync").join("seeding");
    step(&seeding, &[c("c", 1, "A", 3)], 9, "level", "orders", false);
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        seeding.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("has not finished its seed"),
        "{}",
        text(&out)
    );

    // `--into` belongs to a step, not to `sync adopt` (or any `sync` command).
    let out = shapeshift(&[
        "sync",
        "--into",
        behind.to_str().unwrap(),
        "adopt",
        "--spec",
        s,
        "--from",
        behind.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("cannot be used with"), "{}", text(&out));

    // A rebuild of the same seed following another feed.
    let elsewhere_feed = table.join("resync").join("other-feed");
    step_of(
        &elsewhere_feed,
        &[c("c", 1, "A", 3)],
        9,
        "level",
        "orders",
        true,
        "kafka:127.0.0.1:9/pg.public.refunds",
    );
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        elsewhere_feed.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("not a rebuild of this table's feed"),
        "{}",
        text(&out)
    );

    // A rebuild whose position names no feed (an older build's step): refused, as nothing shows
    // which feed it read.
    let no_feed = table.join("resync").join("no-feed");
    step_of(
        &no_feed,
        &[c("c", 1, "A", 3)],
        9,
        "level",
        "orders",
        true,
        "",
    );
    strip_feed_of(&no_feed);
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        no_feed.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("records no feed source"),
        "{}",
        text(&out)
    );

    let other = table.join("resync").join("other");
    step(&other, &[c("c", 1, "A", 3)], 9, "level", "refunds", true);
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        other.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("not a rebuild of this table"),
        "{}",
        text(&out)
    );

    // A rebuild reached through `..` from under the table is outside it.
    let outside = dir.join("elsewhere");
    step(&outside, &[c("c", 1, "A", 3)], 9, "level", "orders", true);
    let climbed = table.join("resync/../../elsewhere");
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        climbed.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    // And through a link from under the table to it.
    #[cfg(unix)]
    {
        std::fs::create_dir_all(table.join("resync")).unwrap();
        let link = table.join("resync").join("link");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        let out = shapeshift(&[
            "sync",
            "adopt",
            "--spec",
            s,
            "--from",
            link.to_str().unwrap(),
        ]);
        assert!(!out.status.success());
        assert!(text(&out).contains("`resync/`"), "{}", text(&out));
        // A link that leads nowhere yet: refused, not compared as written (it could be made to
        // lead outside later).
        let dangling = table.join("resync").join("dangling");
        std::os::unix::fs::symlink(dir.join("not-yet"), &dangling).unwrap();
        let out = shapeshift(&[
            "sync",
            "--spec",
            s,
            "--into",
            dangling.join("r1").to_str().unwrap(),
        ]);
        assert!(!out.status.success());
        assert!(text(&out).contains("`resync/`"), "{}", text(&out));
        assert!(!dir.join("not-yet").exists(), "nothing made through it");
    }
    // Under the table but not its `resync/`: its `data/`, where the table's own files are.
    let out = shapeshift(&[
        "sync",
        "--spec",
        s,
        "--into",
        table.join("data").to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    // A directory under `resync/` with files and no table: not a rebuild (an adopted one's).
    let used = table.join("resync").join("used");
    std::fs::create_dir_all(used.join("data")).unwrap();
    std::fs::write(used.join("data").join("adopted.parquet"), b"x").unwrap();
    let out = shapeshift(&["sync", "--spec", s, "--into", used.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("holds files and no table"),
        "{}",
        text(&out)
    );
    assert!(used.join("data").join("adopted.parquet").is_file());
    // The same with an empty `metadata/` (an adoption's removal that stopped after its marker):
    // still no table, and refused.
    std::fs::create_dir_all(used.join("metadata")).unwrap();
    let out = shapeshift(&["sync", "--spec", s, "--into", used.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(
        text(&out).contains("holds files and no table"),
        "{}",
        text(&out)
    );
    // A rebuild being adopted: its marker is there, so no step may race it.
    let adopting = table.join("resync").join("adopting");
    step(&adopting, &[c("c", 1, "A", 3)], 9, "level", "orders", true);
    std::fs::write(
        adopting.join("metadata").join("adoption.json"),
        r#"{"snapshot_id": 1, "base_version": 1}"#,
    )
    .unwrap();
    let out = shapeshift(&["sync", "--spec", s, "--into", adopting.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(text(&out).contains("is being adopted"), "{}", text(&out));
    // A rebuild outside the table is refused before any step reaches a server.
    let out = shapeshift(&[
        "sync",
        "--spec",
        s,
        "--into",
        dir.join("elsewhere").to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    let out = shapeshift(&[
        "sync",
        "--spec",
        s,
        "--into",
        table.join("resync/../../elsewhere").to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A table whose position names no feed (an older build's): not compared, and the rebuild's,
/// which names its feed, becomes the table's, so the table's next step is held to it.
#[test]
fn a_table_whose_position_names_no_feed_takes_the_rebuilds() {
    let dir = tmp_dir("older-table");
    let table = dir.join("orders");
    step_of(&table, &[c("c", 1, "a", 1)], 5, "level", "orders", true, "");
    strip_feed_of(&table);
    let rebuild = table.join("resync").join("r1");
    step(&rebuild, &[c("c", 1, "A", 3)], 40, "level", "orders", true);
    let s = spec(&dir, &table);
    let s = s.to_str().unwrap();
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        rebuild.to_str().unwrap(),
    ]);
    assert!(out.status.success(), "{}", text(&out));
    let out = shapeshift(&["sync", "status", "--spec", s, "--summary-json"]);
    assert!(out.status.success(), "{}", text(&out));
    let st: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        st["follow"]["position"],
        json!({ "at": { "0": 40 }, "of": FEED }),
        "{st}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_rebuild_of_a_table_that_records_no_seed_is_refused() {
    let dir = tmp_dir("unseeded");
    let table = dir.join("orders");
    step(&table, &[c("c", 1, "a", 1)], 5, "level", "", true);
    let rebuild = table.join("resync").join("r1");
    step(&rebuild, &[c("c", 1, "A", 3)], 9, "level", "refunds", true);
    let s = spec(&dir, &table);
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s.to_str().unwrap(),
        "--from",
        rebuild.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("records no seed"), "{}", text(&out));
    assert!(rebuild.join("metadata").is_dir(), "nothing adopted");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn insecure_catalog_for_a_table_in_no_catalog_is_refused_before_anything_is_made() {
    // `--insecure-catalog` lets a catalog's credentials go over plain http: a resync of a table
    // in no catalog has none to send, and refuses it as `shape` does, making no rebuild.
    let dir = tmp_dir("insecure");
    let table = dir.join("orders");
    step(&table, &[c("c", 1, "a", 1)], 5, "level", "orders", true);
    let s = spec(&dir, &table);
    let s = s.to_str().unwrap();
    let into = table.join("resync").join("r1");
    let into = into.to_str().unwrap();
    let out = shapeshift(&["sync", "--spec", s, "--into", into, "--insecure-catalog"]);
    assert!(!out.status.success());
    assert!(text(&out).contains("in no catalog"), "{}", text(&out));
    assert!(!table.join("resync").exists(), "no rebuild made");
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        into,
        "--insecure-catalog",
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("in no catalog"), "{}", text(&out));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_climb_through_a_resync_directory_not_made_yet_is_refused() {
    // No `resync/` yet: `<table>/resync/../data/x` cannot be resolved, and is refused for its
    // `..` before anything is.
    let dir = tmp_dir("climb");
    let table = dir.join("orders");
    step(&table, &[c("c", 1, "a", 1)], 5, "level", "orders", true);
    assert!(!table.join("resync").exists());
    let s = spec(&dir, &table);
    let s = s.to_str().unwrap();
    let climb = table.join("resync").join("..").join("data").join("x");
    let out = shapeshift(&["sync", "--spec", s, "--into", climb.to_str().unwrap()]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    let out = shapeshift(&[
        "sync",
        "adopt",
        "--spec",
        s,
        "--from",
        climb.to_str().unwrap(),
    ]);
    assert!(!out.status.success());
    assert!(text(&out).contains("`resync/`"), "{}", text(&out));
    assert!(!table.join("data").join("x").exists());
    // A `resync/` that is a link: every rebuild under it would lie outside the table.
    #[cfg(unix)]
    {
        let elsewhere = dir.join("elsewhere-resync");
        std::fs::create_dir_all(&elsewhere).unwrap();
        std::os::unix::fs::symlink(&elsewhere, table.join("resync")).unwrap();
        let into = table.join("resync").join("r1");
        let out = shapeshift(&["sync", "--spec", s, "--into", into.to_str().unwrap()]);
        assert!(!out.status.success());
        assert!(text(&out).contains("is a link"), "{}", text(&out));
        assert!(!elsewhere.join("r1").exists(), "nothing made through it");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
