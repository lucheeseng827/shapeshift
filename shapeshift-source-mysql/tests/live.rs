//! The MySQL source against a real server. Skipped unless `SS_MYSQL_URL` names one
//! (`mysql://root@127.0.0.1:3306/ssdb`, its password in `SHAPESHIFT_MYSQL_PASSWORD`): the
//! position rules' progress gate (RELEASE-0.6 M5) as a loop, both read modes, a late commit
//! inside the lookback, the type mapping, and a bounded run that stops the server's read.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use mysql::prelude::Queryable;
use serde_json::{json, Value};
use shapeshift_core::{Bounds, MysqlSourceSpec, Position, Source};
use shapeshift_source_mysql::{MysqlOptions, MysqlSource, Seeded, PASSWORD_ENV};

fn url() -> Option<String> {
    let url = std::env::var("SS_MYSQL_URL").ok();
    // Where the server is meant to be there (the workflow that starts it sets this), a
    // missing one must not pass as a skip.
    if url.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_MYSQL_URL is not set, and SS_LIVE_REQUIRED says the server is there");
    }
    url
}

/// A connection for setting up the data, as the same user. In UTC, as the source reads, whatever
/// the server's own zone (which a test may change while others run).
fn admin() -> mysql::Conn {
    let opts = mysql::OptsBuilder::from_opts(mysql::Opts::from_url(&url().unwrap()).unwrap())
        .pass(std::env::var(PASSWORD_ENV).ok())
        .prefer_socket(false);
    let mut c = mysql::Conn::new(opts).unwrap();
    c.query_drop("SET time_zone = '+00:00'").unwrap();
    c
}

fn table_spec(table: &str, cursor: &str) -> MysqlSourceSpec {
    MysqlSourceSpec {
        url: url().unwrap(),
        table: Some(table.into()),
        cursor: Some(cursor.into()),
        ..MysqlSourceSpec::default()
    }
}

/// Runs, as an upsert by `id` would land them.
struct Table {
    rows: BTreeMap<i64, Value>,
    position: Option<Position>,
    runs: Vec<u64>,
}

impl Table {
    fn new() -> Self {
        Table {
            rows: BTreeMap::new(),
            position: None,
            runs: Vec::new(),
        }
    }

    fn run(&mut self, s: &MysqlSourceSpec, bounds: &Bounds) -> shapeshift_core::Result<u64> {
        let mut src = MysqlSource::new(s, MysqlOptions::default())?;
        let recs: Vec<Value> = src
            .open(self.position.clone(), bounds.clone())?
            .collect::<Result<_, _>>()?;
        for r in recs {
            self.rows.insert(r["id"].as_i64().unwrap(), r);
        }
        let (position, progress) = src.outcome().expect("drained");
        self.position = position;
        self.runs.push(progress.new);
        Ok(progress.new)
    }

    fn drain(&mut self, s: &MysqlSourceSpec, bounds: &Bounds) -> shapeshift_core::Result<()> {
        for _ in 0..200 {
            if self.run(s, bounds)? == 0 {
                return Ok(());
            }
        }
        panic!("the runs never ran dry: {:?}", self.runs);
    }
}

fn limit(n: u64) -> Bounds {
    Bounds {
        max_records: Some(n),
        ..Bounds::default()
    }
}

/// Insert `n` rows `(id, updated_at = at + i / per minute, amount)` in batches.
fn fill(c: &mut mysql::Conn, table: &str, ids: std::ops::Range<i64>, minute: impl Fn(i64) -> i64) {
    let ids: Vec<i64> = ids.collect();
    for chunk in ids.chunks(1000) {
        let values: Vec<String> = chunk
            .iter()
            .map(|i| {
                format!(
                    "({i}, TIMESTAMP('2026-11-01') + INTERVAL {} MINUTE, {})",
                    minute(*i),
                    i % 97
                )
            })
            .collect();
        c.query_drop(format!(
            "INSERT INTO {table} (id, updated_at, amount) VALUES {}",
            values.join(",")
        ))
        .unwrap();
    }
}

fn fresh(c: &mut mysql::Conn, table: &str) {
    c.query_drop(format!("DROP TABLE IF EXISTS {table}"))
        .unwrap();
    c.query_drop(format!(
        "CREATE TABLE {table} (id BIGINT PRIMARY KEY, updated_at DATETIME(6) NOT NULL, amount INT, \
         KEY (updated_at))"
    ))
    .unwrap();
}

#[test]
fn ten_thousand_rows_at_one_value_are_pulled_a_thousand_at_a_time() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "gate_one_value");
    fill(&mut c, "gate_one_value", 0..10_000, |_| 0);
    fill(&mut c, "gate_one_value", 10_000..10_050, |i| i - 9_999);

    // A table: its primary key is the tiebreak, so each run stops inside the group.
    let s = table_spec("gate_one_value", "updated_at");
    let mut t = Table::new();
    t.drain(&s, &limit(1000)).unwrap();
    assert_eq!(t.rows.len(), 10_050);
    assert!(t.runs.iter().all(|n| *n <= 1000), "{:?}", t.runs);
    assert_eq!(
        t.runs.iter().sum::<u64>(),
        10_050,
        "each row new once: {:?}",
        t.runs
    );

    // A query with no tiebreak must read the group whole: past max_tie the run fails, naming
    // the fix; under it, it finishes.
    let q = |max_tie| MysqlSourceSpec {
        url: url().unwrap(),
        query: Some(
            "SELECT id, updated_at, amount FROM gate_one_value WHERE updated_at >= :cursor \
             ORDER BY updated_at"
                .into(),
        ),
        cursor: Some("updated_at".into()),
        start: Some("2026-01-01".into()),
        max_tie: Some(max_tie),
        ..MysqlSourceSpec::default()
    };
    let e = Table::new()
        .run(&q(5_000), &limit(1000))
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("more than 5000") && e.contains("tiebreak"),
        "{e}"
    );
    let mut t = Table::new();
    t.drain(&q(20_000), &limit(1000)).unwrap();
    assert_eq!(t.rows.len(), 10_050);
}

#[test]
fn incremental_runs_pick_up_updates_and_new_rows_and_a_query_needs_a_start() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "orders_inc");
    fill(&mut c, "orders_inc", 0..500, |i| i / 5);
    let s = table_spec("orders_inc", "updated_at");
    let mut t = Table::new();
    t.drain(&s, &limit(120)).unwrap();
    assert_eq!(t.rows.len(), 500);
    // Updates move rows to a later minute; new rows arrive.
    c.query_drop("UPDATE orders_inc SET amount = amount + 1000, updated_at = TIMESTAMP('2026-11-01') + INTERVAL 200 MINUTE WHERE id % 10 = 0").unwrap();
    fill(&mut c, "orders_inc", 500..600, |i| 200 + i % 7);
    t.drain(&s, &limit(120)).unwrap();
    assert_eq!(t.rows.len(), 600);
    assert_eq!(t.rows[&10]["amount"], json!(1010), "the update landed");
    assert_eq!(t.rows[&10]["updated_at"], json!("2026-11-01T03:20:00Z"));

    // A query's first run needs a start.
    let mut q = MysqlSourceSpec {
        url: url().unwrap(),
        query: Some(
            "SELECT * FROM orders_inc WHERE updated_at >= :cursor ORDER BY updated_at, id".into(),
        ),
        cursor: Some("updated_at".into()),
        tiebreak: Some("id".into()),
        ..MysqlSourceSpec::default()
    };
    let e = Table::new()
        .run(&q, &Bounds::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("start"), "{e}");
    q.start = Some("2026-11-01 00:00:00".into());
    let mut t = Table::new();
    t.drain(&q, &limit(77)).unwrap();
    assert_eq!(t.rows.len(), 600);
    // A query that does not order by its cursor is caught, not trusted.
    q.query = Some("SELECT * FROM orders_inc WHERE updated_at >= :cursor ORDER BY id".into());
    let e = Table::new()
        .run(&q, &Bounds::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("not in the ascending order"), "{e}");
}

#[test]
fn a_row_committed_late_inside_the_lookback_is_landed() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "late_commit");
    fill(&mut c, "late_commit", 0..50, |i| i);
    // A transaction writes a row stamped minute 45, and commits only after a run has read
    // past it.
    let mut slow = admin();
    slow.query_drop("START TRANSACTION").unwrap();
    slow.query_drop(
        "INSERT INTO late_commit VALUES (900, TIMESTAMP('2026-11-01') + INTERVAL 45 MINUTE, 1)",
    )
    .unwrap();
    let mut s = table_spec("late_commit", "updated_at");
    s.lookback = Some("10m".into());
    let mut t = Table::new();
    t.drain(&s, &Bounds::default()).unwrap();
    assert!(!t.rows.contains_key(&900), "not committed yet");
    slow.query_drop("COMMIT").unwrap();
    // 4 minutes behind the position (49): inside the 10-minute lookback.
    t.drain(&s, &Bounds::default()).unwrap();
    assert!(t.rows.contains_key(&900));
    // A lookback is a duration: a numeric cursor fails the first run.
    let mut n = table_spec("late_commit", "id");
    n.lookback = Some("10m".into());
    assert!(Table::new().run(&n, &Bounds::default()).is_err());
}

#[test]
fn types_map_and_binary_columns_are_refused() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.query_drop("DROP TABLE IF EXISTS typed").unwrap();
    c.query_drop(
        "CREATE TABLE typed (id INT PRIMARY KEY, flag TINYINT(1), big BIGINT UNSIGNED, price DECIMAL(10,2), \
         d DATE, ts TIMESTAMP(3), t TIME, j JSON, e ENUM('a','b'), s VARCHAR(20), y YEAR, b BIT(1), \
         f DOUBLE, blobby BLOB)",
    )
    .unwrap();
    c.query_drop(
        "INSERT INTO typed VALUES (1, 1, 18446744073709551615, 12.50, '2026-02-03', \
         '2026-11-01 06:39:00.120', '-26:03:04', '{\"a\": [1]}', 'b', 'héllo', 2026, b'1', 1.5, 'x')",
    )
    .unwrap();
    let q = |sql: &str| MysqlSourceSpec {
        url: url().unwrap(),
        query: Some(sql.into()),
        ..MysqlSourceSpec::default()
    };
    let mut src = MysqlSource::new(
        &q("SELECT id, flag, big, price, d, ts, t, j, e, s, y, b, f FROM typed"),
        MysqlOptions::default(),
    )
    .unwrap();
    let rows: Vec<Value> = src
        .open(None, Bounds::default())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows[0],
        json!({"id": 1, "flag": true, "big": 18446744073709551615u64, "price": "12.50", "d": "2026-02-03",
               "ts": "2026-11-01T06:39:00.120000Z", "t": "-26:03:04", "j": {"a": [1]}, "e": "b",
               "s": "héllo", "y": 2026, "b": true, "f": 1.5})
    );
    let mut src =
        MysqlSource::new(&q("SELECT id, blobby FROM typed"), MysqlOptions::default()).unwrap();
    let e = src.open(None, Bounds::default()).err().unwrap().to_string();
    assert!(e.contains("blobby") && e.contains("HEX"), "{e}");
    let mut src = MysqlSource::new(
        &q("SELECT id, HEX(blobby) AS blobby FROM typed"),
        MysqlOptions::default(),
    )
    .unwrap();
    let rows: Vec<Value> = src
        .open(None, Bounds::default())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(rows[0]["blobby"], json!("78"));
}

#[test]
fn a_bounded_run_stops_the_servers_read_instead_of_draining_it() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "big_read");
    fill(&mut c, "big_read", 0..200_000, |i| i);
    let s = table_spec("big_read", "updated_at");
    let started = Instant::now();
    let mut t = Table::new();
    t.run(&s, &limit(10)).unwrap();
    assert_eq!(t.runs, vec![10]);
    assert_eq!(
        t.position,
        Some(Position::Inside(json!("2026-11-01T00:09:00Z"), json!(9)))
    );
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "took {:?}",
        started.elapsed()
    );
    // The killed read is gone from the server (KILL QUERY returns before its target notices,
    // so this waits a little).
    let mut open: i64 = 1;
    for _ in 0..40 {
        open = c.query_first("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE INFO LIKE 'SELECT * FROM `big_read`%'").unwrap().unwrap();
        if open == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(open, 0);
}

#[test]
fn a_text_key_is_no_tiebreak_and_text_or_decimal_cursors_are_refused() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.query_drop("DROP TABLE IF EXISTS text_key").unwrap();
    c.query_drop(
        "CREATE TABLE text_key (id VARCHAR(10) PRIMARY KEY, updated_at DATETIME NOT NULL, price DECIMAL(8,2)) \
         COLLATE utf8mb4_0900_ai_ci",
    )
    .unwrap();
    // Under a case-insensitive collation MySQL orders `a` before `B`; bytes would not.
    let rows: Vec<String> = (0..120)
        .map(|i| {
            let id = if i % 2 == 0 {
                format!("a{i:03}")
            } else {
                format!("B{i:03}")
            };
            format!(
                "('{id}', TIMESTAMP('2026-11-01') + INTERVAL {} MINUTE, {i}.50)",
                i / 40
            )
        })
        .collect();
    c.query_drop(format!("INSERT INTO text_key VALUES {}", rows.join(",")))
        .unwrap();
    // Read without a tiebreak: every bounded run finishes its group, and every row lands.
    let s = table_spec("text_key", "updated_at");
    let mut src = MysqlSource::new(&s, MysqlOptions::default()).unwrap();
    let got: Vec<Value> = src
        .open(None, limit(10))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(got.len(), 40, "the first group, read whole");
    assert!(matches!(src.outcome().unwrap().0, Some(Position::At(_))));
    let q = |sql: &str, cursor: &str, tiebreak: Option<&str>| MysqlSourceSpec {
        url: url().unwrap(),
        query: Some(sql.into()),
        cursor: Some(cursor.into()),
        tiebreak: tiebreak.map(String::from),
        start: Some("0".into()),
        ..MysqlSourceSpec::default()
    };
    let refuse = |s: MysqlSourceSpec| {
        let mut src = MysqlSource::new(&s, MysqlOptions::default()).unwrap();
        src.open(None, Bounds::default()).err().unwrap().to_string()
    };
    let e = refuse(q(
        "SELECT * FROM text_key WHERE updated_at >= :cursor ORDER BY updated_at, id",
        "updated_at",
        Some("id"),
    ));
    assert!(e.contains("`id`") && e.contains("collation"), "{e}");
    let e = refuse(q(
        "SELECT * FROM text_key WHERE price >= :cursor ORDER BY price",
        "price",
        None,
    ));
    assert!(e.contains("DECIMAL"), "{e}");
}

#[test]
fn a_resume_inside_a_group_replays_the_lookback_below_it() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "inside_lookback");
    fill(&mut c, "inside_lookback", 0..100, |_| 10);
    let mut s = table_spec("inside_lookback", "updated_at");
    s.lookback = Some("5m".into());
    let mut t = Table::new();
    t.run(&s, &limit(30)).unwrap();
    assert!(
        matches!(t.position, Some(Position::Inside(_, _))),
        "{:?}",
        t.position
    );
    c.query_drop(
        "INSERT INTO inside_lookback VALUES (900, TIMESTAMP('2026-11-01') + INTERVAL 7 MINUTE, 1)",
    )
    .unwrap();
    t.drain(&s, &limit(30)).unwrap();
    assert!(
        t.rows.contains_key(&900),
        "the late row is read when resuming inside the group"
    );
    assert_eq!(t.rows.len(), 101);
}

/// Every chunk of a seed after `after`, until one says it is done: each row's `(region, id)`.
fn seed_all(src: &MysqlSource, chunk: u64) -> (Vec<Value>, Vec<usize>) {
    let mut rows = Vec::new();
    let mut sizes = Vec::new();
    let (mut after, mut key) = (None::<Vec<String>>, None);
    for _ in 0..1000 {
        let c = src
            .seed_chunk(after.as_deref(), key.as_ref(), chunk)
            .unwrap();
        sizes.push(c.rows.len());
        rows.extend(c.rows);
        if c.done {
            return (rows, sizes);
        }
        after = c.last;
        key = Some(c.key);
    }
    panic!("the seed never ended: {sizes:?}");
}

/// A test's tables, dropped however the test ends.
struct Dropping(&'static [&'static str]);

impl Drop for Dropping {
    fn drop(&mut self) {
        let mut c = admin();
        for t in self.0 {
            let _ = c.query_drop(format!("DROP TABLE IF EXISTS {t}"));
        }
    }
}

/// A seed pages by any primary key in the key's own types: a composite key of text under a
/// case-insensitive collation (`a`, `B`, `c`, which bytes order otherwise) and an unsigned
/// bigint past 2^63 (whose neighbours are one double), and a datetime with microseconds. Every
/// row once, in the server's order of the key; a key changed since, a position without its key,
/// a table with no key and a key no seed pages by are refused.
#[test]
fn a_seed_pages_any_primary_key_in_its_own_types() {
    let Some(_) = url() else { return };
    let _tables = Dropping(&["seed_keys", "seed_times", "seed_refused"]);
    let mut c = admin();
    c.query_drop(
        "DROP TABLE IF EXISTS seed_keys; \
         CREATE TABLE seed_keys (region VARCHAR(8) COLLATE utf8mb4_0900_ai_ci NOT NULL, \
           id BIGINT UNSIGNED NOT NULL, amount DECIMAL(10,2), note TEXT, \
           PRIMARY KEY (region, id))",
    )
    .unwrap();
    let top: u64 = 18_446_744_073_709_551_000;
    for region in ["a", "B", "c"] {
        for n in 0..17u64 {
            c.exec_drop(
                "INSERT INTO seed_keys VALUES (?, ?, ?, ?)",
                (
                    region,
                    top + n * 3,
                    format!("{n}.25"),
                    format!("{region}-{n}"),
                ),
            )
            .unwrap();
        }
    }
    let spec = MysqlSourceSpec {
        url: url().unwrap(),
        table: Some("seed_keys".into()),
        ..MysqlSourceSpec::default()
    };
    let src = MysqlSource::new(&spec, MysqlOptions::default()).unwrap();
    let id = src.seed_identity().unwrap();
    assert!(id.table.ends_with(".seed_keys"), "{id}");
    let (rows, sizes) = seed_all(&src, 7);
    assert_eq!(rows.len(), 51, "every row once: {sizes:?}");
    let want: Vec<(String, u64)> = c
        .query("SELECT region, id FROM seed_keys ORDER BY region, id")
        .unwrap();
    let got: Vec<(String, u64)> = rows
        .iter()
        .map(|r| {
            (
                r["region"].as_str().unwrap().to_string(),
                r["id"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, want, "in the key's order, as the server orders it");
    assert_eq!(got[0].0, "a");
    assert_eq!(got[17].0, "B", "the collation's order, not the bytes'");
    assert_eq!(rows[0]["amount"], json!("0.25"), "a decimal as its text");
    // The key as a position records it: text with its collation, an integer without the
    // display width a server before 8.0.19 shows.
    assert_eq!(
        src.seed_chunk(None, None, 1).unwrap().key.types,
        ["varchar(8) COLLATE utf8mb4_0900_ai_ci", "bigint unsigned"]
    );

    // Read again by key, each part bound in its column's type (a verify's second read): an
    // unsigned id past 2^63, and a key the table has not, which gives no row.
    let key = src.seed_chunk(None, None, 1).unwrap().key;
    let again = src
        .rows_by_key(
            &[
                vec!["B".into(), (top + 3).to_string()],
                vec!["a".into(), "1".into()],
            ],
            &key,
        )
        .unwrap();
    assert_eq!(again.len(), 1, "{again:?}");
    assert_eq!(
        (&again[0]["region"], again[0]["id"].as_u64()),
        (&json!("B"), Some(top + 3))
    );
    // Read under another key than the table's, a key's text would be compared otherwise.
    let other = shapeshift_source_mysql::SeedKey {
        columns: vec!["id".into()],
        types: vec!["bigint unsigned".into()],
    };
    let e = src
        .rows_by_key(&[vec!["1".into()]], &other)
        .unwrap_err()
        .to_string();
    assert!(e.contains("cannot be read again"), "{e}");

    // A primary is read without being told it may be. (A server that looks like a replica is
    // held off: the unit tests take each sign, and `sync_mysql` sets `read_only` on a server
    // no other test of its runs against; here other tests may write meanwhile.)
    assert!(matches!(
        src.seed_chunk_checked(None, None, 5, false, None).unwrap(),
        Seeded::Chunk(c) if c.rows.len() == 5
    ));

    // A key changed since the seed began: another collation, or a position without its key.
    let first = src.seed_chunk(None, None, 5).unwrap();
    c.query_drop("ALTER TABLE seed_keys MODIFY region VARCHAR(8) COLLATE utf8mb4_bin NOT NULL")
        .unwrap();
    let e = src
        .seed_chunk(first.last.as_deref(), Some(&first.key), 5)
        .unwrap_err()
        .to_string();
    assert!(e.contains("the key changed since the seed began"), "{e}");
    let e = src
        .seed_chunk(first.last.as_deref(), None, 5)
        .unwrap_err()
        .to_string();
    assert!(e.contains("does not record which"), "{e}");

    // A datetime key, its microseconds kept from one chunk to the next.
    c.query_drop(
        "DROP TABLE IF EXISTS seed_times; \
         CREATE TABLE seed_times (at DATETIME(6) NOT NULL PRIMARY KEY, v INT)",
    )
    .unwrap();
    for n in 0..20 {
        c.exec_drop(
            "INSERT INTO seed_times VALUES (TIMESTAMP('2026-12-01 10:00:00') + INTERVAL ? MICROSECOND, ?)",
            (n, n),
        )
        .unwrap();
    }
    let times = MysqlSourceSpec {
        table: Some("seed_times".into()),
        ..spec.clone()
    };
    let (rows, _) = seed_all(
        &MysqlSource::new(&times, MysqlOptions::default()).unwrap(),
        3,
    );
    let vs: Vec<i64> = rows.iter().map(|r| r["v"].as_i64().unwrap()).collect();
    assert_eq!(vs, (0..20).collect::<Vec<_>>());

    // Refused: no primary key; a key no seed pages by; a column a seed's read would add.
    for (ddl, says) in [
        (
            "DROP TABLE IF EXISTS seed_refused; CREATE TABLE seed_refused (id INT)",
            "no primary key",
        ),
        (
            "DROP TABLE IF EXISTS seed_refused; \
             CREATE TABLE seed_refused (k DOUBLE NOT NULL PRIMARY KEY)",
            "does not page exactly",
        ),
        (
            "DROP TABLE IF EXISTS seed_refused; \
             CREATE TABLE seed_refused (id INT PRIMARY KEY, __shapeshift_seed_key_0 INT)",
            "which a seed's read adds",
        ),
        // A key on a column's prefix: its index cannot order the seed by the column.
        (
            "DROP TABLE IF EXISTS seed_refused; \
             CREATE TABLE seed_refused (t VARCHAR(64) NOT NULL, PRIMARY KEY (t(8)))",
            "the first 8 characters of `t`",
        ),
        // A zero date in a date key (written where the mode allowed it): bound back, MySQL
        // casts it to NULL, and the seed would end there.
        (
            "DROP TABLE IF EXISTS seed_refused; SET SESSION sql_mode = ''; \
             CREATE TABLE seed_refused (d DATE NOT NULL PRIMARY KEY); \
             INSERT INTO seed_refused VALUES ('0000-00-00'), ('2026-01-01'); \
             SET SESSION sql_mode = DEFAULT",
            "holds a zero date (0000-00-00)",
        ),
    ] {
        c.query_drop(ddl).unwrap();
        let s = MysqlSourceSpec {
            table: Some("seed_refused".into()),
            ..spec.clone()
        };
        let e = MysqlSource::new(&s, MysqlOptions::default())
            .unwrap()
            .seed_chunk(None, None, 5)
            .unwrap_err()
            .to_string();
        assert!(e.contains(says), "{says}: {e}");
    }
}

/// A `TIMESTAMP` key pages in UTC whatever the server's zone: in one that keeps daylight saving,
/// the hour clocks go back repeats its local times (02:00 to 02:59 in Berlin, twice), so a seed
/// that read and bound its key in that zone would skip or repeat rows there. The server is set
/// to that zone only where it is this run's alone (`SS_MYSQL_ALLOW_GLOBAL_CHANGES`: the zone is
/// the server's, every new session's), and set back however the test ends; elsewhere the keys
/// page in the server's own zone. Where the server has no zone tables, `+05:00` stands in: the
/// rows are still read as UTC.
#[test]
fn a_timestamp_key_pages_in_utc_whatever_the_servers_zone() {
    let Some(_) = url() else { return };
    struct Zone(String);
    impl Drop for Zone {
        fn drop(&mut self) {
            let mut c = admin();
            // The zone as the server gave it, as a literal (zone names hold neither a quote nor a
            // backslash); a server left in another zone says so.
            let set = format!("SET GLOBAL time_zone = '{}'", self.0.replace('\'', "''"));
            if let Err(e) = c.query_drop(&set) {
                eprintln!(
                    "could not set the server's time_zone back to {}: {e}",
                    self.0
                );
            }
            let _ = c.query_drop("DROP TABLE IF EXISTS seed_stamps");
        }
    }
    let mut c = admin();
    let was: String = c.query_first("SELECT @@global.time_zone").unwrap().unwrap();
    let _zone = Zone(was);
    c.query_drop(
        "DROP TABLE IF EXISTS seed_stamps; \
         CREATE TABLE seed_stamps (at TIMESTAMP(3) NOT NULL PRIMARY KEY, v INT)",
    )
    .unwrap();
    // Every ten minutes from 00:00 to 01:50 UTC on 25 October 2026: in Berlin, 02:00 to 02:50
    // summer time and then 02:00 to 02:50 winter time.
    for n in 0..12 {
        c.exec_drop(
            "INSERT INTO seed_stamps VALUES (TIMESTAMP('2026-10-25 00:00:00') + INTERVAL ? MINUTE, ?)",
            (n * 10, n),
        )
        .unwrap();
    }
    let zone = if std::env::var_os("SS_MYSQL_ALLOW_GLOBAL_CHANGES").is_none() {
        "its own zone (SS_MYSQL_ALLOW_GLOBAL_CHANGES is not set)"
    } else if c
        .query_drop("SET GLOBAL time_zone = 'Europe/Berlin'")
        .is_ok()
    {
        "Europe/Berlin"
    } else {
        c.query_drop("SET GLOBAL time_zone = '+05:00'").unwrap();
        "+05:00"
    };
    let spec = MysqlSourceSpec {
        url: url().unwrap(),
        table: Some("seed_stamps".into()),
        ..MysqlSourceSpec::default()
    };
    let (rows, sizes) = seed_all(
        &MysqlSource::new(&spec, MysqlOptions::default()).unwrap(),
        3,
    );
    let vs: Vec<i64> = rows.iter().map(|r| r["v"].as_i64().unwrap()).collect();
    assert_eq!(
        vs,
        (0..12).collect::<Vec<_>>(),
        "server in {zone}: {sizes:?}"
    );
    let at = rows[6]["at"].as_str().unwrap_or_default();
    assert!(
        at.starts_with("2026-10-25T01:00:00"),
        "server in {zone}: {at}"
    );
}

/// A server without a system variable answers 1193 (`ER_UNKNOWN_SYSTEM_VARIABLE`): the one error
/// on reading `super_read_only` that a seed takes for a server without it (MariaDB), and goes on.
#[test]
fn an_unknown_system_variable_is_error_1193() {
    let Some(_) = url() else { return };
    match admin().query_first::<Option<i64>, _>("SELECT @@global.shapeshift_no_such_variable") {
        Err(mysql::Error::MySqlError(e)) => assert_eq!(e.code, 1193, "{e}"),
        other => panic!("{other:?}"),
    }
}
