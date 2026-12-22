//! The Postgres source against a real server. Skipped unless `SS_POSTGRES_URL` names one
//! (`postgres://postgres@127.0.0.1:5432/ssdb`, its password in `SHAPESHIFT_POSTGRES_PASSWORD`):
//! the progress gate as a loop, both read modes, a late commit inside the lookback, the types,
//! and a bounded run that stops fetching.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use shapeshift_core::{Bounds, Position, PostgresSourceSpec, Source};
use shapeshift_source_postgres::{
    PostgresOptions, PostgresSource, SeedKey, PASSWORD_ENV, SLOT_TIMEOUT,
};

fn url() -> Option<String> {
    let url = std::env::var("SS_POSTGRES_URL").ok();
    // Where the server is meant to be there (the workflow that starts it sets this), a
    // missing one must not pass as a skip.
    if url.is_none() && std::env::var_os("SS_LIVE_REQUIRED").is_some() {
        panic!("SS_POSTGRES_URL is not set, and SS_LIVE_REQUIRED says the server is there");
    }
    url
}

fn admin() -> postgres::Client {
    let mut c: postgres::Config = url().unwrap().parse().unwrap();
    c.password(std::env::var(PASSWORD_ENV).unwrap());
    c.connect(postgres::NoTls).unwrap()
}

/// A login role of the test's own, signing in with the password the source reads (the server may
/// ask for one), and a URL that signs in as it. What the test sets on it is its own: the tests
/// running beside it keep the server's role as it was.
fn own_role(db: &mut postgres::Client, role: &str) -> String {
    let password = std::env::var(PASSWORD_ENV).unwrap().replace('\'', "''");
    db.batch_execute(&format!(
        "DO $$ BEGIN
           IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN
             CREATE ROLE {role} LOGIN;
           END IF;
         END $$;
         ALTER ROLE {role} PASSWORD '{password}';"
    ))
    .unwrap();
    let base = url().unwrap();
    let (scheme, rest) = base.split_once("://").unwrap();
    let (_, host) = rest.split_once('@').expect("the test URL names its user");
    format!("{scheme}://{role}@{host}")
}

fn table_spec(table: &str, cursor: &str) -> PostgresSourceSpec {
    PostgresSourceSpec {
        url: url().unwrap(),
        table: Some(table.into()),
        cursor: Some(cursor.into()),
        ..PostgresSourceSpec::default()
    }
}

struct Table {
    rows: BTreeMap<String, Value>,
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

    fn run(&mut self, s: &PostgresSourceSpec, bounds: &Bounds) -> shapeshift_core::Result<u64> {
        let mut src = PostgresSource::new(s, PostgresOptions::default())?;
        let recs: Vec<Value> = src
            .open(self.position.clone(), bounds.clone())?
            .collect::<Result<_, _>>()?;
        for r in recs {
            self.rows.insert(r["id"].to_string(), r);
        }
        let (position, progress) = src.outcome().expect("drained");
        self.position = position;
        self.runs.push(progress.new);
        Ok(progress.new)
    }

    fn drain(&mut self, s: &PostgresSourceSpec, bounds: &Bounds) -> shapeshift_core::Result<()> {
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

fn fresh(c: &mut postgres::Client, table: &str, rows: i64, minute: &str) {
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table}; \
         CREATE TABLE {table} (id bigint PRIMARY KEY, updated_at timestamptz NOT NULL, amount int); \
         CREATE INDEX ON {table} (updated_at); \
         INSERT INTO {table} SELECT i, timestamptz '2026-11-01 00:00:00+00' + ({minute}) * interval '1 minute', \
         i % 97 FROM generate_series(0, {} ) AS i;",
        rows - 1
    ))
    .unwrap();
}

#[test]
fn ten_thousand_rows_at_one_value_are_pulled_a_thousand_at_a_time() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "gate_one_value", 10_000, "0");
    c.batch_execute(
        "INSERT INTO gate_one_value SELECT i, timestamptz '2026-11-01 00:00:00+00' + (i - 9999) * interval '1 minute', 1 \
         FROM generate_series(10000, 10049) AS i",
    )
    .unwrap();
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

    let q = |max_tie| PostgresSourceSpec {
        url: url().unwrap(),
        query: Some(
            "SELECT * FROM gate_one_value WHERE updated_at >= :cursor ORDER BY updated_at".into(),
        ),
        cursor: Some("updated_at".into()),
        start: Some("2026-01-01".into()),
        max_tie: Some(max_tie),
        ..PostgresSourceSpec::default()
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
    fresh(&mut c, "orders_inc", 500, "i / 5");
    let s = table_spec("orders_inc", "updated_at");
    let mut t = Table::new();
    t.drain(&s, &limit(120)).unwrap();
    assert_eq!(t.rows.len(), 500);
    c.batch_execute(
        "UPDATE orders_inc SET amount = amount + 1000, updated_at = timestamptz '2026-11-01 03:20:00+00' WHERE id % 10 = 0; \
         INSERT INTO orders_inc SELECT i, timestamptz '2026-11-01 03:20:00+00' + (i % 7) * interval '1 minute', 1 \
         FROM generate_series(500, 599) AS i;",
    )
    .unwrap();
    t.drain(&s, &limit(120)).unwrap();
    assert_eq!(t.rows.len(), 600);
    assert_eq!(t.rows["10"]["amount"], json!(1010));
    assert_eq!(t.rows["10"]["updated_at"], json!("2026-11-01T03:20:00Z"));

    let mut q = PostgresSourceSpec {
        url: url().unwrap(),
        query: Some(
            "SELECT * FROM orders_inc WHERE updated_at >= :cursor ORDER BY updated_at, id".into(),
        ),
        cursor: Some("updated_at".into()),
        tiebreak: Some("id".into()),
        ..PostgresSourceSpec::default()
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
    fresh(&mut c, "late_commit", 50, "i");
    let mut slow = admin();
    let mut tx = slow.transaction().unwrap();
    tx.batch_execute(
        "INSERT INTO late_commit VALUES (900, timestamptz '2026-11-01 00:45:00+00', 1)",
    )
    .unwrap();
    let mut s = table_spec("late_commit", "updated_at");
    s.lookback = Some("10m".into());
    let mut t = Table::new();
    t.drain(&s, &Bounds::default()).unwrap();
    assert!(!t.rows.contains_key("900"), "not committed yet");
    tx.commit().unwrap();
    t.drain(&s, &Bounds::default()).unwrap();
    assert!(t.rows.contains_key("900"));
}

/// A table of changes as the trigger and outbox recipes make one: `seq` drawn as the row is
/// written, `txid` its transaction's id.
fn changes_table(c: &mut postgres::Client, table: &str) {
    c.batch_execute(&format!(
        "DROP TABLE IF EXISTS {table}; \
         CREATE TABLE {table} ( \
           seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
           txid xid8 NOT NULL DEFAULT pg_current_xact_id(), \
           op text NOT NULL, id bigint NOT NULL, row jsonb);"
    ))
    .unwrap();
}

/// One run of `s` from `position`: the `seq` of each row read, in order, and where it stopped.
fn read_changes(
    s: &PostgresSourceSpec,
    position: Option<Position>,
    bounds: Bounds,
) -> (Vec<i64>, Option<Position>) {
    let mut src = PostgresSource::new(s, PostgresOptions::default()).unwrap();
    let recs: Vec<Value> = src
        .open(position, bounds)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let (position, _) = src.outcome().expect("drained");
    (
        recs.iter().map(|r| r["seq"].as_i64().unwrap()).collect(),
        position,
    )
}

/// Runs of `s` from `*position` until they have read `want` (the horizon is the whole server's:
/// a transaction open anywhere, a test's beside this one, holds it back for a while), each from
/// where the last stopped. Fails on a row read out of turn, or after half a minute.
fn read_until(
    s: &PostgresSourceSpec,
    position: &mut Option<Position>,
    bounds: &Bounds,
    want: &[i64],
) {
    let mut got = Vec::new();
    let until = Instant::now() + Duration::from_secs(30);
    while got.len() < want.len() {
        assert!(Instant::now() < until, "read {got:?} of {want:?}");
        let (seqs, next) = read_changes(s, position.clone(), bounds.clone());
        if seqs.is_empty() {
            std::thread::sleep(Duration::from_millis(100));
            continue;
        }
        got.extend(seqs);
        assert_eq!(&got[..], &want[..got.len().min(want.len())], "out of turn");
        *position = next;
    }
    assert_eq!(got, want);
}

#[test]
fn a_table_of_changes_read_to_its_settled_horizon_misses_no_late_commit() {
    let Some(_) = url() else { return };
    let mut c = admin();
    changes_table(&mut c, "changes_horizon");
    c.batch_execute(
        "INSERT INTO changes_horizon (op, id, row) VALUES \
         ('c', 1, '{\"id\": 1}'), ('c', 2, '{\"id\": 2}'), ('u', 1, '{\"id\": 1}');",
    )
    .unwrap();
    // A slow transaction draws `seq` 4 and holds it; a later one draws 5 and commits first.
    let mut slow = admin();
    let mut tx = slow.transaction().unwrap();
    tx.batch_execute("INSERT INTO changes_horizon (op, id, row) VALUES ('u', 2, '{}')")
        .unwrap();
    c.batch_execute("INSERT INTO changes_horizon (op, id, row) VALUES ('d', 1, null)")
        .unwrap();

    let mut s = table_spec("changes_horizon", "txid");
    s.horizon = true;
    // Read to the horizon: the slow transaction is still running, so nothing at or past it is
    // read, its own change or the later one that committed.
    let mut position = None;
    read_until(&s, &mut position, &Bounds::default(), &[1, 2, 3]);
    let (seqs, _) = read_changes(&s, position.clone(), Bounds::default());
    assert!(
        seqs.is_empty(),
        "nothing past the slow transaction: {seqs:?}"
    );
    // A plain cursor on `seq` would have read 5 now, and never 4: it skips the late commit.
    let mut plain = table_spec("changes_horizon", "seq");
    plain.strict = true;
    let (plain_seqs, plain_position) = read_changes(&plain, None, Bounds::default());
    assert_eq!(plain_seqs, [1, 2, 3, 5]);

    tx.commit().unwrap();
    // Committed: the horizon passes both, and they are read in their transactions' order.
    read_until(&s, &mut position, &Bounds::default(), &[4, 5]);
    let (seqs, _) = read_changes(&s, position.clone(), Bounds::default());
    assert!(seqs.is_empty(), "{seqs:?}");
    let (plain_seqs, _) = read_changes(&plain, plain_position, Bounds::default());
    assert!(
        plain_seqs.is_empty(),
        "the plain cursor never reads 4: {plain_seqs:?}"
    );

    // A bounded run stops anywhere and goes on from there, one transaction's rows in key order.
    c.batch_execute(
        "BEGIN; \
         INSERT INTO changes_horizon (op, id, row) VALUES ('c', 7, '{}'), ('c', 8, '{}'), \
           ('c', 9, '{}'); \
         COMMIT;",
    )
    .unwrap();
    read_until(&s, &mut position, &limit(1), &[6, 7, 8]);
}

#[test]
fn a_settled_horizon_is_refused_on_a_column_that_is_no_transaction_id_or_a_table_with_no_key() {
    let Some(_) = url() else { return };
    let mut c = admin();
    changes_table(&mut c, "changes_horizon_refused");
    let refused = |cursor: &str| {
        let mut s = table_spec("changes_horizon_refused", cursor);
        s.horizon = true;
        let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
        match src.open(None, Bounds::default()) {
            Ok(rows) => rows.collect::<Result<Vec<_>, _>>().unwrap_err(),
            Err(e) => e,
        }
        .to_string()
    };
    let e = refused("seq");
    assert!(
        e.contains("an `xid8`") && e.contains("is of type int8"),
        "{e}"
    );
    let e = refused("nope");
    assert!(
        e.contains("an `xid8`") && e.contains("has no column `nope`"),
        "{e}"
    );
    // A position past the server's horizon was read under other transaction ids (a restore, a
    // new server): its changes since would sort below it, never read.
    let mut s = table_spec("changes_horizon_refused", "txid");
    s.horizon = true;
    let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let ahead = Some(Position::At(json!(1u64 << 60)));
    let e = match src.open(ahead, Bounds::default()) {
        Ok(rows) => rows.collect::<Result<Vec<_>, _>>().unwrap_err(),
        Err(e) => e,
    }
    .to_string();
    assert!(
        e.contains("at or past the server's settled horizon") && e.contains("new table"),
        "{e}"
    );
    // A plain cursor on a transaction id would skip a late commit: refused without `horizon`.
    let s = table_spec("changes_horizon_refused", "txid");
    let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let e = match src.open(None, Bounds::default()) {
        Ok(rows) => rows.collect::<Result<Vec<_>, _>>().unwrap_err(),
        Err(e) => e,
    }
    .to_string();
    assert!(
        e.contains("is a transaction id") && e.contains("horizon: true"),
        "{e}"
    );
    c.batch_execute(
        "DROP TABLE IF EXISTS changes_no_key; \
         CREATE TABLE changes_no_key (txid xid8 NOT NULL DEFAULT pg_current_xact_id(), op text);",
    )
    .unwrap();
    let mut s = table_spec("changes_no_key", "txid");
    s.horizon = true;
    let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let e = match src.open(None, Bounds::default()) {
        Ok(rows) => rows.collect::<Result<Vec<_>, _>>().unwrap_err(),
        Err(e) => e,
    }
    .to_string();
    assert!(e.contains("primary key"), "{e}");
}

#[test]
fn types_map_and_unreadable_or_unordered_columns_are_refused() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.batch_execute(
        "DROP TABLE IF EXISTS typed; DROP TYPE IF EXISTS mood; CREATE TYPE mood AS ENUM ('ok', 'sad'); \
         CREATE TABLE typed (id int PRIMARY KEY, flag bool, big bigint, price numeric(10,2), d date, \
         ts timestamptz, t time, j jsonb, m mood, s text, u uuid, f real, raw bytea); \
         INSERT INTO typed VALUES (1, true, 9223372036854775807, 12.50, '2026-02-03', \
         '2026-11-01 06:39:00.12+00', '10:30:00', '{\"a\": [1]}', 'sad', 'héllo', \
         'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', 1.1, '\\x78');",
    )
    .unwrap();
    let q = |sql: &str| PostgresSourceSpec {
        url: url().unwrap(),
        query: Some(sql.into()),
        ..PostgresSourceSpec::default()
    };
    let mut src = PostgresSource::new(
        &q("SELECT id, flag, big, price, d, ts, t, j, m, s, u, f FROM typed"),
        PostgresOptions::default(),
    )
    .unwrap();
    let rows: Vec<Value> = src
        .open(None, Bounds::default())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows[0],
        json!({"id": 1, "flag": true, "big": 9223372036854775807i64, "price": "12.50", "d": "2026-02-03",
               "ts": "2026-11-01T06:39:00.120000Z", "t": "10:30:00", "j": {"a": [1]}, "m": "sad",
               "s": "héllo", "u": "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "f": 1.1})
    );
    let mut src =
        PostgresSource::new(&q("SELECT id, raw FROM typed"), PostgresOptions::default()).unwrap();
    let e = src.open(None, Bounds::default()).err().unwrap().to_string();
    assert!(e.contains("raw") && e.contains("encode"), "{e}");

    // A text key is no tiebreak: the table is read whole groups at a time.
    c.batch_execute(
        "DROP TABLE IF EXISTS text_key; CREATE TABLE text_key (id text PRIMARY KEY, updated_at timestamptz NOT NULL, price numeric); \
         INSERT INTO text_key SELECT CASE WHEN i % 2 = 0 THEN 'a' ELSE 'B' END || lpad(i::text, 3, '0'), \
         timestamptz '2026-11-01 00:00:00+00' + (i / 40) * interval '1 minute', i FROM generate_series(0, 119) AS i;",
    )
    .unwrap();
    let mut src = PostgresSource::new(
        &table_spec("text_key", "updated_at"),
        PostgresOptions::default(),
    )
    .unwrap();
    let got: Vec<Value> = src
        .open(None, limit(10))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(got.len(), 40, "the first group, read whole");
    let refuse = |s: PostgresSourceSpec| {
        let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
        src.open(None, Bounds::default()).err().unwrap().to_string()
    };
    let mut tq = q("SELECT * FROM text_key WHERE updated_at >= :cursor ORDER BY updated_at, id");
    tq.cursor = Some("updated_at".into());
    tq.tiebreak = Some("id".into());
    tq.start = Some("2026-01-01".into());
    let e = refuse(tq);
    assert!(e.contains("`id`") && e.contains("collation"), "{e}");
    let mut nq = q("SELECT * FROM text_key WHERE price >= :cursor ORDER BY price");
    nq.cursor = Some("price".into());
    nq.start = Some("0".into());
    let e = refuse(nq);
    assert!(e.contains("numeric"), "{e}");
}

#[test]
fn a_bounded_run_stops_fetching() {
    let Some(_) = url() else { return };
    let mut c = admin();
    fresh(&mut c, "big_read", 200_000, "i");
    // Its own session name, so the check below sees only this read.
    let mut s = table_spec("big_read", "updated_at");
    let base = url().unwrap();
    let sep = if base.contains('?') { '&' } else { '?' };
    s.url = format!("{base}{sep}application_name=ss_big_read");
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
    // The read's connection goes once it stops fetching.
    let mut open = 1i64;
    for _ in 0..40 {
        open = c
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ss_big_read'",
                &[],
            )
            .unwrap()
            .get(0);
        if open == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(open, 0);
}

#[test]
fn a_key_with_include_columns_is_a_tiebreak_and_a_resume_inside_a_group_replays_the_lookback() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.batch_execute(
        "DROP TABLE IF EXISTS inc_key; \
         CREATE TABLE inc_key (id bigint, updated_at timestamptz NOT NULL, amount int, PRIMARY KEY (id) INCLUDE (amount)); \
         INSERT INTO inc_key SELECT i, timestamptz '2026-11-01 00:10:00+00', 1 FROM generate_series(0, 99) AS i;",
    )
    .unwrap();
    let mut s = table_spec("inc_key", "updated_at");
    s.lookback = Some("5m".into());
    // A bound inside the group of 100 at one value: only a tiebreak lets the run stop there.
    let mut t = Table::new();
    t.run(&s, &limit(30)).unwrap();
    assert_eq!(t.runs, vec![30]);
    assert!(
        matches!(t.position, Some(Position::Inside(_, _))),
        "{:?}",
        t.position
    );
    // A row commits late, 3 minutes behind the position: inside its lookback.
    c.batch_execute("INSERT INTO inc_key VALUES (900, timestamptz '2026-11-01 00:07:00+00', 1)")
        .unwrap();
    t.drain(&s, &limit(30)).unwrap();
    assert!(
        t.rows.contains_key("900"),
        "the late row is read when resuming inside the group"
    );
    assert_eq!(t.rows.len(), 101);
}

#[test]
fn an_unqualified_table_is_named_as_it_resolves_so_a_changed_search_path_is_caught() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.batch_execute(
        "DROP SCHEMA IF EXISTS sp_a CASCADE; DROP SCHEMA IF EXISTS sp_b CASCADE; \
         CREATE SCHEMA sp_a; CREATE SCHEMA sp_b; \
         CREATE TABLE sp_a.moving (id int PRIMARY KEY, updated_at timestamptz NOT NULL); \
         CREATE TABLE sp_b.moving (id int PRIMARY KEY, updated_at timestamptz NOT NULL);",
    )
    .unwrap();
    // The path that moves is a role of the test's own: a test beside it that signs in meanwhile
    // keeps the server role's path, and finds its tables where it made them.
    let role = own_role(&mut c, "ss_search_path");
    c.batch_execute(
        "GRANT USAGE ON SCHEMA sp_a, sp_b TO ss_search_path; \
         GRANT SELECT ON sp_a.moving, sp_b.moving TO ss_search_path; \
         ALTER ROLE ss_search_path SET search_path TO sp_a, public;",
    )
    .unwrap();
    let s = PostgresSourceSpec {
        url: role.clone(),
        ..table_spec("moving", "updated_at")
    };
    let q = PostgresSourceSpec {
        url: role,
        query: Some("SELECT * FROM moving WHERE updated_at >= :cursor ORDER BY updated_at".into()),
        cursor: Some("updated_at".into()),
        start: Some("2026-01-01".into()),
        ..PostgresSourceSpec::default()
    };
    c.batch_execute(
        "INSERT INTO sp_a.moving VALUES (1, '2026-11-01T00:00:00Z'); \
         INSERT INTO sp_b.moving VALUES (2, '2026-11-01T00:00:00Z');",
    )
    .unwrap();
    let mut src_a = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let a = src_a.identity();
    let qa = PostgresSource::new(&q, PostgresOptions::default())
        .unwrap()
        .identity();
    c.batch_execute("ALTER ROLE ss_search_path SET search_path TO sp_b, public")
        .unwrap();
    let src_b = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let b = src_b.identity();
    let qb = PostgresSource::new(&q, PostgresOptions::default())
        .unwrap()
        .identity();
    // The source resolved under sp_a reads sp_a's table though the role's path has moved on:
    // the read is bound to the relation its identity names.
    let read: Vec<Value> = src_a
        .open(None, Bounds::default())
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    c.batch_execute("ALTER ROLE ss_search_path RESET search_path")
        .unwrap();
    assert!(
        a.contains("table sp_a.moving") && b.contains("table sp_b.moving"),
        "{a} / {b}"
    );
    assert_eq!(read.len(), 1, "{read:?}");
    assert_eq!(read[0]["id"], 1, "{read:?}");
    // The position one recorded is refused for the other, table and query alike.
    let recorded = json!({"at": "2026-11-01T00:00:00Z", "of": a});
    assert!(shapeshift_core::resume_from(Some(recorded), &src_b).is_err());
    assert_ne!(
        qa, qb,
        "a query's identity names the search path it resolves through"
    );
    // With the default path neither schema is on it: the run fails, naming the table.
    let mut gone = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    let e = gone
        .open(None, Bounds::default())
        .err()
        .expect("refused")
        .to_string();
    assert!(e.contains("no table `moving`"), "{e}");
    c.batch_execute("DROP SCHEMA sp_a CASCADE; DROP SCHEMA sp_b CASCADE; DROP ROLE ss_search_path")
        .unwrap();
}

#[test]
fn a_run_dropped_part_way_cancels_the_fetch_the_server_is_slow_to_answer() {
    let Some(base) = url() else { return };
    let sep = if base.contains('?') { '&' } else { '?' };
    // Row 601 takes 30 s: the second fetch (rows 501-1000) stalls there.
    let s = PostgresSourceSpec {
        url: format!("{base}{sep}application_name=ss_cancel"),
        query: Some(
            "SELECT g AS id, timestamptz '2026-01-01 00:00:00+00' + g * interval '1 second' \
             AS updated_at FROM generate_series(1, 2000) g, \
             LATERAL (SELECT 1 FROM pg_sleep(CASE WHEN g = 601 THEN 30 ELSE 0 END)) s \
             WHERE timestamptz '2026-01-01 00:00:00+00' + g * interval '1 second' >= :cursor"
                .into(),
        ),
        cursor: Some("updated_at".into()),
        start: Some("2026-01-01".into()),
        ..PostgresSourceSpec::default()
    };
    let mut src = PostgresSource::new(&s, PostgresOptions::default()).unwrap();
    // A run that stops reading part-way (the caller gave up on it) drops its iterator while
    // the reader waits on that fetch.
    let mut it = src.open(None, Bounds::default()).unwrap();
    for _ in 0..50 {
        it.next().unwrap().unwrap();
    }
    std::thread::sleep(Duration::from_millis(500));
    drop(it);
    // The session goes in seconds, not when the stalled fetch would have returned.
    let mut admin = admin();
    let t = Instant::now();
    loop {
        let n: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ss_cancel'",
                &[],
            )
            .unwrap()
            .get(0);
        if n == 0 {
            break;
        }
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "the stalled fetch kept its session open"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_float_cursor_reads_and_resumes_past_values_that_are_not_finite() {
    let Some(_) = url() else { return };
    let mut c = admin();
    c.batch_execute(
        "DROP TABLE IF EXISTS floaty; \
         CREATE TABLE floaty (id int PRIMARY KEY, v float8 NOT NULL); \
         INSERT INTO floaty VALUES (1, '-Infinity'), (2, 1.0), (3, 'Infinity'), (4, 'NaN');",
    )
    .unwrap();
    let s = table_spec("floaty", "v");
    let mut t = Table::new();
    assert_eq!(t.run(&s, &Bounds::default()).unwrap(), 4);
    // The last value is NaN, which Postgres orders above Infinity.
    let at = match &t.position {
        Some(Position::At(v)) | Some(Position::Inside(v, _)) => v.clone(),
        None => Value::Null,
    };
    assert_eq!(at, json!("NaN"), "{:?}", t.position);
    // The run resumes from there: a new NaN row lands, and the rows before it are not re-read.
    c.batch_execute("INSERT INTO floaty VALUES (5, 'NaN')")
        .unwrap();
    t.run(&s, &Bounds::default()).unwrap();
    assert!(t.rows.contains_key("5"), "{:?}", t.rows.keys());
    assert_eq!(t.rows.len(), 5);
}

/// Page `table`'s seed to its end, `chunk` rows a step, and return every row read in order,
/// with how many steps it took. `between` runs after each step, as a table changing while the
/// seed pages.
fn seed_all(table: &str, chunk: u64, mut between: impl FnMut(usize)) -> (Vec<Value>, usize) {
    let spec = PostgresSourceSpec {
        url: url().unwrap(),
        table: Some(table.into()),
        ..PostgresSourceSpec::default()
    };
    let src = PostgresSource::new(&spec, PostgresOptions::default()).unwrap();
    let mut after: Option<Vec<String>> = None;
    let mut key: Option<SeedKey> = None;
    let mut rows = Vec::new();
    for step in 1..10_000 {
        let c = src
            .seed_chunk(after.as_deref(), key.as_ref(), chunk)
            .unwrap();
        assert!(c.rows.len() as u64 <= chunk);
        rows.extend(c.rows);
        if c.last.is_some() {
            after = c.last;
            key = Some(c.key);
        }
        between(step);
        if c.done {
            return (rows, step);
        }
    }
    panic!("the seed never ended");
}

#[test]
fn a_seed_pages_any_primary_key_in_the_databases_own_order() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    // A composite key whose text part sorts by an ICU collation (`b` after `A`, before `C`),
    // which no byte order matches.
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_composite;
         CREATE TABLE ss_seed_composite (
             region text COLLATE \"en-US-x-icu\" NOT NULL,
             n int NOT NULL,
             amount numeric(10, 2),
             PRIMARY KEY (region, n));
         INSERT INTO ss_seed_composite
             SELECT r, n, n * 1.5 FROM unnest(array['b', 'A', 'C', 'a', 'B']) r,
                                       generate_series(1, 23) n;",
    )
    .unwrap();
    let (rows, steps) = seed_all("ss_seed_composite", 10, |_| {});
    assert_eq!(rows.len(), 5 * 23);
    assert_eq!(steps, 12, "115 rows, 10 a step, the last step short");
    let want: Vec<(String, i64)> = db
        .query(
            "SELECT region, n FROM ss_seed_composite ORDER BY region, n",
            &[],
        )
        .unwrap()
        .iter()
        .map(|r| (r.get(0), r.get::<_, i32>(1) as i64))
        .collect();
    let got: Vec<(String, i64)> = rows
        .iter()
        .map(|r| {
            (
                r["region"].as_str().unwrap().to_string(),
                r["n"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(got, want, "every row once, in the database's order");
    assert_eq!(
        rows[0]["amount"],
        json!("1.50"),
        "a row as the source reads any row"
    );

    // A uuid key, and rows added while the seed pages: one behind it (a follow's to bring)
    // and one ahead (read by a later step).
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_uuid;
         CREATE TABLE ss_seed_uuid (id uuid PRIMARY KEY, v int);
         INSERT INTO ss_seed_uuid
             SELECT ('00000000-0000-0000-0000-' || lpad(to_hex(n * 4096), 12, '0'))::uuid, n
             FROM generate_series(1, 40) n;",
    )
    .unwrap();
    let mut late = admin();
    let (rows, _) = seed_all("ss_seed_uuid", 7, |step| {
        if step == 2 {
            late.batch_execute(
                "INSERT INTO ss_seed_uuid VALUES
                     ('00000000-0000-0000-0000-000000000001', -1),
                     ('ffffffff-0000-0000-0000-000000000000', 99)",
            )
            .unwrap();
        }
    });
    let vs: Vec<i64> = rows.iter().map(|r| r["v"].as_i64().unwrap()).collect();
    assert_eq!(vs.len(), 41, "the 40, and the one ahead of the seed");
    assert_eq!(vs.last(), Some(&99));
    assert!(!vs.contains(&-1), "behind the seed: not read again");

    // A timestamp key reads back to the microsecond, and pages by it.
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_ts;
         CREATE TABLE ss_seed_ts (at timestamptz PRIMARY KEY);
         INSERT INTO ss_seed_ts
             SELECT timestamptz '2026-01-01 00:00:00+00' + n * interval '1.000001 second'
             FROM generate_series(1, 30) n;",
    )
    .unwrap();
    let (rows, _) = seed_all("ss_seed_ts", 4, |_| {});
    assert_eq!(rows.len(), 30);

    // No primary key: refused, by name.
    db.batch_execute("DROP TABLE IF EXISTS ss_seed_nokey; CREATE TABLE ss_seed_nokey (v int);")
        .unwrap();
    let spec = PostgresSourceSpec {
        url: url().unwrap(),
        table: Some("ss_seed_nokey".into()),
        ..PostgresSourceSpec::default()
    };
    let e = PostgresSource::new(&spec, PostgresOptions::default())
        .unwrap()
        .seed_chunk(None, None, 10)
        .unwrap_err()
        .to_string();
    assert!(e.contains("has no primary key"), "{e}");
}

#[test]
fn a_seed_whose_primary_key_changed_is_refused_not_resumed_on_other_columns() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_rekeyed;
         CREATE TABLE ss_seed_rekeyed (a int NOT NULL, b int NOT NULL, PRIMARY KEY (a, b));
         INSERT INTO ss_seed_rekeyed VALUES (1, 100), (2, 0);",
    )
    .unwrap();
    let spec = PostgresSourceSpec {
        url: url().unwrap(),
        table: Some("ss_seed_rekeyed".into()),
        ..PostgresSourceSpec::default()
    };
    let src = PostgresSource::new(&spec, PostgresOptions::default()).unwrap();
    let first = src.seed_chunk(None, None, 1).unwrap();
    assert_eq!(first.key.columns, ["a", "b"]);
    assert_eq!(first.key.types, ["integer", "integer"]);
    let after = first.last.unwrap();
    // The same columns, the other way round: `(b, a) > (1, 100)` would skip the row `(2, 0)`.
    db.batch_execute(
        "ALTER TABLE ss_seed_rekeyed DROP CONSTRAINT ss_seed_rekeyed_pkey;
         ALTER TABLE ss_seed_rekeyed ADD PRIMARY KEY (b, a);",
    )
    .unwrap();
    let Err(e) = src.seed_chunk(Some(&after), Some(&first.key), 1) else {
        panic!("a seed on the other key was not refused");
    };
    let e = e.to_string();
    assert!(e.contains("the key changed since the seed began"), "{e}");
    assert!(e.contains("(a, b)") && e.contains("(b, a)"), "{e}");
    // A position that does not name its key (a checkpoint without `key`) is refused too: it
    // could be of either key.
    let Err(e) = src.seed_chunk(Some(&after), None, 1) else {
        panic!("a position without its key was not refused");
    };
    assert!(e.to_string().contains("does not record which of"), "{e}");
    db.batch_execute("DROP TABLE ss_seed_rekeyed").unwrap();
}

#[test]
fn a_seed_whose_key_collation_changed_is_refused_not_resumed_in_another_order() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    // Under "C", `B` sorts before `a`; under ICU, after it.
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_recollated;
         CREATE TABLE ss_seed_recollated (k text COLLATE \"C\" PRIMARY KEY);
         INSERT INTO ss_seed_recollated VALUES ('B'), ('a');",
    )
    .unwrap();
    let spec = PostgresSourceSpec {
        url: url().unwrap(),
        table: Some("ss_seed_recollated".into()),
        ..PostgresSourceSpec::default()
    };
    let src = PostgresSource::new(&spec, PostgresOptions::default()).unwrap();
    let first = src.seed_chunk(None, None, 1).unwrap();
    assert_eq!(first.rows, [json!({"k": "B"})]);
    assert_eq!(first.key.types, ["text COLLATE pg_catalog.\"C\""]);
    let after = first.last.unwrap();
    // The same column, compared otherwise: `k > 'B'` would now skip `a`, and the seed end.
    db.batch_execute(
        "ALTER TABLE ss_seed_recollated ALTER COLUMN k TYPE text COLLATE \"en-US-x-icu\"",
    )
    .unwrap();
    let Err(e) = src.seed_chunk(Some(&after), Some(&first.key), 1) else {
        panic!("a seed on the recollated key was not refused");
    };
    let e = e.to_string();
    assert!(e.contains("the key changed since the seed began"), "{e}");
    assert!(e.contains("\"C\"") && e.contains("en-US-x-icu"), "{e}");
    db.batch_execute("DROP TABLE ss_seed_recollated").unwrap();
}

#[test]
fn a_float_key_pages_in_full_whatever_the_sessions_float_digits() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    // A role whose sessions round floats to 15 digits (a URL may not set `options`):
    // `1.0000000000000002` would read as `1`, and the next chunk would start before it again.
    db.batch_execute(
        "DROP TABLE IF EXISTS ss_seed_floats;
         CREATE TABLE ss_seed_floats (k float8 PRIMARY KEY);
         INSERT INTO ss_seed_floats VALUES (1.0), (1.0000000000000002), (1.0000000000000004);",
    )
    .unwrap();
    let url = own_role(&mut db, "ss_rounding");
    db.batch_execute(
        "ALTER ROLE ss_rounding SET extra_float_digits = 0; \
         GRANT SELECT ON ss_seed_floats TO ss_rounding;",
    )
    .unwrap();
    let spec = PostgresSourceSpec {
        url,
        table: Some("ss_seed_floats".into()),
        ..PostgresSourceSpec::default()
    };
    let src = PostgresSource::new(&spec, PostgresOptions::default()).unwrap();
    let (mut after, mut key, mut keys) = (None, None, Vec::new());
    for _ in 0..10 {
        let c = src.seed_chunk(after.as_deref(), key.as_ref(), 1).unwrap();
        for r in &c.rows {
            keys.push(r["k"].clone());
        }
        if c.done {
            break;
        }
        after = c.last;
        key = Some(c.key);
    }
    db.batch_execute("DROP TABLE ss_seed_floats; DROP ROLE ss_rounding")
        .unwrap();
    assert_eq!(
        keys,
        [
            json!(1.0),
            json!(1.0000000000000002),
            json!(1.0000000000000004)
        ]
    );
}

/// Drops its replication slot however the test ends: one left behind would keep WAL on the
/// test server for good. Its own connection, and no panic, as it may run while one unwinds.
/// (The CLI's live tests have the same guard in `tests/common`: no test crate is shared.)
struct SlotGuard(postgres::Config, String);

impl Drop for SlotGuard {
    fn drop(&mut self) {
        if let Ok(mut db) = self.0.connect(postgres::NoTls) {
            let _ = db.execute(
                "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name = $1",
                &[&self.1],
            );
        }
    }
}

/// A replication slot as a sync step reads it, by a plain login role (the seed's, with no
/// replication right): the WAL it keeps, against the server's cap, whether a reader is attached,
/// and a slot the server does not have.
#[test]
fn a_replication_slot_says_what_wal_it_keeps_for_its_capture() {
    if url().is_none() {
        return;
    }
    let mut db = admin();
    let drop_slot = |db: &mut postgres::Client, name: &str| {
        db.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
             WHERE slot_name = $1",
            &[&name],
        )
        .unwrap();
    };
    let physical = "ss_test_slot_physical";
    drop_slot(&mut db, physical);
    db.execute(
        "SELECT pg_create_physical_replication_slot($1, true)",
        &[&physical],
    )
    .unwrap();
    let admin_config = || {
        let mut c: postgres::Config = url().unwrap().parse().unwrap();
        if let Ok(p) = std::env::var(PASSWORD_ENV) {
            c.password(p);
        }
        c
    };
    let _physical = SlotGuard(admin_config(), physical.into());
    let logical_level = db
        .query_one("SHOW wal_level", &[])
        .unwrap()
        .get::<_, String>(0)
        == "logical";
    let logical = "ss_test_slot_logical";
    if logical_level {
        drop_slot(&mut db, logical);
        db.execute(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput')",
            &[&logical],
        )
        .unwrap();
    }
    let _logical = SlotGuard(admin_config(), logical.into());
    // WAL written after the slots began keeping it: about 5 MB.
    db.batch_execute(
        "CREATE TABLE IF NOT EXISTS ss_slot_fill (x text);
         INSERT INTO ss_slot_fill SELECT repeat('x', 1000) FROM generate_series(1, 5000);",
    )
    .unwrap();
    let reader = own_role(&mut db, "ss_slot_reader");
    let source = PostgresSource::new(
        &PostgresSourceSpec {
            url: reader,
            table: Some("ss_slot_fill".into()),
            ..PostgresSourceSpec::default()
        },
        PostgresOptions::default(),
    )
    .unwrap();
    let capped = db
        .query_one("SHOW max_slot_wal_keep_size", &[])
        .unwrap()
        .get::<_, String>(0)
        != "-1";

    let s = source.slot(physical, SLOT_TIMEOUT).unwrap();
    assert!(!s.standby);
    let r = s.slot.expect("the slot is there");
    assert_eq!((r.kind.as_str(), r.active), ("physical", false), "{r:?}");
    assert_eq!(r.wal_status.as_deref(), Some("reserved"), "{r:?}");
    assert!(r.retained_bytes.unwrap() > 4_000_000, "{r:?}");
    assert_eq!(
        r.unconfirmed_bytes, None,
        "a physical slot confirms nothing"
    );
    assert_eq!(r.safe_wal_size_bytes.is_some(), capped, "{r:?}");
    if logical_level {
        let r = source
            .slot(logical, SLOT_TIMEOUT)
            .unwrap()
            .slot
            .expect("the slot is there");
        assert_eq!(r.kind, "logical");
        assert!(r.retained_bytes.unwrap() > 4_000_000, "{r:?}");
        assert!(r.unconfirmed_bytes.unwrap() > 4_000_000, "{r:?}");
    }
    // A slot the server does not have: the capture's was dropped, or is on another server.
    let none = source.slot("ss_no_such_slot", SLOT_TIMEOUT).unwrap();
    assert_eq!((none.standby, none.slot), (false, None));
}
