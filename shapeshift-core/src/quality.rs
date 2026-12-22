//! Quality rules (`quality:`): what a run asks of every row it writes, checked as the rows
//! stream, in bounded memory, like drift.
//!
//! A rule names an output column (or, for `unique`, columns) and what its value must be:
//!
//! | Rule | A row fails it when |
//! |---|---|
//! | `not_null` | the column is null |
//! | `unique` | the columns' values were already written by this run |
//! | `range` | the value is below `min` or above `max` (each inclusive, either optional) |
//! | `accepted_values` | the value is none of `values` |
//! | `matches` | a string does not match `pattern` (a regular expression) |
//! | `max_lateness` | an event time is older than the run's start less `lateness` |
//!
//! A null passes every rule but `not_null`; a `unique` key with a null in it is no repeat, as
//! in SQL. Rules read the row as it would be written: after its column's `from`, transform and
//! coercion, so a rule sees what the table would hold.
//!
//! Each rule has a policy: `warn` (the default: count, and report), `quarantine` (the row is
//! not written; it goes to the rejects sidecar with the rule it broke) or `error` (the run
//! fails on it, and commits nothing). A row that breaks several rules is counted against
//! each; the strongest policy among them decides what happens to it.
//!
//! This checks one run's rows. It is not a history of a table's quality, nor an alert: those
//! are a control plane's, which reads each run's report.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::hash::{BuildHasher, BuildHasherDefault, Hasher};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Result, ShapeError};
use crate::shaper::{coerce_value, Cell};
use crate::types::ColumnType;

/// Keys a `unique` rule keeps, a hash of each: 18 MiB held, and 27 MiB at the most while the
/// set last grows. Past it, a run's later rows are not checked for uniqueness, and the rule's
/// report says so (`truncated`), so a bounded-memory run stays one.
pub const MAX_UNIQUE_KEYS: usize = 1_000_000;

/// Distinct failing values a rule's report keeps as examples.
pub const MAX_EXAMPLES: usize = 3;

/// The characters of a failing string a report keeps: a report says which value, not all of
/// a long one.
pub const MAX_VALUE_CHARS: usize = 256;

/// What a broken rule does to its row.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub enum QualityPolicy {
    /// Count it, and report it. The row is written.
    #[default]
    Warn,
    /// The row is not written: it is rejected, into the rejects sidecar, with the rule.
    Quarantine,
    /// The run fails, and commits nothing.
    Error,
}

/// A kind of rule.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RuleKind {
    NotNull,
    Unique,
    Range,
    AcceptedValues,
    Matches,
    MaxLateness,
}

impl RuleKind {
    pub fn word(self) -> &'static str {
        match self {
            RuleKind::NotNull => "not_null",
            RuleKind::Unique => "unique",
            RuleKind::Range => "range",
            RuleKind::AcceptedValues => "accepted_values",
            RuleKind::Matches => "matches",
            RuleKind::MaxLateness => "max_lateness",
        }
    }
}

/// One rule, as a spec writes it.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct QualityRule {
    pub rule: RuleKind,
    /// The name the report gives it. Default: the rule and its column, `range(amount)`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The output column every rule but `unique` reads.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column: Option<String>,
    /// `unique`'s columns. Default: `output.merge_on`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    /// `range`'s bounds, each inclusive, either optional: values of the column's type.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<Value>,
    /// `accepted_values`'s values: of the column's type.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub values: Vec<Value>,
    /// `matches`'s regular expression. It matches anywhere in the value: anchor it (`^…$`) to
    /// match the whole.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    /// `max_lateness`'s bound: how far before the run's start an event time may be (`15m`,
    /// `36h`, `7d`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lateness: Option<String>,
    #[serde(default)]
    pub policy: QualityPolicy,
}

impl QualityRule {
    /// The columns the rule reads: `unique`'s, or the one the others name.
    pub fn columns_read<'a>(&'a self, merge_on: &'a [String]) -> Vec<&'a str> {
        match self.rule {
            RuleKind::Unique if self.columns.is_empty() => {
                merge_on.iter().map(String::as_str).collect()
            }
            RuleKind::Unique => self.columns.iter().map(String::as_str).collect(),
            _ => self.column.iter().map(String::as_str).collect(),
        }
    }

    /// The name the report gives the rule.
    pub fn display_name(&self, merge_on: &[String]) -> String {
        match &self.name {
            Some(n) => n.clone(),
            None => format!(
                "{}({})",
                self.rule.word(),
                self.columns_read(merge_on).join(", ")
            ),
        }
    }

    /// What the rule needs, without the schema: its fields, its pattern, its lateness.
    fn validate(&self, i: usize, merge_on: &[String]) -> Result<()> {
        let at = format!("`quality[{i}]` ({})", self.rule.word());
        let bad = |m: String| Err(ShapeError::Spec(format!("{at}: {m}")));
        let given = [
            ("columns", !self.columns.is_empty()),
            ("min", self.min.is_some()),
            ("max", self.max.is_some()),
            ("values", !self.values.is_empty()),
            ("pattern", self.pattern.is_some()),
            ("lateness", self.lateness.is_some()),
        ];
        let takes: &[&str] = match self.rule {
            RuleKind::NotNull => &[],
            RuleKind::Unique => &["columns"],
            RuleKind::Range => &["min", "max"],
            RuleKind::AcceptedValues => &["values"],
            RuleKind::Matches => &["pattern"],
            RuleKind::MaxLateness => &["lateness"],
        };
        if let Some((field, _)) = given.iter().find(|(f, set)| *set && !takes.contains(f)) {
            return bad(format!("`{field}` is not one of its fields"));
        }
        match (self.rule, &self.column) {
            (RuleKind::Unique, Some(_)) => {
                return bad("names its columns as `columns: [...]`, not `column`".into())
            }
            (RuleKind::Unique, None) => {
                if self.columns.is_empty() && merge_on.is_empty() {
                    return bad(
                        "names no `columns`, and the spec has no `output.merge_on` to take \
                         them from"
                            .into(),
                    );
                }
            }
            (_, None) => return bad("names no `column`".into()),
            (_, Some(c)) if c.trim().is_empty() => return bad("`column` is empty".into()),
            _ => {}
        }
        match self.rule {
            RuleKind::Range if self.min.is_none() && self.max.is_none() => {
                bad("needs a `min`, a `max`, or both".into())
            }
            RuleKind::AcceptedValues if self.values.is_empty() => {
                bad("needs `values`, the values the column may hold".into())
            }
            RuleKind::Matches => match &self.pattern {
                None => bad("needs a `pattern`".into()),
                Some(p) => regex_lite::Regex::new(p)
                    .map(|_| ())
                    .map_err(|e| ShapeError::Spec(format!("{at}: `pattern`: {e}"))),
            },
            RuleKind::MaxLateness => match &self.lateness {
                None => bad("needs a `lateness` (`15m`, `36h`, `7d`)".into()),
                Some(l) => match crate::changes::parse_duration_ms(l) {
                    Ok(ms) if ms > 0 => Ok(()),
                    Ok(_) => bad(format!("`lateness` is `{l}`: more than nothing")),
                    Err(e) => bad(format!("`lateness`: {e}")),
                },
            },
            _ => Ok(()),
        }
    }
}

/// Check a spec's rules on their own: fields, patterns, durations, and names that are
/// unique. Whether their columns exist and suit them is checked against the schema
/// ([`Quality::compile`]).
pub fn validate(rules: &[QualityRule], merge_on: &[String], changes: bool) -> Result<()> {
    let mut names: Vec<String> = Vec::with_capacity(rules.len());
    for (i, r) in rules.iter().enumerate() {
        r.validate(i, merge_on)?;
        if r.rule == RuleKind::Unique && changes {
            return Err(ShapeError::Spec(format!(
                "`quality[{i}]` (unique): a change feed's key changes more than once in a run, \
                 so its rows are not unique by it: `unique` is for a feed of rows"
            )));
        }
        let name = r.display_name(merge_on);
        if names.contains(&name) {
            return Err(ShapeError::Spec(format!(
                "two quality rules are named `{name}`: give one a `name` of its own"
            )));
        }
        names.push(name);
    }
    Ok(())
}

/// The first row that broke a rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Failure {
    /// The record's place among those the run shaped, from 1: a line that was not JSON never
    /// reached the rules, and is not counted. In a `check`, the row's place among the rows it
    /// read.
    pub record: u64,
    /// `check` only: the data file the row is in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    /// `check` only: the row's position in that file, from 0, as a position delete names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<u64>,
    /// The value the rule read (an array, for `unique`'s columns).
    pub value: Value,
}

/// What a run found of one rule.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuleReport {
    pub name: String,
    pub rule: RuleKind,
    pub columns: Vec<String>,
    pub policy: QualityPolicy,
    /// Rows it read.
    pub checked: u64,
    /// Rows that broke it.
    pub failed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<Failure>,
    /// Up to [`MAX_EXAMPLES`] distinct failing values.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub examples: Vec<Value>,
    /// `unique` only: it kept [`MAX_UNIQUE_KEYS`] keys, and checked no row after that.
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
}

fn is_false(b: &bool) -> bool {
    !*b
}

/// What a run found of its rules.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
pub struct QualityReport {
    /// Rows the rules read.
    pub rows_checked: u64,
    /// Rows that broke at least one rule.
    pub rows_failed: u64,
    /// Rows not written because of a rule (`policy: quarantine`).
    pub rows_quarantined: u64,
    pub rules: Vec<RuleReport>,
}

impl QualityReport {
    /// Every rule held on every row.
    pub fn is_clean(&self) -> bool {
        self.rows_failed == 0
    }

    /// The snapshot summary properties a table records it as (`shapeshift.quality.*`), so a
    /// table's history says which of its writes were clean: the counts, and each rule's
    /// failures by name (a JSON object).
    pub fn summary_properties(&self) -> Vec<(String, String)> {
        let failed: serde_json::Map<String, Value> = self
            .rules
            .iter()
            .map(|r| (r.name.clone(), Value::from(r.failed)))
            .collect();
        vec![
            (
                "shapeshift.quality.checked-rows".into(),
                self.rows_checked.to_string(),
            ),
            (
                "shapeshift.quality.failed-rows".into(),
                self.rows_failed.to_string(),
            ),
            (
                "shapeshift.quality.quarantined-rows".into(),
                self.rows_quarantined.to_string(),
            ),
            (
                "shapeshift.quality.failed-by-rule".into(),
                Value::Object(failed).to_string(),
            ),
        ]
    }
}

/// What the rules make of one row.
pub(crate) enum Verdict {
    /// Write it.
    Write,
    /// Do not: the rule and why.
    Quarantine(String),
    /// Fail the run.
    Error(String),
}

/// A rule's test, against the column types.
enum Test {
    NotNull,
    Range {
        min: Option<Cell<'static>>,
        max: Option<Cell<'static>>,
    },
    Accepted(Vec<Cell<'static>>),
    Matches(regex_lite::Regex),
    Unique {
        /// The keys written, each already hashed: the set hashes them no further.
        seen: HashSet<u64, BuildHasherDefault<Hashed>>,
        /// This run's seed, so a key cannot be made to repeat another without knowing it.
        seed: u64,
        /// The key of the row being checked, kept until it is known to be written.
        pending: Option<u64>,
    },
    /// The oldest event time a row may have, in microseconds.
    Lateness(i64),
}

struct Compiled {
    cols: Vec<usize>,
    types: Vec<ColumnType>,
    test: Test,
    report: RuleReport,
}

/// The rules, compiled against a run's columns.
pub(crate) struct Quality {
    rules: Vec<Compiled>,
    report: QualityReport,
    record: u64,
    /// The rows are in a table already (`check`): none is quarantined, and every key is kept.
    in_table: bool,
    /// `check`: the data file the rows come from, and the next row's position in it.
    file: Option<String>,
    position: u64,
}

impl Quality {
    /// Compile `rules` against `columns` (each output column's name and type). `now_us` is
    /// the run's start, for `max_lateness`.
    pub(crate) fn compile(
        rules: &[QualityRule],
        columns: &[(&str, ColumnType)],
        merge_on: &[String],
        now_us: i64,
    ) -> Result<Quality> {
        let mut out = Vec::with_capacity(rules.len());
        for (i, r) in rules.iter().enumerate() {
            let at = format!("`quality[{i}]` ({})", r.rule.word());
            let names = r.columns_read(merge_on);
            let mut cols = Vec::with_capacity(names.len());
            let mut types = Vec::with_capacity(names.len());
            for n in &names {
                let Some(j) = columns.iter().position(|(c, _)| c == n) else {
                    return Err(ShapeError::Schema(format!(
                        "{at}: no output column `{n}` (the columns: {})",
                        columns
                            .iter()
                            .map(|(c, _)| *c)
                            .collect::<Vec<_>>()
                            .join(", ")
                    )));
                };
                cols.push(j);
                types.push(columns[j].1);
            }
            let Some(&ty) = types.first() else {
                return Err(ShapeError::Spec(format!("{at}: names no column")));
            };
            let wrong_type = |wants: &str| {
                Err(ShapeError::Schema(format!(
                    "{at}: `{}` is {}, and the rule reads {wants}",
                    names[0],
                    ty.as_str()
                )))
            };
            // A spec's value, as the column would hold it.
            let cell = |v: &Value, what: &str| -> Result<Cell<'static>> {
                coerce_value(v, ty)
                    .map_err(|why| ShapeError::Spec(format!("{at}: `{what}` {v}: {why}")))
            };
            let test = match r.rule {
                RuleKind::NotNull => Test::NotNull,
                RuleKind::Unique => Test::Unique {
                    seen: HashSet::default(),
                    seed: std::collections::hash_map::RandomState::new().hash_one(i),
                    pending: None,
                },
                RuleKind::Range => {
                    if matches!(ty, ColumnType::Bool | ColumnType::Json | ColumnType::Binary) {
                        return wrong_type("a number, a date, a timestamp or a string");
                    }
                    let min = r.min.as_ref().map(|v| cell(v, "min")).transpose()?;
                    let max = r.max.as_ref().map(|v| cell(v, "max")).transpose()?;
                    if let (Some(a), Some(b)) = (&min, &max) {
                        if compare(a, b) == Some(Ordering::Greater) {
                            return Err(ShapeError::Spec(format!(
                                "{at}: `min` is above `max`: no value could pass"
                            )));
                        }
                    }
                    Test::Range { min, max }
                }
                RuleKind::AcceptedValues => {
                    if matches!(ty, ColumnType::Json | ColumnType::Binary) {
                        return wrong_type("a scalar");
                    }
                    Test::Accepted(
                        r.values
                            .iter()
                            .map(|v| cell(v, "values"))
                            .collect::<Result<_>>()?,
                    )
                }
                RuleKind::Matches => {
                    if ty != ColumnType::String {
                        return wrong_type("a string");
                    }
                    let p = r.pattern.as_deref().unwrap_or_default();
                    Test::Matches(
                        regex_lite::Regex::new(p)
                            .map_err(|e| ShapeError::Spec(format!("{at}: `pattern`: {e}")))?,
                    )
                }
                RuleKind::MaxLateness => {
                    if !matches!(
                        ty,
                        ColumnType::Timestamp | ColumnType::TimestampTz | ColumnType::Date
                    ) {
                        return wrong_type("an event time: a timestamp, a timestamptz or a date");
                    }
                    let ms = crate::changes::parse_duration_ms(r.lateness.as_deref().unwrap_or(""))
                        .map_err(|e| ShapeError::Spec(format!("{at}: `lateness`: {e}")))?;
                    Test::Lateness(now_us.saturating_sub(ms.saturating_mul(1_000)))
                }
            };
            out.push(Compiled {
                report: RuleReport {
                    name: r.display_name(merge_on),
                    rule: r.rule,
                    columns: names.iter().map(|s| s.to_string()).collect(),
                    policy: r.policy,
                    checked: 0,
                    failed: 0,
                    first_failure: None,
                    examples: Vec::new(),
                    truncated: false,
                },
                cols,
                types,
                test,
            });
        }
        Ok(Quality {
            rules: out,
            report: QualityReport::default(),
            record: 0,
            in_table: false,
            file: None,
            position: 0,
        })
    }

    /// The rows checked are in a table already, as `check` reads them: a broken rule's
    /// policy says how bad it is, but nothing is quarantined, and `unique` keeps every row's
    /// key, since every row is there.
    pub(crate) fn in_table(mut self) -> Quality {
        self.in_table = true;
        self
    }

    /// The data file the next rows come from (`check`).
    pub(crate) fn in_file(&mut self, file: &str) {
        if self.file.as_deref() != Some(file) {
            self.file = Some(file.to_string());
        }
    }

    /// The next row's position in that file.
    pub(crate) fn at(&mut self, position: u64) {
        self.position = position;
    }

    /// One more record of the input: what a failure's `record` counts.
    pub(crate) fn note_record(&mut self) {
        self.record += 1;
    }

    /// Check a row about to be written. A `unique` rule keeps the row's key only once
    /// [`Quality::written`] says the row was written.
    pub(crate) fn check(&mut self, cells: &[Cell<'_>]) -> Verdict {
        self.report.rows_checked += 1;
        let mut worst: Option<(QualityPolicy, String)> = None;
        for r in &mut self.rules {
            r.report.checked += 1;
            let first = &cells[r.cols[0]];
            // A null passes every rule but `not_null`.
            if !matches!(r.test, Test::NotNull) && matches!(first, Cell::Null) {
                continue;
            }
            let failed = match &mut r.test {
                Test::NotNull => matches!(first, Cell::Null),
                // Outside a bound, or not comparable with one (a NaN): no value of the range.
                Test::Range { min, max } => {
                    min.as_ref()
                        .is_some_and(|m| compare(first, m).map_or(true, Ordering::is_lt))
                        || max
                            .as_ref()
                            .is_some_and(|m| compare(first, m).map_or(true, Ordering::is_gt))
                }
                Test::Accepted(values) => !values.iter().any(|v| equal(first, v)),
                Test::Matches(re) => match first {
                    Cell::Str(s) => !re.is_match(s),
                    _ => false,
                },
                Test::Lateness(floor) => match first {
                    Cell::Ts(us) => *us < *floor,
                    Cell::Date(d) => (*d as i64) * 86_400_000_000 < *floor,
                    _ => false,
                },
                Test::Unique {
                    seen,
                    seed,
                    pending,
                } => {
                    *pending = None;
                    if r.cols.iter().any(|&i| matches!(cells[i], Cell::Null)) {
                        // A key with a null in it is no repeat of another, as in SQL, and is
                        // not kept.
                        false
                    } else if seen.len() >= MAX_UNIQUE_KEYS {
                        r.report.truncated = true;
                        r.report.checked -= 1;
                        false
                    } else {
                        let key = key_hash(*seed, r.cols.iter().map(|&i| &cells[i]));
                        if seen.contains(&key) {
                            true
                        } else {
                            *pending = Some(key);
                            false
                        }
                    }
                }
            };
            if !failed {
                continue;
            }
            r.report.failed += 1;
            let policy = r.report.policy;
            let worse = worst.as_ref().map_or(true, |(p, _)| policy > *p);
            // The value is made only where it is kept or said: a rule that fails on every row
            // copies nothing once its first failure and examples are full.
            let wanted = r.report.first_failure.is_none()
                || r.report.examples.len() < MAX_EXAMPLES
                || (worse && policy != QualityPolicy::Warn);
            if !wanted {
                if worse {
                    worst = Some((policy, String::new()));
                }
                continue;
            }
            let value = if r.cols.len() == 1 {
                cell_value(first, r.types[0])
            } else {
                Value::Array(
                    r.cols
                        .iter()
                        .zip(&r.types)
                        .map(|(&i, &t)| cell_value(&cells[i], t))
                        .collect(),
                )
            };
            if r.report.first_failure.is_none() {
                r.report.first_failure = Some(Failure {
                    record: self.record,
                    file: self.file.clone(),
                    position: self.file.is_some().then_some(self.position),
                    value: value.clone(),
                });
            }
            if r.report.examples.len() < MAX_EXAMPLES && !r.report.examples.contains(&value) {
                r.report.examples.push(value.clone());
            }
            if worse {
                worst = Some((
                    policy,
                    format!(
                        "rule `{}`: {} is {value}",
                        r.report.name,
                        r.report.columns.join(", ")
                    ),
                ));
            }
        }
        if self.in_table {
            // The row is in the table whatever its rules say: its key is kept, and what a
            // broken rule's policy says is the caller's to count.
            self.written();
            let Some((policy, why)) = worst else {
                return Verdict::Write;
            };
            self.report.rows_failed += 1;
            return match policy {
                QualityPolicy::Warn => Verdict::Write,
                QualityPolicy::Quarantine => Verdict::Quarantine(why),
                QualityPolicy::Error => Verdict::Error(why),
            };
        }
        match worst {
            None => Verdict::Write,
            Some((policy, why)) => {
                self.report.rows_failed += 1;
                match policy {
                    QualityPolicy::Warn => Verdict::Write,
                    QualityPolicy::Quarantine => {
                        self.report.rows_quarantined += 1;
                        self.forget();
                        Verdict::Quarantine(format!("quality: {why}"))
                    }
                    QualityPolicy::Error => {
                        self.forget();
                        Verdict::Error(format!("record {}: {why} (policy: error)", self.record))
                    }
                }
            }
        }
    }

    /// The row [`Quality::check`] passed was written: `unique` keeps its key.
    pub(crate) fn written(&mut self) {
        for r in &mut self.rules {
            if let Test::Unique { seen, pending, .. } = &mut r.test {
                if let Some(k) = pending.take() {
                    seen.insert(k);
                }
            }
        }
    }

    /// The row was not written: no rule keeps its key.
    pub(crate) fn forget(&mut self) {
        for r in &mut self.rules {
            if let Test::Unique { pending, .. } = &mut r.test {
                *pending = None;
            }
        }
    }

    pub(crate) fn report(&self) -> QualityReport {
        let mut out = self.report.clone();
        out.rules = self.rules.iter().map(|r| r.report.clone()).collect();
        out
    }
}

/// Two cells of one type, in order. `None` for kinds that do not compare (or a NaN).
fn compare(a: &Cell<'_>, b: &Cell<'_>) -> Option<Ordering> {
    match (a, b) {
        (Cell::I64(x), Cell::I64(y)) | (Cell::Ts(x), Cell::Ts(y)) => Some(x.cmp(y)),
        (Cell::F64(x), Cell::F64(y)) => x.partial_cmp(y),
        (Cell::Date(x), Cell::Date(y)) => Some(x.cmp(y)),
        (Cell::Str(x), Cell::Str(y)) => Some(x.as_bytes().cmp(y.as_bytes())),
        (Cell::Bool(x), Cell::Bool(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

fn equal(a: &Cell<'_>, b: &Cell<'_>) -> bool {
    compare(a, b) == Some(Ordering::Equal)
}

/// A key's hash: its cells, each with its kind, so `"1"` and `1` are not one key, mixed a
/// word at a time (SplitMix64's finalizer) from the run's seed. 64 bits: two of a million
/// keys hash alike in about one run in 2^25, and a row is then taken for a repeat.
fn key_hash<'b, 'a: 'b>(seed: u64, cells: impl Iterator<Item = &'b Cell<'a>>) -> u64 {
    fn mix(mut z: u64) -> u64 {
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    let mut h = seed;
    let mut add = |kind: u64, word: u64| {
        h = mix(h ^ kind.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ word.rotate_left(17))
            .wrapping_add(word);
    };
    for c in cells {
        match c {
            Cell::Null => add(1, 0),
            Cell::Bool(b) => add(2, u64::from(*b)),
            Cell::I64(i) => add(3, *i as u64),
            Cell::F64(f) => add(4, f.to_bits()),
            Cell::Date(d) => add(5, *d as i64 as u64),
            Cell::Ts(t) => add(6, *t as u64),
            Cell::Str(s) => {
                let bytes = s.as_bytes();
                add(7, bytes.len() as u64);
                for chunk in bytes.chunks(8) {
                    let mut w = [0u8; 8];
                    w[..chunk.len()].copy_from_slice(chunk);
                    add(8, u64::from_le_bytes(w));
                }
            }
            // Bytes: their own kind, so `"ab"` and the bytes `ab` are not one key.
            Cell::Bytes(b) => {
                add(9, b.len() as u64);
                for chunk in b.chunks(8) {
                    let mut w = [0u8; 8];
                    w[..chunk.len()].copy_from_slice(chunk);
                    add(8, u64::from_le_bytes(w));
                }
            }
        }
    }
    mix(h)
}

/// A hasher for keys that are hashes already: it passes them through.
#[derive(Default)]
struct Hashed(u64);

impl Hasher for Hashed {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        // Only `u64`s are hashed through it; anything else is folded in, never dropped.
        for b in bytes {
            self.0 = self.0.rotate_left(8) ^ u64::from(*b);
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

/// A cell as the report shows it: a date or a timestamp as its ISO text.
fn cell_value(c: &Cell<'_>, ty: ColumnType) -> Value {
    match c {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Bool(*b),
        Cell::I64(i) => Value::from(*i),
        Cell::F64(f) => serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number),
        Cell::Date(d) => d
            .checked_add(719_163)
            .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
            .map_or(Value::from(*d), |d| Value::String(d.to_string())),
        Cell::Ts(us) => chrono::DateTime::from_timestamp_micros(*us)
            .map_or(Value::from(*us), |t| {
                Value::String(t.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
            }),
        // A long value is cut: the report says which, not all of it. A JSON value that would
        // be cut is shown as its text.
        Cell::Str(s) if s.chars().count() > MAX_VALUE_CHARS => {
            let cut: String = s.chars().take(MAX_VALUE_CHARS).collect();
            Value::String(format!("{cut}…"))
        }
        Cell::Str(s) if ty == ColumnType::Json => {
            serde_json::from_str(s).unwrap_or_else(|_| Value::String(s.to_string()))
        }
        Cell::Str(s) => Value::String(Cow::clone(s).into_owned()),
        // Bytes as base64, as they arrived; a long value is cut the same way as text.
        Cell::Bytes(b) => {
            use base64::Engine as _;
            let shown = &b[..b.len().min(MAX_VALUE_CHARS)];
            let text = base64::engine::general_purpose::STANDARD.encode(shown);
            Value::String(if shown.len() < b.len() {
                format!("{text}…")
            } else {
                text
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rule(yaml: &str) -> QualityRule {
        serde_yaml::from_str(yaml).unwrap()
    }

    fn quality(rules: &[QualityRule], cols: &[(&str, ColumnType)]) -> Quality {
        Quality::compile(rules, cols, &["id".to_string()], 1_000_000_000_000_000).unwrap()
    }

    #[test]
    fn each_rule_fails_what_it_says_and_a_null_passes_all_but_not_null() {
        let cols = [
            ("id", ColumnType::Int64),
            ("amount", ColumnType::Float64),
            ("status", ColumnType::String),
            ("email", ColumnType::String),
            ("at", ColumnType::Timestamp),
        ];
        let rules = [
            rule("{rule: not_null, column: email}"),
            rule("{rule: range, column: amount, min: 0, max: 100}"),
            rule("{rule: accepted_values, column: status, values: [new, paid]}"),
            rule("{rule: matches, column: email, pattern: '^[^@]+@[^@]+$'}"),
            rule("{rule: max_lateness, column: at, lateness: 1h}"),
            rule("{rule: unique}"),
        ];
        let mut q = quality(&rules, &cols);
        let now = 1_000_000_000_000_000i64;
        let row =
            |id: i64, amount: f64, status: &'static str, email: Option<&'static str>, at: i64| {
                vec![
                    Cell::I64(id),
                    Cell::F64(amount),
                    Cell::Str(Cow::Borrowed(status)),
                    email.map_or(Cell::Null, |e| Cell::Str(Cow::Borrowed(e))),
                    Cell::Ts(at),
                ]
            };
        for cells in [
            row(1, 10.0, "new", Some("a@b"), now),
            row(2, 150.0, "paid", Some("a@b"), now), // above the range
            row(3, 5.0, "lost", Some("a@b"), now),   // not an accepted value
            row(4, 5.0, "new", None, now),           // null: not_null only
            row(5, 5.0, "new", Some("nope"), now),   // no @
            row(6, 5.0, "new", Some("a@b"), now - 7_200_000_000), // two hours late
            row(1, 5.0, "new", Some("a@b"), now),    // id 1 again
        ] {
            q.note_record();
            assert!(matches!(q.check(&cells), Verdict::Write));
            q.written();
        }
        let r = q.report();
        let failed: Vec<(&str, u64)> = r
            .rules
            .iter()
            .map(|r| (r.name.as_str(), r.failed))
            .collect();
        assert_eq!(
            failed,
            [
                ("not_null(email)", 1),
                ("range(amount)", 1),
                ("accepted_values(status)", 1),
                ("matches(email)", 1),
                ("max_lateness(at)", 1),
                ("unique(id)", 1),
            ]
        );
        assert_eq!(
            (r.rows_checked, r.rows_failed, r.rows_quarantined),
            (7, 6, 0)
        );
        let late = &r.rules[4];
        assert_eq!(late.first_failure.as_ref().unwrap().record, 6);
        assert_eq!(r.rules[1].examples, [Value::from(150.0)]);
    }

    #[test]
    fn the_strongest_policy_decides_and_a_quarantined_row_leaves_no_key() {
        let cols = [("id", ColumnType::Int64), ("n", ColumnType::Int64)];
        let rules = [
            rule("{rule: range, column: n, max: 9, policy: quarantine}"),
            rule("{rule: unique, columns: [id]}"),
            rule("{rule: range, column: n, min: 0, policy: error, name: never-negative}"),
        ];
        let mut q = quality(&rules, &cols);
        // Quarantined: its id is not kept, so the next row of that id is no repeat.
        q.note_record();
        match q.check(&[Cell::I64(1), Cell::I64(50)]) {
            Verdict::Quarantine(why) => {
                assert!(why.contains("range(n)") && why.contains("50"), "{why}")
            }
            _ => panic!("not quarantined"),
        }
        q.note_record();
        assert!(matches!(
            q.check(&[Cell::I64(1), Cell::I64(5)]),
            Verdict::Write
        ));
        q.written();
        q.note_record();
        match q.check(&[Cell::I64(2), Cell::I64(-1)]) {
            Verdict::Error(why) => {
                assert!(
                    why.contains("record 3") && why.contains("never-negative"),
                    "{why}"
                )
            }
            _ => panic!("not an error"),
        }
        let r = q.report();
        assert_eq!((r.rows_failed, r.rows_quarantined), (2, 1));
        assert_eq!(
            r.rules[1].failed, 0,
            "the quarantined row's id was not kept"
        );
    }

    #[test]
    fn a_rule_is_checked_against_its_fields_and_its_columns() {
        for (yaml, says) in [
            ("{rule: range, column: n}", "a `min`, a `max`"),
            (
                "{rule: range, column: n, values: [1]}",
                "`values` is not one of its fields",
            ),
            ("{rule: not_null}", "names no `column`"),
            ("{rule: unique, column: id}", "`columns: [...]`"),
            ("{rule: matches, column: s, pattern: '('}", "`pattern`"),
            (
                "{rule: max_lateness, column: at, lateness: soon}",
                "`lateness`",
            ),
            ("{rule: accepted_values, column: s}", "needs `values`"),
        ] {
            let e = validate(&[rule(yaml)], &[], false).unwrap_err().to_string();
            assert!(e.contains(says), "{yaml}: {e}");
        }
        let e = validate(&[rule("{rule: unique}")], &[], false)
            .unwrap_err()
            .to_string();
        assert!(e.contains("no `output.merge_on`"), "{e}");
        let e = validate(&[rule("{rule: unique, columns: [id]}")], &[], true)
            .unwrap_err()
            .to_string();
        assert!(e.contains("change feed"), "{e}");
        let e = validate(
            &[
                rule("{rule: not_null, column: a}"),
                rule("{rule: not_null, column: a}"),
            ],
            &[],
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("named `not_null(a)`"), "{e}");

        let cols = [("s", ColumnType::String), ("n", ColumnType::Int64)];
        let compile = |yaml: &str| {
            Quality::compile(&[rule(yaml)], &cols, &[], 0)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default()
        };
        assert!(compile("{rule: not_null, column: x}").contains("no output column `x`"));
        assert!(compile("{rule: matches, column: n, pattern: a}").contains("reads a string"));
        assert!(compile("{rule: max_lateness, column: s, lateness: 1h}").contains("event time"));
        assert!(compile("{rule: range, column: n, min: 5, max: 1}").contains("above `max`"));
        assert!(compile("{rule: range, column: n, min: abc}").contains("`min`"));
    }

    #[test]
    fn a_null_key_is_no_repeat_a_nan_is_out_of_range_and_a_long_value_is_cut() {
        let cols = [
            ("id", ColumnType::Int64),
            ("x", ColumnType::Float64),
            ("s", ColumnType::String),
        ];
        let rules = [
            rule("{rule: unique, columns: [id]}"),
            rule("{rule: range, column: x, min: 0}"),
            rule("{rule: matches, column: s, pattern: '^a$'}"),
        ];
        let mut q = quality(&rules, &cols);
        let long = "b".repeat(1_000);
        for cells in [
            vec![Cell::Null, Cell::F64(1.0), Cell::Str(Cow::Borrowed("a"))],
            vec![
                Cell::Null,
                Cell::F64(f64::NAN),
                Cell::Str(Cow::Borrowed(long.as_str())),
            ],
        ] {
            q.note_record();
            let _ = q.check(&cells);
            q.written();
        }
        let r = q.report();
        assert_eq!(r.rules[0].failed, 0, "two null ids are not one key");
        assert_eq!(r.rules[1].failed, 1, "NaN is in no range");
        let shown = r.rules[2].examples[0].as_str().unwrap();
        assert_eq!(shown.chars().count(), MAX_VALUE_CHARS + 1);
        assert!(shown.ends_with('…'));
    }

    #[test]
    fn the_narrower_types_take_every_rule_their_wider_ones_take() {
        // An `int32`, a `float32` and a `timestamptz` hold the cells an `int64`, a `float64`
        // and a `timestamp` hold, and a rule's bounds are read as the column reads a value.
        let cols = [
            ("id", ColumnType::Int32),
            ("w", ColumnType::Float32),
            ("at", ColumnType::TimestampTz),
        ];
        let rules = [
            rule("{rule: range, column: id, min: 1, max: 100}"),
            rule("{rule: accepted_values, column: id, values: [1, 2, 200]}"),
            rule("{rule: range, column: w, min: 0.5}"),
            rule("{rule: accepted_values, column: w, values: [0.5, 2.5]}"),
            // 2023-12-31T22:00Z: an offset is read as the instant it names.
            rule("{rule: range, column: at, min: '2024-01-01T00:00:00+02:00'}"),
            rule("{rule: accepted_values, column: at, values: ['2024-01-01T00:00:00Z']}"),
            rule("{rule: max_lateness, column: at, lateness: 1h}"),
            rule("{rule: unique}"),
            rule("{rule: unique, columns: [w, at]}"),
        ];
        let mut q = quality(&rules, &cols);
        let t0 = 1_704_067_200_000_000i64; // 2024-01-01T00:00:00Z
        let hour = 3_600_000_000i64;
        for (id, w, at) in [
            (1, 0.5, t0),
            (2, 2.5, t0 - hour),        // `at` is not an accepted value
            (200, 0.25, t0 - 3 * hour), // each range, and all but `id`'s values
            (1, 0.5, t0),               // a repeat of both keys
            (3, 2.5, 0),                // late, before the range, and not an accepted value
        ] {
            q.note_record();
            let cells = [Cell::I64(id), Cell::F64(w), Cell::Ts(at)];
            assert!(matches!(q.check(&cells), Verdict::Write));
            q.written();
        }
        let r = q.report();
        let failed: Vec<(&str, u64)> = r
            .rules
            .iter()
            .map(|r| (r.name.as_str(), r.failed))
            .collect();
        assert_eq!(
            failed,
            [
                ("range(id)", 1),
                ("accepted_values(id)", 1),
                ("range(w)", 1),
                ("accepted_values(w)", 1),
                ("range(at)", 2),
                ("accepted_values(at)", 3),
                ("max_lateness(at)", 1),
                ("unique(id)", 1),
                ("unique(w, at)", 1),
            ]
        );
        // A bound the column could not hold is refused as such a value would be.
        for (col, yaml, says) in [
            (
                "id",
                "{rule: range, column: id, max: 3000000000}",
                "out of int32 range",
            ),
            (
                "w",
                "{rule: range, column: w, max: 1.0e300}",
                "out of float32 range",
            ),
            (
                "at",
                "{rule: range, column: at, min: soon}",
                "not an RFC3339 timestamp",
            ),
        ] {
            let e = Quality::compile(&[rule(yaml)], &cols, &[], 0)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(e.contains(says), "{col}: {e}");
        }
    }

    #[test]
    fn a_rule_compiled_without_validation_is_refused_not_a_panic() {
        let cols = [("id", ColumnType::Int64)];
        let e = Quality::compile(&[rule("{rule: not_null}")], &cols, &[], 0)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(e.contains("names no column"), "{e}");
    }

    #[test]
    fn a_report_is_recorded_in_the_snapshot_as_counts_and_failures_by_rule() {
        let cols = [("id", ColumnType::Int64)];
        let mut q = quality(&[rule("{rule: range, column: id, min: 1}")], &cols);
        for id in [0, 1, 2] {
            q.note_record();
            let _ = q.check(&[Cell::I64(id)]);
            q.written();
        }
        let props = q.report().summary_properties();
        assert_eq!(
            props,
            [
                (
                    "shapeshift.quality.checked-rows".to_string(),
                    "3".to_string()
                ),
                (
                    "shapeshift.quality.failed-rows".to_string(),
                    "1".to_string()
                ),
                (
                    "shapeshift.quality.quarantined-rows".to_string(),
                    "0".to_string()
                ),
                (
                    "shapeshift.quality.failed-by-rule".to_string(),
                    r#"{"range(id)":1}"#.to_string()
                ),
            ]
        );
    }
}

#[cfg(test)]
mod hash_tests {
    use super::*;

    #[test]
    fn a_key_hashes_by_its_cells_and_their_kinds() {
        let h = |cells: &[Cell<'_>]| key_hash(7, cells.iter());
        let s = |v: &'static str| Cell::Str(Cow::Borrowed(v));
        assert_eq!(h(&[Cell::I64(1), s("a")]), h(&[Cell::I64(1), s("a")]));
        // A kind, an order, a split of the same bytes: each another key.
        assert_ne!(h(&[Cell::I64(1)]), h(&[s("1")]));
        assert_ne!(
            h(&[Cell::I64(1), Cell::I64(2)]),
            h(&[Cell::I64(2), Cell::I64(1)])
        );
        assert_ne!(h(&[s("ab"), s("c")]), h(&[s("a"), s("bc")]));
        assert_ne!(h(&[Cell::Null]), h(&[Cell::I64(0)]));
        // Another seed, another hash: a run's keys cannot be planted to collide.
        assert_ne!(
            key_hash(7, [Cell::I64(1)].iter()),
            key_hash(8, [Cell::I64(1)].iter())
        );
        // A million consecutive ids: no two alike.
        let mut seen = std::collections::HashSet::new();
        for i in 0..1_000_000i64 {
            assert!(seen.insert(key_hash(42, [Cell::I64(i)].iter())), "{i}");
        }
    }
}
