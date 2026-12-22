//! One check from a spec file: the two sides it names opened (dumps on disk, or clusters with
//! the `kafka` feature), each with its topic prefix, the check run against its journal, and
//! what it found, for a person or a script. The `shapeshift transition` command is this.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::check::{
    check, check_range, keep_range, Kept, Options, RangeCheck, Report, Require, State,
};
use crate::drill::Drill;
use crate::filelog::FileLog;
use crate::journal;
use crate::log::{Log, TopicPartition};
use crate::prefixed::Prefixed;
use crate::registry::{Registered, Registry};
use crate::spec::{Side, TransitionSpec};
use crate::{Error, Result};

/// What a `check` is asked to do.
#[derive(Debug, Clone)]
pub struct CheckArgs {
    pub spec: PathBuf,
    /// The journal's file. `None`: beside the spec, its name with `.journal` for its extension
    /// (`transition.yaml` → `transition.journal`).
    pub journal: Option<PathBuf>,
    pub require: Option<Require>,
    pub seed: Option<u64>,
    /// A drill (`--drill`): this share of what is read from the new side altered as it is read,
    /// chosen by `seed` (or the run's own seed). A drill reaches nothing, so it cannot be given
    /// with `require`.
    pub drill: Option<f64>,
    /// SASL without TLS, or a registry's credentials over `http://` (`--insecure-source`):
    /// credentials over plaintext. Off, such a side is refused.
    pub insecure: bool,
}

/// A check that was made: its report, and whether it reached what was asked.
#[derive(Debug, Clone)]
pub struct Checked {
    pub report: Report,
    pub require: Option<Require>,
}

impl Checked {
    /// The state asked for was reached; with no `--require`, nothing was found wrong. A
    /// drill never reaches anything.
    pub fn reached(&self) -> bool {
        // A drill reaches nothing: what it found is partly its own doing.
        if self.report.drill.is_some() {
            return false;
        }
        match self.require {
            Some(r) => self.report.state.satisfies(r),
            None => self.report.state != State::Diverged,
        }
    }

    /// The summary's `transition` object: the report, with its bound in words, what was
    /// required and whether it was reached.
    pub fn to_json(&self) -> Value {
        let mut v = serde_json::to_value(&self.report).unwrap_or(Value::Null);
        v["bound"] = json!(self.report.bound());
        v["required"] = json!(self.require.map(|r| match r {
            Require::Level => "level",
            Require::Proven => "proven",
        }));
        // A check says it was none, so a script need not look for the key.
        v["drill"] = json!(self.report.drill);
        v["reached"] = json!(self.reached());
        v
    }
}

/// One side of a spec.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Which {
    Old,
    New,
}

/// Read the spec at `spec_path`, open the one side `which` names (with its topic prefix), and
/// hand it to `f`. The other side is not opened: for a tool that reads one cluster only, such
/// as one that checks the new side against a copy of the old after the old side is gone. A
/// side's registry is not connected (records only).
pub fn with_side<T>(
    spec_path: &Path,
    which: Which,
    insecure: bool,
    f: impl FnOnce(&dyn Log, &TransitionSpec) -> Result<T>,
) -> Result<T> {
    let text = std::fs::read_to_string(spec_path)
        .map_err(|e| Error::Spec(format!("reading {}: {e}", spec_path.display())))?;
    let spec = TransitionSpec::from_yaml(&text)?;
    let base = spec_path.parent().unwrap_or(Path::new("."));
    let (name, side) = match which {
        Which::Old => ("old", &spec.old),
        Which::New => ("new", &spec.new),
    };
    let log = open(name, side, base, insecure)?;
    let named;
    let log: &dyn Log = match &side.prefix {
        Some(p) => {
            named = Prefixed::new(&*log, p);
            &named
        }
        None => &*log,
    };
    f(log, &spec)
}

/// Read the spec at `spec`, open both sides it names (with their prefixes and registries), and
/// hand them to `f`.
fn with_sides<T>(
    spec_path: &Path,
    insecure: bool,
    f: impl FnOnce(&dyn Log, &dyn Log, &TransitionSpec) -> Result<T>,
) -> Result<T> {
    let text = std::fs::read_to_string(spec_path)
        .map_err(|e| Error::Spec(format!("reading {}: {e}", spec_path.display())))?;
    let spec = TransitionSpec::from_yaml(&text)?;
    // A side's directory is read from where the spec is, as a spec's paths are.
    let base = spec_path.parent().unwrap_or(Path::new("."));
    let old_log = open("old", &spec.old, base, insecure)?;
    let new_log = open("new", &spec.new, base, insecure)?;
    let (old_named, new_named);
    let old: &dyn Log = match &spec.old.prefix {
        Some(p) => {
            old_named = Prefixed::new(&*old_log, p);
            &old_named
        }
        None => &*old_log,
    };
    let new: &dyn Log = match &spec.new.prefix {
        Some(p) => {
            new_named = Prefixed::new(&*new_log, p);
            &new_named
        }
        None => &*new_log,
    };
    // A side's schemas from its registry, when the spec names one.
    let registry = |name: &str, side: &Side| {
        side.registry
            .as_ref()
            .map(|r| Registry::connect(name, r, base, insecure))
            .transpose()
    };
    let (old_registry, new_registry) = (registry("old", &spec.old)?, registry("new", &spec.new)?);
    let (old_registered, new_registered);
    let old: &dyn Log = match old_registry {
        Some(r) => {
            old_registered = Registered::new(old, r);
            &old_registered
        }
        None => old,
    };
    let new: &dyn Log = match new_registry {
        Some(r) => {
            new_registered = Registered::new(new, r);
            &new_registered
        }
        None => new,
    };
    f(old, new, &spec)
}

/// Read the spec at `args.spec`, open both sides, and check.
pub fn run_check(args: &CheckArgs) -> Result<Checked> {
    let mut opts = Options::new(
        args.journal
            .clone()
            .unwrap_or_else(|| args.spec.with_extension("journal")),
    );
    opts.seed = args.seed;
    if let Some(share) = args.drill {
        if args.require.is_some() {
            return Err(Error::Spec(
                "a drill reaches no state (it is never proven, and it exits 1): give --drill \
                 without --require"
                    .into(),
            ));
        }
        // The drill's seed is the run's: --seed, or the seed drawn and kept in the journal.
        opts.drill = Some(Drill::new(share, None));
    }
    with_sides(&args.spec, args.insecure, |old, new, spec| {
        Ok(Checked {
            report: check(old, new, spec, &opts)?,
            require: args.require,
        })
    })
}

/// A range named as a report or a journal names one: `orders[0]:1200..1300`, or the journal's
/// own `orders/0/1200-1300`.
pub fn parse_range(text: &str) -> Result<(TopicPartition, (i64, i64))> {
    let bad = || {
        Error::Spec(format!(
            "`{text}` is not a range: give `topic[partition]:from..to` (as `orders[0]:1200..1300`) \
             or a journal's `topic/partition/from-to`"
        ))
    };
    let (topic, partition, from, to) = if let Some((head, span)) = text.rsplit_once(':') {
        let (topic, p) = head
            .strip_suffix(']')
            .and_then(|h| h.rsplit_once('['))
            .ok_or_else(bad)?;
        let (from, to) = span.split_once("..").ok_or_else(bad)?;
        (topic, p, from, to)
    } else {
        let mut parts = text.rsplitn(3, '/');
        let (span, p, topic) = (parts.next(), parts.next(), parts.next());
        let (Some(span), Some(p), Some(topic)) = (span, p, topic) else {
            return Err(bad());
        };
        let (from, to) = span.split_once('-').ok_or_else(bad)?;
        (topic, p, from, to)
    };
    let num = |s: &str| s.trim().parse::<i64>().map_err(|_| bad());
    let partition = p_num(partition).ok_or_else(bad)?;
    if topic.is_empty() {
        return Err(bad());
    }
    Ok((
        TopicPartition::new(topic, partition),
        (num(from)?, num(to)?),
    ))
}

fn p_num(s: &str) -> Option<i32> {
    s.trim().parse().ok()
}

/// What `--only` did: the range asked again, and where it was kept, if it was.
#[derive(Debug, Clone)]
pub struct Asked {
    pub range: RangeCheck,
    pub kept: Option<Kept>,
}

impl Asked {
    /// Nothing was found wrong in the range.
    pub fn clean(&self) -> bool {
        self.range.findings_by_kind.values().sum::<u64>() == 0
    }

    pub fn to_json(&self) -> Value {
        json!({"range": self.range, "kept": self.kept, "clean": self.clean()})
    }

    pub fn text(&self) -> String {
        let mut s = self.range.text();
        if let Some(k) = &self.kept {
            s.push_str(&format!(
                "  checked from the dumps kept in {}: {} old record(s), {} new (new offsets {}..{}); referee it again with \
                 `shapeshift transition check --spec {}/transition.yaml`. The dumps hold the \
                 records in the clear\n",
                k.dir, k.old_records, k.new_records, k.new_from, k.new_to, k.dir
            ));
        }
        s
    }
}

/// Ask one range again (`--only`), and keep it (`--keep`): no journal is read or written.
pub fn run_only(spec: &Path, range: &str, keep: Option<&Path>, insecure: bool) -> Result<Asked> {
    let (tp, span) = parse_range(range)?;
    with_sides(spec, insecure, |old, new, s| {
        let Some(dir) = keep else {
            return Ok(Asked {
                range: check_range(old, new, s, &tp, span)?,
                kept: None,
            });
        };
        // Kept: the range is checked from the dumps, so what is said is what they hold (a copy
        // that moves between two reads cannot make them disagree).
        let kept = keep_range(old, new, s, &tp, span, dir)?;
        let (old_kept, new_kept) = (
            FileLog::open("old", dir.join("old"))?,
            FileLog::open("new", dir.join("new"))?,
        );
        Ok(Asked {
            range: check_range(&old_kept, &new_kept, s, &tp, span)?,
            kept: Some(kept),
        })
    })
}

/// One side: its dumps, or its cluster, with its TLS and SASL.
fn open(name: &str, side: &Side, base: &Path, insecure: bool) -> Result<Box<dyn Log>> {
    if let Some(dir) = &side.dir {
        return Ok(Box::new(FileLog::open(name, base.join(dir))?));
    }
    #[cfg(feature = "kafka")]
    {
        use shapeshift_kafka::{Config, Mechanism, Sasl, Tls};
        let spec_err =
            |what: &str, e: shapeshift_kafka::Error| Error::Spec(format!("`{name}.{what}`: {e}"));
        let mut config = Config::new(side.brokers.iter().cloned());
        if let Some(tls) = &side.tls {
            let ca = tls.ca_file.as_ref().map(|f| base.join(f));
            config.tls = Some(Tls::with_ca_file(ca.as_deref()).map_err(|e| spec_err("tls", e))?);
        }
        if let Some(sasl) = &side.sasl {
            if side.tls.is_none() && !insecure {
                return Err(Error::Spec(format!(
                    "`{name}.sasl` without `tls` authenticates over plaintext: add `tls: {{}}` \
                     (or `tls: {{ ca_file: … }}`), or pass --insecure-source"
                )));
            }
            let mechanism = Mechanism::parse(&sasl.mechanism).ok_or_else(|| {
                Error::Spec(format!("`{name}.sasl.mechanism`: `{}`", sasl.mechanism))
            })?;
            config.sasl = Some(
                Sasl::from_env(
                    mechanism,
                    sasl.username.as_deref(),
                    sasl.username_env.as_deref(),
                    &sasl.password_env,
                )
                .map_err(|e| spec_err("sasl", e))?,
            );
        }
        Ok(Box::new(crate::kafkalog::KafkaLog::connect_with(
            name, config,
        )?))
    }
    #[cfg(not(feature = "kafka"))]
    {
        let _ = insecure;
        Err(Error::Spec(format!(
            "`{name}` names brokers, and this build reads dumps only: build it with the \
             `kafka` feature"
        )))
    }
}

/// Check that every entry of the journal at `path` follows the one before and, given the
/// `head` a run printed, that the journal still ends there. Whether it holds, and in words.
pub fn verify_journal(path: &Path, head: Option<&str>) -> Result<(bool, String)> {
    let found = journal::verify(path)?;
    let verdict = found.entries.iter().any(|e| e.kind == "verdict");
    // A drill's journal says so, wherever it is shown.
    let drill = found
        .entries
        .first()
        .filter(|e| e.kind == "begin")
        .and_then(|e| e.body.get("drill"))
        .filter(|d| !d.is_null())
        .map_or(String::new(), |d| {
            format!(
                "; a drill's journal (share {}, seed {}), not a check of the copy",
                d["share"], d["seed"]
            )
        });
    if let Some(head) = head.filter(|h| *h != found.head) {
        return Ok((
            false,
            format!(
                "{}: its head is {}, not {head}: it is not the journal that run left",
                path.display(),
                found.head
            ),
        ));
    }
    Ok((
        true,
        format!(
            "{}: {} entries, each following the one before; head {}{drill}{}{}",
            path.display(),
            found.entries.len(),
            found.head,
            if verdict { "" } else { "; no verdict yet" },
            if found.torn {
                "; a partial last line follows (an interrupted write), which the next run removes"
            } else {
                ""
            }
        ),
    ))
}
