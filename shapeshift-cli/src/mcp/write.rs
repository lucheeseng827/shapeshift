//! The write and destructive tiers of `shapeshift mcp`: tools that add data or rewrite files
//! (`--allow-write`), and tools that delete files (`--allow-destructive`).
//!
//! Each runs this binary's own command (`shape`, `compact`, `expire`, `relocate`) with
//! `--summary-json`, so a tool does exactly what the command does, and its report is the
//! command's. The command runs as a child process: its output stays off the protocol's stdout.
//!
//! What an agent names is held as a read is:
//! - every path is under the root, an output's directory included;
//! - a table is written only when every file any of its snapshots names is under the root
//!   (a compaction reads them, an expiry deletes them): a table copied in from elsewhere can
//!   name any path;
//! - a spec an agent gives reads the local file it names, never a source a spec could pull
//!   from (an endpoint, a database, a topic), and writes no catalog.
//!
//! A destructive tool is two calls: a dry run, which returns what would happen and a token
//! bound to exactly that (the tool, the table, its arguments and the table's version), then the
//! real call with the token. A token is good once, for [`TOKEN_LIFE`]; a table changed in
//! between refuses it.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use shapeshift_core::{DatasetSpec, SourceSpec};
use shapeshift_mcp::{Root, Server, Tier, Tool};

use super::{obj, source_for, str_arg, Console, FORMAT};

/// How long a dry run's token is good.
pub(super) const TOKEN_LIFE: Duration = Duration::from_secs(600);

/// A dry run's plan, refused a token when a result could not show all of it: a list longer than
/// a result holds is cut, as is a string longer than it shows (a long path), and a result past
/// its byte cap is no result; a token would let the call do what was cut unseen.
fn whole_plan(plan: Value) -> Result<Value, String> {
    fn longest(v: &Value) -> usize {
        match v {
            Value::Array(a) => a.len().max(a.iter().map(longest).max().unwrap_or(0)),
            Value::Object(o) => o.values().map(longest).max().unwrap_or(0),
            _ => 0,
        }
    }
    let n = longest(&plan);
    if n > shapeshift_mcp::MAX_ITEMS {
        return Err(format!(
            "the dry run lists {n} items, more than a result shows ({}): no token is given for a \
             plan that cannot be read whole. Narrow it (a later `older_than`, a larger \
             `retain_last`), or run it with `shapeshift` where its whole plan can be read",
            shapeshift_mcp::MAX_ITEMS
        ));
    }
    let caps = shapeshift_mcp::Caps::default();
    if shapeshift_mcp::cuts(&plan, &caps) {
        return Err(
            "the dry run holds a value longer than a result shows (a path past its characters): \
             no token is given for a plan that cannot be read whole. Run it with `shapeshift`, \
             where its whole plan can be read"
                .into(),
        );
    }
    // Room for what the result carries beside the plan (its token, the data marker).
    let bytes = serde_json::to_string_pretty(&plan).map_or(usize::MAX, |t| t.len());
    if bytes > caps.max_bytes.saturating_sub(4096) {
        return Err(format!(
            "the dry run is {bytes} bytes, more than a result holds: no token is given for a \
             plan that cannot be read whole. Narrow it, or run it with `shapeshift`"
        ));
    }
    Ok(plan)
}

/// The longest one tool's run may take (`--call-timeout`): the server answers one call at a
/// time, so a run past it is stopped rather than left to hold every call behind it.
static CALL_TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
const DEFAULT_CALL_TIMEOUT: Duration = Duration::from_secs(30 * 60);

pub(super) fn set_call_timeout(d: Duration) {
    let _ = CALL_TIMEOUT.set(d);
}

/// Run this binary's command `args` with `--summary-json`, and its report: the command's JSON
/// document when it succeeded, else its error (with the report, when it gave one). A run past
/// the call timeout is stopped.
fn cli(args: &[OsString]) -> Result<Value, String> {
    use std::io::Read;
    let exe = std::env::current_exe().map_err(|e| format!("finding shapeshift: {e}"))?;
    let mut child = std::process::Command::new(exe)
        .args(args)
        .arg("--summary-json")
        .env("RUST_BACKTRACE", "0")
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("running shapeshift: {e}"))?;
    // Both streams are read as the run writes them, so a full pipe never holds it up.
    let drain = |r: Option<Box<dyn Read + Send>>| {
        std::thread::spawn(move || {
            let mut b = Vec::new();
            if let Some(mut r) = r {
                let _ = r.read_to_end(&mut b);
            }
            b
        })
    };
    let out_t = drain(
        child
            .stdout
            .take()
            .map(|r| Box::new(r) as Box<dyn Read + Send>),
    );
    let err_t = drain(
        child
            .stderr
            .take()
            .map(|r| Box::new(r) as Box<dyn Read + Send>),
    );
    let limit = *CALL_TIMEOUT.get().unwrap_or(&DEFAULT_CALL_TIMEOUT);
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!(
                    "the run took longer than the {}s a tool call may (--call-timeout), and was \
                     stopped: a table's commit is all or nothing, so the table holds this run \
                     whole or not at all (data files it wrote and never committed are left, \
                     named by no snapshot). Run it from the command line, or start the server \
                     with a longer --call-timeout",
                    limit.as_secs()
                ));
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(20)),
            Err(e) => return Err(format!("waiting for shapeshift: {e}")),
        }
    };
    let stdout = out_t.join().unwrap_or_default();
    let stderr = err_t.join().unwrap_or_default();
    struct Out {
        status: std::process::ExitStatus,
        stdout: Vec<u8>,
        stderr: Vec<u8>,
    }
    let out = Out {
        status,
        stdout,
        stderr,
    };
    let doc: Option<Value> = std::str::from_utf8(&out.stdout)
        .ok()
        .and_then(|s| s.lines().rev().find(|l| l.trim_start().starts_with('{')))
        .and_then(|l| serde_json::from_str(l).ok());
    match (out.status.success(), doc) {
        (true, Some(d)) => Ok(d),
        (_, Some(d)) if d["error"].is_object() => Err(d["error"]["message"]
            .as_str()
            .unwrap_or("the command failed")
            .to_string()),
        // A run that failed and still reported (a rule that stops a run, a conflict): an error
        // the agent reads as one, with the report the run gave.
        (false, Some(d)) => Err(format!(
            "shapeshift exited {}; its report: {d}",
            out.status
                .code()
                .map_or("on a signal".to_string(), |c| c.to_string())
        )),
        (_, None) => {
            let err = String::from_utf8_lossy(&out.stderr);
            let last = err
                .lines()
                .rev()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("no report");
            Err(format!("shapeshift exited {}: {last}", out.status))
        }
    }
}

/// Every file a table's snapshots name (manifest lists, manifests, data and delete files,
/// statistics files), held to the root, and the table's version: what a compaction reads and
/// an expiry deletes. A file already gone is held by where it would be.
fn check_table_files(r: &Root, dir: &Path) -> Result<u64, String> {
    super::check_table(r, dir)?;
    let version = shapeshift_iceberg::local_version(dir)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no Iceberg table at `{}`", dir.display()))?;
    let metadata: Value = serde_json::from_slice(
        &std::fs::read(dir.join(shapeshift_iceberg::metadata_key(version)))
            .map_err(|e| format!("{}: {e}", dir.display()))?,
    )
    .map_err(|e| e.to_string())?;
    let files =
        shapeshift_iceberg::LocalTableFiles::new(dir, shapeshift_iceberg::Anchors::of(&metadata));
    let held = |recorded: &str| -> Result<std::path::PathBuf, String> {
        let p = files.resolve(recorded).map_err(|e| e.to_string())?;
        if p.exists() || p.is_symlink() {
            return r.contains(&p);
        }
        // Gone already: held by the nearest of its directories that is there, as an output is
        // by its own, so a path outside the root is refused though its directory is gone too
        // (and might be back by the time an expiry acts on it).
        let mut up = p.parent();
        while let Some(d) = up {
            if let Ok(real) = std::fs::canonicalize(d) {
                if real.starts_with(r.path()) {
                    return Ok(p);
                }
                break;
            }
            up = d.parent();
        }
        Err(format!(
            "`{}` is outside the root this server writes under, though the table names it: \
             refused",
            p.display()
        ))
    };
    for s in metadata["snapshots"].as_array().into_iter().flatten() {
        let Some(list) = s["manifest-list"].as_str() else {
            continue;
        };
        let list = held(list)?;
        let Ok(bytes) = std::fs::read(&list) else {
            continue;
        };
        let manifests =
            shapeshift_iceberg::read_manifest_list(&bytes).map_err(|e| e.to_string())?;
        for m in manifests {
            let path = held(&m.path)?;
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            for e in shapeshift_iceberg::read_manifest_entries(&bytes).map_err(|e| e.to_string())? {
                held(&e.file_path)?;
            }
        }
    }
    // Every other file an expiry or relocation may read or remove: the statistics files of
    // both lists, and the earlier metadata files the table's log names.
    for list in ["statistics", "partition-statistics"] {
        for st in metadata[list].as_array().into_iter().flatten() {
            if let Some(p) = st["statistics-path"].as_str() {
                held(p)?;
            }
        }
    }
    for e in metadata["metadata-log"].as_array().into_iter().flatten() {
        if let Some(p) = e["metadata-file"].as_str() {
            held(p)?;
        }
    }
    Ok(version)
}

/// A spec an agent gives: it may read a local file and write a file or table under the root,
/// nothing else.
fn local_spec(text: &str) -> Result<DatasetSpec, String> {
    // What it would reach is refused before whether it is otherwise a valid spec is asked.
    let spec = DatasetSpec::decode(text).map_err(|e| e.to_string())?;
    refuse_pulls(&spec.source)?;
    if spec.sync.is_some() {
        return Err(
            "a spec with `sync:` reads a database and a topic: a tool reads local files \
                    only (run a dataset the operator defined for that)"
                .into(),
        );
    }
    if spec.output.catalog.is_some() {
        return Err(
            "a spec with `output.catalog` commits to a catalog: a tool writes under its \
                    root only"
                .into(),
        );
    }
    spec.validate().map_err(|e| e.to_string())?;
    Ok(spec)
}

fn refuse_pulls(source: &SourceSpec) -> Result<(), String> {
    let pulls = [
        (source.http.is_some(), "an endpoint (`source.http`)"),
        (source.mysql.is_some(), "a database (`source.mysql`)"),
        (source.postgres.is_some(), "a database (`source.postgres`)"),
        (source.kafka.is_some(), "a topic (`source.kafka`)"),
        // A directory anywhere on this machine, which `retain` deletes from.
        (source.log.is_some(), "a log (`source.log`)"),
    ];
    match pulls.iter().find(|(p, _)| *p) {
        Some((_, what)) => Err(format!(
            "the spec reads {what}: an agent's spec reads local files only, so no tool reaches \
             an address it was talked into. Run a dataset the operator defined instead"
        )),
        None => Ok(()),
    }
}

/// A dry run waiting for its real call.
struct Pending {
    tool: &'static str,
    table: std::path::PathBuf,
    args: Value,
    version: u64,
    at: Instant,
    /// What the real call passes to keep the dry run's plan (an expiry's cutoff, say).
    then: Vec<OsString>,
}

type Tokens = Arc<Mutex<HashMap<String, Pending>>>;

/// Keep a dry run's plan, and the token for it.
fn issue(tokens: &Tokens, p: Pending) -> String {
    let token = format!("dry-{}", uuid::Uuid::new_v4().simple());
    let mut t = tokens.lock().expect("tokens");
    t.retain(|_, p| p.at.elapsed() < TOKEN_LIFE);
    t.insert(token.clone(), p);
    token
}

/// The dry run `token` was given for, if it is good for this call: the same tool, table and
/// arguments, and the table not changed since. Taken either way, so a token is good once.
fn redeem(
    tokens: &Tokens,
    token: &str,
    tool: &str,
    table: &Path,
    args: &Value,
) -> Result<Pending, String> {
    let p = tokens
        .lock()
        .expect("tokens")
        .remove(token)
        .ok_or("that token is not one this server gave, or it was used: dry-run again")?;
    if p.at.elapsed() >= TOKEN_LIFE {
        return Err(format!(
            "that token is older than {} minutes: dry-run again",
            TOKEN_LIFE.as_secs() / 60
        ));
    }
    if p.tool != tool || p.table != table || &p.args != args {
        return Err(
            "that token is for another call (another tool, table or arguments): dry-run this one"
                .into(),
        );
    }
    Ok(p)
}

/// The arguments a dry run's token is bound to: every one but the token.
fn bound_args(a: &Value) -> Value {
    let mut a = a.clone();
    if let Some(o) = a.as_object_mut() {
        o.remove("token");
    }
    a
}

pub(super) fn local_write_tools(s: &mut Server, root: Root) {
    let r = root.clone();
    s.tool(Tool::new(
        "shapeshift_shape",
        "Shape a file under the root by a dataset spec into a Parquet file or an Iceberg table under the root, as `shapeshift shape` does: the run's report (rows in, out and rejected, the table's snapshot). The spec reads the local file given; one that pulls from an endpoint, a database or a topic is refused.",
        obj(
            json!({
                "input": { "type": "string", "description": "The file to read, under the root." },
                "spec_yaml": { "type": "string", "description": "The dataset spec, as YAML (shapeshift_validate_spec checks one)." },
                "output": { "type": "string", "description": "Where to write, under the root (default: the spec's `output.path`)." },
                "format": { "type": "string", "description": FORMAT },
                "xml_record": { "type": "string", "description": "For XML: the element each record is." },
                "append": { "type": "boolean", "description": "Iceberg: add a snapshot to the table there rather than replace it (default false; a spec with `merge_on` or `overwrite` writes onto it anyway)." },
            }),
            &["input", "spec_yaml"],
        ),
        Tier::Write,
        true,
        move |a| {
            let input = r.resolve(str_arg(a, "input")?)?;
            let yaml_in = str_arg(a, "spec_yaml")?;
            let mut spec = local_spec(yaml_in)?;
            // Whether the spec names its format itself (`jsonl` included, which is also the
            // default): only then does it not come from the file.
            let spec_says_format = serde_yaml::from_str::<serde_yaml::Value>(yaml_in)
                .ok()
                .and_then(|v| v.get("source")?.get("format").cloned())
                .is_some();
            let out = match a["output"].as_str() {
                Some(o) => o.to_string(),
                None if spec.output.path.trim().is_empty() => {
                    return Err("give `output`, or an `output.path` in the spec".into())
                }
                None => spec.output.path.clone(),
            };
            let out = r.resolve_out(&out)?;
            // The write tier adds, and loses nothing already there: a table is written onto,
            // its history kept; a file or directory there is never written over. Replacing a
            // table (a fresh one-snapshot table where it was) is not this tier's to do.
            if out.is_dir() && out.join("metadata").exists() {
                check_table_files(&r, &out)?;
                let onto = a["append"] == true
                    || !spec.output.merge_on.is_empty()
                    || spec.output.overwrite.is_some()
                    || spec.output.apply == Some(shapeshift_core::ApplyMode::Changelog);
                if !onto {
                    return Err(format!(
                        "`{}` is a table, and this call would replace it, losing its history: \
                         give `append: true` (or a spec with `merge_on` or `output.overwrite`) to \
                         write onto it",
                        out.display()
                    ));
                }
            } else if out.symlink_metadata().is_ok() {
                return Err(format!(
                    "`{}` is already there: the write tier writes a new file or table, or onto a \
                     table, never over what is there",
                    out.display()
                ));
            }
            // The file's format, unless the spec says one; and the XML record the call names,
            // whichever said XML.
            if a["format"].is_string() || !spec_says_format {
                spec.source.format = source_for(&input, a)?.format;
            }
            if let Some(record) = a["xml_record"].as_str() {
                spec.source.xml = Some(shapeshift_core::XmlOptions {
                    record: record.to_string(),
                });
            }
            spec.source.validate().map_err(|e| {
                e.to_string()
                    .replace("source.xml.record", "xml_record")
                    .replace("`source.xml`", "`xml_record`")
            })?;
            // The path the checks passed, as it is: one that is no UTF-8 cannot be written into
            // the spec unchanged, so it is refused rather than altered.
            spec.output.path = out
                .to_str()
                .ok_or_else(|| {
                    format!(
                        "`{}` is not UTF-8: name an output whose path is",
                        out.display()
                    )
                })?
                .to_string();
            spec.source.path = None;
            let yaml = spec.to_yaml().map_err(|e| e.to_string())?;
            let dir = std::env::temp_dir().join(format!("shapeshift-mcp-{}", uuid::Uuid::new_v4().simple()));
            // Its own, from the start (0700): the spec is not for another account to read while
            // the run reads it.
            let mut made = std::fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut made, 0o700);
            made.create(&dir).map_err(|e| e.to_string())?;
            // Removed however the call ends: a spec half written is not left behind.
            struct Gone(std::path::PathBuf);
            impl Drop for Gone {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let _gone = Gone(dir.clone());
            let spec_path = dir.join("spec.yaml");
            std::fs::write(&spec_path, yaml).map_err(|e| e.to_string())?;
            let mut args: Vec<OsString> = vec![
                "shape".into(),
                "--spec".into(),
                spec_path.clone().into(),
                "--input".into(),
                input.into(),
            ];
            if a["append"] == true {
                args.push("--append".into());
            }
            cli(&args)
        },
    ));
    let r = root;
    s.tool(Tool::new(
        "shapeshift_compact",
        "Compact an Iceberg table under the root, as `shapeshift compact` does: rewrite the data files that carry deletes, pack small files, in one `replace` snapshot. The rows stay the same, and earlier snapshots still read what they read.",
        obj(
            json!({
                "path": { "type": "string", "description": "The table's directory, under the root." },
                "target_file_size": { "type": "string", "description": "The size files are packed to (default 512MiB; 0 only applies deletes)." },
            }),
            &["path"],
        ),
        Tier::Write,
        false,
        move |a| {
            let dir = r.resolve(str_arg(a, "path")?)?;
            check_table_files(&r, &dir)?;
            let mut args: Vec<OsString> = vec!["compact".into(), dir.into()];
            if let Some(t) = a["target_file_size"].as_str() {
                args.push("--target-file-size".into());
                args.push(t.into());
            }
            cli(&args)
        },
    ));
}

pub(super) fn local_destructive_tools(s: &mut Server, root: Root) {
    let tokens: Tokens = Arc::default();
    let (r, t) = (root.clone(), tokens.clone());
    s.tool(Tool::new(
        "shapeshift_expire",
        "Expire an Iceberg table's old snapshots under the root, deleting the files only they need, as `shapeshift expire` does. Two calls: without `token`, a dry run that says what would be expired and deleted, and returns a token; then the same call with that token, which does it. The token is good once, for 10 minutes, and refused if the table changed.",
        obj(
            json!({
                "path": { "type": "string", "description": "The table's directory, under the root." },
                "older_than": { "type": "string", "description": "Expire snapshots older than this (default 5d; s, m, h, d or w)." },
                "retain_last": { "type": "integer", "minimum": 1, "description": "Keep at least this many of the newest snapshots, however old (default 1)." },
                "token": { "type": "string", "description": "The dry run's token: give it to expire." },
            }),
            &["path"],
        ),
        Tier::Destructive,
        false,
        move |a| {
            let dir = r.resolve(str_arg(a, "path")?)?;
            let version = check_table_files(&r, &dir)?;
            let older = a["older_than"].as_str().unwrap_or("5d");
            let older_ms = shapeshift_core::parse_duration_ms(older)?;
            let retain = a["retain_last"].as_u64().unwrap_or(1).max(1);
            let bound = bound_args(a);
            // Run in this process: the engine takes an instant to expire before, so the real
            // call expires before the very instant its dry run did, not one moved on since.
            let run = |cutoff_ms: i64, dry_run: bool| -> Result<Value, String> {
                let mut flags: Vec<OsString> = vec![
                    dir.clone().into(),
                    "--older-than".into(),
                    older.into(),
                    "--retain-last".into(),
                    retain.to_string().into(),
                ];
                if dry_run {
                    flags.push("--dry-run".into());
                }
                // The command's own arguments, for its report.
                let args = <crate::ExpireArgs as clap::Parser>::try_parse_from(
                    std::iter::once(OsString::from("expire")).chain(flags),
                )
                .map_err(|e| e.to_string())?;
                let summary = shapeshift_iceberg::expire_table(
                    &dir,
                    &shapeshift_iceberg::ExpireOptions {
                        older_than_ms: cutoff_ms,
                        retain_last: retain as usize,
                        dry_run,
                    },
                )
                .map_err(|e| e.to_string())?;
                Ok(crate::expire_json(&args, &summary))
            };
            match a["token"].as_str() {
                None => {
                    let cutoff = shapeshift_iceberg::snapshot_timestamp_ms().saturating_sub(older_ms);
                    let plan = whole_plan(run(cutoff, true)?)?;
                    let token = issue(
                        &t,
                        Pending {
                            tool: "shapeshift_expire",
                            table: dir.clone(),
                            args: bound,
                            version,
                            at: Instant::now(),
                            then: vec![cutoff.to_string().into()],
                        },
                    );
                    Ok(json!({
                        "dry_run": plan,
                        "token": token,
                        "token_expires_in_seconds": TOKEN_LIFE.as_secs(),
                        "next": "call shapeshift_expire again with the same arguments and this token to expire",
                    }))
                }
                Some(token) => {
                    let p = redeem(&t, token, "shapeshift_expire", &dir, &bound)?;
                    if p.version != version {
                        return Err(format!(
                            "the table changed since the dry run (version {} then, {version} now): \
                             dry-run again",
                            p.version
                        ));
                    }
                    let cutoff: i64 = p.then[0]
                        .to_str()
                        .and_then(|c| c.parse().ok())
                        .ok_or("internal error: a dry run's cutoff")?;
                    run(cutoff, false)
                }
            }
        },
    ));
    let (r, t) = (root, tokens);
    s.tool(Tool::new(
        "shapeshift_relocate",
        "Re-anchor an Iceberg table moved (or copied) to where it is under the root, as `shapeshift relocate` does: rewrite its metadata to name its files here, and remove the files that superseded. Two calls: without `token`, a dry run that says what would be rewritten, and returns a token; then the same call with that token, which does it. The token is good once, for 10 minutes, and refused if the table changed.",
        obj(
            json!({
                "path": { "type": "string", "description": "The table's directory, under the root." },
                "identity": { "type": "string", "enum": ["moved", "copy"], "description": "Whether the table was moved (it keeps its identity) or copied (it takes a new one). Default: decided from where it was written." },
                "token": { "type": "string", "description": "The dry run's token: give it to relocate." },
            }),
            &["path"],
        ),
        Tier::Destructive,
        false,
        move |a| {
            let dir = r.resolve(str_arg(a, "path")?)?;
            let version = check_table_files(&r, &dir)?;
            let identity: Vec<OsString> = match a["identity"].as_str() {
                None => Vec::new(),
                Some("moved") => vec!["--moved".into()],
                Some("copy") => vec!["--copy".into()],
                Some(other) => return Err(format!("`identity` is moved or copy, not `{other}`")),
            };
            let bound = bound_args(a);
            match a["token"].as_str() {
                None => {
                    let mut args: Vec<OsString> =
                        vec!["relocate".into(), dir.clone().into(), "--dry-run".into()];
                    args.extend(identity.iter().cloned());
                    let plan = whole_plan(cli(&args)?)?;
                    let token = issue(
                        &t,
                        Pending {
                            tool: "shapeshift_relocate",
                            table: dir,
                            args: bound,
                            version,
                            at: Instant::now(),
                            then: identity,
                        },
                    );
                    Ok(json!({
                        "dry_run": plan,
                        "token": token,
                        "token_expires_in_seconds": TOKEN_LIFE.as_secs(),
                        "next": "call shapeshift_relocate again with the same arguments and this token to relocate",
                    }))
                }
                Some(token) => {
                    let p = redeem(&t, token, "shapeshift_relocate", &dir, &bound)?;
                    if p.version != version {
                        return Err(format!(
                            "the table changed since the dry run (version {} then, {version} now): \
                             dry-run again",
                            p.version
                        ));
                    }
                    let mut args: Vec<OsString> = vec!["relocate".into(), dir.into()];
                    args.extend(p.then);
                    cli(&args)
                }
            }
        },
    ));
}

/// Whether a dataset path an agent gives stays in the console's data dir: relative, with no
/// `..` and no URL.
fn data_dir_path(p: &str) -> Result<(), String> {
    let path = Path::new(p.trim());
    if p.trim().is_empty() {
        return Err("`input_path` is required: a file in the console's data dir".into());
    }
    if p.contains("://") || path.is_absolute() {
        return Err(format!(
            "`{p}` is not a path in the console's data dir: give one relative to it"
        ));
    }
    if path
        .components()
        .any(|c| matches!(c, std::path::Component::ParentDir))
    {
        return Err(format!("`{p}` climbs out with `..`"));
    }
    Ok(())
}

pub(super) fn console_write_tools(s: &mut Server, c: Console) {
    let c1 = c.clone();
    s.tool(Tool::new(
        "shapeshift_run_dataset",
        "Run a dataset the console's operator defined, by name, as its Run button does: its run starts, and the console's run log follows it (shapeshift_get_run).",
        obj(
            json!({ "name": { "type": "string", "description": "The dataset's name." } }),
            &["name"],
        ),
        Tier::Write,
        true,
        move |a| c1.call("POST", "/api/dataset/run", Some(&json!({ "name": str_arg(a, "name")? }))),
    ));
    let c2 = c.clone();
    s.tool(Tool::new(
        "shapeshift_save_dataset",
        "Create or change a console dataset that reads a file in the console's data dir, as its Save button does. A dataset that pulls from an endpoint, a database or a topic is the operator's: it cannot be created, or changed, here.",
        obj(
            json!({
                "name": { "type": "string", "description": "The dataset's name." },
                "input_path": { "type": "string", "description": "The file it reads, relative to the console's data dir." },
                "spec_yaml": { "type": "string", "description": "The spec, as YAML (empty: infer the schema on every run)." },
                "format": { "type": "string", "description": "jsonl, json-array, csv, tsv, xml, avro or parquet (default jsonl)." },
                "to": { "type": "string", "enum": ["iceberg", "parquet"], "description": "What it writes (default iceberg)." },
                "append": { "type": "boolean", "description": "Iceberg: each run adds a snapshot (always: a tool never replaces a table, which would lose its history; `false` is refused)." },
                "freshness_minutes": { "type": "integer", "minimum": 1, "description": "No success within this many minutes is a stale table." },
            }),
            &["name", "input_path"],
        ),
        Tier::Write,
        false,
        move |a| {
            let name = str_arg(a, "name")?;
            let input = str_arg(a, "input_path")?;
            data_dir_path(input)?;
            // The write tier loses nothing: a table is written onto, never replaced.
            if a["append"] == false {
                return Err(
                    "`append: false` would replace the table, losing its history: a tool's \
                     dataset adds a snapshot each run"
                        .into(),
                );
            }
            let spec_yaml = a["spec_yaml"].as_str().unwrap_or("");
            if !spec_yaml.trim().is_empty() {
                local_spec(spec_yaml)?;
            }
            // A dataset that pulls is the operator's, whatever an agent would change it to. Only a
            // console that says there is no such dataset lets a new one be made: a console that
            // did not answer is no answer.
            let existing = c2
                .call_found("POST", "/api/dataset", Some(&json!({ "name": name })))
                .map_err(|e| format!("`{name}` was not saved: whether it pulls could not be read ({e})"))?;
            if existing.is_some_and(|d| d["source"].is_object()) {
                return Err(format!(
                    "`{name}` pulls from a source: it is the operator's to change, not a tool's"
                ));
            }
            // And the console looks again under the lock its save takes: a dataset made a pull
            // between the two is not written over.
            // It also refuses there what would lose history (a table replaced, a Parquet file
            // there written over), whatever an older client sends.
            let mut body = json!({ "name": name, "input_path": input, "spec_yaml": spec_yaml,
                "unless_pulled": true, "append": true });
            for k in ["format", "to", "freshness_minutes"] {
                if !a[k].is_null() {
                    body[k] = a[k].clone();
                }
            }
            c2.call("POST", "/api/dataset/save", Some(&body))
        },
    ));
    let c3 = c.clone();
    s.tool(Tool::new(
        "shapeshift_flush_connector",
        "Seal a push connector's spool now, as its Flush button does: its batch runs on the console's next tick.",
        obj(
            json!({ "name": { "type": "string", "description": "The connector's name." } }),
            &["name"],
        ),
        Tier::Write,
        false,
        move |a| c3.call("POST", "/api/connector/flush", Some(&json!({ "name": str_arg(a, "name")? }))),
    ));
    let c4 = c;
    s.tool(Tool::new(
        "shapeshift_resolve_incident",
        "Resolve a firing alert incident by hand, as its Resolve button does.",
        obj(
            json!({ "id": { "type": "string", "description": "The incident's id." } }),
            &["id"],
        ),
        Tier::Write,
        false,
        move |a| {
            c4.call(
                "POST",
                "/api/alerts/incident/resolve",
                Some(&json!({ "id": str_arg(a, "id")? })),
            )
        },
    ));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plan_too_long_to_show_whole_gets_no_token() {
        let ids = |n: usize| (0..n).map(|i| json!(i)).collect::<Vec<_>>();
        let fits = json!({ "snapshots": { "expired": ids(shapeshift_mcp::MAX_ITEMS) } });
        assert!(whole_plan(fits).is_ok());
        let cut = json!({ "snapshots": { "expired": ids(shapeshift_mcp::MAX_ITEMS + 1) } });
        let e = whole_plan(cut).unwrap_err();
        assert!(e.contains("no token"), "{e}");
        // A path longer than a result shows, and a plan past the bytes a result holds: no
        // token either.
        let long = json!({ "moved": [{ "from": "x".repeat(4_001), "to": "y" }] });
        let e = whole_plan(long).unwrap_err();
        assert!(e.contains("no token"), "{e}");
        let big: Vec<Value> = (0..150)
            .map(|i| json!(format!("{i}{}", "p".repeat(2_000))))
            .collect();
        let e = whole_plan(json!({ "files": big })).unwrap_err();
        assert!(e.contains("bytes") && e.contains("no token"), "{e}");
        assert!(whole_plan(json!({ "moved": [{ "from": "x".repeat(4_000), "to": "y" }] })).is_ok());
    }

    #[test]
    fn an_agents_spec_reads_local_files_and_writes_under_the_root_only() {
        let base = "dataset: d\noutput: { format: parquet, path: out.parquet }\n";
        assert!(local_spec(base).is_ok());
        for (extra, why) in [
            (
                "source: { http: { url: 'https://example.com/x' } }\n",
                "an endpoint",
            ),
            (
                "source: { postgres: { url: 'postgres://u@db/x', table: t } }\n",
                "a database",
            ),
            (
                "source: { kafka: { brokers: [b:9092], topic: t } }\n",
                "a topic",
            ),
            (
                "source: { log: { path: /var/lib/shapeshift/spool/c/log, retain: 0s } }\n",
                "a log",
            ),
        ] {
            let e = local_spec(&format!("{extra}{base}")).unwrap_err();
            assert!(e.contains(why), "{e}");
        }
        let e = local_spec(
            "dataset: d\noutput: { format: iceberg, catalog: { uri: 'http://127.0.0.1:1', table: a.b } }\n",
        )
        .unwrap_err();
        assert!(e.contains("catalog"), "{e}");
        for (p, ok) in [
            ("in/x.csv", true),
            ("/etc/x", false),
            ("../x", false),
            ("s3://b/k", false),
            ("", false),
        ] {
            assert_eq!(data_dir_path(p).is_ok(), ok, "{p}");
        }
    }

    #[test]
    fn a_token_is_good_once_for_its_own_call() {
        let tokens: Tokens = Arc::default();
        let args = json!({ "path": "t", "older_than": "1d" });
        let pending = || Pending {
            tool: "shapeshift_expire",
            table: "/r/t".into(),
            args: args.clone(),
            version: 3,
            at: Instant::now(),
            then: Vec::new(),
        };
        let t = issue(&tokens, pending());
        assert!(redeem(&tokens, &t, "shapeshift_relocate", Path::new("/r/t"), &args).is_err());
        let t = issue(&tokens, pending());
        let other = json!({ "path": "t", "older_than": "1h" });
        assert!(redeem(&tokens, &t, "shapeshift_expire", Path::new("/r/t"), &other).is_err());
        let t = issue(&tokens, pending());
        assert!(redeem(&tokens, &t, "shapeshift_expire", Path::new("/r/t"), &args).is_ok());
        assert!(
            redeem(&tokens, &t, "shapeshift_expire", Path::new("/r/t"), &args).is_err(),
            "used"
        );
        assert_eq!(
            bound_args(&json!({ "path": "t", "token": "x" })),
            json!({ "path": "t" })
        );
    }
}
