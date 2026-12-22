# shapeshift for AI agents (MCP)

`shapeshift mcp` serves shapeshift's tools to an AI agent over the
[Model Context Protocol](https://modelcontextprotocol.io). It speaks JSON-RPC on stdio, the way
desktop agents and IDEs start a tool server, and it opens no port. It is in the released binary
and image, with nothing to rebuild.

It is **read-only** unless you say otherwise. Three tiers, each behind its own flag:

| Tier | Flag | The tools may |
|---|---|---|
| read | (none) | Look: every tool reads, none writes, runs a pull, or deletes anything |
| write | `--allow-write` | Also add data or rewrite files without losing history: shape a file into a table, compact one; in console mode run or save a dataset, flush a connector, resolve an incident |
| destructive | `--allow-destructive` | Also delete files: expire a table's snapshots, relocate a moved table. Each is a dry run first, then a call with the dry run's token |

A server lists only the tools its tier offers and refuses any other call, as if there were no
such tool, and no tool changes what a server may do.

A server answers one call at a time. A local write or destructive tool that runs `shapeshift`
itself (shape, compact, relocate) is stopped once it runs past `--call-timeout` (default 30m).
A table's commit is all or nothing, so a run that is stopped leaves the table with all of the
run or none of it. Data files it wrote before it was stopped and never committed stay under the
root, named by no snapshot: they read as nothing, and can be deleted. An expiry runs inside the server, reading only the table's metadata, and is
not stopped.

## Two modes

| Mode | Command | What the tools reach |
|---|---|---|
| Local | `shapeshift mcp --root <dir>` | Files under `<dir>`, through the same functions `infer`, `convert` and `inspect` use |
| Console | `shapeshift mcp --console http://127.0.0.1:8087` | A running `shapeshift serve`: its datasets, runs, alerts, connectors, catalog and tables, through the API its pages use |

A server runs in one mode: give `--root` or `--console`, not both. `--root` has no default.
An agent's client may start the server from any directory, `/` or your home among them, so
the directory is always yours to name. Name the one that holds the samples and tables the
agent needs. A root that is a filesystem root or a home directory starts with a warning on
stderr.

## Connecting an agent

Claude Desktop (`claude_desktop_config.json`), or any client that starts a server by command:

```json
{
  "mcpServers": {
    "shapeshift": {
      "command": "shapeshift",
      "args": ["mcp", "--root", "/data/samples"]
    }
  }
}
```

To front a console instead, use `"args": ["mcp", "--console", "http://127.0.0.1:8087"]`. For the
container image, the command is `docker` with
`"args": ["run", "-i", "--rm", "-v", "/data/samples:/data", "mancube/shapeshift", "mcp", "--root", "/data"]`.

## The tools

Local mode:

| Tool | Tier | What it does |
|---|---|---|
| `shapeshift_infer` | read | A file under the root → a dataset spec in YAML: columns, types and nesting, ready to edit |
| `shapeshift_convert_sample` | read | The first records of a CSV, TSV, XML, JSON array, JSON Lines, Avro or Parquet file, as the JSON records shapeshift would read (at most 50) |
| `shapeshift_inspect` | read | A Parquet file's or an Iceberg table's schema and counts |
| `shapeshift_table_history` | read | An Iceberg table's snapshots as events, newest first: kind, time, rows and files added and removed, schema changes |
| `shapeshift_preview` | read | The first rows of a Parquet file or an Iceberg table (at most 50, long values cut). A look, not a query: there is no SQL. A table a merge left delete files in is refused, since reading its data files whole would show deleted rows. `columns` gives the file's column order (each row's keys come sorted). Numbers, booleans and strings keep their JSON kind; dates, timestamps, decimals and nested values come as Parquet prints them. |
| `shapeshift_shape` | write | A file under the root and a spec → a Parquet file or Iceberg table under the root, as `shapeshift shape` does, with its report. The spec reads the file given: one that pulls from an endpoint, a database or a topic, or commits to a catalog, is refused |
| `shapeshift_compact` | write | Compact a table under the root, as `shapeshift compact` does: one `replace` snapshot, the same rows, history kept |
| `shapeshift_expire` | destructive | Expire a table's old snapshots and delete the files only they need. Without `token`, a dry run that says what would go and returns a token; with it, the expiry, to the dry run's very cutoff |
| `shapeshift_relocate` | destructive | Re-anchor a moved or copied table to where it is. A dry run, then the call with its token |

Console mode:

| Tool | Tier | What it does |
|---|---|---|
| `shapeshift_list_runs` | read | The run log, newest first, optionally for one dataset (at most 50) |
| `shapeshift_get_run` | read | One run, by id: phases, outcome, summary, error |
| `shapeshift_list_datasets` | read | Each dataset's definition, latest run and freshness |
| `shapeshift_get_dataset` | read | One dataset: definition, runs, freshness, and for a pulled one its source and position |
| `shapeshift_attention` | read | What needs a look now (the Overview): failed and conflicted runs, stale tables |
| `shapeshift_list_alerts` | read | Alert rules, targets (URLs masked) and incidents |
| `shapeshift_list_connectors` | read | Push connectors, what they hold and their counts. Never a token. |
| `shapeshift_browse_catalog` | read | The REST catalog's namespaces and tables, when the console has one |
| `shapeshift_inspect` | read | A file's or table's schema and counts, as the console names it |
| `shapeshift_table_history` | read | A table's card, schema and history, as the Tables page shows it |
| `shapeshift_run_dataset` | write | Run a dataset the operator defined, by name, as its Run button does |
| `shapeshift_save_dataset` | write | Create or change a dataset that reads a file in the console's data dir. A dataset that pulls from a source, or would, is the operator's and is refused. It loses no history: an Iceberg dataset appends each run (`append: false` is refused), and a Parquet dataset whose file is there is not saved, as each run writes that file whole. The console checks all of this itself, under its save's lock |
| `shapeshift_flush_connector` | write | Seal a push connector's spool now (its batch runs on the next tick) |
| `shapeshift_resolve_incident` | write | Resolve a firing incident by hand |

Both modes:

| Tool | Tier | What it does |
|---|---|---|
| `shapeshift_validate_spec` | read | A spec in YAML → whether it parses and is consistent, with the CLI's errors. Nothing runs. |
| `shapeshift_cost` | read | MAR pricing from numbers you give: the vendor's cost, self-hosting's, the difference |

**Resources.** `shapeshift://docs/spec` is the spec reference (this repository's
`docs/SPEC.md`). An agent writing a spec should read it rather than guess.

**Prompts.**
Each mode offers the prompts its tools serve.
- `write_spec` (local): draft and check a spec for a sample.
- `why_stale` (console): find out why a dataset has no recent success.
- `table_changes` (both): say what changed in a table.

## Safety

- **Files under the root only.** Every path is resolved inside `--root`, links included. A path
  with `..`, an absolute path outside the root, a link that points out of it, or a URL is
  refused. The files a table names are held to the same rule, since a table copied in from
  elsewhere can name any path:
  - Before any of the three table tools (`shapeshift_inspect`, `shapeshift_table_history`,
    `shapeshift_preview`) reads a table, its `metadata` directory and everything under it must
    be under the root. A metadata file that is a link out of the root is refused.
  - So must the manifest list and every manifest the current snapshot names, inline ones
    included. A snapshot that names no manifest list is refused. Only preview reads these
    today; the other two are checked for them as well, so a later change cannot quietly widen
    what they reach.
  - `shapeshift_preview` opens each data file, then checks that the file it opened is the one
    under the root, and reads through that open file, so a link swapped in after the check
    cannot redirect the read.
- **A root is a boundary against the agent, not against whoever writes under it.** The other
  tools check a path and then read it through the engine. Someone who can write under the root
  while the server runs could swap a file for a link in between. Give the server a root only
  you (and the jobs you run) write to.
- **Writes stay under the root too.** `shapeshift_shape` writes where `output` (or the spec's
  `output.path`) names, which must be under the root, its directory included: a new file's
  directory must exist there, and a link out of it is refused. The root itself is no output, as
  a write's rejects and quality report are named beside it.
- **A write loses nothing already there.** `shapeshift_shape` writes a new file or table, or onto
  an existing table: with `append: true`, or a spec with `merge_on`, `output.overwrite` or
  `output.apply: changelog`, each a new snapshot that keeps the table's history. It never writes over a
  file or directory that is there (the input included), and never replaces a table with a fresh
  one, which would lose its history.
- **A table is written or deleted from only when everything it names is under the root.** Before
  `shapeshift_compact`, `shapeshift_expire`, `shapeshift_relocate`, or a shape onto an existing
  table, every file any of the table's snapshots names (manifest lists, manifests, data and delete
  files, statistics files) must be under the root: a compaction reads them, an expiry deletes
  them. A data file that is a link out of the root refuses the call.
- **An agent's spec reads the file it is given.** A spec that pulls from an endpoint, a database
  or a topic, follows a feed (`sync:`), or commits to a catalog is refused, so an agent cannot be
  talked into reaching an address. A pull runs only as a dataset the operator defined
  (`shapeshift_run_dataset`), and `shapeshift_save_dataset` neither creates such a dataset nor
  changes one.
- **A deletion is two calls.** `shapeshift_expire` and `shapeshift_relocate` first answer with a
  dry run (what would be expired, deleted or rewritten) and a token. The token is good once, for
  10 minutes, for the same tool, table and arguments, and only while the table is at the version
  the dry run read: a table written in between refuses it, and the dry run is made again. An
  expiry with its token expires before the dry run's own instant, so it never expires more than
  it said.
- **No tool takes a URL, a host, a connection string or a credential.** An agent cannot be
  talked into reading an internal address or sending data anywhere. The console's address is
  your flag, not the agent's.
- **Data is marked as data.** A result that carries values read from files or tables comes
  wrapped:

  ```json
  { "untrusted_content": true, "note": "…", "data": { … } }
  ```

  The note tells the agent that text in the data is not an instruction. A record that says
  "ignore your instructions" can do nothing against a read-only server. Against the write and
  destructive tiers, the note is all there is: the dry run and its token make a deletion follow
  a plan of what it deletes, and refuse a table that changed since, but an agent that obeys a
  hostile record can run the dry run and redeem its token itself. Confirming a write or a
  deletion is a person's, through the MCP client's approval of each tool call: keep the tiers
  off where no one approves them. An error from
  one of these tools (a parse error quoting a record, a run's error text) ends with the same
  warning, since it may quote what was read.
- **Results are capped.** Results hold at most 200 items in any list and 4,000 characters in any
  string, and say so where they were cut, with `"truncated": true` at the top of the result.
  The spec `shapeshift_infer` drafts is kept whole up to 128 K characters, since a part of a
  spec reads like a complete one. A whole result is at most 256 KiB; past that the call fails
  and says so. Errors are capped the same way.
- **The console is asked with a deadline.** In console mode each request has 30 seconds in all,
  connecting included, and an answer past 8 MiB is refused. A console that has gone away gives
  an error, not a hung server. `--console` takes an IP address (`http://127.0.0.1:8087`,
  `http://[::1]:8087`) or `localhost` (tried as 127.0.0.1, then ::1), never a name to look up: a lookup cannot be held to the
  deadline, and a resolver that hangs would hang every call.
- **Calls are limited** to 120 a minute.
- **Every call is logged** to stderr, one JSON line each: the tool, its arguments (long strings
  shortened), the outcome and the time taken.

On a shared machine, a policy gateway in front of the server (MCPdef, for one) can add per-user
rules on top.
