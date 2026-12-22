# shapeshift transition

A referee for a topic copied to a new cluster: when a Kafka topic is moved (MirrorMaker 2,
Cluster Linking, a replicator, or a fresh producer), something has to say when the copy is
sound and the old side can go. `shapeshift transition check` reads both sides and rules. It
copies nothing, serves no client and changes nothing on either side.

New in 0.7, as a basic version: the check over two clusters (or two directories of topic
dumps), a sample of records compared, consumer groups' positions, topic settings, and a
journal that makes a long check safe to interrupt.

```text
  old side ──┐                       ┌── new side
             ▼                       ▼
          [ Log ]                 [ Log ]        read-only: no method writes
             └──────────┬───────────┘
                        ▼
       bounds ─▶ plan ─▶ compare ─▶ groups, schemas, settings ─▶ fence ─▶ verdict
                        │
                        ▼
                   [ Journal ]                    the only state: one file
```

## Build it

It is not in the lean release binary or the container image. Build it from source:

```bash
cargo build --release -p shapeshift-cli --features transition
```

A build without it still knows the word: `shapeshift transition` says how to get it.

## Try it

[`examples/transition/`](../examples/transition/README.md) holds two directories of topic
dumps, an exact copy of `orders` that MirrorMaker 2 named `old.orders`, and a spec:

```text
$ shapeshift transition check --spec examples/transition/transition.yaml --seed 7
transition: proven, by sample
  behind: 0 record(s) over 2 partition(s); old side fenced
  records: 6 range(s); 300 records compared, all equal: fewer than 1 in 100 differ, at 95%
  groups: 2 position(s) checked; 0 record(s) will be read again; 0 not yet judged
  schemas: 0 id(s) seen, 0 checked, 0 unresolved, 0 subject(s) compared; settings: 0 differ
  journal: transition.journal (10 entries), head eb084615…c690; seed 7
```

A copy with one value changed and a consumer group set back, checked in full
(`sample.records: all`):

```text
transition: diverged
  behind: 0 record(s) over 2 partition(s); old side fenced
  records: 8 range(s); 1 records found wrong
  groups: 2 position(s) checked; 30 record(s) will be read again; 0 not yet judged
  schemas: 0 id(s) seen, 0 checked, 0 unresolved, 0 subject(s) compared; settings: 0 differ
  found: 1 × Differs
    Differs at orders[1] old 120, new 120: the value differs (1 record(s))
```

A report names topics, partitions, offsets, groups and schema ids. It never prints a key or a
value.

## The spec

```yaml
transition:
  old: { brokers: [old-1.example.com:9096], tls: {}, sasl: { mechanism: scram-sha-512, username: referee, password_env: OLD_KAFKA_PASSWORD } }
  new: { brokers: [new-1.example.com:9096], tls: {}, prefix: old., sasl: { mechanism: scram-sha-512, username: referee, password_env: NEW_KAFKA_PASSWORD },
         registry: { url: "https://registry.new.example.com", username: referee, password_env: NEW_REGISTRY_PASSWORD } }
  topics: [orders, "payments.*"]
  sample: { records: 300000, range: 1000 }
  fence_wait: 30s
```

| Field | Default | What it is |
|---|---|---|
| `old`, `new` | required | Each side: `dir` (a directory of topic dumps) or `brokers` (`host:port` list) |
| `<side>.prefix` | none | This side names each topic with this prefix (`old.` for MirrorMaker 2's default policy); `topics` are named without it |
| `<side>.tls` | none: plaintext | `{}`, or `{ ca_file: path }` beside the bundled public roots; the certificate must name the host |
| `<side>.sasl` | none | `mechanism` (`plain`, `scram-sha-256`, `scram-sha-512`), `username` or `username_env`, and `password_env`. Needs `tls`, unless `--insecure-source` |
| `<side>.registry` | none | The side's schema registry: `url`; basic auth (`username` or `username_env`, and `password_env`) or `bearer_env`; `ca_file`, the CA its certificate chains to instead of the bundled roots. A credential needs `https://`, unless `--insecure-source` |
| `topics` | required | Names; a trailing `*` matches a prefix, `*` alone every topic |
| `offsets` | `preserved` | `preserved`: a record at offset *o* is at *o* on the new side. `translated`: the same records in the same order, at other offsets |
| `groups` | every group | Consumer groups to check: names, or prefixes with a trailing `*` |
| `sample.records` | `300000` | How many records to compare, `all`, or `none`. No cap: `all` reads every record both sides hold. `none` compares no record at all, not even a partition's first and last range as `0` does: for a run whose records are checked elsewhere. It reads the ends, the fence, groups, schemas and settings, and is never `proven` (at most `fenced`) |
| `sample.range` | `1000` | Consecutive offsets in one range of the sample |
| `sample.window` | `10000` | For a translated copy: how far past where a record is expected it is looked for |
| `level_within` | `1000` | How many records the new side may be behind and still be level |
| `fence_wait` | `0s` | How long the old side's ends must hold still to count as fenced (`500ms`, `30s`, `2m`) |
| `timestamps` | `true` | Whether a record's timestamp must be equal. Off for a copy that produces again into a `LogAppendTime` topic |
| `max_findings` | `100` | How many findings are kept in full; every finding is counted |

Paths in a transition spec (`dir`, `ca_file`) are from the spec's own directory.

A **registry** is read with the API Confluent's Schema Registry serves, which Karapace, Redpanda
and Apicurio's compatibility API serve too; only `GET`s, nothing is registered. With one on each
side:

- every schema id the compared records carry (a value framed as a registry's serializers frame
  it: a zero byte, then the id) must name the same schema on both. Spacing and the order of an
  Avro or JSON schema's keys do not count; its type and references do;
- each checked topic's subjects, `<topic>-key` and `<topic>-value` (the default naming), must
  hold the same versions on both, the latest naming the same id. A subject the old side does not
  hold is not compared. A copied registry keeps its subjects' names, so a side's `prefix` is not
  added to them.

A side with no registry resolves ids from its dump's `schemas.json`, or not at all (a cluster):
those ids are counted as unresolved, and nothing is claimed about them. Missing is said only
of a side that could have held it. With a registry on the old side only, its subjects are
counted as not compared rather than as missing, and the run is not made to diverge by the
side that has none.

One run looks up at most 1,000 schema ids and 2,000 subjects; any past that are counted as
unresolved (`unresolved`, `subjects_unresolved`), never as checked. A `url` that answers 404
without a registry's error body (a wrong path, a proxy's page) is an error, not an empty
registry.

A directory of dumps is `<dir>/topics/<topic>/<partition>.jsonl`, one record a line in offset
order: `{"offset": …, "ts": …, "key": …, "value": …, "headers": …}` (`key_b64`, `value_b64`
for bytes that are not text). That is the shape `kcat -J` prints. Beside them, optionally:
`topics/<topic>/settings.json`, `groups.json` (`{"<group>": {"<topic>": {"<partition>":
<offset>}}}`) and `schemas.json` (`{"<id>": "<schema>"}`).

## The states

| State | Means |
|---|---|
| `copying` | The new side is further behind than `level_within` |
| `level` | Within `level_within`, and nothing found wrong |
| `fenced` | Level, and the old side's ends held still for `fence_wait` |
| `proven` | Fenced, and the new side has everything up to the old side's ends |
| `diverged` | Something was found wrong: a record that differs or is missing, a hole retention left, a group that would skip records or has no position, another number of partitions, a cleanup policy, a schema or a subject's versions that differ |

`--require level` or `--require proven` sets the state the check must reach to exit 0. With no
`--require`, it exits 0 when nothing was found wrong. Exit 1: not reached, or the check could
not be made (`--summary-json`'s `ok` tells which). Exit 2: a usage error.

What a clean run says is bounded by what it read, and it says so: "300 records compared, all
equal: fewer than 1 in 100 differ, at 95%". It says "every record" only when its ranges covered
every record both sides hold.

## A drill

A clean check does not show that it would have caught a fault on this stream, at this size. A
drill does: `--drill SHARE` alters that share of the records the check reads from the new side
(a fraction in (0, 1] of at least one in a billion, counted in whole parts per billion: `0.001`
is one in a thousand), as they are read, chosen by the seed.

```bash
shapeshift transition check --spec transition.yaml --journal drill.journal --drill 0.001 --seed 7
```

- **Nothing is written to either side.** A record is altered in the check's memory after it
  is read: a byte is added to its value, or a null value is made one byte.
- **What it alters is known in advance.** It follows from the seed alone
  (`drill::altered(seed, partition, offset, share)`), so its findings can be checked against
  it. `--seed` is the drill's seed as well as the sample's. Where the copy keeps offsets, each
  altered record that is read is one `differs` finding at its offset. Where it does not, the
  new side's offsets choose what is altered, and an altered record at the first offset of a
  range cannot be the range's anchor: it is counted `lost`, with a `drift` beside it.
- **How often a sample catches it.** A drill misses every altered record with the chance
  (1 − share)^records read: at one in a thousand and a sample of 3,000, about 5 runs in 100.
- **It is never `proven`.** A drill that would be proven is `fenced`. It always exits 1, and
  `--require` is refused with it.
- **It says it is a drill**: on the text report's first line, as `drill` (`share`, `seed`) in
  `--summary-json`, as `shapeshift_transition_drill 1` in the metrics file, and in
  `journal verify`. A drill's journal is carried on only as the same drill, and a check's
  journal never as a drill, so give a drill a journal of its own.

## The journal

Every step that counts is one line appended to the journal and synced before the check moves
on. The journal is `--journal`, or beside the spec with `.journal` for its extension
(`transition.yaml` → `transition.journal`).

- **Resuming.** A check that is interrupted carries on from where its journal ends, with the
  same plan and seed, and reads nothing twice.
- **Finished checks.** One that finished prints its verdict again, without reading anything.
- **Tamper evidence.** Each line carries the hash of the one before, so the last hash (the
  report's `head`) stands for the whole run.

```bash
shapeshift transition journal verify examples/transition/transition.journal [HEAD]
```

This checks that every entry follows the one before. Given the `head` a run printed, it also
checks that the journal still ends there. Without it, a journal rewritten from some line on,
its hashes made again, still passes: keep the `head` where the journal's writer cannot change
it (the cutover's log, a ticket).

## Its outputs

- **`--summary-json`**: one JSON document, `{"summary_version": 1, "command": "transition
  check", "ok": …, "transition": {…}}`. The `transition` object holds:
  - `state`, `reached`, `required`, `bound`, `fenced`, `behind_records`;
  - `partitions` (each one's start and end on both sides), `equal_records`,
    `unverified_records`, `ranges`, `seed`;
  - `findings` and `findings_by_kind`;
  - `groups`, `schemas` (`seen`, `checked`, `unresolved`, `subjects`, `subjects_unresolved`,
    `findings`), `settings`, and `journal` (`path`, `entries`, `head`);
  - `drill`: `null`, or a drill's `share` and `seed`.
- **`--metrics-file PATH`**: the check's numbers in the Prometheus text format, written on exit,
  labelled `command="transition check"`:
  - `shapeshift_transition_state{state}`;
  - `shapeshift_transition_behind_records{topic}`;
  - `shapeshift_transition_findings{kind}`;
  - `shapeshift_transition_records_equal`, `shapeshift_transition_unverified_records`;
  - `shapeshift_transition_groups_reading_again_records`;
  - `shapeshift_transition_fenced`, `shapeshift_transition_reached`,
    `shapeshift_transition_drill`;
  - the run gauges every command writes.

## What it is careful about

- **Read-only.** `Log`, the trait a side is read through, has no method that writes.
- **Lightweight.** One thread, no listener, no database. It holds two ranges of records at a
  time, whatever the size of the topic.
- **Credentials.** A password or token only from the environment variable the spec names,
  never from the spec, and only under TLS (a cluster's `tls`, a registry's `https://`) unless
  `--insecure-source`. With SCRAM the password never crosses the wire. Every socket read and
  write is held to the request's deadline; a registry is not followed through a redirect, and
  one on this machine is never reached through a proxy.

## Not in this version

- Subjects named by another strategy than the topic's name (`RecordNameStrategy`): only
  `<topic>-key` and `<topic>-value` are compared, though every id the records carry is.
- Mutual TLS (a client certificate), OAUTHBEARER and AWS IAM.
- Proof of every record without reading them all: `sample.records: all` reads both sides in
  full.

## Embed it

The command is a thin layer over this crate. To referee from your own program:

```rust
use shapeshift_transition::run::{run_check, CheckArgs};

let checked = run_check(&CheckArgs {
    spec: "transition.yaml".into(),
    journal: None,
    require: Some(shapeshift_transition::Require::Proven),
    seed: None,
    drill: None,
    insecure: false,
})?;
println!("{}", checked.to_json());
```

`shapeshift_transition::check` takes any two `Log`s:
- `MemLog`, in memory;
- `FileLog`, a directory of dumps;
- `kafkalog::KafkaLog` (feature `kafka`), a cluster;
- your own, held to what `contract` says a `Log` must do.

`Prefixed` wraps one whose topics carry a prefix, and `Drilled` a new side for a drill
(`Options::drill` does it for a check).

`run::with_side` opens one side of a spec (with its topic prefix), for a tool that reads one
cluster only.

`check::compare_from_anchor` compares a translated range from a known anchor as a run does, and
its `Compared::next_new` says where the walk ended on the new side.

`offsetsync::OffsetSyncs::read` reads MirrorMaker 2's offset syncs from any `Log`
(`offsetsync::syncs_topic(alias)` names the topic): for one old-side topic, the old-side
offsets MirrorMaker 2 recorded with the new-side offset each record landed at. `exact` is the
new-side offset where a sync names an old-side one, and `at_or_after` the first sync at or
past it. Nothing between two syncs is guessed, and a record that isn't a sync fails the read.
