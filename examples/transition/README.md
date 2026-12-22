# Referee a copied topic — `shapeshift transition`

Two sides of a topic, as directories of dumps: `old/` holds `orders` (two partitions, 200
records each, a consumer group `billing`); `new/` holds the exact copy that MirrorMaker 2's
default policy names `old.orders`. [`transition.yaml`](./transition.yaml) says which is which
and how much to compare.

In a build with the referee (`cargo build --release -p shapeshift-cli --features transition`):

```bash
shapeshift transition check --spec examples/transition/transition.yaml --require proven
```

```text
transition: proven, by sample
  behind: 0 record(s) over 2 partition(s); old side fenced
  records: 6 range(s); 300 records compared, all equal: fewer than 1 in 100 differ, at 95%
  groups: 2 position(s) checked; 0 record(s) will be read again; 0 not yet judged
  schemas: 0 id(s) seen, 0 checked, 0 unresolved, 0 subject(s) compared; settings: 0 differ
  journal: transition.journal (10 entries), head …; seed …
```

Then make it go wrong, on a copy of this directory:

- **Change one record.** Edit a line's `value` in `new/topics/old.orders/1.jsonl` and set
  `sample.records: all`. The check reports `diverged`: `Differs at orders[1] …: the value
  differs`.
- **Set a group back.** Lower `billing`'s offset in `new/groups.json`. The group now reads
  records again, and the report counts them.
- **Delete a partition's last lines.** The new side is now behind and no longer `proven`: it
  is `fenced` while it is within `level_within` (1,000 records by default), and `copying`
  past it.

Asked again, the check prints its verdict from the journal without reading anything; delete
`transition.journal` to check afresh. `--summary-json` and `--metrics-file` give the same as
JSON and Prometheus text. [`shapeshift-transition/README.md`](../../shapeshift-transition/README.md)
is the reference: every field of the spec, the states, the journal and the outputs.

For two clusters, give each side `brokers:` (and `tls:`, `sasl:`) instead of `dir:`.
