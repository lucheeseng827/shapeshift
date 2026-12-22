# Coverage: every feature, and the module that teaches it

This file is the authority for what the workshop covers. `./workshop/coverage-check.sh` keeps it
honest, in the lab shell:

- every subcommand of `shapeshift`, and every flag of each, has a row in the CLI table below;
- every field of the dataset spec ([SPEC.md](../docs/SPEC.md) §2) has a row in the spec table;
- a row's module is `NN.M` (track `NN`, module `M`); once that track's `README.md` exists, the
  flag or field must appear in it, written as code (`` `--append` ``, `` `merge_on` ``).

A new flag without a row fails the check, so the workshop cannot fall behind the binary. A row
whose track is not written yet is reported, not failed, while the workshop is being built.

## The command line

| Command | Flag | Module |
|---|---|---|
| shapeshift | `--help` | 01.1 |
| shapeshift | `--version` | 01.1 |
| shapeshift | `--verbose` | 01.1 |
| infer | `--input` | 01.4 |
| infer | `--format` | 01.5 |
| infer | `--delimiter` | 01.5 |
| infer | `--no-header` | 01.5 |
| infer | `--columns` | 01.5 |
| infer | `--all-strings` | 01.5 |
| infer | `--xml-record` | 01.5 |
| infer | `--sample` | 01.4 |
| infer | `--no-flatten` | 01.4 |
| infer | `--dataset` | 01.4 |
| infer | `--where` | 02.3 |
| infer | `--out` | 01.4 |
| shape | `--spec` | 01.4 |
| shape | `--input` | 01.2 |
| shape | `--output` | 01.2 |
| shape | `--to` | 01.3 |
| shape | `--format` | 01.5 |
| shape | `--delimiter` | 01.5 |
| shape | `--no-header` | 01.5 |
| shape | `--columns` | 01.5 |
| shape | `--all-strings` | 01.5 |
| shape | `--xml-record` | 01.5 |
| shape | `--compression` | 02.3 |
| shape | `--dataset` | 01.2 |
| shape | `--append` | 01.3 |
| shape | `--partition-by` | 02.3 |
| shape | `--where` | 02.3 |
| shape | `--merge-on` | 02.4 |
| shape | `--catalog` | 02.6 |
| shape | `--table` | 02.6 |
| shape | `--warehouse` | 02.6 |
| shape | `--insecure-catalog` | 02.6 |
| shape | `--on-drift` | 02.2 |
| shape | `--rescue-column` | 02.2 |
| shape | `--pipeline` | 02.8 |
| shape | `--run-id` | 02.4 |
| shape | `--summary-json` | 02.8 |
| shape | `--metrics-file` | 04.3 |
| shape | `--from` | 02.7 |
| shape | `--records` | 02.7 |
| shape | `--query` | 02.7 |
| shape | `--source-table` | 02.7 |
| shape | `--watermark` | 02.7 |
| shape | `--start` | 02.7 |
| shape | `--max-records` | 02.7 |
| shape | `--max-pages` | 02.7 |
| shape | `--max-wait` | 02.7 |
| shape | `--insecure-source` | 02.7 |
| shape | `--source-hosts` | 02.7 |
| inspect | (no flags) | 01.2 |
| compact | `--catalog` | 04.1 |
| compact | `--warehouse` | 04.1 |
| compact | `--insecure-catalog` | 04.1 |
| compact | `--target-file-size` | 04.1 |
| compact | `--compression` | 04.1 |
| compact | `--summary-json` | 04.1 |
| compact | `--metrics-file` | 04.3 |
| expire | `--catalog` | 04.1 |
| expire | `--warehouse` | 04.1 |
| expire | `--insecure-catalog` | 04.1 |
| expire | `--older-than` | 04.1 |
| expire | `--retain-last` | 04.1 |
| expire | `--dry-run` | 04.1 |
| expire | `--summary-json` | 04.1 |
| expire | `--metrics-file` | 04.3 |
| relocate | `--moved` | 04.2 |
| relocate | `--copy` | 04.2 |
| relocate | `--dry-run` | 04.2 |
| relocate | `--catalog` | 02.6 |
| relocate | `--table` | 02.6 |
| relocate | `--warehouse` | 02.6 |
| relocate | `--insecure-catalog` | 02.6 |
| relocate | `--summary-json` | 04.2 |
| relocate | `--metrics-file` | 04.3 |
| check | `--spec` | 05.6 |
| check | `--since` | 05.6 |
| check | `--event-time` | 05.6 |
| check | `--catalog` | 05.6 |
| check | `--warehouse` | 05.6 |
| check | `--insecure-catalog` | 05.6 |
| check | `--summary-json` | 05.6 |
| check | `--metrics-file` | 05.6 |
| sync | `--spec` | 03.2 |
| sync | `--max-records` | 03.2 |
| sync | `--max-wait` | 03.2 |
| sync | `--insecure-source` | 03.2 |
| sync | `--source-hosts` | 03.2 |
| sync | `--insecure-catalog` | 03.2 |
| sync | `--summary-json` | 03.2 |
| sync | `--metrics-file` | 03.2 |
| lag | `--spec` | 03.6 |
| lag | `--group` | 03.6 |
| lag | `--max-lag` | 03.6 |
| lag | `--insecure-source` | 03.6 |
| lag | `--source-hosts` | 03.6 |
| lag | `--summary-json` | 03.6 |
| plan | `--spec` | 03.3 |
| plan | `--table` | 03.3 |
| plan | `--append` | 03.3 |
| plan | `--insecure-catalog` | 03.2 |
| plan | `--summary-json` | 03.3 |
| cost | `--input` | 02.8 |
| cost | `--format` | 02.8 |
| cost | `--delimiter` | 02.8 |
| cost | `--no-header` | 02.8 |
| cost | `--columns` | 02.8 |
| cost | `--all-strings` | 02.8 |
| cost | `--xml-record` | 02.8 |
| cost | `--rows` | 02.8 |
| cost | `--vendor-per-million` | 02.8 |
| cost | `--self-host-cost` | 02.8 |
| convert | `--input` | 01.5 |
| convert | `--format` | 01.5 |
| convert | `--delimiter` | 01.5 |
| convert | `--no-header` | 01.5 |
| convert | `--columns` | 01.5 |
| convert | `--all-strings` | 01.5 |
| convert | `--xml-record` | 01.5 |
| convert | `--output` | 01.5 |
| convert | `--skip-bad` | 01.5 |
| convert | `--limit` | 01.5 |
| mcp | `--root` | 04.5 |
| mcp | `--console` | 04.5 |
| mcp | `--allow-write` | 04.5 |
| mcp | `--allow-destructive` | 04.5 |
| mcp | `--call-timeout` | 04.5 |
| serve | `--addr` | 01.6 |
| serve | `--data-dir` | 01.6 |
| serve | `--allow-host` | 01.6 |
| serve | `--allow-any-host` | 01.6 |
| serve | `--ingest-addr` | 03.5 |
| serve | `--catalog` | 02.6 |
| serve | `--warehouse` | 02.6 |
| serve | `--insecure-catalog` | 02.6 |
| serve | `--allow-sources` | 02.7 |
| serve | `--source-hosts` | 04.4 |
| serve | `--allow-env` | 04.4 |
| serve | `--metrics-addr` | 04.3 |
| transition | (no flags) | 03.6 |

## The dataset spec

| Section | Field | Module |
|---|---|---|
| dataset | `dataset` | 01.4 |
| dataset | `where` | 02.3 |
| dataset | `changes` | 03.1 |
| dataset | `sync` | 03.2 |
| dataset | `source` | 01.4 |
| dataset | `output` | 01.4 |
| dataset | `schema` | 01.4 |
| dataset | `columns` | 01.4 |
| dataset | `options` | 01.4 |
| dataset | `drift` | 02.2 |
| dataset | `quality` | 04.4 |
| source | `format` | 01.4 |
| source | `csv` | 01.5 |
| source | `xml` | 01.5 |
| source | `http` | 02.7 |
| source | `mysql` | 02.7 |
| source | `postgres` | 02.7 |
| source | `kafka` | 03.6 |
| source | `path` | 01.4 |
| source.csv | `header` | 01.5 |
| source.csv | `columns` | 01.5 |
| source.csv | `delimiter` | 01.5 |
| source.csv | `quote` | 01.5 |
| source.csv | `null_values` | 01.5 |
| source.csv | `types` | 01.5 |
| source.xml | `record` | 01.5 |
| output | `format` | 01.4 |
| output | `path` | 01.4 |
| output | `compression` | 02.3 |
| output | `partition_by` | 02.3 |
| output | `merge_on` | 02.4 |
| output | `catalog` | 02.6 |
| output | `overwrite` | 02.3 |
| output | `apply` | 03.3 |
| column | `name` | 01.4 |
| column | `from` | 02.1 |
| column | `type` | 01.4 |
| column | `transform` | 02.1 |
| column | `required` | 01.4 |
| options | `flatten` | 01.4 |
| options | `row_group_rows` | 02.3 |
| options | `infer_sample` | 01.4 |
| source.http | `url` | 02.7 |
| source.http | `method` | 02.7 |
| source.http | `headers` | 02.7 |
| source.http | `query` | 02.7 |
| source.http | `auth` | 02.7 |
| source.http | `format` | 02.7 |
| source.http | `records` | 02.7 |
| source.http | `paging` | 02.7 |
| source.http | `incremental` | 02.7 |
| source.http | `soap` | 02.7 |
| source.http | `timeout` | 02.7 |
| source.http | `allow_other_origins` | 02.7 |
| source.http | `retries` | 02.7 |
| source.http | `body_template` | 02.7 |
| source.http | `action` | 02.7 |
| source.http | `version` | 02.7 |
| source.http | `username_env` | 02.7 |
| source.http | `password_env` | 02.7 |
| source.mysql | `url` | 02.7 |
| source.mysql | `query` | 02.7 |
| source.mysql | `table` | 02.7 |
| source.mysql | `cursor` | 02.7 |
| source.mysql | `start` | 02.7 |
| source.mysql | `tiebreak` | 02.7 |
| source.mysql | `lookback` | 02.7 |
| source.mysql | `strict` | 02.7 |
| source.mysql | `max_tie` | 02.7 |
| source.mysql | `ca_file` | 02.7 |
| changes | `op` | 03.1 |
| changes | `insert` | 03.1 |
| changes | `update` | 03.1 |
| changes | `delete` | 03.1 |
| changes | `skip` | 03.1 |
| changes | `row` | 03.1 |
| changes | `key_from` | 03.1 |
| changes | `preset` | 03.1 |
| changes | `order_by` | 03.3 |
| changes | `tombstone_retention` | 03.3 |
| sync | `seed` | 03.2 |
| sync | `level_within` | 03.2 |
| sync.seed | `postgres` | 03.2 |
| sync.seed | `chunk` | 03.2 |
| source.kafka | `brokers` | 03.6 |
| source.kafka | `topic` | 03.6 |
| source.kafka | `start` | 03.6 |
| source.kafka | `tls` | 03.6 |
| source.kafka | `sasl` | 03.6 |
| source.kafka | `metadata` | 03.6 |

The `changes`, `sync`, `sync.seed` and `source.kafka` rows are the fields of SPEC §5b, §5c and
§2.9, which the check does not read from SPEC's tables; they are kept here by hand.
`source.postgres` takes the same fields as `source.mysql` (SPEC §2.8).

`check`, the quality rules run on a table another engine writes, is taught in 05.6, where a switch
checks the old pipeline's table before the cut-over.
