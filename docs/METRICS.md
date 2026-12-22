# Monitoring shapeshift

shapeshift keeps no metrics unless asked, and never sends any anywhere. There are three ways
to run it:

1. **Nothing.** With no flag, no counter is kept, no file is written and no port opens.
2. **A file per run** (`--metrics-file <path>` on `shape`, `sync`, `compact`, `expire`,
   `relocate`, `check`, whose `shapeshift_check_*` metrics are a check's findings, `sync verify`,
   whose `shapeshift_sync_verify_*` metrics are its comparison, and `transition check`, whose
   `shapeshift_transition_*` metrics shapeshift-transition's README lists). On Unix, every file
   also holds what the run cost, as the operating system counts it:
   `shapeshift_run_last_cpu_seconds` and `shapeshift_run_last_peak_memory_bytes` (not on
   Windows). `shape`, `sync` and `sync verify` label a run by
   `dataset`; `compact`, `expire`, `relocate` and
   `check` by the `table` they read (a URL without its credentials), so two tables' files in one
   textfile directory are two series, not one twice.
   On exit, the run's numbers are written in the Prometheus text format, replacing the file
   whole. This suits node_exporter's textfile collector, or any file scraper. A run lives
   seconds, so there is nothing to scrape while it runs. The metrics are listed in the README
   section "Monitor it — `--metrics-file`".
3. **An endpoint** (`serve --metrics-addr <addr>`). The console serves `GET /metrics` on a
   listener of its own, which serves nothing else. Its metrics are listed in
   `shapeshift-serve/README.md` under "Metrics".

## What every metric has in common

- **Labels.** They are names you chose (a dataset, a connector) and fixed words (an outcome, a
  kind), and for the table commands the table as given, without the credentials a URL can
  carry. They are never a run id or a value from the data. A run posted to the
  console's `/api/shape` is labelled `dataset="(adhoc)"`. A metric holds at most 500 label sets;
  past that, new ones are folded into `other` and counted in
  `shapeshift_metrics_dropped_labels_total`.
- **Counters** start again when the console restarts, as every Prometheus counter does. A
  run's file holds the last run's numbers (gauges), so it has nothing to reset.
- **`shapeshift_build_info`** says which build wrote the metrics.

## Ready-made pieces (`docs/monitoring/`)

| File | What it is |
|---|---|
| `grafana-dashboard.json` | The overview: runs and their freshness, the console's runs and Overview, connectors and source lag. Import it and choose your Prometheus data source. |
| `grafana-sync.json` | **Sync**: a table kept level with its database. Each step's state, the lag behind the change feed, the seed's rows, the capture's age and headroom, the replication slot's WAL, the steps' status. |
| `grafana-migration.json` | **Migration**: a topic moved to another cluster (`transition check`: its ruling, findings by kind, records proven equal and not yet, records the new side lacks, groups that would read again) and a table moved (`relocate`). |
| `grafana-checks.json` | **Parity and quality checks**: a table against its source (`sync verify`: keys missing, extra and differing, rows read and keys the same, whole or limited) and against its rules (`check`: rows breaching, failures by rule, freshness). |
| `grafana-performance.json` | **Performance**: each run's duration, CPU time, peak memory, cores used, rows and bytes a second; the console's CPU, memory, run duration and ingest throughput. |
| `shapeshift.rules.yml` | Prometheus alert rules: a run failing, a dataset with no success in its window, the Overview listing something, a connector backed up, a source falling behind, a check finding a breach, a checked table with no commit in its window, a synced table lagging, its feed's headroom or its slot's WAL running out, a verify finding differences, a moved topic diverging or a transition check finding problems. |
| `prometheusrule.yaml` | The same rules as a `PrometheusRule`, for the Prometheus Operator. |

The rules' thresholds are starting points. `ShapeshiftDatasetStale`, for one, assumes six
hours: set each dataset's own window. A dataset that has never succeeded has no success time,
so `time() - x` returns no data for it. To catch that case, alert on
`absent(shapeshift_run_last_success_timestamp_seconds{dataset="…"})` too.

Both files pass `promtool check rules`.

The dashboards share the tag `shapeshift`, and each one's **shapeshift** menu opens the others.
Those with a `dataset` or `command` variable filter every panel by it. The workshop kit's Grafana
loads them all (track 04, module 3).

**The console's process metrics** carry the names every Prometheus client uses
(`process_cpu_seconds_total`, `process_resident_memory_bytes`). The performance dashboard reads
them from a scrape job whose name holds `console`; rename the job, or the matcher, to fit yours.
