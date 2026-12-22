# Track 06 — Platform: streams in git, with Argo CD and Backstage (one day)

**Who:** a data engineer who owns tables kept level with a database, and a platform engineer who
runs what keeps them level; do it as a pair, or play both. Tracks 03 (`sync`) and 04 (operating
tables) help. **You arrive asking:** "How do we run many of these streams without a person at a
terminal: made from a form, changed by a pull request, fixed, upgraded and moved without losing
a row?" **You leave with:** a cluster where every stream is a git repository and Argo CD runs it;
a Backstage form that makes a new one; a change refused before it reaches the table; two failures
diagnosed and repaired; the platform's parts upgraded under load; a stream moved to another Kafka
cluster and its table to another bucket; and a stream retired with its table kept.

| # | Module | Time |
|---|---|---|
| 1 | The platform from git: Gitea, Argo CD, the shop's services | 40 min |
| 2 | A stream by hand: one repository, one Application | 40 min |
| 3 | Self-service: a stream from Backstage | 30 min |
| 4 | Changing a stream safely: plan on a pull request, a breaking change refused, self-heal | 50 min |
| 5 | Debugging and troubleshooting: two failures from the field | 70 min |
| 6 | Maintaining: table upkeep as a base version, the WAL a quiet table keeps | 45 min |
| 7 | Upgrading: Debezium and Kafka under a running stream | 40 min |
| 8 | Migrating: a new Kafka cluster, a new bucket, a stream retired | 60 min |

Each module has two lenses. **Platform engineer**: what the platform holds and why, so a stream
needs none of your time. **Data engineer**: what you change, where you look when it breaks.

**What this track claims, and what it does not.** The kit runs one small cluster (k3s, one node)
with every service on it, and one shapeshift: the lab's own image, handed to the cluster as
`localhost/shapeshift:<version>`, which every stream runs. The Argo CD, Gitea and k3s versions are
pinned; Backstage is built from `@backstage/create-app` when the kit builds its image, so its
packages are whatever npm resolved then. The outputs below are examples from one machine. A
real platform puts the CI job that runs `shapeshift plan` on each pull request in its CI; the kit
has no CI runner, so module 4 runs the same command by hand.

## Before you start

The cluster runs in a privileged container: **Docker, or Podman as root** (rootless Podman cannot
give k3s its cgroups). About 8 GB free while it runs, 10 GB in module 8 with two Kafka clusters.
The first `up.sh` builds Backstage's image (about 15 minutes, 1 GB) and the cluster pulls its
images (about 2 GB): once.

```bash
./workshop/kit/up.sh platform backstage
./workshop/kit/shell.sh
```

In your browser, after module 1: Gitea at <http://localhost:3300> (user `workshop`, password
`workshop-pass`), Argo CD at <http://localhost:8090> (`admin`, `workshop-pass`), and Backstage at
<http://localhost:7007> (enter as the guest). Everything in the track runs in the lab shell:
`kubectl`, `argocd --core`, `git`, and `toolbox`, which runs commands in a pod inside the
cluster, where the shop's database and the lake are:

```sh
# in the lab shell
T=$WORKSHOP/06-platform
. $T/platform.sh
kubectl get nodes
```

`platform.sh` holds the helpers the track waits with (`wait_app`, `wait_step`, `wait_level`, …);
each prints what you would otherwise watch by hand. Check a module with
`./workshop/06-platform/verify.sh <module>`; `--run` starts a new cluster and runs the README.

## Module 1 — The platform from git

**Platform engineer.** Two things are installed by hand, once: Gitea (where every repository
lives) and Argo CD (which applies them). Everything after is a commit. The cluster resolves
`gitea` to Gitea's Service ([`cluster/coredns.yaml`](cluster/coredns.yaml)), and so does the kit's
network, so one URL, `http://gitea:3300/...`, names a repository everywhere: in your clone, in
Argo CD, in Backstage.

```sh
# in the lab shell
kubectl apply -f $T/cluster/coredns.yaml -f $T/cluster/gitea.yaml -f $T/cluster/argocd.yaml
kubectl -n gitea rollout status deploy/gitea --timeout=10m
until curl -fsS --max-time 5 -o /dev/null http://gitea:3300/api/healthz; do sleep 3; done   # its port, through k3s's load balancer
until kubectl -n argocd get deploy argo-cd-argocd-server >/dev/null 2>&1; do sleep 5; done
kubectl -n argocd rollout status deploy/argo-cd-argocd-server --timeout=10m
kubectl -n argocd rollout status deploy/argo-cd-argocd-applicationset-controller --timeout=10m
```

Two organizations in Gitea: `platform`, the platform team's, and `streams`, where each stream
is a repository of its own. Your git identity and Gitea's password, for the clones:

```sh
# in the lab shell
git config --global user.name "Workshop"
git config --global user.email workshop@lab.invalid
git config --global credential.helper "store --file /lab/.git-credentials"
printf 'http://workshop:workshop-pass@gitea:3300\n' > /lab/.git-credentials
gitea_api POST /orgs -d '{"username": "platform"}' >/dev/null
gitea_api POST /orgs -d '{"username": "streams"}' >/dev/null
gitea_api POST /orgs/platform/repos -d '{"name": "platform"}' >/dev/null
```

The platform repository ([`platform/`](platform)) holds:

- `apps/`: what Argo CD runs. `data-services.yaml`, the shop's services (`services/`: Postgres,
  Kafka, Kafka Connect with Debezium, an S3 store for the lake, the data team's toolbox);
  `streams.yaml`, an **ApplicationSet** that turns every repository of `streams` into an
  Application; `project-streams.yaml`, the AppProject that fences what a stream may create.
- `bases/stream/`: what every stream runs, a Kustomize base the streams name by tag.
- `backstage/`: the catalog and the template of module 3.

```sh
# in the lab shell
cp -r $T/platform /lab/platform
cd /lab/platform
git init -q -b main
git add -A
git commit -qm "the platform: the shop's services, the stream base, the catalog"
git tag v1
git remote add origin http://gitea:3300/platform/platform.git
git push -q -u origin main
git push -q origin v1
kubectl apply -f $T/cluster/platform-app.yaml
wait_app platform
wait_app data-services
for r in statefulset/postgres statefulset/kafka deploy/connect deploy/s3 deploy/toolbox; do
  kubectl -n data rollout status $r --timeout=10m
done
argocd --core app list 2>/dev/null
```

`platform` is the only Application you applied: it is the "app of apps", and the rest are files
in `apps/`. From here, the cluster is what the repository says.

**Data engineer.** The toolbox is your terminal inside the cluster:

```sh
# in the lab shell
toolbox 'psql -c "select count(*) from orders" && shapeshift --version'
```

**Checkpoint 1:** `argocd --core app list` shows `platform` and `data-services` Synced and
Healthy; the `data` namespace runs postgres, kafka, connect, s3 and toolbox.

## Module 2 — A stream by hand

**Data engineer.** A stream is a repository of three files: [`stream.spec.yaml`](streams/orders/stream.spec.yaml)
(the table, its columns, where its rows and changes come from), [`connector.json`](streams/orders/connector.json)
(the Debezium connector that captures the changes, and which Connect worker and Kafka cluster it
runs on), and [`kustomization.yaml`](streams/orders/kustomization.yaml), which names the platform's
stream base at a tag, `?ref=v1`, and hands the two files to it. Nothing else is yours.

```sh
# in the lab shell
cp -r $T/streams/orders /lab/orders
cd /lab/orders
git init -q -b main
git add -A
git commit -qm "orders: the shop orders, kept level in the lake"
gitea_api POST /orgs/streams/repos -d '{"name": "orders"}' >/dev/null
git remote add origin http://gitea:3300/streams/orders.git
git push -q -u origin main
wait_app stream-orders /lab/orders
```

Within half a minute the ApplicationSet found the repository and made `stream-orders`, in its
own namespace. What it ran, in order (the base's [`kustomization.yaml`](platform/bases/stream/kustomization.yaml)
says why):

```sh
# in the lab shell
kubectl -n stream-orders logs job/plan          # PreSync: shapeshift plan, before anything
kubectl -n stream-orders logs job/connector     # Sync: the topic, the connector, RUNNING
kubectl -n stream-orders get cronjobs           # sync each minute, verify each hour
```

```text
plan for `orders` → s3://lake/streams/orders: create
  safe: no table at s3://lake/streams/orders yet: the first run creates it with 7 column(s)
connector orders: config applied (201)
connector orders: RUNNING, task RUNNING
```

The `sync` CronJob runs `shapeshift sync` each minute: one bounded step that reads the next 200
rows of the shop's `orders` (the seed) and the changes Debezium captured since, and commits both
to the table. 500 rows: three steps. Then a change in the shop, and the step that carries it:

```sh
# in the lab shell
wait_level orders
toolbox <<'EOF'
psql -c "update orders set status = 'shipped', updated_at = now() where id = 1001"
EOF
wait_change orders
toolbox <<'EOF'
duck "select id, status from iceberg_scan('s3://lake/streams/orders') where id = 1001"
EOF
```

**Platform engineer.** The topic is made by the connector Job before the connector: Debezium
with `snapshot.mode: no_data` makes a table's topic only at its first change, and a sync step
refuses a topic that does not exist. The stream's namespace holds a Secret, a ConfigMap, Jobs
and CronJobs, and nothing else: the AppProject allows no more.

**Checkpoint 2:** `stream-orders` is Synced and Healthy; a step says `sync: level; seed 500
row(s) so far, done`; the lake's order 1001 is `shipped`.

## Module 3 — Self-service: a stream from Backstage

**Platform engineer.** Module 2's three files are the same for every table but for a few
names, so the platform writes them: a Backstage **Software Template**
([`template.yaml`](platform/backstage/templates/stream/template.yaml)) whose form asks for the
table, its key and its columns, writes the repository from a [skeleton](platform/backstage/templates/stream/skeleton),
pushes it to `streams`, and registers it in Backstage's catalog. Backstage reads the template
from the platform repository you pushed in module 1 (its catalog location is in the kit's
`app-config.kit.yaml`), so a change to the template is a commit there too.

**Data engineer.** In Backstage, **Create → A shop table in the lake**: name `customers`, table
`customers`, owner `data-team`, and the columns `id` (int64), `name`, `country` (string) and
`updated_at` (timestamp). Or, the same request, from the lab shell:

```sh
# in the lab shell
until curl -fsS "$BACKSTAGE/api/catalog/entities/by-name/template/default/shapeshift-stream" \
  -H "Authorization: Bearer $(curl -fsS -X POST $BACKSTAGE/api/auth/guest/refresh | jq -r .backstageIdentity.token)" >/dev/null; do sleep 5; done
new_stream '{"name": "customers", "table": "customers", "key": "id", "chunk": 500,
  "owner": "group:default/data-team",
  "columns": [{"name": "id", "type": "int64"}, {"name": "name", "type": "string"},
              {"name": "country", "type": "string"}, {"name": "updated_at", "type": "timestamp"}]}'
until kubectl -n argocd get application stream-customers >/dev/null 2>&1; do sleep 5; done
wait_app stream-customers
wait_level customers
git clone -q http://gitea:3300/streams/customers.git /lab/customers
```

The catalog now shows `stream-customers` as a Component of the system `shop-lake`, owned by
`data-team`, with links to its repository and its Argo CD Application. The template's
connector also captures the table `debezium_heartbeat`, which a quiet table needs (module 6).

**Checkpoint 3:** the scaffolder task completed; `stream-customers` is Synced and level with 200
rows; Backstage's catalog has the Component `stream-customers`.

## Module 4 — Changing a stream safely

**Data engineer.** The shop adds a column. The stream's spec says `schema: strict`, so its steps
keep writing the columns the spec lists, and say what they leave out:

```sh
# in the lab shell
toolbox 'psql -c "alter table orders add column channel text"'
toolbox 'psql -c "update orders set channel = '"'"'app'"'"', updated_at = now() where id = 1002"'
wait_change orders | grep -i -A1 drift
```

Keeping the column is a change to the spec, made on a branch, with `shapeshift plan` run against
the live table before it merges. `spec orders add-channel` (a toolbox helper) fetches the spec
from that branch:

```sh
# in the lab shell
cd /lab/orders
git switch -q -c add-channel
sed -i 's/^  - { name: updated_at, type: timestamp }$/&\n  - { name: channel, type: string }/' stream.spec.yaml
git commit -qam "orders: keep the shop's new column, channel"
git push -q origin add-channel
toolbox 'shapeshift plan --spec $(spec orders add-channel)'
```

```text
plan for `orders` → s3://lake/streams/orders: evolving
  evolving: new column `channel` (string, optional): the next run adds it to the table's schema, in the
    snapshot of its own rows; the table's earlier rows read it as null
```

The table's earlier rows read `channel` as null, as the shop's do: the shop added the column with
no default. **A column added with a default is a trap:** Postgres fills the existing rows without
writing a change, so the feed never carries them, the lake's earlier rows stay null while the
shop's say the default, and module 7's `sync verify` finds every row not updated since. When the
shop adds a column with a default, rebuild the table after the merge (`sync --into` and `sync
adopt`, as module 5 does).

`evolving` is a change the table takes. Open the pull request, merge it, and Argo CD applies it
(the base's PreSync `plan` runs again, now against `main`):

```sh
# in the lab shell
cd /lab/orders
gitea_api POST /repos/streams/orders/pulls \
  -d '{"title": "orders: keep the new column channel", "head": "add-channel", "base": "main"}' | jq -r .html_url
for i in $(seq 1 20); do      # Gitea checks a new pull request before it can merge
  gitea_api POST /repos/streams/orders/pulls/1/merge -d '{"Do": "merge"}' && break
  sleep 3
done
git switch -q main
git pull -q
wait_app stream-orders /lab/orders
```

One row needs another look: order 1002 changed while the spec did not list `channel`, so its
step wrote it without the value, and the lake's 1002 reads `channel` as null where the shop says
`app`. Rows the shop changed before the column was kept are read again by touching them (or, for
many, by a rebuild, as in module 5):

```sh
# in the lab shell
toolbox 'psql -c "update orders set updated_at = updated_at where channel is not null"'
wait_change orders | grep changes
toolbox <<'EOF'
duck "select id, channel from iceberg_scan('s3://lake/streams/orders') where id = 1002"
EOF
```

A change the table cannot take: `amount` as a number, straight to `main`, no pull request:

```sh
# in the lab shell
cd /lab/orders
sed -i 's/{ name: amount, type: string }/{ name: amount, type: float64 }/' stream.spec.yaml
git commit -qam "orders: amount as a number"
git push -q
wait_failed stream-orders /lab/orders
kubectl -n stream-orders logs job/plan | tail -4
```

```text
stream-orders: OutOfSync Healthy, last operation Failed: one or more synchronization tasks completed unsuccessfully (retried 2 times).
plan for `orders` → s3://lake/streams/orders: breaking
  breaking: column `amount` changed type from `string` to `double` (type changes are not supported)
    instead: write to a new table (another `output.path`) and backfill it from the source, or change the spec back
plan: a run of this spec would be refused by the table (1 breaking change(s))
```

The PreSync hook failed, so **nothing of the sync was applied**: the CronJob still runs the spec
it had, and the table keeps getting its steps. Argo CD retried twice (the ApplicationSet's
`retry`) and left it Failed. Undo it as it came, by a commit:

```sh
# in the lab shell
cd /lab/orders
wait_step orders | tail -1
git revert --no-edit HEAD >/dev/null
git push -q
wait_app stream-orders /lab/orders
```

**Platform engineer.** The cluster is what git says, including what someone changes by hand.
Suspend the stream's CronJob with kubectl, and Argo CD puts it back:

```sh
# in the lab shell
kubectl -n stream-orders patch cronjob sync --type merge -p '{"spec": {"suspend": true}}'
until [ "$(kubectl -n stream-orders get cronjob sync -o jsonpath='{.spec.suspend}')" = false ]; do sleep 2; done
echo "Argo CD put suspend back to false"
```

It can, because the base declares `suspend: false`: self-heal restores what git declares and
leaves alone what it does not. A pause is therefore a commit:
[`changes/pause.yaml`](changes/pause.yaml), appended to a stream's `kustomization.yaml`; the
resume is reverting it. Modules 5 and 8 use it.

**Checkpoint 4:** `orders`' spec on `main` has `channel` and `amount` as `string`; `stream-orders`
is Synced; the pull request is merged; the CronJob is not suspended.

## Module 5 — Debugging and troubleshooting

Two failures that happen in production, each found from what the platform shows, each repaired by
commits and one shapeshift command.

### 5a. A step that stops: Debezium's placeholder

**Data engineer.** Support tickets have a long `body`, which Postgres keeps out of line (TOAST).
Make their stream from the template, as in module 3:

```sh
# in the lab shell
new_stream '{"name": "tickets", "table": "tickets", "key": "id", "chunk": 500,
  "owner": "group:default/data-team",
  "columns": [{"name": "id", "type": "int64"}, {"name": "customer_id", "type": "int64"},
              {"name": "status", "type": "string"}, {"name": "body", "type": "string"},
              {"name": "updated_at", "type": "timestamp"}]}'
until kubectl -n argocd get application stream-tickets >/dev/null 2>&1; do sleep 5; done
wait_app stream-tickets
wait_level tickets
git clone -q http://gitea:3300/streams/tickets.git /lab/tickets
```

An agent closes ticket 3, touching only its status. The next step fails:

```sh
# in the lab shell — this one fails on purpose
toolbox 'psql -c "update tickets set status = '"'"'closed'"'"', updated_at = now() where id = 3"'
wait_change tickets
```

```text
Error: … the update holds Debezium's placeholder at `body` … Give the source table
`ALTER TABLE … REPLICA IDENTITY FULL` … with `sync:`, resync the table (a rebuild and
`sync adopt`) … Nothing of this run is written
```

Where you would see it: Argo CD shows the Application Healthy (a CronJob's failed Job does not
change that), so watch the Jobs, or `shapeshift sync status`, or the metrics of track 04:

```sh
# in the lab shell
kubectl -n stream-tickets get jobs | tail -3
toolbox 'shapeshift sync status --spec $(spec tickets)'
```

Postgres sends an update's unchanged out-of-line values only when the table's replica identity
is FULL; otherwise Debezium writes a placeholder, and shapeshift stops rather than write it as the
body. Every later step fails at the same record, so the repair is: the table's replica identity,
then a pause, a rebuild of the table from the shop (its feed starts past the bad record), adopt,
resume.

```sh
# in the lab shell
toolbox 'psql -c "alter table tickets replica identity full"'
cd /lab/tickets
cat $T/changes/pause.yaml >> kustomization.yaml
git commit -qam "tickets: pause, to rebuild the table"
git push -q
wait_app stream-tickets /lab/tickets
wait_paused tickets
toolbox <<'EOF'
s=$(spec tickets)
for i in $(seq 1 20); do       # the rebuild's steps, until it is level
  shapeshift sync --spec "$s" --into s3://lake/streams/tickets/resync/r1 --max-wait 20s --insecure-source > /tmp/step 2>&1
  tail -2 /tmp/step
  grep -q 'sync: level; .* done' /tmp/step && break
done
shapeshift sync adopt --spec "$s" --from s3://lake/streams/tickets/resync/r1
EOF
git revert --no-edit HEAD >/dev/null
git push -q
wait_app stream-tickets /lab/tickets
toolbox 'psql -c "update tickets set status = '"'"'reopened'"'"', updated_at = now() where id = 3"'
wait_change tickets
toolbox <<'EOF'
duck "select id, status, length(body) from iceberg_scan('s3://lake/streams/tickets') where id = 3"
EOF
```

The same update now carries the whole row: `reopened`, and the body's length as Postgres has it.
New streams from the template could give their table `REPLICA IDENTITY FULL` from the start;
that costs WAL on every update, so it is a choice per table, made in the shop's migrations.

### 5b. A step that says "level" while nothing arrives: a dropped publication

**Data engineer.** Someone tidies the database and drops a publication they did not recognise:

```sh
# in the lab shell
toolbox <<'EOF'
psql -c "drop publication stream_customers"
psql -c "update customers set country = 'NZ', updated_at = now() where id = 7"
EOF
wait_step customers | tail -2
toolbox 'curl -s connect:8083/connectors/customers/status | jq -c "[.connector.state, .tasks[].state]"'
```

Every step says `level`, and Connect says `RUNNING`: nothing looks wrong, and customer 7 never
arrives. The slot tells the truth: no reader is attached, and the WAL it keeps grows.

```sh
# in the lab shell
toolbox 'shapeshift sync slot --spec $(spec customers) --insecure-source || true'
kubectl -n data logs deploy/connect --since=2m | grep -m2 -i "publication" || true
```

A slot whose publication was dropped cannot be decoded again, even after Debezium makes the
publication anew. The repair is a new capture: delete the connector, drop the slot and what is
left of the publication; the pause commit's sync registers the connector again (a new slot,
from now); and a rebuild brings the table level with the shop, customer 7 with it.

```sh
# in the lab shell
toolbox <<'EOF'
curl -fsS -X DELETE connect:8083/connectors/customers
until [ "$(psql -Atc "select active from pg_replication_slots where slot_name = 'stream_customers'")" != t ]; do sleep 2; done
psql -c "select pg_drop_replication_slot('stream_customers')"
psql -c "drop publication if exists stream_customers"
EOF
cd /lab/customers
cat $T/changes/pause.yaml >> kustomization.yaml
git commit -qam "customers: pause, new capture, rebuild"
git push -q
wait_app stream-customers /lab/customers
wait_paused customers
toolbox <<'EOF'
s=$(spec customers)
for i in $(seq 1 20); do       # the rebuild's steps, until it is level
  shapeshift sync --spec "$s" --into s3://lake/streams/customers/resync/r1 --max-wait 20s --insecure-source > /tmp/step 2>&1
  tail -2 /tmp/step
  grep -q 'sync: level; .* done' /tmp/step && break
done
shapeshift sync adopt --spec "$s" --from s3://lake/streams/customers/resync/r1
EOF
git revert --no-edit HEAD >/dev/null
git push -q
wait_app stream-customers /lab/customers
toolbox <<'EOF'
duck "select id, country from iceberg_scan('s3://lake/streams/customers') where id = 7"
EOF
```

**Platform engineer.** Both failures were silent to Argo CD. What would have caught them: the
failed Jobs of 5a (alert on a CronJob's failures, or on track 04's `shapeshift_run_last_exit_status`),
and for 5b `shapeshift sync slot --max-retained`, which exits 1 when a slot keeps more WAL than
you allow (module 6 runs it), and the hourly `verify`, which cannot settle a table whose slot no
longer moves.

**Checkpoint 5:** `sync verify` passes for `tickets` and `customers`; ticket 3 is `reopened` in
the lake with its whole body; customer 7 is `NZ`.

## Module 6 — Maintaining

**Platform engineer.** Each step commits a snapshot, and a stream that steps each minute makes
1,440 a day, each with its small files. Upkeep belongs in the base, so every stream gets it:
[`maintain.yaml`](platform/bases/stream/maintain.yaml), an hourly `compact` and `expire`. It is
a change to what every stream runs, so it ships as a new tag, `v2`, and streams move to it one
at a time:

```sh
# in the lab shell
cd /lab/platform
sed -i 's/^  - decommission.yaml$/&\n  - maintain.yaml/' bases/stream/kustomization.yaml
git commit -qam "stream base v2: hourly compact and expire"
git tag v2
git push -q origin main v2
```

**Data engineer.** `orders` goes first, as the canary; `customers` and `tickets` stay on `v1`
until it has run a while:

```sh
# in the lab shell
cd /lab/orders
sed -i 's/?ref=v1$/?ref=v2/' kustomization.yaml
git commit -qam "orders: the stream base v2 (table upkeep)"
git push -q
wait_app stream-orders /lab/orders
kubectl -n stream-orders create job maintain-now --from=cronjob/maintain
kubectl -n stream-orders wait --for=condition=complete job/maintain-now --timeout=10m
kubectl -n stream-orders logs job/maintain-now | grep -v insecure
```

`compact` folds the files and delete files of an hour into one; `expire` drops the snapshots
older than a day beyond the last ten (none yet, here).

**The WAL a quiet table keeps.** A replication slot holds every byte of WAL written since its
reader last confirmed, whatever table wrote it. A connector confirms when its own tables change,
so a quiet table's slot keeps growing while the rest of the database is busy. Make the database
busy:

```sh
# in the lab shell
toolbox <<'EOF'
psql -c "create table wal_filler as select g, repeat(md5(g::text), 8) as pad from generate_series(1, 100000) g"
psql -c "drop table wal_filler"
psql -c "select slot_name, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) from pg_replication_slots"
EOF
```

```sh
# in the lab shell — this one fails on purpose
toolbox 'shapeshift sync slot --spec $(spec orders) --max-retained 8MiB --insecure-source'
```

`customers` came from the template, whose connector also captures `debezium_heartbeat` and
writes to it every ten seconds: its slot confirms within a minute or so. `orders` was written by
hand without it. The fix is in `orders`' `connector.json`:

```sh
# in the lab shell
cd /lab/orders
jq '.config += {"table.include.list": "public.orders,public.debezium_heartbeat",
                "heartbeat.interval.ms": "10000",
                "heartbeat.action.query": "INSERT INTO debezium_heartbeat (id, at) VALUES (1, now()) ON CONFLICT (id) DO UPDATE SET at = now()"}' \
  connector.json > connector.json.new && mv connector.json.new connector.json
git commit -qam "orders: a heartbeat, so a quiet table still moves its slot on"
git push -q
wait_app stream-orders /lab/orders
for i in $(seq 1 30); do
  toolbox 'shapeshift sync slot --spec $(spec orders) --max-retained 8MiB --insecure-source' >/dev/null 2>&1 && break
  sleep 10
done
toolbox 'shapeshift sync slot --spec $(spec orders) --max-retained 8MiB --insecure-source'
```

The heartbeat table has to be in the connector's own capture: Debezium's heartbeat moves the
slot only through a change its publication carries.

**Checkpoint 6:** `orders` names `?ref=v2` and runs the `maintain` CronJob, `customers` does not;
`sync slot --max-retained 8MiB` passes for `orders`.

## Module 7 — Upgrading

**Platform engineer.** The shop's services follow the platform repository's `main` (the streams
follow its tags), so an upgrade is a commit to `services/`. Under load, to see that nothing is
lost: a second lab shell keeps the shop busy, 400 updates of `orders` over about two minutes.

```sh
# in a second lab shell — keep it running
toolbox <<'EOF'
psql -c "create or replace procedure shop_churn(n int) language plpgsql as \$\$ begin
  for i in 1..n loop
    update orders set amount = amount + 1, updated_at = now() where id = 1001 + (i % 500);
    commit; perform pg_sleep(0.3);
  end loop; end \$\$"
psql -c "call shop_churn(400)"
EOF
```

Debezium 2.7 to 3.0, by commit; Connect restarts, and each connector picks up from the offsets it
stored in Kafka:

```sh
# in the lab shell
cd /lab/platform
sed -i 's#quay.io/debezium/connect:2.7.4.Final@sha256:[0-9a-f]*#quay.io/debezium/connect:3.0.8.Final@sha256:15bf1198757acca522d3e498decbbf7a3a1e20cbf353750fdc28fe18fec4b39d#' services/connect.yaml
git commit -qam "Debezium 2.7.4 → 3.0.8"
git push -q
wait_app data-services /lab/platform
kubectl -n data rollout status deploy/connect --timeout=10m
wait_connectors
```

Kafka 3.8 to 3.9, by commit, then the cluster's metadata version, which an image upgrade leaves
where it was until you raise it:

```sh
# in the lab shell
cd /lab/platform
sed -i 's#docker.io/apache/kafka:3.8.0@sha256:[0-9a-f]*#docker.io/apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed#' services/kafka.yaml
git commit -qam "Kafka 3.8.0 → 3.9.1"
git push -q
wait_app data-services /lab/platform
kubectl -n data rollout status statefulset/kafka --timeout=10m
kubectl -n data exec kafka-0 -- /opt/kafka/bin/kafka-features.sh --bootstrap-server localhost:9092 upgrade --metadata 3.9
kubectl -n data exec kafka-0 -- /opt/kafka/bin/kafka-features.sh --bootstrap-server localhost:9092 describe | grep metadata
wait_connectors
```

Connect keeps its connectors' state in Kafka, so while the broker restarts its workers leave
the group, and the connectors show `UNASSIGNED` until they rejoin (a few minutes here): no
change is lost, as the slot holds them, but none arrives meanwhile. `wait_connectors` waits for
that.

**Data engineer.** When the churn is done, the tables are compared with the shop, row by row:

```sh
# in the lab shell
until [ "$(toolbox 'psql -Atc "select count(*) from pg_stat_activity where query like '"'"'call shop_churn%'"'"'"')" = 0 ]; do sleep 5; done
wait_level orders
wait_level customers
toolbox 'shapeshift sync verify --spec $(spec orders) --settle position --settle-timeout 10m --insecure-source'
toolbox 'shapeshift sync verify --spec $(spec customers) --settle position --settle-timeout 10m --insecure-source'
```

The connector Job's topic step still uses the Kafka 3.8 image as a client, which a 3.9 broker
serves; bump it in the base (a new tag) when the old image goes.

**Checkpoint 7:** Connect runs Debezium 3.0.8 and Kafka 3.9.1, metadata version 3.9; every
connector is RUNNING; `sync verify` passes for `orders` and `customers`.

## Module 8 — Migrating

### 8a. To a new Kafka cluster

**Platform engineer.** A new cluster and a Connect worker for it, beside the old ones
([`changes/kafka-new.yaml`](changes/kafka-new.yaml), [`changes/connect-new.yaml`](changes/connect-new.yaml)):

```sh
# in the lab shell
cd /lab/platform
cp $T/changes/kafka-new.yaml $T/changes/connect-new.yaml services/
sed -i 's/^  - toolbox.yaml$/&\n  - kafka-new.yaml\n  - connect-new.yaml/' services/kustomization.yaml
git add -A
git commit -qm "a second Kafka cluster and its Connect worker"
git push -q
wait_app data-services /lab/platform
kubectl -n data rollout status statefulset/kafka-new --timeout=10m
kubectl -n data rollout status deploy/connect-new --timeout=10m
```

**Data engineer.** `orders` moves. Stop its connector on the old worker (the slot keeps its
place), let the steps drain what the old cluster holds, and point the stream at the new one:
its `connector.json` names the worker and the cluster, its spec the brokers.

```sh
# in the lab shell
toolbox 'curl -fsS -X DELETE connect:8083/connectors/orders'
wait_level orders
cd /lab/orders
sed -i 's#connect.data.svc#connect-new.data.svc#; s#"kafka.data.svc#"kafka-new.data.svc#' connector.json
sed -i 's#brokers: \[kafka.data.svc#brokers: [kafka-new.data.svc#' stream.spec.yaml
git commit -qam "orders: to the new Kafka cluster"
git push -q
wait_app stream-orders /lab/orders
```

The connector runs on the new worker, from the slot's place. The next step refuses:

```sh
# in the lab shell — this one fails on purpose
wait_step orders
```

```text
Error: source error: the table's kafka position is for `topic shop.public.orders in cluster 5L6g3nShT-eMCtK--X86sw`,
and this run reads `topic shop.public.orders in cluster MkU3OEVBNTcwNTJENDM2Qg`: resuming there would skip or
repeat rows. Write this source to a table of its own
```

A table's position is offsets in one cluster, and offsets mean nothing in another: the same
topic there starts again from 0. shapeshift will not guess (and `sync adopt` refuses a rebuild
that follows another cluster's feed, for the same reason). The move is therefore a new table,
built from the new cluster beside the old one, compared, and then the one readers use:

```sh
# in the lab shell
cd /lab/orders
sed -i 's#path: s3://lake/streams/orders$#path: s3://lake/streams/orders-2#' stream.spec.yaml
git commit -qam "orders: a new table, from the new cluster"
git push -q
wait_app stream-orders /lab/orders
wait_level orders
toolbox 'shapeshift sync verify --spec $(spec orders) --settle position --settle-timeout 5m --insecure-source'
```

`s3://lake/streams/orders` stays as it was, the old cluster's table, until its readers have moved;
then expire or delete it. When every stream has moved, the old Kafka and Connect go by the same
kind of commit that brought the new ones.

### 8b. To a new bucket

**Data engineer.** The table moves to `lake-eu`: copy its files with any tool, then
`shapeshift relocate` rewrites the paths the table records, so the copy is the table, history,
position and all. Pause first, so neither a step nor the hourly `maintain` (base v2) writes while
it moves:

```sh
# in the lab shell
cd /lab/orders
cat $T/changes/pause.yaml >> kustomization.yaml
git commit -qam "orders: pause while the table moves to lake-eu"
git push -q
wait_app stream-orders /lab/orders
wait_paused orders
kubectl -n data run s3copy --rm -i --restart=Never --quiet \
  --image=docker.io/amazon/aws-cli:2.22.35@sha256:6977c83ae3dc99f28fcf8276b9ea5eec33833cd5be40574b34112e98113ec7a2 \
  --env=AWS_ACCESS_KEY_ID=lab --env=AWS_SECRET_ACCESS_KEY=lab --env=AWS_DEFAULT_REGION=us-east-1 \
  -- --endpoint-url http://s3.data:9090 s3 sync s3://lake/streams/orders-2 s3://lake-eu/streams/orders --only-show-errors
toolbox 'shapeshift relocate s3://lake-eu/streams/orders --moved'
sed -i 's#path: s3://lake/streams/orders-2$#path: s3://lake-eu/streams/orders#' stream.spec.yaml
git commit -qam "orders: the table lives in lake-eu"
git revert --no-edit "$(git log --format=%h -1 --grep='^orders: pause while')" >/dev/null
git push -q
wait_app stream-orders /lab/orders
toolbox 'psql -c "update orders set status = '"'"'in-eu'"'"', updated_at = now() where id = 1020"'
wait_change orders
toolbox 'shapeshift sync verify --spec $(spec orders) --settle position --settle-timeout 5m --insecure-source'
```

`--moved` keeps the table's identity: the copy is the table, and `s3://lake/streams/orders-2` is
to be retired. (`--copy` would give it a new one, for a copy that lives on beside it.)

### 8c. Retiring a stream

**Data engineer.** Tickets leave the lake. The stream is retired by a commit: a file named
`DECOMMISSIONED`, which the ApplicationSet's filter excludes. The Application goes; its PostDelete
hook deletes the connector and drops the slot and the publication; the table is kept.

```sh
# in the lab shell
cd /lab/tickets
echo "Retired: the shop's tickets no longer go to the lake. The table stays at s3://lake/streams/tickets." > DECOMMISSIONED
git add DECOMMISSIONED
git commit -qm "tickets: retired"
git push -q
wait_gone stream-tickets
toolbox <<'EOF'
psql -Atc "select count(*) from pg_replication_slots where slot_name = 'stream_tickets'"
shapeshift inspect s3://lake/streams/tickets | grep live-records
EOF
gitea_api PATCH /repos/streams/tickets -d '{"archived": true}' >/dev/null
kubectl delete namespace stream-tickets --wait=false
```

**Platform engineer.** Do not delete the repository first: Argo CD renders a PostDelete hook
from the repository, so with the repository gone the Application cannot render it and stays
deleting, its finalizer never cleared. Archive it after, and the history of the stream is kept.
Argo CD does not delete a namespace it created; the last line does.

**Checkpoint 8:** `orders` reads Kafka from `kafka-new`, its table is `s3://lake-eu/streams/orders`
and `sync verify` passes; `stream-tickets` is gone with its slot, and `s3://lake/streams/tickets`
still holds its rows.

When you are done, `./workshop/kit/down.sh` (on your machine) stops the kit and deletes the cluster.

## Errors you will meet

| You see | Why | Fix |
|---|---|---|
| ``the cluster has no topic `shop.public.<table>` `` (a sync step) | Debezium with `snapshot.mode: no_data` makes a topic at the table's first change | The base's connector Job makes the topic first; on a stream of your own, make it before the first step |
| `CreateContainerConfigError` on the `plan` Job | A PreSync hook runs before the Sync phase's Secret exists | A hook needs hook resources of its own: the base's `plan-credentials` |
| The Application `OutOfSync`, last operation `Failed`, the plan log says `breaking` | A spec change the table cannot take | Revert the commit; write a new table for a type change |
| `the update holds Debezium's placeholder at …` | An update left an out-of-line value unchanged, and the table's replica identity is not FULL | `REPLICA IDENTITY FULL`, then pause, rebuild (`--into`), `adopt`, resume (5a) |
| Steps say `level`, Connect says `RUNNING`, changes do not arrive | The slot cannot be decoded: its publication was dropped | A new capture and a rebuild (5b) |
| `sync slot … past --max-retained` (exit 1) | The slot's reader has not confirmed: no heartbeat on a quiet table, or no reader at all | A heartbeat in the capture (module 6), or 5b's repair |
| `the capture did not confirm its slot past the read …` (`sync verify`, exit 2) | As above: verify settles by the slot's position | As above |
| `the table's kafka position is for … in cluster …` | The stream now reads another Kafka cluster | A new table from the new cluster (8a) |
| `authentication required: Unauthorized` in Argo CD's log, an Application stuck deleting | Its repository was deleted before the Application was | Recreate the repository (any content that renders), or retire by `DECOMMISSIONED` (8c) |
| `kafka-features.sh: unrecognized arguments: --release-version` | Kafka 3.9's tool names it `--metadata` | `upgrade --metadata 3.9` |

## Next

The same base runs any number of streams: what a new one costs the platform team is nothing, and
the data team a form. Take the base to a real cluster by replacing `services/` with yours, the
image with a registry's, and the toolbox's plan step with a CI job on each pull request.
