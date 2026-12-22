# ${{ values.name }}

The shop's `public.${{ values.table }}`, kept level in the lake at `s3://lake/streams/${{ values.name }}`
by `shapeshift sync`, run by Argo CD as the Application `stream-${{ values.name }}` in the namespace
`stream-${{ values.name }}`. Made from the platform's template; owned by `${{ values.owner }}`.

| File | What it is |
|---|---|
| `stream.spec.yaml` | the stream: its feed, its seed, its table, its columns |
| `connector.json` | the Debezium connector that captures the table's changes |
| `kustomization.yaml` | the platform's stream base, at a tag, with the two files above |
| `catalog-info.yaml` | this stream in Backstage's catalog |

A change is a pull request. Before Argo CD applies it, `shapeshift plan` checks it against the
live table, and a change the table cannot take is refused with what would work instead.

```sh
kubectl -n stream-${{ values.name }} get cronjobs,jobs           # the steps and their results
kubectl -n stream-${{ values.name }} logs job/<a sync job>       # what a step did
argocd app get stream-${{ values.name }} --core                  # what Argo CD applied, and why not
```

To pause the stream, commit a patch in `kustomization.yaml` that sets `spec.suspend` to true on
the CronJobs that write the table, `sync` and `maintain`; revert that commit to resume. To retire
it, commit a file named `DECOMMISSIONED`: Argo CD removes the stream, drops its capture and keeps
the table. Archive this repository after, never delete it first.
