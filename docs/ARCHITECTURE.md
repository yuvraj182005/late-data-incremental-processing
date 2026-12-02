# Architecture notes

## Components
| Component | File | Role |
|---|---|---|
| Source table | `raw_events` | Iceberg, partitioned by `event_date` |
| State table | `ops.pipeline_state` | Last processed `snapshot_id` per pipeline |
| Detector | `pipeline.detect_affected` | Snapshot range → affected partitions |
| Processor | `pipeline.process_dates`, `transform` | Recompute full partitions |
| Auditor | `pipeline.audit` | Quality gate before publish |
| Publisher | `pipeline.publish` | Atomic `overwritePartitions()` |
| Committer | `pipeline.commit_checkpoint` | Advance checkpoint last |

## Run modes
- `bootstrap`: no checkpoint yet, process all partitions
- `incremental`: normal path, only affected partitions
- `fallback`: checkpoint snapshot expired, rebuild everything
- `noop`: nothing new since the checkpoint

## Failure behavior
The checkpoint moves only after publish. Any failure before that leaves the checkpoint unchanged,
so the next run redoes the same work. Overwriting partitions makes the redo safe.

## Edge cases and mitigations
- **Expired snapshots**: keep retention longer than your longest outage; fallback mode covers the rest.
- **Compaction (`replace` snapshots)**: these rewrite files without adding rows and must not trigger rebuilds.
- **Source overwrites/deletes**: not supported by incremental append reads; diff partition metadata instead.
- **Retried deliveries**: duplicates are removed by `event_id` inside `transform`.
- **Huge backlogs**: cap partitions per run and drain over several runs.
- **Concurrent runs**: allow a single run per pipeline (scheduler or lock row).
