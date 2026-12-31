# LakeRelay

**Can a video team trust completion rates when events are replayed?**

[Explore the sample report](https://shir663.github.io/?demo=LakeRelay#lab) · [Delta pipeline](relay.py) · [Azure Databricks task](databricks_job.py)

The replay simulates three edits. Each play has a stable ID, a duration, watched seconds and an internal preview flag. A valid external play contributes one start. Repeated deliveries must not increase that count.

## Run a local snapshot

Use Python 3.11–3.13 and a virtual environment.

```sh
python -m pip install -r requirements.txt
python -m unittest -v
python relay.py --directory demo-lake
```

Use a dedicated empty location. On Linux and macOS the job overwrites four demo Delta tables. On Windows it writes a new snapshot directory per run, using Parquet and a [Delta version-zero log](https://github.com/delta-io/delta/blob/master/PROTOCOL.md) for filesystems without hard links. This portable path is for single-writer local demos only. Both paths reopen all four tables through the Delta reader and validate row counts before returning the gold report.

| Table | Contents | Rows |
|---|---|---:|
| bronze | Every incoming record, including retries | 1,292 |
| quarantine | Watched time outside the allowed range | 12 |
| silver | Valid external plays, deduplicated by ID | 1,152 |
| gold | Starts, completions, watch time and completion rate by cut | 3 |

The fixture starts with 1,200 plays, 48 internal previews, 80 extra deliveries and 12 invalid durations. Conflicting records under one valid external ID fail the run. Replaying a snapshot replaces its tables. Each Delta write is atomic individually. A production pipeline would also need version coordination across tables.

## Optional Kafka replay

Run `docker compose up --build --abort-on-container-exit --exit-code-from replay` in a disposable environment. Compose starts an isolated single-node Apache Kafka broker. The Python client creates a unique topic, waits for acknowledged writes and consumes the batch before touching Delta. Run `docker compose down` when finished. This is a bounded replay with a timeout. The broker has no external port mapping. Use a fresh demo cluster because topics are retained for inspection.

## Optional Azure Databricks and Lakebase

1. Place both Python files in a Databricks job workspace. Choose a Spark runtime with Delta Lake and set `DEMO_CATALOG_SCHEMA` to a dedicated writable catalog and schema. The job replaces the four tables prefixed with `lakerelay_`.
2. Run `databricks_job.py` as a Python task. It generates the same batch and computes the report with Spark DataFrames. Only the summary is collected on the driver.
3. To publish the aggregate, install `psycopg[binary]` on the task and supply a TLS-enabled PostgreSQL connection string through the secret-backed `LAKEBASE_DSN` environment variable. Set `PUBLISH_LAKEBASE=1` for the job or pass `--lakebase` to the local CLI. Use a dedicated demo database with permission to create and update `lakerelay_metrics`. Keep credentials outside the repository.

The upsert uses the cut as its primary key. This works for the three fixed cuts. A multi-campaign service would need a campaign identifier and versioned reporting periods. The local tests exercise real Delta storage and a mocked database connection. Cloud deployment requires a configured workspace.

[Lakebase connection options](https://learn.microsoft.com/en-us/azure/databricks/oltp/projects/connection-strings)
