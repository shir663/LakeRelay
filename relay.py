"""Replay one bounded batch of video plays into a Delta Lake and a BI report."""
from collections import defaultdict
import argparse
import json
import os
from pathlib import Path
import random
import uuid


def events(seed=663):
    rng = random.Random(seed)
    rows = []
    for i in range(1200):
        cut = ("demo", "story", "offer")[i % 3]
        duration = {"demo":30, "story":60, "offer":20}[cut]
        finish = rng.random() < {"demo":.61, "story":.37, "offer":.48}[cut]
        rows.append(dict(play=f"p{i:05}", cut=cut, duration=duration,
                         watched=duration if finish else rng.randrange(duration),
                         internal=i % 25 == 0))
    rows.extend(rng.sample(rows, 80))
    rows.extend(dict(play=f"err{i}", cut="demo", duration=30, watched=33, internal=False)
                for i in range(12))
    rng.shuffle(rows)
    return rows


def transform(rows):
    valid, rejected = {}, []
    for row in rows:
        if not (row["duration"] > 0 and 0 <= row["watched"] <= row["duration"]):
            rejected.append(row)
        elif not row["internal"]:
            key = row["play"]
            if key in valid and valid[key] != row:
                raise ValueError(f"conflicting records for {key}")
            valid[key] = row
    counts = defaultdict(lambda: [0, 0, 0])
    for row in valid.values():
        total = counts[row["cut"]]
        total[0] += 1
        total[1] += int(row["watched"] == row["duration"])
        total[2] += row["watched"]
    report = [dict(cut=cut, starts=n, completions=k, watch_seconds=seconds,
                   completion_pct=round(100*k/n, 2)) for cut,(n,k,seconds) in sorted(counts.items())]
    return sorted(valid.values(), key=lambda x:x["play"]), rejected, report


def single_snapshot(directory, table):
    """Write a fresh, unpartitioned version zero on filesystems without hard links."""
    import pyarrow.parquet as pq
    root = Path(directory)
    root.mkdir(parents=True, exist_ok=False)
    log = root/"_delta_log"
    log.mkdir()
    part = root/"part-00000.parquet"
    pq.write_table(table, part)
    types = {"int64":"long", "string":"string", "bool":"boolean", "double":"double"}
    fields = [dict(name=f.name, type=types[str(f.type)], nullable=True, metadata={})
              for f in table.schema]
    actions = [
        {"protocol":{"minReaderVersion":1, "minWriterVersion":2}},
        {"metaData":dict(id=str(uuid.uuid4()), format={"provider":"parquet","options":{}},
                         schemaString=json.dumps(dict(type="struct", fields=fields)),
                         partitionColumns=[], configuration={})},
        {"add":dict(path=part.name, partitionValues={}, size=part.stat().st_size,
                    modificationTime=part.stat().st_mtime_ns//1_000_000, dataChange=True)}
    ]
    with (log/"00000000000000000000.json").open("x", encoding="utf8") as f:
        for action in actions:
            print(json.dumps(action), file=f)


def lake(rows, directory, portable=None):
    import pyarrow as pa
    from deltalake import DeltaTable, write_deltalake
    if portable is None:
        portable = os.name == "nt"
    if portable:
        directory = Path(directory)/("snapshot-"+uuid.uuid4().hex)
    clean, rejected, report = transform(rows)
    if not report:
        raise ValueError("no valid external plays")
    for name, data in [("bronze",rows), ("quarantine",rejected), ("silver",clean), ("gold",report)]:
        path = str(Path(directory)/name)
        table = pa.Table.from_pylist(data) if data else pa.Table.from_pylist(rows).slice(0,0)
        if portable:
            single_snapshot(path, table)
        else:
            write_deltalake(path, table, mode="overwrite")
        if DeltaTable(path).to_pyarrow_table(engine="datafusion").num_rows != len(data):
            raise RuntimeError(f"Row count mismatch for {name}")
    return sorted(DeltaTable(str(Path(directory)/"gold")).to_pyarrow_table(engine="datafusion").to_pylist(),
                  key=lambda r:r["cut"])


def roundtrip(rows, broker):
    from kafka import KafkaConsumer, KafkaProducer
    from kafka.admin import KafkaAdminClient, NewTopic
    topic = "plays-" + uuid.uuid4().hex[:12]
    admin = KafkaAdminClient(bootstrap_servers=broker)
    try:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    finally:
        admin.close()
    producer = KafkaProducer(bootstrap_servers=broker, acks="all")
    try:
        sends = [producer.send(topic, key=row["play"].encode(), value=json.dumps(row).encode())
                 for row in rows]
        for future in sends:
            future.get(timeout=20)
    finally:
        producer.close()
    reader = KafkaConsumer(topic, bootstrap_servers=broker, auto_offset_reset="earliest",
                           enable_auto_commit=False, consumer_timeout_ms=15000)
    batch = []
    try:
        for message in reader:
            batch.append(json.loads(message.value))
            if len(batch)==len(rows):
                break
    finally:
        reader.close()
    if len(batch)!=len(rows):
        raise RuntimeError("Incomplete replay. No tables were changed.")
    return batch


def publish(report, dsn):
    import psycopg
    # One transaction per snapshot. A rerun updates each cut in place.
    with psycopg.connect(dsn, sslmode="require", connect_timeout=10) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS lakerelay_metrics (
            cut text PRIMARY KEY, starts bigint, completions bigint,
            watch_seconds bigint, completion_pct numeric(5,2))""")
        with conn.cursor() as cursor:
            cursor.executemany("""INSERT INTO lakerelay_metrics
                (cut, starts, completions, watch_seconds, completion_pct)
                VALUES (%(cut)s, %(starts)s, %(completions)s, %(watch_seconds)s, %(completion_pct)s)
                ON CONFLICT(cut) DO UPDATE SET starts=excluded.starts,
                completions=excluded.completions, watch_seconds=excluded.watch_seconds,
                completion_pct=excluded.completion_pct""", report)


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka", metavar="HOST:PORT", help="Use a disposable local Kafka broker")
    parser.add_argument("--lakebase", action="store_true", help="Write the report using LAKEBASE_DSN")
    parser.add_argument("--directory", default="demo-lake")
    args = parser.parse_args()
    batch = events()
    if args.kafka:
        batch = roundtrip(batch, args.kafka)
    report = lake(batch, args.directory)
    if args.lakebase:
        publish(report, os.environ["LAKEBASE_DSN"])
    print(json.dumps(report, indent=2))
