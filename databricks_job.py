"""Run as a Python task on Azure Databricks. Include relay.py in the same directory."""
import os
from pyspark.sql import SparkSession, functions as F
from relay import events, publish


def run(spark, target, send=False):
    raw = spark.createDataFrame(events())
    valid = (F.col("duration") > 0) & F.col("watched").between(0, F.col("duration"))
    external = raw.filter(valid & ~F.col("internal"))
    if external.distinct().groupBy("play").count().filter("count > 1").take(1):
        raise ValueError("conflicting play records")
    clean = external.dropDuplicates(["play"])
    report = (clean.groupBy("cut").agg(
        F.count("*").alias("starts"),
        F.sum((F.col("watched")==F.col("duration")).cast("long")).alias("completions"),
        F.sum("watched").alias("watch_seconds"))
        .withColumn("completion_pct", F.round(100*F.col("completions")/F.col("starts"),2)))
    for table, df in [("bronze",raw), ("quarantine",raw.filter(~valid)),
                      ("silver",clean), ("gold",report)]:
        df.write.format("delta").mode("overwrite").saveAsTable(f"{target}.lakerelay_{table}")
    # Only the three aggregate rows leave Spark.
    summary = [r.asDict() for r in report.orderBy("cut").collect()]
    if send:
        publish(summary, os.environ["LAKEBASE_DSN"])
    return summary


if __name__=="__main__":
    print(run(SparkSession.builder.getOrCreate(), os.environ["DEMO_CATALOG_SCHEMA"],
              os.getenv("PUBLISH_LAKEBASE")=="1"))
