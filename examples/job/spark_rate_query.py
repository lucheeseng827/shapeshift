"""A Spark Structured Streaming query that `shapeshift job` can read: a rate source written to
Parquet, checkpointed at the path given, run for the seconds given (or until killed).

    python spark_rate_query.py <output dir> <checkpoint dir> <seconds>

The checkpoint under shapeshift-cli/tests/spark-checkpoint/ was written by this script, with
PySpark 4.0.1 on Java 21 (`pip install pyspark==4.0.1`), for 7 seconds.
"""
import sys
import time

from pyspark.sql import SparkSession

out, checkpoint, seconds = sys.argv[1], sys.argv[2], float(sys.argv[3])
spark = (
    SparkSession.builder.master("local[2]")
    .appName("shapeshift-job-example")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
query = (
    spark.readStream.format("rate")
    .option("rowsPerSecond", 50)
    .load()
    .writeStream.format("parquet")
    .option("path", out)
    .option("checkpointLocation", checkpoint)
    .queryName("orders_enrich")
    .trigger(processingTime="2 seconds")
    .start()
)
print("started", query.id, flush=True)
time.sleep(seconds)
print("last batch", query.lastProgress and query.lastProgress["batchId"], flush=True)
query.stop()
spark.stop()
