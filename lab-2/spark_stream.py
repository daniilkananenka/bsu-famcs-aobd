import sys
import threading
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

mode = sys.argv[1]
offsets = sys.argv[2] if len(sys.argv) > 2 else "latest"
chk = f"/opt/spark/work-dir/chk/{time.time():.0f}"

spark = (SparkSession.builder.appName(f"Spark {mode}")
         .config("spark.sql.shuffle.partitions", 4).getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "events")
       .option("startingOffsets", offsets)
       .option("maxOffsetsPerTrigger", 100000)
       .load()
       .select(F.from_json(F.col("value").cast("string"), "key STRING, event_time LONG, send_ts LONG").alias("e"))
       .select("e.*"))

events = raw.withColumn("ts", F.expr("timestamp_millis(event_time)")).withWatermark("ts", "10 seconds")

lock = threading.Lock()


def show(df, batch_id, name):
    if not df.isEmpty():
        with lock:
            print(f"== {name}, batch {batch_id}")
            df.orderBy(df.columns[0], "key").show(100, truncate=False)


def console(df, name):
    return (df.writeStream.queryName(name).outputMode("append")
            .foreachBatch(lambda d, i: show(d, i, name))
            .option("checkpointLocation", f"{chk}/{name}").start())


if mode == "windows":
    tumbling = events.groupBy(F.window("ts", "1 minute"), "key").agg(F.count("*").alias("cnt"))
    sliding = events.groupBy(F.window("ts", "1 minute", "20 seconds"), "key").agg(F.count("*").alias("cnt"))
    session = events.groupBy(F.session_window("ts", "15 seconds"), "key").agg(F.count("*").alias("cnt"))
    # по времени обработки
    proc = (raw.withColumn("pt", F.current_timestamp()).withWatermark("pt", "0 seconds")
            .groupBy(F.window("pt", "1 minute"), "key").agg(F.count("*").alias("cnt")))
    queries = [console(tumbling, "tumbling"), console(sliding, "sliding"), console(proc, "proc-tumbling"),
               console(session, "session")]
else:
    counts = (events.groupBy(F.window("ts", "1 minute"), "key")
              .agg(F.count("*").alias("cnt"), F.max("send_ts").alias("send_ts")))
    out = counts.select(F.to_json(F.struct("key", F.expr("unix_millis(window.start)").alias("window"), "cnt", "send_ts"))
                        .alias("value"))
    queries = [out.writeStream.queryName("state").outputMode("update").format("kafka")
               .option("kafka.bootstrap.servers", "kafka:29092").option("topic", "spark-out")
               .option("checkpointLocation", f"{chk}/state").start()]

last = None
while True:
    time.sleep(0.2 if offsets == "earliest" else 10)
    p = queries[-1].lastProgress
    if not p or not p["numInputRows"] or p["batchId"] == last:
        continue
    last = p["batchId"]
    s = p["stateOperators"][0]
    with lock:
        print(f"[{p['name']}] batch={p['batchId']} rows={p['numInputRows']} "
              f"in/s={p['inputRowsPerSecond']:.0f} processed/s={p['processedRowsPerSecond']:.0f} "
              f"duration={p['durationMs'].get('triggerExecution')}ms watermark={p['eventTime'].get('watermark')} "
              f"state_rows={s.get('numRowsTotal')} updated={s.get('numRowsUpdated')} "
              f"dropped_late={s.get('numRowsDroppedByWatermark')} state_mem={s.get('memoryUsedBytes')}", flush=True)
