"""
ETL script — Proposal 1 (one CSV per metric), implemented with PySpark.

Inputs (in /home/z/my-project/upload):
  - placement.csv                     (no header, cols: service, vm; row idx = container_id)
  - compose_ms_rpc_map.csv            (no header, cols: caller_op, callee, notes)
  - cpu_aug12_25min_200_0_graph_1.csv (header, comma-separated, wide format)

Outputs (in /home/z/my-project/download):
  - placement_clean.csv
  - rpc_edges_clean.csv
  - latency.csv
  - cpu_usage.csv
  - memory_usage.csv
  - network_io.csv
  - etl_report.txt
"""
import os
import re
from pyspark.sql import SparkSession, functions as F, types as T

UPLOAD = "/home/z/my-project/upload"
OUT = "/home/z/my-project/download"
N_CONTAINERS = 30  # 0..29

os.makedirs(OUT, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("deathstarbench-etl")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 1) placement.csv -> placement_clean.csv
# ---------------------------------------------------------------------------
placement_raw = (
    spark.read
    .csv(f"{UPLOAD}/placement.csv", header=False, sep=",")
    .withColumnRenamed("_c0", "service")
    .withColumnRenamed("_c1", "vm")
)
# row index => container_id
placement = (
    placement_raw
    .rdd.zipWithIndex()
    .map(lambda r: (r[1], r[0]["service"].strip() if r[0]["service"] else None,
                    r[0]["vm"].strip() if r[0]["vm"] else None))
    .toDF(["container_id", "service", "vm"])
    .orderBy("container_id")
)
placement.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_placement_tmp"
)
# rename the part file
import shutil, glob
tmp_part = glob.glob(f"{OUT}/_placement_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/placement_clean.csv")
shutil.rmtree(f"{OUT}/_placement_tmp")
print(f"[placement_clean.csv] rows={placement.count()}")

# ---------------------------------------------------------------------------
# 2) compose_ms_rpc_map.csv -> rpc_edges_clean.csv
# ---------------------------------------------------------------------------
rpc_raw = (
    spark.read
    .csv(f"{UPLOAD}/compose_ms_rpc_map.csv", header=False, sep=",")
    .withColumnRenamed("_c0", "caller_op")
    .withColumnRenamed("_c1", "callee")
    .withColumnRenamed("_c2", "notes")
)
# row index => rpc_id
rpc = (
    rpc_raw.rdd.zipWithIndex()
    .map(lambda r: (
        int(r[1]),
        (r[0]["caller_op"] or "").strip(),
        (r[0]["callee"] or "").strip(),
        (r[0]["notes"] or "").strip() or None,
    ))
    .toDF(["rpc_id", "caller_op", "callee", "notes"])
)

# Split caller_op "<service>_<operation>" into caller_service and operation.
# Use regex: service = everything up to the LAST underscore; operation = last token.
rpc = (
    rpc
    .withColumn("caller_service",
                F.regexp_extract(F.col("caller_op"), r"^(.*)_[^_]+$", 1))
    .withColumn("operation",
                F.regexp_extract(F.col("caller_op"), r"([^_]+)$", 1))
)

# Some callee entries contain trailing spaces or notes glued to them; clean again.
rpc = rpc.withColumn("callee", F.trim(rpc["callee"]))

# Pull out parenthesised notes that were glued into callee (e.g. "service (also calls X)")
rpc = rpc.withColumn(
    "callee_clean",
    F.regexp_extract(rpc["callee"], r"^([A-Za-z0-9_-]+)", 1)
).withColumn(
    "extra_note",
    F.when(F.col("callee").contains("("),
           F.trim(F.regexp_extract(rpc["callee"], r"\((.*)\)", 1)))
     .otherwise(None)
)
rpc = rpc.withColumn("notes", F.concat_ws(" | ", F.col("notes"), F.col("extra_note"))) \
         .drop("extra_note", "callee") \
         .withColumnRenamed("callee_clean", "callee") \
         .select("rpc_id", "caller_service", "operation", "callee", "notes") \
         .orderBy("rpc_id")

rpc.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_rpc_tmp"
)
tmp_part = glob.glob(f"{OUT}/_rpc_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/rpc_edges_clean.csv")
shutil.rmtree(f"{OUT}/_rpc_tmp")
print(f"[rpc_edges_clean.csv] rows={rpc.count()}")

# ---------------------------------------------------------------------------
# 3) cpu file (wide) -> long, then split into 4 metric CSVs
# ---------------------------------------------------------------------------
cpu_df = (
    spark.read
    .csv(f"{UPLOAD}/cpu_aug12_25min_200_0_graph_1.csv", header=True, sep=",")
)
# row index = window_seq (a per-row id we'll keep just in case)
cpu_df = cpu_df.withColumn("_row_id", F.monotonically_increasing_id())

# Build one big UNION of per-container rows.
# For each container i we read:
#   {i}_latency, {i}_start, {i}_label_RPC,
#   {i}_container_cpu_usage_seconds_total,
#   {i}_container_memory_usage_bytes,
#   {i}_container_network_receive_bytes_total,
#   {i}_container_network_transmit_bytes_total

parts = []
for i in range(N_CONTAINERS):
    lat = f"{i}_latency"
    start = f"{i}_start"
    cpu = f"{i}_container_cpu_usage_seconds_total"
    mem = f"{i}_container_memory_usage_bytes"
    rx = f"{i}_container_network_receive_bytes_total"
    tx = f"{i}_container_network_transmit_bytes_total"
    lbl = f"{i}_label_RPC"

    cols_present = [c for c in [lat, start, cpu, mem, rx, tx, lbl] if c in cpu_df.columns]
    if not cols_present:
        continue

    sel = cpu_df.select(
        F.lit(i).alias("container_id"),
        F.col("window_id"),
        F.col("trace_id"),
        F.col(lat).alias("latency"),
        F.col(start).alias("start_ns"),
        F.col(cpu).alias("cpu_seconds_total"),
        F.col(mem).alias("memory_bytes"),
        F.col(rx).alias("net_rx_bytes"),
        F.col(tx).alias("net_tx_bytes"),
        F.col(lbl).alias("rpc_label"),
    )
    parts.append(sel)

long_df = parts[0]
for p in parts[1:]:
    long_df = long_df.unionByName(p)

# Cast numeric columns (some came as strings because of mixed 0/NaN values)
long_df = long_df.select(
    F.col("container_id").cast("int"),
    F.col("window_id"),
    F.col("trace_id"),
    F.col("latency").cast("double"),
    F.col("start_ns").cast("long"),
    F.col("cpu_seconds_total").cast("double"),
    F.col("memory_bytes").cast("long"),
    F.col("net_rx_bytes").cast("long"),
    F.col("net_tx_bytes").cast("long"),
    F.col("rpc_label"),
)

# Join with placement to add service + vm
joined = long_df.join(placement, on="container_id", how="left").orderBy(
    "window_id", "container_id"
)

# ---------------------------------------------------------------------------
# 3a) latency.csv  -- keep rows where rpc_label is non-empty (active container)
# ---------------------------------------------------------------------------
latency_df = joined.select(
    "window_id", "trace_id", "container_id", "service", "vm",
    F.col("latency").alias("latency_us"),
    F.col("start_ns"),
    F.col("rpc_label"),
).filter(F.col("rpc_label").isNotNull() & (F.col("rpc_label") != ""))

latency_df.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_latency_tmp"
)
tmp_part = glob.glob(f"{OUT}/_latency_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/latency.csv")
shutil.rmtree(f"{OUT}/_latency_tmp")
print(f"[latency.csv] rows={latency_df.count()}")

# ---------------------------------------------------------------------------
# 3b) cpu_usage.csv
# ---------------------------------------------------------------------------
cpu_out = joined.select(
    "window_id", "trace_id", "container_id", "service", "vm",
    F.col("cpu_seconds_total"),
).filter(F.col("cpu_seconds_total").isNotNull())

cpu_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_cpu_tmp"
)
tmp_part = glob.glob(f"{OUT}/_cpu_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/cpu_usage.csv")
shutil.rmtree(f"{OUT}/_cpu_tmp")
print(f"[cpu_usage.csv] rows={cpu_out.count()}")

# ---------------------------------------------------------------------------
# 3c) memory_usage.csv
# ---------------------------------------------------------------------------
mem_out = joined.select(
    "window_id", "trace_id", "container_id", "service", "vm",
    F.col("memory_bytes"),
).filter(F.col("memory_bytes").isNotNull())

mem_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_mem_tmp"
)
tmp_part = glob.glob(f"{OUT}/_mem_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/memory_usage.csv")
shutil.rmtree(f"{OUT}/_mem_tmp")
print(f"[memory_usage.csv] rows={mem_out.count()}")

# ---------------------------------------------------------------------------
# 3d) network_io.csv
# ---------------------------------------------------------------------------
net_out = joined.select(
    "window_id", "trace_id", "container_id", "service", "vm",
    F.col("net_rx_bytes"),
    F.col("net_tx_bytes"),
).filter(F.col("net_rx_bytes").isNotNull() | F.col("net_tx_bytes").isNotNull())

net_out.coalesce(1).write.mode("overwrite").option("header", "true").csv(
    f"{OUT}/_net_tmp"
)
tmp_part = glob.glob(f"{OUT}/_net_tmp/part-*.csv")[0]
shutil.move(tmp_part, f"{OUT}/network_io.csv")
shutil.rmtree(f"{OUT}/_net_tmp")
print(f"[network_io.csv] rows={net_out.count()}")

# ---------------------------------------------------------------------------
# 4) etl_report.txt
# ---------------------------------------------------------------------------
total_long = long_df.count()
n_windows = long_df.select("window_id").distinct().count()
n_traces = long_df.select("trace_id").distinct().count()

with open(f"{OUT}/etl_report.txt", "w") as f:
    f.write("ETL Report — Proposal 1 (one CSV per metric)\n")
    f.write("=" * 60 + "\n\n")
    f.write("Inputs:\n")
    f.write(f"  - placement.csv            ({placement.count()} containers)\n")
    f.write(f"  - compose_ms_rpc_map.csv  ({rpc.count()} rpc edges)\n")
    f.write(f"  - cpu_aug12_...graph_1.csv (wide, {cpu_df.count()} rows)\n\n")
    f.write("Long-form (before metric split):\n")
    f.write(f"  total rows  = {total_long}\n")
    f.write(f"  windows     = {n_windows}\n")
    f.write(f"  traces      = {n_traces}\n")
    f.write(f"  containers  = {N_CONTAINERS}\n\n")
    f.write("Outputs:\n")
    f.write(f"  - placement_clean.csv\n")
    f.write(f"  - rpc_edges_clean.csv\n")
    f.write(f"  - latency.csv       ({latency_df.count()} rows)\n")
    f.write(f"  - cpu_usage.csv     ({cpu_out.count()} rows)\n")
    f.write(f"  - memory_usage.csv  ({mem_out.count()} rows)\n")
    f.write(f"  - network_io.csv    ({net_out.count()} rows)\n")

print("\n--- etl_report.txt ---")
print(open(f"{OUT}/etl_report.txt").read())

spark.stop()
