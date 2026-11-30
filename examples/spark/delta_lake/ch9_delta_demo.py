"""CS435/535 Chapter 9 demo: Delta Lake with PySpark.

Runs every example from the slides on a tiny synthetic loans table.
    pip install pyspark==4.2.0 delta-spark==4.4.1   (needs Java 17+)
    python ch9_delta_demo.py
"""
import os
import shutil

from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

builder = (SparkSession.builder.appName("ch9-delta").master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

deltaPath = "/tmp/loans_delta"
shutil.rmtree(deltaPath, ignore_errors=True)
schema = "loan_id long, funded_amnt int, paid_amnt double, addr_state string"

# --- Load data into a Delta table -------------------------------------------
loans = spark.createDataFrame(
    [(0, 1000, 182.22, "CA"), (1, 1000, 361.19, "WA"), (2, 1000, 176.26, "TX"),
     (3, 1000, 1000.0, "OK"), (4, 1000, 249.98, "PA"), (5, 2000, 50.0, "OR")],
    schema)
loans.write.format("delta").save(deltaPath)
spark.read.format("delta").load(deltaPath).createOrReplaceTempView("loans_delta")
spark.sql("SELECT count(*) FROM loans_delta").show()
spark.sql("SELECT * FROM loans_delta LIMIT 5").show()

# --- Schema enforcement ------------------------------------------------------
cols = ["loan_id", "funded_amnt", "paid_amnt", "addr_state", "closed"]
items = [(1111111, 1000, 1000.0, "TX", True), (2222222, 2000, 0.0, "CA", False)]
loanUpdates = (spark.createDataFrame(items, cols)
    .withColumn("funded_amnt", col("funded_amnt").cast("int")))
try:
    loanUpdates.write.format("delta").mode("append").save(deltaPath)
except Exception as e:
    print("Rejected as expected:\n", str(e)[:400], "\n")

# --- Schema evolution --------------------------------------------------------
(loanUpdates.write.format("delta").mode("append")
    .option("mergeSchema", "true").save(deltaPath))
spark.read.format("delta").load(deltaPath).show()

deltaTable = DeltaTable.forPath(spark, deltaPath)

# --- Update / delete ---------------------------------------------------------
deltaTable.update("addr_state = 'OR'", {"addr_state": "'WA'"})
deltaTable.delete("paid_amnt >= funded_amnt")          # fully paid loans

# --- Upsert with merge -------------------------------------------------------
upd = spark.createDataFrame(
    [(1, 1000, 500.0, "WA", False), (9, 3000, 0.0, "NY", False)],
    schema + ", closed boolean")
(deltaTable.alias("t")
    .merge(upd.alias("s"), "t.loan_id = s.loan_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())

# --- Insert-only merge (dedup backfill) -------------------------------------
historicalUpdates = spark.createDataFrame(
    [(1, 1, 1.0, "XX", False), (10, 500, 0.0, "ID", False)],
    schema + ", closed boolean")
(deltaTable.alias("t")
    .merge(historicalUpdates.alias("s"), "t.loan_id = s.loan_id")
    .whenNotMatchedInsertAll()
    .execute())
deltaTable.toDF().orderBy("loan_id").show()

# --- History and time travel -------------------------------------------------
(deltaTable.history(3)
    .select("version", "timestamp", "operation", "operationParameters")
    .show(truncate=False))
spark.read.format("delta").option("versionAsOf", 0).load(deltaPath).show()
ts = deltaTable.history().filter("version = 1").select("timestamp").first()[0]
print("rows as of", ts, "=",
      spark.read.format("delta").option("timestampAsOf", str(ts)).load(deltaPath).count())

# --- Peek at the transaction log ---------------------------------------------
print(sorted(f for f in os.listdir(deltaPath + "/_delta_log") if not f.startswith(".")))

# --- Streaming CDC with foreachBatch + merge ---------------------------------
src, ckpt = "/tmp/loans_cdc_src", "/tmp/ckpt/loans_cdc"
shutil.rmtree(src, ignore_errors=True)
shutil.rmtree(ckpt, ignore_errors=True)
spark.createDataFrame([(2, 1000, 900.0, "TX", False), (11, 750, 0.0, "MT", False)],
                      schema + ", closed boolean").write.parquet(src)

def upsert_to_delta(micro_batch_df, batch_id):
    (DeltaTable.forPath(spark, deltaPath).alias("t")
        .merge(micro_batch_df.alias("s"), "t.loan_id = s.loan_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())

q = (spark.readStream.schema(schema + ", closed boolean").parquet(src)
     .writeStream.foreachBatch(upsert_to_delta)
     .option("checkpointLocation", ckpt)
     .trigger(availableNow=True)
     .start())
q.awaitTermination()
deltaTable.toDF().orderBy("loan_id").show()

# --- Restore and maintenance -------------------------------------------------
deltaTable.restoreToVersion(1)
print("rows after restore to v1:", deltaTable.toDF().count())
deltaTable.optimize().executeZOrderBy("addr_state")
spark.sql(f"DESCRIBE HISTORY delta.`{deltaPath}`").select("version", "operation").show()
