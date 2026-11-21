"""Smoke test hạ tầng: Spark chạy nhiều executor, ghi/đọc Iceberg trên GCS qua JDBC catalog.
Chạy:  tools/submit.sh smoke smoke.py --executors 2
Thấy dòng 'SMOKE OK' là đạt."""
from pyspark.sql import functions as F

from common import BUCKET, get_spark, table_stats, wait_for_executors, write_text

spark = get_spark("smoke")
n_exec = wait_for_executors(spark)
print(f"executors đã đăng ký: {n_exec}")

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
df = spark.range(0, 2_000_000, 1, 8).withColumn("k", F.col("id") % 1000)
df.writeTo("lake.meta.smoke").using("iceberg").createOrReplace()
agg = spark.table("lake.meta.smoke").groupBy("k").count()
assert agg.count() == 1000
hosts = spark.sparkContext.parallelize(range(64), 16).map(lambda _: __import__("socket").gethostname()).distinct().collect()
print("task chạy trên các executor:", sorted(hosts))
print("iceberg files/bytes/rows:", table_stats(spark, "lake.meta.smoke"))
write_text(spark, f"gs://{BUCKET}/experiments/smoke.txt", "ok\n")
spark.sql("SHOW NAMESPACES IN lake").show()
print("SMOKE OK")
spark.stop()
