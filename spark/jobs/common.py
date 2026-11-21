"""Hàm dùng chung cho mọi job Spark."""
import json
import os
import time
import urllib.request

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("LAKE_BUCKET", "")
RAW = f"gs://{BUCKET}/raw/openalex"
EXP = f"gs://{BUCKET}/experiments"
FACT_PROPS = {  # bảng fact partition theo tier: không shuffle khi ghi, mỗi task được mở nhiều partition
    "write.distribution-mode": "none",
    "write.spark.fanout.enabled": "true",
}
YEAR_MIN, YEAR_MAX = 2000, 2025  # khoảng năm dùng cho phân tích xu hướng


def get_spark(app):
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def oid(col):
    """'https://openalex.org/W2741809807' -> 2741809807 (BIGINT). Không khớp -> NULL."""
    return F.regexp_extract(col, r"(\d+)$", 1).cast("long")


def asize(col):
    """Số phần tử mảng, NULL -> 0."""
    c = F.col(col) if isinstance(col, str) else col
    return F.when(c.isNull(), F.lit(0)).otherwise(F.size(c))


def write_fact(df, table):
    w = (df.writeTo(table).using("iceberg").partitionedBy(F.col("tier"))
         .option("distribution-mode", "none").option("fanout-enabled", "true"))
    for k, v in FACT_PROPS.items():
        w = w.tableProperty(k, v)
    w.createOrReplace()


def write_dim(df, table):
    df.writeTo(table).using("iceberg").createOrReplace()


def write_text(spark, path, text):
    """Ghi 1 file text lên GCS từ driver (dùng Hadoop FileSystem của JVM)."""
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    out = fs.create(p, True)
    try:
        out.write(bytearray(text, "utf-8"))
    finally:
        out.close()


def list_files(spark, glob):
    jvm = spark.sparkContext._jvm
    p = jvm.org.apache.hadoop.fs.Path(glob)
    fs = p.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    st = fs.globStatus(p)
    return sorted(s.getPath().toString() for s in (st or []))


def explain_text(df):
    """Physical plan dạng 'formatted' (giống df.explain('formatted')) trả về chuỗi."""
    return df.sparkSession.sparkContext._jvm.PythonSQLUtils.explainString(df._jdf.queryExecution(), "formatted")


def final_plan(df):
    """Plan thực thi sau khi chạy (với AQE là plan cuối cùng)."""
    return df._jdf.queryExecution().executedPlan().toString()


def table_stats(spark, table):
    """(số file dữ liệu, tổng byte, số dòng) lấy từ metadata Iceberg."""
    r = spark.sql(f"SELECT count(*) AS f, coalesce(sum(file_size_in_bytes),0) AS b, "
                  f"coalesce(sum(record_count),0) AS n FROM {table}.files").collect()[0]
    return int(r["f"]), int(r["b"]), int(r["n"])


def wait_for_executors(spark, timeout_s=300):
    """Chờ đủ số executor đã đăng ký trước khi bấm giờ."""
    want = int(spark.conf.get("spark.executor.instances", "1"))
    sc = spark.sparkContext
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        have = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        if have >= want:
            return have
        time.sleep(3)
    return sc._jsc.sc().getExecutorMemoryStatus().size() - 1


def rest(spark, path):
    """Gọi REST API của Spark UI ngay trong driver."""
    sc = spark.sparkContext
    port = (sc.uiWebUrl or "http://x:4040").rsplit(":", 1)[1].strip("/")
    url = f"http://localhost:{port}/api/v1/applications/{sc.applicationId}{path}"
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.loads(r.read())


def w1_sql(max_tier=3, hint=""):
    """W1 = workload join đại diện: 3 bảng lớn + 2 dimension, đếm công trình theo năm x field x quốc gia."""
    return f"""
    SELECT {hint} w.publication_year AS year, t.field_name, i.country_code,
           count(DISTINCT w.work_id) AS n_works
    FROM lake.silver.works w
    JOIN lake.silver.work_topics wt ON wt.work_id = w.work_id
    JOIN lake.silver.work_institutions wi ON wi.work_id = w.work_id
    JOIN lake.silver.institutions i ON i.institution_id = wi.institution_id
    JOIN lake.silver.topics t ON t.topic_id = wt.topic_id
    WHERE w.publication_year BETWEEN {YEAR_MIN} AND {YEAR_MAX}
      AND i.country_code IS NOT NULL
      AND w.tier <= {max_tier} AND wt.tier <= {max_tier} AND wi.tier <= {max_tier}
    GROUP BY w.publication_year, t.field_name, i.country_code
    """
