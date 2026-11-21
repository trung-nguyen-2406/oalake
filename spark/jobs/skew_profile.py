"""Xác định khoá gây lệch (skew) - phần "identify skewed authors, institutions, topics or years" của đề.

Với mỗi khoá join ứng viên, tính:
  - tỷ lệ NULL, số giá trị khác nhau, tỷ trọng của top-1 và top-10 giá trị;
  - mô phỏng shuffle: partition = pmod(hash(key), 200) (đúng hàm Spark dùng khi shuffle join),
    rồi lấy max / median số dòng mỗi partition  => "partition lớn nhất gấp bao nhiêu lần trung vị".
Kết quả: lake.meta.skew_summary, lake.meta.skew_topkeys, lake.meta.inst_per_work_dist

  tools/submit.sh skew skew_profile.py
"""
from pyspark.sql import functions as F

from common import get_spark, write_dim

P = 200
CANDIDATES = [
    ("work_authorships", "first_institution_id"),
    ("authorship_institutions", "institution_id"),
    ("work_authorships", "author_id"),
    ("work_countries", "country_code"),
    ("work_topics", "topic_id"),
    ("works", "publication_year"),
    ("works", "source_id"),
    ("work_references", "cited_work_id"),
]


def main():
    spark = get_spark("skew_profile")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    summaries, tops = [], []
    for table, key in CANDIDATES:
        df = spark.table(f"lake.silver.{table}").select(F.col(key).alias("k"))
        cnt = df.groupBy("k").count().cache()
        total = cnt.agg(F.sum("count")).collect()[0][0] or 0
        n_distinct = cnt.filter("k IS NOT NULL").count()
        n_null = (cnt.filter("k IS NULL").agg(F.sum("count")).collect()[0][0]) or 0
        top = (cnt.orderBy(F.col("count").desc()).limit(20)
               .select(F.lit(table).alias("table_name"), F.lit(key).alias("key_name"),
                       F.col("k").cast("string").alias("key_value"), F.col("count").alias("n_rows"),
                       (F.col("count") / F.lit(total)).alias("share")))
        top_rows = top.collect()
        top1 = top_rows[0]["share"] if top_rows else 0.0
        top10 = sum(r["share"] for r in top_rows[:10])
        part = (cnt.withColumn("p", F.pmod(F.hash("k"), F.lit(P))).groupBy("p").agg(F.sum("count").alias("n")))
        st = part.agg(F.max("n").alias("mx"), F.percentile_approx("n", 0.5).alias("med"),
                      F.count("*").alias("non_empty")).collect()[0]
        ratio = float(st["mx"]) / float(st["med"]) if st["med"] else None
        summaries.append((table, key, int(total), int(n_distinct), float(n_null) / total if total else 0.0,
                          float(top1), float(top10), int(st["mx"]), int(st["med"]), ratio, int(st["non_empty"])))
        print(f"SKEW {table}.{key}: rows={total:,} distinct={n_distinct:,} null={n_null / max(total, 1):.2%} "
              f"top1={top1:.2%} top10={top10:.2%} max/median partition={ratio}")
        tops += [(r["table_name"], r["key_name"], r["key_value"], int(r["n_rows"]), float(r["share"]), i + 1)
                 for i, r in enumerate(top_rows)]
        cnt.unpersist()

    schema = ("table_name STRING, key_name STRING, n_rows BIGINT, n_distinct BIGINT, null_share DOUBLE, "
              "top1_share DOUBLE, top10_share DOUBLE, max_partition_rows BIGINT, median_partition_rows BIGINT, "
              "max_over_median DOUBLE, non_empty_partitions INT")
    write_dim(spark.createDataFrame(summaries, schema), "lake.meta.skew_summary")
    write_dim(spark.createDataFrame(
        tops, "table_name STRING, key_name STRING, key_value STRING, n_rows BIGINT, share DOUBLE, rank INT"),
        "lake.meta.skew_topkeys")

    # Bùng nổ số cặp trong mạng hợp tác: work có k tổ chức sinh k(k-1)/2 cặp.
    dist = spark.sql("""
      SELECT CASE WHEN n_institutions <= 1 THEN '0-1' WHEN n_institutions <= 5 THEN '2-5'
                  WHEN n_institutions <= 20 THEN '6-20' WHEN n_institutions <= 100 THEN '21-100'
                  WHEN n_institutions <= 500 THEN '101-500' ELSE '500+' END AS k_bucket,
             count(*) AS n_works, max(n_institutions) AS max_k,
             sum(CAST(n_institutions AS BIGINT) * (n_institutions - 1) DIV 2) AS pairs
      FROM lake.silver.works GROUP BY 1""")
    write_dim(dist, "lake.meta.inst_per_work_dist")
    spark.table("lake.meta.skew_summary").orderBy(F.col("max_over_median").desc()).show(truncate=False)
    spark.table("lake.meta.inst_per_work_dist").orderBy("max_k").show(truncate=False)
    print("SKEW OK")
    spark.stop()


if __name__ == "__main__":
    main()
