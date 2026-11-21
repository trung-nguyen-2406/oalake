"""Tạo các bản sao layout khác nhau cho thí nghiệm E5 (partitioning) và biến thể SPJ của E1.

  lake.layouts.works_flat      không partition
  lake.layouts.works_by_year   PARTITIONED BY (publication_year)        -> partition pruning theo năm
  lake.layouts.wt_flat/wi_flat work_topics (primary) / work_institutions, không partition
  lake.layouts.wt_bkt/wi_bkt   PARTITIONED BY (bucket(32, work_id))     -> storage-partitioned join, không shuffle
Thống kê số file / dung lượng: lake.meta.layout_stats

  tools/submit.sh layouts build_layouts.py
"""
import time

from common import get_spark, table_stats, write_dim

BUCKETS = 32
SPECS = [
    ("works_flat", "", "SELECT * FROM lake.silver.works WHERE publication_year IS NOT NULL"),
    ("works_by_year", "PARTITIONED BY (publication_year)",
     "SELECT * FROM lake.silver.works WHERE publication_year IS NOT NULL"),
    ("wt_flat", "", "SELECT work_id, topic_id FROM lake.silver.work_topics WHERE is_primary"),
    ("wi_flat", "", "SELECT work_id, institution_id FROM lake.silver.work_institutions"),
    ("wt_bkt", f"PARTITIONED BY (bucket({BUCKETS}, work_id))",
     "SELECT work_id, topic_id FROM lake.silver.work_topics WHERE is_primary"),
    ("wi_bkt", f"PARTITIONED BY (bucket({BUCKETS}, work_id))",
     "SELECT work_id, institution_id FROM lake.silver.work_institutions"),
]


def main():
    spark = get_spark("build_layouts")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.layouts")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.meta")
    stats = []
    for name, part, select in SPECS:
        spark.sparkContext.setJobDescription(f"layouts.{name}")
        t0 = time.time()
        spark.sql(f"CREATE OR REPLACE TABLE lake.layouts.{name} USING iceberg {part} AS {select}")
        dt = time.time() - t0
        files, nbytes, rows = table_stats(spark, f"lake.layouts.{name}")
        nparts = spark.sql(f"SELECT count(*) FROM lake.layouts.{name}.partitions").collect()[0][0]
        stats.append((name, part or "(none)", int(rows), int(files), int(nparts), float(nbytes) / 1e6,
                      float(nbytes) / 1e6 / max(files, 1), float(dt)))
        print(f"LAYOUT {name:<14} rows={rows:,} files={files} partitions={nparts} "
              f"size={nbytes / 1e6:.0f} MB build={dt:.0f}s")
    schema = ("layout STRING, partition_spec STRING, n_rows BIGINT, n_files INT, n_partitions INT, "
              "size_mb DOUBLE, avg_file_mb DOUBLE, build_seconds DOUBLE")
    write_dim(spark.createDataFrame(stats, schema), "lake.meta.layout_stats")
    spark.table("lake.meta.layout_stats").show(truncate=False)
    print("LAYOUTS OK")
    spark.stop()


if __name__ == "__main__":
    main()
